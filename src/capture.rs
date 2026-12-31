//! Output capture: concurrent with raw passthrough, on its own
//! thread per stream, fed chunks over an unbounded channel so passthrough
//! never waits on line assembly, redaction, or disk I/O.
//!
//! `Keep::Capped` keeps the first `head_bytes` on disk as the run progresses
//! plus the last `tail_bytes` in an in-memory ring written at run end, with a
//! truncation marker recording the omitted byte count. Capture write errors
//! degrade that stream only (mid-run I/O failure).
//!
//! If the stream's `give_up_at` is set and passes, the rest of the queue is
//! only counted. What was captured before is stored as usual, and the reason
//! says how many bytes are missing after it.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{ErrorKind, Write};
use std::num::NonZeroU64;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::mpsc::Receiver;
use std::sync::{Arc, OnceLock};
use std::thread::JoinHandle;
use std::time::Instant;

use crate::db::CaptureMeta;
use crate::redact::{LINE_BUF_CAP, LineAssembler, Redactor};

#[derive(Clone, Copy)]
pub enum Keep {
    /// Everything. The file is not synced: a power loss right after the run can
    /// still cost its output.
    Full,
    Capped {
        head_bytes: u64,
        tail_bytes: u64,
    },
}

struct Ring {
    buf: VecDeque<u8>,
    cap: usize,
    total_pushed: u64,
}

impl Ring {
    fn push(&mut self, data: &[u8]) {
        self.total_pushed += data.len() as u64;
        if self.cap == 0 {
            return;
        }
        if data.len() >= self.cap {
            self.buf.clear();
            self.buf.extend(&data[data.len() - self.cap..]);
            return;
        }
        let overflow = (self.buf.len() + data.len()).saturating_sub(self.cap);
        if overflow > 0 {
            self.buf.drain(..overflow);
        }
        self.buf.extend(data);
    }

    /// Write the marker, if bytes were evicted, and then the ring. `stored`
    /// counts the ring bytes written, also when a later write fails; the
    /// marker is bookkeeping, not stored content.
    fn flush(&self, file: &mut File, stored: &mut u64) -> std::io::Result<()> {
        let evicted = self.total_pushed - self.buf.len() as u64;
        if evicted > 0 {
            let marker = format!("\n--- uatu: {evicted} bytes omitted (capped capture) ---\n");
            file.write_all(marker.as_bytes())?;
        }
        let (a, b) = self.buf.as_slices();
        write_counted(file, a, stored)?;
        write_counted(file, b, stored)
    }
}

/// `write_all` that adds what reached the file to `stored`, also when a later
/// part of `data` fails.
fn write_counted(file: &mut impl Write, mut data: &[u8], stored: &mut u64) -> std::io::Result<()> {
    while !data.is_empty() {
        match file.write(data) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(n) => {
                *stored += n as u64;
                data = &data[n..];
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Where the next bytes of a stream that has not degraded go.
enum Region {
    /// `Keep::Full`: the file, without a limit.
    Everything,
    /// The file, for `remaining` more bytes.
    Head {
        remaining: NonZeroU64,
        tail_bytes: u64,
    },
    /// The ring, which `finalize` writes to the file.
    Tail(Ring),
}

impl Region {
    /// Capped mode with `head_left` bytes of head still to fill.
    fn capped(head_left: u64, tail_bytes: u64) -> Region {
        match NonZeroU64::new(head_left) {
            Some(remaining) => Region::Head {
                remaining,
                tail_bytes,
            },
            None => Region::Tail(Ring {
                buf: VecDeque::new(),
                cap: tail_bytes as usize,
                total_pushed: 0,
            }),
        }
    }
}

/// `Storing` moves through its regions in order; a failed write ends it.
enum Phase {
    Storing {
        file: File,
        region: Region,
    },
    /// Final: the file is closed and later bytes are only counted.
    Degraded {
        reason: String,
    },
}

impl Phase {
    fn write_failed(e: std::io::Error) -> Phase {
        Phase::Degraded {
            reason: format!("capture write error: {e}"),
        }
    }
}

struct Sink {
    phase: Phase,
    path: PathBuf,
    stored: u64,
    omitted: u64,
}

impl Sink {
    fn open(keep: Keep, path: PathBuf) -> Sink {
        let opened = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(&path);
        let phase = match opened {
            Ok(file) => Phase::Storing {
                file,
                region: match keep {
                    Keep::Full => Region::Everything,
                    Keep::Capped {
                        head_bytes,
                        tail_bytes,
                    } => Region::capped(head_bytes, tail_bytes),
                },
            },
            Err(e) => Phase::Degraded {
                reason: format!("cannot open capture file: {e}"),
            },
        };
        Sink {
            phase,
            path,
            stored: 0,
            omitted: 0,
        }
    }

    /// The redacted lines of one chunk (or a fragment) arrive here.
    fn accept(&mut self, data: &[u8]) {
        let Phase::Storing { file, region } = &mut self.phase else {
            self.omitted += data.len() as u64;
            return;
        };
        let to_file = match region {
            Region::Everything => data.len(),
            Region::Head { remaining, .. } => remaining.get().min(data.len() as u64) as usize,
            Region::Tail(ring) => return ring.push(data),
        };
        let (head, rest) = data.split_at(to_file);
        let mut written = 0;
        let result = write_counted(file, head, &mut written);
        self.stored += written;
        if let Err(e) = result {
            self.phase = Phase::write_failed(e);
            self.omitted += data.len() as u64 - written;
            return;
        }
        if let Region::Head {
            remaining,
            tail_bytes,
        } = region
        {
            *region = Region::capped(remaining.get() - head.len() as u64, *tail_bytes);
        }
        if let Region::Tail(ring) = region {
            ring.push(rest);
        }
    }

    fn finalize(mut self) -> CaptureMeta {
        if let Phase::Storing {
            file,
            region: Region::Tail(ring),
        } = &mut self.phase
        {
            let mut tail_stored = 0;
            let flushed = ring.flush(file, &mut tail_stored);
            self.stored += tail_stored;
            // Tail bytes that did not reach the file are as lost as the ones
            // the ring evicted.
            self.omitted += ring.total_pushed - tail_stored;
            if let Err(e) = flushed {
                self.phase = Phase::write_failed(e);
            }
        }
        let reason = match self.phase {
            Phase::Storing { file, region } => {
                // cron waits for the sync, so the file must be small. The
                // kernel writes any other file back on its own.
                if !matches!(region, Region::Everything) {
                    let _ = file.sync_data();
                }
                None
            }
            Phase::Degraded { reason } => Some(reason),
        };
        let have_file = self.stored > 0 || reason.is_none() || self.path.exists();
        CaptureMeta {
            path: have_file.then(|| self.path.to_string_lossy().into_owned()),
            bytes_total: 0, // the pump owns the raw byte counter; its caller fills this in
            bytes_stored: self.stored,
            bytes_omitted: self.omitted,
            reason,
        }
    }
}

/// Spawn the capture thread for one stream. `rx` receives raw chunks from the
/// pump. `give_up_at` may be set once the pump has ended, to bound the wait
/// for the backlog. The returned metadata leaves `bytes_total` at 0: only the
/// pump's owner knows the raw byte count.
pub fn spawn_capture(
    keep: Keep,
    path: PathBuf,
    redactor: Arc<Redactor>,
    rx: Receiver<Vec<u8>>,
    give_up_at: Arc<OnceLock<Instant>>,
) -> std::io::Result<JoinHandle<CaptureMeta>> {
    crate::worker::spawn("uatu-capture", move || {
        let mut sink = Sink::open(keep, path);
        let mut asm = LineAssembler::new(LINE_BUF_CAP);
        let mut emit = |lines: &[u8], _complete: bool| {
            sink.accept(&redactor.redact_lines(lines));
        };
        let mut skipped = 0;
        for chunk in rx {
            if give_up_at.get().is_some_and(|at| Instant::now() >= *at) {
                skipped += chunk.len() as u64;
            } else {
                asm.push(&chunk, &mut emit);
            }
        }
        if skipped == 0 {
            asm.finish(&mut emit);
        } else {
            // Half a line is not stored: redaction works on whole lines.
            asm.finish(&mut |partial, _| skipped += partial.len() as u64);
        }
        let mut meta = sink.finalize();
        if skipped > 0 {
            meta.bytes_omitted += skipped;
            meta.reason.get_or_insert_with(|| {
                format!(
                    "a detached child kept writing and capture was behind; the stored output stops {skipped} bytes before the end"
                )
            });
        }
        meta
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::FromRawFd;
    use std::sync::mpsc;

    fn run_capture(
        keep: Keep,
        chunks: Vec<Vec<u8>>,
        redactor: Redactor,
    ) -> (CaptureMeta, PathBuf, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stdout.log");
        let (tx, rx) = mpsc::channel();
        let no_limit = Arc::default();
        let task = spawn_capture(keep, path.clone(), Arc::new(redactor), rx, no_limit).unwrap();
        for c in chunks {
            tx.send(c).unwrap();
        }
        drop(tx);
        let meta = task.join().unwrap();
        (meta, path, dir)
    }

    fn capped(head_bytes: u64, tail_bytes: u64) -> Keep {
        Keep::Capped {
            head_bytes,
            tail_bytes,
        }
    }

    #[test]
    fn capped_head_marker_tail_accounting() {
        // 10-byte head, 10-byte tail, 35 bytes of lines -> omitted 15.
        let lines: Vec<Vec<u8>> = (0..7).map(|i| format!("li{i}e\n").into_bytes()).collect();
        let (meta, path, _d) = run_capture(capped(10, 10), lines, Redactor::empty());
        let content = std::fs::read(&path).unwrap();
        let text = String::from_utf8_lossy(&content);
        assert!(text.starts_with("li0e\nli1e\n"), "head kept: {text}");
        assert!(
            text.contains("--- uatu: 15 bytes omitted (capped capture) ---"),
            "{text}"
        );
        assert!(text.ends_with("li5e\nli6e\n"), "tail kept: {text}");
        assert_eq!(meta.bytes_stored, 20);
        assert_eq!(meta.bytes_omitted, 15);
        assert!(meta.reason.is_none());
    }

    #[test]
    fn capped_small_output_stored_whole() {
        let (meta, path, _d) = run_capture(
            capped(1024, 1024),
            vec![b"hello\nworld\n".to_vec()],
            Redactor::empty(),
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"hello\nworld\n");
        assert_eq!(meta.bytes_stored, 12);
        assert_eq!(meta.bytes_omitted, 0);
    }

    /// The file must hold `before`, a marker if `omitted` is not 0, and `after`.
    #[track_caller]
    fn check_capped(
        (head, tail): (u64, u64),
        chunks: &[&str],
        before: &str,
        omitted: u64,
        after: &str,
    ) {
        let input = chunks.iter().map(|c| c.as_bytes().to_vec()).collect();
        let (meta, path, _d) = run_capture(capped(head, tail), input, Redactor::empty());
        let marker = match omitted {
            0 => String::new(),
            n => format!("\n--- uatu: {n} bytes omitted (capped capture) ---\n"),
        };
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            format!("{before}{marker}{after}")
        );
        assert_eq!(meta.bytes_stored, (before.len() + after.len()) as u64);
        assert_eq!(meta.bytes_omitted, omitted);
        assert_eq!(meta.path.as_deref(), path.to_str());
        assert_eq!(meta.reason, None);
    }

    #[test]
    fn capped_boundaries() {
        check_capped((4, 4), &[], "", 0, "");
        check_capped((4, 4), &["abc\n"], "abc\n", 0, "");
        check_capped((4, 4), &["abc\n", "def\n"], "abc\n", 0, "def\n");
        check_capped((4, 4), &["abc\n", "def\n", "g"], "abc\n", 1, "ef\ng");
        // One line spans the head, the omitted bytes and the whole ring.
        check_capped((3, 4), &["abcdefghi\n"], "abc", 3, "ghi\n");
        check_capped((3, 4), &["a\n", "bcd"], "a\nb", 0, "cd");
        check_capped((0, 4), &["abc\n", "de"], "", 2, "c\nde");
        check_capped((4, 0), &["abc\n", "de"], "abc\n", 2, "");
        check_capped((0, 0), &["abc\n", "de"], "", 6, "");
    }

    #[test]
    fn given_up_backlog_is_counted_after_what_was_captured() {
        // The last captured line is cut in the middle of a secret. In capped
        // mode the head takes the first line, and the ring keeps "third\n".
        let chunks = ["first\nsecond\nthird\nx token", "123\n", "last\n"];
        let total: usize = chunks.iter().map(|c| c.len()).sum();
        let marker = "\n--- uatu: 7 bytes omitted (capped capture) ---\n";
        for (keep, content, stored) in [
            (Keep::Full, "first\nsecond\nthird\n".to_string(), 19),
            (capped(6, 6), format!("first\n{marker}third\n"), 12),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("stdout.log");
            let (tx, rx) = mpsc::channel();
            let give_up_at = Arc::new(OnceLock::new());
            let redactor = Redactor::new(&["token123".into()], &[], &[]).unwrap();
            let limit = Arc::clone(&give_up_at);
            let task = spawn_capture(keep, path.clone(), Arc::new(redactor), rx, limit).unwrap();
            tx.send(chunks[0].into()).unwrap();
            // Once a line is stored, the worker has taken the first chunk.
            while std::fs::read(&path).map_or(0, |content| content.len()) == 0 {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            give_up_at.set(Instant::now()).unwrap();
            for chunk in &chunks[1..] {
                tx.send((*chunk).into()).unwrap();
            }
            drop(tx);
            let meta = task.join().unwrap();
            assert_eq!(std::fs::read_to_string(&path).unwrap(), content);
            assert_eq!(meta.bytes_stored, stored);
            assert_eq!(meta.bytes_omitted, total as u64 - stored);
            let reason = meta.reason.unwrap();
            assert!(
                reason.ends_with("stops 16 bytes before the end"),
                "{reason}"
            );
        }
    }

    #[test]
    fn giving_up_keeps_an_earlier_reason() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing-dir").join("stdout.log");
        let (tx, rx) = mpsc::channel();
        let limit = Arc::new(OnceLock::from(Instant::now()));
        let redactor = Arc::new(Redactor::empty());
        let task = spawn_capture(Keep::Full, path, redactor, rx, limit).unwrap();
        tx.send(b"hello\n".to_vec()).unwrap();
        drop(tx);
        let meta = task.join().unwrap();
        assert!(meta.reason.unwrap().contains("cannot open capture file"));
        assert_eq!((meta.bytes_stored, meta.bytes_omitted), (0, 6));
    }

    #[test]
    fn redaction_applied_before_disk() {
        let red = Redactor::new(&["token123".into()], &[], &[]).unwrap();
        let (_meta, path, _d) =
            run_capture(Keep::Full, vec![b"the token123 leaked\n".to_vec()], red);
        let content = std::fs::read_to_string(&path).unwrap();
        assert_eq!(content, "the [REDACTED] leaked\n");
    }

    #[test]
    fn full_mode_unbounded() {
        let chunks: Vec<Vec<u8>> = (0..100)
            .map(|i| format!("line {i}\n").into_bytes())
            .collect();
        let (meta, path, _d) = run_capture(Keep::Full, chunks, Redactor::empty());
        assert_eq!(meta.bytes_stored, std::fs::metadata(&path).unwrap().len());
        assert_eq!(meta.bytes_omitted, 0);
    }

    #[test]
    fn open_failure_degrades_with_reason() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing-dir").join("stdout.log");
        let (tx, rx) = mpsc::channel();
        let redactor = Arc::new(Redactor::empty());
        let task = spawn_capture(capped(10, 10), path, redactor, rx, Arc::default()).unwrap();
        tx.send(b"hello\n".to_vec()).unwrap();
        drop(tx);
        let meta = task.join().unwrap();
        assert!(meta.reason.as_deref().unwrap().contains("cannot open"));
        assert_eq!(meta.bytes_stored, 0);
        assert_eq!(meta.bytes_omitted, 6);
        assert_eq!(meta.path, None);
    }

    #[test]
    fn short_and_interrupted_writes_are_continued() {
        struct Slow(Vec<u8>, bool);
        impl Write for Slow {
            fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
                self.1 = !self.1;
                if self.1 {
                    return Err(ErrorKind::Interrupted.into());
                }
                self.0.write(&data[..data.len().min(3)])
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut file = Slow(Vec::new(), false);
        let mut stored = 5;
        write_counted(&mut file, b"abcdefgh", &mut stored).unwrap();
        assert_eq!((file.0.as_slice(), stored), (&b"abcdefgh"[..], 13));
    }

    #[test]
    fn a_failed_write_at_any_point_ends_storage_and_keeps_the_counts() {
        const MARKER: &str = "\n--- uatu: 6 bytes omitted (capped capture) ---\n";
        // The last chunk still fits after an earlier, longer one did not.
        let chunks = ["abcde", "fghij", "klmno", "pqr"];
        let total = 18;
        let cases = [
            (Keep::Full, "abcdefghijklmnopqr".to_string()),
            (capped(4, 8), format!("abcd{MARKER}klmnopqr")),
        ];
        for (keep, whole) in cases {
            for room in 0..=whole.len() {
                // A memfd sealed against growth refuses any write past `room`.
                let fd =
                    unsafe { libc::memfd_create(c"capture".as_ptr(), libc::MFD_ALLOW_SEALING) };
                assert!(fd >= 0);
                let disk = unsafe { File::from_raw_fd(fd) };
                let path = PathBuf::from(format!("/proc/self/fd/{fd}"));
                let mut sink = Sink::open(keep, path.clone());
                disk.set_len(room as u64).unwrap();
                let sealed = unsafe { libc::fcntl(fd, libc::F_ADD_SEALS, libc::F_SEAL_GROW) };
                assert_eq!(sealed, 0);

                for chunk in chunks {
                    sink.accept(chunk.as_bytes());
                }
                let meta = sink.finalize();

                let content = std::fs::read_to_string(&path).unwrap();
                let written = content.trim_end_matches('\0');
                assert!(whole.starts_with(written), "room {room}: {written:?}");
                let stored = written.replace(MARKER, "").len() as u64;
                assert_eq!(meta.bytes_stored, stored, "room {room}");
                assert_eq!(meta.bytes_omitted, total - stored, "room {room}");
                assert_eq!(meta.path.as_deref(), path.to_str(), "room {room}");
                match meta.reason {
                    None => assert_eq!(written, whole, "room {room}"),
                    Some(reason) => {
                        assert!(room < whole.len(), "room {room}: {reason}");
                        assert!(reason.starts_with("capture write error: "), "{reason}");
                    }
                }
            }
        }
    }

    #[test]
    fn tail_write_failure_counts_the_whole_tail_as_omitted() {
        // /dev/full opens fine and fails every write with ENOSPC. With no head
        // to write, the first write is the end-of-run tail flush.
        for (tail_bytes, what) in [(10, "ring overflowed"), (1024, "ring holds everything")] {
            let (tx, rx) = mpsc::channel();
            let task = spawn_capture(
                capped(0, tail_bytes),
                PathBuf::from("/dev/full"),
                Arc::new(Redactor::empty()),
                rx,
                Arc::default(),
            )
            .unwrap();
            for i in 0..5 {
                tx.send(format!("li{i}e\n").into_bytes()).unwrap();
            }
            drop(tx);
            let meta = task.join().unwrap();
            let reason = meta.reason.as_deref().unwrap();
            assert!(reason.contains("capture write error"), "{what}: {reason}");
            assert_eq!(meta.bytes_stored, 0, "{what}");
            assert_eq!(meta.bytes_omitted, 25, "{what}");
        }
    }
}
