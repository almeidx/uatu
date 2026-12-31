//! Output capture: concurrent with raw passthrough, on its own
//! thread per stream, fed chunks over an unbounded channel so passthrough
//! never waits on line assembly, redaction, or disk I/O.
//!
//! `Keep::Capped` keeps the first `head_bytes` on disk as the run progresses
//! plus the last `tail_bytes` in an in-memory ring written at run end, with a
//! truncation marker recording the omitted byte count. Capture write errors
//! degrade that stream only (mid-run I/O failure).

use std::collections::VecDeque;
use std::fs::File;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc::Receiver;
use std::thread::JoinHandle;

use crate::db::CaptureMeta;
use crate::redact::{LINE_BUF_CAP, LineAssembler, Redactor};

#[derive(Clone, Copy)]
pub enum Keep {
    Full,
    Capped { head_bytes: u64, tail_bytes: u64 },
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

    fn omitted(&self) -> u64 {
        self.total_pushed - self.buf.len() as u64
    }
}

struct Capped {
    head_remaining: u64,
    tail: Ring,
}

struct Sink {
    /// `None` once the stream has degraded.
    file: Option<File>,
    path: PathBuf,
    /// `None` stores everything.
    capped: Option<Capped>,
    stored: u64,
    omitted: u64,
    reason: Option<String>,
}

impl Sink {
    fn open(keep: Keep, path: PathBuf) -> Sink {
        let opened = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(&path);
        let (file, reason) = match opened {
            Ok(f) => (Some(f), None),
            // Degraded from the start; keep consuming to count bytes.
            Err(e) => (None, Some(format!("cannot open capture file: {e}"))),
        };
        Sink {
            file,
            path,
            capped: match keep {
                Keep::Full => None,
                Keep::Capped {
                    head_bytes,
                    tail_bytes,
                } => Some(Capped {
                    head_remaining: head_bytes,
                    tail: Ring {
                        buf: VecDeque::new(),
                        cap: tail_bytes as usize,
                        total_pushed: 0,
                    },
                }),
            },
            stored: 0,
            omitted: 0,
            reason,
        }
    }

    fn write_file(&mut self, data: &[u8]) -> bool {
        if let Some(f) = self.file.as_mut() {
            match f.write_all(data) {
                Ok(()) => {
                    self.stored += data.len() as u64;
                    return true;
                }
                Err(e) => {
                    self.reason
                        .get_or_insert_with(|| format!("capture write error: {e}"));
                    self.file = None;
                }
            }
        }
        false
    }

    /// One redacted line (or fragment) arrives here.
    fn accept(&mut self, mut data: &[u8]) {
        if self.file.is_none() {
            self.omitted += data.len() as u64;
            return;
        }
        let head = match &self.capped {
            None => data.len(),
            Some(capped) => (capped.head_remaining as usize).min(data.len()),
        };
        if head > 0 {
            if !self.write_file(&data[..head]) {
                self.omitted += data.len() as u64;
                return;
            }
            data = &data[head..];
        }
        if let Some(capped) = &mut self.capped {
            capped.head_remaining -= head as u64;
            if !data.is_empty() {
                capped.tail.push(data);
            }
        }
    }

    fn finalize(mut self) -> CaptureMeta {
        if let Some(capped) = self.capped.take() {
            if self.reason.is_some() {
                // Degraded: anything still in the ring is lost too.
                self.omitted += capped.tail.total_pushed;
            } else if capped.tail.total_pushed > 0 {
                let evicted = capped.tail.omitted();
                if evicted > 0 {
                    let marker =
                        format!("\n--- uatu: {evicted} bytes omitted (capped capture) ---\n");
                    // marker bytes are bookkeeping, not stored content
                    if self.write_file(marker.as_bytes()) {
                        self.stored -= marker.len() as u64;
                    }
                }
                let stored_before_tail = self.stored;
                let (a, b) = capped.tail.buf.as_slices();
                self.write_file(a);
                self.write_file(b);
                // Tail bytes that did not reach the file are as lost as the
                // ones the ring evicted.
                let tail_stored = self.stored - stored_before_tail;
                self.omitted += capped.tail.total_pushed - tail_stored;
            }
        }
        if let Some(f) = self.file.take() {
            let _ = f.sync_data();
        }
        let have_file = self.stored > 0 || self.reason.is_none() || self.path.exists();
        CaptureMeta {
            path: have_file.then(|| self.path.to_string_lossy().into_owned()),
            bytes_total: 0, // the pump owns the raw byte counter; its caller fills this in
            bytes_stored: self.stored,
            bytes_omitted: self.omitted,
            reason: self.reason,
        }
    }
}

/// Spawn the capture thread for one stream. `rx` receives raw chunks from the
/// pump. The returned metadata leaves `bytes_total` at 0: only the pump's
/// owner knows the raw byte count.
pub fn spawn_capture(
    keep: Keep,
    path: PathBuf,
    redactor: Arc<Redactor>,
    rx: Receiver<Vec<u8>>,
) -> std::io::Result<JoinHandle<CaptureMeta>> {
    crate::worker::spawn("uatu-capture", move || {
        let mut sink = Sink::open(keep, path);
        let mut asm = LineAssembler::new(LINE_BUF_CAP);
        let mut emit = |line: &[u8], complete: bool| {
            let mut red = redactor.redact_bytes(line).into_owned();
            if complete {
                red.push(b'\n');
            }
            sink.accept(&red);
        };
        for chunk in rx {
            asm.push(&chunk, &mut emit);
        }
        asm.finish(&mut emit);
        sink.finalize()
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
        let task = spawn_capture(keep, path.clone(), Arc::new(redactor), rx).unwrap();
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
        let task = spawn_capture(capped(10, 10), path, Arc::new(Redactor::empty()), rx).unwrap();
        tx.send(b"hello\n".to_vec()).unwrap();
        drop(tx);
        let meta = task.join().unwrap();
        assert!(meta.reason.as_deref().unwrap().contains("cannot open"));
        assert_eq!(meta.bytes_stored, 0);
        assert_eq!(meta.bytes_omitted, 6);
        assert_eq!(meta.path, None);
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
