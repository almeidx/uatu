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
use std::io::Write;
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
        let mut emit = |line: &[u8], complete: bool| {
            let mut red = redactor.redact_bytes(line).into_owned();
            if complete {
                red.push(b'\n');
            }
            sink.accept(&red);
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
