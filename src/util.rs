//! Shared leaf helpers: the `uatu:` stderr diagnostics convention, the
//! `string_enum!` vocabulary macro, duration / byte-size parsing and
//! formatting, timestamp helpers, and command output on stdout.
//!
//! Formats: durations accept `ms`, `s`, `m`, `h`, `d`; byte sizes
//! accept base-2 `KiB`/`MiB`/`GiB` and base-10 `KB`/`MB`/`GB` (bare integers
//! and a trailing `B` are accepted as plain bytes).
//!
//! `main` calls [`survive_file_size_limit`] before anything is written.

use std::io::Write;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use jiff::Timestamp;

/// How long `uatu run` waits, in total, while stderr takes nothing.
const STDERR_PATIENCE: Duration = Duration::from_millis(500);
const STDERR_TICK: Duration = Duration::from_millis(10);

struct ImpatientStderr {
    patience: Duration,
    /// The thread of a line that was given up. It may still get through.
    stuck: Option<JoinHandle<()>>,
}

/// `None`: every line waits for the reader, however long that takes.
static IMPATIENT_STDERR: Mutex<Option<ImpatientStderr>> = Mutex::new(None);

/// From now on, drop a line rather than wait long for the reader of stderr.
/// For `uatu run`, where a message must not hold the job.
pub fn limit_stderr_waits() {
    if let Ok(mut stderr) = IMPATIENT_STDERR.lock() {
        *stderr = Some(ImpatientStderr {
            patience: STDERR_PATIENCE,
            stuck: None,
        });
    }
}

/// Every uatu message on stderr carries this prefix so cron mail can tell
/// uatu's own diagnostics from the job's output.
pub fn warn(msg: impl std::fmt::Display) {
    stderr_line(format_args!("uatu: warning: {msg}"));
}

pub fn error(msg: impl std::fmt::Display) {
    stderr_line(format_args!("uatu: error: {msg}"));
}

/// Write one line to stderr, or lose it: `eprintln!` panics when stderr is a
/// full disk or a pipe without a reader, which would replace the exit code.
/// A single write, so that a nearly full pipe does not take only the start of
/// the line and glue the job's next output to it.
///
/// After [`limit_stderr_waits`], the write has its own thread, which is left
/// behind once `STDERR_PATIENCE` is used up; later lines are dropped until it
/// gets through. Polling before a direct write is not enough: the job's output
/// may take the room first, and a terminal or a long line may need more than
/// there is. `O_NONBLOCK` is no way out either, since the job shares the open
/// file.
pub fn stderr_line(line: impl std::fmt::Display) {
    let line: Arc<str> = format!("{line}\n").into();
    let Ok(mut stderr) = IMPATIENT_STDERR.lock() else {
        return;
    };
    let Some(ImpatientStderr { patience, stuck }) = &mut *stderr else {
        let _ = std::io::stderr().write_all(line.as_bytes());
        return;
    };
    if stuck.as_ref().is_some_and(|writer| !writer.is_finished()) {
        return;
    }
    let mut out_of_patience = || {
        let used_up = patience.is_zero();
        *patience = patience.saturating_sub(STDERR_TICK);
        used_up
    };
    let (done, written) = mpsc::channel();
    let writer = crate::worker::spawn("uatu-message", {
        let line = Arc::clone(&line);
        move || {
            let _ = std::io::stderr().write_all(line.as_bytes());
            // Not `libc::gettid`: the musl of the x86_64 release build lacks it, and
            // the call then jumps to address 0.
            let tid = unsafe { libc::syscall(libc::SYS_gettid) };
            let _ = done.send(tid as libc::pid_t);
        }
    });
    let Ok(writer) = writer else {
        // The next best: a pipe that is ready has room for PIPE_BUF bytes.
        for chunk in line.as_bytes().chunks(libc::PIPE_BUF) {
            while !stderr_ready() {
                if out_of_patience() {
                    return;
                }
                std::thread::sleep(STDERR_TICK);
            }
            if std::io::stderr().write_all(chunk).is_err() {
                return;
            }
        }
        return;
    };
    let tid = loop {
        match written.recv_timeout(STDERR_TICK) {
            // While stderr is ready, only the thread or a disk is slow.
            Err(RecvTimeoutError::Timeout) if !stderr_ready() && out_of_patience() => {
                *stuck = Some(writer);
                return;
            }
            Err(RecvTimeoutError::Timeout) => {}
            written => break written,
        }
    };
    let _ = writer.join();
    if let Ok(tid) = tid {
        wait_for_process_slot(tid);
    }
}

/// Wait until a joined thread no longer counts as a process of the user or the
/// cgroup: with one slot left, the job could not start. `join` returns a little
/// earlier. The kernel gives the slot back before the thread id disappears.
fn wait_for_process_slot(tid: libc::pid_t) {
    // At least 50 ms. It normally takes a fraction of one.
    for _ in 0..1000 {
        if unsafe { libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, 0) } != 0 {
            return;
        }
        std::thread::sleep(Duration::from_micros(50));
    }
}

/// Whether stderr takes output, or reports an error, at this moment.
fn stderr_ready() -> bool {
    let mut pfd = libc::pollfd {
        fd: libc::STDERR_FILENO,
        events: libc::POLLOUT,
        revents: 0,
    };
    unsafe { libc::poll(&mut pfd, 1, 0) > 0 }
}

/// Let a write past the file size limit (`ulimit -f`) fail with EFBIG, like
/// any other write error. By default SIGXFSZ ends uatu, and the job loses its
/// wrapper or never starts. A handler, because exec resets it to the default
/// action for the job; `SIG_IGN` would be passed on. If the signal is ignored
/// already, the job must inherit that too.
pub fn survive_file_size_limit() {
    extern "C" fn fail_the_write(_: libc::c_int) {}
    unsafe {
        let handler = fail_the_write as *const () as libc::sighandler_t;
        if libc::signal(libc::SIGXFSZ, handler) == libc::SIG_IGN {
            libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
        }
    }
}

/// Declares a fieldless enum whose variants each have one canonical name
/// (plus optional accepted aliases). The declaration is the single source for
/// `ALL`, `NAMES`, `as_str`, `parse`, `Display` and the string-typed serde
/// impls, so a vocabulary can never drift between its spellings.
macro_rules! string_enum {
    (
        $(#[$meta:meta])*
        $vis:vis enum $name:ident ($what:literal) {
            $( $variant:ident => $str:literal $(| $alias:literal)* ),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
        $vis enum $name {
            $( $variant ),+
        }

        impl $name {
            // Not every vocabulary enumerates itself.
            #[allow(dead_code)]
            pub const ALL: &'static [$name] = &[ $( $name::$variant ),+ ];
            #[allow(dead_code)]
            pub const NAMES: &'static [&'static str] = &[ $( $str ),+ ];

            pub fn as_str(self) -> &'static str {
                match self {
                    $( $name::$variant => $str ),+
                }
            }

            pub fn parse(s: &str) -> Option<$name> {
                match s {
                    $( $str $(| $alias)* => Some($name::$variant), )+
                    _ => None,
                }
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl serde::Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_str(self.as_str())
            }
        }

        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                let s = <String as serde::Deserialize>::deserialize(d)?;
                $name::parse(&s).ok_or_else(|| {
                    serde::de::Error::custom(format!(
                        "invalid {} {s:?} (valid: {})",
                        $what,
                        $name::NAMES.join(", ")
                    ))
                })
            }
        }
    };
}
pub(crate) use string_enum;

/// Parse a `NAME=value` environment assignment (the `--env` argument). The
/// name must be a POSIX variable name, `[A-Za-z_][A-Za-z0-9_]*`.
pub fn parse_env_assignment(s: &str) -> Result<(String, String), String> {
    let Some((name, value)) = s.split_once('=') else {
        return Err(format!("invalid --env {s:?}: expected K=V"));
    };
    let valid = name
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if !valid {
        return Err(format!("invalid environment variable name {name:?}"));
    }
    Ok((name.to_string(), value.to_string()))
}

/// Keep at most `max_chars` characters, ending in `…` when cut.
pub fn ellipsize(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    s.chars()
        .take(max_chars.saturating_sub(1))
        .collect::<String>()
        + "…"
}

pub fn parse_duration(s: &str) -> Result<Duration, String> {
    let s = s.trim();
    let split = s
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(|| format!("invalid duration \"{s}\": missing unit (use ms, s, m, h, d)"))?;
    let (num, unit) = s.split_at(split);
    if num.is_empty() {
        return Err(format!("invalid duration \"{s}\": missing numeric value"));
    }
    let n: u64 = num
        .parse()
        .map_err(|_| format!("invalid duration \"{s}\": bad number"))?;
    let per_unit: u64 = match unit {
        "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => {
            return Err(format!(
                "invalid duration \"{s}\": unknown unit \"{unit}\" (use ms, s, m, h, d)"
            ));
        }
    };
    let ms = n
        .checked_mul(per_unit)
        .ok_or_else(|| format!("invalid duration \"{s}\": overflow"))?;
    Ok(Duration::from_millis(ms))
}

pub fn parse_bytes(s: &str) -> Result<u64, String> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (num, unit) = s.split_at(split);
    if num.is_empty() {
        return Err(format!("invalid byte size \"{s}\": missing numeric value"));
    }
    let n: u64 = num
        .parse()
        .map_err(|_| format!("invalid byte size \"{s}\": bad number"))?;
    let mult: u64 = match unit.trim() {
        "" | "B" => 1,
        "KiB" => 1 << 10,
        "MiB" => 1 << 20,
        "GiB" => 1 << 30,
        "KB" => 1_000,
        "MB" => 1_000_000,
        "GB" => 1_000_000_000,
        u => {
            return Err(format!(
                "invalid byte size \"{s}\": unknown unit \"{u}\" (use KiB, MiB, GiB, KB, MB, GB)"
            ));
        }
    };
    n.checked_mul(mult)
        .ok_or_else(|| format!("invalid byte size \"{s}\": overflow"))
}

pub fn format_duration_ms(ms: u64) -> String {
    if ms < 1_000 {
        return format!("{ms}ms");
    }
    let secs = ms / 1_000;
    let (d, h, m, s) = (
        secs / 86_400,
        (secs % 86_400) / 3_600,
        (secs % 3_600) / 60,
        secs % 60,
    );
    let mut parts = Vec::new();
    if d > 0 {
        parts.push(format!("{d}d"));
    }
    if h > 0 {
        parts.push(format!("{h}h"));
    }
    if m > 0 {
        parts.push(format!("{m}m"));
    }
    if s > 0 || parts.is_empty() {
        parts.push(format!("{s}s"));
    }
    parts.join(" ")
}

pub fn format_bytes(n: u64) -> String {
    const UNITS: [(&str, u64); 3] = [("GiB", 1 << 30), ("MiB", 1 << 20), ("KiB", 1 << 10)];
    for (name, size) in UNITS {
        if n >= size {
            return format!("{:.1} {name}", n as f64 / size as f64);
        }
    }
    format!("{n} B")
}

/// Current time as Unix epoch milliseconds (how all timestamps are stored).
pub fn now_ms() -> i64 {
    Timestamp::now().as_millisecond()
}

/// Saturating conversion of a `Duration` to whole milliseconds as `i64`
/// (the storage representation for all timestamps/durations). Durations
/// beyond i64::MAX ms clamp instead of wrapping.
pub fn duration_ms_i64(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

/// RFC 3339 UTC rendering of stored epoch milliseconds.
pub fn rfc3339(ms: i64) -> String {
    match Timestamp::from_millisecond(ms) {
        Ok(ts) => ts.to_string(),
        Err(_) => format!("<invalid timestamp {ms}>"),
    }
}

/// The first failed write to stdout. Later output is dropped, so what did
/// arrive has no gap.
static STDOUT_FAILURE: std::sync::OnceLock<std::io::Error> = std::sync::OnceLock::new();

/// Stdout for everything but `uatu run`. After a failed write every later one
/// fails too. [`out!`] ignores that, because a command must finish its work
/// whatever happens to its output; [`finish_stdout`] reports it at the end.
pub struct Stdout;

impl Stdout {
    fn attempt(
        write: impl FnOnce(&mut std::io::Stdout) -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        if stdout_failure().is_none() {
            note_stdout(write(&mut std::io::stdout()));
        }
        stdout_failure().map_or(Ok(()), |e| Err(e.kind().into()))
    }
}

impl Write for Stdout {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        Stdout::attempt(|out| out.write_all(bytes)).map(|()| bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Stdout::attempt(|out| out.flush())
    }
}

pub fn stdout_failure() -> Option<&'static std::io::Error> {
    STDOUT_FAILURE.get()
}

/// Remember the result of a write to stdout for [`finish_stdout`].
pub fn note_stdout(written: std::io::Result<()>) {
    if let Err(e) = written {
        // Only the first failure counts.
        let _ = STDOUT_FAILURE.set(e);
    }
}

/// Whether the output arrived. A reader that left early (`| head -1`) has what
/// it wanted, so that is no failure.
pub fn finish_stdout() -> Result<(), String> {
    let _ = Stdout.flush();
    match stdout_failure() {
        Some(e) if e.kind() != std::io::ErrorKind::BrokenPipe => {
            Err(format!("cannot write to stdout: {e}"))
        }
        _ => Ok(()),
    }
}

/// `print!` to [`Stdout`]: the one from std panics when the write fails.
macro_rules! out {
    ($($arg:tt)*) => {{
        use std::io::Write as _;
        let _ = write!($crate::util::Stdout, $($arg)*);
    }};
}
pub(crate) use out;

/// `println!` to [`Stdout`], see [`out!`].
macro_rules! outln {
    ($($arg:tt)*) => {
        $crate::util::out!("{}\n", format_args!($($arg)*))
    };
}
pub(crate) use outln;

#[cfg(test)]
mod tests {
    use super::*;

    fn count_writers() -> usize {
        std::fs::read_dir("/proc/self/task")
            .unwrap()
            .filter_map(|task| std::fs::read_to_string(task.unwrap().path().join("comm")).ok())
            .filter(|name| name == "uatu-message\n")
            .count()
    }

    // The tests below run this in a process with a stderr of its own.
    #[test]
    fn impatient_stderr_child() {
        let Ok(mode) = std::env::var("UATU_TEST_STDERR") else {
            return;
        };
        limit_stderr_waits();
        match mode.as_str() {
            "slots" => {
                for _ in 0..300 {
                    stderr_line("line");
                    assert_eq!(count_writers(), 0);
                }
            }
            "slow write" => {
                // Stderr is a file, so it is ready, but the write has to wait.
                let (held, is_held) = mpsc::channel();
                let holder = std::thread::spawn(move || {
                    let _stderr = std::io::stderr().lock();
                    held.send(()).unwrap();
                    std::thread::sleep(STDERR_PATIENCE * 3 / 2);
                });
                is_held.recv().unwrap();
                stderr_line("line");
                assert_eq!(count_writers(), 0);
                holder.join().unwrap();
            }
            _ => panic!("unknown mode"),
        }
    }

    fn run_impatient_stderr_child(mode: &str) -> String {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stderr");
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "util::tests::impatient_stderr_child",
                "--nocapture",
            ])
            .env("UATU_TEST_STDERR", mode)
            .stdout(std::process::Stdio::null())
            .stderr(std::fs::File::create(&path).unwrap())
            .status()
            .unwrap();
        let err = std::fs::read_to_string(&path).unwrap();
        assert!(status.success(), "{err}");
        err
    }

    #[test]
    fn a_printed_line_leaves_the_last_process_slot_to_the_job() {
        let err = run_impatient_stderr_child("slots");
        assert_eq!(err, "line\n".repeat(300));
    }

    #[test]
    fn a_slow_write_to_a_ready_stderr_uses_up_no_patience() {
        assert_eq!(run_impatient_stderr_child("slow write"), "line\n");
    }

    #[test]
    fn durations_parse() {
        assert_eq!(parse_duration("500ms").unwrap(), Duration::from_millis(500));
        assert_eq!(parse_duration("30s").unwrap(), Duration::from_secs(30));
        assert_eq!(parse_duration("15m").unwrap(), Duration::from_secs(900));
        assert_eq!(parse_duration("2h").unwrap(), Duration::from_secs(7200));
        assert_eq!(
            parse_duration("30d").unwrap(),
            Duration::from_secs(2_592_000)
        );
        assert!(parse_duration("10").is_err());
        assert!(parse_duration("s").is_err());
        assert!(parse_duration("10w").is_err());
        assert!(parse_duration("-3s").is_err());
        assert!(parse_duration("1.5s").is_err());
    }

    #[test]
    fn bytes_parse() {
        assert_eq!(parse_bytes("64KiB").unwrap(), 65_536);
        assert_eq!(parse_bytes("1MiB").unwrap(), 1_048_576);
        assert_eq!(parse_bytes("1GiB").unwrap(), 1 << 30);
        assert_eq!(parse_bytes("50MB").unwrap(), 50_000_000);
        assert_eq!(parse_bytes("1GB").unwrap(), 1_000_000_000);
        assert_eq!(parse_bytes("100KB").unwrap(), 100_000);
        assert_eq!(parse_bytes("123").unwrap(), 123);
        assert_eq!(parse_bytes("123B").unwrap(), 123);
        assert!(parse_bytes("10TB").is_err());
        assert!(parse_bytes("KB").is_err());
    }

    #[test]
    fn duration_formatting() {
        assert_eq!(format_duration_ms(450), "450ms");
        assert_eq!(format_duration_ms(42_000), "42s");
        assert_eq!(format_duration_ms(3_920_000), "1h 5m 20s");
        assert_eq!(format_duration_ms(90_061_000), "1d 1h 1m 1s");
    }

    #[test]
    fn duration_ms_i64_normal_and_saturating() {
        assert_eq!(duration_ms_i64(Duration::from_millis(1500)), 1500);
        assert_eq!(duration_ms_i64(Duration::MAX), i64::MAX);
    }
}
