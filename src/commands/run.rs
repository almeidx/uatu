//! `uatu run`: the wrapper. The foundational invariant — output
//! reaches cron byte-for-byte, the exit status is preserved, and no
//! observability failure may prevent or alter the job's execution.

use std::ffi::OsString;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use signal_hook::iterator::Signals;

use crate::capture::{Keep, spawn_capture};
use crate::commands::{State, StateArgs};
use crate::config::{self, CaptureMode, CliOverrides, Config, Effective};
use crate::db::{BUSY_TIMEOUT, CaptureMeta, Db, RunEnd, RunOutcome, RunStart, RunStatus};
use crate::events::{self, Event};
use crate::identity::{self, ExecMode};
use crate::liveness::{self, Liveness};
use crate::lock;
use crate::redact::Redactor;
use crate::report::{self, DeliverCtx, Sender};
use crate::state;
use crate::util::{duration_ms_i64, error, format_bytes, now_ms, parse_duration, warn};

#[derive(clap::Args)]
pub struct RunArgs {
    /// Stable job id (default: inferred from the command line)
    #[arg(long, value_parser = identity::parse_job_name)]
    pub name: Option<String>,
    /// Treat the single argument after -- as a shell command string ($SHELL -c)
    #[arg(long)]
    pub shell: bool,
    #[command(flatten)]
    pub state: StateArgs,
    /// Working directory for the child
    #[arg(long, value_name = "PATH")]
    pub cwd: Option<PathBuf>,
    /// Add or override an environment variable (repeatable)
    #[arg(long = "env", value_name = "K=V", value_parser = crate::util::parse_env_assignment)]
    pub env: Vec<(String, String)>,
    /// Maximum run duration (e.g. 30m); TERM then KILL on expiry, exit 124
    #[arg(long, value_name = "DURATION", value_parser = parse_duration)]
    pub timeout: Option<Duration>,
    /// TERM-to-KILL grace period (default 30s)
    #[arg(long = "kill-grace", value_name = "DURATION", value_parser = parse_duration)]
    pub kill_grace: Option<Duration>,
    /// Send one long-run alert if the run exceeds this duration
    #[arg(long = "expected-duration", value_name = "DURATION", value_parser = parse_duration)]
    pub expected_duration: Option<Duration>,
    /// The command to run (after --)
    #[arg(last = true, required = true, value_name = "CMD")]
    pub cmd: Vec<OsString>,
}

// Exit codes for a child that never started: 125 internal, 126 not
// executable, 127 not found. `RunEnd` has the others.
const EXIT_INTERNAL: i32 = 125;
const EXIT_NOT_EXECUTABLE: i32 = 126;
const EXIT_NOT_FOUND: i32 = 127;

const DIGEST_QUEUE_MAX_RESERVE: Duration = Duration::from_millis(250);

/// How long output is still drained after the child's exit while a detached
/// child holds a pipe open.
const DRAIN_GRACE: Duration = Duration::from_secs(2);

/// How long capture may then still work on its backlog of a stream that a
/// detached child wrote to and that did not reach its EOF.
const CAPTURE_BACKLOG_GRACE: Duration = Duration::from_millis(500);

/// A detached child wrote to a stream if more than this was read from it after
/// the child's exit. The job itself leaves at most one full pipe behind, and
/// 1 MiB is the largest pipe an unprivileged process gets by default
/// (`fs.pipe-max-size`). Below this, the backlog is the job's own output and
/// very little else, so it is finite and worth the wait.
const MOST_LEFT_IN_PIPE: u64 = 1 << 20;

/// What this run does with the copy of the child's output.
enum CapturePlan {
    /// Capture mode `off`, or metadata-only.
    Off,
    On(Keep),
    /// Switched off for this run; the note is recorded on both streams.
    Disabled(String),
}

impl CapturePlan {
    fn keep(&self) -> Option<Keep> {
        match self {
            CapturePlan::On(keep) => Some(*keep),
            _ => None,
        }
    }

    fn disabled_note(&self) -> Option<&str> {
        match self {
            CapturePlan::Disabled(note) => Some(note),
            _ => None,
        }
    }
}

pub fn cmd_run(args: RunArgs) -> i32 {
    let to_restore = ignored_signals_to_restore();

    // ----- config (lenient) -----
    let loaded = config::load_runtime(args.state.config.as_deref());
    let cfg = &loaded.config;
    if let Some(err) = &loaded.invalid {
        warn(format_args!("{err}; running local-only"));
    }
    loaded.warnings.iter().for_each(warn);

    // ----- redaction: invalid → metadata-only, reporters disabled -----
    let (redactor, redaction_invalid) = match loaded.redactor() {
        Ok(r) => (r, None),
        Err(e) => (Redactor::empty(), Some(e)),
    };
    let redactor = Arc::new(redactor);
    if let Some(e) = &redaction_invalid {
        warn(format_args!(
            "invalid redaction config: {e}; running metadata-only (capture and reporters disabled)"
        ));
    }
    let metadata_only = redaction_invalid.is_some();

    let mode = if args.shell {
        ExecMode::Shell
    } else {
        ExecMode::Direct
    };
    if args.shell && args.cmd.len() != 1 {
        // CLI usage error before any child starts.
        error("--shell requires exactly one command string after --");
        return 2;
    }

    // ----- identity -----
    let argv_lossy: Vec<String> = args
        .cmd
        .iter()
        .map(|a| a.to_string_lossy().into_owned())
        .collect();
    let (job_id, inferred_basename) = match &args.name {
        Some(name) => (name.clone(), None),
        None => {
            let cwd = args
                .cwd
                .clone()
                .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/")));
            let cwd = cwd.canonicalize().unwrap_or(cwd);
            let uid = unsafe { libc::getuid() };
            let (id, basename) = identity::infer_job_id(uid, &cwd, mode, &argv_lossy);
            (id, Some(basename))
        }
    };
    let run_id = identity::new_run_id();

    // ----- effective settings (CLI > job > global > default) -----
    let eff = config::resolve_effective(
        cfg,
        &job_id,
        &CliOverrides {
            cwd: args.cwd.clone(),
            env: args.env.clone(),
            timeout: args.timeout,
            kill_grace: args.kill_grace,
            expected_duration: args.expected_duration,
        },
    );

    // ----- state (failure → passthrough) -----
    // Opening includes forward-only migrations, which can be expensive on an
    // old database, but state maintenance must never hold the child start
    // indefinitely; the run degrades to passthrough after the normal SQLite
    // contention budget.
    let state = match State::open(
        cfg,
        args.state.data_dir.as_deref(),
        Arc::clone(&redactor),
        Some(BUSY_TIMEOUT),
    ) {
        Ok(state) => state,
        Err(e) => {
            warn(format_args!(
                "{e}; running passthrough (no history, capture, queue, or pruning)"
            ));
            return run_passthrough(&args.cmd, mode, &eff, &to_restore);
        }
    };
    let State { paths, db, oplog } = &state;
    for w in &loaded.warnings {
        oplog.warn("config_warning", w, &[]);
    }
    if let Some(e) = &loaded.invalid {
        oplog.warn("config_warning", e, &[]);
    }
    if let Some(e) = &redaction_invalid {
        oplog.error(
            "config_warning",
            &format!("invalid redaction config: {e}"),
            &[],
        );
    }

    // ----- storage preflight -----
    let mut capture = match eff.capture_mode {
        _ if metadata_only => CapturePlan::Off,
        CaptureMode::Off => CapturePlan::Off,
        CaptureMode::Full => CapturePlan::On(Keep::Full),
        CaptureMode::Capped => CapturePlan::On(Keep::Capped {
            head_bytes: eff.capture_head_bytes,
            tail_bytes: eff.capture_tail_bytes,
        }),
    };
    if capture.keep().is_some()
        && let Some(free) = state::free_bytes(&paths.state_dir)
        && free < eff.min_free_bytes
    {
        let msg = format!(
            "free space {} below min_free_bytes {}; capture disabled for this run (metadata-only)",
            format_bytes(free),
            format_bytes(eff.min_free_bytes)
        );
        warn(&msg);
        oplog.warn(
            "preflight_low_space",
            &msg,
            &[("run_id", serde_json::json!(run_id))],
        );
        capture = CapturePlan::Disabled("preflight: low free space".to_string());
    }

    // Installed before the run row and the child: from the moment a run is
    // observable, SIGTERM/SIGINT/SIGHUP get the orderly TERM-then-KILL path,
    // unless they were ignored at start.
    let signals = install_signals();

    // ----- record run start (liveness identity) -----
    let me = liveness::current();
    let start_ms = now_ms();
    let (argv_json, shell_cmd) = match mode {
        _ if metadata_only => (None, None),
        ExecMode::Direct => {
            let argv: Vec<String> = argv_lossy.iter().map(|a| redactor.redact_str(a)).collect();
            (serde_json::to_string(&argv).ok(), None)
        }
        ExecMode::Shell => (None, Some(redactor.redact_str(&argv_lossy[0]))),
    };
    let record = match db.insert_run(&RunStart {
        run_id: &run_id,
        job_id: &job_id,
        job_id_inferred: inferred_basename.is_some(),
        inferred_basename: inferred_basename.as_deref(),
        mode: mode.as_str(),
        argv_json: argv_json.as_deref(),
        shell_cmd: shell_cmd.as_deref(),
        cwd: eff.cwd.as_ref().map(|p| p.to_string_lossy()).as_deref(),
        env_names_json: serde_json::to_string(&eff.env.keys().collect::<Vec<_>>())
            .ok()
            .as_deref(),
        host: &cfg.host_name(),
        schedule_label: eff.schedule_label.as_deref(),
        start_ms,
        wrapper: &me,
        expected_duration_ms: eff.expected_duration.map(duration_ms_i64),
    }) {
        Ok(()) => Record::Open,
        Err(e) => {
            warn(format_args!("cannot record run start: {e}"));
            Record::Unavailable
        }
    };
    let mut run = Observed {
        cfg,
        state: &state,
        redactor: &redactor,
        me: &me,
        run_id: &run_id,
        job_id: &job_id,
        record,
        reporters_enabled: !metadata_only && loaded.invalid.is_none(),
        long_run_implied: args.expected_duration.is_some(),
    };
    oplog.info(
        "run_started",
        &format!("job {job_id} started"),
        &run.log_ids(),
    );

    // ----- pre-start checks → 125 -----
    if let Some(msg) = missing_cwd(&eff) {
        return run.finish_start_failure(EXIT_INTERNAL, &msg);
    }

    // ----- spawn child in a new process group -----
    // Both readers must exist before the child can write into either pipe.
    // If reservation fails, run once with inherited output and retain history.
    let stop = Arc::new(AtomicBool::new(false));
    let pumps = match reserve_pumps(&stop) {
        Ok(pumps) => Some(pumps),
        Err(e) => {
            let note =
                format!("cannot start output workers: {e}; output inherited, capture disabled");
            warn(&note);
            capture = CapturePlan::Disabled(note);
            None
        }
    };
    let mut command = build_command(&args.cmd, mode, &eff);
    if pumps.is_some() {
        command
            .stdout(job_stdio(libc::STDOUT_FILENO))
            .stderr(job_stdio(libc::STDERR_FILENO));
    }
    let without_hook = || {
        let mut command = build_command(&args.cmd, mode, &eff);
        if pumps.is_some() {
            command.stdout(Stdio::piped()).stderr(Stdio::piped());
        }
        command
    };
    let mut child = match spawn_child(command, &to_restore, without_hook) {
        Ok(c) => c,
        Err(e) => {
            return run.finish_start_failure(
                spawn_error_exit_code(&e),
                &format!("cannot start command: {e}"),
            );
        }
    };
    run.record_child_pid(child.id());

    // ----- stream pumps + capture -----
    let run_dir = paths.run_output_dir(&job_id, &run_id);
    if capture.keep().is_some()
        && (eff.capture_stdout || eff.capture_stderr)
        && let Err(e) = state::mkdir_0700_all(&run_dir)
    {
        let note = format!("cannot create output dir: {e}");
        warn(&note);
        capture = CapturePlan::Disabled(note);
    }
    let stdout_pipe = child.stdout.take().map(OwnedFd::from);
    let stderr_pipe = child.stderr.take().map(OwnedFd::from);
    let job = child.id();
    let streams = pumps.map(|(out, err)| {
        let start = |pump, pipe, wanted: bool, file: &str| {
            let keep = capture.keep().filter(|_| wanted);
            let keep = keep.map(|k| (k, run_dir.join(file)));
            start_stream(pump, pipe, job, keep, &redactor)
        };
        (
            start(out, stdout_pipe, eff.capture_stdout, "stdout.log"),
            start(err, stderr_pipe, eff.capture_stderr, "stderr.log"),
        )
    });

    let mut long_run = LongRunAlert::NotFired {
        due: eff.expected_duration.map(|d| Instant::now() + d),
    };
    let end = supervise(&mut child, signals, &eff, || {
        if let LongRunAlert::NotFired { due: Some(due) } = long_run
            && Instant::now() >= due
        {
            long_run = run.fire_long_run();
        }
    });

    // EOF arrives immediately unless a detached child holds the pipe open;
    // in that case stop draining after a short grace (detached
    // children are ignored, noted in metadata when detectable). Only a
    // stream that a detached child wrote to, and that did not reach its EOF,
    // may lose its capture backlog.
    let (detached, mut stdout_meta, mut stderr_meta) = match streams {
        Some(((out_pump, out_capture), (err_pump, err_capture))) => {
            let out_at_exit = bytes_read(&out_capture);
            let err_at_exit = bytes_read(&err_capture);
            let drain_deadline = Instant::now() + DRAIN_GRACE;
            while !(out_pump.is_finished() && err_pump.is_finished())
                && Instant::now() < drain_deadline
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            stop.store(true, Ordering::SeqCst);
            let (out_end, out_lost) = out_pump.join().unwrap_or((PumpEnd::Panicked, None));
            let (err_end, err_lost) = err_pump.join().unwrap_or((PumpEnd::Panicked, None));
            for (stream, lost) in [("stdout", out_lost), ("stderr", err_lost)] {
                if let Some(Lost { bytes, error }) = lost {
                    let msg = format!("{bytes} bytes of the job's {stream} were lost: {error}");
                    warn(&msg);
                    let run_id = ("run_id", serde_json::json!(run_id));
                    oplog.warn("passthrough_degraded", &msg, &[run_id]);
                }
            }
            let out_flooded = bytes_read(&out_capture) - out_at_exit > MOST_LEFT_IN_PIPE;
            let err_flooded = bytes_read(&err_capture) - err_at_exit > MOST_LEFT_IN_PIPE;
            let out_gives_up = out_flooded && out_end != PumpEnd::Eof;
            let err_gives_up = err_flooded && err_end != PumpEnd::Eof;
            let give_up_at = Instant::now() + CAPTURE_BACKLOG_GRACE;
            (
                out_end == PumpEnd::StillOpen || err_end == PumpEnd::StillOpen,
                join_capture(out_capture, out_gives_up.then_some(give_up_at)),
                join_capture(err_capture, err_gives_up.then_some(give_up_at)),
            )
        }
        None => (false, CaptureMeta::default(), CaptureMeta::default()),
    };
    let capture_note = capture.disabled_note();
    for (stream, meta) in [("stdout", &mut stdout_meta), ("stderr", &mut stderr_meta)] {
        if let Some(note) = capture_note {
            meta.reason.get_or_insert_with(|| note.to_string());
        }
        if let Some(reason) = &meta.reason {
            if capture_note.is_none() {
                warn(format_args!("capture degraded ({stream}): {reason}"));
            }
            oplog.warn(
                "capture_degraded",
                &format!("{stream}: {reason}"),
                &[("run_id", serde_json::json!(run_id))],
            );
        }
    }

    // ----- final record -----
    let status = end.status();
    let end_ms = now_ms();
    run.finish(&RunOutcome {
        end,
        end_ms,
        detached_children: detached,
        stdout: &stdout_meta,
        stderr: &stderr_meta,
    });
    let [run_id_field, job_id_field] = run.log_ids();
    oplog.info(
        "run_finished",
        &format!("job {job_id} finished: {status}"),
        &[
            run_id_field,
            job_id_field,
            ("status", serde_json::json!(status.as_str())),
            ("exit_code", serde_json::json!(end.exit_code())),
        ],
    );

    // ----- events + bounded delivery -----
    if run.can_report_result() {
        let mut events_to_send = if status == RunStatus::Success {
            let recovered = db
                .last_terminal_status_before(&job_id, start_ms, &run_id)
                .ok()
                .flatten()
                .is_some_and(|previous| previous != RunStatus::Success);
            if recovered {
                vec![Event::Success, Event::Recovery]
            } else {
                vec![Event::Success]
            }
        } else {
            vec![Event::Failure]
        };
        let mut dispatch = match end.interrupted_by() {
            Some(_) => Dispatch::QueueOnly,
            None => Dispatch::Send,
        };
        if matches!(long_run, LongRunAlert::Deferred) {
            events_to_send.push(Event::LongRun);
            dispatch = Dispatch::QueueOnly;
        }
        run.deliver_events(&events_to_send, dispatch, end_ms);
    }

    // Collect a completed long_run sender without waiting past the child path.
    // An unfinished sender remains owner-scoped and is requeued as an orphan
    // after this wrapper exits (at-least-once is fine).
    if let LongRunAlert::Sending(t) = long_run
        && t.is_finished()
    {
        let _ = t.join();
    }

    end.wrapper_exit()
}

/// State unavailable: still run the child faithfully, observing
/// nothing.
fn run_passthrough(
    cmd: &[OsString],
    mode: ExecMode,
    eff: &Effective,
    to_restore: &[libc::c_int],
) -> i32 {
    if let Some(msg) = missing_cwd(eff) {
        error(msg);
        return EXIT_INTERNAL;
    }
    let signals = install_signals();
    let build = || build_command(cmd, mode, eff);
    let mut child = match spawn_child(build(), to_restore, build) {
        Ok(c) => c,
        Err(e) => {
            error(format_args!("cannot start command: {e}"));
            return spawn_error_exit_code(&e);
        }
    };
    supervise(&mut child, signals, eff, || {}).wrapper_exit()
}

fn missing_cwd(eff: &Effective) -> Option<String> {
    let cwd = eff.cwd.as_ref().filter(|cwd| !cwd.is_dir())?;
    Some(format!(
        "working directory {} does not exist",
        cwd.display()
    ))
}

fn spawn_error_exit_code(e: &std::io::Error) -> i32 {
    match e.kind() {
        std::io::ErrorKind::NotFound => EXIT_NOT_FOUND,
        std::io::ErrorKind::PermissionDenied => EXIT_NOT_EXECUTABLE,
        _ => EXIT_INTERNAL,
    }
}

/// The child's command with inherited stdio, in its own process group.
fn build_command(cmd: &[OsString], mode: ExecMode, eff: &Effective) -> Command {
    let mut command = match mode {
        ExecMode::Shell => {
            // `$SHELL -c`, NOT `-l` — login shells diverge from cron.
            let shell = std::env::var_os("SHELL")
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| OsString::from("/bin/sh"));
            let mut c = Command::new(shell);
            c.arg("-c").arg(&cmd[0]);
            c
        }
        ExecMode::Direct => {
            let mut c = Command::new(&cmd[0]);
            c.args(&cmd[1..]);
            c
        }
    };
    if let Some(cwd) = &eff.cwd {
        command.current_dir(cwd);
    }
    // Only adds/overrides; the rest of the environment is inherited untouched.
    command.envs(&eff.env);
    command.process_group(0); // signal fanout to the whole job
    command
}

/// Start the child with the signals in `to_restore` ignored. That takes a
/// hook, and any hook makes std fork instead of using posix_spawn, so there is
/// none when the list is empty. A hook cannot be removed from a command:
/// `without_hook` builds the same one again.
fn spawn_child(
    mut command: Command,
    to_restore: &[libc::c_int],
    without_hook: impl FnOnce() -> Command,
) -> std::io::Result<Child> {
    if to_restore.is_empty() {
        return command.spawn();
    }
    let signals = to_restore.to_vec();
    // Runs between fork and exec, where signal(2) is safe to call.
    unsafe {
        command.pre_exec(move || {
            for &sig in &signals {
                libc::signal(sig, libc::SIG_IGN);
            }
            Ok(())
        });
    }
    command.spawn().or_else(|e| {
        // An error means that the job did not run. std's fork path needs a
        // socketpair, which a sandbox can deny; posix_spawn does not. If the
        // command itself is at fault, this fails with the same error.
        let child = without_hook().spawn()?;
        warn(format_args!(
            "cannot pass an ignored SIGCHLD or SIGPIPE on to the job: {e}"
        ));
        Ok(child)
    })
}

/// The signals that were ignored at start, and that the child inherits ignored
/// (as it does without the wrapper) only if `spawn_child` restores them. Any
/// other ignored signal is left alone and survives exec.
///
/// SIGCHLD is set to its default action here: while it is ignored, the kernel
/// reaps the child itself and its exit status is lost. SIGPIPE is set to its
/// default action in the child by std.
fn ignored_signals_to_restore() -> Vec<libc::c_int> {
    let mut signals = Vec::new();
    if unsafe { libc::signal(libc::SIGCHLD, libc::SIG_DFL) } == libc::SIG_IGN {
        signals.push(libc::SIGCHLD);
    }
    if SIGPIPE_IGNORED.load(Ordering::Relaxed) {
        signals.push(libc::SIGPIPE);
    }
    signals
}

/// Whether SIGPIPE was ignored at start. The Rust runtime ignores it before
/// `main`, so the libc has to call `READ_SIGPIPE` earlier than that.
static SIGPIPE_IGNORED: AtomicBool = AtomicBool::new(false);

#[used]
#[unsafe(link_section = ".init_array")]
static READ_SIGPIPE: extern "C" fn() = {
    extern "C" fn read_sigpipe() {
        SIGPIPE_IGNORED.store(is_ignored(libc::SIGPIPE), Ordering::Relaxed);
    }
    read_sigpipe
};

fn is_ignored(sig: libc::c_int) -> bool {
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        libc::sigaction(sig, std::ptr::null(), &mut action) == 0
            && action.sa_sigaction == libc::SIG_IGN
    }
}

/// Handle the signals that end a run. One that was ignored at start (`nohup`,
/// `&` in a script) would not end the bare job either, and stays ignored.
fn install_signals() -> Option<Signals> {
    use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM};
    let handled = [SIGTERM, SIGINT, SIGHUP]
        .into_iter()
        .filter(|&sig| !is_ignored(sig));
    match Signals::new(handled) {
        Ok(signals) => Some(signals),
        Err(e) => {
            warn(format_args!("cannot install signal handlers: {e}"));
            None
        }
    }
}

fn signal_name(sig: i32) -> &'static str {
    match sig {
        libc::SIGTERM => "SIGTERM",
        libc::SIGINT => "SIGINT",
        libc::SIGHUP => "SIGHUP",
        _ => "signal",
    }
}

/// Why the wrapper stopped supervising its child.
enum StopCause {
    ChildExited,
    /// This signal interrupted the wrapper itself.
    Interrupted(&'static str),
    TimedOut,
}

/// Wait for the child. The configured timeout and an interruption of the
/// wrapper itself both end the run by TERM-then-KILL of its
/// process group. `on_poll` runs on every poll that finds the child still
/// running and leaves it alone.
fn supervise(
    child: &mut Child,
    mut signals: Option<Signals>,
    eff: &Effective,
    mut on_poll: impl FnMut(),
) -> RunEnd<'static> {
    let pgid = child.id() as i32;
    let started = Instant::now();
    let timeout_at = eff.timeout.map(|t| started + t);
    let (cause, status) = loop {
        match child.try_wait() {
            Ok(Some(status)) => break (StopCause::ChildExited, status),
            Ok(None) => {}
            Err(e) => warn(format_args!("waitpid failed: {e}")),
        }
        // Poll on one cadence, without a signal-forwarding worker. Sleeping
        // also bounds CPU use when installing the handlers failed.
        std::thread::sleep(Duration::from_millis(50));
        if let Some(sig) = signals.as_mut().and_then(|s| s.pending().next()) {
            let status = term_then_kill(child, pgid, eff.kill_grace);
            break (StopCause::Interrupted(signal_name(sig)), status);
        }
        if timeout_at.is_some_and(|t| Instant::now() >= t) {
            let status = term_then_kill(child, pgid, eff.kill_grace);
            break (StopCause::TimedOut, status);
        }
        on_poll();
    };
    run_end(cause, status)
}

/// TERM the process group, wait the kill-grace, then KILL the group.
fn term_then_kill(child: &mut Child, pgid: i32, grace: Duration) -> ExitStatus {
    unsafe {
        libc::killpg(pgid, libc::SIGTERM);
    }
    let deadline = Instant::now() + grace;
    loop {
        if let Ok(Some(status)) = child.try_wait() {
            return status;
        }
        if Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    unsafe {
        libc::killpg(pgid, libc::SIGKILL);
    }
    child
        .wait()
        .unwrap_or_else(|_| ExitStatus::from_raw(libc::SIGKILL))
}

fn run_end(cause: StopCause, status: ExitStatus) -> RunEnd<'static> {
    let signal = status.signal();
    let interrupted_by = match cause {
        StopCause::TimedOut => return RunEnd::TimedOut { signal },
        StopCause::Interrupted(by) => Some(by),
        StopCause::ChildExited => None,
    };
    match signal {
        Some(signal) => RunEnd::Killed {
            signal,
            interrupted_by,
        },
        None => RunEnd::Exited {
            code: status.code().unwrap_or(EXIT_INTERNAL),
            interrupted_by,
        },
    }
}

/// Why a pump worker ended.
#[derive(Debug, PartialEq)]
enum PumpEnd {
    /// The reservation was dropped: there was no pipe to pump.
    NeverStarted,
    /// Every holder of the pipe closed it.
    Eof,
    /// The job had exited and a detached child still held the pipe when the
    /// pump was told to stop or could pass nothing on any more.
    StillOpen,
    /// The wrapper's own stdout or stderr takes nothing any more (usually:
    /// cron closed it).
    WriteFailed,
    /// The child's pipe could not be polled or read.
    ReadFailed,
    Panicked,
}

/// Output of the job that the wrapper's own stdout or stderr did not take.
#[derive(Debug)]
struct Lost {
    bytes: u64,
    error: std::io::Error,
}

type PumpWorker = JoinHandle<(PumpEnd, Option<Lost>)>;

struct PumpInput {
    pipe: OwnedFd,
    /// The child's pid, to tell a detached child from the job itself.
    job: u32,
    capture_tx: Option<mpsc::Sender<Vec<u8>>>,
    raw_total: Arc<AtomicU64>,
}

/// A pump worker that waits for its pipe. Starting it consumes the
/// reservation; dropping the reservation ends the worker.
struct ReservedPump {
    input: mpsc::Sender<PumpInput>,
    worker: PumpWorker,
}

impl ReservedPump {
    fn new(name: &'static str, dest_fd: i32, stop: &Arc<AtomicBool>) -> std::io::Result<Self> {
        let (input, rx) = mpsc::channel::<PumpInput>();
        let stop = Arc::clone(stop);
        let worker = crate::worker::spawn(name, move || match rx.recv() {
            Ok(input) => pump(input, dest_fd, &stop),
            Err(mpsc::RecvError) => (PumpEnd::NeverStarted, None),
        })?;
        Ok(Self { input, worker })
    }

    /// Without an input there is nothing to pump, and the worker ends.
    fn start(self, input: Option<PumpInput>) -> PumpWorker {
        if let Some(input) = input {
            // A reserved worker only waits for this channel and cannot exit
            // before receiving its input. Sending transfers descriptor
            // ownership to it.
            let _ = self.input.send(input);
        }
        self.worker
    }

    /// End the worker and wait until it is gone.
    fn release(self) {
        drop(self.input);
        let _ = self.worker.join();
    }
}

fn reserve_pumps(stop: &Arc<AtomicBool>) -> std::io::Result<(ReservedPump, ReservedPump)> {
    let stdout = ReservedPump::new("uatu-stdout", libc::STDOUT_FILENO, stop)?;
    match ReservedPump::new("uatu-stderr", libc::STDERR_FILENO, stop) {
        Ok(stderr) => Ok((stdout, stderr)),
        Err(e) => {
            // The job starts next, probably at a thread limit: give this
            // worker's slot back first.
            stdout.release();
            Err(e)
        }
    }
}

struct StreamCapture {
    task: std::io::Result<JoinHandle<CaptureMeta>>,
    give_up_at: Arc<OnceLock<Instant>>,
    raw_total: Arc<AtomicU64>,
}

/// What the child gets as its stdout or stderr: a pipe to the pump. If the
/// wrapper's own stream is a pipe whose reader is already gone, it gets that
/// pipe itself, because even its first write must fail like the bare line's.
fn job_stdio(dest_fd: i32) -> Stdio {
    if loses_its_reader_for_good(dest_fd) && poll_fd(dest_fd, 0, 0) & libc::POLLERR != 0 {
        Stdio::inherit()
    } else {
        Stdio::piped()
    }
}

/// Start pumping one child pipe to the wrapper's own fd, capturing a copy to
/// the given file when `capture` is set. There is no pipe if the child
/// inherited the stream; its capture is then empty.
fn start_stream(
    reserved: ReservedPump,
    pipe: Option<OwnedFd>,
    job: u32,
    capture: Option<(Keep, PathBuf)>,
    redactor: &Arc<Redactor>,
) -> (PumpWorker, Option<StreamCapture>) {
    let raw_total = Arc::new(AtomicU64::new(0));
    let (capture_tx, capture) = match capture {
        Some((keep, path)) => {
            let (tx, rx) = mpsc::channel::<Vec<u8>>();
            let give_up_at = Arc::new(OnceLock::new());
            let task = spawn_capture(
                keep,
                path,
                Arc::clone(redactor),
                rx,
                Arc::clone(&give_up_at),
            );
            (
                task.is_ok().then_some(tx),
                Some(StreamCapture {
                    task,
                    give_up_at,
                    raw_total: Arc::clone(&raw_total),
                }),
            )
        }
        None => (None, None),
    };
    let handle = reserved.start(pipe.map(|pipe| {
        set_nonblocking(pipe.as_raw_fd());
        PumpInput {
            pipe,
            job,
            capture_tx,
            raw_total,
        }
    }));
    (handle, capture)
}

/// What the pump has read so far, if the stream is captured.
fn bytes_read(capture: &Option<StreamCapture>) -> u64 {
    let raw_total = capture.as_ref().map(|c| c.raw_total.load(Ordering::SeqCst));
    raw_total.unwrap_or(0)
}

/// Wait for the capture of a stream whose pump has ended: for all of it, or
/// only until `give_up_at` if that is set.
fn join_capture(capture: Option<StreamCapture>, give_up_at: Option<Instant>) -> CaptureMeta {
    let Some(capture) = capture else {
        return CaptureMeta::default();
    };
    if let Some(at) = give_up_at {
        let _ = capture.give_up_at.set(at);
    }
    let bytes_total = capture.raw_total.load(Ordering::SeqCst);
    let mut meta = match capture.task {
        Ok(task) => task.join().unwrap_or_default(),
        Err(e) => CaptureMeta {
            bytes_omitted: bytes_total,
            reason: Some(format!("cannot start capture worker: {e}")),
            ..CaptureMeta::default()
        },
    };
    meta.bytes_total = bytes_total;
    meta
}

fn set_nonblocking(fd: i32) {
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFL);
        if flags >= 0 {
            libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK);
        }
    }
}

/// Raw passthrough pump: bytes go to the parent fd the moment they
/// arrive; capture sees a copy via an unbounded channel. Returning closes the
/// pipe, so the job's next write fails with SIGPIPE. That is also how a write
/// error of the wrapper ends the job. The error itself cannot be passed on,
/// and a job that ends is noticed, while missing output is not.
///
/// `stop` is set only after the job has exited, so everything the job wrote
/// is by then read or in the pipe. A pipe is first in, first out: reading as
/// many bytes as it held after the stop was noticed passes on all of the
/// job's output, however fast a detached child adds more behind it.
fn pump(input: PumpInput, dest_fd: i32, stop: &AtomicBool) -> (PumpEnd, Option<Lost>) {
    let mut lost = None;
    let end = pump_until_end(&input, dest_fd, stop, &mut lost);
    (end, lost)
}

fn pump_until_end(
    input: &PumpInput,
    dest_fd: i32,
    stop: &AtomicBool,
    lost: &mut Option<Lost>,
) -> PumpEnd {
    let src_fd = input.pipe.as_raw_fd();
    let mut buf = vec![0u8; 64 * 1024];
    let watched = loses_its_reader_for_good(dest_fd).then_some(dest_fd);
    // Once the stop is noticed: how much of what the pipe held is still unread.
    let mut unread_at_stop: Option<usize> = None;
    loop {
        if unread_at_stop.is_none() && stop.load(Ordering::SeqCst) {
            unread_at_stop = Some(bytes_in_pipe(src_fd));
        }
        let n = unsafe { libc::read(src_fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len()) };
        if n == 0 {
            return PumpEnd::Eof;
        }
        if n < 0 {
            match std::io::Error::last_os_error().kind() {
                std::io::ErrorKind::WouldBlock if unread_at_stop.is_some() => {
                    return PumpEnd::StillOpen;
                }
                std::io::ErrorKind::WouldBlock => match wait_for_output(src_fd, watched) {
                    Some(Wake::Look) => continue,
                    Some(Wake::ReaderGone) => return end_early(input),
                    None => return PumpEnd::ReadFailed,
                },
                std::io::ErrorKind::Interrupted => continue,
                _ => return PumpEnd::ReadFailed,
            }
        }
        let n = n as usize;
        input.raw_total.fetch_add(n as u64, Ordering::SeqCst);
        // Passthrough first, before any capture work.
        let refused = pass_on(dest_fd, &buf[..n], stop).err();
        if let Some(tx) = &input.capture_tx {
            let _ = tx.send(buf[..n].to_vec());
        }
        if let Some(mut refused) = refused {
            // Without a reader nobody misses the output.
            if refused.error.kind() != std::io::ErrorKind::BrokenPipe {
                refused.bytes += bytes_in_pipe(src_fd) as u64;
                *lost = Some(refused);
            }
            return end_early(input);
        }
        if let Some(unread) = &mut unread_at_stop {
            // Reading on until a byte is newer than the stop, instead of
            // ending at 0, lets a pipe that is closed by now report its EOF.
            match unread.checked_sub(n) {
                Some(rest) => *unread = rest,
                None => return PumpEnd::StillOpen,
            }
        }
    }
}

/// How a pump ends that can pass nothing on any more. Closing the pipe hides
/// whether a detached child holds it, so this looks before.
fn end_early(input: &PumpInput) -> PumpEnd {
    // In this order: once the job has exited, only others can hold the pipe.
    if has_exited(input.job) && poll_fd(input.pipe.as_raw_fd(), 0, 0) & libc::POLLHUP == 0 {
        PumpEnd::StillOpen
    } else {
        PumpEnd::WriteFailed
    }
}

/// Whether the wrapper's child has exited, whoever notices first. It is not
/// reaped here; once the supervisor has done that, the call fails.
fn has_exited(job: u32) -> bool {
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let options = libc::WEXITED | libc::WNOHANG | libc::WNOWAIT;
    let r = unsafe { libc::waitid(libc::P_PID, job, &mut info, options) };
    r < 0 || unsafe { info.si_pid() } != 0
}

fn bytes_in_pipe(fd: i32) -> usize {
    let mut n: libc::c_int = 0;
    unsafe { libc::ioctl(fd, libc::FIONREAD, &mut n) };
    n as usize
}

/// Whether `fd` is the write end of an anonymous pipe. Once that reports
/// POLLERR, its reader is gone and every later write raises SIGPIPE. Nothing
/// else says so: a named pipe can get a new reader, and a write to a closed
/// terminal or to some closed sockets only returns an error.
fn loses_its_reader_for_good(fd: i32) -> bool {
    const PIPEFS_MAGIC: libc::c_long = 0x5049_5045;
    let mut fs: libc::statfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstatfs(fd, &mut fs) } != 0 || fs.f_type as libc::c_long != PIPEFS_MAGIC {
        return false;
    }
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    flags & libc::O_ACCMODE != libc::O_RDONLY
}

/// Poll one descriptor and return what happened: 0 after the timeout, or if
/// it cannot be polled.
fn poll_fd(fd: i32, events: i16, timeout_ms: i32) -> i16 {
    let mut pfd = libc::pollfd {
        fd,
        events,
        revents: 0,
    };
    unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
    pfd.revents
}

enum Wake {
    /// There may be data or EOF to read, or a stop to notice.
    Look,
    /// The reader of the wrapper's own stream is gone, and nothing is unread.
    ReaderGone,
}

/// Wait until `src_fd` has data or EOF, or the pipe `watched` has lost its
/// reader, but at most 100 ms. `None` if they cannot be polled.
fn wait_for_output(src_fd: i32, watched: Option<i32>) -> Option<Wake> {
    let poll_for = |fd, events| libc::pollfd {
        fd,
        events,
        revents: 0,
    };
    // poll skips a negative descriptor.
    let watched = poll_for(watched.unwrap_or(-1), 0);
    let mut fds = [poll_for(src_fd, libc::POLLIN), watched];
    let r = unsafe { libc::poll(fds.as_mut_ptr(), 2, 100) };
    if r < 0 {
        let interrupted = std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted;
        return interrupted.then_some(Wake::Look);
    }
    let [src, watched] = fds.map(|fd| fd.revents);
    if watched & libc::POLLERR != 0 && src == 0 {
        return Some(Wake::ReaderGone);
    }
    Some(Wake::Look)
}

/// Write `data` to the wrapper's own stream, or return what it did not take.
fn pass_on(fd: i32, mut data: &[u8], stop: &AtomicBool) -> Result<(), Lost> {
    while !data.is_empty() {
        let n = unsafe { libc::write(fd, data.as_ptr() as *const libc::c_void, data.len()) };
        if n >= 0 {
            data = &data[n as usize..];
            continue;
        }
        let mut error = std::io::Error::last_os_error();
        match error.kind() {
            std::io::ErrorKind::Interrupted => continue,
            // A full non-blocking stream. The wait also ends when its reader
            // goes away, and the next write then says so.
            std::io::ErrorKind::WouldBlock if !stop.load(Ordering::SeqCst) => {
                poll_fd(fd, libc::POLLOUT, 100);
                continue;
            }
            std::io::ErrorKind::WouldBlock => {
                error = std::io::Error::other("nobody read them in time");
            }
            _ => {}
        }
        let bytes = data.len() as u64;
        return Err(Lost { bytes, error });
    }
    Ok(())
}

/// This run's row, as the wrapper's own writes left it.
#[derive(Clone, Copy, PartialEq)]
enum Record {
    /// Inserted, waiting for the result.
    Open,
    /// Holds this run's result, so events about the result may refer to it.
    Finished,
    /// Never inserted, or without this run's result. Nothing that depends on
    /// the row is attempted.
    Unavailable,
}

/// The alert for a run that outlives its expected duration. It leaves
/// `NotFired` at most once, through [`Observed::fire_long_run`].
enum LongRunAlert {
    /// `due` is `None` for a run without an expected duration.
    NotFired { due: Option<Instant> },
    /// Fired, with nobody to notify.
    Silent,
    /// Fired; this worker sends it while the child runs.
    Sending(JoinHandle<()>),
    /// Fired, but its worker could not start: the alert is queued together
    /// with the events about the result.
    Deferred,
}

/// What happens to the events about a run's result.
#[derive(Clone, Copy, PartialEq)]
enum Dispatch {
    /// Attempt them now, within the post-child budget.
    Send,
    /// Leave them to a later `run` or `flush`: this wrapper is being
    /// interrupted, or cannot start reporter workers.
    QueueOnly,
}

/// One run that has a state directory to be recorded in: what its
/// bookkeeping and reporting steps share.
struct Observed<'a> {
    cfg: &'a Config,
    state: &'a State,
    redactor: &'a Arc<Redactor>,
    me: &'a Liveness,
    run_id: &'a str,
    job_id: &'a str,
    record: Record,
    /// False in metadata-only mode and under an unusable config file.
    reporters_enabled: bool,
    /// `--expected-duration` on the command line asks for the long_run alert
    /// even when the job's events do not list it.
    long_run_implied: bool,
}

impl Observed<'_> {
    fn log_ids(&self) -> [(&'static str, serde_json::Value); 2] {
        [
            ("run_id", serde_json::json!(self.run_id)),
            ("job_id", serde_json::json!(self.job_id)),
        ]
    }

    fn record_child_pid(&self, pid: u32) {
        if self.record == Record::Open {
            let _ = self.state.db.set_child_pid(self.run_id, i64::from(pid));
        }
    }

    /// Events about the result hang off the finished row and need a usable
    /// config.
    fn can_report_result(&self) -> bool {
        self.reporters_enabled && self.record == Record::Finished
    }

    fn reporters_for(&self, event: Event) -> Vec<String> {
        if event == Event::LongRun && self.long_run_implied {
            events::reporters_accepting(self.cfg, self.job_id, event)
        } else {
            events::reporters_for_event(self.cfg, self.job_id, event)
        }
    }

    fn finish(&mut self, outcome: &RunOutcome<'_>) {
        if self.record != Record::Open {
            return;
        }
        let problem = match self.state.db.finish_run(self.run_id, outcome) {
            Ok(true) => {
                self.record = Record::Finished;
                return;
            }
            Ok(false) => "its row is gone or already has a result".to_string(),
            Err(e) => e.to_string(),
        };
        let what = match outcome.end {
            RunEnd::StartFailed { .. } => "start failure",
            _ => "run result",
        };
        warn(format_args!("cannot record {what}: {problem}"));
        self.record = Record::Unavailable;
    }

    /// The child never started: record it and report it as a failure event
    /// with start detail. Returns the reserved exit code.
    fn finish_start_failure(&mut self, code: i32, msg: &str) -> i32 {
        error(msg);
        self.state
            .oplog
            .error("child_start_failed", msg, &self.log_ids());
        let end = RunEnd::StartFailed { code, error: msg };
        let end_ms = now_ms();
        let no_output = CaptureMeta::default();
        self.finish(&RunOutcome {
            end,
            end_ms,
            detached_children: false,
            stdout: &no_output,
            stderr: &no_output,
        });
        self.deliver_events(&[Event::Failure], Dispatch::Send, end_ms);
        end.wrapper_exit()
    }

    /// Fire the long-run alert mid-run, off the supervisor thread so kill
    /// semantics stay timing-independent. The run row is marked whether or
    /// not anything is sent. The worker uses its own DB connection.
    fn fire_long_run(&self) -> LongRunAlert {
        let State { paths, oplog, .. } = self.state;
        oplog.warn(
            "long_run_detected",
            &format!("job {} exceeded its expected duration", self.job_id),
            &[("run_id", serde_json::json!(self.run_id))],
        );
        if self.record != Record::Open {
            return LongRunAlert::Silent;
        }
        let _ = self.state.db.set_long_run_fired(self.run_id);
        if !self.reporters_enabled {
            return LongRunAlert::Silent;
        }
        let reporters = self.reporters_for(Event::LongRun);
        if reporters.is_empty() {
            return LongRunAlert::Silent;
        }
        let db_path = paths.db.clone();
        let cfg = self.cfg.clone();
        let run_id = self.run_id.to_string();
        let job_id = self.job_id.to_string();
        let oplog = oplog.clone();
        let redactor = Arc::clone(self.redactor);
        let worker = crate::worker::spawn("uatu-long-run", move || {
            let Ok(db) = Db::open(&db_path, None) else {
                return;
            };
            let me = liveness::current();
            let now = now_ms();
            let rows: Vec<_> = reporters
                .iter()
                .filter_map(|reporter| {
                    db.insert_claimed_delivery(
                        &run_id,
                        &job_id,
                        Event::LongRun.as_str(),
                        reporter,
                        now,
                        &me,
                    )
                    .ok()
                })
                .collect();
            let sender = Sender::new().ok();
            let ctx = sender
                .as_ref()
                .map(|sender| DeliverCtx::new(&db, &cfg, &oplog, sender, &redactor));
            report::deliver_claimed(&db, ctx.as_ref(), &rows, None);
        });
        match worker {
            Ok(worker) => LongRunAlert::Sending(worker),
            Err(e) => {
                warn(format_args!(
                    "cannot start long-run reporter: {e}; notifications will be queued after the child exits"
                ));
                LongRunAlert::Deferred
            }
        }
    }

    /// Queue and synchronously attempt this run's immediate events first,
    /// then queue its digest membership and opportunistically flush
    /// already-queued deliveries, all within the shared post-child budget.
    /// With [`Dispatch::QueueOnly`], nothing is sent. Reconcile and
    /// retention stay in inspection/maintenance commands: both can scan
    /// unbounded local state and must not delay a completed cron job.
    fn deliver_events(&self, events_to_send: &[Event], dispatch: Dispatch, digest_event_ms: i64) {
        if !self.can_report_result() {
            return;
        }
        let State { paths, db, oplog } = self.state;
        let overall_budget = report::overall_budget();
        let overall_deadline = Instant::now() + overall_budget;
        // Immediate network attempts stay first, but cannot consume the final
        // sliver needed to durably batch this execution into its digest cohort.
        // With the production budget this reserves 250ms; smaller test budgets
        // reserve 10% so immediate alerts retain 90% of the cap.
        let digest_reporters = events::digest_reporters(self.cfg, self.job_id);
        let digest_reserve = if !digest_reporters.is_empty() {
            (overall_budget / 10).min(DIGEST_QUEUE_MAX_RESERVE)
        } else {
            Duration::ZERO
        };
        let immediate_deadline = overall_deadline
            .checked_sub(digest_reserve)
            .unwrap_or(overall_deadline);
        let remaining = |deadline: Instant| deadline.saturating_duration_since(Instant::now());
        let queue_failed = |msg: &str| {
            warn(msg);
            oplog.warn("delivery_queue_failed", msg, &self.log_ids());
        };
        let now = now_ms();
        let mut claimed = Vec::new();

        'immediate: for event in events_to_send {
            for reporter in self.reporters_for(*event) {
                if remaining(overall_deadline).is_zero() {
                    queue_failed(
                        "post-child budget exhausted before all immediate alerts were queued",
                    );
                    break 'immediate;
                }
                let inserted = db.with_deadline(Some(overall_deadline), || {
                    let (run_id, job_id, event) = (self.run_id, self.job_id, event.as_str());
                    match dispatch {
                        Dispatch::QueueOnly => db
                            .enqueue_delivery(run_id, job_id, event, &reporter, now)
                            .map(|_| None),
                        Dispatch::Send => db
                            .insert_claimed_delivery(run_id, job_id, event, &reporter, now, self.me)
                            .map(Some),
                    }
                });
                match inserted {
                    Ok(row) => claimed.extend(row),
                    Err(e) => {
                        queue_failed(&format!("cannot queue immediate alert via {reporter}: {e}"))
                    }
                }
            }
        }

        if dispatch == Dispatch::QueueOnly {
            self.queue_digest(&digest_reporters, digest_event_ms, overall_deadline);
            return;
        }

        let sender = match Sender::new() {
            Ok(s) => Some(s),
            Err(e) => {
                warn(e);
                None
            }
        };
        let ctx = sender
            .as_ref()
            .map(|sender| DeliverCtx::new(db, self.cfg, oplog, sender, self.redactor));
        report::deliver_claimed(db, ctx.as_ref(), &claimed, Some(immediate_deadline));

        // Digest bookkeeping is one transaction across all reporters and
        // happens only after this run's immediate alerts have been attempted.
        self.queue_digest(&digest_reporters, digest_event_ms, overall_deadline);

        // Opportunistic delivery only if the flush lock is free.
        if let Some(ctx) = &ctx
            && !remaining(overall_deadline).is_zero()
            && let Ok(Some(_guard)) = lock::try_acquire(&paths.lock)
        {
            let _ = report::deliver_due(ctx, self.me, Some(overall_deadline));
        }
    }

    fn queue_digest(&self, reporters: &[String], event_ms: i64, overall_deadline: Instant) {
        if reporters.is_empty() {
            return;
        }
        let State { db, oplog, .. } = self.state;
        let failed = |msg: &str| {
            warn(msg);
            oplog.warn("digest_queue_failed", msg, &self.log_ids());
        };
        if overall_deadline
            .saturating_duration_since(Instant::now())
            .is_zero()
        {
            failed("post-child budget exhausted before digest membership could be queued");
            return;
        }
        if let Err(e) = events::queue_digest(
            db,
            self.cfg,
            self.run_id,
            self.job_id,
            event_ms,
            reporters,
            Some(overall_deadline),
        ) {
            failed(&format!("cannot queue run for digest: {e}"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{DeliveryState, RunRow};
    use std::io::Write;

    const OUT: &[u8] = b"out:\0\xff\n";
    const ERR: &[u8] = b"err:\0\xfe\n";

    #[test]
    fn every_ending_has_its_exit_code_and_stored_columns() {
        use RunStatus::{Failure, StartFailed, Success, Timeout};
        use StopCause::{ChildExited, Interrupted, TimedOut};

        let ended = |cause, wait_status| run_end(cause, ExitStatus::from_raw(wait_status));
        let exit = |code: i32| code << 8;
        let not_started = |code| RunEnd::StartFailed { code, error: "why" };
        let term = Some("SIGTERM");
        let hup = Some("SIGHUP");
        // Wrapper exit code, then status, exit_code, signal_no,
        // timeout_fired, interrupted_by, start_error.
        #[rustfmt::skip]
        let endings = [
            (ended(ChildExited, exit(0)),              0,   (Success, Some(0), None, false, None, None)),
            (ended(ChildExited, exit(3)),              3,   (Failure, Some(3), None, false, None, None)),
            (ended(ChildExited, exit(124)),            124, (Failure, Some(124), None, false, None, None)),
            (ended(ChildExited, 9),                    137, (Failure, None, Some(9), false, None, None)),
            (ended(ChildExited, 6 | 0x80),             134, (Failure, None, Some(6), false, None, None)),
            (ended(Interrupted("SIGTERM"), exit(0)),   0,   (Success, Some(0), None, false, term, None)),
            (ended(Interrupted("SIGTERM"), exit(3)),   3,   (Failure, Some(3), None, false, term, None)),
            (ended(Interrupted("SIGHUP"), 15),         143, (Failure, None, Some(15), false, hup, None)),
            (ended(TimedOut, exit(0)),                 124, (Timeout, Some(124), None, true, None, None)),
            (ended(TimedOut, exit(3)),                 124, (Timeout, Some(124), None, true, None, None)),
            (ended(TimedOut, 15),                      124, (Timeout, Some(124), Some(15), true, None, None)),
            (ended(TimedOut, 9),                       124, (Timeout, Some(124), Some(9), true, None, None)),
            (not_started(EXIT_INTERNAL),               125, (StartFailed, Some(125), None, false, None, Some("why"))),
            (not_started(EXIT_NOT_EXECUTABLE),         126, (StartFailed, Some(126), None, false, None, Some("why"))),
            (not_started(EXIT_NOT_FOUND),              127, (StartFailed, Some(127), None, false, None, Some("why"))),
        ];

        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("uatu.db"), None).unwrap();
        for (i, (end, wrapper_exit, columns)) in endings.into_iter().enumerate() {
            let id = format!("R{i}");
            db.insert_fixture_run(&RunRow::fixture(&id, "j", RunStatus::Active, 100))
                .unwrap();
            let finished = db.finish_run(
                &id,
                &RunOutcome {
                    end,
                    end_ms: 200,
                    detached_children: false,
                    stdout: &CaptureMeta::default(),
                    stderr: &CaptureMeta::default(),
                },
            );
            assert!(finished.unwrap(), "{end:?}");
            assert_eq!(end.wrapper_exit(), wrapper_exit, "{end:?}");
            let run = db.get_run(&id).unwrap().unwrap();
            let stored = (
                run.status,
                run.exit_code,
                run.signal_no,
                run.timeout_fired,
                run.interrupted_by.as_deref(),
                run.start_error.as_deref(),
            );
            assert_eq!(stored, columns, "{end:?}");
            assert_eq!((run.end_ms, run.end_is_detection), (Some(200), false));
        }
    }

    // Fault selection exists only in the unit-test binary. Running cmd_run in
    // a subprocess isolates signal registrations and captures real raw fds.
    #[test]
    fn worker_failure_child() {
        let Ok(failure) = std::env::var("UATU_TEST_WORKER_FAILURE") else {
            return;
        };
        let worker = match failure.as_str() {
            "stdout" => "uatu-stdout",
            "stderr" => "uatu-stderr",
            "capture" => "uatu-capture",
            "long-run" => "uatu-long-run",
            _ => panic!("unknown worker"),
        };
        crate::worker::FAIL_NAME.with(|name| name.set(Some(worker)));
        let dir = PathBuf::from(std::env::var_os("UATU_TEST_DIR").unwrap());
        let mode = std::env::var("UATU_TEST_MODE").unwrap();
        let tail = match mode.as_str() {
            "timeout" | "interrupt" | "long-run-interrupt" => "while :; do sleep 1; done",
            "long-run" => "sleep 0.3; exit 37",
            _ => "exit 37",
        };
        let script = format!(
            "trap 'exit 37' TERM; printf 'out:\\000\\377\\n'; printf 'err:\\000\\376\\n' >&2; printf x >> \"$UATU_TEST_MARKER\"; {tail}"
        );
        let code = cmd_run(RunArgs {
            name: Some("worker-failure".into()),
            shell: false,
            state: StateArgs {
                config: Some(dir.join("config.toml")),
                data_dir: Some(dir.join("state")),
            },
            cwd: None,
            env: vec![(
                "UATU_TEST_MARKER".into(),
                dir.join("started").to_string_lossy().into_owned(),
            )],
            timeout: (mode == "timeout").then_some(Duration::from_millis(150)),
            kill_grace: Some(Duration::from_millis(300)),
            expected_duration: mode
                .starts_with("long-run")
                .then_some(Duration::from_millis(20)),
            cmd: vec!["/bin/sh".into(), "-c".into(), script.into()],
        });
        std::process::exit(code);
    }

    /// Run the wrapper with one worker failing to start; returns the single
    /// recorded run.
    fn run_failure(failure: &str, mode: &str) -> (tempfile::TempDir, Db, RunRow) {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("config.toml"),
            if mode.starts_with("long-run") {
                "[global]\nmin_free_bytes = \"0 B\"\n[notify]\nevents = [\"failure\", \"long_run\"]\nreporters = [\"discord.d\"]\n[reporters.discord.d]\nwebhook_url = \"http://127.0.0.1:1/unreachable\"\n"
            } else {
                "[global]\nmin_free_bytes = \"0 B\"\n"
            },
        ).unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "commands::run::tests::worker_failure_child",
                "--nocapture",
            ])
            .env("UATU_TEST_WORKER_FAILURE", failure)
            .env("UATU_TEST_MODE", mode)
            .env("UATU_TEST_DIR", dir.path())
            .env("XDG_CONFIG_HOME", dir.path().join("xdg"))
            .env("UATU_OVERALL_BUDGET_MS", "300")
            .env("UATU_PER_REPORTER_BUDGET_MS", "100")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(8);
        let mut interrupted = false;
        let ready_to_interrupt = || {
            let alert_fired = || {
                std::fs::read_to_string(dir.path().join("state/uatu.jsonl"))
                    .is_ok_and(|log| log.contains("long_run_detected"))
            };
            dir.path().join("started").exists()
                && (mode == "interrupt" || mode == "long-run-interrupt" && alert_fired())
        };
        loop {
            if child.try_wait().unwrap().is_some() {
                break;
            }
            if !interrupted && ready_to_interrupt() {
                assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGTERM) }, 0);
                interrupted = true;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("worker-failure run did not finish: {failure}/{mode}");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let output = child.wait_with_output().unwrap();
        let expected_exit = if mode == "timeout" { 124 } else { 37 };
        assert_eq!(
            output.status.code(),
            Some(expected_exit),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        // The unit-test harness writes its heading before the helper starts;
        // the helper exits directly, leaving the child's bytes as the suffix.
        assert!(output.stdout.ends_with(OUT), "stdout: {:?}", output.stdout);
        assert_eq!(
            output
                .stdout
                .windows(OUT.len())
                .filter(|w| *w == OUT)
                .count(),
            1
        );
        assert_eq!(
            output
                .stderr
                .windows(ERR.len())
                .filter(|w| *w == ERR)
                .count(),
            1
        );
        assert_eq!(
            std::fs::read(dir.path().join("started")).unwrap(),
            b"x",
            "child executed exactly once"
        );
        let db = Db::open(&dir.path().join("state/uatu.db"), None).unwrap();
        let mut runs = db.history(10, None, None).unwrap();
        assert_eq!(runs.len(), 1);
        let run = runs.remove(0);
        assert_eq!(run.exit_code, Some(expected_exit.into()));
        (dir, db, run)
    }

    #[test]
    fn failed_pump_reservation_preserves_output_exit_and_history() {
        for failure in ["stdout", "stderr"] {
            let (_dir, _db, run) = run_failure(failure, "normal");
            let reason = run.stdout.reason.unwrap();
            assert!(reason.contains("cannot start output workers"));
            assert_eq!(run.stdout.bytes_stored, 0);
            assert!(!run.detached_children);
        }
    }

    #[test]
    fn failed_pump_reservation_retains_timeout_and_interruption() {
        for failure in ["stdout", "stderr"] {
            let (_dir, _db, run) = run_failure(failure, "timeout");
            assert!(run.timeout_fired);
            let (_dir, _db, run) = run_failure(failure, "interrupt");
            assert_eq!(run.interrupted_by.as_deref(), Some("SIGTERM"));
        }
    }

    #[test]
    fn failed_second_reservation_ends_the_first_worker() {
        crate::worker::FAIL_NAME.with(|name| name.set(Some("uatu-stderr")));
        // Repeated because a worker that nobody joins may still end in time.
        for _ in 0..50 {
            let stop = Arc::new(AtomicBool::new(false));
            assert!(reserve_pumps(&stop).is_err());
            assert_eq!(Arc::strong_count(&stop), 1, "worker still running");
        }
        crate::worker::FAIL_NAME.with(|name| name.set(None));
    }

    /// Run one pump, already told to stop, to its end; returns that end and the
    /// raw byte total. Other tests fork at any time, and a fork holds copies of
    /// all descriptors until its exec, so no test may rely on this process
    /// having closed the last copy of a pipe end.
    fn run_stopped_pump(pipe: impl Into<OwnedFd>, dest: &impl AsRawFd) -> (PumpEnd, u64) {
        run_pump(pipe, dest, &AtomicBool::new(true))
    }

    fn run_pump(
        pipe: impl Into<OwnedFd>,
        dest: &impl AsRawFd,
        stop: &AtomicBool,
    ) -> (PumpEnd, u64) {
        let pumped = run_pump_for(NOT_A_CHILD, pipe, dest, stop);
        assert!(pumped.lost.is_none(), "{:?}", pumped.lost);
        (pumped.end, pumped.total)
    }

    /// Stands for a job that has exited and was reaped.
    const NOT_A_CHILD: u32 = 1;

    struct Pumped {
        end: PumpEnd,
        lost: Option<Lost>,
        total: u64,
        captured: Vec<u8>,
    }

    fn run_pump_for(
        job: u32,
        pipe: impl Into<OwnedFd>,
        dest: &impl AsRawFd,
        stop: &AtomicBool,
    ) -> Pumped {
        let pipe = pipe.into();
        set_nonblocking(pipe.as_raw_fd());
        let raw_total = Arc::new(AtomicU64::new(0));
        let (tx, rx) = mpsc::channel();
        let input = PumpInput {
            pipe,
            job,
            capture_tx: Some(tx),
            raw_total: Arc::clone(&raw_total),
        };
        let (end, lost) = pump(input, dest.as_raw_fd(), stop);
        Pumped {
            end,
            lost,
            total: raw_total.load(Ordering::SeqCst),
            captured: rx.iter().flatten().collect(),
        }
    }

    /// The write end of a pipe whose reader is gone, also for forks of other
    /// tests.
    fn pipe_without_reader() -> std::io::PipeWriter {
        let (_, dest) = std::io::pipe().unwrap();
        while poll_fd(dest.as_raw_fd(), 0, 10) == 0 {}
        dest
    }

    fn wait_until_read(writer: &impl AsRawFd) {
        while bytes_in_pipe(writer.as_raw_fd()) > 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn stopped_pump_passes_on_everything_already_written_before_eof() {
        // More than one read buffer. A file reads like a pipe whose writers
        // are gone: data, then EOF.
        let data: Vec<u8> = (0..200_000u32).map(|i| i as u8).collect();
        let mut source = tempfile::NamedTempFile::new().unwrap();
        source.write_all(&data).unwrap();
        let source = source.reopen().unwrap();
        let dest = tempfile::NamedTempFile::new().unwrap();
        let (end, total) = run_stopped_pump(source, &dest);
        assert_eq!((end, total), (PumpEnd::Eof, data.len() as u64));
        assert!(std::fs::read(dest.path()).unwrap() == data);
    }

    #[test]
    fn stopped_pump_reports_a_pipe_that_is_still_open() {
        let (reader, mut writer) = std::io::pipe().unwrap();
        writer.write_all(OUT).unwrap();
        let dest = tempfile::NamedTempFile::new().unwrap();
        let (end, total) = run_stopped_pump(reader, &dest);
        assert_eq!((end, total), (PumpEnd::StillOpen, OUT.len() as u64));
        assert_eq!(std::fs::read(dest.path()).unwrap(), OUT);
    }

    #[test]
    fn stopped_pump_passes_on_what_the_pipe_held_but_not_an_endless_writer() {
        // A socket holds more than one read buffer; a pipe does so only when
        // enlarged, which fails once the user has many pipes open.
        let (reader, mut writer) = std::os::unix::net::UnixStream::pair().unwrap();
        let job: Vec<u8> = (0..100_000u32).map(|i| i as u8).collect();
        writer.write_all(&job).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let refill =
            move || while Instant::now() < deadline && writer.write_all(&[b'y'; 4096]).is_ok() {};
        std::thread::spawn(refill);
        // A destination slower than the writer: the source never runs empty.
        let (mut slow_reader, dest) = std::io::pipe().unwrap();
        let output = std::thread::spawn(move || {
            let mut output = Vec::new();
            let mut buf = [0; 16 * 1024];
            while let Ok(n @ 1..) = std::io::Read::read(&mut slow_reader, &mut buf) {
                output.extend_from_slice(&buf[..n]);
                std::thread::sleep(Duration::from_millis(1));
            }
            output
        });
        let (end, total) = run_stopped_pump(reader, &dest);
        drop(dest);
        let output = output.join().unwrap();
        assert_eq!((end, total), (PumpEnd::StillOpen, output.len() as u64));
        assert!(output.starts_with(&job));
        assert!(output.len() < 1 << 20, "read on: {} bytes", output.len());
    }

    #[test]
    fn pump_sleeps_while_its_pipe_is_idle() {
        // The last four always report an event, but none that says that a
        // write would raise SIGPIPE.
        let file = tempfile::tempfile().unwrap();
        let (_open_reader, pipe) = std::io::pipe().unwrap();
        for (name, dest) in [
            ("file", file.into()),
            ("pipe", pipe.into()),
            ("named pipe without a reader", named_pipe_without_reader()),
            ("terminal that is gone", terminal_that_is_gone()),
            ("socket without a reader", socket_without_reader()),
            ("read end of a pipe", read_end_without_writer()),
        ] {
            let (reader, _writer) = std::io::pipe().unwrap();
            let stop = AtomicBool::new(false);
            std::thread::scope(|s| {
                s.spawn(|| {
                    std::thread::sleep(Duration::from_millis(300));
                    stop.store(true, Ordering::SeqCst);
                });
                let before = cpu_time();
                let end = run_pump(reader, &dest, &stop);
                assert_eq!(end, (PumpEnd::StillOpen, 0), "{name}");
                assert!(stop.load(Ordering::SeqCst), "{name}: ended early");
                let used = cpu_time() - before;
                assert!(used < Duration::from_millis(20), "{name}: {used:?} of CPU");
            });
        }
    }

    fn cpu_time() -> Duration {
        let mut t = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        let r = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut t) };
        assert_eq!(r, 0);
        Duration::new(t.tv_sec as u64, t.tv_nsec as u32)
    }

    fn named_pipe_without_reader() -> OwnedFd {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fifo");
        let c_path = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
        let mut both_ends = std::fs::OpenOptions::new();
        let both_ends = both_ends.read(true).write(true).open(&path).unwrap();
        let writer = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        drop(both_ends);
        while poll_fd(writer.as_raw_fd(), 0, 10) & libc::POLLERR == 0 {}
        writer.into()
    }

    /// Both sides are closed on exec, unlike with openpty: the child of another
    /// test would keep the terminal open.
    fn terminal_that_is_gone() -> OwnedFd {
        use std::os::fd::FromRawFd;
        let mut both = std::fs::OpenOptions::new();
        let master = both.read(true).write(true).open("/dev/ptmx").unwrap();
        let terminal = unsafe {
            assert_eq!(libc::unlockpt(master.as_raw_fd()), 0);
            let flags = libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC;
            libc::ioctl(master.as_raw_fd(), libc::TIOCGPTPEER, flags)
        };
        assert!(terminal >= 0);
        let terminal = unsafe { OwnedFd::from_raw_fd(terminal) };
        drop(master);
        while poll_fd(terminal.as_raw_fd(), 0, 10) & libc::POLLHUP == 0 {}
        terminal
    }

    fn socket_without_reader() -> OwnedFd {
        let (socket, _) = std::os::unix::net::UnixStream::pair().unwrap();
        while poll_fd(socket.as_raw_fd(), 0, 10) & libc::POLLHUP == 0 {}
        socket.into()
    }

    fn read_end_without_writer() -> OwnedFd {
        let (reader, _) = std::io::pipe().unwrap();
        while poll_fd(reader.as_raw_fd(), 0, 10) & libc::POLLHUP == 0 {}
        reader.into()
    }

    #[test]
    fn pump_without_a_reader_closes_its_pipe_and_captures_what_it_read() {
        let (reader, mut writer) = std::io::pipe().unwrap();
        writer.write_all(OUT).unwrap();
        let dest = pipe_without_reader();
        let pumped = run_pump_for(NOT_A_CHILD, reader, &dest, &AtomicBool::new(true));
        assert_eq!(pumped.total, OUT.len() as u64);
        assert_eq!(pumped.captured, OUT);
        assert!(pumped.lost.is_none());
        let deadline = Instant::now() + Duration::from_secs(10);
        while writer.write(b"x").is_ok() {
            assert!(Instant::now() < deadline, "read end still open");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn job_that_exits_with_its_last_output_unread_is_not_detached() {
        let (reader, mut writer) = std::io::pipe().unwrap();
        writer.write_all(OUT).unwrap();
        drop(writer);
        // Until no fork of another test holds the write end either.
        while poll_fd(reader.as_raw_fd(), 0, 10) & libc::POLLHUP == 0 {}
        let dest = pipe_without_reader();
        let pumped = run_pump_for(NOT_A_CHILD, reader, &dest, &AtomicBool::new(false));
        assert_eq!(pumped.end, PumpEnd::WriteFailed);
        assert_eq!(pumped.captured, OUT);
    }

    #[test]
    fn unread_output_goes_before_a_missing_reader() {
        let (reader, mut writer) = std::io::pipe().unwrap();
        let dest = pipe_without_reader();
        let wait = || wait_for_output(reader.as_raw_fd(), Some(dest.as_raw_fd())).unwrap();
        assert!(matches!(wait(), Wake::ReaderGone));
        writer.write_all(OUT).unwrap();
        assert!(matches!(wait(), Wake::Look));
    }

    #[test]
    fn losing_the_reader_ends_an_idle_pump_and_tells_a_job_from_a_detached_child() {
        let mut job = Command::new("sleep").arg("60").spawn().unwrap();
        let dest = pipe_without_reader();
        let stop = AtomicBool::new(false);
        let mut ends = Vec::new();
        std::thread::scope(|s| {
            // Only for a pump that does not end by itself.
            let watchdog = s.spawn(|| {
                std::thread::park_timeout(Duration::from_secs(5));
                stop.store(true, Ordering::SeqCst);
            });
            for job in [job.id(), NOT_A_CHILD] {
                for output in [b"".as_slice(), OUT] {
                    let (reader, mut writer) = std::io::pipe().unwrap();
                    writer.write_all(output).unwrap();
                    ends.push(run_pump_for(job, reader, &dest, &stop).end);
                }
            }
            assert!(
                !stop.load(Ordering::SeqCst),
                "waited for the stop: {ends:?}"
            );
            watchdog.thread().unpark();
        });
        // A job that exited, before and after it is reaped.
        job.kill().unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !has_exited(job.id()) {
            assert!(Instant::now() < deadline, "the zombie was not noticed");
            std::thread::sleep(Duration::from_millis(1));
        }
        job.wait().unwrap();
        assert!(has_exited(job.id()));
        let expected = [
            PumpEnd::WriteFailed,
            PumpEnd::WriteFailed,
            PumpEnd::StillOpen,
            PumpEnd::StillOpen,
        ];
        assert_eq!(ends, expected);
    }

    #[test]
    fn unread_output_is_lost_too_when_a_write_fails() {
        // A socket holds more than one read buffer.
        let (reader, mut writer) = std::os::unix::net::UnixStream::pair().unwrap();
        let output: Vec<u8> = (0..100_000u32).map(|i| i as u8).collect();
        writer.write_all(&output).unwrap();
        let dest = std::fs::File::create("/dev/full").unwrap();
        let pumped = run_pump_for(NOT_A_CHILD, reader, &dest, &AtomicBool::new(true));
        assert_eq!(pumped.end, PumpEnd::StillOpen);
        let lost = pumped.lost.unwrap();
        assert_eq!(lost.error.raw_os_error(), Some(libc::ENOSPC));
        assert_eq!(lost.bytes, 100_000);
        assert!(pumped.total < 100_000, "all in one read");
        assert_eq!(pumped.captured.len() as u64, pumped.total);
        assert!(output.starts_with(&pumped.captured));
    }

    #[test]
    fn a_reader_that_never_reads_is_given_up_at_the_stop_and_costs_no_cpu() {
        let (dest_reader, mut dest) = std::io::pipe().unwrap();
        set_nonblocking(dest.as_raw_fd());
        while dest.write(&[b'.'; 4096]).is_ok() {}
        let (reader, mut writer) = std::io::pipe().unwrap();
        writer.write_all(OUT).unwrap();
        let stop = AtomicBool::new(false);
        std::thread::scope(|s| {
            let stopper = s.spawn(|| {
                wait_until_read(&writer);
                std::thread::sleep(Duration::from_millis(300));
                stop.store(true, Ordering::SeqCst);
                std::thread::park_timeout(Duration::from_secs(5));
                drop(dest_reader); // ends a pump that ignores the stop
            });
            let before = cpu_time();
            let pumped = run_pump_for(NOT_A_CHILD, reader, &dest, &stop);
            let used = cpu_time() - before;
            stopper.thread().unpark();
            assert!(stop.load(Ordering::SeqCst), "gave up early");
            assert!(used < Duration::from_millis(20), "{used:?} of CPU");
            assert_eq!(pumped.end, PumpEnd::StillOpen);
            assert_eq!(pumped.lost.unwrap().bytes, OUT.len() as u64);
            assert_eq!(pumped.captured, OUT);
        });
    }

    #[test]
    fn a_reader_that_leaves_an_idle_job_later_is_noticed() {
        let (dest_reader, dest) = std::io::pipe().unwrap();
        let (reader, _writer) = std::io::pipe().unwrap();
        let stop = AtomicBool::new(false);
        std::thread::scope(|s| {
            let reader_and_watchdog = s.spawn(|| {
                // Longer than one wait of the pump.
                std::thread::sleep(Duration::from_millis(250));
                drop(dest_reader);
                std::thread::park_timeout(Duration::from_secs(5));
                stop.store(true, Ordering::SeqCst);
            });
            assert_eq!(run_pump(reader, &dest, &stop), (PumpEnd::StillOpen, 0));
            assert!(!stop.load(Ordering::SeqCst), "only ended by the stop");
            reader_and_watchdog.thread().unpark();
        });
    }

    #[test]
    fn pump_waits_for_a_full_non_blocking_destination_until_its_reader_leaves() {
        for reader_leaves in [false, true] {
            let (mut dest_reader, mut dest) = std::io::pipe().unwrap();
            set_nonblocking(dest.as_raw_fd());
            while dest.write(&[b'.'; 4096]).is_ok() {}
            let filled = bytes_in_pipe(dest.as_raw_fd());
            let (reader, mut writer) = std::io::pipe().unwrap();
            writer.write_all(OUT).unwrap();
            let watcher = std::thread::spawn(move || {
                // The pump has its chunk and can only wait for the reader now.
                wait_until_read(&writer);
                std::thread::sleep(Duration::from_millis(50));
                let mut output = Vec::new();
                if !reader_leaves {
                    drop(writer);
                    let all = (filled + OUT.len()) as u64;
                    let mut reader = std::io::Read::take(&mut dest_reader, all);
                    std::io::Read::read_to_end(&mut reader, &mut output).unwrap();
                }
                output
            });
            let pumped = run_pump_for(NOT_A_CHILD, reader, &dest, &AtomicBool::new(false));
            drop(dest); // ends the reader if something is missing
            let output = watcher.join().unwrap();
            assert!(pumped.lost.is_none(), "{:?}", pumped.lost);
            assert_eq!(pumped.captured, OUT);
            if reader_leaves {
                assert_ne!(pumped.end, PumpEnd::Eof);
            } else {
                assert_eq!(pumped.end, PumpEnd::Eof);
                assert!(output.ends_with(OUT));
            }
        }
    }

    #[test]
    fn pump_reports_a_source_it_cannot_read() {
        // A directory polls as ready and fails every read with EISDIR.
        let source = std::fs::File::open("/").unwrap();
        let dest = tempfile::NamedTempFile::new().unwrap();
        let (end, total) = run_stopped_pump(source, &dest);
        assert_eq!((end, total), (PumpEnd::ReadFailed, 0));
    }

    #[test]
    fn failed_capture_workers_preserve_output_and_record_omitted_bytes() {
        let (_dir, _db, run) = run_failure("capture", "normal");
        for meta in [&run.stdout, &run.stderr] {
            assert_eq!(meta.bytes_total, OUT.len() as u64);
            assert_eq!(meta.bytes_stored, 0);
            assert_eq!(meta.bytes_omitted, meta.bytes_total);
            let reason = meta.reason.as_deref().unwrap();
            assert!(reason.contains("cannot start capture worker"));
            assert!(meta.path.is_none());
        }
    }

    #[test]
    fn failed_long_run_worker_queues_every_event_after_child_exit() {
        for (mode, interrupted_by) in [("long-run", None), ("long-run-interrupt", Some("SIGTERM"))]
        {
            let (_dir, db, run) = run_failure("long-run", mode);
            assert!(run.long_run_fired);
            assert_eq!(run.interrupted_by.as_deref(), interrupted_by);
            let deliveries = db.deliveries_for_run(&run.run_id).unwrap();
            let events: Vec<_> = deliveries.iter().map(|d| d.event.as_str()).collect();
            assert_eq!(events, ["failure", "long_run"], "{mode}");
            for delivery in &deliveries {
                assert_eq!(delivery.state, DeliveryState::Queued);
                assert_eq!(
                    delivery.attempt_count, 0,
                    "failed worker must not trigger synchronous network work"
                );
            }
        }
    }
}
