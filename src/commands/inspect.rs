//! `uatu history` / `show` / `status`: reconcile (enqueue-only,
//! never send), then render human or JSON output. Under an unusable config
//! they only render.

use clap::builder::{PossibleValuesParser, TypedValueParser};
use serde_json::json;

use crate::commands::{CmdResult, Inspected, StateArgs};
use crate::db::{CaptureMeta, DeliveryRow, DeliveryState, RunRow, RunStatus};
use crate::reconcile;
use crate::util::{
    ellipsize, error, format_duration_ms, now_ms, out, outln, rfc3339, stderr_line, warn,
};

#[derive(clap::Args)]
pub struct HistoryArgs {
    #[command(flatten)]
    pub state: StateArgs,
    /// Maximum runs to show
    #[arg(long, default_value_t = 20)]
    pub limit: usize,
    /// Filter by job id
    #[arg(long, value_name = "SLUG")]
    pub job: Option<String>,
    /// Filter by status
    #[arg(long, value_parser = status_parser())]
    pub status: Option<RunStatus>,
    /// JSON output (stable, additive-only)
    #[arg(long)]
    pub json: bool,
}

fn status_parser() -> impl TypedValueParser<Value = RunStatus> {
    PossibleValuesParser::new(RunStatus::NAMES.iter().copied())
        .map(|name| RunStatus::parse(&name).expect("one of the possible values"))
}

#[derive(clap::Args)]
pub struct ShowArgs {
    /// Run id or unique prefix (≥4 chars)
    #[arg(value_name = "RUN_ID", value_parser = parse_run_prefix)]
    pub run_id: String,
    #[command(flatten)]
    pub state: StateArgs,
    /// Print captured stdout after the metadata
    #[arg(long)]
    pub stdout: bool,
    /// Print captured stderr after the metadata
    #[arg(long)]
    pub stderr: bool,
    /// JSON output (stable, additive-only)
    #[arg(long)]
    pub json: bool,
}

fn parse_run_prefix(s: &str) -> Result<String, String> {
    if s.len() < 4 {
        return Err("run id prefix must be at least 4 characters".to_string());
    }
    Ok(s.to_string())
}

#[derive(clap::Args)]
pub struct StatusArgs {
    #[command(flatten)]
    pub state: StateArgs,
    /// JSON output (stable, additive-only)
    #[arg(long)]
    pub json: bool,
}

/// Open state and reconcile stale runs before rendering; enqueue only. A run
/// is marked stale once, so without a config to name the reporters its alert
/// would be lost: it stays active until the config is repaired.
fn open_reconciled(args: &StateArgs) -> Result<Inspected, String> {
    let opened = args.open_to_inspect()?;
    if let Some(cfg) = &opened.config
        && let Err(e) = reconcile::reconcile(&opened.state.db, cfg, &opened.state.oplog)
    {
        warn(format_args!("reconcile failed: {e}"));
    }
    Ok(opened)
}

/// JSON encoding: RFC3339 UTC timestamps, integer-ms durations,
/// snake_case enums, integers for byte counts, null for absent — pinned.
fn run_json(r: &RunRow) -> serde_json::Value {
    let argv: serde_json::Value = r
        .argv_json
        .as_deref()
        .and_then(|j| serde_json::from_str(j).ok())
        .unwrap_or(serde_json::Value::Null);
    let env_names: serde_json::Value = r
        .env_names_json
        .as_deref()
        .and_then(|j| serde_json::from_str(j).ok())
        .unwrap_or_else(|| json!([]));
    let capture = |m: &CaptureMeta| {
        json!({
            "path": m.path,
            "bytes_total": m.bytes_total,
            "bytes_stored": m.bytes_stored,
            "bytes_omitted": m.bytes_omitted,
            "reason": m.reason,
        })
    };
    json!({
        "run_id": r.run_id,
        "job_id": r.job_id,
        "job_id_inferred": r.job_id_inferred,
        "mode": r.mode,
        "argv": argv,
        "shell_cmd": r.shell_cmd,
        "cwd": r.cwd,
        "env_names": env_names,
        "host": r.host,
        "schedule_label": r.schedule_label,
        "status": r.status.as_str(),
        "started_at": rfc3339(r.start_ms),
        "ended_at": r.end_ms.map(rfc3339),
        "end_is_detection_time": r.end_is_detection,
        "duration_ms": r.duration_ms(),
        "exit_code": r.exit_code,
        "signal": r.signal_no,
        "timeout_fired": r.timeout_fired,
        "interrupted_by": r.interrupted_by,
        "start_error": r.start_error,
        "wrapper_pid": r.wrapper.pid,
        "child_pid": r.child_pid,
        "expected_duration_ms": r.expected_duration_ms,
        "long_run_fired": r.long_run_fired,
        "detached_children": r.detached_children,
        "stdout": capture(&r.stdout),
        "stderr": capture(&r.stderr),
        "output_pruned_at": r.output_pruned_ms.map(rfc3339),
    })
}

fn delivery_json(d: &DeliveryRow) -> serde_json::Value {
    json!({
        "id": d.id,
        "event": d.event,
        "reporter": d.reporter,
        "state": d.state,
        "attempt_count": d.attempt_count,
        "created_at": rfc3339(d.created_ms),
        "next_attempt_at": d.next_attempt_ms.map(rfc3339),
        "delivered_at": d.delivered_ms.map(rfc3339),
        "last_error": d.last_error,
        "digest_period": d.digest_period,
        "digest_window_start_at": d.digest_start_ms.map(rfc3339),
        "digest_window_end_at": d.digest_end_ms.map(rfc3339),
    })
}

fn print_json(value: &impl serde::Serialize) {
    outln!(
        "{}",
        serde_json::to_string_pretty(value).unwrap_or_default()
    );
}

fn exit_label(r: &RunRow) -> String {
    match (&r.exit_code, &r.signal_no) {
        (Some(c), _) => c.to_string(),
        (None, Some(s)) => format!("sig {s}"),
        _ => "-".to_string(),
    }
}

fn duration_label(r: &RunRow) -> String {
    r.child_duration_ms()
        .map_or_else(|| "-".to_string(), format_duration_ms)
}

fn pid_label(pid: Option<i64>) -> String {
    pid.map_or_else(|| "-".to_string(), |p| p.to_string())
}

/// Identity-fragmentation hint: a basename is flagged once more
/// than the threshold of distinct inferred ids used it within the window.
const FRAGMENTATION_WINDOW_DAYS: i64 = 30;
const FRAGMENTATION_THRESHOLD: i64 = 10;

pub fn cmd_history(args: HistoryArgs) -> CmdResult {
    let opened = open_reconciled(&args.state)?;
    let db = &opened.state.db;
    let runs = db
        .history(args.limit, args.job.as_deref(), args.status)
        .map_err(|e| format!("cannot read history: {e}"))?;

    if args.json {
        print_json(&runs.iter().map(run_json).collect::<Vec<_>>());
        return Ok(0);
    }
    if runs.is_empty() {
        outln!("no runs recorded");
        return Ok(0);
    }
    outln!(
        "{:<26}  {:<24}  {:<12}  {:<20}  {:>10}  {:>6}",
        "RUN ID",
        "JOB",
        "STATUS",
        "STARTED (UTC)",
        "DURATION",
        "EXIT"
    );
    for r in &runs {
        outln!(
            "{:<26}  {:<24}  {:<12}  {:<20}  {:>10}  {:>6}",
            r.run_id,
            ellipsize(&r.job_id, 24),
            r.status.as_str(),
            rfc3339(r.start_ms),
            duration_label(r),
            exit_label(r),
        );
    }

    // Identity-fragmentation hint.
    let since_ms = now_ms() - FRAGMENTATION_WINDOW_DAYS * 86_400_000;
    for (basename, count) in db
        .fragmentation_hints(since_ms, FRAGMENTATION_THRESHOLD)
        .unwrap_or_default()
    {
        outln!(
            "note: {count} distinct inferred job ids share the basename \"{basename}\" in the last {FRAGMENTATION_WINDOW_DAYS} days; \
jobs with variable arguments should pass --name to keep one history"
        );
    }
    Ok(0)
}

pub fn cmd_show(args: ShowArgs) -> CmdResult {
    let opened = open_reconciled(&args.state)?;
    let db = &opened.state.db;

    let run_id = match db
        .resolve_run_prefix(&args.run_id)
        .map_err(|e| e.to_string())?
    {
        Ok(id) => id,
        Err(candidates) if candidates.is_empty() => {
            return Err(format!("no run matches {:?}", args.run_id));
        }
        Err(candidates) => {
            error(format_args!(
                "ambiguous run id prefix {:?}; candidates:",
                args.run_id
            ));
            for c in candidates {
                stderr_line(format_args!("  {c}"));
            }
            return Ok(1);
        }
    };
    let Some(run) = db
        .get_run(&run_id)
        .map_err(|e| format!("cannot read run {run_id}: {e}"))?
    else {
        return Err(format!("run {run_id} not found"));
    };
    let deliveries = db
        .deliveries_for_run(&run_id)
        .map_err(|e| format!("cannot read deliveries of run {run_id}: {e}"))?;

    let read_stream = |meta: &CaptureMeta| -> Option<String> {
        let bytes = std::fs::read(meta.path.as_deref()?).ok()?;
        Some(String::from_utf8_lossy(&bytes).into_owned())
    };
    let wanted = [
        (args.stdout, "stdout", &run.stdout),
        (args.stderr, "stderr", &run.stderr),
    ];

    if args.json {
        let mut v = run_json(&run);
        v["deliveries"] = deliveries.iter().map(delivery_json).collect();
        for (_, name, meta) in wanted.iter().filter(|(wanted, ..)| *wanted) {
            v[format!("{name}_content")] = json!(read_stream(meta));
        }
        print_json(&v);
        return Ok(0);
    }

    outln!("run:        {}", run.run_id);
    outln!(
        "job:        {}{}",
        run.job_id,
        if run.job_id_inferred {
            " (inferred)"
        } else {
            ""
        }
    );
    outln!("status:     {} ({})", run.status, run.status_detail());
    outln!("mode:       {}", run.mode);
    if let Some(argv) = &run.argv_json {
        outln!("argv:       {argv}");
    }
    if let Some(sh) = &run.shell_cmd {
        outln!("shell cmd:  {sh}");
    }
    if let Some(cwd) = &run.cwd {
        outln!("cwd:        {cwd}");
    }
    if let Some(env) = &run.env_names_json {
        outln!("env names:  {env}");
    }
    outln!("host:       {}", run.host);
    if let Some(label) = &run.schedule_label {
        outln!("schedule:   {label}");
    }
    outln!("started:    {}", rfc3339(run.start_ms));
    if let Some(end) = run.end_ms {
        let label = if run.end_is_detection {
            " (stale detection time, not actual end)"
        } else {
            ""
        };
        outln!("ended:      {}{label}", rfc3339(end));
    }
    outln!("duration:   {}", duration_label(&run));
    outln!("exit:       {}", exit_label(&run));
    if run.timeout_fired {
        outln!("timeout:    fired (TERM-then-KILL applied)");
    }
    if let Some(by) = &run.interrupted_by {
        outln!("interrupted by: {by}");
    }
    if let Some(err) = &run.start_error {
        outln!("start error: {err}");
    }
    outln!(
        "wrapper pid: {}   child pid: {}",
        run.wrapper.pid,
        pid_label(run.child_pid)
    );
    if run.long_run_fired {
        outln!("long_run:   alert fired mid-run");
    }
    if run.detached_children {
        outln!("detached:   child processes still held the output pipe at exit");
    }
    for (name, m) in [("stdout", &run.stdout), ("stderr", &run.stderr)] {
        outln!(
            "{name}:     {} produced, {} stored, {} omitted{}{}",
            m.bytes_total,
            m.bytes_stored,
            m.bytes_omitted,
            m.reason
                .as_deref()
                .map(|r| format!(" (degraded: {r})"))
                .unwrap_or_default(),
            m.path
                .as_deref()
                .map(|p| format!(" — {p}"))
                .unwrap_or_default(),
        );
    }
    if let Some(pruned) = run.output_pruned_ms {
        outln!("output pruned at: {}", rfc3339(pruned));
    }
    if !deliveries.is_empty() {
        outln!("deliveries:");
        for d in &deliveries {
            outln!(
                "  - event={} reporter={} state={} attempts={}{}{}{}{}",
                d.event,
                d.reporter,
                d.state,
                d.attempt_count,
                d.delivered_ms
                    .map(|m| format!(" delivered_at={}", rfc3339(m)))
                    .unwrap_or_default(),
                d.next_attempt_ms
                    .filter(|_| d.state == DeliveryState::Queued)
                    .map(|m| format!(" next_attempt_at={}", rfc3339(m)))
                    .unwrap_or_default(),
                match (&d.digest_period, d.digest_start_ms, d.digest_end_ms) {
                    (Some(period), Some(start), Some(end)) => {
                        format!(" digest={}({}..{})", period, rfc3339(start), rfc3339(end))
                    }
                    _ => String::new(),
                },
                d.last_error
                    .as_deref()
                    .map(|e| format!(" last_error={e:?}"))
                    .unwrap_or_default(),
            );
        }
    }
    for (_, name, meta) in wanted.iter().filter(|(wanted, ..)| *wanted) {
        outln!("--- {name} ---");
        out!("{}", read_stream(meta).unwrap_or_default());
    }
    Ok(0)
}

pub fn cmd_status(args: StatusArgs) -> CmdResult {
    let opened = open_reconciled(&args.state)?;
    let db = &opened.state.db;

    let with_status = |status: RunStatus| {
        db.runs_with_status(status)
            .map_err(|e| format!("cannot read {status} runs: {e}"))
    };
    let mut runs = with_status(RunStatus::Active)?;
    runs.extend(with_status(RunStatus::Stale)?);

    if args.json {
        print_json(&runs.iter().map(run_json).collect::<Vec<_>>());
        return Ok(0);
    }
    if runs.is_empty() {
        outln!("no active or stale runs");
        return Ok(0);
    }
    outln!(
        "{:<24}  {:<26}  {:>8}  {:>8}  {:<20}  {:>10}  STATE",
        "JOB",
        "RUN ID",
        "WPID",
        "CPID",
        "STARTED (UTC)",
        "AGE"
    );
    let now = now_ms();
    for r in &runs {
        outln!(
            "{:<24}  {:<26}  {:>8}  {:>8}  {:<20}  {:>10}  {}",
            ellipsize(&r.job_id, 24),
            r.run_id,
            r.wrapper.pid,
            pid_label(r.child_pid),
            rfc3339(r.start_ms),
            format_duration_ms((now - r.start_ms).max(0) as u64),
            if r.status == RunStatus::Stale {
                "STALE"
            } else {
                "active"
            },
        );
    }
    Ok(0)
}
