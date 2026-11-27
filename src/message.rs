//! Notification content (SPEC §8) and its rendering per reporter kind:
//! Discord embeds and SMTP plain text. Per-run alerts and `notify test`
//! messages are built here; digest bodies come from `digest`.

use crate::config::{ReporterRef, SmtpCfg, discord_message_cap, smtp_message_cap};
use crate::db::RunRow;
use crate::digest::{self, DigestMsgCtx};
use crate::events::Event;
use crate::util::{ellipsize, format_duration_ms, rfc3339};

pub enum Notification<'a> {
    Run(&'a MsgCtx<'a>),
    Digest(&'a DigestMsgCtx<'a>),
    /// `notify test` (SPEC §3): visually distinct and carrying host + config
    /// path so environments are distinguishable.
    Test {
        reporter: &'a str,
        host: &'a str,
        config_path: &'a str,
    },
}

pub enum Rendered<'r> {
    Discord {
        webhook_url: &'r str,
        payload: serde_json::Value,
    },
    Email {
        smtp: &'r SmtpCfg,
        subject: String,
        body: String,
    },
}

impl Notification<'_> {
    pub fn render<'r>(&self, reporter: ReporterRef<'r>) -> Rendered<'r> {
        match reporter {
            ReporterRef::Discord(d) => Rendered::Discord {
                webhook_url: &d.webhook_url,
                payload: match self {
                    Notification::Run(ctx) => discord_payload(ctx, d.max_message_chars),
                    Notification::Digest(ctx) => {
                        let (title, description) = digest::discord_digest(ctx, d.max_message_chars);
                        discord_embed(title, description, digest::DISCORD_COLOR)
                    }
                    Notification::Test {
                        reporter,
                        host,
                        config_path,
                    } => test_discord_payload(reporter, host, config_path),
                },
            },
            ReporterRef::Smtp(s) => {
                let (subject, body) = match self {
                    Notification::Run(ctx) => email_message(ctx, s.max_message_chars),
                    Notification::Digest(ctx) => {
                        digest::digest_email_message(ctx, s.max_message_chars)
                    }
                    Notification::Test {
                        reporter,
                        host,
                        config_path,
                    } => test_email_message(reporter, host, config_path),
                };
                Rendered::Email {
                    smtp: s,
                    subject,
                    body,
                }
            }
        }
    }
}

/// The webhook body uatu posts: one embed.
fn discord_embed(title: String, description: String, color: u32) -> serde_json::Value {
    serde_json::json!({
        "embeds": [{
            "title": title,
            "description": description,
            "color": color,
        }]
    })
}

pub struct MsgCtx<'a> {
    run: &'a RunRow,
    event: Event,
    host: &'a str,
    /// `Some((event_ms, now_ms))` when this delivery is delayed/retried.
    delayed: Option<(i64, i64)>,
    /// Redacted output tails for failure notifications (stdout, stderr).
    snippets: Option<(String, String)>,
    output_files: Vec<String>,
}

/// How much of each captured stream is read for a notification; rendering
/// cuts it further to what fits the reporter's message cap.
const TAIL_READ_BYTES: usize = 8 * 1024;

/// The last `TAIL_READ_BYTES` of a captured (already redacted) output file.
fn read_tail(path: Option<&str>) -> String {
    let Some(path) = path else {
        return String::new();
    };
    let Ok(data) = std::fs::read(path) else {
        return String::new();
    };
    let start = data.len().saturating_sub(TAIL_READ_BYTES);
    String::from_utf8_lossy(&data[start..]).into_owned()
}

impl<'a> MsgCtx<'a> {
    /// A notification about `run`, with what its stored output contributes:
    /// the redacted tails when `include_tails`, and the output files still on
    /// disk. Pruned output yields neither.
    pub fn for_run(
        run: &'a RunRow,
        event: Event,
        host: &'a str,
        delayed: Option<(i64, i64)>,
        include_tails: bool,
    ) -> Self {
        let output_kept = run.output_pruned_ms.is_none();
        let snippets = (include_tails && output_kept).then(|| {
            (
                read_tail(run.stdout.path.as_deref()),
                read_tail(run.stderr.path.as_deref()),
            )
        });
        let output_files = [&run.stdout.path, &run.stderr.path]
            .into_iter()
            .flatten()
            .filter(|p| output_kept && std::path::Path::new(p).exists())
            .cloned()
            .collect();
        MsgCtx {
            run,
            event,
            host,
            delayed,
            snippets,
            output_files,
        }
    }
}

fn event_color(event: Event, run: &RunRow) -> u32 {
    match event {
        Event::Success | Event::Recovery => 0x2ECC71, // green
        Event::Failure if run.timeout_fired => 0xE67E22, // orange (timeout)
        Event::Failure => 0xE74C3C,                   // red
        Event::LongRun => 0xF1C40F,                   // yellow
        Event::Stale => 0x95A5A6,                     // grey
        Event::Digest => digest::DISCORD_COLOR,
    }
}

fn delayed_line(delayed: Option<(i64, i64)>) -> Option<String> {
    delayed.map(|(event_ms, now_ms)| {
        format!(
            "DELAYED NOTIFICATION: event occurred at {}, delivered at {}",
            rfc3339(event_ms),
            rfc3339(now_ms)
        )
    })
}

fn common_lines(ctx: &MsgCtx) -> Vec<String> {
    let run = ctx.run;
    let mut lines = vec![
        format!("host: {}", ctx.host),
        format!("run: {}", run.run_id),
        format!("status: {} ({})", run.status, run.status_detail()),
    ];
    if let Some(label) = &run.schedule_label {
        lines.push(format!("schedule: {label}"));
    }
    if let Some(d) = run.child_duration_ms() {
        lines.push(format!("duration: {}", format_duration_ms(d)));
    }
    if ctx.event == Event::Stale {
        lines.push(format!(
            "marked stale at: {} (detection time, not actual end)",
            rfc3339(run.end_ms.unwrap_or(run.start_ms))
        ));
    }
    if ctx.event == Event::LongRun
        && let Some(exp) = run.expected_duration_ms
    {
        lines.push(format!(
            "still running past expected duration ({})",
            format_duration_ms(exp.max(0) as u64)
        ));
    }
    if let Some(by) = &run.interrupted_by {
        lines.push(format!("wrapper interrupted by: {by}"));
    }
    lines
}

/// Discord embed payload (SPEC §8). Status-colored, Discord timestamp markup,
/// capped to `max_message_chars`.
fn discord_payload(ctx: &MsgCtx, max_message_chars: Option<usize>) -> serde_json::Value {
    let run = ctx.run;
    let cap = discord_message_cap(max_message_chars);
    let title = format!("{}: {}", ctx.event.as_str().to_uppercase(), run.job_id);

    let mut desc_lines = Vec::new();
    if let Some(d) = delayed_line(ctx.delayed) {
        desc_lines.push(format!("⏰ {d}"));
    }
    desc_lines.extend(common_lines(ctx));
    desc_lines.push(format!("started: <t:{}:F>", run.start_ms / 1000));
    let mut description = desc_lines.join("\n");

    if let Some((out, err)) = &ctx.snippets
        && let Some(each) = tail_chars_each(cap, &description, 900)
    {
        if !out.is_empty() {
            description.push_str(&format!(
                "\nstdout (tail):\n```\n{}\n```",
                tail_chars(out, each)
            ));
        }
        if !err.is_empty() {
            description.push_str(&format!(
                "\nstderr (tail):\n```\n{}\n```",
                tail_chars(err, each)
            ));
        }
    }
    if !ctx.output_files.is_empty() {
        description.push_str(&format!("\noutput files: {}", ctx.output_files.join(", ")));
    }
    discord_embed(
        title,
        ellipsize(&description, cap),
        event_color(ctx.event, run),
    )
}

/// SMTP subject + plain-text body (SPEC §8). Subject:
/// `[uatu] <EVENT>: <job-id> on <host>`. Body shows UTC and host-local time.
fn email_message(ctx: &MsgCtx, max_message_chars: Option<usize>) -> (String, String) {
    let run = ctx.run;
    let cap = smtp_message_cap(max_message_chars);
    let subject = format!(
        "[uatu] {}: {} on {}",
        ctx.event.as_str().to_uppercase(),
        run.job_id,
        ctx.host
    );
    let mut lines = Vec::new();
    if let Some(d) = delayed_line(ctx.delayed) {
        lines.push(d);
        lines.push(String::new());
    }
    lines.push(format!("job: {}", run.job_id));
    lines.extend(common_lines(ctx));
    lines.push(format!(
        "started: {} (UTC) / {} (host local)",
        rfc3339(run.start_ms),
        local_time(run.start_ms)
    ));
    if let Some(end) = run.end_ms {
        let label = if run.end_is_detection {
            "detected"
        } else {
            "ended"
        };
        lines.push(format!(
            "{label}: {} (UTC) / {} (host local)",
            rfc3339(end),
            local_time(end)
        ));
    }
    let mut body = lines.join("\n");
    if let Some((out, err)) = &ctx.snippets
        && let Some(each) = tail_chars_each(cap, &body, 4000)
    {
        if !out.is_empty() {
            body.push_str(&format!(
                "\n\n--- stdout (redacted tail) ---\n{}",
                tail_chars(out, each)
            ));
        }
        if !err.is_empty() {
            body.push_str(&format!(
                "\n\n--- stderr (redacted tail) ---\n{}",
                tail_chars(err, each)
            ));
        }
    }
    if !ctx.output_files.is_empty() {
        body.push_str("\n\noutput files:\n");
        for f in &ctx.output_files {
            body.push_str(&format!("  {f}\n"));
        }
    }
    (subject, ellipsize(&body, cap))
}

fn test_discord_payload(reporter: &str, host: &str, config_path: &str) -> serde_json::Value {
    discord_embed(
        format!("TEST: {reporter}"),
        format!(
            "This is a uatu test notification.\nhost: {host}\nconfig: {config_path}\nIf you can read this, the reporter works."
        ),
        0x5865F2, // blurple
    )
}

fn test_email_message(reporter: &str, host: &str, config_path: &str) -> (String, String) {
    (
        format!("[uatu] TEST: {reporter} on {host}"),
        format!(
            "This is a uatu test notification.\n\nhost: {host}\nconfig: {config_path}\n\nIf you can read this, the reporter works.\n"
        ),
    )
}

/// Host-local rendering for email bodies (SPEC §8).
fn local_time(ms: i64) -> String {
    match jiff::Timestamp::from_millisecond(ms) {
        Ok(ts) => ts
            .to_zoned_datetime(jiff::tz::TimeZone::system())
            .strftime("%Y-%m-%d %H:%M:%S %:z")
            .to_string(),
        Err(_) => format!("<invalid timestamp {ms}>"),
    }
}

/// Keep the last `max_chars` characters of `s`, prefixing a truncation note.
fn tail_chars(s: &str, max_chars: usize) -> String {
    let count = s.chars().count();
    if count <= max_chars {
        return s.to_string();
    }
    let skip = count - max_chars;
    let tail: String = s.chars().skip(skip).collect();
    format!("…[{skip} chars truncated]…{tail}")
}

/// Characters each output tail may take in a message capped at `cap` that
/// already holds `body`: half of what is left after a reserve for the lines
/// that follow, at most `max_each`. `None` when too little is left to be
/// worth showing.
fn tail_chars_each(cap: usize, body: &str, max_each: usize) -> Option<usize> {
    let budget = cap.saturating_sub(body.chars().count() + 200);
    Some((budget / 2).min(max_each)).filter(|each| *each > 40)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::RunStatus;

    fn reporters() -> crate::config::Config {
        let doc = toml::from_str(
            r#"
[reporters.discord.d]
webhook_url = "https://x"
[reporters.smtp.s]
host = "h"
from = "f@x"
recipients = ["o@x"]
"#,
        )
        .unwrap();
        crate::config::parse_document(&doc).config
    }

    fn sample_run() -> RunRow {
        RunRow {
            argv_json: None,
            schedule_label: Some("nightly at 2".into()),
            end_ms: Some(1_700_000_042_000),
            exit_code: Some(1),
            child_pid: Some(2),
            ..RunRow::fixture(
                "01TESTRUN",
                "nightly",
                RunStatus::Failure,
                1_700_000_000_000,
            )
        }
    }

    #[test]
    fn discord_embed_shape_and_cap() {
        let run = sample_run();
        let ctx = MsgCtx {
            run: &run,
            event: Event::Failure,
            host: "prod-1",
            delayed: None,
            snippets: Some((format!("HEAD{}TAIL", "x".repeat(10_000)), "err line".into())),
            output_files: vec!["/p/stdout.log".into()],
        };
        let cfg = reporters();
        let Rendered::Discord { payload, .. } =
            Notification::Run(&ctx).render(cfg.reporter("discord.d").unwrap())
        else {
            panic!("discord reporter renders a webhook payload");
        };
        let embed = &payload["embeds"][0];
        assert_eq!(embed["title"], "FAILURE: nightly");
        assert_eq!(embed["color"], 0xE74C3C);
        let desc = embed["description"].as_str().unwrap();
        assert!(desc.chars().count() <= 3500);
        assert!(desc.contains("<t:1700000000:F>"));
        assert!(desc.contains("exit code 1"));
        assert!(
            desc.contains("chars truncated]…") && desc.contains("TAIL\n```"),
            "{desc}"
        );
        assert!(!desc.contains("HEAD"), "the tail is what is kept: {desc}");
        assert!(desc.contains("```\nerr line\n```"), "{desc}");
    }

    #[test]
    fn email_subject_format_and_delayed_marker() {
        let run = sample_run();
        let ctx = MsgCtx {
            run: &run,
            event: Event::Failure,
            host: "prod-worker-01",
            delayed: Some((1_700_000_042_000, 1_700_003_642_000)),
            snippets: None,
            output_files: vec![],
        };
        let cfg = reporters();
        let Rendered::Email { subject, body, .. } =
            Notification::Run(&ctx).render(cfg.reporter("smtp.s").unwrap())
        else {
            panic!("smtp reporter renders an email");
        };
        assert_eq!(subject, "[uatu] FAILURE: nightly on prod-worker-01");
        assert!(body.contains("DELAYED NOTIFICATION"));
        assert!(body.contains("2023-11-14T22:14:02Z")); // event time, RFC3339 UTC
        assert!(body.contains("(host local)"));
    }
}
