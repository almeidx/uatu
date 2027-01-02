//! Notification content and its rendering per reporter kind:
//! Discord embeds and SMTP plain text. Per-run alerts and `notify test`
//! messages are built here; digest bodies come from `digest`.

use crate::config::{ReporterRef, SmtpCfg, discord_message_cap, smtp_message_cap};
use crate::db::{CaptureMeta, RunRow};
use crate::digest::{self, DigestMsgCtx};
use crate::events::Event;
use crate::redact::Redactor;
use crate::util::{ellipsize, format_duration_ms, rfc3339};

pub enum Notification<'a> {
    Run(&'a MsgCtx<'a>),
    Digest(&'a DigestMsgCtx<'a>),
    /// `notify test`: visually distinct and carrying host + config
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
    /// What failure notifications show of the output (stdout, stderr).
    snippets: Option<(Snippet, Snippet)>,
    output_files: Vec<String>,
}

/// What a notification shows of one captured stream.
struct Snippet {
    /// One redacted line saying that the stored output is not all of it;
    /// empty when capture did not degrade. A capped capture is not degraded:
    /// its tail does show the end.
    gap: String,
    /// The redacted end of the stored output.
    tail: String,
}

impl Snippet {
    fn new(stream: &str, meta: &CaptureMeta, output_kept: bool, redactor: &Redactor) -> Snippet {
        let tail = if output_kept {
            read_tail(meta.path.as_deref())
        } else {
            String::new()
        };
        let gap = meta.reason.as_deref().map_or_else(String::new, |reason| {
            // A failed write can leave bytes in the file that were not counted.
            let what = if tail.is_empty() && meta.bytes_stored == 0 {
                "not stored"
            } else {
                "incomplete, its end may be missing"
            };
            let reason = redactor.redact_str(reason);
            let reason: Vec<&str> = reason.split_whitespace().collect();
            format!("{stream} {what}: {}", reason.join(" "))
        });
        Snippet { gap, tail }
    }

    /// The gap, laid out by `gap_line`, and the tail, cut to `each` characters
    /// together. The gap's text gets at most half, so that a long reason does
    /// not displace the tail.
    fn fit(&self, each: usize, gap_line: impl Fn(&str) -> String) -> (String, String) {
        let gap = if self.gap.is_empty() {
            String::new()
        } else {
            gap_line(&ellipsize(&self.gap, each / 2))
        };
        let tail = tail_chars(&self.tail, each - gap.chars().count());
        (gap, tail)
    }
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
    /// disk. Pruned output yields neither, but a stream whose capture degraded
    /// is still reported as such.
    pub fn for_run(
        run: &'a RunRow,
        event: Event,
        host: &'a str,
        delayed: Option<(i64, i64)>,
        include_tails: bool,
        redactor: &Redactor,
    ) -> Self {
        let output_kept = run.output_pruned_ms.is_none();
        let snippets = include_tails.then(|| {
            (
                Snippet::new("stdout", &run.stdout, output_kept, redactor),
                Snippet::new("stderr", &run.stderr, output_kept, redactor),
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
    // The result may have arrived while the stale alert was queued.
    if ctx.event == Event::Stale && run.end_is_detection {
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

/// Discord embed payload. Status-colored, Discord timestamp markup,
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
        for (stream, snippet) in [("stdout", out), ("stderr", err)] {
            let (gap, tail) = snippet.fit(each, |gap| format!("\n{gap}"));
            description.push_str(&gap);
            if !tail.is_empty() {
                description.push_str(&format!("\n{stream} (tail):\n```\n{tail}\n```"));
            }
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

/// SMTP subject + plain-text body. Subject:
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
        for (stream, snippet) in [("stdout", out), ("stderr", err)] {
            // Marked like the header: the text around it is unquoted output.
            let (gap, tail) = snippet.fit(each, |gap| format!("\n\n--- {gap} ---"));
            body.push_str(&gap);
            if !tail.is_empty() {
                body.push_str(&format!("\n\n--- {stream} (redacted tail) ---\n{tail}"));
            }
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

/// Host-local rendering for email bodies.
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

/// Characters each stream's snippet may take in a message capped at `cap` that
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
            snippets: Some((
                Snippet {
                    gap: String::new(),
                    tail: format!("HEAD{}TAIL", "x".repeat(10_000)),
                },
                Snippet {
                    gap: String::new(),
                    tail: "err line".into(),
                },
            )),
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
    fn gap_line_takes_its_room_from_the_tail_at_every_cap() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stdout.log");
        std::fs::write(&path, format!("{}LAST", "x".repeat(10_000))).unwrap();
        let run = |reason: Option<String>| {
            let stream = CaptureMeta {
                path: Some(path.to_string_lossy().into_owned()),
                bytes_stored: 10_004,
                reason,
                ..CaptureMeta::default()
            };
            RunRow {
                stdout: stream.clone(),
                stderr: stream,
                ..sample_run()
            }
        };
        // As long as a path can get, and over several lines.
        let reason = format!("cannot\nwrite\r\n\t{}", "/dir".repeat(1_000));
        let (run, whole) = (run(Some(reason)), run(None));
        fn alert(run: &RunRow) -> MsgCtx<'_> {
            MsgCtx::for_run(run, Event::Failure, "h", None, true, &Redactor::empty())
        }
        let (degraded, whole) = (alert(&run), alert(&whole));
        let mut with_tail = 0;
        // Output starts to fit between 400 and 600 characters.
        for cap in (0..=700).chain([3_500, 4_096, 20_000]) {
            let discord = |ctx| {
                let payload = discord_payload(ctx, Some(cap));
                let description = payload["embeds"][0]["description"].as_str();
                description.unwrap().to_string()
            };
            let email = |ctx| email_message(ctx, Some(cap)).1;
            for (got, before) in [
                (discord(&degraded), discord(&whole)),
                (email(&degraded), email(&whole)),
            ] {
                assert_eq!(got.chars().count(), before.chars().count(), "cap {cap}");
                let Some(fields) = before.find("stdout (") else {
                    assert_eq!(got, before, "cap {cap}: no room for output");
                    continue;
                };
                with_tail += 1;
                // Everything before the output, without the header's markup.
                let fields = before[..fields].trim_end_matches(['-', ' ', '\n']);
                let rest = got.strip_prefix(fields).expect("every field is kept");
                let at = |what| rest.find(what).unwrap_or_else(|| panic!("{what}: {got}"));
                assert!(at("stdout incomplete") < at("LAST"), "cap {cap}: {got}");
                assert!(at("LAST") < at("stderr incomplete"), "cap {cap}: {got}");
                assert_eq!(rest.matches("LAST").count(), 2, "cap {cap}: {got}");
                assert!(!rest.contains("cannot\n"), "one line: {got}");
            }
        }
        assert!(with_tail > 200, "{with_tail}");
    }

    #[test]
    fn reason_is_redacted_as_recorded_and_then_folded() {
        // Folded first, the text would no longer match the configured secret.
        let redactor = Redactor::new(&["two  spaces".into()], &[], &[]).unwrap();
        let meta = CaptureMeta {
            reason: Some("open two  spaces:\r\n\tno\rroom\there\n".into()),
            ..CaptureMeta::default()
        };
        let snippet = Snippet::new("stdout", &meta, true, &redactor);
        assert_eq!(
            snippet.gap,
            "stdout not stored: open [REDACTED]: no room here"
        );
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

    #[test]
    fn stale_alert_shows_a_detection_time_only_until_the_result_arrives() {
        let finished = sample_run();
        let stale = RunRow {
            status: RunStatus::Stale,
            exit_code: None,
            end_is_detection: true,
            ..sample_run()
        };
        let lines = |run| {
            common_lines(&MsgCtx {
                run,
                event: Event::Stale,
                host: "h",
                delayed: None,
                snippets: None,
                output_files: vec![],
            })
            .join("\n")
        };
        let detected = "marked stale at: 2023-11-14T22:14:02Z (detection time, not actual end)";
        assert!(lines(&stale).contains(detected), "{}", lines(&stale));
        let after = lines(&finished);
        assert!(after.contains("status: failure (exit code 1)"), "{after}");
        assert!(after.contains("duration: "), "{after}");
        assert!(!after.contains("marked stale at"), "{after}");
    }
}
