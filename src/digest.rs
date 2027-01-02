//! Aggregate digest rendering: one bounded [`DigestSummary`] becomes
//! a Discord embed or an SMTP plain-text body. A body is assembled from whole
//! lines admitted in priority order under the reporter's character cap, and
//! whatever does not fit is counted in an exact omission footer.

use crate::config::{discord_message_cap, smtp_message_cap};
use crate::db::{
    DIGEST_MAX_JOB_SUMMARIES, DIGEST_MAX_PROBLEM_DETAILS, DIGEST_MAX_SUCCESS_DETAILS,
    DigestExecutionDetail, DigestJobSummary, DigestStatusCounts, DigestSummary, RunStatus,
};
use crate::util::{format_duration_ms, rfc3339};

pub const DISCORD_COLOR: u32 = 0x3498DB; // blue

pub struct DigestMsgCtx<'a> {
    pub period: &'a str,
    pub window_start_ms: i64,
    pub window_end_ms: i64,
    /// Host recorded for this cohort, not the current config's host label.
    pub recorded_host: &'a str,
    pub summary: &'a DigestSummary,
    /// `Some((due_ms, now_ms))` when a digest retry is delayed.
    pub delayed: Option<(i64, i64)>,
}

const REPORT_ORDER: [RunStatus; 6] = [
    RunStatus::Success,
    RunStatus::Failure,
    RunStatus::Timeout,
    RunStatus::StartFailed,
    RunStatus::Stale,
    RunStatus::Active,
];

fn digest_status_icon(status: RunStatus) -> &'static str {
    match status {
        RunStatus::Success => "✅",
        RunStatus::Failure => "❌",
        RunStatus::Timeout => "⏱️",
        RunStatus::StartFailed => "⛔",
        RunStatus::Stale => "⚠️",
        RunStatus::Active => "⏳",
    }
}

/// Statuses that occurred, in report order, with their counts.
fn present(counts: DigestStatusCounts) -> impl Iterator<Item = (RunStatus, u64)> {
    REPORT_ORDER
        .into_iter()
        .map(move |status| (status, counts.count_of(status)))
        .filter(|(_, count)| *count > 0)
}

fn has_problem(counts: DigestStatusCounts) -> bool {
    present(counts).any(|(status, _)| status != RunStatus::Success)
}

#[derive(Clone, Copy)]
enum DigestFormat {
    Discord,
    Email,
}

struct DigestModel<'a> {
    jobs: Vec<&'a DigestJobSummary>,
    problems: Vec<&'a DigestExecutionDetail>,
    successes: Vec<&'a DigestExecutionDetail>,
}

/// How much of one job summary a digest shows.
#[derive(Clone, Copy, PartialEq, Eq)]
enum JobView {
    Omitted,
    WithoutSchedule,
    Full,
}

struct DigestSelection {
    base_lines: Vec<bool>,
    jobs: Vec<JobView>,
    problem_count: usize,
    success_count: usize,
}

/// A selection and the body it renders to under the cap. After construction
/// only [`Self::admit`] changes the selection, so the one held always fits.
struct DigestFit<R> {
    render: R,
    selection: DigestSelection,
    body: String,
}

impl<R: Fn(&DigestSelection) -> Option<String>> DigestFit<R> {
    /// `None` when even the starting selection does not fit.
    fn new(render: R, selection: DigestSelection) -> Option<Self> {
        let body = render(&selection)?;
        Some(Self {
            render,
            selection,
            body,
        })
    }

    /// Set one part of the selection to `value` if the result still fits;
    /// otherwise leave the selection as it was. Returns whether it fit.
    fn admit<T>(&mut self, part: impl Fn(&mut DigestSelection) -> &mut T, value: T) -> bool {
        let previous = std::mem::replace(part(&mut self.selection), value);
        match (self.render)(&self.selection) {
            Some(body) => {
                self.body = body;
                true
            }
            None => {
                *part(&mut self.selection) = previous;
                false
            }
        }
    }
}

const DIGEST_MAX_FIELD_CHARS: usize = 512;

fn digest_field_fits(value: &str) -> bool {
    value.chars().take(DIGEST_MAX_FIELD_CHARS + 1).count() <= DIGEST_MAX_FIELD_CHARS
}

fn digest_field(value: &str) -> Option<String> {
    let mut out = String::new();
    for (index, c) in value.chars().enumerate() {
        if index == DIGEST_MAX_FIELD_CHARS {
            return None;
        }
        out.push(if matches!(c, '\n' | '\r') { ' ' } else { c });
    }
    Some(out)
}

fn digest_display_field(value: &str) -> String {
    digest_field(value).unwrap_or_else(|| "[oversized]".to_string())
}

/// Neutralize the inline Discord markdown metacharacters so a job id, host or
/// schedule label can never distort the rest of the embed. The oversize test
/// still runs on the raw value, so escaping never changes what is admitted.
fn discord_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for c in value.chars() {
        if matches!(c, '*' | '_' | '~' | '`' | '|' | '\\') {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

fn digest_text(value: &str, format: DigestFormat) -> Option<String> {
    digest_field(value).map(|value| match format {
        DigestFormat::Discord => discord_escape(&value),
        DigestFormat::Email => value,
    })
}

fn digest_display_text(value: &str, format: DigestFormat) -> String {
    digest_text(value, format).unwrap_or_else(|| "[oversized]".to_string())
}

fn digest_time(start_ms: i64, format: DigestFormat) -> String {
    match format {
        DigestFormat::Discord => format!("<t:{}:f>", start_ms / 1000),
        DigestFormat::Email => rfc3339(start_ms),
    }
}

fn digest_duration(duration_ms: Option<u64>) -> String {
    duration_ms
        .map(format_duration_ms)
        .unwrap_or_else(|| "-".to_string())
}

fn digest_discord_status_counts(counts: DigestStatusCounts) -> String {
    let shown = present(counts)
        .map(|(status, count)| {
            format!(
                "{} {count} {}",
                digest_status_icon(status),
                status.as_str().replace('_', " ")
            )
        })
        .collect::<Vec<_>>();
    if shown.is_empty() {
        return "no executions".to_string();
    }
    shown.join(" · ")
}

fn digest_email_status_counts(counts: DigestStatusCounts) -> String {
    let shown = present(counts)
        .map(|(status, count)| format!("{status}={count}"))
        .collect::<Vec<_>>();
    if shown.is_empty() {
        return "none".to_string();
    }
    shown.join(", ")
}

/// Left-gutter icon for a job summary: the first problem status it recorded,
/// so a digest can be scanned vertically for trouble.
fn digest_job_icon(job: &DigestJobSummary) -> &'static str {
    let first_problem = present(job.statuses)
        .map(|(status, _)| status)
        .find(|status| *status != RunStatus::Success);
    digest_status_icon(first_problem.unwrap_or(RunStatus::Success))
}

fn digest_row_limit(total: u64, maximum: usize) -> usize {
    usize::try_from(total).unwrap_or(maximum).min(maximum)
}

fn digest_model(summary: &DigestSummary) -> DigestModel<'_> {
    let mut jobs = summary
        .job_summaries
        .iter()
        .take(digest_row_limit(
            summary.total_jobs,
            DIGEST_MAX_JOB_SUMMARIES,
        ))
        .filter(|job| digest_field_fits(&job.job_id))
        .collect::<Vec<_>>();
    jobs.sort_by(|left, right| {
        has_problem(right.statuses)
            .cmp(&has_problem(left.statuses))
            .then_with(|| left.job_id.cmp(&right.job_id))
    });

    let mut problems = summary
        .problem_details
        .iter()
        .take(digest_row_limit(
            summary.problem_executions(),
            DIGEST_MAX_PROBLEM_DETAILS,
        ))
        .filter(|detail| digest_field_fits(&detail.job_id))
        .filter(|detail| digest_field_fits(&detail.run_id))
        .collect::<Vec<_>>();
    problems.sort_by(|left, right| {
        left.job_id
            .cmp(&right.job_id)
            .then_with(|| right.start_ms.cmp(&left.start_ms))
            .then_with(|| left.run_id.cmp(&right.run_id))
    });

    let mut successes = summary
        .success_details
        .iter()
        .take(digest_row_limit(
            summary.success_executions(),
            DIGEST_MAX_SUCCESS_DETAILS,
        ))
        .filter(|detail| digest_field_fits(&detail.job_id))
        .filter(|detail| digest_field_fits(&detail.run_id))
        .collect::<Vec<_>>();
    successes.sort_by(|left, right| {
        right
            .start_ms
            .cmp(&left.start_ms)
            .then_with(|| left.job_id.cmp(&right.job_id))
            .then_with(|| left.run_id.cmp(&right.run_id))
    });

    DigestModel {
        jobs,
        problems,
        successes,
    }
}

fn digest_base_lines(ctx: &DigestMsgCtx<'_>, format: DigestFormat) -> Vec<String> {
    match format {
        DigestFormat::Discord => digest_discord_base_lines(ctx),
        DigestFormat::Email => digest_email_base_lines(ctx),
    }
}

/// Discord header: who and when on two quiet lines, then the totals. Each
/// entry stays a whole line so the cap fitter can drop it without slicing, and
/// an oversized host or period drops only its own fragment.
fn digest_discord_base_lines(ctx: &DigestMsgCtx<'_>) -> Vec<String> {
    let format = DigestFormat::Discord;
    let mut lines = Vec::new();
    if let Some((due_ms, now_ms)) = ctx.delayed {
        lines.push(format!(
            "⏰ **DELAYED DIGEST RETRY** — due {}, delivered {}",
            digest_time(due_ms, format),
            digest_time(now_ms, format)
        ));
    }

    let mut identity = Vec::new();
    if let Some(host) = digest_text(ctx.recorded_host, format) {
        identity.push(format!("**{host}**"));
    }
    if let Some(period) = digest_text(ctx.period, format) {
        identity.push(period);
    }
    identity.push(format!(
        "{} → {}",
        digest_time(ctx.window_start_ms, format),
        digest_time(ctx.window_end_ms, format)
    ));
    lines.push(format!("-# {}", identity.join(" · ")));
    lines.push(format!(
        "**{}** across **{}** · {}",
        count_label(ctx.summary.total_executions, "execution", "executions"),
        count_label(ctx.summary.total_jobs, "job", "jobs"),
        digest_discord_status_counts(ctx.summary.statuses)
    ));
    lines
}

fn digest_email_base_lines(ctx: &DigestMsgCtx<'_>) -> Vec<String> {
    let format = DigestFormat::Email;
    let mut lines = Vec::new();
    if let Some((due_ms, now_ms)) = ctx.delayed {
        lines.push(format!(
            "DELAYED DIGEST RETRY: digest was due at {}, delivered at {}",
            rfc3339(due_ms),
            rfc3339(now_ms)
        ));
    }
    if let Some(host) = digest_text(ctx.recorded_host, format) {
        lines.push(format!("host: {host}"));
    }
    if let Some(period) = digest_text(ctx.period, format) {
        lines.push(format!("period: {period}"));
    }
    lines.push(format!(
        "window: {} to {} (UTC)",
        rfc3339(ctx.window_start_ms),
        rfc3339(ctx.window_end_ms)
    ));
    lines.push(format!("observed jobs: {}", ctx.summary.total_jobs));
    lines.push(format!("executions: {}", ctx.summary.total_executions));
    lines.push(format!(
        "statuses: {}",
        digest_email_status_counts(ctx.summary.statuses)
    ));
    lines
}

fn digest_job_lines(
    job: &DigestJobSummary,
    format: DigestFormat,
    schedule: Option<&str>,
) -> Vec<String> {
    let schedule = schedule.and_then(|label| digest_text(label, format));
    match format {
        DigestFormat::Discord => digest_discord_job_lines(job, schedule),
        DigestFormat::Email => digest_email_job_lines(job, schedule),
    }
}

/// Two lines per job: a bold headline carrying the outcome, then the stats as
/// Discord subtext. The alternation is what makes a long digest scannable.
fn digest_discord_job_lines(job: &DigestJobSummary, schedule: Option<String>) -> Vec<String> {
    let format = DigestFormat::Discord;
    let mut headline = format!(
        "{} **{}** · {}",
        digest_job_icon(job),
        digest_display_text(&job.job_id, format),
        count_label(job.total_executions, "execution", "executions")
    );
    let present = present(job.statuses).collect::<Vec<_>>();
    let headline_icon_says_it_all =
        matches!(present.as_slice(), [(_, count)] if *count == job.total_executions);
    if !headline_icon_says_it_all {
        headline.push_str(&format!(
            " · {}",
            digest_discord_status_counts(job.statuses)
        ));
    }

    let mut stats = Vec::new();
    if let Some(durations) = job.durations {
        stats.push(format!("avg {}", format_duration_ms(durations.average_ms)));
        stats.push(format!("max {}", format_duration_ms(durations.max_ms)));
    }
    let latest = &job.latest;
    let mut latest_stat = format!(
        "latest {} {}",
        digest_status_icon(latest.status),
        digest_time(latest.start_ms, format)
    );
    if let Some(duration_ms) = latest.duration_ms {
        latest_stat.push_str(&format!(" ({})", format_duration_ms(duration_ms)));
    }
    stats.push(latest_stat);
    if let Some(schedule) = schedule {
        stats.push(format!("schedule {schedule}"));
    }

    vec![headline, format!("-# {}", stats.join(" · "))]
}

fn digest_email_job_lines(job: &DigestJobSummary, schedule: Option<String>) -> Vec<String> {
    let format = DigestFormat::Email;
    let duration_line = match job.durations {
        Some(durations) => format!(
            "  duration: avg {}, max {}",
            format_duration_ms(durations.average_ms),
            format_duration_ms(durations.max_ms)
        ),
        None => "  duration: avg -, max -".to_string(),
    };

    let latest = &job.latest;
    let mut latest_line = format!(
        "  latest: status={}; started={}; duration={}",
        latest.status,
        digest_time(latest.start_ms, format),
        digest_duration(latest.duration_ms)
    );
    if let Some(schedule) = schedule {
        latest_line.push_str(&format!("; schedule={schedule}"));
    }

    vec![
        format!("job: {}", digest_display_text(&job.job_id, format)),
        format!(
            "  executions: {}; statuses: {}",
            job.total_executions,
            digest_email_status_counts(job.statuses)
        ),
        duration_line,
        latest_line,
    ]
}

fn digest_execution_line(detail: &DigestExecutionDetail, format: DigestFormat) -> String {
    let short_id: String = detail.run_id.chars().take(8).collect();
    match format {
        DigestFormat::Discord => {
            let mut line = format!(
                "{} **{}** `{}` · {}",
                digest_status_icon(detail.status),
                digest_display_text(&detail.job_id, format),
                digest_display_field(&short_id),
                digest_time(detail.start_ms, format)
            );
            if let Some(duration_ms) = detail.duration_ms {
                line.push_str(&format!(" · {}", format_duration_ms(duration_ms)));
            }
            line
        }
        DigestFormat::Email => format!(
            "- {}/{}: status={}; started={}; duration={}",
            digest_display_text(&detail.job_id, format),
            digest_display_text(&short_id, format),
            detail.status,
            digest_time(detail.start_ms, format),
            digest_duration(detail.duration_ms)
        ),
    }
}

fn digest_omissions(ctx: &DigestMsgCtx<'_>, selection: &DigestSelection) -> (u64, u64) {
    let included_jobs = selection
        .jobs
        .iter()
        .filter(|view| **view != JobView::Omitted)
        .count() as u64;
    let included_executions = selection
        .problem_count
        .saturating_add(selection.success_count) as u64;
    let total_detail = ctx
        .summary
        .problem_executions()
        .saturating_add(ctx.summary.success_executions());
    (
        ctx.summary.total_jobs.saturating_sub(included_jobs),
        total_detail.saturating_sub(included_executions),
    )
}

fn count_label(count: u64, singular: &str, plural: &str) -> String {
    if count == 1 {
        format!("1 {singular}")
    } else {
        format!("{count} {plural}")
    }
}

fn digest_footer_variants(omitted_jobs: u64, omitted_executions: u64) -> [String; 2] {
    let mut omitted = Vec::new();
    if omitted_jobs > 0 {
        omitted.push(count_label(omitted_jobs, "job summary", "job summaries"));
    }
    if omitted_executions > 0 {
        omitted.push(count_label(
            omitted_executions,
            "execution detail",
            "execution details",
        ));
    }
    [
        format!("omitted: {}", omitted.join(", ")),
        format!("omitted: jobs={omitted_jobs}, executions={omitted_executions}"),
    ]
}

/// A section break. Discord gets a blank line and a heading; email gets a
/// bare label, and has no heading above the job list.
fn digest_section_header(format: DigestFormat, discord: &str, email: Option<&str>) -> Vec<String> {
    match format {
        DigestFormat::Discord => vec![String::new(), format!("### {discord}")],
        DigestFormat::Email => email.map(str::to_string).into_iter().collect(),
    }
}

fn digest_selected_lines(
    model: &DigestModel<'_>,
    base_lines: &[String],
    selection: &DigestSelection,
    format: DigestFormat,
) -> Vec<String> {
    let mut lines = base_lines
        .iter()
        .zip(&selection.base_lines)
        .filter(|(_, selected)| **selected)
        .map(|(line, _)| line.clone())
        .collect::<Vec<_>>();

    let mut jobs_started = false;
    for (job, view) in model.jobs.iter().zip(&selection.jobs) {
        let schedule = match view {
            JobView::Omitted => continue,
            JobView::WithoutSchedule => None,
            JobView::Full => job.latest.schedule_label.as_deref(),
        };
        if !jobs_started {
            lines.extend(digest_section_header(format, "Jobs", None));
            jobs_started = true;
        } else if matches!(format, DigestFormat::Discord) {
            lines.push(String::new());
        }
        lines.extend(digest_job_lines(job, format, schedule));
    }
    if selection.problem_count > 0 {
        lines.extend(digest_section_header(
            format,
            "Problem executions",
            Some("problem executions:"),
        ));
        for detail in &model.problems[..selection.problem_count] {
            lines.push(digest_execution_line(detail, format));
        }
    }
    if selection.success_count > 0 {
        lines.extend(digest_section_header(
            format,
            "Recent successes",
            Some("recent successes:"),
        ));
        for detail in &model.successes[..selection.success_count] {
            lines.push(digest_execution_line(detail, format));
        }
    }
    lines
}

fn digest_body_for_selection(
    ctx: &DigestMsgCtx<'_>,
    model: &DigestModel<'_>,
    base_lines: &[String],
    selection: &DigestSelection,
    format: DigestFormat,
    cap: usize,
) -> Option<String> {
    let mut lines = digest_selected_lines(model, base_lines, selection, format);
    let (omitted_jobs, omitted_executions) = digest_omissions(ctx, selection);
    if omitted_jobs == 0 && omitted_executions == 0 {
        let body = lines.join("\n");
        return (body.chars().count() <= cap).then_some(body);
    }

    let gap = matches!(format, DigestFormat::Discord);
    for footer in digest_footer_variants(omitted_jobs, omitted_executions) {
        if gap {
            lines.push(String::new());
        }
        lines.push(footer);
        let body = lines.join("\n");
        if body.chars().count() <= cap {
            return Some(body);
        }
        lines.pop();
        if gap {
            lines.pop();
        }
    }
    None
}

fn digest_body(ctx: &DigestMsgCtx<'_>, format: DigestFormat, cap: usize) -> String {
    let model = digest_model(ctx.summary);
    let base_lines = digest_base_lines(ctx, format);
    let render = |selection: &DigestSelection| {
        digest_body_for_selection(ctx, &model, &base_lines, selection, format, cap)
    };

    // This all-data candidate is attempted only when exact totals prove the
    // already bounded input contains the complete cohort. Large cohorts never
    // allocate a complete candidate.
    let input_is_complete = model.jobs.len() as u64 == ctx.summary.total_jobs
        && model.problems.len() as u64 == ctx.summary.problem_executions()
        && model.successes.len() as u64 == ctx.summary.success_executions();
    if input_is_complete {
        let complete = DigestSelection {
            base_lines: vec![true; base_lines.len()],
            jobs: vec![JobView::Full; model.jobs.len()],
            problem_count: model.problems.len(),
            success_count: model.successes.len(),
        };
        if let Some(body) = render(&complete) {
            return body;
        }
    }

    let empty = DigestSelection {
        base_lines: vec![false; base_lines.len()],
        jobs: vec![JobView::Omitted; model.jobs.len()],
        problem_count: 0,
        success_count: 0,
    };
    // When even the compact exact-omission footer cannot fit, an empty body is
    // the only representation that both honors the cap and avoids cutting a
    // semantic line in half.
    let Some(mut fit) = DigestFit::new(render, empty) else {
        return String::new();
    };

    // Global context and totals are more useful than individual execution
    // detail, so admit those lines first. Oversized user-provided fields are
    // skipped as whole lines rather than sliced.
    for index in 0..base_lines.len() {
        fit.admit(|selection| &mut selection.base_lines[index], true);
    }

    // A job summary is atomic. Problem jobs are already first in `model.jobs`,
    // followed by job id, so stopping at the first non-fitting summary keeps a
    // deterministic priority prefix.
    for (index, job) in model.jobs.iter().enumerate() {
        let mut admit = |view| fit.admit(|selection| &mut selection.jobs[index], view);
        let admitted = admit(JobView::Full)
            || (job.latest.schedule_label.is_some() && admit(JobView::WithoutSchedule));
        if !admitted {
            break;
        }
    }

    for count in 1..=model.problems.len() {
        if !fit.admit(|selection| &mut selection.problem_count, count) {
            break;
        }
    }

    let all_problem_details_available =
        model.problems.len() as u64 == ctx.summary.problem_executions();
    if all_problem_details_available && fit.selection.problem_count == model.problems.len() {
        for count in 1..=model.successes.len() {
            if !fit.admit(|selection| &mut selection.success_count, count) {
                break;
            }
        }
    }

    fit.body
}

/// Embed title and description.
pub fn discord_digest(ctx: &DigestMsgCtx, max_message_chars: Option<usize>) -> (String, String) {
    let cap = discord_message_cap(max_message_chars);
    (
        format!("DIGEST: {}", digest_display_field(ctx.period)),
        digest_body(ctx, DigestFormat::Discord, cap),
    )
}

/// Subject and plain-text body.
pub fn digest_email_message(
    ctx: &DigestMsgCtx,
    max_message_chars: Option<usize>,
) -> (String, String) {
    let cap = smtp_message_cap(max_message_chars);
    let subject = format!(
        "[uatu] DIGEST ({}) on {}",
        digest_display_field(ctx.period),
        digest_display_field(ctx.recorded_host)
    );
    let body = digest_body(ctx, DigestFormat::Email, cap);
    (subject, body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{DigestDurationSummary, DigestLatestExecution};

    fn counts(
        success: u64,
        failure: u64,
        timeout: u64,
        start_failed: u64,
        stale: u64,
    ) -> DigestStatusCounts {
        DigestStatusCounts {
            success,
            failure,
            timeout,
            start_failed,
            stale,
            active: 0,
        }
    }

    fn latest(
        status: &str,
        start_ms: i64,
        duration_ms: Option<u64>,
        schedule_label: Option<&str>,
    ) -> DigestLatestExecution {
        DigestLatestExecution {
            status: RunStatus::parse(status).unwrap(),
            start_ms,
            duration_ms,
            schedule_label: schedule_label.map(str::to_string),
        }
    }

    fn job(
        job_id: &str,
        total_executions: u64,
        statuses: DigestStatusCounts,
        durations: Option<(u64, u64)>,
        latest: DigestLatestExecution,
    ) -> DigestJobSummary {
        DigestJobSummary {
            job_id: job_id.to_string(),
            total_executions,
            statuses,
            durations: durations
                .map(|(average_ms, max_ms)| DigestDurationSummary { average_ms, max_ms }),
            latest,
        }
    }

    fn detail(
        job_id: &str,
        run_id: &str,
        status: &str,
        start_ms: i64,
        duration_ms: Option<u64>,
    ) -> DigestExecutionDetail {
        DigestExecutionDetail {
            job_id: job_id.to_string(),
            run_id: run_id.to_string(),
            status: RunStatus::parse(status).unwrap(),
            start_ms,
            duration_ms,
        }
    }

    fn digest_ctx(summary: &DigestSummary) -> DigestMsgCtx<'_> {
        DigestMsgCtx {
            period: "daily",
            window_start_ms: 1_700_000_000_000,
            window_end_ms: 1_700_086_400_000,
            recorded_host: "prod-worker-01",
            summary,
            delayed: None,
        }
    }

    fn discord_digest_description(ctx: &DigestMsgCtx<'_>, cap: usize) -> String {
        discord_digest(ctx, Some(cap)).1
    }

    /// What a rendered body actually shows. Email prefixes each job summary
    /// with `job: `; Discord gives each one a `-# ` stats line inside its
    /// `### Jobs` section. Discord execution details have inline run IDs;
    /// email execution details are list items.
    fn digest_shown(body: &str, format: DigestFormat) -> (u64, u64) {
        let jobs = match format {
            DigestFormat::Email => body
                .lines()
                .filter(|line| line.starts_with("job: "))
                .count(),
            DigestFormat::Discord => body
                .split("### ")
                .find(|section| section.starts_with("Jobs"))
                .map_or(0, |section| {
                    section
                        .lines()
                        .filter(|line| line.starts_with("-# "))
                        .count()
                }),
        };
        let executions = body
            .lines()
            .filter(|line| match format {
                DigestFormat::Discord => line.contains("** `"),
                DigestFormat::Email => line.starts_with("- "),
            })
            .count();
        (jobs as u64, executions as u64)
    }

    /// The (job summaries, execution details) an omission footer reports, in
    /// either its verbose or its compact form.
    fn footer_omissions(footer: &str) -> Option<(u64, u64)> {
        let (mut jobs, mut executions) = (0, 0);
        for part in footer.strip_prefix("omitted: ")?.split(", ") {
            if let Some(count) = part.strip_prefix("jobs=") {
                jobs = count.parse().ok()?;
            } else if let Some(count) = part.strip_prefix("executions=") {
                executions = count.parse().ok()?;
            } else {
                let (count, what) = part.split_once(' ')?;
                match what {
                    "job summary" | "job summaries" => jobs = count.parse().ok()?,
                    "execution detail" | "execution details" => executions = count.parse().ok()?,
                    _ => return None,
                }
            }
        }
        Some((jobs, executions))
    }

    fn assert_exact_omission_footer(body: &str, format: DigestFormat, jobs: u64, executions: u64) {
        let (shown_jobs, shown_executions) = digest_shown(body, format);
        let omitted_jobs = jobs.saturating_sub(shown_jobs);
        let omitted_executions = executions.saturating_sub(shown_executions);
        let footer = body.lines().last().unwrap_or_default();
        assert_eq!(
            footer_omissions(footer),
            Some((omitted_jobs, omitted_executions)),
            "expected exact omission footer, got {footer:?} in:\n{body}"
        );
    }

    #[test]
    fn aggregate_digest_groups_jobs_and_prioritizes_problems() {
        let base = 1_700_000_000_000;
        let summary = DigestSummary {
            total_jobs: 2,
            total_executions: 5,
            statuses: counts(3, 1, 0, 0, 1),
            // Deliberately reverse the priority order; rendering must sort the
            // bounded database prefix deterministically.
            job_summaries: vec![
                job(
                    "alpha",
                    2,
                    counts(2, 0, 0, 0, 0),
                    Some((2_000, 3_000)),
                    latest("success", base + 4_000, Some(3_000), None),
                ),
                job(
                    "zeta",
                    3,
                    counts(1, 1, 0, 0, 1),
                    // The stale detection timestamp has already been excluded
                    // by the aggregate query.
                    Some((3_000, 4_000)),
                    latest("success", base + 3_000, Some(2_000), Some("daily import")),
                ),
            ],
            problem_details: vec![
                detail(
                    "zeta",
                    "FAIL0001-extra",
                    "failure",
                    base + 1_000,
                    Some(4_000),
                ),
                detail("zeta", "STALE001-extra", "stale", base + 2_000, None),
            ],
            success_details: vec![
                detail(
                    "alpha",
                    "ALPHA001-extra",
                    "success",
                    base + 500,
                    Some(1_000),
                ),
                detail(
                    "zeta",
                    "GOOD0001-extra",
                    "success",
                    base + 3_000,
                    Some(2_000),
                ),
                detail(
                    "alpha",
                    "ALPHA002-extra",
                    "success",
                    base + 4_000,
                    Some(3_000),
                ),
            ],
        };
        let ctx = digest_ctx(&summary);

        let (title, description) = discord_digest(&ctx, None);
        assert_eq!(title, "DIGEST: daily");
        let description = description.as_str();
        assert!(
            description.contains("**5 executions** across **2 jobs**"),
            "{description}"
        );
        assert!(
            description.contains("✅ 3 success · ❌ 1 failure · ⚠️ 1 stale"),
            "{description}"
        );
        assert!(description.contains("prod-worker-01"), "{description}");

        let zeta = description.find("**zeta**").unwrap();
        let alpha = description.find("**alpha**").unwrap();
        assert!(zeta < alpha, "problem jobs must sort first:\n{description}");
        let zeta_block = &description[zeta..alpha];
        assert!(
            zeta_block.contains("3 executions · ✅ 1 success · ❌ 1 failure · ⚠️ 1 stale"),
            "{zeta_block}"
        );
        assert!(
            zeta_block.contains("avg 3s · max 4s"),
            "detection timestamps must be excluded from duration stats:\n{zeta_block}"
        );
        assert!(
            zeta_block.contains("latest ✅ <t:1700000003:f> (2s) · schedule daily import"),
            "{zeta_block}"
        );
        assert!(
            description.contains("✅ **alpha** · 2 executions\n"),
            "a single-status job needs no breakdown:\n{description}"
        );

        let problems = description.find("### Problem executions").unwrap();
        let successes = description.find("### Recent successes").unwrap();
        assert!(problems > alpha && problems < successes, "{description}");
        assert!(
            description.find("STALE001").unwrap() < description.find("FAIL0001").unwrap(),
            "problem executions should be newest first:\n{description}"
        );
        assert!(description.find("ALPHA002").unwrap() > successes);

        let (subject, email) = digest_email_message(&ctx, None);
        assert_eq!(subject, "[uatu] DIGEST (daily) on prod-worker-01");
        assert!(email.contains("started=2023-11-14T22:13:23Z"), "{email}");
    }

    #[test]
    fn digest_limits_recent_successes_and_keeps_discord_details_out_of_lists() {
        let base = 1_700_000_000_000;
        let summary = DigestSummary {
            total_jobs: 1,
            total_executions: 75,
            statuses: counts(40, 35, 0, 0, 0),
            job_summaries: vec![job(
                "nightly",
                75,
                counts(40, 35, 0, 0, 0),
                Some((1_000, 1_000)),
                latest("success", base + 39_000, Some(1_000), None),
            )],
            problem_details: (0..35)
                .map(|index| {
                    detail(
                        "nightly",
                        &format!("FAIL{index:04}"),
                        "failure",
                        base + index * 1_000,
                        Some(1_000),
                    )
                })
                .collect(),
            success_details: (0..40)
                .rev()
                .map(|index| {
                    detail(
                        "nightly",
                        &format!("GOOD{index:04}"),
                        "success",
                        base + index * 1_000,
                        Some(1_000),
                    )
                })
                .collect(),
        };
        let ctx = digest_ctx(&summary);
        let discord = discord_digest_description(&ctx, 4096);
        assert!(discord.contains("**75 executions** across **1 job**"));
        assert!(discord.contains("✅ 40 success · ❌ 35 failure"));
        assert!(discord.lines().all(|line| !line.starts_with("- ")));
        let (_, email) = digest_email_message(&ctx, None);
        for (body, format) in [
            (&discord, DigestFormat::Discord),
            (&email, DigestFormat::Email),
        ] {
            assert_eq!(digest_shown(body, format), (1, 38), "{body}");
            assert_eq!(body.matches("GOOD").count(), 3, "{body}");
            let newest = body.find("GOOD0039").unwrap();
            let second = body.find("GOOD0038").unwrap();
            let third = body.find("GOOD0037").unwrap();
            assert!(newest < second && second < third, "{body}");
            assert!(body.ends_with("omitted: 37 execution details"), "{body}");
        }
    }

    #[test]
    fn digest_caps_keep_semantic_lines_and_exact_omission_counts() {
        let base = 1_700_000_000_000;
        let mut job_summaries = Vec::new();
        let mut problem_details = Vec::new();
        let mut success_details = Vec::new();
        for job_id in ["a-problem", "b-problem", "c-success"] {
            for n in 0..5 {
                let status = if job_id.ends_with("problem") && n == 0 {
                    "timeout"
                } else {
                    "success"
                };
                let execution = detail(
                    job_id,
                    &format!("{job_id}-{n:08}"),
                    status,
                    base + n * 1_000,
                    Some((1_000 + n) as u64),
                );
                if status == "success" {
                    success_details.push(execution);
                } else {
                    problem_details.push(execution);
                }
            }
            let statuses = if job_id.ends_with("problem") {
                counts(4, 0, 1, 0, 0)
            } else {
                counts(5, 0, 0, 0, 0)
            };
            job_summaries.push(job(
                job_id,
                5,
                statuses,
                Some((1_002, 1_004)),
                latest("success", base + 4_000, Some(1_004), None),
            ));
        }
        let summary = DigestSummary {
            total_jobs: 3,
            total_executions: 15,
            statuses: counts(13, 0, 2, 0, 0),
            job_summaries,
            problem_details,
            success_details,
        };
        let ctx = digest_ctx(&summary);
        let full = discord_digest_description(&ctx, 4096);
        assert!(full.ends_with("omitted: 10 execution details"), "{full}");

        let (discord_cap, discord) = (80..full.chars().count())
            .find_map(|cap| {
                let body = discord_digest_description(&ctx, cap);
                (body.contains("### Jobs") && body.contains("omitted:")).then_some((cap, body))
            })
            .expect("a partial semantic Discord rendering");
        assert!(discord.chars().count() <= discord_cap);
        assert!(
            !discord.contains('…'),
            "raw tail clipping returned:\n{discord}"
        );
        assert_exact_omission_footer(&discord, DigestFormat::Discord, 3, 15);

        let email_cap = 420;
        let (_, email) = digest_email_message(&ctx, Some(email_cap));
        assert!(email.chars().count() <= email_cap, "{email}");
        assert!(email.contains("omitted:"), "{email}");
        assert!(!email.contains('…'), "{email}");
        assert_exact_omission_footer(&email, DigestFormat::Email, 3, 15);

        // Exact metadata remains useful for cohorts far larger than the
        // bounded rows supplied to the renderer.
        let large = DigestSummary {
            total_jobs: 1_000_000,
            total_executions: 9_000_000_000,
            statuses: counts(8_999_999_900, 100, 0, 0, 0),
            job_summaries: vec![job(
                "large",
                9_000_000_000,
                counts(8_999_999_900, 100, 0, 0, 0),
                Some((1_000, 2_000)),
                latest("success", base, Some(1_000), None),
            )],
            problem_details: vec![detail(
                "large",
                "problem-0001",
                "failure",
                base,
                Some(2_000),
            )],
            success_details: vec![detail(
                "large",
                "success-0001",
                "success",
                base,
                Some(1_000),
            )],
        };
        let large_ctx = digest_ctx(&large);
        let discord = discord_digest_description(&large_ctx, usize::MAX);
        assert!(discord.chars().count() <= 4096);
        assert!(
            discord.contains("**9000000000 executions** across **1000000 jobs**"),
            "{discord}"
        );
        assert!(
            discord.contains("✅ 8999999900 success · ❌ 100 failure"),
            "{discord}"
        );
        assert!(
            discord.ends_with("omitted: 999999 job summaries, 8999999999 execution details"),
            "{discord}"
        );
    }

    fn email_body(ctx: &DigestMsgCtx<'_>, cap: usize) -> String {
        digest_email_message(ctx, Some(cap)).1
    }

    /// A complete cohort of successful jobs, given as (id, schedule label).
    fn jobs_only(jobs: &[(&str, Option<&str>)]) -> DigestSummary {
        DigestSummary {
            total_jobs: jobs.len() as u64,
            job_summaries: jobs
                .iter()
                .map(|(job_id, schedule)| {
                    let latest = latest("success", 0, None, *schedule);
                    job(job_id, 1, counts(1, 0, 0, 0, 0), None, latest)
                })
                .collect(),
            ..DigestSummary::default()
        }
    }

    #[test]
    fn digest_shows_the_footer_alone_when_nothing_else_fits() {
        let summary = jobs_only(&[("a", None)]);
        let footer = "omitted: 1 job summary";
        assert_eq!(email_body(&digest_ctx(&summary), footer.len()), footer);
    }

    #[test]
    fn digest_leaves_out_an_oversized_schedule() {
        let label = "s".repeat(DIGEST_MAX_FIELD_CHARS + 1);
        let summary = jobs_only(&[("a", Some(&label))]);
        let ctx = digest_ctx(&summary);
        for body in [
            email_body(&ctx, usize::MAX),
            discord_digest_description(&ctx, 4096),
        ] {
            assert!(body.contains("latest"), "{body}");
            assert!(!body.contains("schedule"), "{body}");
        }
    }

    #[test]
    fn digest_drops_only_the_schedule_that_does_not_fit() {
        let summary = jobs_only(&[("a", Some("first")), ("b", Some("second"))]);
        let ctx = digest_ctx(&summary);
        let full = email_body(&ctx, usize::MAX);
        assert_eq!(
            email_body(&ctx, full.chars().count() - 1),
            full.replace("; schedule=second", "")
        );
    }

    #[test]
    fn digest_skips_only_the_base_line_that_does_not_fit() {
        let host = "h".repeat(400);
        let summary = jobs_only(&[("a", None)]);
        let ctx = DigestMsgCtx {
            recorded_host: &host,
            ..digest_ctx(&summary)
        };
        let full = email_body(&ctx, usize::MAX);
        let without_host = full.replace(&format!("host: {host}\n"), "");
        assert_eq!(email_body(&ctx, without_host.chars().count()), without_host);
    }

    #[test]
    fn digest_admits_jobs_before_problem_details() {
        let summary = DigestSummary {
            total_executions: 1,
            statuses: counts(0, 1, 0, 0, 0),
            problem_details: vec![detail("a", "1", "failure", 0, None)],
            ..jobs_only(&[("a", None)])
        };
        let ctx = digest_ctx(&summary);
        let full = email_body(&ctx, usize::MAX);
        let body = email_body(&ctx, full.chars().count() - 1);
        assert_eq!(digest_shown(&body, DigestFormat::Email), (1, 0), "{body}");
        assert!(body.ends_with("\nomitted: 1 execution detail"), "{body}");
    }

    #[test]
    fn digest_admits_nothing_after_a_job_or_problem_that_does_not_fit() {
        // Without the long id, the cap has room for the entry after it.
        let long = "a".repeat(400);
        let jobs = jobs_only(&[(&long, None), ("b", None)]);
        let executions = DigestSummary {
            total_executions: 2,
            statuses: counts(1, 1, 0, 0, 0),
            problem_details: vec![detail(&long, "problem", "failure", 0, None)],
            success_details: vec![detail("b", "success", "success", 0, None)],
            ..DigestSummary::default()
        };
        for (summary, omitted) in [
            (jobs, "statuses: none\nomitted: 2 job summaries"),
            (
                executions,
                "statuses: success=1, failure=1\nomitted: 2 execution details",
            ),
        ] {
            let ctx = digest_ctx(&summary);
            let cap = email_body(&ctx, usize::MAX).chars().count() - long.len();
            let body = email_body(&ctx, cap);
            assert!(body.ends_with(omitted), "{body}");
        }
    }

    #[test]
    fn digest_details_shorter_than_the_footer_stop_at_the_first_misfit() {
        // Epoch timestamps make a detail line shorter than the footer, so both
        // details without a footer fit where one detail with a footer does not.
        for (status, statuses) in [
            ("failure", counts(0, 2, 0, 0, 0)),
            ("success", counts(2, 0, 0, 0, 0)),
        ] {
            let details = vec![
                detail("a", "1", status, 0, None),
                detail("a", "2", status, 0, None),
            ];
            let mut summary = DigestSummary {
                total_executions: 2,
                statuses,
                ..DigestSummary::default()
            };
            if status == "success" {
                summary.success_details = details;
            } else {
                summary.problem_details = details;
            }

            // The complete digest is tried first, so it needs no footer room.
            let ctx = digest_ctx(&summary);
            let full = discord_digest_description(&ctx, 4096);
            assert_eq!(digest_shown(&full, DigestFormat::Discord), (0, 2));
            assert_eq!(discord_digest_description(&ctx, full.chars().count()), full);

            // An identity line that does not fit rules the complete digest out.
            let host = "h".repeat(400);
            let ctx = DigestMsgCtx {
                recorded_host: &host,
                ..digest_ctx(&summary)
            };
            let identity = full.lines().next().unwrap().chars().count() + 1;
            let body = discord_digest_description(&ctx, full.chars().count() - identity);
            assert!(body.starts_with("**2 executions**"), "{body}");
            assert!(body.ends_with("omitted: 2 execution details"), "{body}");
        }
    }

    #[test]
    fn digest_defensively_bounds_every_preaggregated_prefix() {
        let base = 1_700_000_000_000;
        let job_count = DIGEST_MAX_JOB_SUMMARIES + 5;
        let problem_count = DIGEST_MAX_PROBLEM_DETAILS + 5;
        let success_count = DIGEST_MAX_SUCCESS_DETAILS + 5;
        let summary = DigestSummary {
            total_jobs: job_count as u64,
            total_executions: (problem_count + success_count) as u64,
            statuses: counts(success_count as u64, problem_count as u64, 0, 0, 0),
            job_summaries: (0..job_count)
                .map(|index| {
                    job(
                        &format!("job-{index:03}"),
                        1,
                        counts(1, 0, 0, 0, 0),
                        Some((1_000, 1_000)),
                        latest("success", base + index as i64, Some(1_000), None),
                    )
                })
                .collect(),
            problem_details: (0..problem_count)
                .map(|index| {
                    detail(
                        "job-000",
                        &format!("problem-{index:08}"),
                        "failure",
                        base + index as i64,
                        Some(1_000),
                    )
                })
                .collect(),
            success_details: (0..success_count)
                .map(|index| {
                    detail(
                        "job-001",
                        &format!("success-{index:08}"),
                        "success",
                        base + index as i64,
                        Some(1_000),
                    )
                })
                .collect(),
        };

        let body = discord_digest_description(&digest_ctx(&summary), usize::MAX);
        assert!(body.chars().count() <= 4096);
        assert!(
            !body.contains("### Recent successes"),
            "success detail must wait until every exact problem detail is available:\n{body}"
        );
        assert_exact_omission_footer(
            &body,
            DigestFormat::Discord,
            job_count as u64,
            (problem_count + success_count) as u64,
        );

        let (_, email) = digest_email_message(&digest_ctx(&summary), Some(usize::MAX));
        assert_eq!(
            digest_shown(&email, DigestFormat::Email),
            (
                DIGEST_MAX_JOB_SUMMARIES as u64,
                DIGEST_MAX_PROBLEM_DETAILS as u64
            ),
            "an uncapped body still shows at most the bounded prefixes:\n{email}"
        );
        // Five problem details past the bounded prefix, and every success.
        assert!(
            email.ends_with(&format!(
                "omitted: 5 job summaries, {} execution details",
                success_count + 5
            )),
            "{email}"
        );
    }

    #[test]
    fn digest_unicode_and_tiny_caps_never_split_text() {
        let job_id = "café-東京-🧪";
        let summary = DigestSummary {
            total_jobs: 1,
            total_executions: 1,
            statuses: counts(0, 1, 0, 0, 0),
            job_summaries: vec![job(
                job_id,
                1,
                counts(0, 1, 0, 0, 0),
                Some((1_234, 1_234)),
                latest(
                    "failure",
                    1_700_000_000_000,
                    Some(1_234),
                    Some("nuit 🌙\nproduction"),
                ),
            )],
            problem_details: vec![detail(
                job_id,
                "🧪🧪🧪🧪🧪🧪🧪🧪-suffix",
                "failure",
                1_700_000_000_000,
                Some(1_234),
            )],
            success_details: vec![],
        };
        let ctx = DigestMsgCtx {
            recorded_host: "hébergeur-🛰️",
            ..digest_ctx(&summary)
        };

        let full = discord_digest_description(&ctx, 4096);
        assert!(full.contains("**café-東京-🧪**"), "{full}");
        assert!(full.contains("schedule nuit 🌙 production"), "{full}");
        assert!(full.contains("🧪🧪🧪🧪🧪🧪🧪🧪"), "{full}");
        for cap in 0..80 {
            let body = discord_digest_description(&ctx, cap);
            assert!(body.chars().count() <= cap, "cap={cap}, body={body:?}");
            assert!(!body.contains('…'));
        }
        assert!(discord_digest_description(&ctx, 0).is_empty());
        let (_, tiny_email) = digest_email_message(&ctx, Some(1));
        assert!(tiny_email.is_empty());
    }
}
