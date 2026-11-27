//! Delivery (SPEC §8): bounded synchronous sends over reqwest (Discord
//! webhooks) and lettre (SMTP), retry backoff with jitter, Retry-After
//! handling, 7-day expiry, and the shared immediate-row / digest-cohort
//! delivery driver used by `run` (own events + opportunistic flush) and
//! `flush`.

use std::time::{Duration, Instant};

use lettre::transport::smtp::authentication::Credentials;
use lettre::{AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor};

use crate::config::{Config, SmtpCfg, SmtpTls};
use crate::db::{DELIVERY_RETRY_MAX_AGE_MS, Db, DeliveryRow, DigestCohortRow, StateError};
use crate::digest::DigestMsgCtx;
use crate::events::Event;
use crate::liveness::Liveness;
use crate::message::{MsgCtx, Notification, Rendered};
use crate::oplog::OpLog;
use crate::redact::Redactor;
use crate::util::{duration_ms_i64, now_ms, rfc3339};

/// Per-reporter attempt budget (connect + send): 10 seconds.
pub fn per_reporter_budget() -> Duration {
    env_ms("UATU_PER_REPORTER_BUDGET_MS").unwrap_or(Duration::from_secs(10))
}

/// Overall post-child delivery budget: 30 seconds.
pub fn overall_budget() -> Duration {
    env_ms("UATU_OVERALL_BUDGET_MS").unwrap_or(Duration::from_secs(30))
}

fn env_ms(name: &str) -> Option<Duration> {
    // Undocumented test hook; defaults are the SPEC-mandated budgets.
    std::env::var(name)
        .ok()?
        .parse()
        .ok()
        .map(Duration::from_millis)
}

fn attempt_budget(deadline: Option<Instant>) -> Duration {
    match deadline {
        Some(d) => per_reporter_budget().min(d.saturating_duration_since(Instant::now())),
        None => per_reporter_budget(),
    }
}

/// A delivery counts as "delayed" when retried or sent well after the event.
const DELAYED_THRESHOLD_MS: i64 = 90_000;

/// Bounds for a flush with a deadline (the child-exit path): how many due
/// rows it materializes, and the largest cohort it aggregates. Explicit
/// `flush` has neither limit and is the recommended queue drain.
const OPPORTUNISTIC_SCAN_LIMIT: usize = 256;
const OPPORTUNISTIC_DIGEST_MAX_MEMBERS: i64 = 2_048;

/// Backoff schedule: 1m, 5m, 25m, 2h, then every 6h (SPEC §8).
/// `attempts_failed` is the total failures so far (≥1).
fn backoff_base(attempts_failed: i64) -> Duration {
    match attempts_failed {
        i64::MIN..=1 => Duration::from_mins(1),
        2 => Duration::from_mins(5),
        3 => Duration::from_mins(25),
        4 => Duration::from_hours(2),
        _ => Duration::from_hours(6),
    }
}

/// Largest Retry-After we will honor (1 day). Discord sends seconds or
/// fractional seconds; anything larger is a broken/hostile server and must
/// not be able to schedule a delivery past the 7-day expiry horizon — and
/// must never panic the wrapper (NaN/inf/negative all parse as f64).
const MAX_RETRY_AFTER_SECS: f64 = 86_400.0;

/// Total parse of a Retry-After header value: seconds (possibly fractional)
/// → bounded Duration. Anything non-finite, negative, or unparseable → None.
fn parse_retry_after(value: &str) -> Option<Duration> {
    let secs: f64 = value.trim().parse().ok()?;
    if !secs.is_finite() || secs < 0.0 {
        return None;
    }
    Duration::try_from_secs_f64(secs.min(MAX_RETRY_AFTER_SECS)).ok()
}

/// Apply ±20% jitter, then honor Retry-After when it exceeds the scheduled
/// backoff (SPEC §8, Discord rate limits).
fn next_attempt_delay(attempts_failed: i64, retry_after: Option<Duration>) -> Duration {
    use rand::RngExt;
    let base = backoff_base(attempts_failed);
    let jitter = rand::rng().random_range(0.8..=1.2);
    let scheduled = base.mul_f64(jitter);
    match retry_after {
        Some(ra) if ra > scheduled => ra,
        _ => scheduled,
    }
}

/// When to retry something that has now failed `prior_attempts + 1` times.
fn next_attempt_ms(prior_attempts: i64, retry_after: Option<Duration>) -> i64 {
    let delay = next_attempt_delay(prior_attempts + 1, retry_after);
    now_ms().saturating_add(duration_ms_i64(delay))
}

pub enum SendOutcome {
    Delivered,
    Failed {
        error: String,
        retry_after: Option<Duration>,
    },
}

impl SendOutcome {
    fn failed(error: String) -> SendOutcome {
        SendOutcome::Failed {
            error,
            retry_after: None,
        }
    }
}

pub struct Sender {
    rt: tokio::runtime::Runtime,
    client: reqwest::Client,
}

impl Sender {
    pub fn new() -> Result<Sender, String> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| format!("cannot build async runtime: {e}"))?;
        let client = reqwest::Client::builder()
            .user_agent(concat!("uatu/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| format!("cannot build HTTP client: {e}"))?;
        Ok(Sender { rt, client })
    }

    /// One synchronous attempt, finished or abandoned within `budget`.
    pub fn send(&self, rendered: &Rendered<'_>, budget: Duration) -> SendOutcome {
        match rendered {
            Rendered::Discord {
                webhook_url,
                payload,
            } => self.send_discord(webhook_url, payload, budget),
            Rendered::Email {
                smtp,
                subject,
                body,
            } => self.send_smtp(smtp, subject, body, budget),
        }
    }

    fn send_discord(
        &self,
        webhook_url: &str,
        payload: &serde_json::Value,
        budget: Duration,
    ) -> SendOutcome {
        let fut = async {
            match self
                .client
                .post(webhook_url)
                .json(payload)
                .timeout(budget)
                .send()
                .await
            {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        SendOutcome::Delivered
                    } else if status.as_u16() == 429 {
                        let retry_after = resp
                            .headers()
                            .get("retry-after")
                            .and_then(|v| v.to_str().ok())
                            .and_then(parse_retry_after);
                        SendOutcome::Failed {
                            error: "discord webhook rate limited (429)".to_string(),
                            retry_after,
                        }
                    } else {
                        SendOutcome::failed(format!("discord webhook returned HTTP {status}"))
                    }
                }
                Err(e) => SendOutcome::failed(format!(
                    "discord webhook request failed: {}",
                    e.without_url()
                )),
            }
        };
        self.rt.block_on(async {
            match tokio::time::timeout(budget + Duration::from_secs(1), fut).await {
                Ok(outcome) => outcome,
                Err(_) => SendOutcome::failed(format!(
                    "discord send exceeded {}s budget",
                    budget.as_secs_f64()
                )),
            }
        })
    }

    fn send_smtp(&self, cfg: &SmtpCfg, subject: &str, body: &str, budget: Duration) -> SendOutcome {
        let result = self.rt.block_on(async {
            tokio::time::timeout(budget, send_smtp_inner(cfg, subject, body)).await
        });
        match result {
            Ok(Ok(())) => SendOutcome::Delivered,
            Ok(Err(e)) => SendOutcome::failed(e),
            Err(_) => SendOutcome::failed(format!(
                "smtp send exceeded {}s budget",
                budget.as_secs_f64()
            )),
        }
    }
}

async fn send_smtp_inner(cfg: &SmtpCfg, subject: &str, body: &str) -> Result<(), String> {
    let tls = cfg.tls.unwrap_or(crate::config::DEFAULT_SMTP_TLS);
    let mut builder = match tls {
        SmtpTls::Starttls => AsyncSmtpTransport::<Tokio1Executor>::starttls_relay(&cfg.host)
            .map_err(|e| format!("smtp starttls setup: {e}"))?,
        SmtpTls::Smtps => AsyncSmtpTransport::<Tokio1Executor>::relay(&cfg.host)
            .map_err(|e| format!("smtp tls setup: {e}"))?,
        SmtpTls::None => AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(&cfg.host),
    };
    builder = builder.port(cfg.port.unwrap_or(tls.default_port()));
    if let (Some(user), Some(pass)) = (&cfg.username, &cfg.password) {
        builder = builder.credentials(Credentials::new(user.clone(), pass.clone()));
    }
    let transport = builder.build();

    let mut msg = Message::builder()
        .from(
            cfg.from
                .parse()
                .map_err(|e| format!("invalid from address {:?}: {e}", cfg.from))?,
        )
        .subject(subject);
    for r in &cfg.recipients {
        msg = msg.to(r
            .parse()
            .map_err(|e| format!("invalid recipient {r:?}: {e}"))?);
    }
    let email = msg
        .header(lettre::message::header::ContentType::TEXT_PLAIN)
        .body(body.to_string())
        .map_err(|e| format!("cannot build email: {e}"))?;
    transport
        .send(email)
        .await
        .map(|_| ())
        .map_err(|e| format!("smtp send failed: {e}"))
}

pub struct DeliverCtx<'a> {
    db: &'a Db,
    cfg: &'a Config,
    oplog: &'a OpLog,
    sender: &'a Sender,
    redactor: &'a Redactor,
    host: String,
}

impl<'a> DeliverCtx<'a> {
    pub fn new(
        db: &'a Db,
        cfg: &'a Config,
        oplog: &'a OpLog,
        sender: &'a Sender,
        redactor: &'a Redactor,
    ) -> Self {
        DeliverCtx {
            db,
            cfg,
            oplog,
            sender,
            redactor,
            host: cfg.host_name(),
        }
    }
}

/// Attempt one claimed delivery row (state `sending`, owned by us) and write
/// its final state. Never returns an error: failures queue or expire. With a
/// `deadline` (the `run` path), the attempt is cut to the time left and the
/// state writes cannot wait for SQLite beyond it.
fn deliver_row(ctx: &DeliverCtx, row: &DeliveryRow, deadline: Option<Instant>) {
    let budget = attempt_budget(deadline);
    let run_id = ("run_id", serde_json::json!(row.run_id));
    ctx.oplog.info(
        "delivery_attempted",
        &format!("attempting {} via {}", row.event, row.reporter),
        &[
            run_id.clone(),
            ("job_id", serde_json::json!(row.job_id)),
            ("reporter", serde_json::json!(row.reporter)),
            ("attempt", serde_json::json!(row.attempt_count + 1)),
        ],
    );

    if now_ms().saturating_sub(row.created_ms) > DELIVERY_RETRY_MAX_AGE_MS {
        let _ = ctx.db.with_deadline(deadline, || {
            ctx.db
                .delivery_expired(row.id, "retry max age (7d) exceeded")
        });
        ctx.oplog.warn(
            "delivery_expired",
            &format!("{} via {} expired after 7d", row.event, row.reporter),
            &[run_id],
        );
        return;
    }

    match attempt_send(ctx, row, budget, deadline) {
        Ok(SendOutcome::Delivered) => {
            let _ = ctx
                .db
                .with_deadline(deadline, || ctx.db.delivery_delivered(row.id, now_ms()));
            ctx.oplog.info(
                "delivery_succeeded",
                &format!("{} via {} delivered", row.event, row.reporter),
                &[run_id],
            );
        }
        Ok(SendOutcome::Failed { error, retry_after }) => {
            let next = next_attempt_ms(row.attempt_count, retry_after);
            let error = ctx.redactor.redact_str(&error);
            let _ = ctx
                .db
                .with_deadline(deadline, || ctx.db.delivery_queued(row.id, next, &error));
            ctx.oplog.warn(
                "delivery_failed",
                &format!("{} via {} failed: {error}", row.event, row.reporter),
                &[
                    run_id,
                    ("next_attempt_at", serde_json::json!(rfc3339(next))),
                ],
            );
        }
        Err(permanent) => {
            let permanent = ctx.redactor.redact_str(&permanent);
            let _ = ctx
                .db
                .with_deadline(deadline, || ctx.db.delivery_expired(row.id, &permanent));
            ctx.oplog.warn(
                "delivery_expired",
                &format!("{} via {}: {permanent}", row.event, row.reporter),
                &[run_id],
            );
        }
    }
}

/// Attempt rows inserted already claimed by this wrapper. Once `deadline`
/// has passed the rest stay `sending`; reconciliation requeues them after
/// this wrapper exits. Without a `ctx` (no `Sender` could be built) nothing
/// can be sent, so each row goes back to `queued` with no attempt counted.
pub fn deliver_claimed(
    db: &Db,
    ctx: Option<&DeliverCtx>,
    rows: &[DeliveryRow],
    deadline: Option<Instant>,
) {
    for row in rows {
        if deadline.is_some_and(|d| Instant::now() >= d) {
            return;
        }
        match ctx {
            Some(ctx) => deliver_row(ctx, row, deadline),
            None => {
                let _ = db.with_deadline(deadline, || db.delivery_requeue(row.id, now_ms()));
            }
        }
    }
}

/// Err(_) means permanently undeliverable (no such reporter/run/event).
fn attempt_send(
    ctx: &DeliverCtx,
    row: &DeliveryRow,
    budget: Duration,
    deadline: Option<Instant>,
) -> Result<SendOutcome, String> {
    let Some(event) = Event::parse(&row.event) else {
        return Err(format!("unknown event {:?}", row.event));
    };
    let run = match ctx
        .db
        .with_deadline(deadline, || ctx.db.get_run(&row.run_id))
    {
        Ok(Some(run)) => run,
        Ok(None) => return Err("run row no longer exists".to_string()),
        Err(e) => return Ok(SendOutcome::failed(format!("cannot read run: {e}"))),
    };
    let Some(reporter) = ctx.cfg.reporter(&row.reporter) else {
        return Err(format!("reporter {:?} is not configured", row.reporter));
    };

    let now = now_ms();
    let delayed = (row.attempt_count > 0 || now - row.created_ms > DELAYED_THRESHOLD_MS)
        .then_some((row.created_ms, now));

    // Failure notifications include capped redacted output tails (SPEC §8),
    // resolved via job-effective failure_output at delivery time.
    let include_tails = event == Event::Failure && ctx.cfg.failure_output(&row.job_id);
    let rendered = Notification::Run(&MsgCtx::for_run(
        &run,
        event,
        &ctx.host,
        delayed,
        include_tails,
    ))
    .render(reporter);
    Ok(ctx.sender.send(&rendered, budget))
}

fn deliver_digest_claim(
    ctx: &DeliverCtx,
    claim: &DigestCohortRow,
    me: &Liveness,
    deadline: Option<Instant>,
) {
    let reporter = ("reporter", serde_json::json!(claim.reporter));
    ctx.oplog.info(
        "delivery_attempted",
        &format!("attempting {} digest via {}", claim.period, claim.reporter),
        &[
            reporter.clone(),
            ("attempt", serde_json::json!(claim.attempt_count + 1)),
        ],
    );

    if now_ms().saturating_sub(claim.end_ms) > DELIVERY_RETRY_MAX_AGE_MS {
        let _ = ctx.db.with_deadline(deadline, || {
            ctx.db
                .digest_cohort_expired(claim.id, me, "retry max age (7d) exceeded")
        });
        ctx.oplog.warn(
            "delivery_expired",
            &format!(
                "{} digest via {} expired after 7d",
                claim.event, claim.reporter
            ),
            &[reporter],
        );
        return;
    }

    match attempt_send_digest(ctx, claim, me, deadline) {
        Ok(Some((SendOutcome::Delivered, jobs, executions))) => {
            let _ = ctx.db.with_deadline(deadline, || {
                ctx.db.digest_cohort_delivered(claim.id, me, now_ms())
            });
            ctx.oplog.info(
                "delivery_succeeded",
                &format!("{} digest via {} delivered", claim.event, claim.reporter),
                &[
                    reporter,
                    ("digest_jobs", serde_json::json!(jobs)),
                    ("digest_count", serde_json::json!(executions)),
                ],
            );
        }
        Ok(Some((SendOutcome::Failed { error, retry_after }, jobs, executions))) => {
            let next = next_attempt_ms(claim.attempt_count, retry_after);
            let error = ctx.redactor.redact_str(&error);
            let _ = ctx.db.with_deadline(deadline, || {
                ctx.db.digest_cohort_queued(claim.id, me, next, &error)
            });
            ctx.oplog.warn(
                "delivery_failed",
                &format!(
                    "{} digest via {} failed: {error}",
                    claim.event, claim.reporter
                ),
                &[
                    reporter,
                    ("digest_jobs", serde_json::json!(jobs)),
                    ("digest_count", serde_json::json!(executions)),
                    ("next_attempt_at", serde_json::json!(rfc3339(next))),
                ],
            );
        }
        Ok(None) => {
            // Aggregate loading/rendering consumed the remaining post-child
            // budget. Reopen the cohort without counting a network attempt.
            let _ = ctx.db.with_deadline(deadline, || {
                ctx.db.digest_cohort_requeue(claim.id, me, now_ms())
            });
        }
        Err(permanent) => {
            let permanent = ctx.redactor.redact_str(&permanent);
            let _ = ctx.db.with_deadline(deadline, || {
                ctx.db.digest_cohort_expired(claim.id, me, &permanent)
            });
            ctx.oplog.warn(
                "delivery_expired",
                &format!("{} digest via {}: {permanent}", claim.event, claim.reporter),
                &[reporter],
            );
        }
    }
}

/// `Err` means permanently undeliverable. `Ok(None)` means aggregate
/// preparation exhausted the post-child deadline before network I/O began.
/// Otherwise the outcome with the job and execution totals it covered.
fn attempt_send_digest(
    ctx: &DeliverCtx,
    claim: &DigestCohortRow,
    me: &Liveness,
    deadline: Option<Instant>,
) -> Result<Option<(SendOutcome, u64, u64)>, String> {
    if claim.event != Event::Digest.as_str() {
        return Err(format!(
            "digest delivery does not support event {:?}",
            claim.event
        ));
    }
    let Some(reporter) = ctx.cfg.reporter(&claim.reporter) else {
        return Err(format!("reporter {:?} is not configured", claim.reporter));
    };

    let summary = match ctx
        .db
        .with_deadline(deadline, || ctx.db.digest_summary(claim.id, me))
    {
        Ok(summary) => summary,
        Err(_) if attempt_budget(deadline).is_zero() => return Ok(None),
        Err(e) => {
            return Ok(Some((
                SendOutcome::failed(format!("cannot load digest aggregate: {e}")),
                0,
                0,
            )));
        }
    };
    if summary.total_executions == 0 {
        return Err("digest contains no existing terminal run rows".to_string());
    }

    let rendered = Notification::Digest(&DigestMsgCtx {
        period: &claim.period,
        window_start_ms: claim.start_ms,
        window_end_ms: claim.end_ms,
        recorded_host: &claim.host,
        summary: &summary,
        delayed: (claim.attempt_count > 0).then(|| (claim.end_ms, now_ms())),
    })
    .render(reporter);
    let budget = attempt_budget(deadline);
    if budget.is_zero() {
        return Ok(None);
    }
    Ok(Some((
        ctx.sender.send(&rendered, budget),
        summary.total_jobs,
        summary.total_executions,
    )))
}

/// Claim and deliver all due queued rows, immediate alerts before periodic
/// summaries. Without a `deadline` (`flush`) the pass is exhaustive. With one
/// (`run`'s opportunistic flush) it stops there, materializes only a bounded
/// prefix of each queue, and leaves oversized cohorts for `flush`. `Err`
/// means a queue could not be listed; what was listed is still worked.
pub fn deliver_due(
    ctx: &DeliverCtx,
    me: &Liveness,
    deadline: Option<Instant>,
) -> Result<(), StateError> {
    let expired = || deadline.is_some_and(|d| Instant::now() >= d);
    let (scan_limit, max_members) = match deadline {
        Some(_) => (
            Some(OPPORTUNISTIC_SCAN_LIMIT),
            Some(OPPORTUNISTIC_DIGEST_MAX_MEMBERS),
        ),
        None => (None, None),
    };

    if expired() {
        return Ok(());
    }
    let due = ctx
        .db
        .with_deadline(deadline, || ctx.db.due_deliveries(now_ms(), scan_limit))?;
    for row in due {
        if expired() {
            return Ok(()); // remaining rows stay queued and due
        }
        match ctx
            .db
            .with_deadline(deadline, || ctx.db.claim_delivery(row.id, me))
        {
            Ok(true) => {}
            _ => continue, // someone else took it
        }
        if attempt_budget(deadline).is_zero() {
            let _ = ctx
                .db
                .with_deadline(deadline, || ctx.db.delivery_requeue(row.id, now_ms()));
            return Ok(());
        }
        deliver_row(ctx, &row, deadline);
    }

    if expired() {
        return Ok(());
    }
    let cohorts = ctx.db.with_deadline(deadline, || {
        ctx.db.due_digest_cohorts(now_ms(), scan_limit, max_members)
    })?;
    for cohort in cohorts {
        if expired() {
            return Ok(());
        }
        let claim = match ctx.db.with_deadline(deadline, || {
            ctx.db.claim_digest_cohort(cohort.id, me, now_ms())
        }) {
            Ok(Some(claim)) => claim,
            _ => continue,
        };
        // Close the insertion race between listing and claiming without
        // running aggregate queries for a cohort that crossed the bound.
        if max_members.is_some_and(|max| claim.member_count > max) {
            let _ = ctx.db.with_deadline(deadline, || {
                ctx.db.digest_cohort_requeue(claim.id, me, now_ms())
            });
            continue;
        }
        deliver_digest_claim(ctx, &claim, me, deadline);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_follows_the_spec_schedule_within_20_percent_jitter() {
        // SPEC §8: 1m, 5m, 25m, 2h, then every 6h.
        for (failures, secs) in [
            (1, 60),
            (2, 300),
            (3, 1500),
            (4, 7200),
            (5, 21600),
            (50, 21600),
        ] {
            let nominal = Duration::from_secs(secs);
            for _ in 0..200 {
                let d = next_attempt_delay(failures, None);
                assert!(
                    d >= nominal.mul_f64(0.8) && d <= nominal.mul_f64(1.2),
                    "failure {failures}: {d:?} vs {nominal:?}"
                );
            }
        }
    }

    #[test]
    fn retry_after_honored_when_larger() {
        let big = Duration::from_secs(3600);
        assert_eq!(next_attempt_delay(1, Some(big)), big);
        let small = Duration::from_secs(1);
        let d = next_attempt_delay(4, Some(small));
        assert!(d >= Duration::from_secs(7200).mul_f64(0.8));
    }

    #[test]
    fn parse_retry_after_cases() {
        assert_eq!(parse_retry_after("3600"), Some(Duration::from_secs(3600)));
        assert_eq!(parse_retry_after("1.5"), Some(Duration::from_millis(1500)));
        assert_eq!(parse_retry_after("nan"), None);
        assert_eq!(parse_retry_after("inf"), None);
        assert_eq!(parse_retry_after("-5"), None);
        assert_eq!(parse_retry_after(""), None);
        assert_eq!(parse_retry_after("soon"), None);
        assert_eq!(
            parse_retry_after("1e300"),
            Some(Duration::from_secs(86_400))
        );
    }
}
