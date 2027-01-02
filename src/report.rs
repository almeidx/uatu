//! Delivery: bounded synchronous sends over reqwest (Discord
//! webhooks) and lettre (SMTP), retry backoff with jitter, Retry-After
//! handling, 7-day expiry, and the shared immediate-row / digest-cohort
//! delivery driver used by `run` (own events + opportunistic flush) and
//! `flush`.

use std::time::{Duration, Instant};

use lettre::transport::smtp::authentication::Credentials;
use lettre::{AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor};

use crate::config::{Config, SmtpCfg, SmtpTls};
use crate::db::{
    Claim, DELIVERY_RETRY_MAX_AGE_MS, Db, DeliveryRow, DigestCohortRow, Settlement, StateError,
};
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
    // Test hook; unset, the budgets above apply.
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

/// Backoff schedule: 1m, 5m, 25m, 2h, then every 6h.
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
/// backoff (Discord rate limits).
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
                .map_err(|e| format!("invalid from address: {e}"))?,
        )
        .subject(subject);
    for (i, r) in cfg.recipients.iter().enumerate() {
        msg = msg.to(r
            .parse()
            .map_err(|e| format!("invalid address {} in recipients: {e}", i + 1))?);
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

/// Hand a claim back, due again at once: nothing was attempted.
fn released_now() -> Settlement<'static> {
    Settlement::Released {
        retry_at_ms: now_ms(),
    }
}

/// What an attempt at a claimed row or cohort came to.
enum Attempt {
    /// A send finished, or could not start because local state was
    /// unreadable. `totals` are the jobs and executions a digest covered.
    Sent {
        outcome: SendOutcome,
        totals: Option<(u64, u64)>,
    },
    /// Preparation used up the post-child budget before any network I/O.
    OutOfBudget,
    /// Past the retry horizon.
    TooOld,
    /// Can never be delivered: no such reporter, run or event.
    Undeliverable(String),
}

/// Settle a claim the way its attempt came out, and log that. Never returns
/// an error: failures queue or expire. With a `deadline` (the `run` path) the
/// state write cannot wait for SQLite beyond it. A settlement that did not
/// apply is logged as such, without the retry or expiry it failed to store.
fn settle(
    ctx: &DeliverCtx,
    label: &str,
    mut fields: Vec<(&str, serde_json::Value)>,
    prior_attempts: i64,
    attempt: Attempt,
    deadline: Option<Instant>,
    write: impl FnOnce(Settlement<'_>) -> Result<bool, StateError>,
) {
    let unrecorded = |settlement: Settlement<'_>| {
        let why = match ctx.db.with_deadline(deadline, || write(settlement)) {
            Ok(true) => return None,
            Ok(false) => "no longer claimed by this wrapper".to_string(),
            Err(e) => e.to_string(),
        };
        Some(format!("; outcome not recorded: {why}"))
    };
    let (reason, expired) = match attempt {
        Attempt::Sent { outcome, totals } => {
            if let Some((jobs, executions)) = totals {
                fields.push(("digest_jobs", serde_json::json!(jobs)));
                fields.push(("digest_count", serde_json::json!(executions)));
            }
            match outcome {
                SendOutcome::Delivered => {
                    let note = unrecorded(Settlement::Delivered { at_ms: now_ms() });
                    ctx.oplog.info(
                        "delivery_succeeded",
                        &format!("{label} delivered{}", note.unwrap_or_default()),
                        &fields,
                    );
                }
                SendOutcome::Failed { error, retry_after } => {
                    let retry_at_ms = next_attempt_ms(prior_attempts, retry_after);
                    let error = ctx.redactor.redact_str(&error);
                    let note = unrecorded(Settlement::Failed {
                        retry_at_ms,
                        error: &error,
                    });
                    if note.is_none() {
                        fields.push(("next_attempt_at", serde_json::json!(rfc3339(retry_at_ms))));
                    }
                    ctx.oplog.warn(
                        "delivery_failed",
                        &format!("{label} failed: {error}{}", note.unwrap_or_default()),
                        &fields,
                    );
                }
            }
            return;
        }
        Attempt::OutOfBudget => {
            unrecorded(released_now());
            return;
        }
        Attempt::TooOld => (
            "retry max age (7d) exceeded".to_string(),
            format!("{label} expired after 7d"),
        ),
        Attempt::Undeliverable(reason) => {
            let reason = ctx.redactor.redact_str(&reason);
            let expired = format!("{label}: {reason}");
            (reason, expired)
        }
    };
    match unrecorded(Settlement::Expired { reason: &reason }) {
        None => ctx.oplog.warn("delivery_expired", &expired, &fields),
        Some(note) => {
            ctx.oplog.warn(
                "delivery_failed",
                &format!("{label}: {reason}{note}"),
                &fields,
            );
        }
    }
}

/// Attempt one claimed row and settle it.
fn deliver_row(ctx: &DeliverCtx, claim: &Claim<'_, DeliveryRow>, deadline: Option<Instant>) {
    let label = format!("{} via {}", claim.event, claim.reporter);
    let run_id = ("run_id", serde_json::json!(claim.run_id));
    ctx.oplog.info(
        "delivery_attempted",
        &format!("attempting {label}"),
        &[
            run_id.clone(),
            ("job_id", serde_json::json!(claim.job_id)),
            ("reporter", serde_json::json!(claim.reporter)),
            ("attempt", serde_json::json!(claim.attempt_count + 1)),
        ],
    );
    let attempt = attempt_row(ctx, claim, deadline);
    settle(
        ctx,
        &label,
        vec![run_id],
        claim.attempt_count,
        attempt,
        deadline,
        |settlement| ctx.db.settle_delivery(claim, settlement),
    );
}

/// Attempt rows inserted already claimed by this wrapper. Once `deadline`
/// has passed the rest stay `sending`; reconciliation requeues them after
/// this wrapper exits. Without a `ctx` (no `Sender` could be built) nothing
/// can be sent, so each row goes back to `queued` with no attempt counted.
pub fn deliver_claimed(
    db: &Db,
    ctx: Option<&DeliverCtx>,
    claims: &[Claim<'_, DeliveryRow>],
    deadline: Option<Instant>,
) {
    for claim in claims {
        if deadline.is_some_and(|d| Instant::now() >= d) {
            return;
        }
        match ctx {
            Some(ctx) => deliver_row(ctx, claim, deadline),
            None => {
                let _ = db.with_deadline(deadline, || db.settle_delivery(claim, released_now()));
            }
        }
    }
}

fn attempt_row(ctx: &DeliverCtx, row: &DeliveryRow, deadline: Option<Instant>) -> Attempt {
    let budget = attempt_budget(deadline);
    if now_ms().saturating_sub(row.created_ms) > DELIVERY_RETRY_MAX_AGE_MS {
        return Attempt::TooOld;
    }
    let Some(event) = Event::parse(&row.event) else {
        return Attempt::Undeliverable(format!("unknown event {:?}", row.event));
    };
    let sent = |outcome| Attempt::Sent {
        outcome,
        totals: None,
    };
    let run = match ctx
        .db
        .with_deadline(deadline, || ctx.db.get_run(&row.run_id))
    {
        Ok(Some(run)) => run,
        Ok(None) => return Attempt::Undeliverable("run row no longer exists".to_string()),
        Err(e) => return sent(SendOutcome::failed(format!("cannot read run: {e}"))),
    };
    let Some(reporter) = ctx.cfg.reporter(&row.reporter) else {
        return Attempt::Undeliverable(format!("reporter {:?} is not configured", row.reporter));
    };

    let now = now_ms();
    let delayed = (row.attempt_count > 0 || now - row.created_ms > DELAYED_THRESHOLD_MS)
        .then_some((row.created_ms, now));

    // Failure notifications include capped redacted output tails,
    // resolved via job-effective failure_output at delivery time.
    let include_tails = event == Event::Failure && ctx.cfg.failure_output(&row.job_id);
    let rendered = Notification::Run(&MsgCtx::for_run(
        &run,
        event,
        &ctx.host,
        delayed,
        include_tails,
        ctx.redactor,
    ))
    .render(reporter);
    sent(ctx.sender.send(&rendered, budget))
}

/// Attempt one claimed cohort and settle it with its members.
fn deliver_digest(ctx: &DeliverCtx, claim: &Claim<'_, DigestCohortRow>, deadline: Option<Instant>) {
    let reporter = ("reporter", serde_json::json!(claim.reporter));
    ctx.oplog.info(
        "delivery_attempted",
        &format!("attempting {} digest via {}", claim.period, claim.reporter),
        &[
            reporter.clone(),
            ("attempt", serde_json::json!(claim.attempt_count + 1)),
        ],
    );
    let attempt = attempt_digest(ctx, claim, deadline);
    settle(
        ctx,
        &format!("{} digest via {}", claim.event, claim.reporter),
        vec![reporter],
        claim.attempt_count,
        attempt,
        deadline,
        |settlement| {
            let members = ctx.db.settle_digest_cohort(claim, settlement)?;
            Ok(members.is_some())
        },
    );
}

fn attempt_digest(
    ctx: &DeliverCtx,
    claim: &Claim<'_, DigestCohortRow>,
    deadline: Option<Instant>,
) -> Attempt {
    if now_ms().saturating_sub(claim.end_ms) > DELIVERY_RETRY_MAX_AGE_MS {
        return Attempt::TooOld;
    }
    if claim.event != Event::Digest.as_str() {
        return Attempt::Undeliverable(format!(
            "digest delivery does not support event {:?}",
            claim.event
        ));
    }
    let Some(reporter) = ctx.cfg.reporter(&claim.reporter) else {
        return Attempt::Undeliverable(format!("reporter {:?} is not configured", claim.reporter));
    };

    let summary = match ctx
        .db
        .with_deadline(deadline, || ctx.db.digest_summary(claim))
    {
        Ok(summary) => summary,
        Err(_) if attempt_budget(deadline).is_zero() => return Attempt::OutOfBudget,
        Err(e) => {
            return Attempt::Sent {
                outcome: SendOutcome::failed(format!("cannot load digest aggregate: {e}")),
                totals: Some((0, 0)),
            };
        }
    };
    if summary.total_executions == 0 {
        return Attempt::Undeliverable("digest contains no existing terminal run rows".to_string());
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
        return Attempt::OutOfBudget;
    }
    Attempt::Sent {
        outcome: ctx.sender.send(&rendered, budget),
        totals: Some((summary.total_jobs, summary.total_executions)),
    }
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
    for id in due {
        if expired() {
            return Ok(()); // remaining rows stay queued and due
        }
        let Ok(Some(claim)) = ctx
            .db
            .with_deadline(deadline, || ctx.db.claim_delivery(id, me, now_ms()))
        else {
            continue; // someone else took it
        };
        if attempt_budget(deadline).is_zero() {
            let _ = ctx
                .db
                .with_deadline(deadline, || ctx.db.settle_delivery(&claim, released_now()));
            return Ok(());
        }
        deliver_row(ctx, &claim, deadline);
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
        let Ok(Some(claim)) = ctx.db.with_deadline(deadline, || {
            ctx.db.claim_digest_cohort(cohort.id, me, now_ms())
        }) else {
            continue;
        };
        // Close the insertion race between listing and claiming without
        // running aggregate queries for a cohort that crossed the bound.
        if max_members.is_some_and(|max| claim.member_count > max) {
            let _ = ctx.db.with_deadline(deadline, || {
                ctx.db.settle_digest_cohort(&claim, released_now())
            });
            continue;
        }
        deliver_digest(ctx, &claim, deadline);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_follows_the_schedule_within_20_percent_jitter() {
        // 1m, 5m, 25m, 2h, then every 6h.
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

    /// Settle one claimed row after `attempt` came out, and return the log
    /// entry with the row's final state. With `lost`, another owner has taken
    /// the row over behind the claim's back.
    fn settled(
        attempt: Attempt,
        lost: bool,
        deadline: Option<Instant>,
    ) -> (Option<serde_json::Value>, String) {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("uatu.db"), None).unwrap();
        let log = dir.path().join("uatu.jsonl");
        let cfg = Config::default();
        let redactor = std::sync::Arc::new(Redactor::empty());
        let oplog = OpLog::new(log.clone(), u64::MAX, redactor.clone());
        let sender = Sender::new().unwrap();
        let ctx = DeliverCtx::new(&db, &cfg, &oplog, &sender, &redactor);
        let owner = Liveness {
            pid: 10,
            start_ticks: 20,
            boot_id: "boot-a".into(),
        };
        let claim = db
            .insert_claimed_delivery("R1", "j", "failure", "discord.d", 100, &owner)
            .unwrap();
        if lost {
            assert!(db.requeue_orphaned_delivery(&claim, 200).unwrap());
            let other = Liveness {
                pid: 11,
                ..owner.clone()
            };
            db.claim_delivery(claim.id, &other, 200).unwrap().unwrap();
        }
        settle(&ctx, "it", Vec::new(), 0, attempt, deadline, |settlement| {
            db.settle_delivery(&claim, settlement)
        });
        let entry = std::fs::read_to_string(&log)
            .ok()
            .map(|text| serde_json::from_str(&text).expect("one log entry"));
        let state = db.deliveries_for_run("R1").unwrap()[0].state;
        (entry, state.to_string())
    }

    #[test]
    fn log_claims_only_what_the_settlement_stored() {
        fn sent(outcome: SendOutcome) -> Attempt {
            Attempt::Sent {
                outcome,
                totals: None,
            }
        }
        type Case = (fn() -> Attempt, &'static str, [&'static str; 2]);
        let stored: [Case; 4] = [
            (
                || sent(SendOutcome::Delivered),
                "delivered",
                ["delivery_succeeded", "it delivered"],
            ),
            (
                || sent(SendOutcome::failed("boom".to_string())),
                "queued",
                ["delivery_failed", "it failed: boom"],
            ),
            (
                || Attempt::Undeliverable("no reporter".to_string()),
                "expired",
                ["delivery_expired", "it: no reporter"],
            ),
            (
                || Attempt::TooOld,
                "expired",
                ["delivery_expired", "it expired after 7d"],
            ),
        ];
        let lost = [
            ["delivery_succeeded", "it delivered"],
            ["delivery_failed", "it failed: boom"],
            ["delivery_failed", "it: no reporter"],
            ["delivery_failed", "it: retry max age (7d) exceeded"],
        ];
        for ((attempt, state, [event, message]), [lost_event, lost_message]) in
            stored.into_iter().zip(lost)
        {
            let (entry, after) = settled(attempt(), false, None);
            let entry = entry.expect("logged");
            assert_eq!(after, state, "{entry}");
            assert_eq!([&entry["event"], &entry["message"]], [event, message]);
            assert_eq!(entry.get("next_attempt_at").is_some(), after == "queued");

            let (entry, after) = settled(attempt(), true, None);
            let entry = entry.expect("logged");
            assert_eq!(after, "sending", "{entry}");
            assert_eq!(entry["event"], lost_event);
            assert_eq!(
                entry["message"],
                format!("{lost_message}; outcome not recorded: no longer claimed by this wrapper")
            );
            assert_eq!(entry.get("next_attempt_at"), None);
        }

        let boom = sent(SendOutcome::failed("boom".to_string()));
        let (entry, after) = settled(boom, false, Some(Instant::now()));
        let entry = entry.expect("logged");
        assert_eq!(after, "sending", "{entry}");
        assert_eq!(
            entry["message"],
            "it failed: boom; outcome not recorded: state deadline exceeded"
        );
        assert_eq!(entry.get("next_attempt_at"), None);

        let (entry, after) = settled(Attempt::OutOfBudget, false, None);
        assert_eq!((entry, after.as_str()), (None, "queued"));
    }
}
