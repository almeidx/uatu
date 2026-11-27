//! Event vocabulary and routing (SPEC §4, §8): which reporters receive which
//! event for which job, and the queueing of digest memberships.
//!
//! Immediate-event routing is job events ∩ reporter events. Digest routing is
//! the job's effective cadence plus each reporter's own filter; the
//! job-effective event set plays no part in it.

use std::collections::BTreeSet;
use std::time::Instant;

use crate::config::{Config, DigestPeriod};
use crate::db::{Db, DeliveryDigest, StateError};

crate::util::string_enum! {
    pub enum Event ("event") {
        Success => "success",
        Failure => "failure",
        Recovery => "recovery",
        Stale => "stale",
        LongRun => "long_run",
        Digest => "digest",
    }
}

impl Event {
    /// Whether the event is alerted on as it happens, routed through the
    /// job-effective event set. `digest` is not: it follows the `digest`
    /// cadence keys, and only a reporter's own filter can exclude it.
    pub fn is_immediate(self) -> bool {
        self != Event::Digest
    }
}

/// What a job alerts on when neither it nor `[notify]` says (SPEC §4).
pub const DEFAULT_EVENTS: [Event; 2] = [Event::Success, Event::Failure];

/// The known events in a config list. Unknown names are skipped (SPEC §10
/// runtime leniency); `config validate` is what reports them.
fn parse_events(list: &[String]) -> BTreeSet<Event> {
    list.iter().filter_map(|name| Event::parse(name)).collect()
}

/// Job-effective events: job config > global notify > default
/// ["success", "failure"].
fn job_events(cfg: &Config, job_id: &str) -> BTreeSet<Event> {
    let list = cfg
        .jobs
        .get(job_id)
        .and_then(|j| j.events.as_deref())
        .or(cfg.notify.events.as_deref());
    match list {
        Some(list) => parse_events(list),
        None => DEFAULT_EVENTS.into(),
    }
}

/// Job-effective reporter list: job config > global notify > none.
fn job_reporters<'a>(cfg: &'a Config, job_id: &str) -> &'a [String] {
    cfg.jobs
        .get(job_id)
        .and_then(|j| j.reporters.as_deref())
        .or(cfg.notify.reporters.as_deref())
        .unwrap_or_default()
}

/// The job's reporters whose own filter accepts `event`, whatever the job's
/// event set says. Undefined reporter names are skipped.
pub fn reporters_accepting(cfg: &Config, job_id: &str, event: Event) -> Vec<String> {
    job_reporters(cfg, job_id)
        .iter()
        .filter(|name| {
            cfg.reporter(name).is_some_and(|reporter| {
                reporter
                    .events()
                    .is_none_or(|list| parse_events(list).contains(&event))
            })
        })
        .cloned()
        .collect()
}

/// Delivery targets for an immediate event: the event must be in the
/// job-effective set AND in each reporter's set (SPEC §4, §8).
pub fn reporters_for_event(cfg: &Config, job_id: &str, event: Event) -> Vec<String> {
    if !job_events(cfg, job_id).contains(&event) {
        return Vec::new();
    }
    reporters_accepting(cfg, job_id, event)
}

/// Reporters that receive this job's executions in an aggregate digest: none
/// when the job has no digest cadence.
pub fn digest_reporters(cfg: &Config, job_id: &str) -> Vec<String> {
    if cfg.digest_period(job_id) == DigestPeriod::Off {
        return Vec::new();
    }
    reporters_accepting(cfg, job_id, Event::Digest)
}

/// Queue this terminal run for its job's aggregate digest, for the given
/// [`digest_reporters`]. Rows remain per run and reporter so inspection and
/// retry state stay explainable; delivery groups them by reporter, host,
/// cadence, and UTC window across jobs. With a `deadline`, the all-reporter
/// batch rolls back unless it commits in time.
pub fn queue_digest(
    db: &Db,
    cfg: &Config,
    run_id: &str,
    job_id: &str,
    event_ms: i64,
    reporters: &[String],
    deadline: Option<Instant>,
) -> Result<(), StateError> {
    let period = cfg.digest_period(job_id);
    let Some((start_ms, end_ms)) = period.window_for(event_ms) else {
        return Ok(());
    };
    db.insert_digest_deliveries(
        run_id,
        job_id,
        Event::Digest.as_str(),
        reporters,
        event_ms,
        &DeliveryDigest {
            period: period.as_str().to_string(),
            start_ms,
            end_ms,
        },
        deadline,
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(text: &str) -> Config {
        let parsed = crate::config::parse_document(&toml::from_str(text).unwrap());
        assert!(parsed.redaction_invalid.is_none());
        parsed.config
    }

    #[test]
    fn default_events_success_failure() {
        let ev = job_events(&cfg(""), "j");
        assert_eq!(ev, BTreeSet::from([Event::Success, Event::Failure]));
    }

    #[test]
    fn per_reporter_intersection() {
        let c = cfg(r#"
[notify]
events = ["success", "failure", "recovery", "stale"]
reporters = ["discord.d", "smtp.s"]
[reporters.discord.d]
webhook_url = "https://x"
[reporters.smtp.s]
host = "h"
from = "f@x"
recipients = ["o@x"]
events = ["failure", "recovery", "stale"]
"#);
        assert_eq!(
            reporters_for_event(&c, "j", Event::Success),
            vec!["discord.d"]
        );
        assert_eq!(
            reporters_for_event(&c, "j", Event::Failure),
            vec!["discord.d", "smtp.s"]
        );
        assert!(reporters_for_event(&c, "j", Event::LongRun).is_empty());
        assert_eq!(
            reporters_accepting(&c, "j", Event::LongRun),
            vec!["discord.d"]
        );
    }

    #[test]
    fn undefined_reporter_reference_is_skipped() {
        let c = cfg("[notify]\nreporters = [\"discord.nope\"]\n");
        assert!(reporters_for_event(&c, "j", Event::Failure).is_empty());
    }

    #[test]
    fn job_overrides_notify_events() {
        let c = cfg(r#"
[notify]
events = ["success", "failure"]
reporters = ["discord.d"]
[reporters.discord.d]
webhook_url = "https://x"
[jobs.quiet]
events = ["failure", "recovery"]
"#);
        assert!(reporters_for_event(&c, "quiet", Event::Success).is_empty());
        assert_eq!(
            reporters_for_event(&c, "quiet", Event::Recovery),
            vec!["discord.d"]
        );
        assert_eq!(
            reporters_for_event(&c, "other", Event::Success),
            vec!["discord.d"]
        );
    }
}
