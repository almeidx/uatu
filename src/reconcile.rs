//! Stale-run reconciliation (SPEC §6) and orphaned-delivery requeue (SPEC §8).
//!
//! Inspecting commands call this and only ENQUEUE events; delivery happens in
//! `run` and `flush` exclusively (SPEC §3 global rules). `Err` means the
//! state could not be listed; a row that cannot be updated is skipped.

use crate::config::Config;
use crate::db::{Db, RunStatus, StateError};
use crate::events::{self, Event};
use crate::liveness::Liveness;
use crate::oplog::OpLog;
use crate::util::now_ms;

fn dead(owner: &Option<Liveness>) -> bool {
    !owner.as_ref().is_some_and(Liveness::is_alive)
}

pub fn reconcile(db: &Db, cfg: &Config, oplog: &OpLog) -> Result<(), StateError> {
    let now = now_ms();

    for run in db.runs_with_status(RunStatus::Active)? {
        if run.wrapper.is_alive() || !matches!(db.mark_stale(&run.run_id, now), Ok(true)) {
            continue;
        }
        let ids = [
            ("run_id", serde_json::json!(run.run_id)),
            ("job_id", serde_json::json!(run.job_id)),
        ];
        oplog.warn(
            "reconcile_marked_stale",
            &format!(
                "run of job {} marked stale (wrapper pid {} is dead)",
                run.job_id, run.wrapper.pid
            ),
            &ids,
        );
        for reporter in events::reporters_for_event(cfg, &run.job_id, Event::Stale) {
            if let Err(e) = db.enqueue_delivery(
                &run.run_id,
                &run.job_id,
                Event::Stale.as_str(),
                &reporter,
                now,
            ) {
                oplog.warn(
                    "delivery_queue_failed",
                    &format!("cannot queue stale alert via {reporter}: {e}"),
                    &ids,
                );
            }
        }
        let digest_reporters = events::digest_reporters(cfg, &run.job_id);
        if let Err(e) = events::queue_digest(
            db,
            cfg,
            &run.run_id,
            &run.job_id,
            now,
            &digest_reporters,
            None,
        ) {
            oplog.warn(
                "digest_queue_failed",
                &format!("cannot queue stale run for digest: {e}"),
                &ids,
            );
        }
    }

    for d in db.sending_deliveries()? {
        if dead(&d.owner) && db.delivery_requeue(d.id, now).is_ok() {
            oplog.warn(
                "queue_orphan_requeued",
                &format!(
                    "orphaned sending delivery {} via {} requeued",
                    d.event, d.reporter
                ),
                &[("run_id", serde_json::json!(d.run_id))],
            );
        }
    }

    // Digest ownership lives on the cohort row: one record per aggregate
    // rather than one per execution membership.
    for cohort in db.sending_digest_cohorts()? {
        let Some(owner) = cohort.owner.as_ref().filter(|owner| !owner.is_alive()) else {
            continue;
        };
        match db.digest_cohort_requeue(cohort.id, owner, now) {
            Ok(count) if count > 0 => oplog.warn(
                "queue_orphan_requeued",
                &format!(
                    "orphaned {} digest via {} requeued",
                    cohort.period, cohort.reporter
                ),
                &[
                    ("reporter", serde_json::json!(cohort.reporter)),
                    ("digest_host", serde_json::json!(cohort.host)),
                    ("digest_count", serde_json::json!(count)),
                ],
            ),
            _ => {}
        }
    }
    Ok(())
}
