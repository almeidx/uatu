//! Retention: `max_age` deletes run rows + output + delivery rows;
//! `max_bytes` deletes the oldest runs' output files only, keeping metadata
//! and stamping `output_pruned_at`. Callers hold the flush lock unless
//! `dry_run`.

use std::collections::HashSet;
use std::path::Path;
use std::time::Duration;

use crate::db::{Db, StateError};
use crate::state::Paths;
use crate::util::{duration_ms_i64, format_bytes, now_ms};

#[derive(Debug, Default)]
pub struct PruneReport {
    pub aged_runs: Vec<String>,
    pub output_pruned_runs: Vec<String>,
    pub bytes_freed: u64,
}

impl PruneReport {
    pub fn is_empty(&self) -> bool {
        self.aged_runs.is_empty() && self.output_pruned_runs.is_empty()
    }

    /// The operational-log line for a pass that pruned something.
    pub fn summary(&self) -> String {
        format!(
            "pruned {} aged runs, {} output dirs, {} freed",
            self.aged_runs.len(),
            self.output_pruned_runs.len(),
            format_bytes(self.bytes_freed)
        )
    }
}

pub fn prune(
    db: &Db,
    paths: &Paths,
    max_age: Duration,
    max_bytes: u64,
    dry_run: bool,
) -> Result<PruneReport, StateError> {
    let now = now_ms();
    let mut report = PruneReport::default();
    let free = |dir: &Path| {
        let size = dir_size(dir);
        if !dry_run {
            let _ = std::fs::remove_dir_all(dir);
        }
        size
    };

    let cutoff = now.saturating_sub(duration_ms_i64(max_age));
    let mut aged_stored = 0u64;
    for run in db.runs_older_than(cutoff, now)? {
        if run.output_pruned_ms.is_none() {
            aged_stored += run.stored_output_bytes();
        }
        report.bytes_freed += free(&paths.run_output_dir(&run.job_id, &run.run_id));
        if !dry_run {
            db.delete_run(&run.run_id)?;
        }
        report.aged_runs.push(run.run_id);
    }

    let mut total = db.total_stored_output_bytes()?;
    if dry_run {
        // Age-pruned runs would already be gone when the byte cap applies.
        total = total.saturating_sub(aged_stored);
    }
    if total > max_bytes {
        let aged: HashSet<&String> = report.aged_runs.iter().collect();
        for run in db.output_prune_candidates()? {
            if total <= max_bytes {
                break;
            }
            if aged.contains(&run.run_id) {
                continue; // dry-run only: row still present but counted above
            }
            report.bytes_freed += free(&paths.run_output_dir(&run.job_id, &run.run_id));
            if !dry_run {
                db.mark_output_pruned(&run.run_id, now)?;
            }
            total = total.saturating_sub(run.stored_output_bytes());
            report.output_pruned_runs.push(run.run_id);
        }
    }

    if !dry_run {
        db.prune_empty_digest_cohorts(now)?;
        if let Ok(entries) = std::fs::read_dir(&paths.output) {
            for e in entries.flatten() {
                // Per-job directories: `remove_dir` only succeeds on empty ones.
                let _ = std::fs::remove_dir(e.path());
            }
        }
    }
    Ok(report)
}

fn dir_size(dir: &Path) -> u64 {
    let mut total = 0;
    if let Ok(entries) = std::fs::read_dir(dir) {
        for e in entries.flatten() {
            if let Ok(md) = e.metadata()
                && md.is_file()
            {
                total += md.len();
            }
        }
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{
        CaptureMeta, DeliveryDigest, DeliveryState, RunOutcome, RunRow, RunStatus, Settlement,
    };
    use crate::liveness::Liveness;

    const DAY_MS: i64 = 86_400_000;

    fn test_state() -> (tempfile::TempDir, Paths, Db) {
        let dir = tempfile::tempdir().unwrap();
        let paths = crate::state::prepare(dir.path()).unwrap();
        let db = Db::open(&paths.db, None).unwrap();
        (dir, paths, db)
    }

    /// A finished successful run with `bytes` of stored stdout on disk.
    fn insert_run_with_output(
        db: &Db,
        paths: &Paths,
        run_id: &str,
        job: &str,
        start_ms: i64,
        bytes: u64,
    ) {
        db.insert_fixture_run(&RunRow::fixture(run_id, job, RunStatus::Success, start_ms))
            .unwrap();
        let stdout = CaptureMeta {
            bytes_total: bytes,
            bytes_stored: bytes,
            ..CaptureMeta::default()
        };
        db.finish_run(
            run_id,
            &RunOutcome {
                status: RunStatus::Success,
                end_ms: start_ms + 1_000,
                exit_code: Some(0),
                signal_no: None,
                timeout_fired: false,
                interrupted_by: None,
                start_error: None,
                detached_children: false,
                stdout: &stdout,
                stderr: &CaptureMeta::default(),
            },
        )
        .unwrap();
        let dir = paths.run_output_dir(job, run_id);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("stdout.log"), vec![b'x'; bytes as usize]).unwrap();
    }

    /// Queue one digest membership (first due at the window end) and return
    /// its cohort id.
    fn queue_digest(
        db: &Db,
        run_id: &str,
        job: &str,
        reporter: &str,
        digest: &DeliveryDigest,
    ) -> i64 {
        let ids = db
            .insert_digest_deliveries(
                run_id,
                job,
                "digest",
                &[reporter.to_string()],
                digest.start_ms,
                digest,
                None,
            )
            .unwrap();
        db.get_delivery(ids[0])
            .unwrap()
            .unwrap()
            .digest_cohort_id
            .unwrap()
    }

    fn queued_cohort_ids(db: &Db) -> Vec<i64> {
        db.due_digest_cohorts(i64::MAX, None, None)
            .unwrap()
            .iter()
            .map(|cohort| cohort.id)
            .collect()
    }

    #[test]
    fn retention_by_age_and_bytes() {
        let (_dir, paths, db) = test_state();
        let now = now_ms();
        let day = DAY_MS;

        insert_run_with_output(&db, &paths, "ROLD", "j", now - 40 * day, 10);
        let owner = Liveness {
            pid: 1,
            start_ticks: 2,
            boot_id: "b".into(),
        };
        let delivered = db
            .enqueue_delivery("ROLD", "j", "success", "discord.d", now)
            .unwrap();
        let claim = db.claim_delivery(delivered, &owner, now).unwrap().unwrap();
        assert!(
            db.settle_delivery(&claim, Settlement::Delivered { at_ms: now })
                .unwrap()
        );

        // A run just over 30 days old remains metadata-protected while its
        // monthly digest is queued. Byte-cap pruning may still remove output.
        insert_run_with_output(&db, &paths, "RMONTH", "monthly-job", now - 31 * day, 10);
        queue_digest(
            &db,
            "RMONTH",
            "monthly-job",
            "discord.d",
            &DeliveryDigest {
                period: "monthly".into(),
                start_ms: now - 31 * day,
                end_ms: now + day,
            },
        );

        // Protection is bounded: an otherwise queued digest whose window
        // ended more than seven days ago no longer keeps the run row alive.
        db.insert_fixture_run(&RunRow::fixture(
            "REXPIRED",
            "monthly-job",
            RunStatus::Failure,
            now - 39 * day,
        ))
        .unwrap();
        let expired_cohort = queue_digest(
            &db,
            "REXPIRED",
            "monthly-job",
            "discord.d",
            &DeliveryDigest {
                period: "monthly".into(),
                start_ms: now - 39 * day,
                end_ms: now - 8 * day,
            },
        );

        // Two recent runs with output; byte cap forces oldest-first pruning.
        insert_run_with_output(&db, &paths, "RA", "j", now - 2 * day, 600);
        insert_run_with_output(&db, &paths, "RB", "j", now - day, 600);

        let dry = prune(&db, &paths, Duration::from_secs(30 * 86400), 1000, true).unwrap();
        assert_eq!(dry.aged_runs, vec!["ROLD", "REXPIRED"]);
        assert_eq!(dry.output_pruned_runs, vec!["RMONTH", "RA"]);
        assert!(
            db.get_run("ROLD").unwrap().is_some(),
            "dry-run must not delete rows"
        );
        assert!(paths.run_output_dir("j", "ROLD").exists());
        assert!(db.get_run("RMONTH").unwrap().is_some());
        assert!(paths.run_output_dir("monthly-job", "RMONTH").exists());
        assert!(queued_cohort_ids(&db).contains(&expired_cohort));

        let report = prune(&db, &paths, Duration::from_secs(30 * 86400), 1000, false).unwrap();
        assert_eq!(report.aged_runs, vec!["ROLD", "REXPIRED"]);
        assert_eq!(report.output_pruned_runs, vec!["RMONTH", "RA"]);
        assert!(db.get_run("ROLD").unwrap().is_none());
        assert!(db.deliveries_for_run("ROLD").unwrap().is_empty());
        assert!(!paths.run_output_dir("j", "ROLD").exists());
        assert!(db.get_run("REXPIRED").unwrap().is_none());
        assert!(
            !queued_cohort_ids(&db).contains(&expired_cohort),
            "empty non-sending cohort tombstones expire with their retry horizon"
        );
        let monthly = db.get_run("RMONTH").unwrap().unwrap();
        assert!(monthly.output_pruned_ms.is_some());
        assert_eq!(
            db.deliveries_for_run("RMONTH").unwrap()[0].state,
            DeliveryState::Queued
        );
        assert!(!paths.run_output_dir("monthly-job", "RMONTH").exists());
        let ra = db.get_run("RA").unwrap().unwrap();
        assert!(ra.output_pruned_ms.is_some());
        assert!(!paths.run_output_dir("j", "RA").exists());
        assert!(paths.run_output_dir("j", "RB").join("stdout.log").exists());
    }

    #[test]
    fn digest_tombstone_pruning_keeps_recent_and_sending_cohorts() {
        let (_dir, _paths, db) = test_state();
        let now = now_ms();
        let day = DAY_MS;
        let owner = Liveness {
            pid: 10,
            start_ticks: 20,
            boot_id: "boot-a".into(),
        };

        let mut cohort_ids = Vec::new();
        for (run_id, end_ms) in [("ROLD", now - 8 * day), ("RRECENT", now - 6 * day)] {
            db.insert_fixture_run(&RunRow::fixture(
                run_id,
                "job",
                RunStatus::Success,
                end_ms - day,
            ))
            .unwrap();
            cohort_ids.push(queue_digest(
                &db,
                run_id,
                "job",
                "discord.main",
                &DeliveryDigest {
                    period: "daily".into(),
                    start_ms: end_ms - day,
                    end_ms,
                },
            ));
            db.delete_run(run_id).unwrap();
        }

        db.insert_fixture_run(&RunRow::fixture(
            "RSENDING",
            "job",
            RunStatus::Failure,
            now - 9 * day,
        ))
        .unwrap();
        let sending_cohort = queue_digest(
            &db,
            "RSENDING",
            "job",
            "discord.sending",
            &DeliveryDigest {
                period: "daily".into(),
                start_ms: now - 9 * day,
                end_ms: now - 8 * day,
            },
        );
        db.claim_digest_cohort(sending_cohort, &owner, now)
            .unwrap()
            .unwrap();
        db.delete_run("RSENDING").unwrap();
        assert_eq!(queued_cohort_ids(&db), cohort_ids);

        assert_eq!(db.prune_empty_digest_cohorts(now).unwrap(), 1);
        assert_eq!(queued_cohort_ids(&db), vec![cohort_ids[1]]);
        let sending: Vec<i64> = db
            .sending_digest_cohorts()
            .unwrap()
            .iter()
            .map(|cohort| cohort.id)
            .collect();
        assert_eq!(sending, vec![sending_cohort]);
    }
}
