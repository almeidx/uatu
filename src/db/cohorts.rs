//! Aggregate-digest cohorts (SPEC §8): one cohort per (event, reporter, host,
//! period, UTC window). Runs join a cohort through membership rows in
//! `deliveries`; the cohort row carries the shared state machine, and a
//! claimed cohort is aggregated in SQL so memory stays bounded however many
//! executions it holds.

use std::time::Instant;

use rusqlite::{OptionalExtension, Transaction, TransactionBehavior, params};

use super::deliveries::sql_limit;
use super::{
    BUSY_TIMEOUT, Bound, DELIVERY_RETRY_MAX_AGE_MS, Db, DeliveryState, RunStatus, StateError,
    nonnegative_u64, owner_columns, owner_from_row,
};
use crate::liveness::Liveness;

/// The digest window a membership belongs to.
#[derive(Clone, Debug)]
pub struct DeliveryDigest {
    pub period: String,
    pub start_ms: i64,
    pub end_ms: i64,
}

/// Row limits of a digest aggregate; the renderer never sees more.
pub const DIGEST_MAX_JOB_SUMMARIES: usize = 64;
pub const DIGEST_MAX_PROBLEM_DETAILS: usize = 128;
pub const DIGEST_MAX_SUCCESS_DETAILS: usize = 3;

#[derive(Clone, Debug)]
pub struct DigestCohortRow {
    pub id: i64,
    pub event: String,
    pub reporter: String,
    pub host: String,
    pub period: String,
    pub start_ms: i64,
    pub end_ms: i64,
    pub state: DeliveryState,
    /// Number of memberships accepted while this cohort was queued or
    /// sending. Terminal-suppressed late rows are intentionally excluded.
    pub member_count: i64,
    pub attempt_count: i64,
    pub created_ms: i64,
    pub next_attempt_ms: Option<i64>,
    pub delivered_ms: Option<i64>,
    pub last_error: Option<String>,
    /// Wrapper holding this cohort in `sending`.
    pub owner: Option<Liveness>,
}

impl DigestCohortRow {
    pub(super) fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<DigestCohortRow> {
        Ok(DigestCohortRow {
            id: row.get("id")?,
            event: row.get("event")?,
            reporter: row.get("reporter")?,
            host: row.get("host")?,
            period: row.get("digest_period")?,
            start_ms: row.get("digest_start_ms")?,
            end_ms: row.get("digest_end_ms")?,
            state: row.get("state")?,
            member_count: row.get("member_count")?,
            attempt_count: row.get("attempt_count")?,
            created_ms: row.get("created_ms")?,
            next_attempt_ms: row.get("next_attempt_ms")?,
            delivered_ms: row.get("delivered_ms")?,
            last_error: row.get("last_error")?,
            owner: owner_from_row(row)?,
        })
    }
}

/// Exact counts for the run-status vocabulary.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DigestStatusCounts {
    pub success: u64,
    pub failure: u64,
    pub timeout: u64,
    pub start_failed: u64,
    pub stale: u64,
    pub active: u64,
}

impl DigestStatusCounts {
    fn slot(&mut self, status: RunStatus) -> &mut u64 {
        match status {
            RunStatus::Success => &mut self.success,
            RunStatus::Failure => &mut self.failure,
            RunStatus::Timeout => &mut self.timeout,
            RunStatus::StartFailed => &mut self.start_failed,
            RunStatus::Stale => &mut self.stale,
            RunStatus::Active => &mut self.active,
        }
    }

    pub fn count_of(mut self, status: RunStatus) -> u64 {
        *self.slot(status)
    }

    /// One `COALESCE(SUM(status=…),0)` column per status, in `RunStatus::ALL`
    /// order; [`Self::from_columns`] reads them back.
    fn sql_columns() -> String {
        RunStatus::ALL
            .iter()
            .map(|status| format!("COALESCE(SUM(status='{status}'),0)"))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn from_columns(row: &rusqlite::Row<'_>, first: usize) -> rusqlite::Result<Self> {
        let mut counts = DigestStatusCounts::default();
        for (offset, status) in RunStatus::ALL.iter().enumerate() {
            *counts.slot(*status) = nonnegative_u64(row.get(first + offset)?);
        }
        Ok(counts)
    }
}

/// Duration aggregate for executions whose end timestamp is an actual child
/// end rather than a later stale-detection timestamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DigestDurationSummary {
    pub average_ms: u64,
    pub max_ms: u64,
}

/// Latest execution fields shown in a per-job summary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DigestLatestExecution {
    pub status: RunStatus,
    pub start_ms: i64,
    /// `None` for an active run or a stale run whose end is only a detection
    /// timestamp.
    pub duration_ms: Option<u64>,
    pub schedule_label: Option<String>,
}

/// Exact aggregate for one job. `job_summaries` in [`DigestSummary`] is a
/// capped priority prefix, while these counts still describe every execution
/// for the job.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DigestJobSummary {
    pub job_id: String,
    pub total_executions: u64,
    pub statuses: DigestStatusCounts,
    pub durations: Option<DigestDurationSummary>,
    pub latest: DigestLatestExecution,
}

/// One bounded execution-detail row. Problem and success totals remain exact
/// even when their detail vectors are capped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DigestExecutionDetail {
    pub job_id: String,
    pub run_id: String,
    pub status: RunStatus,
    pub start_ms: i64,
    pub duration_ms: Option<u64>,
}

/// One claimed cohort, aggregated in SQL. Totals are exact; the vectors are
/// priority prefixes capped at the `DIGEST_MAX_*` limits: job summaries with
/// problem jobs first then job id, problem details by job id then newest
/// first, success details newest first.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DigestSummary {
    pub total_jobs: u64,
    pub total_executions: u64,
    pub statuses: DigestStatusCounts,
    pub job_summaries: Vec<DigestJobSummary>,
    pub problem_details: Vec<DigestExecutionDetail>,
    pub success_details: Vec<DigestExecutionDetail>,
}

impl DigestSummary {
    pub fn success_executions(&self) -> u64 {
        self.statuses.success
    }

    /// Every execution that is not a success, active and stale included.
    pub fn problem_executions(&self) -> u64 {
        self.total_executions.saturating_sub(self.statuses.success)
    }
}

/// Runs behind the memberships one owner claimed for a cohort attempt.
/// Parameters `?1..?4`: cohort id, then the owner triple.
const MEMBER_RUNS_CTE: &str = r#"WITH member_runs AS (
  SELECT r.job_id, r.run_id, r.status, r.start_ms, r.schedule_label,
         CASE WHEN r.end_ms IS NOT NULL AND r.end_is_detection=0
              THEN MAX(r.end_ms-r.start_ms, 0) END AS duration_ms
  FROM runs AS r
  JOIN (
    SELECT DISTINCT run_id FROM deliveries
    WHERE digest_cohort_id=?1 AND state='sending'
      AND owner_pid=?2 AND owner_start_ticks=?3 AND owner_boot_id=?4
  ) AS members ON members.run_id=r.run_id
)"#;

impl Db {
    /// Atomically queue one digest membership of `run_id` for each reporter;
    /// the cohort first comes due when its window ends. The returned ids
    /// follow the input order and include truthful terminal-suppressed rows
    /// for cohorts that were already delivered or expired. With a `deadline`
    /// (the child-exit path), the whole batch rolls back unless it commits
    /// in time.
    #[allow(clippy::too_many_arguments)]
    pub fn insert_digest_deliveries(
        &self,
        run_id: &str,
        job_id: &str,
        event: &str,
        reporters: &[String],
        created_ms: i64,
        digest: &DeliveryDigest,
        deadline: Option<Instant>,
    ) -> Result<Vec<i64>, StateError> {
        if reporters.is_empty() {
            return Ok(Vec::new());
        }
        let bound = Bound {
            deadline,
            what: "digest queue",
        };
        let result = self.insert_digest_memberships(
            run_id,
            job_id,
            event,
            reporters.iter().map(String::as_str),
            created_ms,
            digest.end_ms,
            digest,
            &bound,
        );
        let restored = self.conn.busy_timeout(BUSY_TIMEOUT);
        match result {
            Ok(ids) => {
                restored?;
                Ok(ids)
            }
            Err(_) if bound.expired() => Err(bound.error()),
            Err(error) => Err(error),
        }
    }

    /// `due_ms` is when a cohort created by this call first comes due;
    /// memberships joining an existing cohort adopt its schedule.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn insert_digest_memberships<'a>(
        &self,
        run_id: &str,
        job_id: &str,
        event: &str,
        reporters: impl IntoIterator<Item = &'a str>,
        created_ms: i64,
        due_ms: i64,
        digest: &DeliveryDigest,
        bound: &Bound,
    ) -> Result<Vec<i64>, StateError> {
        // Reserve the single WAL writer before reading the run host. A
        // deferred read followed by a write can otherwise fail immediately
        // on lock upgrade when cron wrappers queue the same window together.
        bound.arm(&self.conn)?;
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        bound.arm(&tx)?;
        let host = tx
            .query_row(
                "SELECT host FROM runs WHERE run_id=?1",
                params![run_id],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .unwrap_or_default();
        bound.check()?;
        let mut ids = Vec::new();
        for reporter in reporters {
            bound.arm(&tx)?;
            let (cohort_id, cohort_state, cohort_due): (i64, DeliveryState, Option<i64>) = tx
                .query_row(
                    r#"INSERT INTO digest_cohorts (
event, reporter, host, digest_period, digest_start_ms, digest_end_ms,
state, member_count, attempt_count, created_ms, next_attempt_ms
) VALUES (?1,?2,?3,?4,?5,?6,'queued',0,0,?7,?8)
ON CONFLICT(event, reporter, host, digest_period, digest_start_ms, digest_end_ms)
DO UPDATE SET
  created_ms=MIN(digest_cohorts.created_ms, excluded.created_ms),
  next_attempt_ms=CASE WHEN digest_cohorts.state='queued'
    THEN MAX(COALESCE(digest_cohorts.next_attempt_ms, excluded.next_attempt_ms), excluded.next_attempt_ms)
    ELSE digest_cohorts.next_attempt_ms END
RETURNING id, state, next_attempt_ms"#,
                    params![
                        event,
                        reporter,
                        host,
                        digest.period,
                        digest.start_ms,
                        digest.end_ms,
                        created_ms,
                        due_ms,
                    ],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?;
            let (member_state, member_error) = match cohort_state {
                DeliveryState::Queued | DeliveryState::Sending => (DeliveryState::Queued, None),
                DeliveryState::Delivered => (
                    DeliveryState::Expired,
                    Some("digest cohort was already delivered; late membership suppressed"),
                ),
                DeliveryState::Expired => (
                    DeliveryState::Expired,
                    Some("digest cohort was already expired; late membership suppressed"),
                ),
            };
            tx.execute(
                r#"INSERT INTO deliveries (
run_id, job_id, event, reporter, state, attempt_count, created_ms,
next_attempt_ms, last_error, digest_period, digest_start_ms, digest_end_ms,
digest_cohort_id
) VALUES (?1,?2,?3,?4,?5,0,?6,?7,?8,?9,?10,?11,?12)"#,
                params![
                    run_id,
                    job_id,
                    event,
                    reporter,
                    member_state,
                    created_ms,
                    cohort_due.unwrap_or(due_ms),
                    member_error,
                    digest.period,
                    digest.start_ms,
                    digest.end_ms,
                    cohort_id,
                ],
            )?;
            ids.push(tx.last_insert_rowid());
            if member_state == DeliveryState::Queued {
                let changed = tx.execute(
                    r#"UPDATE digest_cohorts SET member_count=member_count+1
WHERE id=?1 AND state IN ('queued', 'sending')"#,
                    params![cohort_id],
                )?;
                debug_assert_eq!(changed, 1);
            }
            bound.check()?;
        }
        bound.arm(&tx)?;
        tx.commit()?;
        Ok(ids)
    }

    /// Queued cohorts whose next attempt is due, most overdue first.
    /// `max_members` leaves larger cohorts for a caller without that bound.
    pub fn due_digest_cohorts(
        &self,
        now: i64,
        limit: Option<usize>,
        max_members: Option<i64>,
    ) -> Result<Vec<DigestCohortRow>, StateError> {
        let mut stmt = self.conn.prepare(
            r#"SELECT * FROM digest_cohorts
WHERE state='queued' AND next_attempt_ms <= ?1 AND (?3 IS NULL OR member_count <= ?3)
ORDER BY next_attempt_ms ASC, id ASC LIMIT ?2"#,
        )?;
        let rows = stmt
            .query_map(
                params![now, sql_limit(limit), max_members],
                DigestCohortRow::from_row,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Atomically move a due cohort and its queued members to `sending`
    /// under `owner`. `None` when someone else got there first.
    pub fn claim_digest_cohort(
        &self,
        cohort_id: i64,
        owner: &Liveness,
        now: i64,
    ) -> Result<Option<DigestCohortRow>, StateError> {
        let (pid, start_ticks, boot_id) = owner_columns(owner);
        let tx = self.conn.unchecked_transaction()?;
        let changed = tx.execute(
            r#"UPDATE digest_cohorts
SET state='sending', owner_pid=?2, owner_start_ticks=?3, owner_boot_id=?4
WHERE id=?1 AND state='queued' AND next_attempt_ms <= ?5"#,
            params![cohort_id, pid, start_ticks, boot_id, now],
        )?;
        if changed == 0 {
            tx.commit()?;
            return Ok(None);
        }
        // Once the cohort-wide backoff is due, every current queued member is
        // part of this attempt even if a legacy row carries a later timestamp.
        tx.execute(
            r#"UPDATE deliveries
SET state='sending', owner_pid=?2, owner_start_ticks=?3, owner_boot_id=?4
WHERE digest_cohort_id=?1 AND state='queued'"#,
            params![cohort_id, pid, start_ticks, boot_id],
        )?;
        let claim = tx.query_row(
            "SELECT * FROM digest_cohorts WHERE id=?1",
            params![cohort_id],
            DigestCohortRow::from_row,
        )?;
        tx.commit()?;
        Ok(Some(claim))
    }

    /// Aggregate the runs behind the memberships `owner` claimed.
    pub fn digest_summary(
        &self,
        cohort_id: i64,
        owner: &Liveness,
    ) -> Result<DigestSummary, StateError> {
        let (pid, start_ticks, boot_id) = owner_columns(owner);
        let counts = DigestStatusCounts::sql_columns();

        let totals_sql = format!(
            r#"{MEMBER_RUNS_CTE}
SELECT COUNT(DISTINCT job_id), COUNT(*), {counts}
FROM member_runs"#
        );
        let mut summary = self.conn.query_row(
            &totals_sql,
            params![cohort_id, pid, start_ticks, boot_id],
            |row| {
                Ok(DigestSummary {
                    total_jobs: nonnegative_u64(row.get(0)?),
                    total_executions: nonnegative_u64(row.get(1)?),
                    statuses: DigestStatusCounts::from_columns(row, 2)?,
                    ..DigestSummary::default()
                })
            },
        )?;

        let jobs_sql = format!(
            r#"{MEMBER_RUNS_CTE}, ranked AS (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY job_id ORDER BY start_ms DESC, run_id ASC
  ) AS latest_rank
  FROM member_runs
)
SELECT job_id, COUNT(*),
  CAST(AVG(duration_ms) AS INTEGER), MAX(duration_ms),
  MAX(CASE WHEN latest_rank=1 THEN status END),
  MAX(CASE WHEN latest_rank=1 THEN start_ms END),
  MAX(CASE WHEN latest_rank=1 THEN duration_ms END),
  MAX(CASE WHEN latest_rank=1 THEN schedule_label END),
  {counts},
  MAX(status!='success') AS has_problem
FROM ranked GROUP BY job_id
ORDER BY has_problem DESC, job_id ASC
LIMIT {DIGEST_MAX_JOB_SUMMARIES}"#
        );
        let mut stmt = self.conn.prepare(&jobs_sql)?;
        summary.job_summaries = stmt
            .query_map(params![cohort_id, pid, start_ticks, boot_id], |row| {
                let average_ms: Option<i64> = row.get(2)?;
                let max_ms: Option<i64> = row.get(3)?;
                Ok(DigestJobSummary {
                    job_id: row.get(0)?,
                    total_executions: nonnegative_u64(row.get(1)?),
                    statuses: DigestStatusCounts::from_columns(row, 8)?,
                    durations: average_ms.zip(max_ms).map(|(average_ms, max_ms)| {
                        DigestDurationSummary {
                            average_ms: nonnegative_u64(average_ms),
                            max_ms: nonnegative_u64(max_ms),
                        }
                    }),
                    latest: DigestLatestExecution {
                        status: row.get(4)?,
                        start_ms: row.get(5)?,
                        duration_ms: row.get::<_, Option<i64>>(6)?.map(nonnegative_u64),
                        schedule_label: row.get(7)?,
                    },
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        summary.problem_details = self.digest_execution_details(
            cohort_id,
            owner,
            "status!='success'",
            "job_id ASC, start_ms DESC, run_id ASC",
            DIGEST_MAX_PROBLEM_DETAILS,
        )?;
        summary.success_details = self.digest_execution_details(
            cohort_id,
            owner,
            "status='success'",
            "start_ms DESC, job_id ASC, run_id ASC",
            DIGEST_MAX_SUCCESS_DETAILS,
        )?;
        Ok(summary)
    }

    fn digest_execution_details(
        &self,
        cohort_id: i64,
        owner: &Liveness,
        predicate: &str,
        order: &str,
        limit: usize,
    ) -> Result<Vec<DigestExecutionDetail>, StateError> {
        let (pid, start_ticks, boot_id) = owner_columns(owner);
        let sql = format!(
            r#"{MEMBER_RUNS_CTE}
SELECT job_id, run_id, status, start_ms, duration_ms
FROM member_runs
WHERE {predicate}
ORDER BY {order} LIMIT {limit}"#
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(params![cohort_id, pid, start_ticks, boot_id], |row| {
                Ok(DigestExecutionDetail {
                    job_id: row.get(0)?,
                    run_id: row.get(1)?,
                    status: row.get(2)?,
                    start_ms: row.get(3)?,
                    duration_ms: row.get::<_, Option<i64>>(4)?.map(nonnegative_u64),
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Mark a claimed cohort delivered and tombstone members that arrived
    /// after its membership snapshot. Returns the members delivered; every
    /// outcome below is a no-op returning 0 unless `owner` still holds the
    /// cohort.
    pub fn digest_cohort_delivered(
        &self,
        cohort_id: i64,
        owner: &Liveness,
        now: i64,
    ) -> Result<usize, StateError> {
        let (pid, start_ticks, boot_id) = owner_columns(owner);
        let tx = self.conn.unchecked_transaction()?;
        let changed = tx.execute(
            r#"UPDATE digest_cohorts
SET state='delivered', delivered_ms=?5, attempt_count=attempt_count+1,
    next_attempt_ms=NULL, last_error=NULL,
    owner_pid=NULL, owner_start_ticks=NULL, owner_boot_id=NULL
WHERE id=?1 AND state='sending'
  AND owner_pid=?2 AND owner_start_ticks=?3 AND owner_boot_id=?4"#,
            params![cohort_id, pid, start_ticks, boot_id, now],
        )?;
        if changed == 0 {
            tx.commit()?;
            return Ok(0);
        }
        let delivered = tx.execute(
            r#"UPDATE deliveries
SET state='delivered', delivered_ms=?5, attempt_count=attempt_count+1,
    last_error=NULL, owner_pid=NULL, owner_start_ticks=NULL, owner_boot_id=NULL
WHERE digest_cohort_id=?1 AND state='sending'
  AND owner_pid=?2 AND owner_start_ticks=?3 AND owner_boot_id=?4"#,
            params![cohort_id, pid, start_ticks, boot_id, now],
        )?;
        tx.execute(
            r#"UPDATE deliveries
SET state='expired', last_error='digest cohort delivered before late membership could be included',
    owner_pid=NULL, owner_start_ticks=NULL, owner_boot_id=NULL
WHERE digest_cohort_id=?1 AND state='queued'"#,
            params![cohort_id],
        )?;
        tx.commit()?;
        Ok(delivered)
    }

    /// Back to `queued` after a failed attempt, members included.
    pub fn digest_cohort_queued(
        &self,
        cohort_id: i64,
        owner: &Liveness,
        next_attempt_ms: i64,
        error: &str,
    ) -> Result<usize, StateError> {
        let (pid, start_ticks, boot_id) = owner_columns(owner);
        let tx = self.conn.unchecked_transaction()?;
        let changed = tx.execute(
            r#"UPDATE digest_cohorts
SET state='queued', attempt_count=attempt_count+1, next_attempt_ms=?5,
    last_error=?6, owner_pid=NULL, owner_start_ticks=NULL, owner_boot_id=NULL
WHERE id=?1 AND state='sending'
  AND owner_pid=?2 AND owner_start_ticks=?3 AND owner_boot_id=?4"#,
            params![cohort_id, pid, start_ticks, boot_id, next_attempt_ms, error],
        )?;
        if changed == 0 {
            tx.commit()?;
            return Ok(0);
        }
        let members = tx.execute(
            r#"UPDATE deliveries
SET attempt_count=attempt_count+CASE WHEN state='sending' THEN 1 ELSE 0 END,
    state='queued', next_attempt_ms=?2, last_error=?3,
    owner_pid=NULL, owner_start_ticks=NULL, owner_boot_id=NULL
WHERE digest_cohort_id=?1 AND state IN ('queued', 'sending')"#,
            params![cohort_id, next_attempt_ms, error],
        )?;
        tx.commit()?;
        Ok(members)
    }

    /// Back to `queued` without counting an attempt: the claim ran out of
    /// budget before sending, or its owner died. Idempotent.
    pub fn digest_cohort_requeue(
        &self,
        cohort_id: i64,
        owner: &Liveness,
        next_attempt_ms: i64,
    ) -> Result<usize, StateError> {
        let (pid, start_ticks, boot_id) = owner_columns(owner);
        let tx = self.conn.unchecked_transaction()?;
        let changed = tx.execute(
            r#"UPDATE digest_cohorts
SET state='queued', next_attempt_ms=?5,
    owner_pid=NULL, owner_start_ticks=NULL, owner_boot_id=NULL
WHERE id=?1 AND state='sending'
  AND owner_pid=?2 AND owner_start_ticks=?3 AND owner_boot_id=?4"#,
            params![cohort_id, pid, start_ticks, boot_id, next_attempt_ms],
        )?;
        if changed == 0 {
            tx.commit()?;
            return Ok(0);
        }
        let members = tx.execute(
            r#"UPDATE deliveries
SET state='queued', next_attempt_ms=?2,
    owner_pid=NULL, owner_start_ticks=NULL, owner_boot_id=NULL
WHERE digest_cohort_id=?1 AND state IN ('queued', 'sending')"#,
            params![cohort_id, next_attempt_ms],
        )?;
        tx.commit()?;
        Ok(members)
    }

    pub fn digest_cohort_expired(
        &self,
        cohort_id: i64,
        owner: &Liveness,
        error: &str,
    ) -> Result<usize, StateError> {
        let (pid, start_ticks, boot_id) = owner_columns(owner);
        let tx = self.conn.unchecked_transaction()?;
        let changed = tx.execute(
            r#"UPDATE digest_cohorts
SET state='expired', next_attempt_ms=NULL, last_error=?5,
    owner_pid=NULL, owner_start_ticks=NULL, owner_boot_id=NULL
WHERE id=?1 AND state='sending'
  AND owner_pid=?2 AND owner_start_ticks=?3 AND owner_boot_id=?4"#,
            params![cohort_id, pid, start_ticks, boot_id, error],
        )?;
        if changed == 0 {
            tx.commit()?;
            return Ok(0);
        }
        let members = tx.execute(
            r#"UPDATE deliveries
SET state='expired', last_error=?2,
    owner_pid=NULL, owner_start_ticks=NULL, owner_boot_id=NULL
WHERE digest_cohort_id=?1 AND state IN ('queued', 'sending')"#,
            params![cohort_id, error],
        )?;
        tx.commit()?;
        Ok(members)
    }

    /// Cohorts currently claimed by some wrapper: one compact row per
    /// cohort rather than one delivery row per membership.
    pub fn sending_digest_cohorts(&self) -> Result<Vec<DigestCohortRow>, StateError> {
        let mut stmt = self
            .conn
            .prepare("SELECT * FROM digest_cohorts WHERE state='sending' ORDER BY id ASC")?;
        let rows = stmt
            .query_map([], DigestCohortRow::from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Remove cohort tombstones only after their retry horizon has elapsed and
    /// run retention has removed every membership row. Sending cohorts stay
    /// durable so orphan reconciliation can still recover their ownership.
    pub fn prune_empty_digest_cohorts(&self, now_ms: i64) -> Result<usize, StateError> {
        let expiry_cutoff_ms = now_ms.saturating_sub(DELIVERY_RETRY_MAX_AGE_MS);
        Ok(self.conn.execute(
            r#"DELETE FROM digest_cohorts
WHERE state != 'sending' AND digest_end_ms < ?1
  AND NOT EXISTS (
    SELECT 1 FROM deliveries AS d WHERE d.digest_cohort_id=digest_cohorts.id
  )"#,
            params![expiry_cutoff_ms],
        )?)
    }
}
