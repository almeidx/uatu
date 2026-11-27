//! Immediate delivery rows (SPEC §8): one row per (run, event, reporter),
//! moving `queued → sending → delivered | expired`, with `sending` owned by
//! one wrapper. Digest memberships share this table but are driven through
//! their cohort (see `cohorts`).

use rusqlite::params;

use super::{Db, StateError, owner_columns, owner_from_row};
use crate::liveness::Liveness;

crate::util::string_enum! {
    /// States of a delivery row and of a digest cohort (SPEC §8), stored as
    /// these strings.
    pub enum DeliveryState ("delivery state") {
        Queued => "queued",
        Sending => "sending",
        Delivered => "delivered",
        Expired => "expired",
    }
}

#[derive(Clone, Debug)]
pub struct DeliveryRow {
    pub id: i64,
    pub run_id: String,
    pub job_id: String,
    pub event: String,
    pub reporter: String,
    pub state: DeliveryState,
    pub attempt_count: i64,
    pub created_ms: i64,
    pub next_attempt_ms: Option<i64>,
    pub delivered_ms: Option<i64>,
    pub last_error: Option<String>,
    /// Wrapper holding this row in `sending`.
    pub owner: Option<Liveness>,
    pub digest_period: Option<String>,
    pub digest_start_ms: Option<i64>,
    pub digest_end_ms: Option<i64>,
    pub digest_cohort_id: Option<i64>,
}

impl DeliveryRow {
    pub(super) fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<DeliveryRow> {
        Ok(DeliveryRow {
            id: row.get("id")?,
            run_id: row.get("run_id")?,
            job_id: row.get("job_id")?,
            event: row.get("event")?,
            reporter: row.get("reporter")?,
            state: row.get("state")?,
            attempt_count: row.get("attempt_count")?,
            created_ms: row.get("created_ms")?,
            next_attempt_ms: row.get("next_attempt_ms")?,
            delivered_ms: row.get("delivered_ms")?,
            last_error: row.get("last_error")?,
            owner: owner_from_row(row)?,
            digest_period: row.get("digest_period")?,
            digest_start_ms: row.get("digest_start_ms")?,
            digest_end_ms: row.get("digest_end_ms")?,
            digest_cohort_id: row.get("digest_cohort_id")?,
        })
    }
}

impl Db {
    /// Queue an event for a reporter, due immediately.
    pub fn enqueue_delivery(
        &self,
        run_id: &str,
        job_id: &str,
        event: &str,
        reporter: &str,
        now: i64,
    ) -> Result<i64, StateError> {
        self.conn.execute(
            r#"INSERT INTO deliveries
(run_id, job_id, event, reporter, state, attempt_count, created_ms, next_attempt_ms)
VALUES (?1,?2,?3,?4,'queued',0,?5,?5)"#,
            params![run_id, job_id, event, reporter, now],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    /// Insert an event already claimed (`sending`) by `owner`, who attempts
    /// it right away. If the owner dies first, reconciliation requeues it.
    pub fn insert_claimed_delivery(
        &self,
        run_id: &str,
        job_id: &str,
        event: &str,
        reporter: &str,
        now: i64,
        owner: &Liveness,
    ) -> Result<DeliveryRow, StateError> {
        let (pid, start_ticks, boot_id) = owner_columns(owner);
        Ok(self.conn.query_row(
            r#"INSERT INTO deliveries
(run_id, job_id, event, reporter, state, attempt_count, created_ms,
 owner_pid, owner_start_ticks, owner_boot_id)
VALUES (?1,?2,?3,?4,'sending',0,?5,?6,?7,?8)
RETURNING *"#,
            params![
                run_id,
                job_id,
                event,
                reporter,
                now,
                pid,
                start_ticks,
                boot_id
            ],
            DeliveryRow::from_row,
        )?)
    }

    /// Queued immediate rows whose next attempt is due, most overdue first.
    pub fn due_deliveries(
        &self,
        now: i64,
        limit: Option<usize>,
    ) -> Result<Vec<DeliveryRow>, StateError> {
        let mut stmt = self.conn.prepare(
            r#"SELECT * FROM deliveries
WHERE state='queued' AND next_attempt_ms <= ?1 AND digest_cohort_id IS NULL
ORDER BY next_attempt_ms ASC, id ASC LIMIT ?2"#,
        )?;
        let rows = stmt
            .query_map(params![now, sql_limit(limit)], DeliveryRow::from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Atomically claim a queued row for a synchronous attempt.
    pub fn claim_delivery(&self, id: i64, owner: &Liveness) -> Result<bool, StateError> {
        let (pid, start_ticks, boot_id) = owner_columns(owner);
        let n = self.conn.execute(
            "UPDATE deliveries SET state='sending', owner_pid=?2, owner_start_ticks=?3, owner_boot_id=?4 WHERE id=?1 AND state='queued'",
            params![id, pid, start_ticks, boot_id],
        )?;
        Ok(n == 1)
    }

    pub fn delivery_delivered(&self, id: i64, now: i64) -> Result<(), StateError> {
        self.conn.execute(
            "UPDATE deliveries SET state='delivered', delivered_ms=?2, attempt_count=attempt_count+1, last_error=NULL WHERE id=?1",
            params![id, now],
        )?;
        Ok(())
    }

    /// Back to `queued` after a failed attempt.
    pub fn delivery_queued(
        &self,
        id: i64,
        next_attempt_ms: i64,
        error: &str,
    ) -> Result<(), StateError> {
        self.conn.execute(
            "UPDATE deliveries SET state='queued', attempt_count=attempt_count+1, next_attempt_ms=?2, last_error=?3 WHERE id=?1",
            params![id, next_attempt_ms, error],
        )?;
        Ok(())
    }

    /// Re-queue without counting an attempt (overall budget ran out before
    /// this row was tried, or an orphan was reclaimed).
    pub fn delivery_requeue(&self, id: i64, next_attempt_ms: i64) -> Result<(), StateError> {
        self.conn.execute(
            "UPDATE deliveries SET state='queued', next_attempt_ms=?2 WHERE id=?1",
            params![id, next_attempt_ms],
        )?;
        Ok(())
    }

    pub fn delivery_expired(&self, id: i64, error: &str) -> Result<(), StateError> {
        self.conn.execute(
            "UPDATE deliveries SET state='expired', last_error=?2 WHERE id=?1",
            params![id, error],
        )?;
        Ok(())
    }

    /// Every delivery row of a run, digest memberships included.
    pub fn deliveries_for_run(&self, run_id: &str) -> Result<Vec<DeliveryRow>, StateError> {
        let mut stmt = self
            .conn
            .prepare("SELECT * FROM deliveries WHERE run_id=?1 ORDER BY id ASC")?;
        let rows = stmt
            .query_map(params![run_id], DeliveryRow::from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Immediate rows currently claimed by some wrapper.
    pub fn sending_deliveries(&self) -> Result<Vec<DeliveryRow>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT * FROM deliveries WHERE state='sending' AND digest_cohort_id IS NULL",
        )?;
        let rows = stmt
            .query_map([], DeliveryRow::from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }
}

/// SQLite reads a negative `LIMIT` as "no limit".
pub(super) fn sql_limit(limit: Option<usize>) -> i64 {
    limit.map_or(-1, |n| n as i64)
}
