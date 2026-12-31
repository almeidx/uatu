//! Immediate delivery rows: one row per (run, event, reporter). Digest
//! memberships share this table but are driven through their cohort (see
//! `cohorts`), which moves through the same states the same way:
//!
//! - `queued → sending` only by claiming, which yields a [`Claim`];
//! - `sending → queued | delivered | expired` only by a [`Settlement`], from
//!   the owner's [`Claim`] or, once that owner is dead, by orphan requeue.
//!
//! Immediate rows have one more, the released send: a live owner can be judged
//! dead and lose its row to `queued` while it is sending. What came of that
//! send is still true, so `queued → delivered | queued` records it as long as
//! nobody else holds the row.
//!
//! `delivered` and `expired` are final.

use rusqlite::{Connection, OptionalExtension, params};

use super::{Db, StateError, owner_columns, owner_from_row};
use crate::liveness::Liveness;

crate::util::string_enum! {
    /// States of a delivery row and of a digest cohort, stored as
    /// these strings.
    pub enum DeliveryState ("delivery state") {
        Queued => "queued",
        Sending => "sending",
        Delivered => "delivered",
        Expired => "expired",
    }
}

/// A row or cohort that `owner` moved to `sending`, as it was then. Only
/// claiming constructs one, and settling requires one. It is no lock: other
/// processes may still see the owner as dead and requeue the row, so every
/// settlement checks the owner again and reports whether it applied.
#[derive(Debug)]
pub struct Claim<'a, Row> {
    pub(super) row: Row,
    pub(super) owner: &'a Liveness,
}

impl<Row> std::ops::Deref for Claim<'_, Row> {
    type Target = Row;

    fn deref(&self) -> &Row {
        &self.row
    }
}

/// How a `sending` row or cohort leaves that state.
#[derive(Clone, Copy, Debug)]
pub enum Settlement<'a> {
    Delivered {
        at_ms: i64,
    },
    /// The attempt failed: counted, and queued again for `retry_at_ms`.
    Failed {
        retry_at_ms: i64,
        error: &'a str,
    },
    /// Nothing was attempted: queued again without counting an attempt.
    Released {
        retry_at_ms: i64,
    },
    Expired {
        reason: &'a str,
    },
}

/// Still `sending` under the owner `?2..?4`; when those are NULL, still
/// `sending` with owner columns that name nobody.
pub(super) const HELD: &str = "state='sending' AND CASE WHEN ?2 IS NULL
  THEN owner_pid IS NULL OR owner_start_ticks IS NULL OR owner_boot_id IS NULL
  ELSE owner_pid=?2 AND owner_start_ticks=?3 AND owner_boot_id=?4 END";

/// Assignments every settlement makes. `?6`, the attempts to add, and `?7`,
/// the next attempt, are left to each statement.
pub(super) const SETTLED: &str = "state=?5,
  delivered_ms=COALESCE(?8, delivered_ms),
  last_error=CASE WHEN ?5='delivered' THEN NULL ELSE COALESCE(?9, last_error) END,
  owner_pid=NULL, owner_start_ticks=NULL, owner_boot_id=NULL";

impl Settlement<'_> {
    /// Run `update`, built from [`SETTLED`], with `id` as `?1` and `owner` as
    /// [`HELD`] reads it. Returns the rows changed.
    pub(super) fn apply(
        self,
        conn: &Connection,
        update: &str,
        id: i64,
        owner: Option<&Liveness>,
    ) -> rusqlite::Result<usize> {
        let (state, attempts, next_attempt_ms, delivered_ms, last_error) = match self {
            Settlement::Delivered { at_ms } => {
                (DeliveryState::Delivered, 1, None, Some(at_ms), None)
            }
            Settlement::Failed { retry_at_ms, error } => (
                DeliveryState::Queued,
                1,
                Some(retry_at_ms),
                None,
                Some(error),
            ),
            Settlement::Released { retry_at_ms } => {
                (DeliveryState::Queued, 0, Some(retry_at_ms), None, None)
            }
            Settlement::Expired { reason } => (DeliveryState::Expired, 0, None, None, Some(reason)),
        };
        let owner = owner.map(owner_columns);
        conn.execute(
            update,
            params![
                id,
                owner.map(|(pid, ..)| pid),
                owner.map(|(_, start_ticks, _)| start_ticks),
                owner.map(|(.., boot_id)| boot_id),
                state,
                attempts,
                next_attempt_ms,
                delivered_ms,
                last_error,
            ],
        )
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
    pub fn insert_claimed_delivery<'a>(
        &self,
        run_id: &str,
        job_id: &str,
        event: &str,
        reporter: &str,
        now: i64,
        owner: &'a Liveness,
    ) -> Result<Claim<'a, DeliveryRow>, StateError> {
        let (pid, start_ticks, boot_id) = owner_columns(owner);
        let row = self.conn.query_row(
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
        )?;
        Ok(Claim { row, owner })
    }

    /// Ids of the queued immediate rows whose next attempt is due, most
    /// overdue first. Claiming one returns its row.
    pub fn due_deliveries(&self, now: i64, limit: Option<usize>) -> Result<Vec<i64>, StateError> {
        let mut stmt = self.conn.prepare(
            r#"SELECT id FROM deliveries
WHERE state='queued' AND next_attempt_ms <= ?1 AND digest_cohort_id IS NULL
ORDER BY next_attempt_ms ASC, id ASC LIMIT ?2"#,
        )?;
        let rows = stmt
            .query_map(params![now, sql_limit(limit)], |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Atomically claim a due queued row for a synchronous attempt. `None`
    /// when someone else got there first or it is not due.
    pub fn claim_delivery<'a>(
        &self,
        id: i64,
        owner: &'a Liveness,
        now: i64,
    ) -> Result<Option<Claim<'a, DeliveryRow>>, StateError> {
        let (pid, start_ticks, boot_id) = owner_columns(owner);
        // `query_one` steps to the end, so a failed commit is an error here
        // and not a claim that was never stored.
        let row = self
            .conn
            .prepare(
                r#"UPDATE deliveries
SET state='sending', owner_pid=?2, owner_start_ticks=?3, owner_boot_id=?4
WHERE id=?1 AND digest_cohort_id IS NULL AND state='queued' AND next_attempt_ms <= ?5
RETURNING *"#,
            )?
            .query_one(
                params![id, pid, start_ticks, boot_id, now],
                DeliveryRow::from_row,
            )
            .optional()?;
        Ok(row.map(|row| Claim { row, owner }))
    }

    /// Returns whether it applied. `false`, changing nothing, when `claim` no
    /// longer holds the row and this is not the outcome of a released send.
    pub fn settle_delivery(
        &self,
        claim: &Claim<'_, DeliveryRow>,
        settlement: Settlement<'_>,
    ) -> Result<bool, StateError> {
        // One transaction, so that a deadline bounds a single lock wait: the
        // first UPDATE takes the write lock even when it matches nothing.
        let tx = self.conn.unchecked_transaction()?;
        let applied = self.settle_row(claim.id, Some(claim.owner), settlement)?
            || match settlement {
                Settlement::Delivered { .. } | Settlement::Failed { .. } => {
                    self.record_released_send(claim, settlement)?
                }
                Settlement::Released { .. } | Settlement::Expired { .. } => false,
            };
        tx.commit()?;
        Ok(applied)
    }

    /// The released send: store what came of an attempt whose row went back
    /// to `queued` during it, so that the alert is not sent again, or not
    /// before the endpoint allows. Never touches a row that another owner
    /// holds or that is final. If another owner has failed and queued the row
    /// since, the later of the two retry times stands.
    fn record_released_send(
        &self,
        claim: &Claim<'_, DeliveryRow>,
        outcome: Settlement<'_>,
    ) -> Result<bool, StateError> {
        let update = format!(
            r#"UPDATE deliveries SET {SETTLED}, attempt_count=attempt_count+?6,
  next_attempt_ms=MAX(next_attempt_ms, COALESCE(?7, next_attempt_ms))
WHERE id=?1 AND state='queued'"#
        );
        Ok(outcome.apply(&self.conn, &update, claim.id, None)? == 1)
    }

    /// Release a listed `sending` row whose owner is dead or incomplete.
    /// `false`, changing nothing, when the owner lives or the row has moved
    /// on since it was listed.
    pub fn requeue_orphaned_delivery(
        &self,
        listed: &DeliveryRow,
        now: i64,
    ) -> Result<bool, StateError> {
        let owner = listed.owner.as_ref();
        if owner.is_some_and(Liveness::is_alive) {
            return Ok(false);
        }
        self.settle_row(listed.id, owner, Settlement::Released { retry_at_ms: now })
    }

    fn settle_row(
        &self,
        id: i64,
        owner: Option<&Liveness>,
        settlement: Settlement<'_>,
    ) -> Result<bool, StateError> {
        let update = format!(
            r#"UPDATE deliveries SET {SETTLED}, attempt_count=attempt_count+?6,
  next_attempt_ms=COALESCE(?7, next_attempt_ms)
WHERE id=?1 AND digest_cohort_id IS NULL AND {HELD}"#
        );
        Ok(settlement.apply(&self.conn, &update, id, owner)? == 1)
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
