//! SQLite state. WAL mode, forward-only migrations via `user_version`.
//!
//! - `runs`: run metadata, liveness identity, capture state, retention queries.
//! - `deliveries`: immediate delivery rows, and the claim and settlement types
//!   that drive them and the cohorts.
//! - `cohorts`: aggregate-digest cohorts, membership, and SQL aggregation.
//! - `migrate`: the schema.
//!
//! `Db` owns its connection. Lock waits are [`BUSY_TIMEOUT`] unless an
//! operation runs under [`Db::with_deadline`] or takes a `deadline` itself.

mod cohorts;
mod deliveries;
mod migrate;
mod runs;
#[cfg(test)]
mod tests;

use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::time::{Duration, Instant};

use rusqlite::Connection;
use rusqlite::types::{Assign, FromSql, FromSqlError, FromSqlResult, ToSql, ValueRef};

use crate::liveness::Liveness;

pub use cohorts::{
    DIGEST_MAX_JOB_SUMMARIES, DIGEST_MAX_PROBLEM_DETAILS, DIGEST_MAX_SUCCESS_DETAILS,
    DeliveryDigest, DigestCohortRow, DigestDurationSummary, DigestExecutionDetail,
    DigestJobSummary, DigestLatestExecution, DigestStatusCounts, DigestSummary,
};
pub use deliveries::{Claim, DeliveryRow, DeliveryState, Settlement};
pub use runs::{CaptureMeta, RunOutcome, RunRow, RunStart};

pub const SCHEMA_VERSION: i64 = 4;

/// Lock wait for every state operation that is not explicitly bounded.
pub const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Queued deliveries older than this expire. The same horizon stops
/// delivery rows from protecting aged run metadata during retention.
pub const DELIVERY_RETRY_MAX_AGE_MS: i64 = 7 * 86_400_000;

crate::util::string_enum! {
    /// Run statuses, stored as these strings.
    pub enum RunStatus ("run status") {
        Active => "active",
        Success => "success",
        Failure => "failure",
        Timeout => "timeout",
        Stale => "stale",
        StartFailed => "start_failed",
    }
}

/// What a timed-out run exits with, like GNU timeout(1).
pub const EXIT_TIMEOUT: i32 = 124;

/// How a run ended, holding only what that ending has. The stored columns
/// and the wrapper's own exit code all derive from it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum RunEnd<'a> {
    /// No child ever ran; `code` is the reserved exit code that says why.
    StartFailed { code: i32, error: &'a str },
    /// `interrupted_by` names the signal to the wrapper that made it stop the
    /// child, here and in `Killed`.
    Exited {
        code: i32,
        interrupted_by: Option<&'a str>,
    },
    Killed {
        signal: i32,
        interrupted_by: Option<&'a str>,
    },
    /// The timeout wins over whatever the child did when it was stopped.
    TimedOut { signal: Option<i32> },
}

impl<'a> RunEnd<'a> {
    pub fn status(&self) -> RunStatus {
        match self {
            RunEnd::StartFailed { .. } => RunStatus::StartFailed,
            RunEnd::Exited { code: 0, .. } => RunStatus::Success,
            RunEnd::Exited { .. } | RunEnd::Killed { .. } => RunStatus::Failure,
            RunEnd::TimedOut { .. } => RunStatus::Timeout,
        }
    }

    /// What `uatu run` itself exits with.
    pub fn wrapper_exit(&self) -> i32 {
        match *self {
            RunEnd::StartFailed { code, .. } | RunEnd::Exited { code, .. } => code,
            RunEnd::Killed { signal, .. } => 128 + signal,
            RunEnd::TimedOut { .. } => EXIT_TIMEOUT,
        }
    }

    /// The recorded exit code: a killed child has none.
    pub fn exit_code(&self) -> Option<i32> {
        match self {
            RunEnd::Killed { .. } => None,
            _ => Some(self.wrapper_exit()),
        }
    }

    pub fn signal_no(&self) -> Option<i32> {
        match *self {
            RunEnd::Killed { signal, .. } => Some(signal),
            RunEnd::TimedOut { signal } => signal,
            RunEnd::StartFailed { .. } | RunEnd::Exited { .. } => None,
        }
    }

    pub fn interrupted_by(&self) -> Option<&'a str> {
        match *self {
            RunEnd::Exited { interrupted_by, .. } | RunEnd::Killed { interrupted_by, .. } => {
                interrupted_by
            }
            RunEnd::StartFailed { .. } | RunEnd::TimedOut { .. } => None,
        }
    }

    pub fn start_error(&self) -> Option<&'a str> {
        match *self {
            RunEnd::StartFailed { error, .. } => Some(error),
            _ => None,
        }
    }
}

macro_rules! sql_string_enum {
    ($name:ident, $what:literal) => {
        impl ToSql for $name {
            fn to_sql(&self, a: Assign) -> rusqlite::Result<()> {
                self.as_str().to_sql(a)
            }
        }

        impl FromSql for $name {
            fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
                let s = value.as_str()?;
                $name::parse(s).ok_or_else(|| {
                    FromSqlError::Other(format!(concat!("unknown ", $what, " {:?}"), s).into())
                })
            }
        }
    };
}

sql_string_enum!(RunStatus, "run status");
sql_string_enum!(DeliveryState, "delivery state");

#[derive(Debug)]
pub enum StateError {
    /// Database written by a newer uatu: degrade safely.
    NewerSchema(i64),
    /// SQLITE_BUSY/LOCKED — retryable, unlike other state failures.
    Busy(String),
    Other(String),
}

impl std::fmt::Display for StateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StateError::NewerSchema(v) => write!(
                f,
                "uatu is older than its database (db schema v{v}, binary supports v{SCHEMA_VERSION}); upgrade uatu"
            ),
            StateError::Busy(e) | StateError::Other(e) => write!(f, "{e}"),
        }
    }
}

impl From<rusqlite::Error> for StateError {
    fn from(e: rusqlite::Error) -> Self {
        use rusqlite::ErrorCode::{DatabaseBusy, DatabaseLocked};
        match e.sqlite_error_code() {
            Some(DatabaseBusy | DatabaseLocked) => StateError::Busy(e.to_string()),
            _ => StateError::Other(e.to_string()),
        }
    }
}

/// Wall-clock bound on one multi-statement state operation: re-armed before
/// each statement so the lock waits add up to at most the time left.
struct Bound {
    deadline: Option<Instant>,
    what: &'static str,
}

impl Bound {
    fn error(&self) -> StateError {
        StateError::Other(format!("{} deadline exceeded", self.what))
    }

    fn expired(&self) -> bool {
        self.deadline.is_some_and(|d| Instant::now() >= d)
    }

    fn check(&self) -> Result<(), StateError> {
        if self.expired() {
            return Err(self.error());
        }
        Ok(())
    }

    fn arm(&self, conn: &Connection) -> Result<(), StateError> {
        let Some(deadline) = self.deadline else {
            return Ok(());
        };
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining < Duration::from_millis(1) {
            return Err(self.error());
        }
        conn.busy_timeout(remaining)?;
        Ok(())
    }
}

/// The `owner_pid, owner_start_ticks, owner_boot_id` column triple.
fn owner_columns(owner: &Liveness) -> (i64, i64, &str) {
    (
        i64::from(owner.pid),
        owner.start_ticks as i64,
        &owner.boot_id,
    )
}

fn owner_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Option<Liveness>> {
    let pid: Option<i64> = row.get("owner_pid")?;
    let start_ticks: Option<i64> = row.get("owner_start_ticks")?;
    let boot_id: Option<String> = row.get("owner_boot_id")?;
    Ok(match (pid, start_ticks, boot_id) {
        (Some(pid), Some(start_ticks), Some(boot_id)) => Some(Liveness {
            pid: pid as i32,
            start_ticks: start_ticks as u64,
            boot_id,
        }),
        _ => None,
    })
}

fn nonnegative_u64(value: i64) -> u64 {
    value.max(0) as u64
}

pub struct Db {
    conn: Connection,
}

impl Db {
    /// Open the database, creating and migrating it as needed. `budget`
    /// bounds every lock wait and SQLite VM step of the open, and an
    /// interrupted migration rolls back when its connection drops: `run`
    /// passes one so state maintenance can never hold the child start.
    pub fn open(path: &Path, budget: Option<Duration>) -> Result<Db, StateError> {
        let started = Instant::now();
        let deadline = budget.map(|budget| started + budget);
        let bound = Bound {
            deadline,
            what: "state initialization",
        };
        // Pre-create the db file 0600 so SQLite (and its -wal/-shm siblings,
        // which inherit the db's mode) never exposes captured data.
        if !path.exists() {
            let _ = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .mode(0o600)
                .open(path);
        }
        // The first WAL switch on a fresh db needs a SHARED→EXCLUSIVE lock
        // upgrade; when two processes race it, SQLite returns BUSY immediately
        // (deadlock avoidance) without consulting the busy handler, so the
        // lock wait alone cannot cover the top-of-the-hour burst on a fresh
        // state dir. Retry the whole open within the same budget.
        let retry_until = deadline.unwrap_or(started + BUSY_TIMEOUT);
        let mut delay = Duration::from_millis(5);
        loop {
            let result = Self::open_once(path, &bound);
            let now = Instant::now();
            match result {
                Err(_) if bound.expired() => return Err(bound.error()),
                Err(StateError::Busy(_)) if now < retry_until => {
                    std::thread::sleep(delay.min(retry_until - now));
                    delay = (delay * 2).min(Duration::from_millis(100));
                }
                result => return result,
            }
        }
    }

    fn open_once(path: &Path, bound: &Bound) -> Result<Db, StateError> {
        let mut db = Db {
            conn: Connection::open(path)?,
        };
        // The lock wait comes first: the WAL switch and migration below take
        // write locks, and concurrent wrappers must wait instead of failing.
        db.conn.busy_timeout(BUSY_TIMEOUT)?;
        bound.arm(&db.conn)?;
        if let Some(deadline) = bound.deadline {
            db.conn
                .progress_handler(1_000, Some(move || Instant::now() >= deadline))?;
        }
        db.conn.pragma_update(None, "journal_mode", "WAL")?;
        bound.arm(&db.conn)?;
        db.conn.pragma_update(None, "synchronous", "NORMAL")?;
        db.migrate(bound)?;
        if bound.deadline.is_some() {
            bound.check()?;
            db.conn.progress_handler(0, None::<fn() -> bool>)?;
            db.conn.busy_timeout(BUSY_TIMEOUT)?;
        }
        Ok(db)
    }

    /// Run `operation` with lock waits capped by `deadline` (`None` = the
    /// normal [`BUSY_TIMEOUT`]). Fails with `Busy` without running it when
    /// the deadline has already passed.
    pub fn with_deadline<T>(
        &self,
        deadline: Option<Instant>,
        operation: impl FnOnce() -> Result<T, StateError>,
    ) -> Result<T, StateError> {
        let Some(deadline) = deadline else {
            return operation();
        };
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(StateError::Busy("state deadline exceeded".to_string()));
        }
        self.conn.busy_timeout(remaining.min(BUSY_TIMEOUT))?;
        let result = operation();
        let _ = self.conn.busy_timeout(BUSY_TIMEOUT);
        result
    }
}
