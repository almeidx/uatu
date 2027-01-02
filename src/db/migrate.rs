//! Forward-only schema migrations. Each step runs in one exclusive
//! transaction and is picked by the `user_version` read inside it, so
//! processes that open an old database together apply every step once.
//! Migration SQL is history: never edit a shipped step, add a new one.

use rusqlite::{Connection, TransactionBehavior};

use super::{Bound, Db, SCHEMA_VERSION, StateError};

const FIRST_NEWER_VERSION: i64 = SCHEMA_VERSION + 1;

/// Where a database stands, by its `user_version`.
enum Schema {
    Current,
    /// Written by a newer uatu.
    Newer(i64),
    /// Holds the SQL of the next step, which also sets the version it reaches.
    Behind(&'static str),
}

impl Schema {
    fn read(conn: &Connection) -> Result<Schema, StateError> {
        let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        // No catch-all arm: raising SCHEMA_VERSION without adding the step
        // from the previous version must not compile.
        Ok(match version {
            SCHEMA_VERSION => Schema::Current,
            FIRST_NEWER_VERSION.. => Schema::Newer(version),
            ..=0 => Schema::Behind(CREATE),
            1 => Schema::Behind(ADD_DIGEST_WINDOW),
            2 | 3 => Schema::Behind(ADD_DIGEST_COHORTS),
        })
    }
}

impl Db {
    pub(super) fn migrate(&mut self, bound: &Bound) -> Result<(), StateError> {
        loop {
            bound.arm(&self.conn)?;
            // Read without a lock first: every run opens a current database.
            match Schema::read(&self.conn)? {
                Schema::Current => return Ok(()),
                Schema::Newer(version) => return Err(StateError::NewerSchema(version)),
                Schema::Behind(_) => {}
            }
            bound.arm(&self.conn)?;
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Exclusive)?;
            // Another process may have moved the version during the lock wait.
            if let Schema::Behind(step) = Schema::read(&tx)? {
                tx.execute_batch(step)?;
                tx.commit()?;
            }
        }
    }
}

/// Version 1 to 2.
const ADD_DIGEST_WINDOW: &str = r#"
ALTER TABLE deliveries ADD COLUMN digest_period TEXT;
ALTER TABLE deliveries ADD COLUMN digest_start_ms INTEGER;
ALTER TABLE deliveries ADD COLUMN digest_end_ms INTEGER;
PRAGMA user_version = 2;
"#;

/// Version 2 or 3 to 4.
const ADD_DIGEST_COHORTS: &str = r#"
DROP INDEX IF EXISTS idx_deliv_digest;
ALTER TABLE deliveries ADD COLUMN digest_cohort_id INTEGER;
CREATE TABLE IF NOT EXISTS runs (
  run_id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL,
  job_id_inferred INTEGER NOT NULL DEFAULT 0,
  inferred_basename TEXT,
  mode TEXT NOT NULL,
  argv_json TEXT,
  shell_cmd TEXT,
  cwd TEXT,
  env_names_json TEXT,
  host TEXT NOT NULL DEFAULT '',
  schedule_label TEXT,
  status TEXT NOT NULL,
  start_ms INTEGER NOT NULL,
  end_ms INTEGER,
  end_is_detection INTEGER NOT NULL DEFAULT 0,
  exit_code INTEGER,
  signal_no INTEGER,
  timeout_fired INTEGER NOT NULL DEFAULT 0,
  interrupted_by TEXT,
  start_error TEXT,
  wrapper_pid INTEGER NOT NULL DEFAULT 0,
  wrapper_start_ticks INTEGER NOT NULL DEFAULT 0,
  boot_id TEXT NOT NULL DEFAULT '',
  child_pid INTEGER,
  expected_duration_ms INTEGER,
  long_run_fired INTEGER NOT NULL DEFAULT 0,
  detached_children INTEGER NOT NULL DEFAULT 0,
  stdout_path TEXT,
  stdout_bytes_total INTEGER NOT NULL DEFAULT 0,
  stdout_bytes_stored INTEGER NOT NULL DEFAULT 0,
  stdout_bytes_omitted INTEGER NOT NULL DEFAULT 0,
  stdout_reason TEXT,
  stderr_path TEXT,
  stderr_bytes_total INTEGER NOT NULL DEFAULT 0,
  stderr_bytes_stored INTEGER NOT NULL DEFAULT 0,
  stderr_bytes_omitted INTEGER NOT NULL DEFAULT 0,
  stderr_reason TEXT,
  output_pruned_ms INTEGER
);
CREATE TABLE digest_cohorts (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  event TEXT NOT NULL,
  reporter TEXT NOT NULL,
  host TEXT NOT NULL,
  digest_period TEXT NOT NULL,
  digest_start_ms INTEGER NOT NULL,
  digest_end_ms INTEGER NOT NULL,
  state TEXT NOT NULL,
  member_count INTEGER NOT NULL DEFAULT 0 CHECK(member_count >= 0),
  attempt_count INTEGER NOT NULL DEFAULT 0,
  created_ms INTEGER NOT NULL,
  next_attempt_ms INTEGER,
  delivered_ms INTEGER,
  last_error TEXT,
  owner_pid INTEGER,
  owner_start_ticks INTEGER,
  owner_boot_id TEXT,
  UNIQUE(event, reporter, host, digest_period, digest_start_ms, digest_end_ms)
);
CREATE INDEX IF NOT EXISTS idx_runs_job_start ON runs(job_id, start_ms);
CREATE INDEX IF NOT EXISTS idx_runs_status ON runs(status);
CREATE INDEX IF NOT EXISTS idx_runs_start ON runs(start_ms);
CREATE INDEX IF NOT EXISTS idx_deliv_state ON deliveries(state, next_attempt_ms);
CREATE INDEX IF NOT EXISTS idx_deliv_run ON deliveries(run_id);
CREATE INDEX idx_digest_cohort_due ON digest_cohorts(state, next_attempt_ms);
CREATE INDEX idx_digest_cohort_prune ON digest_cohorts(digest_end_ms, state);
CREATE INDEX idx_deliv_cohort_state ON deliveries(digest_cohort_id, state);

INSERT INTO digest_cohorts (
  event, reporter, host, digest_period, digest_start_ms, digest_end_ms,
  state, member_count, attempt_count, created_ms, next_attempt_ms, delivered_ms, last_error
)
SELECT
  d.event,
  d.reporter,
  COALESCE((SELECT r.host FROM runs AS r WHERE r.run_id=d.run_id), ''),
  d.digest_period,
  d.digest_start_ms,
  d.digest_end_ms,
  CASE
    WHEN SUM(CASE WHEN d.state IN ('queued', 'sending') THEN 1 ELSE 0 END) > 0 THEN 'queued'
    WHEN SUM(CASE WHEN d.state='delivered' THEN 1 ELSE 0 END) > 0 THEN 'delivered'
    ELSE 'expired'
  END,
  CASE
    WHEN SUM(CASE WHEN d.state IN ('queued', 'sending') THEN 1 ELSE 0 END) > 0
      THEN SUM(CASE WHEN d.state IN ('queued', 'sending') THEN 1 ELSE 0 END)
    ELSE COUNT(*)
  END,
  CASE
    WHEN SUM(CASE WHEN d.state IN ('queued', 'sending') THEN 1 ELSE 0 END) > 0
      THEN COALESCE(MAX(CASE WHEN d.state IN ('queued', 'sending') THEN d.attempt_count END), 0)
    ELSE COALESCE(MAX(d.attempt_count), 0)
  END,
  CASE
    WHEN SUM(CASE WHEN d.state IN ('queued', 'sending') THEN 1 ELSE 0 END) > 0
      THEN MIN(CASE WHEN d.state IN ('queued', 'sending') THEN d.created_ms END)
    ELSE MIN(d.created_ms)
  END,
  MAX(CASE WHEN d.state IN ('queued', 'sending')
    THEN COALESCE(d.next_attempt_ms, d.digest_end_ms, d.created_ms) END),
  CASE
    WHEN SUM(CASE WHEN d.state IN ('queued', 'sending') THEN 1 ELSE 0 END) > 0 THEN NULL
    ELSE MAX(d.delivered_ms)
  END,
  CASE
    WHEN SUM(CASE WHEN d.state IN ('queued', 'sending') THEN 1 ELSE 0 END) > 0
      THEN MAX(CASE WHEN d.state IN ('queued', 'sending') THEN d.last_error END)
    ELSE MAX(d.last_error)
  END
FROM deliveries AS d
WHERE d.digest_period IS NOT NULL
  AND d.digest_start_ms IS NOT NULL
  AND d.digest_end_ms IS NOT NULL
GROUP BY d.event, d.reporter,
  COALESCE((SELECT r.host FROM runs AS r WHERE r.run_id=d.run_id), ''),
  d.digest_period, d.digest_start_ms, d.digest_end_ms;

UPDATE deliveries AS d
SET digest_cohort_id=(
  SELECT c.id FROM digest_cohorts AS c
  WHERE c.event=d.event AND c.reporter=d.reporter
    AND c.host=COALESCE((SELECT r.host FROM runs AS r WHERE r.run_id=d.run_id), '')
    AND c.digest_period=d.digest_period
    AND c.digest_start_ms=d.digest_start_ms
    AND c.digest_end_ms=d.digest_end_ms
)
WHERE d.digest_period IS NOT NULL
  AND d.digest_start_ms IS NOT NULL
  AND d.digest_end_ms IS NOT NULL;

UPDATE deliveries
SET state='expired', owner_pid=NULL, owner_start_ticks=NULL, owner_boot_id=NULL,
    last_error=COALESCE(last_error, 'legacy digest cohort already terminal')
WHERE digest_cohort_id IN (
  SELECT id FROM digest_cohorts WHERE state IN ('delivered', 'expired')
) AND state IN ('queued', 'sending');

UPDATE deliveries
SET state='queued',
    next_attempt_ms=(SELECT c.next_attempt_ms FROM digest_cohorts AS c WHERE c.id=digest_cohort_id),
    owner_pid=NULL, owner_start_ticks=NULL, owner_boot_id=NULL
WHERE digest_cohort_id IN (SELECT id FROM digest_cohorts WHERE state='queued')
  AND state IN ('queued', 'sending');

PRAGMA user_version = 4;
"#;

/// Fresh database to 4: create the current schema directly.
const CREATE: &str = r#"
CREATE TABLE IF NOT EXISTS runs (
  run_id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL,
  job_id_inferred INTEGER NOT NULL DEFAULT 0,
  inferred_basename TEXT,
  mode TEXT NOT NULL,
  argv_json TEXT,
  shell_cmd TEXT,
  cwd TEXT,
  env_names_json TEXT,
  host TEXT NOT NULL DEFAULT '',
  schedule_label TEXT,
  status TEXT NOT NULL,
  start_ms INTEGER NOT NULL,
  end_ms INTEGER,
  end_is_detection INTEGER NOT NULL DEFAULT 0,
  exit_code INTEGER,
  signal_no INTEGER,
  timeout_fired INTEGER NOT NULL DEFAULT 0,
  interrupted_by TEXT,
  start_error TEXT,
  wrapper_pid INTEGER NOT NULL DEFAULT 0,
  wrapper_start_ticks INTEGER NOT NULL DEFAULT 0,
  boot_id TEXT NOT NULL DEFAULT '',
  child_pid INTEGER,
  expected_duration_ms INTEGER,
  long_run_fired INTEGER NOT NULL DEFAULT 0,
  detached_children INTEGER NOT NULL DEFAULT 0,
  stdout_path TEXT,
  stdout_bytes_total INTEGER NOT NULL DEFAULT 0,
  stdout_bytes_stored INTEGER NOT NULL DEFAULT 0,
  stdout_bytes_omitted INTEGER NOT NULL DEFAULT 0,
  stdout_reason TEXT,
  stderr_path TEXT,
  stderr_bytes_total INTEGER NOT NULL DEFAULT 0,
  stderr_bytes_stored INTEGER NOT NULL DEFAULT 0,
  stderr_bytes_omitted INTEGER NOT NULL DEFAULT 0,
  stderr_reason TEXT,
  output_pruned_ms INTEGER
);
CREATE INDEX IF NOT EXISTS idx_runs_job_start ON runs(job_id, start_ms);
CREATE INDEX IF NOT EXISTS idx_runs_status ON runs(status);
CREATE INDEX IF NOT EXISTS idx_runs_start ON runs(start_ms);
CREATE TABLE IF NOT EXISTS deliveries (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id TEXT NOT NULL,
  job_id TEXT NOT NULL,
  event TEXT NOT NULL,
  reporter TEXT NOT NULL,
  state TEXT NOT NULL,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  created_ms INTEGER NOT NULL,
  next_attempt_ms INTEGER,
  delivered_ms INTEGER,
  last_error TEXT,
  owner_pid INTEGER,
  owner_start_ticks INTEGER,
  owner_boot_id TEXT,
  digest_period TEXT,
  digest_start_ms INTEGER,
  digest_end_ms INTEGER,
  digest_cohort_id INTEGER
);
CREATE TABLE IF NOT EXISTS digest_cohorts (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  event TEXT NOT NULL,
  reporter TEXT NOT NULL,
  host TEXT NOT NULL,
  digest_period TEXT NOT NULL,
  digest_start_ms INTEGER NOT NULL,
  digest_end_ms INTEGER NOT NULL,
  state TEXT NOT NULL,
  member_count INTEGER NOT NULL DEFAULT 0 CHECK(member_count >= 0),
  attempt_count INTEGER NOT NULL DEFAULT 0,
  created_ms INTEGER NOT NULL,
  next_attempt_ms INTEGER,
  delivered_ms INTEGER,
  last_error TEXT,
  owner_pid INTEGER,
  owner_start_ticks INTEGER,
  owner_boot_id TEXT,
  UNIQUE(event, reporter, host, digest_period, digest_start_ms, digest_end_ms)
);
CREATE INDEX IF NOT EXISTS idx_deliv_state ON deliveries(state, next_attempt_ms);
CREATE INDEX IF NOT EXISTS idx_deliv_run ON deliveries(run_id);
CREATE INDEX IF NOT EXISTS idx_deliv_cohort_state ON deliveries(digest_cohort_id, state);
CREATE INDEX IF NOT EXISTS idx_digest_cohort_due ON digest_cohorts(state, next_attempt_ms);
CREATE INDEX IF NOT EXISTS idx_digest_cohort_prune ON digest_cohorts(digest_end_ms, state);
PRAGMA user_version = 4;
"#;
