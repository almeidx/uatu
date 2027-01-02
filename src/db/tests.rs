use rusqlite::{OptionalExtension, params};

use super::*;

/// Queue one digest membership whose cohort first comes due at `due_ms`,
/// which production always sets to the window end.
fn queue_digest(
    db: &Db,
    run_id: &str,
    job_id: &str,
    reporter: &str,
    created_ms: i64,
    due_ms: i64,
    digest: &DeliveryDigest,
) -> Result<i64, StateError> {
    let bound = Bound {
        deadline: None,
        what: "digest queue",
    };
    let ids = db.insert_digest_memberships(
        run_id,
        job_id,
        "digest",
        [reporter],
        created_ms,
        due_ms,
        digest,
        &bound,
    )?;
    Ok(ids[0])
}

fn get_digest_cohort(db: &Db, id: i64) -> Result<Option<DigestCohortRow>, StateError> {
    Ok(db
        .conn
        .query_row(
            "SELECT * FROM digest_cohorts WHERE id=?1",
            params![id],
            DigestCohortRow::from_row,
        )
        .optional()?)
}

impl Db {
    /// Read one delivery row back by id; also used by the retention tests.
    pub(crate) fn get_delivery(&self, id: i64) -> Result<Option<DeliveryRow>, StateError> {
        Ok(self
            .conn
            .query_row(
                "SELECT * FROM deliveries WHERE id=?1",
                params![id],
                DeliveryRow::from_row,
            )
            .optional()?)
    }
}

fn test_db() -> (tempfile::TempDir, Db) {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(&dir.path().join("uatu.db"), None).unwrap();
    (dir, db)
}

#[test]
fn schema_version_and_wal() {
    let (_d, db) = test_db();
    let v: i64 = db
        .conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(v, SCHEMA_VERSION);
    let mode: String = db
        .conn
        .query_row("PRAGMA journal_mode", [], |r| r.get(0))
        .unwrap();
    assert_eq!(mode.to_lowercase(), "wal");
    let timeout: i64 = db
        .conn
        .query_row("PRAGMA busy_timeout", [], |r| r.get(0))
        .unwrap();
    assert_eq!(timeout, 5000);
}

#[test]
fn bounded_open_times_out_without_partially_migrating() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("uatu.db");
    {
        let db = Db::open(&path, None).unwrap();
        db.conn
                .execute_batch(
                    r#"
DROP INDEX idx_deliv_cohort_state;
DROP INDEX idx_digest_cohort_due;
DROP TABLE digest_cohorts;
ALTER TABLE deliveries DROP COLUMN digest_cohort_id;
CREATE INDEX idx_deliv_digest ON deliveries(state, event, reporter, digest_period, digest_start_ms, digest_end_ms, next_attempt_ms);
PRAGMA user_version=3;
"#,
                )
                .unwrap();
    }

    let blocker = Connection::open(&path).unwrap();
    blocker.execute_batch("BEGIN IMMEDIATE;").unwrap();
    let started = std::time::Instant::now();
    let error = match Db::open(&path, Some(std::time::Duration::from_millis(50))) {
        Ok(_) => panic!("bounded open unexpectedly acquired the migration lock"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("deadline exceeded"),
        "unexpected bounded-open error: {error}"
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(1));
    blocker.execute_batch("ROLLBACK;").unwrap();

    let inspect = Connection::open(&path).unwrap();
    let version: i64 = inspect
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, 3);
    let cohort_column: i64 = inspect
        .query_row(
            r#"SELECT COUNT(*) FROM pragma_table_info('deliveries')
WHERE name='digest_cohort_id'"#,
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(cohort_column, 0, "timed-out migration must roll back");
    drop(inspect);

    let db = Db::open(&path, Some(std::time::Duration::from_secs(1))).unwrap();
    let version: i64 = db
        .conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, SCHEMA_VERSION);
    let timeout: i64 = db
        .conn
        .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
        .unwrap();
    assert_eq!(timeout, 5_000);
}

#[test]
fn migrates_v1_delivery_rows_for_digest_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("uatu.db");
    {
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            r#"
CREATE TABLE deliveries (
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
  owner_boot_id TEXT
);
INSERT INTO deliveries
  (run_id, job_id, event, reporter, state, created_ms, next_attempt_ms)
VALUES ('R1', 'job-a', 'failure', 'discord.main', 'queued', 10, 20);
PRAGMA user_version = 1;
"#,
        )
        .unwrap();
    }

    let db = Db::open(&path, None).unwrap();
    let v: i64 = db
        .conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(v, SCHEMA_VERSION);

    let mut stmt = db.conn.prepare("PRAGMA table_info(deliveries)").unwrap();
    let columns: Vec<String> = stmt
        .query_map([], |r| r.get::<_, String>(1))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert!(columns.contains(&"digest_period".to_string()));
    assert!(columns.contains(&"digest_start_ms".to_string()));
    assert!(columns.contains(&"digest_end_ms".to_string()));
    assert!(columns.contains(&"digest_cohort_id".to_string()));
    let queued = db.get_delivery(1).unwrap().unwrap();
    assert_eq!(queued.run_id, "R1");
    assert_eq!(queued.state, DeliveryState::Queued);
    assert_eq!(queued.next_attempt_ms, Some(20));
    assert_eq!(queued.digest_period, None);
    assert_eq!(queued.digest_cohort_id, None);
}

#[test]
fn migrates_v2_digest_rows_and_replaces_per_job_index() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("uatu.db");
    {
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            r#"
CREATE TABLE deliveries (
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
  digest_end_ms INTEGER
);
CREATE INDEX idx_deliv_digest ON deliveries
  (state, event, reporter, job_id, digest_period, digest_start_ms, digest_end_ms);
INSERT INTO deliveries
  (run_id, job_id, event, reporter, state, attempt_count, created_ms, next_attempt_ms,
   digest_period, digest_start_ms, digest_end_ms)
VALUES ('R2', 'job-b', 'digest', 'smtp.main', 'queued', 2, 100, 200,
        'monthly', 50, 300);
INSERT INTO deliveries
  (run_id, job_id, event, reporter, state, attempt_count, created_ms,
   next_attempt_ms, delivered_ms, digest_period, digest_start_ms, digest_end_ms)
VALUES ('R3', 'job-c', 'digest', 'smtp.main', 'delivered', 9, 90,
        900, 150, 'monthly', 50, 300);
PRAGMA user_version = 2;
"#,
        )
        .unwrap();
    }

    let db = Db::open(&path, None).unwrap();
    let version: i64 = db
        .conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, 4);
    let queued = db.get_delivery(1).unwrap().unwrap();
    assert_eq!(queued.run_id, "R2");
    assert_eq!(queued.digest_period.as_deref(), Some("monthly"));
    assert_eq!(queued.digest_start_ms, Some(50));
    assert_eq!(queued.digest_end_ms, Some(300));
    let cohort = get_digest_cohort(&db, queued.digest_cohort_id.unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(cohort.host, "", "minimal legacy DB has no run host");
    assert_eq!(cohort.state, DeliveryState::Queued);
    assert_eq!(cohort.member_count, 1);
    assert_eq!(cohort.attempt_count, 2);
    assert_eq!(cohort.next_attempt_ms, Some(200));
    assert_eq!(cohort.delivered_ms, None);
    assert_eq!(
        db.get_delivery(2).unwrap().unwrap().state,
        DeliveryState::Delivered
    );
}

#[test]
fn migrates_v3_cohorts_by_recorded_host_and_group_retry_max() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("uatu.db");
    {
        let db = Db::open(&path, None).unwrap();
        for (id, job, host) in [
            ("R1", "job-a", "host-a"),
            ("R2", "job-b", "host-a"),
            ("R3", "job-c", "host-b"),
        ] {
            let mut run = RunRow::fixture(id, job, RunStatus::Success, 10);
            run.host = host.into();
            db.insert_fixture_run(&run).unwrap();
        }
        for (run, job, next) in [
            ("R1", "job-a", 100),
            ("R2", "job-b", 300),
            ("R3", "job-c", 200),
        ] {
            db.conn
                .execute(
                    r#"INSERT INTO deliveries (
run_id, job_id, event, reporter, state, created_ms, next_attempt_ms,
digest_period, digest_start_ms, digest_end_ms
) VALUES (?1,?2,'digest','discord.main','queued',10,?3,'daily',0,1000)"#,
                    params![run, job, next],
                )
                .unwrap();
        }
        db.conn.execute_batch(
                r#"
DROP INDEX idx_deliv_cohort_state;
DROP INDEX idx_digest_cohort_due;
DROP TABLE digest_cohorts;
ALTER TABLE deliveries DROP COLUMN digest_cohort_id;
CREATE INDEX idx_deliv_digest ON deliveries(state, event, reporter, digest_period, digest_start_ms, digest_end_ms, next_attempt_ms);
PRAGMA user_version=3;
"#,
            ).unwrap();
    }

    let db = Db::open(&path, None).unwrap();
    let cohorts = db.due_digest_cohorts(1_000, None, None).unwrap();
    assert_eq!(cohorts.len(), 2, "recorded hosts form distinct cohorts");
    let host_a = cohorts
        .iter()
        .find(|cohort| cohort.host == "host-a")
        .unwrap();
    assert_eq!(host_a.next_attempt_ms, Some(300));
    assert_eq!(host_a.member_count, 2);
    let host_a_members: i64 = db
        .conn
        .query_row(
            "SELECT COUNT(*) FROM deliveries WHERE digest_cohort_id=?1",
            params![host_a.id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(host_a_members, 2);
}

#[test]
fn newer_schema_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("uatu.db");
    {
        let db = Db::open(&path, None).unwrap();
        db.conn.pragma_update(None, "user_version", 99).unwrap();
    }
    match Db::open(&path, None) {
        Err(StateError::NewerSchema(99)) => {}
        Err(other) => panic!("expected NewerSchema, got {other:?}"),
        Ok(_) => panic!("expected NewerSchema, got Ok"),
    }
}

/// A WAL database at schema `version` (0 is empty) with one immediate
/// delivery and, where the schema has digest columns, two members of one digest.
fn old_database(version: i64) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("uatu.db");
    let conn = Connection::open(&path).unwrap();
    conn.pragma_update(None, "journal_mode", "WAL").unwrap();
    if version >= 1 {
        conn.execute_batch(
            r#"
CREATE TABLE deliveries (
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
  owner_boot_id TEXT
);
INSERT INTO deliveries (run_id, job_id, event, reporter, state, created_ms)
VALUES ('R1', 'job-a', 'failure', 'discord.main', 'queued', 10);
"#,
        )
        .unwrap();
    }
    if version >= 2 {
        conn.execute_batch(
            r#"
ALTER TABLE deliveries ADD COLUMN digest_period TEXT;
ALTER TABLE deliveries ADD COLUMN digest_start_ms INTEGER;
ALTER TABLE deliveries ADD COLUMN digest_end_ms INTEGER;
CREATE INDEX idx_deliv_digest ON deliveries(state, event, reporter);
INSERT INTO deliveries (run_id, job_id, event, reporter, state, created_ms,
  digest_period, digest_start_ms, digest_end_ms)
VALUES ('R2', 'job-a', 'digest', 'discord.main', 'queued', 10, 'daily', 0, 1000),
       ('R3', 'job-b', 'digest', 'discord.main', 'queued', 20, 'daily', 0, 1000);
"#,
        )
        .unwrap();
    }
    conn.pragma_update(None, "user_version", version).unwrap();
    (dir, path)
}

fn schema_version(conn: &Connection) -> i64 {
    conn.query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap()
}

#[test]
fn failed_step_rolls_back_completely() {
    let (_dir, path) = old_database(2);
    let conn = Connection::open(&path).unwrap();
    // Makes the step fail after it has dropped an index and added a column.
    conn.execute_batch("CREATE TABLE digest_cohorts (id INTEGER)")
        .unwrap();
    let schema = |conn: &Connection| -> Vec<String> {
        conn.prepare("SELECT sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY name")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    let before = schema(&conn);
    assert!(Db::open(&path, None).is_err());
    assert_eq!(schema(&conn), before);
    assert_eq!(schema_version(&conn), 2);
}

#[test]
fn deadline_is_checked_again_between_steps() {
    let (_dir, path) = old_database(1);
    let mut db = Db {
        conn: Connection::open(&path).unwrap(),
    };
    let deadline = Instant::now() + Duration::from_millis(100);
    db.conn
        .wal_hook(Some(move |_: &mut _, _| {
            std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
            Ok(())
        }))
        .unwrap();
    let error = db
        .migrate(&Bound {
            deadline: Some(deadline),
            what: "migration",
        })
        .unwrap_err();
    assert_eq!(error.to_string(), "migration deadline exceeded");
    assert_ne!(schema_version(&db.conn), SCHEMA_VERSION);
}

#[test]
fn current_schema_opens_while_another_process_writes() {
    let (_dir, db) = test_db();
    db.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    let path = db.conn.path().unwrap();
    Db::open(Path::new(path), None).unwrap();
}

#[test]
fn negative_version_counts_as_fresh() {
    let (_dir, path) = old_database(0);
    Connection::open(&path)
        .unwrap()
        .pragma_update(None, "user_version", -1)
        .unwrap();
    let db = Db::open(&path, None).unwrap();
    assert_eq!(schema_version(&db.conn), SCHEMA_VERSION);
    db.insert_fixture_run(&RunRow::fixture("R1", "job-a", RunStatus::Success, 10))
        .unwrap();
}

const UNBOUNDED: Bound = Bound {
    deadline: None,
    what: "migration",
};

/// Migrate over `openers` connections that all read the version before
/// `meanwhile` runs: it holds the write lock until the busy handler of every
/// opener has reported a wait, and then commits.
fn migrate_after_stale_read(
    path: &Path,
    openers: usize,
    meanwhile: impl FnOnce(&Connection),
) -> Vec<Result<(), StateError>> {
    let holder = Connection::open(path).unwrap();
    holder.execute_batch("BEGIN IMMEDIATE").unwrap();
    let (waiting, waits) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        // Owned here so that a failed expectation releases the lock.
        let holder = holder;
        let openers: Vec<_> = (0..openers)
            .map(|_| {
                let mut db = Db {
                    conn: Connection::open(path).unwrap(),
                };
                let mut waiting = Some(waiting.clone());
                db.conn
                    .busy_handler(Some(move |_| {
                        if let Some(waiting) = waiting.take() {
                            let _ = waiting.send(());
                        }
                        std::thread::sleep(Duration::from_millis(1));
                        true
                    }))
                    .unwrap();
                scope.spawn(move || db.migrate(&UNBOUNDED))
            })
            .collect();
        drop(waiting);
        for _ in &openers {
            waits.recv().expect("every opener waits for the write lock");
        }
        meanwhile(&holder);
        holder.execute_batch("COMMIT").unwrap();
        openers
            .into_iter()
            .map(|opener| opener.join().unwrap())
            .collect()
    })
}

/// `expected` counts the deliveries, the cohorts, and the cohorts' members.
fn assert_openers_migrate_once(version: i64, expected: (i64, i64, i64)) {
    let (_dir, path) = old_database(version);
    let results = migrate_after_stale_read(&path, 8, |_| {});
    let failed: Vec<_> = results.iter().filter_map(|r| r.as_ref().err()).collect();
    assert!(
        failed.is_empty(),
        "{} of 8 failed: {failed:?}",
        failed.len()
    );

    let conn = Connection::open(&path).unwrap();
    assert_eq!(schema_version(&conn), SCHEMA_VERSION);
    let counts = conn
        .query_row(
            r#"SELECT (SELECT COUNT(*) FROM deliveries), COUNT(*), COALESCE(SUM(member_count), 0)
FROM digest_cohorts"#,
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(counts, expected);
}

#[test]
fn concurrent_openers_migrate_v1_once() {
    assert_openers_migrate_once(1, (1, 0, 0));
}

#[test]
fn concurrent_openers_migrate_v2_once() {
    assert_openers_migrate_once(2, (3, 1, 2));
}

#[test]
fn concurrent_openers_migrate_v3_once() {
    assert_openers_migrate_once(3, (3, 1, 2));
}

#[test]
fn v1_migration_continues_from_where_another_process_left_it() {
    let (_dir, path) = old_database(1);
    let mut db = Db {
        conn: Connection::open(&path).unwrap(),
    };
    // Runs after the first step commits, with the write lock released.
    let mut other = Some(path);
    db.conn
        .wal_hook(Some(move |_: &mut _, _| {
            if let Some(path) = other.take() {
                Db::open(&path, None).unwrap();
            }
            Ok(())
        }))
        .unwrap();
    db.migrate(&UNBOUNDED).unwrap();
    assert_eq!(schema_version(&db.conn), SCHEMA_VERSION);
}

#[test]
fn stale_fresh_read_leaves_a_newer_schema_alone() {
    let (_dir, path) = old_database(0);
    let newer = SCHEMA_VERSION + 1;
    let results = migrate_after_stale_read(&path, 1, |conn| {
        conn.execute_batch("CREATE TABLE from_newer (id INTEGER)")
            .unwrap();
        conn.pragma_update(None, "user_version", newer).unwrap();
    });
    assert!(
        matches!(results[..], [Err(StateError::NewerSchema(v))] if v == newer),
        "{results:?}"
    );

    let conn = Connection::open(&path).unwrap();
    assert_eq!(schema_version(&conn), newer);
    let objects: i64 = conn
        .query_row("SELECT COUNT(*) FROM sqlite_master", [], |row| row.get(0))
        .unwrap();
    assert_eq!(objects, 1, "the newer schema gained tables or indexes");
}

#[test]
fn prefix_resolution() {
    let (_d, db) = test_db();
    db.insert_fixture_run(&RunRow::fixture(
        "01ABCDEF11111111111111111X",
        "j",
        RunStatus::Success,
        10,
    ))
    .unwrap();
    db.insert_fixture_run(&RunRow::fixture(
        "01ABXYZF11111111111111111Y",
        "j",
        RunStatus::Success,
        20,
    ))
    .unwrap();
    assert_eq!(
        db.resolve_run_prefix("01ABC").unwrap().unwrap(),
        "01ABCDEF11111111111111111X"
    );
    assert_eq!(
        db.resolve_run_prefix("01abc").unwrap().unwrap(),
        "01ABCDEF11111111111111111X"
    );
    let cands = db.resolve_run_prefix("01AB").unwrap().unwrap_err();
    assert_eq!(cands.len(), 2);
    assert!(
        db.resolve_run_prefix("9999")
            .unwrap()
            .unwrap_err()
            .is_empty()
    );
}

/// Finish `run_id` at `end_ms` with nothing captured.
fn finish(db: &Db, run_id: &str, end: RunEnd<'_>, end_ms: i64) -> bool {
    let no_output = CaptureMeta::default();
    db.finish_run(
        run_id,
        &RunOutcome {
            end,
            end_ms,
            detached_children: false,
            stdout: &no_output,
            stderr: &no_output,
        },
    )
    .unwrap()
}

#[test]
fn result_replaces_a_stale_mark() {
    let (_d, db) = test_db();
    db.insert_fixture_run(&RunRow::fixture("R", "j", RunStatus::Active, 100))
        .unwrap();
    assert!(db.mark_stale("R", 150).unwrap());
    let killed = RunEnd::Killed {
        signal: 9,
        interrupted_by: None,
    };
    assert!(finish(&db, "R", killed, 400));

    let run = db.get_run("R").unwrap().unwrap();
    assert_eq!(run.status, RunStatus::Failure);
    assert_eq!(run.signal_no, Some(9));
    assert_eq!(run.end_ms, Some(400));
    assert!(!run.end_is_detection);
    assert_eq!(run.child_duration_ms(), Some(300));
}

#[test]
fn recorded_result_is_never_overwritten() {
    let (_d, db) = test_db();
    let exited = |code| RunEnd::Exited {
        code,
        interrupted_by: None,
    };
    let ends = [
        RunEnd::StartFailed {
            code: 127,
            error: "not found",
        },
        exited(0),
        exited(3),
        RunEnd::Killed {
            signal: 9,
            interrupted_by: None,
        },
        RunEnd::TimedOut { signal: Some(15) },
    ];
    for (i, end) in ends.into_iter().enumerate() {
        let id = format!("R{i}");
        db.insert_fixture_run(&RunRow::fixture(&id, "j", RunStatus::Active, 100))
            .unwrap();
        assert!(finish(&db, &id, end, 200));
        let first = format!("{:?}", db.get_run(&id).unwrap());
        assert!(!finish(&db, &id, exited(42), 300), "{end:?}");
        assert!(!db.mark_stale(&id, 300).unwrap(), "{end:?}");
        assert_eq!(format!("{:?}", db.get_run(&id).unwrap()), first);
    }
    assert!(!finish(&db, "GONE", exited(0), 200), "no such row");
}

#[test]
fn recovery_terminal_lookup_ordered_by_start() {
    let (_d, db) = test_db();
    db.insert_fixture_run(&RunRow::fixture("R1", "j", RunStatus::Failure, 100))
        .unwrap();
    db.insert_fixture_run(&RunRow::fixture("R2", "j", RunStatus::Success, 200))
        .unwrap();
    db.insert_fixture_run(&RunRow::fixture("R3", "j", RunStatus::Active, 300))
        .unwrap(); // ignored: not terminal
    db.insert_fixture_run(&RunRow::fixture("R4", "j", RunStatus::Timeout, 400))
        .unwrap();
    let s = db.last_terminal_status_before("j", 500, "R5").unwrap();
    assert_eq!(s, Some(RunStatus::Timeout));
    let s = db.last_terminal_status_before("j", 250, "RX").unwrap();
    assert_eq!(s, Some(RunStatus::Success));
    let s = db.last_terminal_status_before("other", 500, "RX").unwrap();
    assert_eq!(s, None);
}

#[test]
fn limited_due_digest_query_filters_oversized_before_limit() {
    let (_d, db) = test_db();
    db.insert_fixture_run(&RunRow::fixture("RBIG", "job-big", RunStatus::Success, 10))
        .unwrap();
    db.insert_fixture_run(&RunRow::fixture(
        "RSMALL",
        "job-small",
        RunStatus::Success,
        20,
    ))
    .unwrap();
    let digest = DeliveryDigest {
        period: "daily".into(),
        start_ms: 0,
        end_ms: 1_000,
    };
    let mut cohorts = Vec::new();
    for (run_id, job_id, reporter, due) in [
        ("RBIG", "job-big", "discord.big", 100),
        ("RSMALL", "job-small", "discord.small", 200),
    ] {
        let delivery_id = queue_digest(&db, run_id, job_id, reporter, 10, due, &digest).unwrap();
        cohorts.push(
            db.get_delivery(delivery_id)
                .unwrap()
                .unwrap()
                .digest_cohort_id
                .unwrap(),
        );
    }
    db.conn
        .execute(
            "UPDATE digest_cohorts SET member_count=2049 WHERE id=?1",
            params![cohorts[0]],
        )
        .unwrap();

    let exhaustive = db.due_digest_cohorts(1_000, None, None).unwrap();
    assert_eq!(
        exhaustive
            .iter()
            .map(|cohort| cohort.id)
            .collect::<Vec<_>>(),
        cohorts
    );
    let opportunistic = db.due_digest_cohorts(1_000, Some(1), Some(2_048)).unwrap();
    assert_eq!(opportunistic.len(), 1);
    assert_eq!(opportunistic[0].id, cohorts[1]);
}

/// An owner that is dead on any machine: its boot id is not a real one.
fn dead_owner(pid: i32) -> Liveness {
    Liveness {
        pid,
        start_ticks: 20,
        boot_id: "boot-a".into(),
    }
}

/// Everything a claim or settlement may change on one row of `table`:
/// `state attempts next delivered error pid/ticks/boot`, `-` for NULL.
fn lifecycle(db: &Db, table: &str, id: i64) -> String {
    let sql = format!(
        r#"SELECT concat_ws(' ', state, attempt_count, COALESCE(next_attempt_ms, '-'),
  COALESCE(delivered_ms, '-'), COALESCE(last_error, '-'),
  concat_ws('/', COALESCE(owner_pid, '-'), COALESCE(owner_start_ticks, '-'),
    COALESCE(owner_boot_id, '-')))
FROM {table} WHERE id=?1"#
    );
    db.conn
        .query_row(&sql, params![id], |row| row.get(0))
        .unwrap()
}

const RELEASED: Settlement<'static> = Settlement::Released { retry_at_ms: 700 };

/// Every operation on a delivery or a cohort. `me` is `dead_owner(10)`.
const OPERATIONS: [(&str, Option<Settlement<'static>>); 7] = [
    ("claim", None),
    ("deliver", Some(Settlement::Delivered { at_ms: 600 })),
    (
        "fail",
        Some(Settlement::Failed {
            retry_at_ms: 900,
            error: "boom",
        }),
    ),
    ("release", Some(RELEASED)),
    ("expire", Some(Settlement::Expired { reason: "gave-up" })),
    // Reconcile, with what it lists now and with what it listed while `me`
    // still held the row.
    ("requeue", None),
    ("late requeue", None),
];

/// Every state, as assignments over a row that `me` has just claimed. The
/// operations run at 500.
fn delivery_states() -> [(&'static str, String); 12] {
    let owned = |owner: &Liveness| {
        format!(
            "owner_pid={}, owner_start_ticks={}, owner_boot_id='{}'",
            owner.pid, owner.start_ticks, owner.boot_id
        )
    };
    let nobody = "owner_pid=NULL, owner_start_ticks=NULL, owner_boot_id=NULL";
    [
        ("due", format!("state='queued', {nobody}")),
        (
            "not due",
            format!("state='queued', next_attempt_ms=501, {nobody}"),
        ),
        // Later than the retry that "fail" asks for.
        (
            "backed off",
            format!("state='queued', next_attempt_ms=1000, {nobody}"),
        ),
        (
            "mine",
            format!("state='sending', {}", owned(&dead_owner(10))),
        ),
        (
            "taken",
            format!("state='sending', {}", owned(&dead_owner(11))),
        ),
        (
            "taken, alive",
            format!("state='sending', {}", owned(&crate::liveness::current())),
        ),
        // Each owner column missing on its own.
        ("no pid", "state='sending', owner_pid=NULL".to_string()),
        (
            "no start ticks",
            "state='sending', owner_start_ticks=NULL".to_string(),
        ),
        (
            "no boot id",
            "state='sending', owner_boot_id=NULL".to_string(),
        ),
        (
            "delivered",
            format!("state='delivered', delivered_ms=450, last_error=NULL, {nobody}"),
        ),
        // uatu 1.0.3 left the owner on an immediate row it had settled.
        (
            "delivered by 1.0.3, owner kept",
            format!(
                "state='delivered', delivered_ms=450, last_error=NULL, {}",
                owned(&dead_owner(10))
            ),
        ),
        ("expired", format!("state='expired', {nobody}")),
    ]
}

#[test]
fn delivery_state_machine() {
    let me = dead_owner(10);
    let claimer = dead_owner(12);
    for (state, assignments) in delivery_states() {
        for (operation, settlement) in OPERATIONS {
            let (dir, db) = test_db();
            let other = Db::open(&dir.path().join("uatu.db"), None).unwrap();
            let id = db
                .enqueue_delivery("R1", "j", "failure", "discord.d", 400)
                .unwrap();
            let mine = db.claim_delivery(id, &me, 400).unwrap().unwrap();
            other
                .conn
                .execute_batch(&format!(
                    "UPDATE deliveries SET attempt_count=2, last_error='old', {assignments}"
                ))
                .unwrap();
            let before = lifecycle(&db, "deliveries", id);

            let applied = match (operation, settlement) {
                (_, Some(settlement)) => db.settle_delivery(&mine, settlement).unwrap(),
                ("claim", _) => match db.claim_delivery(id, &claimer, 500).unwrap() {
                    Some(claim) => {
                        assert_eq!(claim.attempt_count, 2, "the row as it is now");
                        true
                    }
                    None => false,
                },
                ("late requeue", _) => db.requeue_orphaned_delivery(&mine, 700).unwrap(),
                _ => db
                    .sending_deliveries()
                    .unwrap()
                    .iter()
                    .any(|row| db.requeue_orphaned_delivery(row, 700).unwrap()),
            };

            let after = match (state, operation) {
                ("due", "claim") => Some("sending 2 400 - old 12/20/boot-a"),
                // From the queued states, these are released sends.
                ("mine" | "due", "deliver") => Some("delivered 3 400 600 - -/-/-"),
                ("not due", "deliver") => Some("delivered 3 501 600 - -/-/-"),
                ("backed off", "deliver") => Some("delivered 3 1000 600 - -/-/-"),
                ("mine" | "due" | "not due", "fail") => Some("queued 3 900 - boom -/-/-"),
                ("backed off", "fail") => Some("queued 3 1000 - boom -/-/-"),
                ("mine", "expire") => Some("expired 2 400 - gave-up -/-/-"),
                ("mine", "release" | "requeue" | "late requeue")
                | ("taken" | "no pid" | "no start ticks" | "no boot id", "requeue") => {
                    Some("queued 2 700 - old -/-/-")
                }
                _ => None,
            };
            assert_eq!(applied, after.is_some(), "{operation} on {state}");
            assert_eq!(
                lifecycle(&db, "deliveries", id),
                after.unwrap_or(&before),
                "{operation} on {state}"
            );
        }
    }
}

/// The same table for a cohort of two: one member `me` claimed with it, and
/// one that queued up behind that claim.
#[test]
fn digest_cohort_state_machine() {
    let digest = DeliveryDigest {
        period: "daily".into(),
        start_ms: 0,
        end_ms: 400,
    };
    let me = dead_owner(10);
    let claimer = dead_owner(12);
    for (state, assignments) in delivery_states() {
        for (operation, settlement) in OPERATIONS {
            let (dir, db) = test_db();
            let other = Db::open(&dir.path().join("uatu.db"), None).unwrap();
            let member = queue_digest(&db, "R1", "j", "discord.d", 10, 400, &digest).unwrap();
            let cohort = db.due_digest_cohorts(400, None, None).unwrap()[0].id;
            let mine = db.claim_digest_cohort(cohort, &me, 400).unwrap().unwrap();
            let late = queue_digest(&other, "R2", "j", "discord.d", 10, 400, &digest).unwrap();
            other
                .conn
                .execute_batch(&format!(
                    r#"UPDATE digest_cohorts SET attempt_count=2, last_error='old', {assignments};
UPDATE deliveries SET attempt_count=2, last_error='old', {assignments} WHERE id={member};
UPDATE deliveries SET state='expired' WHERE id={late}
  AND (SELECT state FROM digest_cohorts) IN ('delivered', 'expired');"#
                ))
                .unwrap();
            let snapshot = || {
                [
                    lifecycle(&db, "digest_cohorts", cohort),
                    lifecycle(&db, "deliveries", member),
                    lifecycle(&db, "deliveries", late),
                ]
            };
            let before = snapshot();

            let members = match (operation, settlement) {
                (_, Some(settlement)) => db.settle_digest_cohort(&mine, settlement).unwrap(),
                ("claim", _) => {
                    db.claim_digest_cohort(cohort, &claimer, 500)
                        .unwrap()
                        .map(|claim| {
                            assert_eq!(claim.attempt_count, 2, "the cohort as it is now");
                            2
                        })
                }
                ("late requeue", _) => db.requeue_orphaned_cohort(&mine, 700).unwrap(),
                _ => db
                    .sending_digest_cohorts()
                    .unwrap()
                    .iter()
                    .find_map(|row| db.requeue_orphaned_cohort(row, 700).unwrap()),
            };

            let after = match (state, operation) {
                ("due", "claim") => Some([
                    "sending 2 400 - old 12/20/boot-a",
                    "sending 2 400 - old 12/20/boot-a",
                    "sending 0 400 - - 12/20/boot-a",
                ]),
                ("mine", "deliver") => Some([
                    "delivered 3 - 600 - -/-/-",
                    "delivered 3 400 600 - -/-/-",
                    "expired 0 400 - digest cohort delivered before late membership could be included -/-/-",
                ]),
                ("mine", "fail") => Some([
                    "queued 3 900 - boom -/-/-",
                    "queued 3 900 - boom -/-/-",
                    "queued 0 900 - boom -/-/-",
                ]),
                ("mine", "expire") => Some([
                    "expired 2 - - gave-up -/-/-",
                    "expired 2 400 - gave-up -/-/-",
                    "expired 0 400 - gave-up -/-/-",
                ]),
                ("mine", "release" | "requeue" | "late requeue")
                | ("taken" | "no pid" | "no start ticks" | "no boot id", "requeue") => Some([
                    "queued 2 700 - old -/-/-",
                    "queued 2 700 - old -/-/-",
                    "queued 0 700 - - -/-/-",
                ]),
                _ => None,
            };
            let covered = after.map(|_| if operation == "deliver" { 1 } else { 2 });
            assert_eq!(members, covered, "{operation} on {state}");
            assert_eq!(
                snapshot(),
                after.map_or(before, |rows| rows.map(String::from)),
                "{operation} on {state}"
            );
            assert_eq!(
                get_digest_cohort(&db, cohort)
                    .unwrap()
                    .unwrap()
                    .member_count,
                2
            );
        }
    }
}

/// Reconcile runs without the flush lock, so between its listing and its
/// requeue another process can requeue the row, claim it and deliver it.
#[test]
fn late_orphan_requeue_leaves_a_reclaimed_or_delivered_row_alone() {
    let (dir, late) = test_db();
    let other = Db::open(&dir.path().join("uatu.db"), None).unwrap();
    let dead = dead_owner(10);
    let live = crate::liveness::current();
    let orphan = late
        .insert_claimed_delivery("R1", "j", "failure", "discord.d", 100, &dead)
        .unwrap();
    let listed = &late.sending_deliveries().unwrap()[0];

    assert!(other.requeue_orphaned_delivery(listed, 200).unwrap());
    let claim = other
        .claim_delivery(orphan.id, &live, 200)
        .unwrap()
        .unwrap();
    let held = lifecycle(&other, "deliveries", orphan.id);
    assert!(!late.requeue_orphaned_delivery(listed, 300).unwrap());
    assert!(
        !late.settle_delivery(&orphan, RELEASED).unwrap(),
        "the previous owner's claim is void"
    );
    assert_eq!(lifecycle(&late, "deliveries", orphan.id), held);

    let delivered = Settlement::Delivered { at_ms: 400 };
    assert!(other.settle_delivery(&claim, delivered).unwrap());
    assert!(!late.requeue_orphaned_delivery(listed, 500).unwrap());
    assert!(
        !other.settle_delivery(&claim, RELEASED).unwrap(),
        "a claim settles once"
    );
    assert_eq!(
        lifecycle(&late, "deliveries", orphan.id),
        "delivered 1 200 400 - -/-/-"
    );
}

/// A live sender judged dead loses its row mid-send. What came of the send is
/// stored all the same, unless another owner holds the row by then.
#[test]
fn a_released_send_is_recorded_unless_the_row_was_claimed_again() {
    let (dir, sender) = test_db();
    let other = Db::open(&dir.path().join("uatu.db"), None).unwrap();
    let (me, them) = (dead_owner(10), dead_owner(11));
    let delivered = Settlement::Delivered { at_ms: 600 };
    let failed = Settlement::Failed {
        retry_at_ms: 900,
        error: "boom",
    };
    for (outcome, stored) in [
        (delivered, "delivered 1 200 600 - -/-/-"),
        (failed, "queued 1 900 - boom -/-/-"),
    ] {
        let released = || {
            let claim = sender
                .insert_claimed_delivery("R1", "j", "failure", "discord.d", 100, &me)
                .unwrap();
            assert!(other.requeue_orphaned_delivery(&claim, 200).unwrap());
            claim
        };
        let claim = released();
        assert!(sender.settle_delivery(&claim, outcome).unwrap());
        assert_eq!(lifecycle(&other, "deliveries", claim.id), stored);
        assert!(
            other
                .claim_delivery(claim.id, &them, 899)
                .unwrap()
                .is_none()
        );

        let claim = released();
        other.claim_delivery(claim.id, &them, 200).unwrap().unwrap();
        assert!(!sender.settle_delivery(&claim, outcome).unwrap());
        assert_eq!(
            lifecycle(&other, "deliveries", claim.id),
            "sending 0 200 - - 11/20/boot-a"
        );
    }
}

/// A listing can be out of date by the time its rows are claimed.
#[test]
fn claim_respects_a_retry_scheduled_since_the_listing() {
    let (dir, db) = test_db();
    let other = Db::open(&dir.path().join("uatu.db"), None).unwrap();
    let (me, them) = (dead_owner(10), dead_owner(11));
    let id = db
        .enqueue_delivery("R1", "j", "failure", "discord.d", 100)
        .unwrap();
    assert_eq!(db.due_deliveries(100, None).unwrap(), [id]);

    let theirs = other.claim_delivery(id, &them, 100).unwrap().unwrap();
    let failed = Settlement::Failed {
        retry_at_ms: 500,
        error: "boom",
    };
    assert!(other.settle_delivery(&theirs, failed).unwrap());

    assert!(db.claim_delivery(id, &me, 499).unwrap().is_none());
    let claim = db.claim_delivery(id, &me, 500).unwrap().unwrap();
    assert_eq!(claim.attempt_count, 1, "their attempt counts for ours");
}

#[test]
fn digest_members_move_only_with_their_cohort() {
    let (_d, db) = test_db();
    let digest = DeliveryDigest {
        period: "daily".into(),
        start_ms: 0,
        end_ms: 400,
    };
    let me = dead_owner(10);
    let member = queue_digest(&db, "R1", "j", "discord.d", 10, 400, &digest).unwrap();
    assert!(db.claim_delivery(member, &me, 400).unwrap().is_none());

    let cohort = db.due_digest_cohorts(400, None, None).unwrap()[0].id;
    db.claim_digest_cohort(cohort, &me, 400).unwrap().unwrap();
    let row = db.get_delivery(member).unwrap().unwrap();
    assert_eq!(row.state, DeliveryState::Sending);
    assert!(!db.requeue_orphaned_delivery(&row, 500).unwrap());
}

#[test]
fn concurrent_digest_memberships_share_one_cohort_without_loss() {
    const WRAPPERS: usize = 16;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("uatu.db");
    {
        let db = Db::open(&path, None).unwrap();
        for index in 0..WRAPPERS {
            let run_id = format!("R{index:02}");
            db.insert_fixture_run(&RunRow::fixture(
                &run_id,
                &format!("job-{index:02}"),
                RunStatus::Success,
                10,
            ))
            .unwrap();
        }
    }

    let barrier = std::sync::Arc::new(std::sync::Barrier::new(WRAPPERS));
    let mut handles = Vec::new();
    for index in 0..WRAPPERS {
        let path = path.clone();
        let barrier = std::sync::Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let db = Db::open(&path, None).unwrap();
            barrier.wait();
            queue_digest(
                &db,
                &format!("R{index:02}"),
                &format!("job-{index:02}"),
                "discord.main",
                10,
                1_000,
                &DeliveryDigest {
                    period: "daily".into(),
                    start_ms: 0,
                    end_ms: 1_000,
                },
            )
        }));
    }
    for handle in handles {
        handle.join().unwrap().unwrap();
    }

    let db = Db::open(&path, None).unwrap();
    let cohorts = db.due_digest_cohorts(1_000, None, None).unwrap();
    assert_eq!(cohorts.len(), 1);
    assert_eq!(cohorts[0].member_count, WRAPPERS as i64);
    let membership_rows: i64 = db
        .conn
        .query_row(
            "SELECT COUNT(*) FROM deliveries WHERE digest_cohort_id=?1",
            params![cohorts[0].id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(membership_rows, WRAPPERS as i64);
}

#[test]
fn batch_digest_insert_separates_reporters_and_preserves_tombstones() {
    let (_d, db) = test_db();
    db.insert_fixture_run(&RunRow::fixture("R1", "job-a", RunStatus::Success, 100))
        .unwrap();
    let reporters = vec!["discord.main".to_string(), "smtp.main".to_string()];
    let digest = DeliveryDigest {
        period: "daily".into(),
        start_ms: 0,
        end_ms: 1_000,
    };
    let ids = db
        .insert_digest_deliveries("R1", "job-a", "digest", &reporters, 100, &digest, None)
        .unwrap();
    assert_eq!(ids.len(), 2);
    let first = db.get_delivery(ids[0]).unwrap().unwrap();
    let second = db.get_delivery(ids[1]).unwrap().unwrap();
    assert_eq!(first.reporter, reporters[0]);
    assert_eq!(second.reporter, reporters[1]);
    assert_ne!(first.digest_cohort_id, second.digest_cohort_id);
    for cohort_id in [
        first.digest_cohort_id.unwrap(),
        second.digest_cohort_id.unwrap(),
    ] {
        let cohort = get_digest_cohort(&db, cohort_id).unwrap().unwrap();
        assert_eq!(cohort.state, DeliveryState::Queued);
        assert_eq!(cohort.host, "h");
        assert_eq!(cohort.member_count, 1);
    }

    let owner = crate::liveness::Liveness {
        pid: 10,
        start_ticks: 20,
        boot_id: "boot-a".into(),
    };
    let discord_cohort = first.digest_cohort_id.unwrap();
    let claim = db
        .claim_digest_cohort(discord_cohort, &owner, 1_000)
        .unwrap()
        .unwrap();
    assert_eq!(
        db.settle_digest_cohort(&claim, Settlement::Delivered { at_ms: 1_100 })
            .unwrap(),
        Some(1)
    );

    db.insert_fixture_run(&RunRow::fixture("R2", "job-b", RunStatus::Failure, 200))
        .unwrap();
    let late_ids = db
        .insert_digest_deliveries("R2", "job-b", "digest", &reporters, 200, &digest, None)
        .unwrap();
    assert_eq!(late_ids.len(), 2);
    let suppressed = db.get_delivery(late_ids[0]).unwrap().unwrap();
    assert_eq!(suppressed.state, DeliveryState::Expired);
    assert!(suppressed.last_error.unwrap().contains("already delivered"));
    assert_eq!(suppressed.digest_cohort_id, Some(discord_cohort));
    assert_eq!(
        get_digest_cohort(&db, discord_cohort)
            .unwrap()
            .unwrap()
            .member_count,
        1,
        "terminal-suppressed membership is real but not accepted"
    );

    let accepted = db.get_delivery(late_ids[1]).unwrap().unwrap();
    assert_eq!(accepted.state, DeliveryState::Queued);
    let smtp_cohort = accepted.digest_cohort_id.unwrap();
    assert_eq!(smtp_cohort, second.digest_cohort_id.unwrap());
    assert_eq!(
        get_digest_cohort(&db, smtp_cohort)
            .unwrap()
            .unwrap()
            .member_count,
        2
    );
}

#[test]
fn bounded_digest_batch_rolls_back_members_staged_before_deadline() {
    let (_d, db) = test_db();
    db.insert_fixture_run(&RunRow::fixture("R1", "job-a", RunStatus::Success, 100))
        .unwrap();
    let digest = DeliveryDigest {
        period: "daily".into(),
        start_ms: 0,
        end_ms: 1_000,
    };
    let second_reporter_requested = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let yielded = std::sync::Arc::clone(&second_reporter_requested);
    let reporters = std::iter::once("discord.main").chain(std::iter::once_with(move || {
        yielded.store(true, std::sync::atomic::Ordering::SeqCst);
        std::thread::sleep(std::time::Duration::from_millis(550));
        "smtp.main"
    }));
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(500);
    let error = db
        .insert_digest_memberships(
            "R1",
            "job-a",
            "digest",
            reporters,
            100,
            1_000,
            &digest,
            &Bound {
                deadline: Some(deadline),
                what: "digest queue",
            },
        )
        .unwrap_err();
    db.conn
        .busy_timeout(std::time::Duration::from_millis(5_000))
        .unwrap();
    assert!(second_reporter_requested.load(std::sync::atomic::Ordering::SeqCst));
    assert!(error.to_string().contains("digest queue deadline exceeded"));
    let memberships: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM deliveries", [], |row| row.get(0))
        .unwrap();
    let cohorts: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM digest_cohorts", [], |row| row.get(0))
        .unwrap();
    assert_eq!(memberships, 0);
    assert_eq!(cohorts, 0);
}

#[test]
fn bounded_digest_batch_leaves_normal_busy_timeout() {
    let (_d, db) = test_db();
    db.insert_fixture_run(&RunRow::fixture("R1", "job-a", RunStatus::Success, 100))
        .unwrap();
    db.conn
        .busy_timeout(std::time::Duration::from_millis(1_234))
        .unwrap();
    let reporters = vec!["discord.main".to_string(), "smtp.main".to_string()];
    db.insert_digest_deliveries(
        "R1",
        "job-a",
        "digest",
        &reporters,
        100,
        &DeliveryDigest {
            period: "daily".into(),
            start_ms: 0,
            end_ms: 1_000,
        },
        Some(std::time::Instant::now() + std::time::Duration::from_secs(1)),
    )
    .unwrap();
    let timeout: i64 = db
        .conn
        .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
        .unwrap();
    assert_eq!(timeout, 5_000);
}

#[test]
fn digest_claim_and_outcomes_are_atomic_across_jobs() {
    let (_d, db) = test_db();
    db.insert_fixture_run(&RunRow::fixture("R1", "job-a", RunStatus::Success, 100))
        .unwrap();
    db.insert_fixture_run(&RunRow::fixture("R2", "job-b", RunStatus::Failure, 200))
        .unwrap();
    let mut other_host = RunRow::fixture("R3", "job-c", RunStatus::Timeout, 300);
    other_host.host = "other-host".into();
    db.insert_fixture_run(&other_host).unwrap();
    let digest = DeliveryDigest {
        period: "daily".into(),
        start_ms: 0,
        end_ms: 1_000,
    };
    let mut ids = Vec::new();
    for (run, job) in [("R1", "job-a"), ("R2", "job-b"), ("R3", "job-c")] {
        ids.push(queue_digest(&db, run, job, "discord.main", 100, 500, &digest).unwrap());
    }
    let owner = crate::liveness::Liveness {
        pid: 10,
        start_ticks: 20,
        boot_id: "boot-a".into(),
    };

    let cohort_id = db
        .get_delivery(ids[0])
        .unwrap()
        .unwrap()
        .digest_cohort_id
        .unwrap();
    assert_eq!(
        db.get_delivery(ids[1]).unwrap().unwrap().digest_cohort_id,
        Some(cohort_id)
    );
    assert_ne!(
        db.get_delivery(ids[2]).unwrap().unwrap().digest_cohort_id,
        Some(cohort_id),
        "recorded host is part of cohort identity"
    );
    let claim = db
        .claim_digest_cohort(cohort_id, &owner, 500)
        .unwrap()
        .unwrap();
    assert_eq!(claim.member_count, 2);
    let aggregate = db.digest_summary(&claim).unwrap();
    assert_eq!(aggregate.total_jobs, 2);
    assert_eq!(aggregate.total_executions, 2);
    assert_eq!(aggregate.statuses.success, 1);
    assert_eq!(aggregate.statuses.failure, 1);

    db.insert_fixture_run(&RunRow::fixture("R4", "job-d", RunStatus::Success, 400))
        .unwrap();
    let late_id = queue_digest(&db, "R4", "job-d", "discord.main", 400, 500, &digest).unwrap();
    assert_eq!(
        db.get_delivery(late_id).unwrap().unwrap().state,
        DeliveryState::Queued
    );
    assert_eq!(
        get_digest_cohort(&db, cohort_id)
            .unwrap()
            .unwrap()
            .member_count,
        3
    );
    assert_eq!(
        db.settle_digest_cohort(
            &claim,
            Settlement::Failed {
                retry_at_ms: 900,
                error: "temporary",
            },
        )
        .unwrap(),
        Some(3)
    );
    let retry = db
        .claim_digest_cohort(cohort_id, &owner, 900)
        .unwrap()
        .unwrap();
    assert_eq!(retry.member_count, 3);
    let aggregate = db.digest_summary(&retry).unwrap();
    assert_eq!(aggregate.total_executions, 3);
    assert_eq!(
        db.settle_digest_cohort(&retry, Settlement::Delivered { at_ms: 1_000 })
            .unwrap(),
        Some(3)
    );

    let other_cohort_id = db
        .get_delivery(ids[2])
        .unwrap()
        .unwrap()
        .digest_cohort_id
        .unwrap();
    let other_claim = db
        .claim_digest_cohort(other_cohort_id, &owner, 900)
        .unwrap()
        .unwrap();
    assert_eq!(other_claim.member_count, 1);
    let mut other_late = RunRow::fixture("R6", "job-f", RunStatus::Success, 450);
    other_late.host = "other-host".into();
    db.insert_fixture_run(&other_late).unwrap();
    let other_late_id =
        queue_digest(&db, "R6", "job-f", "discord.main", 450, 900, &digest).unwrap();
    assert_eq!(
        get_digest_cohort(&db, other_cohort_id)
            .unwrap()
            .unwrap()
            .member_count,
        2
    );
    assert_eq!(
        db.settle_digest_cohort(&other_claim, Settlement::Delivered { at_ms: 1_000 })
            .unwrap(),
        Some(1)
    );
    let other_late = db.get_delivery(other_late_id).unwrap().unwrap();
    assert_eq!(other_late.state, DeliveryState::Expired);
    assert!(
        other_late
            .last_error
            .unwrap()
            .contains("before late membership")
    );

    db.insert_fixture_run(&RunRow::fixture("R5", "job-e", RunStatus::Success, 500))
        .unwrap();
    let suppressed = queue_digest(&db, "R5", "job-e", "discord.main", 500, 500, &digest).unwrap();
    let suppressed = db.get_delivery(suppressed).unwrap().unwrap();
    assert_eq!(suppressed.state, DeliveryState::Expired);
    assert!(suppressed.last_error.unwrap().contains("already delivered"));
    assert_eq!(
        (
            get_digest_cohort(&db, cohort_id).unwrap().unwrap().state,
            get_digest_cohort(&db, cohort_id)
                .unwrap()
                .unwrap()
                .member_count,
        ),
        (DeliveryState::Delivered, 3),
        "terminal-suppressed rows do not inflate the accepted count"
    );
}

#[test]
fn digest_aggregate_reads_are_exact_and_bounded() {
    let (_d, db) = test_db();
    let digest = DeliveryDigest {
        period: "daily".into(),
        start_ms: 0,
        end_ms: 1_000,
    };
    let mut cohort_id = None;
    for job_index in 0..70 {
        let job = format!("job-{job_index:03}");
        for run_index in 0..5 {
            let run_id = format!("R{job_index:03}-{run_index:03}");
            let status = if run_index < 3 {
                RunStatus::Failure
            } else {
                RunStatus::Success
            };
            let start_ms = i64::from(job_index * 10 + run_index);
            db.insert_fixture_run(&RunRow::fixture(&run_id, &job, status, start_ms))
                .unwrap();
            let delivery_id =
                queue_digest(&db, &run_id, &job, "discord.main", 10, 1_000, &digest).unwrap();
            cohort_id = db
                .get_delivery(delivery_id)
                .unwrap()
                .unwrap()
                .digest_cohort_id;
        }
    }
    let owner = crate::liveness::Liveness {
        pid: 10,
        start_ticks: 20,
        boot_id: "boot-a".into(),
    };
    let claim = db
        .claim_digest_cohort(cohort_id.unwrap(), &owner, 1_000)
        .unwrap()
        .unwrap();
    assert_eq!(claim.member_count, 350);
    let aggregate = db.digest_summary(&claim).unwrap();
    assert_eq!(aggregate.total_jobs, 70);
    assert_eq!(aggregate.total_executions, 350);
    assert_eq!(aggregate.problem_executions(), 210);
    assert_eq!(aggregate.success_executions(), 140);
    assert_eq!(aggregate.statuses.failure, 210);
    assert_eq!(aggregate.statuses.success, 140);
    assert_eq!(aggregate.job_summaries.len(), DIGEST_MAX_JOB_SUMMARIES);
    assert_eq!(aggregate.problem_details.len(), DIGEST_MAX_PROBLEM_DETAILS);
    assert_eq!(aggregate.success_details.len(), DIGEST_MAX_SUCCESS_DETAILS);
    assert_eq!(
        aggregate
            .success_details
            .iter()
            .map(|detail| detail.start_ms)
            .collect::<Vec<_>>(),
        vec![694, 693, 684],
    );
    let shown: std::collections::HashSet<&str> = aggregate
        .job_summaries
        .iter()
        .map(|job| job.job_id.as_str())
        .collect();
    assert!(
        aggregate
            .problem_details
            .iter()
            .all(|detail| shown.contains(detail.job_id.as_str()))
    );
    assert_eq!(aggregate.success_details[0].job_id, "job-069");
    assert!(
        aggregate
            .success_details
            .iter()
            .any(|detail| !shown.contains(detail.job_id.as_str()))
    );
}

#[test]
fn digest_problem_details_use_capacity_beyond_job_summary_limit() {
    let (_d, db) = test_db();
    let digest = DeliveryDigest {
        period: "daily".into(),
        start_ms: 0,
        end_ms: 1_000,
    };
    let mut cohort_id = None;
    for index in 0..70 {
        let job_id = format!("job-{index:03}");
        let run_id = format!("R{index:03}");
        db.insert_fixture_run(&RunRow::fixture(
            &run_id,
            &job_id,
            RunStatus::Failure,
            index,
        ))
        .unwrap();
        let delivery_id =
            queue_digest(&db, &run_id, &job_id, "discord.main", 10, 1_000, &digest).unwrap();
        cohort_id = db
            .get_delivery(delivery_id)
            .unwrap()
            .unwrap()
            .digest_cohort_id;
    }
    let owner = crate::liveness::Liveness {
        pid: 10,
        start_ticks: 20,
        boot_id: "boot-a".into(),
    };
    let claim = db
        .claim_digest_cohort(cohort_id.unwrap(), &owner, 1_000)
        .unwrap()
        .unwrap();
    let aggregate = db.digest_summary(&claim).unwrap();
    assert_eq!(aggregate.job_summaries.len(), DIGEST_MAX_JOB_SUMMARIES);
    assert_eq!(aggregate.problem_details.len(), 70);
    assert_eq!(aggregate.problem_details[0].job_id, "job-000");
    assert_eq!(aggregate.problem_details[69].job_id, "job-069");
}

#[test]
fn digest_orphan_requeue_is_owner_scoped_and_idempotent() {
    let (_d, db) = test_db();
    db.insert_fixture_run(&RunRow::fixture("R1", "job-a", RunStatus::Failure, 100))
        .unwrap();
    let delivery_id = queue_digest(
        &db,
        "R1",
        "job-a",
        "discord.main",
        100,
        500,
        &DeliveryDigest {
            period: "daily".into(),
            start_ms: 0,
            end_ms: 500,
        },
    )
    .unwrap();
    let cohort_id = db
        .get_delivery(delivery_id)
        .unwrap()
        .unwrap()
        .digest_cohort_id
        .unwrap();
    let owner = crate::liveness::Liveness {
        pid: 10,
        start_ticks: 20,
        boot_id: "boot-a".into(),
    };
    db.claim_digest_cohort(cohort_id, &owner, 500)
        .unwrap()
        .unwrap();
    assert!(db.sending_deliveries().unwrap().is_empty());
    let sending_cohorts = db.sending_digest_cohorts().unwrap();
    assert_eq!(sending_cohorts.len(), 1);
    let sending = &sending_cohorts[0];
    assert_eq!(db.requeue_orphaned_cohort(sending, 600).unwrap(), Some(1));
    assert_eq!(
        db.requeue_orphaned_cohort(sending, 600).unwrap(),
        None,
        "reconcile may encounter several stale member snapshots"
    );
    let cohort = get_digest_cohort(&db, cohort_id).unwrap().unwrap();
    assert_eq!(cohort.state, DeliveryState::Queued);
    assert_eq!(cohort.next_attempt_ms, Some(600));

    let claim = db
        .claim_digest_cohort(cohort_id, &owner, 600)
        .unwrap()
        .unwrap();
    assert_eq!(
        db.settle_digest_cohort(
            &claim,
            Settlement::Expired {
                reason: "permanent"
            }
        )
        .unwrap(),
        Some(1)
    );
    assert_eq!(
        get_digest_cohort(&db, cohort_id).unwrap().unwrap().state,
        DeliveryState::Expired
    );
}
