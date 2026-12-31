//! Run rows: lifecycle writes from `run`, lookups for inspection, and the
//! queries retention is built on.

use rusqlite::{OptionalExtension, params};

use super::{DELIVERY_RETRY_MAX_AGE_MS, Db, RunEnd, RunStatus, StateError};
use crate::liveness::Liveness;

#[derive(Clone, Debug, Default)]
pub struct CaptureMeta {
    pub path: Option<String>,
    pub bytes_total: u64,
    pub bytes_stored: u64,
    pub bytes_omitted: u64,
    pub reason: Option<String>,
}

impl CaptureMeta {
    fn from_row(row: &rusqlite::Row<'_>, stream: &str) -> rusqlite::Result<CaptureMeta> {
        let bytes = |suffix: &str| -> rusqlite::Result<u64> {
            Ok(row.get::<_, i64>(format!("{stream}_bytes_{suffix}").as_str())? as u64)
        };
        Ok(CaptureMeta {
            path: row.get(format!("{stream}_path").as_str())?,
            bytes_total: bytes("total")?,
            bytes_stored: bytes("stored")?,
            bytes_omitted: bytes("omitted")?,
            reason: row.get(format!("{stream}_reason").as_str())?,
        })
    }
}

#[derive(Clone, Debug)]
pub struct RunRow {
    pub run_id: String,
    pub job_id: String,
    pub job_id_inferred: bool,
    pub inferred_basename: Option<String>,
    pub mode: String,
    pub argv_json: Option<String>,
    pub shell_cmd: Option<String>,
    pub cwd: Option<String>,
    pub env_names_json: Option<String>,
    pub host: String,
    pub schedule_label: Option<String>,
    pub status: RunStatus,
    pub start_ms: i64,
    pub end_ms: Option<i64>,
    pub end_is_detection: bool,
    pub exit_code: Option<i64>,
    pub signal_no: Option<i64>,
    pub timeout_fired: bool,
    pub interrupted_by: Option<String>,
    pub start_error: Option<String>,
    /// Liveness identity of the wrapper that recorded this run.
    pub wrapper: Liveness,
    pub child_pid: Option<i64>,
    pub expected_duration_ms: Option<i64>,
    pub long_run_fired: bool,
    pub detached_children: bool,
    pub stdout: CaptureMeta,
    pub stderr: CaptureMeta,
    pub output_pruned_ms: Option<i64>,
}

impl RunRow {
    /// End minus start. For a stale run the end is only the time its dead
    /// wrapper was noticed.
    pub fn duration_ms(&self) -> Option<i64> {
        self.end_ms.map(|end| (end - self.start_ms).max(0))
    }

    /// Wall time of the child: `None` while active and for stale runs.
    pub fn child_duration_ms(&self) -> Option<u64> {
        self.duration_ms()
            .filter(|_| !self.end_is_detection)
            .map(|d| d as u64)
    }

    pub fn stored_output_bytes(&self) -> u64 {
        self.stdout.bytes_stored + self.stderr.bytes_stored
    }

    /// What the status means for this run, in a few words.
    pub fn status_detail(&self) -> String {
        match self.status {
            RunStatus::Success => "exit code 0".to_string(),
            RunStatus::Failure => match (self.exit_code, self.signal_no) {
                (Some(c), _) => format!("exit code {c}"),
                (None, Some(s)) => format!("killed by signal {s}"),
                _ => "failed".to_string(),
            },
            RunStatus::Timeout => "configured timeout fired (exit code 124)".to_string(),
            RunStatus::StartFailed => format!(
                "could not start: {}",
                self.start_error.as_deref().unwrap_or("unknown error")
            ),
            RunStatus::Stale => {
                "uatu lost track of this run (wrapper died before recording a result)".to_string()
            }
            RunStatus::Active => "still running".to_string(),
        }
    }

    #[cfg(test)]
    pub(crate) fn fixture(run_id: &str, job_id: &str, status: RunStatus, start_ms: i64) -> RunRow {
        RunRow {
            run_id: run_id.into(),
            job_id: job_id.into(),
            job_id_inferred: false,
            inferred_basename: None,
            mode: "direct".into(),
            argv_json: Some("[\"true\"]".into()),
            shell_cmd: None,
            cwd: None,
            env_names_json: None,
            host: "h".into(),
            schedule_label: None,
            status,
            start_ms,
            end_ms: None,
            end_is_detection: false,
            exit_code: None,
            signal_no: None,
            timeout_fired: false,
            interrupted_by: None,
            start_error: None,
            wrapper: Liveness {
                pid: 1,
                start_ticks: 1,
                boot_id: "b".into(),
            },
            child_pid: None,
            expected_duration_ms: None,
            long_run_fired: false,
            detached_children: false,
            stdout: CaptureMeta::default(),
            stderr: CaptureMeta::default(),
            output_pruned_ms: None,
        }
    }

    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RunRow> {
        Ok(RunRow {
            run_id: row.get("run_id")?,
            job_id: row.get("job_id")?,
            job_id_inferred: row.get("job_id_inferred")?,
            inferred_basename: row.get("inferred_basename")?,
            mode: row.get("mode")?,
            argv_json: row.get("argv_json")?,
            shell_cmd: row.get("shell_cmd")?,
            cwd: row.get("cwd")?,
            env_names_json: row.get("env_names_json")?,
            host: row.get("host")?,
            schedule_label: row.get("schedule_label")?,
            status: row.get("status")?,
            start_ms: row.get("start_ms")?,
            end_ms: row.get("end_ms")?,
            end_is_detection: row.get("end_is_detection")?,
            exit_code: row.get("exit_code")?,
            signal_no: row.get("signal_no")?,
            timeout_fired: row.get("timeout_fired")?,
            interrupted_by: row.get("interrupted_by")?,
            start_error: row.get("start_error")?,
            wrapper: Liveness {
                pid: row.get::<_, i64>("wrapper_pid")? as i32,
                start_ticks: row.get::<_, i64>("wrapper_start_ticks")? as u64,
                boot_id: row.get("boot_id")?,
            },
            child_pid: row.get("child_pid")?,
            expected_duration_ms: row.get("expected_duration_ms")?,
            long_run_fired: row.get("long_run_fired")?,
            detached_children: row.get("detached_children")?,
            stdout: CaptureMeta::from_row(row, "stdout")?,
            stderr: CaptureMeta::from_row(row, "stderr")?,
            output_pruned_ms: row.get("output_pruned_ms")?,
        })
    }
}

/// What `run` knows when the run starts. The row begins `active` with no
/// child pid; [`Db::set_child_pid`] and [`Db::finish_run`] supply the rest.
pub struct RunStart<'a> {
    pub run_id: &'a str,
    pub job_id: &'a str,
    pub job_id_inferred: bool,
    pub inferred_basename: Option<&'a str>,
    pub mode: &'a str,
    pub argv_json: Option<&'a str>,
    pub shell_cmd: Option<&'a str>,
    pub cwd: Option<&'a str>,
    pub env_names_json: Option<&'a str>,
    pub host: &'a str,
    pub schedule_label: Option<&'a str>,
    pub start_ms: i64,
    /// Liveness identity of the recording wrapper.
    pub wrapper: &'a Liveness,
    pub expected_duration_ms: Option<i64>,
}

/// What `run` knows once the child is gone (or never started).
pub struct RunOutcome<'a> {
    pub end: RunEnd<'a>,
    pub end_ms: i64,
    pub detached_children: bool,
    pub stdout: &'a CaptureMeta,
    pub stderr: &'a CaptureMeta,
}

impl Db {
    pub fn insert_run(&self, r: &RunStart<'_>) -> Result<(), StateError> {
        self.conn.execute(
            r#"INSERT INTO runs (
run_id, job_id, job_id_inferred, inferred_basename, mode, argv_json, shell_cmd,
cwd, env_names_json, host, schedule_label, status, start_ms,
wrapper_pid, wrapper_start_ticks, boot_id, expected_duration_ms
) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,'active',?12,?13,?14,?15,?16)"#,
            params![
                r.run_id,
                r.job_id,
                r.job_id_inferred,
                r.inferred_basename,
                r.mode,
                r.argv_json,
                r.shell_cmd,
                r.cwd,
                r.env_names_json,
                r.host,
                r.schedule_label,
                r.start_ms,
                i64::from(r.wrapper.pid),
                r.wrapper.start_ticks as i64,
                r.wrapper.boot_id,
                r.expected_duration_ms,
            ],
        )?;
        Ok(())
    }

    /// Record `row`'s start, then force its status: test rows are needed in
    /// states that otherwise only `finish_run` and `mark_stale` produce.
    /// Nothing else of `row` is stored.
    #[cfg(test)]
    pub(crate) fn insert_fixture_run(&self, row: &RunRow) -> Result<(), StateError> {
        self.insert_run(&RunStart {
            run_id: &row.run_id,
            job_id: &row.job_id,
            job_id_inferred: row.job_id_inferred,
            inferred_basename: row.inferred_basename.as_deref(),
            mode: &row.mode,
            argv_json: row.argv_json.as_deref(),
            shell_cmd: row.shell_cmd.as_deref(),
            cwd: row.cwd.as_deref(),
            env_names_json: row.env_names_json.as_deref(),
            host: &row.host,
            schedule_label: row.schedule_label.as_deref(),
            start_ms: row.start_ms,
            wrapper: &row.wrapper,
            expected_duration_ms: row.expected_duration_ms,
        })?;
        self.conn.execute(
            "UPDATE runs SET status=?2 WHERE run_id=?1",
            params![row.run_id, row.status],
        )?;
        Ok(())
    }

    pub fn set_child_pid(&self, run_id: &str, pid: i64) -> Result<(), StateError> {
        self.conn.execute(
            "UPDATE runs SET child_pid=?2 WHERE run_id=?1",
            params![run_id, pid],
        )?;
        Ok(())
    }

    pub fn set_long_run_fired(&self, run_id: &str) -> Result<(), StateError> {
        self.conn.execute(
            "UPDATE runs SET long_run_fired=1 WHERE run_id=?1",
            params![run_id],
        )?;
        Ok(())
    }

    /// Record the run's result. That includes a run marked stale by a process
    /// that could not see its wrapper: the result replaces the detection time.
    /// `false` when the row is gone or already holds a result, which is never
    /// overwritten.
    pub fn finish_run(&self, run_id: &str, o: &RunOutcome<'_>) -> Result<bool, StateError> {
        let changed = self.conn.execute(
            r#"UPDATE runs SET
status=?2, end_ms=?3, end_is_detection=0, exit_code=?4, signal_no=?5, timeout_fired=?6,
interrupted_by=?7, start_error=?8, detached_children=?9,
stdout_path=?10, stdout_bytes_total=?11, stdout_bytes_stored=?12, stdout_bytes_omitted=?13, stdout_reason=?14,
stderr_path=?15, stderr_bytes_total=?16, stderr_bytes_stored=?17, stderr_bytes_omitted=?18, stderr_reason=?19
WHERE run_id=?1 AND status IN ('active', 'stale')"#,
            params![
                run_id,
                o.end.status(),
                o.end_ms,
                o.end.exit_code(),
                o.end.signal_no(),
                matches!(o.end, RunEnd::TimedOut { .. }),
                o.end.interrupted_by(),
                o.end.start_error(),
                o.detached_children,
                o.stdout.path,
                o.stdout.bytes_total as i64,
                o.stdout.bytes_stored as i64,
                o.stdout.bytes_omitted as i64,
                o.stdout.reason,
                o.stderr.path,
                o.stderr.bytes_total as i64,
                o.stderr.bytes_stored as i64,
                o.stderr.bytes_omitted as i64,
                o.stderr.reason,
            ],
        )?;
        Ok(changed == 1)
    }

    /// `false` when the run was no longer active: someone else already
    /// recorded its end.
    pub fn mark_stale(&self, run_id: &str, now: i64) -> Result<bool, StateError> {
        let changed = self.conn.execute(
            "UPDATE runs SET status='stale', end_ms=?2, end_is_detection=1 WHERE run_id=?1 AND status='active'",
            params![run_id, now],
        )?;
        Ok(changed == 1)
    }

    pub fn get_run(&self, run_id: &str) -> Result<Option<RunRow>, StateError> {
        Ok(self
            .conn
            .query_row(
                "SELECT * FROM runs WHERE run_id=?1",
                params![run_id],
                RunRow::from_row,
            )
            .optional()?)
    }

    /// Resolve a run id or unique prefix (≥4 chars) for `show`.
    /// `Err` carries the candidates: none, or the ambiguous matches.
    pub fn resolve_run_prefix(
        &self,
        prefix: &str,
    ) -> Result<Result<String, Vec<String>>, StateError> {
        let upper = prefix.to_ascii_uppercase();
        let mut stmt = self.conn.prepare(
            "SELECT run_id FROM runs WHERE run_id LIKE ?1 || '%' ORDER BY run_id LIMIT 10",
        )?;
        let mut ids: Vec<String> = stmt
            .query_map(params![upper], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(match ids.len() {
            1 => Ok(ids.remove(0)),
            _ => Err(ids),
        })
    }

    /// Newest first.
    pub fn history(
        &self,
        limit: usize,
        job: Option<&str>,
        status: Option<RunStatus>,
    ) -> Result<Vec<RunRow>, StateError> {
        let mut sql = String::from("SELECT * FROM runs WHERE 1=1");
        let mut args: Vec<&dyn rusqlite::types::ToSql> = Vec::new();
        if let Some(job) = &job {
            sql.push_str(" AND job_id = ?");
            args.push(job);
        }
        if let Some(status) = &status {
            sql.push_str(" AND status = ?");
            args.push(status);
        }
        let limit = limit as i64;
        sql.push_str(" ORDER BY start_ms DESC, run_id DESC LIMIT ?");
        args.push(&limit);
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(args.as_slice(), RunRow::from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Oldest first.
    pub fn runs_with_status(&self, status: RunStatus) -> Result<Vec<RunRow>, StateError> {
        let mut stmt = self
            .conn
            .prepare("SELECT * FROM runs WHERE status=?1 ORDER BY start_ms ASC")?;
        let rows = stmt
            .query_map(params![status], RunRow::from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Most recent prior terminal status for recovery derivation:
    /// ordered by start time, terminal = not `active`.
    pub fn last_terminal_status_before(
        &self,
        job_id: &str,
        before_start_ms: i64,
        exclude_run_id: &str,
    ) -> Result<Option<RunStatus>, StateError> {
        Ok(self
            .conn
            .query_row(
                r#"SELECT status FROM runs
WHERE job_id=?1 AND run_id != ?2 AND status != 'active' AND start_ms <= ?3
ORDER BY start_ms DESC, run_id DESC LIMIT 1"#,
                params![job_id, exclude_run_id, before_start_ms],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// Identity-fragmentation hint: basenames with more than
    /// `threshold` distinct inferred ids among runs started at or after
    /// `since_ms`.
    pub fn fragmentation_hints(
        &self,
        since_ms: i64,
        threshold: i64,
    ) -> Result<Vec<(String, i64)>, StateError> {
        let mut stmt = self.conn.prepare(
            r#"SELECT inferred_basename, COUNT(DISTINCT job_id) AS c FROM runs
WHERE job_id_inferred=1 AND inferred_basename IS NOT NULL AND start_ms >= ?1
GROUP BY inferred_basename HAVING c > ?2 ORDER BY c DESC"#,
        )?;
        let rows = stmt
            .query_map(params![since_ms, threshold], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Terminal runs started before `cutoff_ms` whose row (and output, and
    /// deliveries) may age out entirely, oldest first. Queued/sending
    /// delivery membership protects metadata until seven days after the
    /// event (or digest window end), so a 31-day monthly digest is not
    /// destroyed by the default 30-day run-retention pass.
    pub fn runs_older_than(&self, cutoff_ms: i64, now_ms: i64) -> Result<Vec<RunRow>, StateError> {
        let expiry_cutoff_ms = now_ms.saturating_sub(DELIVERY_RETRY_MAX_AGE_MS);
        let mut stmt = self.conn.prepare(
            r#"SELECT r.* FROM runs AS r
WHERE r.status != 'active' AND r.start_ms < ?1
  AND NOT EXISTS (
    SELECT 1 FROM deliveries AS d
    WHERE d.run_id=r.run_id AND d.state IN ('queued', 'sending')
      AND COALESCE(d.digest_end_ms, d.created_ms) >= ?2
  )
ORDER BY r.start_ms ASC"#,
        )?;
        let rows = stmt
            .query_map(params![cutoff_ms, expiry_cutoff_ms], RunRow::from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Delete a run together with its delivery rows.
    pub fn delete_run(&self, run_id: &str) -> Result<(), StateError> {
        let tx = self.conn.unchecked_transaction()?;
        tx.execute("DELETE FROM deliveries WHERE run_id=?1", params![run_id])?;
        tx.execute("DELETE FROM runs WHERE run_id=?1", params![run_id])?;
        tx.commit()?;
        Ok(())
    }

    /// Oldest-first candidates for byte-cap output pruning: terminal runs that
    /// still have stored output.
    pub fn output_prune_candidates(&self) -> Result<Vec<RunRow>, StateError> {
        let mut stmt = self.conn.prepare(
            r#"SELECT * FROM runs WHERE status != 'active' AND output_pruned_ms IS NULL
AND (stdout_bytes_stored > 0 OR stderr_bytes_stored > 0)
ORDER BY start_ms ASC"#,
        )?;
        let rows = stmt
            .query_map([], RunRow::from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn total_stored_output_bytes(&self) -> Result<u64, StateError> {
        let n: i64 = self.conn.query_row(
            r#"SELECT COALESCE(SUM(stdout_bytes_stored + stderr_bytes_stored), 0)
FROM runs WHERE output_pruned_ms IS NULL AND status != 'active'"#,
            [],
            |r| r.get(0),
        )?;
        Ok(super::nonnegative_u64(n))
    }

    pub fn mark_output_pruned(&self, run_id: &str, now: i64) -> Result<(), StateError> {
        self.conn.execute(
            "UPDATE runs SET output_pruned_ms=?2 WHERE run_id=?1",
            params![run_id, now],
        )?;
        Ok(())
    }
}
