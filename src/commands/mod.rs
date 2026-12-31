//! Command implementations, one module per command family, each declaring
//! its own CLI arguments. Shared here: locating and opening config + state,
//! and the write policy for config files.
//!
//! Error policy: `run` warns and degrades (it must never fail the job) and
//! returns the exit code itself; every other command returns `Err(message)`
//! for failures, which `main` prints as `uatu: error: …` with exit code 1.
//! What they print goes through `util::outln!`, so that an unwritable stdout
//! never stops their work and `main` can report it afterwards.

pub mod configure;
pub mod cron;
pub mod flush;
pub mod init;
pub mod inspect;
pub mod notify;
pub mod prune;
pub mod run;
pub mod validate;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::config::{self, Config};
use crate::db::{Db, StateError};
use crate::lock::{self, FlushLock};
use crate::oplog::OpLog;
use crate::redact::Redactor;
use crate::retention::{self, PruneReport};
use crate::state::{self, Paths};
use crate::util::warn;

/// What a command returns: its exit code, or a failure for `main` to report.
pub type CmdResult = Result<i32, String>;

/// Where config and state live, for every command that reads them.
#[derive(clap::Args)]
pub struct StateArgs {
    /// Override config file path
    #[arg(long, value_name = "PATH")]
    pub config: Option<PathBuf>,
    /// Override state directory
    #[arg(long = "data-dir", value_name = "PATH")]
    pub data_dir: Option<PathBuf>,
}

pub struct State {
    pub paths: Paths,
    pub db: Db,
    pub oplog: OpLog,
}

impl State {
    /// `db_budget` bounds the database open (see [`Db::open`]).
    pub fn open(
        cfg: &Config,
        data_dir: Option<&Path>,
        redactor: Arc<Redactor>,
        db_budget: Option<Duration>,
    ) -> Result<State, String> {
        let state_dir = config::resolve_state_dir(data_dir, cfg);
        let paths = state::prepare(&state_dir)
            .map_err(|e| format!("cannot prepare state dir {}: {e}", state_dir.display()))?;
        let oplog = OpLog::new(
            cfg.log_path(&paths.state_dir),
            cfg.log_max_bytes(),
            redactor,
        );
        let db = Db::open(&paths.db, db_budget).map_err(|e| {
            oplog.error("state_unavailable", &e.to_string(), &[]);
            format!("cannot open state database: {e}")
        })?;
        Ok(State { paths, db, oplog })
    }

    /// Wait for the lock that serializes flush and prune. `None`
    /// when another process held it for the whole wait.
    pub fn flush_lock(&self) -> Result<Option<FlushLock>, String> {
        lock::acquire_wait(&self.paths.lock, Duration::from_secs(10))
            .map_err(|e| format!("cannot acquire flush lock: {e}"))
    }

    /// Apply the configured retention, logging what a real pass removed.
    pub fn prune(&self, cfg: &Config, dry_run: bool) -> Result<PruneReport, StateError> {
        let report = retention::prune(
            &self.db,
            &self.paths,
            cfg.retention_max_age(),
            cfg.retention_max_bytes(),
            dry_run,
        )?;
        if !dry_run && !report.is_empty() {
            self.oplog.info("prune_completed", &report.summary(), &[]);
        }
        Ok(report)
    }
}

/// Config + state as inspection and maintenance commands see them.
pub struct Opened {
    pub config: Config,
    pub redactor: Arc<Redactor>,
    pub state: State,
}

impl StateArgs {
    /// Load config (reporting its problems on stderr) and open state. Unlike
    /// `run`, these commands fail when state is unavailable.
    pub fn open(&self) -> Result<Opened, String> {
        self.open_reporting(|problem| warn(problem))
    }

    /// [`Self::open`] without repeating config problems: for a command cron
    /// runs every few minutes, each stderr line would become mail.
    pub fn open_quietly(&self) -> Result<Opened, String> {
        self.open_reporting(|_| {})
    }

    fn open_reporting(&self, report: impl Fn(&str)) -> Result<Opened, String> {
        let loaded = config::load_runtime(self.config.as_deref());
        loaded.warnings.iter().for_each(|w| report(w));
        if let Some(e) = &loaded.invalid {
            report(&format!("{e}; using defaults"));
        }
        // Without a usable redactor these commands still run; their own log
        // lines and stored errors then go unredacted.
        let redactor = Arc::new(loaded.redactor().unwrap_or_else(|e| {
            report(&e);
            Redactor::empty()
        }));
        let state = State::open(
            &loaded.config,
            self.data_dir.as_deref(),
            Arc::clone(&redactor),
            None,
        )?;
        Ok(Opened {
            config: loaded.config,
            redactor,
            state,
        })
    }
}

/// Write a config file, creating its directory if needed. Config holds webhook
/// URLs and SMTP passwords: 0700 directory, 0600 file.
pub fn write_config_file(target: &Path, contents: &[u8]) -> Result<(), String> {
    if let Some(parent) = target.parent() {
        state::mkdir_0700_all(parent)
            .map_err(|e| format!("cannot create {}: {e}", parent.display()))?;
    }
    state::write_0600(target, contents)
        .map_err(|e| format!("cannot write {}: {e}", target.display()))
}
