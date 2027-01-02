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

use crate::config::{self, Config, LoadOutcome};
use crate::db::{Db, StateError};
use crate::lock::{self, FlushLock};
use crate::oplog::OpLog;
use crate::quote::{one_line, shell_word};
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

/// Config + state for the commands that change state as the config says.
pub struct Opened {
    pub config: Config,
    pub redactor: Arc<Redactor>,
    pub state: State,
}

/// State for the commands that show it.
pub struct Inspected {
    /// `None` when the config file is unusable: state was then located through
    /// the defaults, which say nothing about the user's reporters. No config
    /// file at all is a valid setup, and `Some`.
    pub config: Option<Config>,
    pub state: State,
}

impl StateArgs {
    /// Load config (reporting its problems on stderr) and open state. Unlike
    /// `run`, these commands fail when state is unavailable. They also fail,
    /// before touching any state, when the config file is unusable or its
    /// [global] or [retention] table is invalid: acting on the defaults would
    /// drop alerts and runs that the file says to keep, or work on another
    /// state directory than the one it names.
    pub fn open(&self) -> Result<Opened, String> {
        self.open_reporting(|problem| warn(problem))
    }

    /// [`Self::open`] without repeating config warnings: for a command cron
    /// runs every few minutes, each stderr line would become mail. What
    /// [`Self::open`] refuses is still an error, because nothing is delivered
    /// until it is repaired.
    pub fn open_quietly(&self) -> Result<Opened, String> {
        self.open_reporting(|_| {})
    }

    fn open_reporting(&self, report: impl Fn(&str)) -> Result<Opened, String> {
        let loaded = config::load_runtime(self.config.as_deref());
        let invalid_table = loaded.state_config_invalid.as_ref();
        if let Some(e) = loaded.invalid.as_ref().or(invalid_table) {
            let path = loaded.path.unwrap_or_default();
            return Err(format!(
                "{e}; nothing was done, see `uatu config validate --config={}`",
                shell_word(&path)
            ));
        }
        let (redactor, state) = self.open_state(&loaded, report)?;
        Ok(Opened {
            config: loaded.config,
            redactor,
            state,
        })
    }

    /// Open state to show it, which works under an unusable config too. The
    /// file may then name another state directory than the default one, so
    /// the default is only shown when it is there, and never created.
    pub fn open_to_inspect(&self) -> Result<Inspected, String> {
        let loaded = config::load_runtime(self.config.as_deref());
        if let Some(e) = &loaded.invalid {
            let mut shown = String::new();
            if self.data_dir.is_none() {
                let default = Paths::new(&config::resolve_state_dir(None, &loaded.config));
                let dir = one_line(&default.state_dir);
                if let Ok(false) = default.db.try_exists() {
                    return Err(format!(
                        "{e}; the default state directory {dir} holds no state, \
                         use --data-dir to select the one that the config file names"
                    ));
                }
                shown = format!(", showing {dir} (use --data-dir to select another directory)");
            }
            warn(format_args!(
                "{e}; using defaults{shown}, stale-run detection is skipped"
            ));
        }
        let (_, state) = self.open_state(&loaded, |problem| warn(problem))?;
        Ok(Inspected {
            config: loaded.invalid.is_none().then_some(loaded.config),
            state,
        })
    }

    fn open_state(
        &self,
        loaded: &LoadOutcome,
        report: impl Fn(&str),
    ) -> Result<(Arc<Redactor>, State), String> {
        loaded.warnings.iter().for_each(|w| report(w));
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
        Ok((redactor, state))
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
