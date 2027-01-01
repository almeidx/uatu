//! `uatu notify test`: one synchronous send per reporter through
//! the real delivery path, never queued for retry.

use std::path::PathBuf;

use crate::commands::{CmdResult, StateArgs};
use crate::config;
use crate::message::Notification;
use crate::report::{SendOutcome, Sender, per_reporter_budget};
use crate::util::{error, outln, stderr_line, warn};

#[derive(clap::Args)]
pub struct NotifyTestArgs {
    /// Test only this reporter (e.g. discord.default); default: all
    #[arg(long, value_name = "NAME")]
    pub reporter: Option<String>,
    // `--data-dir` is accepted like everywhere else; a test send never
    // touches state.
    #[command(flatten)]
    pub state: StateArgs,
}

pub fn cmd_notify_test(args: NotifyTestArgs) -> CmdResult {
    send_tests(args.state.config, args.reporter.as_deref())
}

/// Send a test notification to `only`, or to every configured reporter.
pub fn send_tests(config: Option<PathBuf>, only: Option<&str>) -> CmdResult {
    let loaded = config::load_runtime(config.as_deref());
    if let Some(e) = loaded.invalid {
        return Err(e);
    }
    loaded.warnings.iter().for_each(warn);
    let cfg = loaded.config;
    let config_path = loaded
        .path
        .map(|p| p.display().to_string())
        .unwrap_or_else(|| "(no config file)".to_string());
    let host = cfg.host_name();

    let configured = cfg.reporter_names();
    let targets = match only {
        Some(name) if cfg.reporter(name).is_some() => vec![name.to_string()],
        Some(name) => {
            error(format_args!("reporter {name:?} is not configured"));
            if configured.is_empty() {
                stderr_line("  (no reporters are configured at all)");
            } else {
                stderr_line(format_args!(
                    "  configured reporters: {}",
                    configured.join(", ")
                ));
            }
            return Ok(1);
        }
        None => configured,
    };
    if targets.is_empty() {
        return Err(format!(
            "no reporters configured (config: {config_path}); nothing to test"
        ));
    }

    let sender = Sender::new()?;
    let mut failed = false;
    for name in &targets {
        let Some(reporter) = cfg.reporter(name) else {
            continue;
        };
        let rendered = Notification::Test {
            reporter: name,
            host: &host,
            config_path: &config_path,
        }
        .render(reporter);
        match sender.send(&rendered, per_reporter_budget()) {
            SendOutcome::Delivered => outln!("{name}: OK"),
            SendOutcome::Failed { error, .. } => {
                outln!("{name}: FAILED — {error}");
                failed = true;
            }
        }
    }
    Ok(i32::from(failed))
}
