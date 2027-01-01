//! `uatu` CLI: the command tree. Each command declares its own
//! arguments next to its implementation in `uatu::commands`. Usage errors
//! exit 2 (clap convention) before any child is started.

use std::process::ExitCode;

use clap::{Parser, Subcommand};

use uatu::commands::CmdResult;
use uatu::commands::configure::{WizardArgs, cmd_configure};
use uatu::commands::cron::{CronExampleArgs, cmd_cron_example};
use uatu::commands::flush::{FlushArgs, cmd_flush};
use uatu::commands::init::{InitArgs, cmd_init};
use uatu::commands::inspect::{
    HistoryArgs, ShowArgs, StatusArgs, cmd_history, cmd_show, cmd_status,
};
use uatu::commands::notify::{NotifyTestArgs, cmd_notify_test};
use uatu::commands::prune::{PruneArgs, cmd_prune};
use uatu::commands::run::{RunArgs, cmd_run};
use uatu::commands::validate::{ValidateArgs, cmd_validate};
use uatu::util::{finish_stdout, note_stdout};

#[derive(Parser)]
#[command(
    name = "uatu",
    version,
    about = "Observe cron jobs without replacing cron",
    long_about = "Uatu wraps cron commands: output streams through unchanged, the exit code is\n\
                  preserved, and runs are recorded locally with optional Discord/SMTP alerts.\n\
                  Wrapping a job must never make it behave differently than the bare cron line."
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run a command under observation (use inside crontab)
    Run(RunArgs),
    /// Retry queued notifications, reconcile stale runs, prune
    Flush(FlushArgs),
    /// Show recent runs
    History(HistoryArgs),
    /// Show one run in detail (accepts a unique run-id prefix, ≥4 chars)
    Show(ShowArgs),
    /// Show active and stale runs
    Status(StatusArgs),
    /// Apply retention to captured output and run metadata
    Prune(PruneArgs),
    /// Generate a starter config file
    Init(InitArgs),
    /// Config tools
    Config {
        #[command(subcommand)]
        cmd: ConfigCmd,
    },
    /// Crontab helpers
    Cron {
        #[command(subcommand)]
        cmd: CronCmd,
    },
    /// Notification tools
    Notify {
        #[command(subcommand)]
        cmd: NotifyCmd,
    },
}

#[derive(Subcommand)]
enum ConfigCmd {
    /// Parse and validate the config file (strict: unknown keys are errors)
    Validate(ValidateArgs),
    /// Build or update the config file interactively
    Wizard(WizardArgs),
}

#[derive(Subcommand)]
enum CronCmd {
    /// Print example crontab lines (with absolute paths)
    Example(CronExampleArgs),
}

#[derive(Subcommand)]
enum NotifyCmd {
    /// Send a test notification through the real delivery path
    Test(NotifyTestArgs),
}

fn main() -> ExitCode {
    uatu::util::survive_file_size_limit();
    let result = match Cli::try_parse() {
        Ok(cli) => dispatch(cli.cmd),
        Err(usage) if usage.use_stderr() => usage.exit(),
        // Help or version text: `exit` would ignore that it cannot be written.
        Err(text) => {
            note_stdout(text.print());
            Ok(0)
        }
    };
    let code = result
        .and_then(|code| finish_stdout().map(|()| code))
        .unwrap_or_else(|e| {
            uatu::util::error(e);
            1
        });
    ExitCode::from(code.clamp(0, 255) as u8)
}

fn dispatch(cmd: Cmd) -> CmdResult {
    match cmd {
        Cmd::Run(args) => {
            uatu::util::limit_stderr_waits();
            Ok(cmd_run(args))
        }
        Cmd::Flush(args) => cmd_flush(args),
        Cmd::History(args) => cmd_history(args),
        Cmd::Show(args) => cmd_show(args),
        Cmd::Status(args) => cmd_status(args),
        Cmd::Prune(args) => cmd_prune(args),
        Cmd::Init(args) => cmd_init(args),
        Cmd::Config {
            cmd: ConfigCmd::Validate(args),
        } => cmd_validate(args),
        Cmd::Config {
            cmd: ConfigCmd::Wizard(args),
        } => cmd_configure(args.config),
        Cmd::Cron {
            cmd: CronCmd::Example(args),
        } => cmd_cron_example(args),
        Cmd::Notify {
            cmd: NotifyCmd::Test(args),
        } => cmd_notify_test(args),
    }
}
