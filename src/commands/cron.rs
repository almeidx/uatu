//! `uatu cron example` (SPEC §3): crontab lines ready to paste.

use std::io::Write;

use crate::commands::CmdResult;
use crate::identity;

#[derive(clap::Args)]
pub struct CronExampleArgs {
    /// Job name to use in the example
    #[arg(long, value_parser = identity::parse_job_name)]
    pub name: Option<String>,
    /// Emit a shell-mode example
    #[arg(long)]
    pub shell: bool,
}

pub fn cmd_cron_example(args: CronExampleArgs) -> CmdResult {
    // Always the absolute resolved binary path: cron's PATH is typically
    // /usr/bin:/bin and a bare `uatu` silently breaks the job (SPEC §3).
    let exe = std::env::current_exe()
        .ok()
        .and_then(|p| p.canonicalize().ok())
        .map(|p| p.display().to_string())
        .unwrap_or_else(|| "/usr/local/bin/uatu".to_string());
    let name = args.name.as_deref().unwrap_or("nightly-backup");
    let job = if args.shell {
        "--shell -- 'cd /srv/app && ./backup.sh >> backup.log 2>&1'"
    } else {
        "-- /usr/local/bin/backup"
    };
    // A closed stdout (`uatu cron example | head -1`) is not an error.
    let _ = writeln!(
        std::io::stdout(),
        "# uatu cron examples — copy into `crontab -e`.
# cron runs with a minimal PATH (usually /usr/bin:/bin): always use absolute
# paths for uatu AND for your command, as these examples do.
0 2 * * * {exe} run --name {name} {job}

# Recommended: retry queued notifications and detect stale runs every 10 minutes.
# Without this line, stale alerts wait until the next uatu command runs.
*/10 * * * * {exe} flush"
    );
    Ok(0)
}
