//! `uatu init`: write the commented starter config, or hand over to
//! the interactive wizard.

use std::path::PathBuf;

use crate::commands::configure::cmd_configure;
use crate::commands::{CmdResult, write_config_file};
use crate::config;
use crate::util::{out, outln};

#[derive(clap::Args)]
pub struct InitArgs {
    /// Target path (default: $XDG_CONFIG_HOME/uatu/uatu.toml)
    #[arg(long, value_name = "PATH")]
    pub path: Option<PathBuf>,
    /// Print the sample config instead of writing a file
    #[arg(long)]
    pub stdout: bool,
    /// Overwrite an existing file
    #[arg(long)]
    pub force: bool,
    /// Configure interactively instead of writing the commented template
    #[arg(long, conflicts_with_all = ["stdout", "force"])]
    pub interactive: bool,
}

const SAMPLE_CONFIG: &str = r#"# uatu configuration — https://github.com/almeidx/uatu
# Without this file uatu runs local-only: history and capture, no reporters.
# Uncomment and edit what you need.

[global]
# data_dir = "~/.local/state/uatu"
# host_name = "prod-worker-01"        # default: system hostname
# capture_stdout = true
# capture_stderr = true
# capture_mode = "capped"             # "capped" | "full" | "off"
# capture_head_bytes = "64KiB"        # capped mode: head kept on disk
# capture_tail_bytes = "1MiB"         # capped mode: tail kept via ring buffer
# min_free_bytes = "100MB"            # below this free space, capture disables
# kill_grace = "30s"                  # TERM-to-KILL grace for timeouts/interrupts

[retention]
# max_age = "30d"
# max_bytes = "1GB"

[log]
# path = "~/.local/state/uatu/uatu.jsonl"
# max_bytes = "50MB"
# trim = "head"

[redaction]
# Applied before uatu stores or sends anything (never to live cron output).
# literals = ["literal-token-to-hide"]
# regex = ['''password=[^[:space:]]+''']

[notify]
# events = ["success", "failure"]     # immediate alerts: success, failure, recovery, stale, long_run
# reporters = ["discord.default", "smtp.ops"]
# failure_output = true               # include redacted output tails on failure
# digest = "off"                      # aggregate observed executions; off | hourly | daily | weekly | monthly
# One aggregate is sent per eligible reporter, local host, cadence, and UTC window.
# Only reporter-level events filters can exclude digest delivery.
# Contents are observed jobs/executions, not a crontab inventory or missed-run report.

# [reporters.discord.default]
# webhook_url = "https://discord.com/api/webhooks/..."
# max_message_chars = 3500
# events = ["success", "failure", "recovery", "stale", "long_run", "digest"] # include digest here

# [reporters.smtp.ops]
# host = "smtp.example.com"
# port = 587
# tls = "starttls"                    # "starttls" | "smtps" | "none"
# username = "uatu@example.com"
# password = "smtp-password"
# from = "uatu@example.com"
# recipients = ["ops@example.com"]
# events = ["failure", "recovery", "stale"]   # email only wakes people for problems

# [jobs.nightly-backup]
# cwd = "/srv/app"
# env = { RUST_LOG = "info" }
# timeout = "2h"                      # affects execution, not just observability
# expected_duration = "45m"           # one long_run alert when exceeded
# schedule_label = "nightly at 02:00" # display only
# reporters = ["discord.default"]
# events = ["failure", "recovery"]    # immediate-alert quiet profile
# digest = "daily"                    # joins that cadence; off excludes; another cadence is another cohort

# Run `uatu config validate` after every edit.
# Run `uatu notify test` after configuring reporters.
"#;

pub fn cmd_init(args: InitArgs) -> CmdResult {
    if args.interactive {
        return cmd_configure(args.path);
    }
    if args.stdout {
        out!("{SAMPLE_CONFIG}");
        return Ok(0);
    }
    let target = args.path.unwrap_or_else(config::default_config_target);
    if target.exists() && !args.force {
        return Err(format!(
            "{} already exists; pass --force to overwrite",
            target.display()
        ));
    }
    write_config_file(&target, SAMPLE_CONFIG.as_bytes())?;
    outln!("wrote {}", target.display());
    outln!("next: edit it, then run `uatu config validate` and `uatu notify test`");
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sample_config_examples_parse_clean_once_uncommented() {
        // Commented `key = value` lines and table headers are the examples;
        // prose comments stay comments.
        let mut text = String::new();
        for line in SAMPLE_CONFIG.lines() {
            let example = line
                .strip_prefix("# ")
                .filter(|r| r.starts_with('[') || r.split_whitespace().nth(1) == Some("="));
            text.push_str(example.unwrap_or(line));
            text.push('\n');
        }
        let out = config::parse_document(&toml::from_str(&text).unwrap());
        assert!(out.redaction_invalid.is_none());
        assert_eq!(out.warnings, Vec::<String>::new());
        assert_eq!(out.config.discord.len(), 1);
        assert_eq!(out.config.smtp.len(), 1);
        assert!(out.config.jobs.contains_key("nightly-backup"));
    }
}
