//! `uatu prune` (SPEC §3): apply retention now, or preview it with
//! `--dry-run`.

use crate::commands::{CmdResult, StateArgs};
use crate::util::format_bytes;

#[derive(clap::Args)]
pub struct PruneArgs {
    #[command(flatten)]
    pub state: StateArgs,
    /// Report what would be pruned without deleting anything
    #[arg(long = "dry-run")]
    pub dry_run: bool,
}

pub fn cmd_prune(args: PruneArgs) -> CmdResult {
    let opened = args.state.open()?;
    let (cfg, state) = (&opened.config, &opened.state);
    // Prune mutates shared state → flush lock (SPEC §3). Dry-run reads only.
    let _lock = if args.dry_run {
        None
    } else {
        Some(
            state
                .flush_lock()?
                .ok_or("flush lock is held by another process; try again")?,
        )
    };
    let report = state
        .prune(cfg, args.dry_run)
        .map_err(|e| format!("prune failed: {e}"))?;

    let verb = if args.dry_run {
        "would prune"
    } else {
        "pruned"
    };
    println!(
        "{verb}: {} aged runs (rows + output), {} runs' output (byte cap), {} freed",
        report.aged_runs.len(),
        report.output_pruned_runs.len(),
        format_bytes(report.bytes_freed)
    );
    if args.dry_run {
        for id in report.aged_runs.iter().chain(&report.output_pruned_runs) {
            println!("  {id}");
        }
    }
    Ok(0)
}
