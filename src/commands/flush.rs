//! `uatu flush`: reconcile stale runs, requeue orphans, retry due
//! deliveries, prune — all under the advisory flush lock. Under an unusable
//! config or an invalid `[global]` or `[retention]` it fails and leaves state
//! alone.

use crate::commands::{CmdResult, StateArgs};
use crate::report::{self, DeliverCtx, Sender};
use crate::util::{outln, warn};
use crate::{liveness, reconcile};

#[derive(clap::Args)]
pub struct FlushArgs {
    #[command(flatten)]
    pub state: StateArgs,
}

pub fn cmd_flush(args: FlushArgs) -> CmdResult {
    let opened = args.state.open_quietly()?;
    let (cfg, state) = (&opened.config, &opened.state);

    // If somebody else holds the lock for the whole wait, they are doing the
    // work — exit 0 with a notice.
    let Some(_lock) = state.flush_lock()? else {
        outln!("uatu: flush lock is held by another process; assuming it is doing the work");
        return Ok(0);
    };

    if let Err(e) = reconcile::reconcile(&state.db, cfg, &state.oplog) {
        warn(format_args!("reconcile failed: {e}"));
    }
    match Sender::new() {
        Ok(sender) => {
            let ctx = DeliverCtx::new(&state.db, cfg, &state.oplog, &sender, &opened.redactor);
            if let Err(e) = report::deliver_due(&ctx, &liveness::current(), None) {
                warn(format_args!("cannot read queued deliveries: {e}"));
            }
        }
        Err(e) => warn(format_args!("{e}; queued deliveries left for next flush")),
    }
    if let Err(e) = state.prune(cfg, false) {
        warn(format_args!("prune failed: {e}"));
    }
    Ok(0)
}
