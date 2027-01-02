//! Uatu: observe cron jobs without replacing cron.
//!
//! Library form of the `uatu` binary. Public are the command entry points
//! (`main.rs`) and the few modules the integration tests drive directly.

pub mod commands;
pub mod db;
pub mod liveness;
pub mod lock;
pub mod util;

mod capture;
mod config;
mod digest;
mod events;
mod identity;
mod message;
mod oplog;
mod prompt;
mod quote;
mod reconcile;
mod redact;
mod report;
mod retention;
mod state;
mod worker;
