//! `ck-thalamus-harness move-sessions`: copy sessions' records from one runner's store
//! into another's, offline.

use std::ffi::OsString;

pub const SUBCOMMAND: &str = "move-sessions";

/// Run the subcommand; answers the process exit code.
pub fn run(_args: Vec<OsString>) -> i32 {
    eprintln!("move-sessions: not built yet");
    2
}
