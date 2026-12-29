//! The first view of a session moved onto this runner from another host.
//!
//! A compaction provider moves a session's history in offline (Magic Context's
//! `move-in`) and answers with the session's first view and a tag floor:
//! `{"view": <View>, "tag_checkpoint": N}`. The session's first model
//! request must already render with that view, or it would send the whole moved history
//! to the model. So `ck-thalamus-harness install-moved-view --data <module data folder>
//! --session <id> --from <file>` puts the answer in the module's `moved-views` folder,
//! and the runner installs it before the session's next step: checked as
//! `session.apply_view` checks a view, then applied (`Runner::install_moved_view`). It
//! works whether the module is running or stopped, and writes nothing but that file.

use std::ffi::OsString;

pub const SUBCOMMAND: &str = "install-moved-view";

#[cfg(test)]
pub(crate) use thalamus_harness_runner::moved_view::put_with;
pub(crate) use thalamus_harness_runner::moved_view::{check, put};
pub use thalamus_harness_runner::moved_view::{folder, remove, waiting, Waiting};

/// Run the subcommand; answers the process exit code.
pub fn run(args: Vec<OsString>) -> i32 {
    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            cortexkit_cli_output::outln!("{usage}");
            return 0;
        }
    }
    let result = crate::cli::parse_move_install(args, SUBCOMMAND, "<file>").and_then(|args| {
        let bytes = std::fs::read(&args.from)
            .map_err(|error| format!("reading {}: {error}", args.from.display()))?;
        let waiting = check(&bytes)?;
        let path = put(&folder(&args.data), &args.session, &bytes)?;
        Ok((path, waiting))
    });
    match result {
        Ok((path, waiting)) => {
            cortexkit_cli_output::outln!(
                "{} waits in {}; it is installed before the session's next step",
                serde_json::json!({"version": waiting.view.version, "tag_checkpoint": waiting.tag_checkpoint}),
                path.display()
            );
            0
        }
        Err(error) => {
            cortexkit_cli_output::errln!("install-moved-view: {error}");
            2
        }
    }
}

#[cfg(test)]
mod tests;
