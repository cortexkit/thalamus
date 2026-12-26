use super::*;
use crate::runner::store::harness_content::ContentLocator;
use std::{
    io,
    path::{Path, PathBuf},
};

/// What an Antigravity fork's own session id starts with. The session names the fork's
/// requests to routing and to billing; no agent or step journal holds it, and the billing
/// roots file never lists it.
pub const SESSION_PREFIX: &str = "ag-fork-";

/// Whether `session` is an Antigravity fork's own session.
pub fn is_fork_session(session: &str) -> bool {
    session.starts_with(SESSION_PREFIX)
}

/// The provider an Antigravity head's requests go to.
pub const PROVIDER: &str = "google";

/// Where the agent keeps its step databases, below its home.
const CONVERSATIONS: &str = ".gemini/antigravity-cli/conversations";

/// The endings of the names of a fork's files: its base, and its answers as Google sent
/// them. Both start with the fork's id.
pub(super) const FILE_ENDINGS: [&str; 2] = [".base-v1", ".answers-v1"];

/// The private folder of the chat whose step database is `journal`, which holds the
/// agent's home.
pub(super) fn chat_folder(journal: &Path) -> Option<&Path> {
    journal
        .parent()
        .filter(|dir| dir.ends_with(CONVERSATIONS))?
        .ancestors()
        .nth(4)
}

fn file(runner: &Runner, fork: &ForkRecord, ending: &str) -> Result<Option<PathBuf>, crate::Error> {
    let locator = runner.recorded_content_locator(&fork.session_ref)?;
    let Some(ContentLocator::Antigravity { file, .. }) = locator else {
        return Ok(None);
    };
    Ok(chat_folder(&file).map(|folder| folder.join(format!("{}{ending}", fork.fork_id))))
}

/// The file the fork's base is saved in; `None` when the chat's folder isn't known, as
/// after a move to another harness.
pub fn base_path(runner: &Runner, fork: &ForkRecord) -> Result<Option<PathBuf>, crate::Error> {
    file(runner, fork, FILE_ENDINGS[0])
}

/// The file the fork's answers are saved in as Google sent them. The runner's record of an
/// answer holds its text alone.
pub fn answers_path(runner: &Runner, fork: &ForkRecord) -> Result<Option<PathBuf>, crate::Error> {
    file(runner, fork, FILE_ENDINGS[1])
}

/// A retired fork's files go even if Antigravity is switched off on this module start.
pub fn erase_base(runner: &Runner, fork: &ForkRecord) -> bool {
    let mut gone = true;
    for ending in FILE_ENDINGS {
        let removed = match file(runner, fork, ending) {
            // The record of a chat from another computer's backup names that computer's folder.
            Ok(Some(path)) if runner.outside_data(&path) => Ok(()),
            Ok(Some(path)) => std::fs::remove_file(path).map_err(crate::Error::from),
            Ok(None) => Ok(()),
            Err(error) => Err(error),
        };
        if let Err(error) = removed {
            let missing = error
                .downcast_ref::<io::Error>()
                .is_some_and(|error| error.kind() == io::ErrorKind::NotFound);
            if !missing {
                tracing::warn!(target: "runner", fork = %fork.fork_id, %error,
                    "could not erase the Antigravity fork's saved files");
                gone = false;
            }
        }
    }
    gone
}

/// Tell routing what Google's answer to model request `step` of the attempt `flight` said
/// of its account, under the attempt's own admission. Without one, routing chose nothing
/// and is told nothing.
pub fn report_account(
    runner: &Runner,
    flight: &Flight,
    step: u64,
    event: crate::routing::ForkAccountEvent,
) {
    let relay = runner
        .store
        .routing
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    if let (Some(relay), Some(admitted)) = (relay, flight.admitted()) {
        relay.fork_observe(
            &admitted.module,
            &admitted.admission_id,
            &flight.run_id,
            step,
            event,
        );
    }
}
