use super::*;
use crate::runner::store::claude_paths::session_folder;
use crate::runner::store::harness_content::ContentLocator;
use std::{io, path::PathBuf};

/// What a Claude Code fork's own session id starts with. The session names the fork's
/// request to routing and to billing; no Claude Code process or session file holds it, and
/// the billing roots file never lists it.
pub const SESSION_PREFIX: &str = "cc-fork-";

/// Whether `session` is a Claude Code fork's own session.
pub fn is_fork_session(session: &str) -> bool {
    session.starts_with(SESSION_PREFIX)
}

/// The provider a Claude Code head's requests go to.
pub const PROVIDER: &str = "anthropic";

pub fn base_path(runner: &Runner, fork: &ForkRecord) -> Result<Option<PathBuf>, crate::Error> {
    let locator = runner.recorded_content_locator(&fork.session_ref)?;
    let Some(ContentLocator::ClaudeCode { file, .. }) = locator else {
        return Ok(None);
    };
    Ok(session_folder(&file).map(|folder| folder.join(format!("{}.base-v1", fork.fork_id))))
}

/// A retired fork's base goes even if Claude Code isn't configured on this module start.
pub fn erase_base(runner: &Runner, fork: &ForkRecord) -> bool {
    match base_path(runner, fork) {
        // The record of a chat from another computer's backup names that computer's folder.
        Ok(Some(path)) if runner.outside_data(&path) => true,
        Ok(Some(path)) => match std::fs::remove_file(path) {
            Ok(()) => true,
            Err(error) if error.kind() == io::ErrorKind::NotFound => true,
            Err(error) => {
                tracing::warn!(target: "runner", fork = %fork.fork_id, %error,
                    "could not erase the Claude Code fork's saved base");
                false
            }
        },
        Ok(None) => true,
        Err(error) => {
            tracing::warn!(target: "runner", fork = %fork.fork_id, %error,
                "could not locate the Claude Code fork's saved base to erase it");
            false
        }
    }
}

/// The fork attempt's account: routing must admit the head's account frozen at the fork's
/// preparation, or the attempt is refused before any request.
///
pub async fn fork_account(runner: &Runner, flight: &Arc<Flight>) -> Result<(), Refusal> {
    runner.fork_admit_live(flight).await
}
