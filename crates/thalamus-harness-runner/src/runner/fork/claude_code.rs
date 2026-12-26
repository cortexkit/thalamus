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
/// This is where routing's own fork admission will go once routing declares
/// `account_fork_of`: `route.account_for` for the fork's session with `fork_of` naming the
/// head's live admission and `head_turn` marked as on the parent. Until that contract is
/// published, a Claude Code fork is admitted as OpenCode 2 and Pi forks are
/// ([`Runner::fork_admit`]).
pub async fn fork_account(runner: &Runner, flight: &Arc<Flight>) -> Result<(), Refusal> {
    let runner = runner
        .self_ref
        .upgrade()
        .ok_or_else(|| Refusal::transient("the runner is stopping"))?;
    let flight = flight.clone();
    // Let the routing exchange finish even when the ask stops waiting for it. Routing
    // may already have reserved the account and a grant must get its release.
    tokio::spawn(async move {
        let result = runner.fork_admit(&flight).await;
        let stopped = *flight.stop.borrow();
        if let Some(admitted) = stopped.then(|| flight.take_admission()).flatten() {
            runner.fork_release(&admitted.module, &admitted.admission_id, &flight.run_id);
        }
        result
    })
    .await
    .map_err(|_| Refusal::transient("the fork's routing exchange failed"))?
}
