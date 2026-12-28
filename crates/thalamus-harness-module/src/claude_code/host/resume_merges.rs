//! Which messages of a Claude Code session's requests hold the continuation Claude Code
//! merged when it resumed a turn a restart interrupted
//! ([`crate::claude_code::journal::restart_continuation`]).
//! The gateway takes that continuation out only of a message the host proves merged
//! ([`super::super::gateway::GatewaySessions::resume_merge`]): the same words in a person's
//! message stay.
use super::*;

/// What a session's gateway knows of the messages Claude Code merged a resume continuation
/// into, each named by Claude Code's content hash. Kept in memory: after a module start the
/// session file proves the older merges again.
#[derive(Default)]
pub(super) struct ResumeMerges {
    /// Messages proven merged.
    proven: std::collections::HashSet<String>,
    /// Messages the session file showed hold the words without a merge: a person's.
    refuted: std::collections::HashSet<String>,
    /// Set when a process launched to resume a cut turn starts: the last message of the
    /// first request holding the words is that resume's merge, which the session file
    /// can't show yet. Cleared once that message is taken.
    pub(super) expected: bool,
}

impl ClaudeCodeHost {
    /// Whether the message of `session_ref`'s request hashed `hash` holds a merged resume
    /// continuation; `last` says it is the last message somebody said in the request.
    pub(super) async fn proves_resume_merge(
        &self,
        session_ref: &str,
        hash: &str,
        last: bool,
    ) -> bool {
        let Some(session) = self.by_reference(session_ref) else {
            return false;
        };
        {
            let mut merges = session
                .resume_merges
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if merges.proven.contains(hash) {
                return true;
            }
            if merges.refuted.contains(hash) {
                return false;
            }
            if last && std::mem::take(&mut merges.expected) {
                merges.proven.insert(hash.to_owned());
                return true;
            }
        }
        // A merge from an earlier resume: the session file proves it. Read once for each
        // message holding the words, and the answer kept, so a message is sent the same
        // way in every request. A message the file can't prove holds a person's own words:
        // the current resume's merge was taken above.
        let journal = session.journal.clone().lock_owned().await;
        let proven = match Journal::refreshed(journal).await {
            Ok(journal) => journal.proves_restart_merge(hash),
            Err(error) => {
                tracing::warn!(target: "claude_code", session = %session_ref, %error,
                    "couldn't read the session file to check a resume continuation; sending it");
                return false;
            }
        };
        let mut merges = session
            .resume_merges
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if proven {
            merges.proven.insert(hash.to_owned());
        } else {
            merges.refuted.insert(hash.to_owned());
        }
        proven
    }
}
