//! Dropping the in-memory state the runner keeps per session once nothing needs it.
use super::Runner;
use std::collections::BTreeSet;
use std::sync::Arc;

impl Runner {
    /// Drop the per-session entries no one uses of each session the store's list of
    /// sessions to visit no longer names (`listed`): an expired session whose cleanup
    /// finished, above all. Each map would otherwise keep an entry for every session this
    /// process ever touched. Only entries nothing holds go: a session lock or send gate
    /// someone holds or waits for has another reference, and a change signal with a
    /// receiver has a reader; the next use of a dropped entry makes a fresh one. The record
    /// of a run's first accepted `submit_result` (kept so that later ones in the same run
    /// are answered as skipped) is dropped once that run has ended, which is the same rule
    /// the runner applies when it reads the session's newly stored messages
    /// ([`Runner::forget_committed_submissions`]). The message-number check's memory of the
    /// session goes too.
    pub(super) fn forget_unlisted_sessions(&self, listed: &BTreeSet<&String>) {
        let unlisted = |session: &String| !listed.contains(session);
        self.locks
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|session, lock| !unlisted(session) || Arc::strong_count(lock) > 1);
        self.send_gates
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|session, gate| !unlisted(session) || Arc::strong_count(gate) > 1);
        self.store
            .forget_unread_signals(|session| unlisted(session));
        let submitted: BTreeSet<String> = self
            .submitted
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .filter(|(session, _)| unlisted(session))
            .map(|(session, _)| session.clone())
            .collect();
        for session in submitted {
            self.forget_committed_submissions(&session);
        }
        self.message_numbers.forget(|session| unlisted(session));
    }
}

impl super::compaction::numbers::Checks {
    /// Drop what the message-number check remembers of each session `forget` names.
    pub(super) fn forget(&self, forget: impl Fn(&String) -> bool) {
        for sets in [&self.seen, &self.reported] {
            sets.lock()
                .unwrap_or_else(|p| p.into_inner())
                .retain(|session, _| !forget(session));
        }
    }
}
