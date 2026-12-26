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
        // First, because it takes the sessions' locks, which go below.
        self.forget_retired_sessions(&unlisted);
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
        self.plan_looks.forget(|session| unlisted(session));
    }

    /// Drop `answered_output_caps` and `pi_move_versions` of each session that is gone for
    /// good. `unlisted` is also true for a session that is moving to another computer, and
    /// that one still needs both, so the stored record decides.
    fn forget_retired_sessions(&self, unlisted: &dyn Fn(&String) -> bool) {
        let caps = self
            .answered_output_caps
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let mut kept: BTreeSet<String> = caps.keys().filter(|s| unlisted(s)).cloned().collect();
        drop(caps);
        let versions = self.pi_move_versions.lock().unwrap();
        kept.extend(versions.keys().filter(|s| unlisted(s)).cloned());
        drop(versions);
        for session in kept {
            // A new chat can begin under the same name, and what is kept is then its own. It is
            // admitted under this lock. A busy one is looked at again at the next visit.
            let Some(_lock) = self.try_lock_quiet(&session) else {
                continue;
            };
            let retired = self
                .session(&session)
                .is_ok_and(|record| record.is_none_or(|record| record.expired_at.is_some()));
            if retired {
                self.answered_output_caps
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(&session);
                self.pi_move_versions.lock().unwrap().remove(&session);
            }
        }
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
