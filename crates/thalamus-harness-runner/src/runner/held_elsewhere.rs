//! A chat that lives on another computer or in an archive, as the runner's callers meet it here.
//!
//! What this computer kept of the chat is out of date from the first message elsewhere, so it
//! answers nobody: every operation on the session is refused as held elsewhere. Only its
//! owner's release is served, which deletes the copy. The name stays held after that, also over
//! a restart, until a move or a restore brings the chat back.
//!
//! There are two such copies. One is closed: the chat was here until a move or an archive took
//! it, and the move's records keep the name held ([`cuts::is_held`]). The other is the record of
//! a restored store that waits for its chat while another computer has it; once it is deleted,
//! its row on the bring-back list keeps the name held.

use super::*;
use crate::agent_data::{
    cuts,
    freeze::Frozen,
    parts,
    receive::{self, staged_by},
};
use cortexkit_role_llm_runner::session_retention::Released;
use rusqlite::Transaction;

/// What is answered on such a session: what doesn't concern it, and its deletion.
const ANSWERED: &[&str] = &[ops::ROLE_DESCRIBE, ops::SESSION_RELEASE];

impl Runner {
    /// Refuse `method` on a chat that lives elsewhere. Every way to a session's operations asks
    /// here, before a host is started or a lock is taken. Any other chat pays one look into
    /// memory.
    pub(in crate::runner) fn check_held_elsewhere(
        &self,
        reference: &str,
        method: &str,
    ) -> Result<(), Refusal> {
        if ANSWERED.contains(&method) {
            return Ok(());
        }
        let Some(held) = self.store.cuts.gate.elsewhere(reference) else {
            return Ok(());
        };
        if matches!(held, Frozen::Returning(_)) {
            self.ask_for_returning(reference);
        }
        Err(held.into())
    }

    /// Refuse to delete the copy of a chat that a move or a restore is bringing back: the
    /// arriving data are checked against the copy until they are in use. The caller holds the
    /// chat's send gate, which an import holds too while it stages them.
    pub(in crate::runner) fn check_not_staged(&self, reference: &str) -> Result<(), Refusal> {
        match self
            .store
            .read(reference, |tx| staged_by(tx.tx, reference))?
        {
            Some(cut) => Err(Frozen::Moving(cut).into()),
            None => Ok(()),
        }
    }

    /// Delete what is left here of a chat that lives elsewhere: its records, what its harness
    /// keeps, and the sealed part that only this copy names. Answers whether nothing is left.
    /// What can't go now goes later: the caller repeats this.
    ///
    /// Work that the record shows as going on isn't waited for, as it is for a chat that lives
    /// here: a restored record can be the copy of a store in the middle of a turn, which ended
    /// on the other computer.
    pub(in crate::runner) async fn erase_held_copy(
        &self,
        reference: &str,
        guard: &mut Option<session_lock::SessionGuard>,
    ) -> Result<bool, Error> {
        let Some(mut session) = self.session(reference).map_err(|why| why.message)? else {
            return Ok(true);
        };
        let started = self
            .store
            .snapshot(reference, |tx| tx.cleanup_started(&session.lineage))?;
        if !started {
            if !self
                .retirement_reader_ready(reference, &session, guard)
                .await?
            {
                return Ok(false);
            }
            // Only the owner's release says that no computer needs the part any more.
            if session.released.is_some() && !self.erase_own_sealed_part(reference).await? {
                return Ok(false);
            }
            // Nobody asks its side questions any more. The watcher removes what each one keeps.
            self.store
                .write_held_elsewhere(reference, |tx| tx.end_forks_for_arrival())?;
            self.forget_display(reference);
            self.forget_host_activity(reference);
            let now = self.now();
            session
                .released
                .get_or_insert_with(|| Released::new(now, now));
            self.retire_with_calls(reference, &mut session, now, &[], true)?;
        }
        self.finish_content_erase(reference, &session, true).await?;
        self.erase_deleted_import(reference).await;
        self.finish_cleanup_with(reference, &session, guard, true)
            .await?;
        // Its records are kept until the harness's copy is gone too.
        self.erase_deleted_import(reference).await;
        self.cleanup_complete(reference, &session.lineage)
    }

    /// Delete the sealed part that the copy goes on writing, unless something else names it: the
    /// chat's earlier session on this computer, say, with whose part
    /// `sealed_history.release_part` deletes it. Answers `false` while a move needs its files.
    async fn erase_own_sealed_part(&self, reference: &str) -> Result<bool, Error> {
        let Some(files) = self.closed_files() else {
            return Ok(true);
        };
        let part = self.store.snapshot(reference, |tx| {
            let Some(closed) = tx.closed_session()? else {
                return Ok(None);
            };
            let ours = tx.closed_part_is_only_ours(&closed.part)?;
            Ok(ours.then_some(closed.part))
        })?;
        let Some(part) = part else {
            return Ok(true);
        };
        let Some(_turn) = self.part_turn(&part.part) else {
            return Ok(false);
        };
        files
            .remove(&part.part)
            .await
            .map_err(|error| error.to_string())?;
        self.store.write_held_elsewhere(reference, |tx| {
            if let Some(sealed) = &part.reference {
                let container = parts::container(&sealed.locator);
                parts::forget_arrived(tx.tx, Some(&container), None)?;
            }
            tx.drop_closed_part(&part.part)
        })?;
        Ok(true)
    }

    /// Write to a side question of `reference`. The questions of a closed copy stay as they are,
    /// as the rest of it does, until the copy is deleted.
    pub(in crate::runner) fn write_fork<T>(
        &self,
        reference: &str,
        write: impl FnOnce(&mut store::Tx<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, Error> {
        let deleted = self.store.cuts.gate.closed(reference)
            && matches!(self.session(reference), Ok(Some(session)) if session.expired_at.is_some());
        if deleted {
            self.store.write_held_elsewhere(reference, write)
        } else {
            self.store.write(reference, write)
        }
    }

    /// The watcher's visit of a chat that lives elsewhere: go on with the deletion of what is
    /// left of it here, also after a restart. `None` for a copy that nobody has deleted.
    pub(in crate::runner) async fn visit_held_copy(&self, reference: &str) -> Option<bool> {
        let deleted = |runner: &Self| match runner.session(reference) {
            Ok(Some(session)) => {
                session.released.is_some()
                    || session.expired_at.is_some()
                    // Its time limit passed while it waited.
                    || (runner.store.cuts.gate.is_deleted_wait(reference)
                        && runner.expiry(reference, &session).is_some())
            }
            _ => false,
        };
        if !deleted(self) {
            return None;
        }
        let _gate = self.send_gate(reference).await;
        let mut guard = Some(self.lock(reference).await);
        // A move may have brought the chat back meanwhile.
        if !self.store.cuts.gate.closed(reference) || !deleted(self) {
            return None;
        }
        let erased = self.erase_held_copy(reference, &mut guard).await;
        Some(erased.unwrap_or_else(|error| {
            tracing::warn!(target: "runner", session = %reference, %error,
                "the copy of a chat that lives elsewhere is still being deleted");
            false
        }))
    }

    /// The restored record `reference` waited for a chat that another computer has, and is
    /// deleted now, or its time is over. The watcher deletes the rest of it.
    pub(crate) fn deleted_elsewhere(&self, reference: &str) {
        self.store.cuts.gate.hold_deleted(reference);
        self.returning_taken(reference);
        self.observation_errors
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(reference);
        self.store.written.mark(reference);
        self.wake.notify_one();
    }

    /// Whether the record that waited here for a chat of another computer was deleted. Nothing
    /// of the chat is here, so nothing may be written to its stream.
    pub(crate) fn is_deleted_wait(&self, reference: &str) -> bool {
        self.store.cuts.gate.is_deleted_wait(reference)
    }

    /// The chat `key` comes back after its copy here was deleted: free its name, and drop the
    /// records that its deletion left, in the write that puts the arriving ones in their place.
    /// Answers the cut that had closed the copy, if a move had.
    pub(crate) fn free_deleted_name<'a>(
        &'a self,
        tx: &'a Transaction<'a>,
        key: &'a str,
        native: &str,
    ) -> rusqlite::Result<Option<String>> {
        debug_assert!(receive::deleted(tx, key)?);
        let cut = cuts::free_name(tx, key)?;
        let runner = self.store.reading(tx, key);
        if runner.session::<SessionRecord>()?.is_some() {
            self.drop_closed_for_rebuild(tx, key)?;
        }
        runner.end_forks_for_arrival()?;
        runner.forget_retirement(native)?;
        Ok(cut)
    }

    /// Drop what is kept in memory of the name that [`Self::free_deleted_name`] freed, once that
    /// is committed. From then on the chat answers here again.
    pub(crate) fn finish_deleted_return(&self, key: &str, cut: Option<&str>) {
        self.finish_return(key, true);
        let gate = &self.store.cuts.gate;
        match cut {
            Some(cut) => gate.thaw(cut, [key]),
            None => gate.end_deleted_wait(key),
        }
    }
}
