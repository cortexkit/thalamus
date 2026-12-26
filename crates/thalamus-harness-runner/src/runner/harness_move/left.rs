//! What a move with sealed parts leaves behind: the source session, which nothing uses again,
//! and the part, which the destination goes on writing.
//!
//! The source is left in the transaction that starts the destination. Its messages before the
//! border live on in the part, so neither the session nor the part can be deleted alone:
//! `sealed_history.release_part` deletes the part with every session whose messages it holds.

use super::{border, calls, foreign, state, unavailable, waiting, Intent, Refusal, Runner};
use crate::agent_data::{cuts, parts};
use crate::runner::{
    store::{closed_parts, sealed_moves},
    SessionRecord,
};
use cortexkit_role_llm_runner::{
    errors::SealedHistoryRefusal,
    ops,
    sealed::{LeaveRequest, ReleasePartAnswer, ReleasePartRequest},
    session_retention::Released,
};
use rusqlite::{Connection, OptionalExtension, Transaction};
use serde_json::{json, Value};
use subc_protocol::Principal;
use thalamus_harness_archive::{locator_address, HARNESSES};

/// What a session still answers after the chat has left it. `session.release` is decided by
/// the sealed parts instead.
const ANSWERED: &[&str] = &[
    ops::ROLE_DESCRIBE,
    ops::SESSION_SEND_STATUS,
    ops::SEND_STATUS,
    ops::RUN_STATUS,
    ops::RUN_RESULT,
    "session.call_input_receipt",
];

impl Runner {
    /// Refuse `method` on a session that its chat has left. Every way to a session's
    /// operations asks here first, before a host is started or a lock is taken. Only a frozen
    /// session can have been left, so any other pays one look into memory.
    pub(in crate::runner) fn check_left(
        &self,
        reference: &str,
        method: &str,
    ) -> Result<(), Refusal> {
        if ANSWERED.contains(&method) || self.store.cuts.gate.check(reference).is_ok() {
            return Ok(());
        }
        let (left, sealed) = self.store.read(reference, |tx| {
            Ok((
                sealed_moves::at_source(tx.tx, reference)?.is_some_and(|found| found.left),
                tx.closed_session()?
                    .is_some_and(|closed| closed.part.reference.is_some()),
            ))
        })?;
        match (left, method) {
            (false, _) => Ok(()),
            (true, ops::SESSION_RELEASE) if sealed => Err(calls::refusal(
                SealedHistoryRefusal::sealed_part_in_use(),
                "a sealed part holds messages of this session; release the part instead",
            )),
            (true, ops::SESSION_RELEASE) => Ok(()),
            (true, _) => Err(calls::refusal(
                SealedHistoryRefusal::session_left(),
                "the chat has moved to another session",
            )),
        }
    }

    /// Whether the chat is frozen for a move, or has gone on to another computer or session.
    pub fn is_held(&self, reference: &str) -> bool {
        self.store.cuts.gate.check(reference).is_err()
    }

    /// Whether the chat has moved from `reference` to another session. The runner does nothing
    /// more for such a session: its provider hears nothing, its cache isn't kept warm, and it
    /// seals nothing, because the sealed part belongs to the chat's new session.
    pub fn has_left(&self, reference: &str) -> bool {
        self.store.cuts.gate.check(reference).is_err()
            && self
                .store
                .read(reference, |tx| sealed_moves::at_source(tx.tx, reference))
                .is_ok_and(|found| found.is_some_and(|found| found.left))
    }

    /// End what the harness of the left session `reference` still runs for it. Without this a
    /// Claude Code chat keeps its process until the module stops.
    pub(super) fn stop_left(&self, reference: &str) {
        let Some(runner) = self.self_ref.upgrade() else {
            return;
        };
        let reference = reference.to_owned();
        tokio::spawn(async move {
            let Ok(Some(session)) = runner.session(&reference) else {
                return;
            };
            // Pi's supervisor would start a listed chat again at once.
            if session.harness == crate::runner::host::PI {
                return;
            }
            let (Some(launched), Ok(host)) = (&session.host, runner.host_for(&session)) else {
                return;
            };
            if let Err(error) = host.stop(&session.key, &launched.id).await {
                tracing::warn!(target: "runner", session = %reference, %error,
                    "a session that its chat has left still runs");
            }
        });
    }

    /// Whether the chat left `reference` and nobody asked for its deletion: it is kept however
    /// long nothing happens in it.
    pub(in crate::runner) fn is_left_and_kept(&self, reference: &str) -> bool {
        self.store.cuts.gate.check(reference).is_err()
            && self
                .store
                .read(reference, |tx| {
                    sealed_moves::is_left_and_kept(tx.tx, reference)
                })
                .unwrap_or(true)
    }

    /// `sealed_history.leave` between two harnesses of this runner. The destination's start
    /// already left the source, so this only says whether it did.
    pub(super) fn leave_source(
        &self,
        reference: &str,
        request: &LeaveRequest,
    ) -> Result<Value, Refusal> {
        let left = self
            .store
            .read(reference, |tx| sealed_moves::at_source(tx.tx, reference))?
            .is_some_and(|found| found.left && found.move_id == request.move_id);
        if !left {
            return Err(foreign::still_here());
        }
        Ok(json!({}))
    }

    /// `sealed_history.release_part`: delete a part and every session whose messages it holds.
    /// The sessions are marked for deletion first, so that a stop in between leaves nothing
    /// that no call can delete any more.
    pub(super) async fn release_sealed_part(
        &self,
        caller: &Principal,
        request: &ReleasePartRequest,
        asked: &calls::Asked,
    ) -> Result<Value, Refusal> {
        let answer =
            |released| serde_json::to_value(ReleasePartAnswer::new(released)).map_err(unavailable);
        let files = self
            .closed_files()
            .ok_or_else(|| unavailable("this runner keeps no sealed history"))?;
        if request.part.store != HARNESSES {
            return Err(Refusal::invalid("part.store"));
        }
        let locator = &request.part.locator;
        let part = self.store.read("", |tx| tx.closed_part_at(locator))?;
        let named = part.filter(|part| {
            let reference = part.reference.as_ref();
            reference.is_some_and(|named| named.incarnation == request.part.incarnation)
        });
        let Some(part) = named else {
            return answer(false);
        };
        let name = &part.part;
        let sessions = self.store.read("", |tx| tx.closed_part_sessions(name))?;
        let _gates = self
            .move_receive_gates(sessions.iter().map(String::as_str))
            .await;
        // Read again: a chat can't take up the part once its sessions' gates are held.
        self.check_part_unused(caller, name, locator)?;
        // Nor can a move to or from another computer, once this turn is given.
        let _turn = locator_address(locator)
            .and_then(|address| self.store.cuts.parts.enter(address))
            .ok_or_else(in_use)?;
        for session in &sessions {
            // The copy of a chat that lives on another computer stays: the chat comes back to
            // it. Only its place in the part goes.
            if !self.store.cuts.gate.closed(session) {
                self.release_left(session).await?;
            }
        }
        files.remove(name).await.map_err(unavailable)?;
        let (released, now) = (answer(true)?, self.now());
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                let store = self.store.reading(tx, "");
                for session in store.closed_part_sessions(name)? {
                    let forget = || self.store.reading(tx, &session).drop_closed_part(name);
                    if cuts::is_closed(tx, &session)? {
                        cuts::past_closed_fence(tx, &session, forget)?;
                        continue;
                    }
                    match state::release_cut(tx, &session)? {
                        Some(_) => state::retiring_source(tx, &session, forget)?,
                        None => forget()?,
                    }
                }
                store.drop_closed_part(name)?;
                parts::forget_arrived(tx, Some(&parts::container(locator)), None)?;
                asked.answered(tx, &released, now)
            })
            .map_err(unavailable)?;
        Ok(released)
    }

    /// Refuse to delete part `name`, at `locator`, unless the chat left every session it holds
    /// messages of or moved away with it, `caller` owns them, and no chat reads it.
    fn check_part_unused(
        &self,
        caller: &Principal,
        name: &str,
        locator: &str,
    ) -> Result<(), Refusal> {
        self.store.snapshot("", |tx| {
            let mut used = tx.closed_part_is_earlier(locator)?;
            // A part from another computer can be here before the session that writes it, or
            // without any session of its own.
            if let Some(arrived) = parts::arrived_last(tx.tx, &parts::container(locator))? {
                used |= arrived.awaits_writer;
                let module_id = arrived.header.owner;
                let owner = Principal::Reserved { module_id };
                if !crate::module_identity::same_principal(caller, &owner) {
                    return Ok(Err(calls::not_permitted()));
                }
            }
            for session in tx.closed_part_sessions(name)? {
                let left =
                    sealed_moves::at_source(tx.tx, &session)?.is_some_and(|found| found.left);
                used |= !left && !cuts::is_closed(tx.tx, &session)?;
                let owned = self
                    .store
                    .reading(tx.tx, &session)
                    .session::<SessionRecord>()?
                    .is_none_or(|found| {
                        crate::module_identity::same_principal(caller, &found.owner.principal)
                    });
                if !owned {
                    return Ok(Err(calls::not_permitted()));
                }
            }
            Ok(if used { Err(in_use()) } else { Ok(()) })
        })?
    }

    /// Delete a left session as its owner's release does. What the host can't delete now is
    /// tried again by the runner's own cleanup.
    async fn release_left(&self, reference: &str) -> Result<(), Refusal> {
        let mut guard = Some(self.lock(reference).await);
        let Some(mut session) = self.session(reference)? else {
            return Ok(());
        };
        if session.expired_at.is_some() {
            return Ok(());
        }
        if session.released.is_none() {
            let now = self.now();
            session.released = Some(Released::new(now, now.max(session.last_activity)));
            self.store
                .write_harness_release(reference, |tx| tx.put_session(&session, now))?;
            self.wake.notify_one();
        }
        if self.expiry(reference, &session).is_some() {
            if let Err(error) = self.expire(reference, session, &mut guard).await {
                tracing::warn!(target: "runner", %error, session = reference,
                    "cleanup of a session its chat left will retry");
            }
        }
        Ok(())
    }
}

fn in_use() -> Refusal {
    calls::refusal(
        SealedHistoryRefusal::sealed_part_in_use(),
        "a chat still uses the sealed part",
    )
}

/// Give the staged destination of `intent` its place in the chat's sealed parts: the parts
/// the coordinator named, of which it goes on writing the last. Part of the write that stages
/// it.
pub(super) fn join(
    store: &crate::runner::store::Store,
    tx: &rusqlite::Transaction<'_>,
    intent: &Intent,
) -> rusqlite::Result<()> {
    // With nothing closed the chat is all in its new session, which begins a part as any chat does.
    if intent.border.as_ref().is_some_and(border::is_start) {
        return Ok(());
    }
    if let (Some(from), Some(border)) = (&intent.elsewhere, &intent.border) {
        // The chat's parts so far are other stores' or were closed when it left this one, so
        // its next sealed message begins a part of its own.
        let name = format!("part_{}", uuid::Uuid::new_v4().simple());
        return store.reading(tx, &intent.destination).start_closed_part(
            &name,
            border.ordinal + 1,
            border.tag_checkpoint,
            &from.parts,
            crate::now().0,
        );
    }
    let Some((found, border)) = with_parts(tx, intent)? else {
        return Ok(());
    };
    let missing = || rusqlite::Error::InvalidQuery;
    let given = found
        .frozen
        .and_then(|frozen| frozen.sealed)
        .ok_or_else(missing)?
        .parts;
    let source = store
        .reading(tx, &found.source)
        .closed_session()?
        .ok_or_else(missing)?;
    store.reading(tx, &intent.destination).join_closed_part(
        &source.part.part,
        border.ordinal + 1,
        border.ordinal,
        &source.earlier,
        &given,
    )
}

/// Take back what [`join`] wrote for a destination that never started.
pub(super) fn unjoin(tx: &Connection, intent: &Intent) -> rusqlite::Result<()> {
    let part: Option<String> = tx
        .query_row(
            "DELETE FROM harness_runner_closed_session WHERE session_ref=?1 RETURNING part",
            [&intent.destination],
            |row| row.get(0),
        )
        .optional()?;
    // Only a chat from another module began a part here, and nothing was written to it yet.
    if let Some(part) = part.filter(|_| intent.elsewhere.is_some()) {
        tx.execute(
            "DELETE FROM harness_runner_closed_part WHERE part=?1 AND reference IS NULL",
            [part],
        )?;
    }
    Ok(())
}

/// The destination of `intent` starts: from this transaction on its source is left, and what
/// still waits there is never delivered.
pub(super) fn mark(tx: &Transaction<'_>, intent: &Intent) -> rusqlite::Result<()> {
    let Some((found, border)) = with_parts(tx, intent)? else {
        return Ok(());
    };
    let now = crate::now().0;
    // The move's fence keeps the frozen source's rows as they are, and these are some of them.
    crate::agent_data::fences::remove(tx, &found.cut)?;
    if !border::is_start(border) {
        closed_parts::leave(tx, &found.source, border.ordinal)?;
    }
    waiting::end(tx, &found.source, now)?;
    crate::agent_data::fences::install(tx, &found.cut)?;
    sealed_moves::mark_left(tx, &found.cut, now)
}

/// The recorded move and the border of `intent`, when it leaves messages in sealed parts.
fn with_parts<'a>(
    tx: &Connection,
    intent: &'a Intent,
) -> rusqlite::Result<Option<(sealed_moves::SealedMove, &'a super::Border)>> {
    let Some(border) = &intent.border else {
        return Ok(None);
    };
    Ok(sealed_moves::by_cut(tx, &intent.cut_id())?.map(|found| (found, border)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::HOST_START_EXTENSION;
    use cortexkit_role_llm_runner::errors;

    #[test]
    fn a_left_session_is_never_started_or_written() {
        for method in [
            HOST_START_EXTENSION,
            ops::SESSION_SEND,
            ops::SESSION_READ,
            "session.apply_view",
        ] {
            assert!(!ANSWERED.contains(&method), "{method}");
        }
        assert!(!errors::is_retryable(errors::SESSION_LEFT));
    }
}
