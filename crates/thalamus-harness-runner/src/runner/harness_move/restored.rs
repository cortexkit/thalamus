//! End a switch that the coordinator no longer knows after restoring its backup.

use super::{calls, state, unavailable, waiting, waiting::Waiting, Refusal, Runner};
use crate::agent_data::{cuts, fences};
use crate::agent_streams::bring_back;
use crate::runner::{
    from_backup,
    store::{closed_parts, sealed_moves},
    Binding, SessionRecord,
};
use rusqlite::{Connection, Transaction};
use serde_json::{json, Value};

/// The last write of a source abort also consumes any restore eligibility and keeps
/// the reply. A stop after commit must not let a retry lift a different hold.
pub(super) struct Finish<'a> {
    pub found: Option<&'a sealed_moves::SealedMove>,
    pub reply: Option<(&'a calls::Asked, &'static str)>,
}

pub(super) fn finish(
    finish: Option<&Finish<'_>>,
    runner: &Runner,
    tx: &Transaction<'_>,
    reference: &str,
) -> rusqlite::Result<bool> {
    let Some(finish) = finish else {
        return Ok(false);
    };
    if let Some(found) = finish.found {
        runner.remove_package_files(&found.cut).map_err(|why| {
            rusqlite::Error::ToSqlConversionFailure(why.message.to_string().into())
        })?;
        sealed_moves::forget(tx, &found.cut)?;
    }
    let mut returning = false;
    if from_backup::listed(tx, reference)? {
        if let Some(record) = runner
            .store
            .reading(tx, reference)
            .session::<SessionRecord>()?
        {
            returning = bring_back::list_after_thaw(tx, reference, &record)?;
        }
        from_backup::forget(tx, reference)?;
    }
    if let Some((asked, lifted)) = finish.reply {
        asked.answered(tx, &json!({"lifted": lifted}), runner.now())?;
    }
    Ok(returning)
}

pub(super) fn durably_busy(tx: &Transaction<'_>, reference: &str) -> rusqlite::Result<bool> {
    let beside = Waiting::MayStay.beside(tx, reference)?;
    Ok(
        crate::runner::agent_data::durable_reason_beside(tx, reference, &beside)?
            .0
            .is_some(),
    )
}

impl Runner {
    pub(super) fn open_after_abort(&self, reference: &str, cut: &str, returning: bool) {
        if returning {
            self.begin_returning(reference);
        }
        self.store.cuts.gate.thaw(cut, [reference]);
        self.store.cuts.gate.lift_hold(cut, reference);
        if returning {
            self.ask_for_returning(reference);
        } else {
            // A start passes over a chat that left, so since then no host has had this one.
            self.recover_again(reference);
        }
    }

    pub(super) async fn abort_restored_move(
        &self,
        binding: &Binding,
        reference: &str,
        move_id: &str,
        asked: &calls::Asked,
    ) -> Result<Value, Refusal> {
        // Include all started successors before taking gates, then check the chain again
        // under the writer. It could have grown while waiting for one of the gates.
        let newer = self
            .store
            .read(reference, |tx| successors(tx.tx, reference))?;
        let _gates = self
            .move_receive_gates(std::iter::once(reference).chain(newer.iter().map(String::as_str)))
            .await;
        if self
            .session(reference)?
            .is_some_and(|session| !session.owner.admits(binding))
        {
            return Err(calls::not_permitted());
        }
        if let Some(answer) = self.replay(asked)? {
            return Ok(answer);
        }
        let held = self.store.read(reference, |tx| {
            let found = sealed_moves::at_source(tx.tx, reference)?;
            let cut = match &found {
                Some(found) => found.cut.clone(),
                None if state::committed_source(tx.tx, reference)?.is_none() => {
                    let Some(cut) = state::hold_at_source(tx.tx, reference)? else {
                        return Ok(None);
                    };
                    cut
                }
                None => return Ok(None),
            };
            if !from_backup::unchanged(tx.tx, reference)?
                || self
                    .freeze_blocker(tx.tx, reference, Some(&cut), Waiting::MayStay)?
                    .is_some()
            {
                return Ok(None);
            }
            Ok(Some(found))
        })?;
        let Some(found) = held else {
            return self.conclude(asked, Ok(json!({})));
        };
        if let Some(left) = found.as_ref().filter(|found| found.left) {
            if self
                .reopen_left(left, asked, Some((move_id, &newer)))
                .await?
            {
                return Ok(json!({"lifted": "left"}));
            }
        } else {
            let finish = Finish {
                found: found.as_ref(),
                reply: Some((asked, "frozen")),
            };
            let answer = self
                .abort_translation_held(reference, false, Some(&finish))
                .await?;
            if answer["aborted"] == true {
                return Ok(json!({"lifted": "frozen"}));
            }
        }
        self.conclude(asked, Ok(json!({})))
    }

    /// Reopen a source that was already left in the restored store. After undoing a
    /// local switch the active session starts a new part, leaving the shared one intact.
    pub(super) async fn reopen_left(
        &self,
        found: &sealed_moves::SealedMove,
        asked: &calls::Asked,
        local: Option<(&str, &[String])>,
    ) -> Result<bool, Refusal> {
        let reference = &found.source;
        let gate = &self.store.cuts.gate;
        let foreign = found
            .frozen
            .as_ref()
            .is_some_and(sealed_moves::Frozen::exported_elsewhere);
        let newer = if foreign {
            &[][..]
        } else if let Some((_, newer)) = local {
            if newer.is_empty() {
                return Ok(false);
            }
            newer
        } else {
            return Ok(false);
        };
        let _guard = self.lock(reference).await;
        let now = self.now();
        let answer = self
            .store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                if sealed_moves::at_source(tx, reference)?.as_ref() != Some(found)
                    || !from_backup::unchanged(tx, reference)?
                    || self
                        .freeze_blocker(tx, reference, Some(&found.cut), Waiting::MayStay)?
                        .is_some()
                    || successors(tx, reference)? != newer
                {
                    return Ok(None);
                }
                let mut reservations = Vec::new();
                let mut abandoned = Vec::new();
                for next in newer {
                    let record = self
                        .store
                        .reading(tx, next)
                        .session::<SessionRecord>()?
                        .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
                    let existing = sealed_moves::at_source(tx, next)?;
                    let legacy_hold = state::hold_at_source(tx, next)?;
                    let held = existing
                        .as_ref()
                        .map(|moved| moved.cut.as_str())
                        .or(legacy_hold.as_deref());
                    if durably_busy(tx, next)? {
                        return Ok(None);
                    }
                    let cut = held
                        .map_or_else(|| uuid::Uuid::new_v4().simple().to_string(), str::to_owned);
                    let Ok(reservation) = gate.reserve_for_left(&cut, &[next]) else {
                        return Ok(None);
                    };
                    reservations.push(reservation);
                    abandoned.push((next, record, cut, existing));
                }
                fences::remove(tx, &found.cut)?;
                if let Some((move_id, _)) = local.filter(|_| !foreign) {
                    let earlier = found
                        .frozen
                        .as_ref()
                        .and_then(|frozen| frozen.sealed.as_ref())
                        .map_or(&[][..], |sealed| sealed.parts.as_slice());
                    closed_parts::start_after_restore(
                        &self.store.reading(tx, reference),
                        earlier,
                        now,
                    )?;
                    for (next, record, cut, existing) in abandoned {
                        if existing.is_none() {
                            sealed_moves::begin(tx, &cut, move_id, next)?;
                        }
                        fences::remove(tx, &cut)?;
                        if let Some(closed) = self.store.reading(tx, next).closed_session()? {
                            let last = closed
                                .part
                                .through()
                                .map_or(closed.first - 1, |end| end.ordinal);
                            closed_parts::leave(tx, next, last)?;
                        }
                        waiting::end(tx, next, now)?;
                        bring_back::forget(tx, next)?;
                        sealed_moves::mark_left(tx, &cut, now)?;
                        let native = record
                            .launch
                            .native_id
                            .as_ref()
                            .map_or("", |id| id.0.as_str());
                        cuts::begin(
                            tx,
                            &cut,
                            &super::source_refs(next, &record.harness)?,
                            std::iter::once((next.as_str(), record.session.as_str(), native)),
                        )?;
                    }
                } else {
                    closed_parts::reopen(tx, reference)?;
                }
                tx.execute("DELETE FROM runner_move_cut WHERE cut_id=?1", [&found.cut])?;
                let finish_source = Finish {
                    found: Some(found),
                    reply: Some((asked, "left")),
                };
                let returning = finish(Some(&finish_source), self, tx, reference)?;
                Ok(Some((reservations, returning)))
            })
            .map_err(unavailable)?;
        let Some((reservations, returning)) = answer else {
            return Ok(false);
        };
        for reservation in reservations {
            reservation.committed();
        }
        self.open_after_abort(reference, &found.cut, returning);
        for next in newer {
            gate.returned(next);
            crate::native_tools::retire_late_session(&self.ledger, next);
            self.stop_left(next);
        }
        self.wake.notify_one();
        Ok(true)
    }
}

fn successors(conn: &Connection, reference: &str) -> rusqlite::Result<Vec<String>> {
    let mut newer = Vec::new();
    let mut current = reference;
    while let Some((intent, _)) = state::committed_source(conn, current)? {
        if intent.destination == reference || newer.contains(&intent.destination) {
            return Err(rusqlite::Error::InvalidQuery);
        }
        newer.push(intent.destination);
        current = newer.last().expect("just pushed the destination");
    }
    Ok(newer)
}
