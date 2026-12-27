//! Accepted messages that can't start a turn, while their chat moves to another harness.
//!
//! A message whose delivery list has no `idle_start` only rides on a turn that something else
//! starts, and a frozen chat starts none. So in a move made with a `move_id` it doesn't keep
//! the chat from being idle: it stays where it is until the move is aborted, or until the chat
//! leaves the session, which ends it as never delivered (llm-runner §9.29.3).

use super::{Refusal, Translate};
use crate::runner::{
    events::mark_not_delivered,
    promote::runner_holds,
    send::{can_start_run, short},
    send_events,
    store::{sealed_moves, Tx},
    Error, Runner, SendRecord, SendState,
};
use rusqlite::Transaction;
use std::collections::BTreeSet;
use thalamus_harness::ledger::ReceiptState;

/// Why a message that the chat left behind was never delivered. The workspace's version of the
/// contract crate doesn't have this word yet: from version 0.10.60 on,
/// `cortexkit_role_llm_runner::send::REASON_SESSION_MOVED` replaces this constant.
const REASON_SESSION_MOVED: &str = "session_moved";

/// Whether a waiting message that can't start a turn keeps its chat from being idle.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Waiting {
    /// It does, as for every call without a `move_id`.
    Holds,
    /// It stays behind.
    MayStay,
}

impl Waiting {
    /// The rule for `request`. Only an import, which names its move, has a border and works on
    /// a held chat.
    pub(super) fn in_translation(request: &Translate, hold: Option<&str>) -> Self {
        if request.border.is_some() && hold.is_some() {
            Self::MayStay
        } else {
            Self::Holds
        }
    }

    /// The ids of the chat's messages that don't keep it from being idle.
    pub(super) fn beside(
        self,
        tx: &Transaction<'_>,
        reference: &str,
    ) -> rusqlite::Result<BTreeSet<String>> {
        Ok(match self {
            Self::Holds => BTreeSet::new(),
            Self::MayStay => staying(&Tx::detached(tx, reference))?
                .into_iter()
                .map(|send| send.send_id)
                .collect(),
        })
    }
}

/// The session's waiting messages that can't start a turn and that its harness provably never
/// got. Like the check for unsettled work, it reads every history line of the session: a
/// message left on a line that an undo replaced waits for good.
fn staying(tx: &Tx<'_>) -> rusqlite::Result<Vec<SendRecord>> {
    let mut found = Vec::new();
    for send in tx.unsettled_sends::<SendRecord>()? {
        if may_stay(tx, &send)? {
            found.push(send);
        }
    }
    Ok(found)
}

fn may_stay(tx: &Tx<'_>, send: &SendRecord) -> rusqlite::Result<bool> {
    let Some(order) = &send.ordered else {
        return Ok(false);
    };
    // `staged` and `offered` say that the harness's plugin was given the message, and
    // `promoted` and `pi_resume` that the person asked for it now.
    if can_start_run(Some(order))
        || !runner_holds(send)
        || send.prompt.is_none()
        || send.not_delivered.is_some()
        || send.reconcile_deadline_ms.is_some()
        || order.staged
        || order.offered
        || order.promoted
        || order.pi_resume.is_some()
    {
        return Ok(false);
    }
    // A message can have been chosen for an earlier turn that ended before taking it. Each
    // attempt has a delivery of its own, under the same stem, that must be known as not sent.
    let digest = short(&send.send_id);
    let Some(at) = send.delivery_id.rfind(&digest) else {
        return Ok(false);
    };
    Ok(tx
        .deliveries_under(&send.delivery_id[..at + digest.len()])?
        .iter()
        .all(|receipt| matches!(receipt.state, ReceiptState::NotSent { .. })))
}

/// Those of [`staying`] whose sender set a time after which they are worth nothing, such as a
/// note of the time of day. A move to another computer doesn't wait for them, and drops them. One
/// without such a time still holds the chat: its sender counts on it, and nobody carries it over.
fn expiring(tx: &Tx<'_>) -> rusqlite::Result<Vec<SendRecord>> {
    let mut found = staying(tx)?;
    found.retain(|send| {
        let order = send.ordered.as_ref();
        order.is_some_and(|order| order.expires_at_ms.is_some())
    });
    Ok(found)
}

/// The ids of the chat's messages that a move to another computer drops ([`expiring`]).
pub(in crate::runner) fn dropped_by_a_move(tx: &Tx<'_>) -> rusqlite::Result<BTreeSet<String>> {
    let found = expiring(tx)?.into_iter();
    Ok(found.map(|send| send.send_id).collect())
}

/// Drop them, in the transaction that freezes the chat, before its rows are fenced.
pub(in crate::runner) fn drop_for_a_move(
    tx: &Transaction<'_>,
    reference: &str,
    now: u64,
) -> rusqlite::Result<()> {
    let tx = Tx::detached(tx, reference);
    let dropped = expiring(&tx)?;
    end_all(&tx, dropped, now)
}

/// End what still waits in `source`, which its chat leaves in this transaction, and queue the
/// notices to the senders. The caller has lifted the fence that keeps the source's rows.
pub(super) fn end(tx: &Transaction<'_>, source: &str, now: u64) -> rusqlite::Result<()> {
    let tx = Tx::detached(tx, source);
    let left = staying(&tx)?;
    end_all(&tx, left, now)
}

fn end_all(tx: &Tx<'_>, sends: Vec<SendRecord>, now: u64) -> rusqlite::Result<()> {
    let mut ended = Vec::new();
    for mut send in sends {
        let expired = send
            .ordered
            .as_ref()
            .and_then(|order| order.expires_at_ms)
            .is_some_and(|at| now >= at);
        if expired {
            // Nothing could write the frozen session when the message expired.
            send.state = SendState::Expired;
            send.prompt = None;
        } else {
            mark_not_delivered(&mut send, REASON_SESSION_MOVED);
        }
        tx.put_send(&send.send_id, &send)?;
        ended.push(send.send_id);
    }
    send_events::record_all(tx, ended.iter().map(String::as_str))
}

impl Runner {
    /// Whether the chat has answered a move that it is idle. From then on no waiting message
    /// goes to its harness, also not on a turn that the harness starts by itself. Callers hold
    /// the session's lock, under which that answer is given.
    pub(in crate::runner) fn keeps_waiting_sends(&self, reference: &str) -> Result<bool, Error> {
        // Only a held chat has such a move; any other pays one look into memory.
        if self.store.cuts.gate.check_intake(reference).is_ok() {
            return Ok(false);
        }
        let found = self
            .store
            .read(reference, |tx| sealed_moves::at_source(tx.tx, reference))?;
        Ok(found.is_some_and(|found| found.frozen.is_some()))
    }

    /// Refuse to hand a waiting message over to a chat that has answered that it is idle.
    pub(in crate::runner) fn check_waiting_sends(&self, reference: &str) -> Result<(), Refusal> {
        if self.keeps_waiting_sends(reference)? {
            self.check_move_intake(reference)?;
        }
        Ok(())
    }
}
