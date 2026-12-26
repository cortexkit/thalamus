//! How long a held host is given, after the module reattaches to it following a restart,
//! to show what became of a prompt it was handed before the restart.
//!
//! A host its holder keeps (OpenCode 2's server, a hosted Pi) outlives a module restart,
//! and a prompt handed to it just before the restart may have neither landed nor been
//! refused when the module comes back. The llm-runner contract (§14.4 R5) bounds the
//! wait for the host's evidence: it ends at the first complete read of the host's state
//! after reattach, and at most [`REATTACH_EVIDENCE_WAIT_MS`] after reattach finished,
//! whichever comes first. A read that neither shows the prompt nor proves the host never
//! took it settles the send `outcome_unknown` (`delivered.as: "unknown"`): it is never
//! handed again, and the sends queued behind it go ahead. Until then a reader sees the
//! send as queued, as before. A landing the host shows later appears in the transcript
//! only; the send's receipt doesn't move back.
//!
//! Kept in memory only: what is to settle is found again from the store at the next
//! reattach, and a restart in between starts the bound over.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use super::session_lock::SessionGuard;
use super::*;
use thalamus_harness::{
    contract::DeliveryId,
    ledger::{Receipt, ReceiptState, Timestamp},
};

/// The longest the module waits, after reattaching to a held host, for that host's
/// evidence about a prompt handed to it before the restart. A host that stays attached
/// but silent doesn't extend it.
pub const REATTACH_EVIDENCE_WAIT_MS: u64 = 120_000;

/// One session's deliveries still to settle, and when the module reattached to its host:
/// none yet while the host doesn't know the session again (a held Pi whose extension
/// hasn't reopened it), and the bound doesn't run until it does.
struct Window {
    reattached_at: Option<u64>,
    // True once reattach evidence settles the receipt as unknown, until the send commits.
    deliveries: BTreeMap<String, bool>,
}

/// Every held session's [`Window`], by runner session reference.
#[derive(Default)]
pub(crate) struct Windows {
    windows: Mutex<BTreeMap<String, Window>>,
    /// The deliveries a host had been handed, without an outcome yet, as this module
    /// instance started. While recovery waits for a held Pi to come back, another pass can
    /// hand it a message that waited. That one isn't among them, and its landing is awaited
    /// like any other's.
    before_start: BTreeSet<String>,
}

/// Where one delivery stands in its session's window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Due {
    /// Settle it at the first complete read of the host's state.
    AtRead,
    /// The bound after reattach has passed: settle it now, read or not.
    Now,
    /// Evidence already settled the receipt as unknown; retry writing the send.
    CommitUnknown,
}

impl Windows {
    /// The windows of a module instance that starts while the deliveries `before_start` are
    /// with a host.
    pub(super) fn starting(before_start: BTreeSet<String>) -> Self {
        Self {
            windows: Default::default(),
            before_start,
        }
    }

    /// Opens `session`'s window over `deliveries`, the ones handed to its host before the
    /// restart and not yet settled, reattached at `reattached_at` (none while the host
    /// doesn't know the session yet). A window already open stays as it is: the bound runs
    /// from the first reattach this instance saw. No deliveries open nothing.
    pub(super) fn open(
        &self,
        session: &str,
        reattached_at: Option<u64>,
        deliveries: BTreeSet<String>,
    ) {
        if deliveries.is_empty() {
            return;
        }
        self.windows
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(session.to_owned())
            .or_insert(Window {
                reattached_at,
                deliveries: deliveries
                    .into_iter()
                    .map(|delivery| (delivery, false))
                    .collect(),
            });
    }

    /// The host of `session` was read at `now`: the module is attached to it again, if it
    /// wasn't yet.
    pub(super) fn attached(&self, session: &str, now: u64) {
        if let Some(window) = self
            .windows
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(session)
        {
            window.reattached_at.get_or_insert(now);
        }
    }

    /// Whether `delivery` of `session` is still to settle, and when, at `now`. None as
    /// well while the module isn't attached to the host again.
    pub(super) fn due(&self, session: &str, delivery: &str, now: u64) -> Option<Due> {
        let windows = self.windows.lock().unwrap_or_else(|p| p.into_inner());
        let window = windows.get(session)?;
        if *window.deliveries.get(delivery)? {
            return Some(Due::CommitUnknown);
        }
        let reattached_at = window.reattached_at?;
        Some(
            if now >= reattached_at.saturating_add(REATTACH_EVIDENCE_WAIT_MS) {
                Due::Now
            } else {
                Due::AtRead
            },
        )
    }

    pub(super) fn keep_unknown(&self, session: &str, delivery: &str) {
        let mut windows = self.windows.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(waiting_to_commit) = windows
            .get_mut(session)
            .and_then(|window| window.deliveries.get_mut(delivery))
        {
            *waiting_to_commit = true;
        }
    }

    /// `delivery` of `session` needs no more settling: it settled, or the host showed it.
    pub(super) fn close(&self, session: &str, delivery: &str) {
        let mut windows = self.windows.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(window) = windows.get_mut(session) {
            window.deliveries.remove(delivery);
            if window.deliveries.is_empty() {
                windows.remove(session);
            }
        }
    }
}

impl Runner {
    /// The deliveries of `session` its held host was handed before the restart and that
    /// have neither landed nor settled: each one's send is still accepted and undelivered,
    /// and its receipt still says handed or unknown.
    pub(super) fn handed_unproven(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<BTreeSet<String>, crate::Error> {
        let sends: Vec<SendRecord> = self
            .store
            .read(session_ref, |tx| tx.live_sends_on(&session.lineage))?;
        let mut unproven = BTreeSet::new();
        for send in sends {
            if send.state != SendState::Accepted
                || send.delivered.is_some()
                || !self
                    .reattach_evidence
                    .before_start
                    .contains(&send.delivery_id)
            {
                continue;
            }
            let handed = self
                .receipts
                .record(&DeliveryId(send.delivery_id.clone()))?
                .is_some_and(|receipt| {
                    matches!(
                        receipt.state,
                        ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
                    )
                });
            if handed {
                unproven.insert(send.delivery_id);
            }
        }
        Ok(unproven)
    }

    /// One complete read of what the held host shows of the prompt `receipt` handed it:
    /// `Some(true)` when the runner already stored the prompt, the host stored it, or the
    /// host holds it to run later; `Some(false)` when the host was read and shows none of
    /// those; `None` when a read failed, so the read wasn't complete.
    pub(super) async fn reattach_shows(
        &self,
        session_ref: &str,
        guard: &mut Option<SessionGuard>,
        session: &SessionRecord,
        host_session: &thalamus_harness::contract::SessionId,
        receipt: &Receipt,
    ) -> Result<Option<bool>, crate::Error> {
        let host = self.host_for(session)?;
        // Only a receipt that names the prompt's host message id can find it stored.
        let message = receipt
            .host_metadata
            .as_ref()
            .map(|ids| ids.message_id.0.clone());
        if let Some(message) = &message {
            if self
                .store
                .snapshot(session_ref, |tx| {
                    tx.entry_ordinal(&session.lineage, message)
                })?
                .is_some()
            {
                return Ok(Some(true));
            }
            match self
                .session_io(
                    session_ref,
                    guard,
                    host.message(&session.key, host_session, message),
                )
                .await?
            {
                Ok(Some(_)) => return Ok(Some(true)),
                Ok(None) => {}
                Err(_) => return Ok(None),
            }
        }
        let message = message.unwrap_or_default();
        Ok(self
            .session_io_host(
                session_ref,
                guard,
                host.holds_unstored(
                    &session.key,
                    host_session,
                    &receipt.request.delivery_id.0,
                    &message,
                ),
            )
            .await?
            .ok())
    }

    /// Records `delivery`'s outcome as unknown, unless its receipt moved on meanwhile (a
    /// landing the host reported), and answers the receipt as it is then.
    pub(super) fn settle_reattached_unknown(
        &self,
        delivery: &str,
        now: u64,
    ) -> Result<Receipt, crate::Error> {
        let id = DeliveryId(delivery.to_owned());
        let mut ledger = self.ledger.lock().map_err(|_| "ledger mutex poisoned")?;
        let current = ledger
            .record(&id)?
            .ok_or("delivery receipt missing while settling it after reattach")?;
        Ok(match current.state {
            ReceiptState::HandedToHost => {
                ledger.transition(&id, ReceiptState::OutcomeUnknown, Timestamp(now))?
            }
            _ => current,
        })
    }
}

#[cfg(any(test, feature = "test-seams"))]
#[test]
fn a_window_settles_at_a_read_until_its_bound_then_at_once_and_closes_per_delivery() {
    let windows = Windows::default();
    windows.open("s", Some(1_000), BTreeSet::new());
    assert_eq!(
        windows.due("s", "d1", 1_000),
        None,
        "no deliveries open nothing"
    );
    windows.open("s", Some(1_000), ["d1".to_owned(), "d2".to_owned()].into());
    // A second reattach doesn't move the bound.
    windows.open("s", Some(50_000), ["d3".to_owned()].into());
    windows.attached("s", 60_000);
    assert_eq!(windows.due("s", "d3", 50_000), None);
    assert_eq!(windows.due("s", "d1", 1_000), Some(Due::AtRead));
    assert_eq!(
        windows.due("s", "d1", 1_000 + REATTACH_EVIDENCE_WAIT_MS - 1),
        Some(Due::AtRead)
    );
    assert_eq!(
        windows.due("s", "d2", 1_000 + REATTACH_EVIDENCE_WAIT_MS),
        Some(Due::Now)
    );
    windows.close("s", "d1");
    assert_eq!(windows.due("s", "d1", 1_000), None);
    windows.close("s", "d2");
    windows.open("s", Some(200_000), ["d4".to_owned()].into());
    assert_eq!(
        windows.due("s", "d4", 200_000),
        Some(Due::AtRead),
        "a window that closed opens again from the next reattach"
    );
    // A host that doesn't know the session yet starts no bound until it is read.
    windows.open("p", None, ["d5".to_owned()].into());
    assert_eq!(windows.due("p", "d5", 900_000), None);
    windows.attached("p", 900_000);
    assert_eq!(windows.due("p", "d5", 900_000), Some(Due::AtRead));
    assert_eq!(
        windows.due("p", "d5", 900_000 + REATTACH_EVIDENCE_WAIT_MS),
        Some(Due::Now)
    );
}
