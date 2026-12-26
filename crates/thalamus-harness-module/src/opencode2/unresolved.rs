//! Inputs to the shared server whose outcome its holder couldn't confirm.
//!
//! The holder sends each input (a prompt, a synthetic message, a compaction) to the server
//! as an op. When the server's answer is lost after the request went out, the op is
//! `unknown`: it may have been taken. The holder then refuses every later input to that
//! session until this module resolves the op, since a second input could otherwise run
//! ahead of one the server took after all. Each input names the message id the module
//! chose for it, so its outcome can be read from the server: the message is stored, or it
//! isn't. This module reads that, with no session's lock and no server lock held. A
//! message found resolves the op as landed at once. A message not found is no proof yet:
//! the server may hold the request and store its message a moment later, and resolving
//! the op as not landed then would let the session's next input run ahead of it. So the
//! op is resolved as not landed only once every read for [`NOT_LANDED_AFTER`] has found
//! no message. A read that fails proves nothing either way: it neither resolves the op
//! nor restarts that wait, and the next pass reads again.
//!
//! A delivery's receipt follows the ledger's own rules meanwhile: a message found has
//! landed; one not found keeps its unknown outcome and is never sent again, and lands
//! later if the server's event stream shows it.

use super::Opencode2Host;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Mutex;
use thalamus_harness_opencode::http::{input_op_id, input_session, ClientError, NotSent};
use thalamus_holder::protocol::{OpRecord, OpState};

/// How often the watcher reads the server again for inputs still unresolved.
pub(super) const SETTLE_EVERY: std::time::Duration = std::time::Duration::from_secs(5);

/// How long an input's message must stay absent from the server before its op is
/// resolved as not landed: the time a server that already holds the input's request may
/// take to store its message. It bounds how long a session's inputs stay held back behind
/// an input that never reached the server.
pub(super) const NOT_LANDED_AFTER: std::time::Duration = std::time::Duration::from_secs(15);

/// An input op whose outcome is not yet read from the server: the session it went to, the
/// message id it was sent as, and when a read first found no such message (kept in memory
/// only, so a new instance starts the wait again).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Unresolved {
    pub session: String,
    pub subject: String,
    pub absent_since: Option<std::time::Instant>,
}

/// The input ops this instance still has to resolve, by op id, and whether a pass over
/// them runs now.
#[derive(Default)]
pub(super) struct Unresolveds {
    ops: Mutex<BTreeMap<String, Unresolved>>,
    /// Deliveries whose holder acknowledged resolving their input operation, so a
    /// concurrently arriving blocked receipt can retain the same acknowledgement.
    pub(super) resolved: Mutex<BTreeSet<String>>,
    /// A pass runs.
    settling: AtomicBool,
    /// Another pass was asked for while one ran.
    again: AtomicBool,
    /// How far a test has moved this host's clock ahead, so a wait is passed without
    /// sleeping through it.
    #[cfg(test)]
    pub(super) clock_ahead: Mutex<std::time::Duration>,
}

impl Unresolveds {
    /// Now, on the clock [`NOT_LANDED_AFTER`] is measured by.
    fn now(&self) -> std::time::Instant {
        let now = std::time::Instant::now();
        #[cfg(test)]
        let now = now + *self.clock_ahead.lock().unwrap_or_else(|p| p.into_inner());
        now
    }
}

impl Opencode2Host {
    /// The delivery that handed over message `subject` to `session`, when exactly one did.
    pub(super) fn delivery_for_subject(
        &self,
        session: &str,
        subject: &str,
    ) -> Option<thalamus_harness::contract::DeliveryId> {
        self.ledger
            .lock()
            .ok()?
            .unique_delivery_for_message(
                &thalamus_harness::contract::SessionId(session.into()),
                subject,
            )
            .ok()?
    }

    /// The name under which a receipt records that input `subject` held its delivery back.
    /// It is the input's delivery, or the message id itself for an input that isn't one: the
    /// prompt that resumes a cut turn, or a compaction marker.
    pub(super) fn blocker_name(
        &self,
        session: &str,
        subject: &str,
    ) -> thalamus_harness::contract::DeliveryId {
        self.delivery_for_subject(session, subject)
            .unwrap_or_else(|| thalamus_harness::contract::DeliveryId(subject.into()))
    }

    /// Note input op `op_id`, sent to `session` as message `subject`, as one to read from
    /// the server and resolve. An op noted already keeps what was read of it: each input
    /// refused behind it names it again, which must not restart its wait.
    pub(super) fn note_unresolved(&self, op_id: String, session: String, subject: String) {
        self.unresolved
            .ops
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(op_id)
            .or_insert(Unresolved {
                session,
                subject,
                absent_since: None,
            });
    }

    /// Note every input among `ops`, the ops a holder handed over at an attach, and start a
    /// pass over them. An op sent without a subject can't be read from the server: it is
    /// named in the log, and the holder keeps refusing that session's inputs.
    pub(super) fn note_handed(&self, ops: &[OpRecord]) {
        let mut noted = false;
        for op in ops {
            let Some(session) = op.conflict.as_deref().and_then(input_session) else {
                continue;
            };
            match &op.subject {
                Some(subject) => {
                    self.note_unresolved(op.op_id.clone(), session, subject.clone());
                    noted = true;
                }
                None => tracing::warn!(target: "opencode2", op = %op.op_id, %session,
                    "an input an earlier instance sent names no message, so its outcome can't be read from the server; the session's inputs wait on it"),
            }
        }
        if noted {
            self.settle_unresolved_soon();
        }
    }

    /// An input to `session` sent as message `message` failed with `error`: note the op to
    /// resolve, if any, and start a pass. A post whose answer was lost leaves its own op to
    /// resolve; one the holder refused behind an earlier unknown input names that one; one
    /// the holder proved it never sent leaves nothing.
    pub(super) fn input_failed(&self, session: &str, message: &str, error: &ClientError) {
        match error {
            ClientError::NotSent(NotSent { blocking: None, .. }) => return,
            ClientError::NotSent(NotSent {
                blocking: Some(blocking),
                ..
            }) => match &blocking.subject {
                Some(subject) => {
                    self.note_unresolved(blocking.op_id.clone(), session.into(), subject.clone())
                }
                None => {
                    tracing::warn!(target: "opencode2", op = %blocking.op_id, session,
                        "an input waits on an earlier one that names no message, so its outcome can't be read from the server");
                    return;
                }
            },
            _ => self.note_unresolved(input_op_id(message), session.into(), message.into()),
        }
        self.settle_unresolved_soon();
    }

    /// Whether any input op is still to be resolved.
    pub(super) fn has_unresolved(&self) -> bool {
        !self
            .unresolved
            .ops
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    }

    /// Start a pass over the unresolved inputs on a task of its own, unless one runs; a
    /// pass asked for while one runs follows it.
    pub(super) fn settle_unresolved_soon(&self) {
        let unresolved = &self.unresolved;
        unresolved.again.store(true, SeqCst);
        if unresolved.settling.swap(true, SeqCst) {
            return;
        }
        let Some(host) = self.this.get().and_then(std::sync::Weak::upgrade) else {
            unresolved.settling.store(false, SeqCst);
            return;
        };
        tokio::spawn(async move {
            loop {
                host.unresolved.again.store(false, SeqCst);
                host.settle_unresolved().await;
                host.unresolved.settling.store(false, SeqCst);
                if !host.unresolved.again.load(SeqCst)
                    || host.unresolved.settling.swap(true, SeqCst)
                {
                    break;
                }
            }
        });
    }

    /// One pass: read the server for each unresolved input's message and resolve its op
    /// with what it shows: landed when the message is found, not landed once no read has
    /// found it for [`NOT_LANDED_AFTER`]. The server's lock is held only to take the
    /// attached server's client; no session's lock is held at all. An op the holder holds
    /// no longer, or that is done, is dropped; one not yet `unknown` (its answer still
    /// awaited in the holder), one still within its wait, and one whose read failed wait
    /// for the next pass.
    pub(super) async fn settle_unresolved(&self) {
        let (client, attachment) = {
            let server = self.server.lock().await;
            match server
                .as_ref()
                .filter(|server| server.held.ended().is_none())
            {
                Some(current) => (
                    current.held.client.clone(),
                    std::sync::Arc::downgrade(&current.held.attachment()),
                ),
                None => return,
            }
        };
        let pending: Vec<(String, Unresolved)> = self
            .unresolved
            .ops
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .map(|(op, input)| (op.clone(), input.clone()))
            .collect();
        for (op_id, input) in pending {
            let mut absent_for = None;
            let landed = match client.message(&input.session, &input.subject).await {
                Ok(Some(row)) => {
                    self.land_found(&row, &input.subject);
                    // Asked after the read: a stop that comes later finds the prompt itself.
                    if let Some((runner, reference)) =
                        self.stopped_resume(&input.session, &input.subject)
                    {
                        runner.stop_late_trigger(&reference, &input.subject).await;
                    }
                    true
                }
                Ok(None) => {
                    // It can wait in the session's inbox, where the next message would run it.
                    if self
                        .stopped_resume(&input.session, &input.subject)
                        .is_some()
                    {
                        if let Err(error) = super::ended_runs::withdraw_unstored(
                            &client,
                            &input.session,
                            &input.subject,
                        )
                        .await
                        {
                            tracing::debug!(target: "opencode2", op = %op_id, %error,
                                "a stopped run's resume prompt couldn't be taken back yet");
                        }
                    }
                    let now = self.unresolved.now();
                    let Some(since) = input.absent_since else {
                        if let Some(noted) = self
                            .unresolved
                            .ops
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .get_mut(&op_id)
                        {
                            noted.absent_since.get_or_insert(now);
                        }
                        continue;
                    };
                    let absent = now.saturating_duration_since(since);
                    if absent < NOT_LANDED_AFTER {
                        continue;
                    }
                    absent_for = Some(absent);
                    false
                }
                Err(error) => {
                    tracing::debug!(target: "opencode2", op = %op_id, %error,
                        "an unresolved input's message couldn't be read; read again later");
                    continue;
                }
            };
            // A newer attachment replaced this one: its own handover names the op again.
            let Some(attachment) = attachment.upgrade() else {
                return;
            };
            let outcome = json!({"landed": landed, "message": input.subject});
            match attachment.resolve(&op_id, outcome).await {
                Ok(Some(op)) if op.state != OpState::Done => continue,
                Ok(found) => {
                    if found.as_ref().is_some_and(|op| {
                        op.state == OpState::Done
                            && op.op_id == op_id
                            && op.subject.as_deref() == Some(input.subject.as_str())
                    }) {
                        let blocker = self.blocker_name(&input.session, &input.subject);
                        self.unresolved
                            .resolved
                            .lock()
                            .unwrap()
                            .insert(blocker.0.clone());
                        if let Err(error) = self
                            .ledger
                            .lock()
                            .unwrap()
                            .resolve_blocked_by(&blocker, crate::now())
                        {
                            tracing::warn!(target: "opencode2", %error, blocker = %blocker.0, "a checked input resolution could not release its blocked deliveries");
                        }
                    }
                    if found.is_some() {
                        match absent_for {
                            Some(absent) => {
                                tracing::info!(target: "opencode2", op = %op_id, session = %input.session,
                                absent_s = absent.as_secs_f64(),
                                "resolved an input whose outcome the holder couldn't confirm as not landed: its message stayed absent from the server; the session's inputs go on")
                            }
                            None => {
                                tracing::info!(target: "opencode2", op = %op_id, session = %input.session,
                                "resolved an input whose outcome the holder couldn't confirm as landed; the session's inputs go on")
                            }
                        }
                    }
                    self.unresolved
                        .ops
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove(&op_id);
                }
                Err(error) => {
                    tracing::warn!(target: "opencode2", op = %op_id, %error,
                        "an unknown input couldn't be resolved at its holder; tried again later");
                }
            }
        }
    }

    /// The server stores `row` as message `message`: a delivery it names has landed.
    fn land_found(&self, row: &Value, message: &str) {
        let delivery = &row["metadata"][crate::runner::store::entry_codec::opencode2::DELIVERY_KEY]
            ["delivery_id"];
        if let Some(id) = delivery.as_str() {
            if let Err(error) = super::land(&self.ledger, id, message) {
                tracing::warn!(target: "opencode2", delivery = %id, %error,
                    "a delivery whose message the server stores could not be recorded landed");
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests;
