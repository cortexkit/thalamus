//! Send, steer and queue with receipts. An idle thread gets `turn/start`, a running turn gets
//! `turn/steer` naming that turn, and queue work waits in the module until the turn ends.
//! Every handoff is recorded as `handed_to_host` before its bytes are written, so a crash or
//! disconnect after the write leaves a receipt that is settled from Codex's history and is
//! never written again.
use super::*;
use std::collections::BTreeSet;

/// What `thread/read` says about one delivery's client message id.
enum History {
    Present,
    Absent,
    /// The read failed, so it proves nothing either way.
    Unreadable,
}

impl Runner {
    /// Accept a delivery and hand it over if it may go now. Retries of a known delivery id
    /// return its receipt; they are validated by the ledger and never written twice.
    pub fn submit(
        &self,
        handle: &SessionHandle,
        request: DeliveryRequest,
    ) -> Result<Receipt, RunnerError> {
        self.with_session(handle, |state| {
            if request.session != handle.id {
                return Err(RunnerError::NotAdmitted);
            }
            if state.gone {
                return Err(RunnerError::Gone);
            }
            let receipt = self.admit(request)?;
            self.drive(state, receipt)
        })
    }

    pub(super) fn drive(
        &self,
        state: &mut Session,
        receipt: Receipt,
    ) -> Result<Receipt, RunnerError> {
        match receipt.state {
            ReceiptState::Accepted => {}
            // Written to this live process: its user item or the turn's end will settle it.
            ReceiptState::HandedToHost => return Ok(receipt),
            // Possibly written: only history may settle it, and it is never written again.
            ReceiptState::OutcomeUnknown => return self.check_unknown(state, receipt),
            _ => return Ok(receipt),
        }
        let id = receipt.request.delivery_id.clone();
        if self.expired(&receipt) {
            return self.transition(
                &id,
                ReceiptState::NotSent {
                    reason: NotSentReason::RecheckUnavailable,
                },
            );
        }
        if receipt.request.origin == DeliveryOrigin::SystemNotice {
            // No measured Codex primitive delivers model-visible text that is not user input.
            return self.transition(
                &id,
                ReceiptState::NotSent {
                    reason: NotSentReason::AdapterRefused {
                        refusal: DeliverError::SystemNoticeUnsupported,
                    },
                },
            );
        }
        // Codex has no queue of its own: a turn/start to a busy thread becomes steering. The
        // module holds queue work until the turn ends and rechecks it then.
        if receipt.request.class == DeliveryClass::Queue && state.checkpoint.active_turn.is_some() {
            return Ok(receipt);
        }
        if state.gone || state.closed {
            return Ok(receipt);
        }
        // Saved before the currentness recheck, so even a delivery that waits here keeps
        // the id it will be written with.
        let client = self.client_id(&receipt)?;
        if let Some(decided) = self.recheck(&receipt)? {
            return Ok(decided);
        }
        if !state.conn.alive() {
            self.host_gone(state)?;
            return self.record(&id);
        }
        // Recorded before the write: after a crash the runner cannot know whether the bytes
        // reached Codex and must read history instead of writing again.
        let handed = self.transition(&id, ReceiptState::HandedToHost)?;
        self.write(state, handed, &client)
    }

    /// Write one handed-over delivery: a steer against the running turn, or a new turn.
    pub(super) fn write(
        &self,
        state: &mut Session,
        handed: Receipt,
        client: &str,
    ) -> Result<Receipt, RunnerError> {
        let id = handed.request.delivery_id.clone();
        let thread = state.checkpoint.handle.native_id.0.clone();
        let input = json!([{"type": "text", "text": handed.request.text}]);
        let (method, params) = match &state.checkpoint.active_turn {
            Some(turn) => (
                Method::TurnSteer,
                json!({"threadId": thread, "expectedTurnId": turn, "clientUserMessageId": client, "input": input}),
            ),
            None => (
                Method::TurnStart,
                json!({"threadId": thread, "clientUserMessageId": client, "input": input}),
            ),
        };
        let reply = state
            .conn
            .call(method, params, self.inner.options.rpc_timeout);
        match reply {
            Ok(reply) => {
                if method == Method::TurnStart && reply["turn"]["status"] == "inProgress" {
                    if let Some(turn) = reply["turn"]["id"].as_str() {
                        self.open_turn(state, turn)?;
                    }
                }
                Ok(handed)
            }
            // Codex refused it (a stale `expectedTurnId` is answered -32600 and the text
            // never reaches the model), or the protocol reader refused it before any byte
            // was written. The process stays usable for the next delivery.
            Err(CallError::Rejected { .. } | CallError::Refused(_)) => {
                let refused = self.refuse(&id, method)?;
                if !state.conn.alive() {
                    self.host_gone(state)?;
                }
                Ok(refused)
            }
            // Never written, and the process cannot take it.
            Err(CallError::Unavailable(_)) => {
                let refused = self.transition(
                    &id,
                    ReceiptState::NotSent {
                        reason: NotSentReason::AdapterRefused {
                            refusal: DeliverError::TransportUnavailable,
                        },
                    },
                )?;
                self.host_gone(state)?;
                Ok(refused)
            }
            Err(CallError::Uncertain(_)) => {
                // The bytes may have reached Codex: this is not evidence that nothing landed.
                let unknown = self.transition(&id, ReceiptState::OutcomeUnknown)?;
                self.host_gone(state)?;
                Ok(unknown)
            }
        }
    }

    fn refuse(&self, id: &DeliveryId, method: Method) -> Result<Receipt, RunnerError> {
        let refusal = if method == Method::TurnSteer {
            // The turn the steer named is no longer the steerable active turn.
            DeliverError::SteerUnsupported
        } else {
            DeliverError::TransportUnavailable
        };
        self.transition(
            id,
            ReceiptState::NotSent {
                reason: NotSentReason::AdapterRefused { refusal },
            },
        )
    }

    fn expired(&self, receipt: &Receipt) -> bool {
        self.inner.clock.now().0 > receipt.hold_deadline.0
    }

    /// Ask whether the sender still wants this delivery, right before its handoff.
    fn recheck(&self, receipt: &Receipt) -> Result<Option<Receipt>, RunnerError> {
        let id = &receipt.request.delivery_id;
        let unavailable = ReceiptState::NotSent {
            reason: NotSentReason::RecheckUnavailable,
        };
        let current = self.inner.currentness.still_current(
            id,
            &receipt.request.session,
            receipt.request.class,
        );
        match current {
            Ok(true) if !self.expired(receipt) => Ok(None),
            Ok(false) => Ok(Some(self.transition(
                id,
                ReceiptState::NotSent {
                    reason: NotSentReason::NoLongerCurrent,
                },
            )?)),
            _ if self.expired(receipt) => Ok(Some(self.transition(id, unavailable)?)),
            // Unavailable but still within the hold: keep it accepted for the next attempt.
            _ => Ok(Some(self.record(id)?)),
        }
    }

    /// A user item carrying a delivery's client id is Codex's own record of that input.
    pub(super) fn land(
        &self,
        state: &mut Session,
        receipt: &Receipt,
    ) -> Result<Receipt, RunnerError> {
        let id = &receipt.request.delivery_id;
        let client = receipt
            .host_metadata
            .as_ref()
            .map(|saved| saved.message_id.clone())
            .ok_or(RunnerError::InvalidResponse)?;
        let landed = self.transition(
            id,
            ReceiptState::Landed {
                // Queue work is held by the module and handed over when the turn ends.
                via: match receipt.request.class {
                    DeliveryClass::Steer => LandedVia::Native,
                    DeliveryClass::Queue => LandedVia::Emulated,
                },
                evidence: LandedEvidence::HostHistory { message_id: client },
            },
        )?;
        self.emit(
            state,
            AdapterEventKind::DeliveryLanded {
                delivery_id: id.clone(),
            },
        )?;
        Ok(landed)
    }

    /// Land the delivery whose client id Codex just reported on a user item, if it is one of
    /// this session's deliveries still waiting for that evidence.
    pub(super) fn observe_user_item(
        &self,
        state: &mut Session,
        client: &str,
    ) -> Result<(), RunnerError> {
        for receipt in self.receipts(&state.checkpoint.handle.id)? {
            let matches = receipt
                .host_metadata
                .as_ref()
                .is_some_and(|saved| saved.message_id.0 == client);
            if matches
                && matches!(
                    receipt.state,
                    ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
                )
            {
                self.land(state, &receipt)?;
            }
        }
        Ok(())
    }

    /// Client ids of every user item in the thread's history, or `None` if it can't be read.
    fn history(&self, state: &mut Session) -> Result<Option<BTreeSet<String>>, RunnerError> {
        if state.gone {
            return Ok(None);
        }
        let read = state.conn.call(
            Method::ThreadRead,
            json!({"threadId": state.checkpoint.handle.native_id.0, "includeTurns": true}),
            self.inner.options.rpc_timeout,
        );
        let thread = match read {
            Ok(reply) => reply,
            Err(_) => {
                if !state.conn.alive() {
                    self.host_gone(state)?;
                }
                return Ok(None);
            }
        };
        let Some(turns) = thread["thread"]["turns"].as_array() else {
            return Ok(None);
        };
        Ok(Some(
            turns
                .iter()
                .flat_map(|turn| turn["items"].as_array().into_iter().flatten())
                .filter(|item| item["type"] == "userMessage")
                .filter_map(|item| item["clientId"].as_str().map(str::to_owned))
                .collect(),
        ))
    }

    fn lookup(history: &Option<BTreeSet<String>>, receipt: &Receipt) -> History {
        let client = receipt
            .host_metadata
            .as_ref()
            .map(|saved| &saved.message_id.0);
        match (history, client) {
            (Some(history), Some(client)) if history.contains(client) => History::Present,
            (Some(_), Some(_)) => History::Absent,
            _ => History::Unreadable,
        }
    }

    /// History lacks the delivery. That does not show it never landed: Codex can hold
    /// accepted input and record it later, and a dead process may have taken it with it.
    fn absent_from_history(&self, receipt: &Receipt) -> Result<Receipt, RunnerError> {
        let id = &receipt.request.delivery_id;
        match receipt.state {
            ReceiptState::HandedToHost => self.transition(id, ReceiptState::OutcomeUnknown),
            ReceiptState::OutcomeUnknown => self.record(id),
            _ => self.record(id),
        }
    }

    /// A retry of an uncertain delivery reads history; it never writes the delivery again.
    fn check_unknown(&self, state: &mut Session, receipt: Receipt) -> Result<Receipt, RunnerError> {
        let history = self.history(state)?;
        match Self::lookup(&history, &receipt) {
            History::Present => self.land(state, &receipt),
            History::Absent | History::Unreadable => Ok(receipt),
        }
    }

    /// Settle every handed-over or uncertain delivery of this session from `thread/read`:
    /// `landed` when its client id is there, otherwise `outcome_unknown`, never `not_sent`.
    pub(super) fn settle_from_history(&self, state: &mut Session) -> Result<(), RunnerError> {
        let pending: Vec<Receipt> = self
            .receipts(&state.checkpoint.handle.id)?
            .into_iter()
            .filter(|receipt| {
                matches!(
                    receipt.state,
                    ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
                )
            })
            .collect();
        if pending.is_empty() {
            return Ok(());
        }
        let history = self.history(state)?;
        for receipt in pending {
            match Self::lookup(&history, &receipt) {
                History::Present => {
                    self.land(state, &receipt)?;
                }
                History::Absent => {
                    self.absent_from_history(&receipt)?;
                }
                History::Unreadable if state.gone => {
                    self.absent_from_history(&receipt)?;
                }
                History::Unreadable => {}
            }
        }
        Ok(())
    }

    /// Hand over held deliveries in acceptance order. A queue delivery that starts a turn
    /// holds the ones behind it until that turn ends.
    pub(super) fn drain(&self, state: &mut Session) -> Result<(), RunnerError> {
        for receipt in self.receipts(&state.checkpoint.handle.id)? {
            if state.gone || state.closed {
                break;
            }
            if receipt.state == ReceiptState::Accepted {
                self.drive(state, receipt)?;
            }
        }
        Ok(())
    }

    /// Deliveries still held by the module were never written to Codex, so an interrupt
    /// that won withdraws them.
    pub(super) fn withdraw_held(&self, state: &mut Session) -> Result<(), RunnerError> {
        for receipt in self.receipts(&state.checkpoint.handle.id)? {
            if receipt.state == ReceiptState::Accepted {
                self.transition(
                    &receipt.request.delivery_id,
                    ReceiptState::NotSent {
                        reason: NotSentReason::WithdrawnByInterrupt,
                    },
                )?;
            }
        }
        Ok(())
    }

    /// Stop an adapter session after its connection failed. The identity-checked liveness
    /// probe distinguishes a live process behind a lost transport from a process whose exit
    /// status is no longer observable; the original RPC prose is not used as a cause.
    pub(super) fn host_gone(&self, state: &mut Session) -> Result<(), RunnerError> {
        if state.gone {
            return Ok(());
        }
        let reason = state.conn.exit_reason();
        state.gone = true;
        state.conn.stop();
        for receipt in self.receipts(&state.checkpoint.handle.id)? {
            if receipt.state == ReceiptState::HandedToHost {
                self.transition(&receipt.request.delivery_id, ReceiptState::OutcomeUnknown)?;
            }
        }
        self.report_liveness(state, ReportedLiveness::Gone);
        self.emit(state, AdapterEventKind::HostExited { reason })
    }
}
