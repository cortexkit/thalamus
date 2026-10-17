//! Pi's bare `steer`/`follow_up` cannot start an idle run, while `prompt` starts one and queues
//! work during a run only with `streamingBehavior`. Each delivery records a pre-handoff history
//! anchor because Pi has no idempotency key; it confirms landing only from later history. These
//! host observations are recorded in `.cortexkit/internal-docs/investigations/harness-step3-pi.md` §2.3 and §5,
//! and re-measured for Pi 1.3.0 in `.cortexkit/internal-docs/investigations/harness-pi-1.3.0.md`.
use super::*;
use std::collections::HashMap;

/// What history after an anchor says about one delivery.
#[derive(Debug, PartialEq, Eq)]
enum Landing {
    Exact(String),
    /// Two candidates, or the notice's entry with different bytes. Pi has no send key, so
    /// this can never be narrowed to one message.
    Conflict,
    Absent,
}

/// The text of a stored message: a string, or text-only parts joined. Anything carrying a
/// non-text part cannot be byte-identical to a text delivery.
pub(super) fn text_of(content: &Value) -> Option<String> {
    match content {
        Value::String(text) => Some(text.clone()),
        Value::Array(parts) => parts
            .iter()
            .map(|part| {
                (part["type"] == "text")
                    .then(|| part["text"].as_str())
                    .flatten()
            })
            .collect::<Option<Vec<_>>>()
            .map(|texts| texts.concat()),
        _ => None,
    }
}

fn find(receipt: &Receipt, entries: &[Value]) -> Landing {
    let request = &receipt.request;
    let candidates: Vec<&Value> = match request.origin {
        DeliveryOrigin::Person => entries
            .iter()
            .filter(|entry| {
                entry["type"] == "message"
                    && entry["message"]["role"] == "user"
                    && text_of(&entry["message"]["content"]).as_deref()
                        == Some(request.text.as_str())
            })
            .collect(),
        DeliveryOrigin::SystemNotice => entries
            .iter()
            .filter(|entry| {
                entry["type"] == "custom_message"
                    && entry["customType"] == NOTICE_CUSTOM_TYPE
                    && entry["details"]["delivery_id"] == request.delivery_id.0
            })
            .collect(),
    };
    match candidates.as_slice() {
        [] => Landing::Absent,
        [entry] => {
            let exact = match request.origin {
                DeliveryOrigin::Person => true,
                DeliveryOrigin::SystemNotice => {
                    text_of(&entry["content"]).as_deref() == Some(request.text.as_str())
                }
            };
            match entry["id"].as_str() {
                Some(id) if exact => Landing::Exact(id.to_owned()),
                _ => Landing::Conflict,
            }
        }
        _ => Landing::Conflict,
    }
}

/// State shared by the landing checks of one pass over a session.
#[derive(Default)]
pub(super) struct Pass {
    reads: HashMap<Option<String>, Option<Vec<Value>>>,
    texts: Option<BTreeMap<String, usize>>,
}

pub(super) enum EntriesError {
    /// Pi no longer knows the anchor entry, so nothing after it can be identified.
    UnknownAnchor,
    Transport,
}

impl Runner {
    pub(super) async fn entries_since(
        &self,
        state: &Session,
        since: Option<&str>,
    ) -> Result<(Vec<Value>, Option<String>), EntriesError> {
        let response = self
            .call(
                state,
                &Command::GetEntries {
                    since: since.map(str::to_owned),
                },
            )
            .await
            .map_err(|_| EntriesError::Transport)?;
        if !response.success {
            return Err(if since.is_some() {
                EntriesError::UnknownAnchor
            } else {
                EntriesError::Transport
            });
        }
        let entries = response.data["entries"]
            .as_array()
            .cloned()
            .ok_or(EntriesError::Transport)?;
        Ok((entries, response.data["leafId"].as_str().map(str::to_owned)))
    }

    /// Validate session, class and hold policy even on retries. Landed and not-sent
    /// receipts return unchanged without contacting Pi.
    pub async fn submit(
        &self,
        handle: &SessionHandle,
        request: DeliveryRequest,
    ) -> Result<Receipt, RunnerError> {
        let mut state = self.locked(handle).await?;
        if request.session != handle.id {
            return Err(RunnerError::NotAdmitted);
        }
        if state.gone {
            return Err(RunnerError::Gone);
        }
        let admission = self.ledger().accept(request, self.inner.clock.now())?;
        if matches!(
            admission.receipt.state,
            ReceiptState::Landed { .. } | ReceiptState::NotSent { .. }
        ) {
            return Ok(admission.receipt);
        }
        self.drive(&mut state, admission.receipt).await
    }

    /// No turn open and no settle awaiting confirmation: a queue delivery may go now.
    pub(super) fn idle(state: &Session) -> bool {
        !state.gone && !state.checkpoint.turn_open && state.checkpoint.settle.is_none()
    }

    pub(super) async fn drive(
        &self,
        state: &mut Session,
        receipt: Receipt,
    ) -> Result<Receipt, RunnerError> {
        match receipt.state {
            // A retry after an uncertain handoff reads history from the recorded anchor.
            // Pi never deduplicates, so nothing is re-sent blind.
            ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown => {
                return self
                    .check_landing(state, &receipt, false, &mut Pass::default())
                    .await;
            }
            ReceiptState::Accepted => {}
            _ => return Ok(receipt),
        }
        let id = receipt.request.delivery_id.clone();
        if self.inner.clock.now().0 > receipt.hold_deadline.0 {
            return self.transition(
                &id,
                ReceiptState::NotSent {
                    reason: NotSentReason::RecheckUnavailable,
                },
            );
        }
        // The module holds queue deliveries until the run settles, so the currentness
        // recheck below happens at the real handoff rather than minutes earlier.
        if receipt.request.class == DeliveryClass::Queue && !Self::idle(state) {
            return Ok(receipt);
        }
        if let Some(decided) = self.recheck(&receipt).await? {
            return Ok(decided);
        }
        if !self
            .inner
            .options
            .admission
            .admitted(&state.checkpoint.handle.native_id)
        {
            return Err(RunnerError::NotAdmitted);
        }
        let since = state.checkpoint.cursor.clone();
        let leaf = match self.entries_since(state, since.as_deref()).await {
            Ok((_, leaf)) => leaf,
            Err(EntriesError::UnknownAnchor) => match self.entries_since(state, None).await {
                Ok((_, leaf)) => leaf,
                Err(_) => return Ok(receipt),
            },
            Err(EntriesError::Transport) => return Ok(receipt),
        };
        // An empty session has no leaf; the cursor only moves forward.
        let leaf = leaf.or(since);
        state.checkpoint.anchors.insert(
            id.clone(),
            Anchor {
                leaf,
                disposition: None,
            },
        );
        self.save(state)?;
        // Mark handed over before writing: after a crash the runner cannot know whether the
        // prompt was transmitted, and must read history instead of sending it again.
        let handed = self.transition(&id, ReceiptState::HandedToHost)?;
        let notice = receipt.request.origin == DeliveryOrigin::SystemNotice;
        let command = match (receipt.request.origin, receipt.request.class) {
            (DeliveryOrigin::SystemNotice, _) => Command::Prompt {
                message: format!("{NOTICE_COMMAND} {}", id.0),
                behavior: StreamingBehavior::Steer,
            },
            (DeliveryOrigin::Person, DeliveryClass::Steer) => Command::Prompt {
                message: receipt.request.text.clone(),
                behavior: StreamingBehavior::Steer,
            },
            (DeliveryOrigin::Person, DeliveryClass::Queue) => Command::Prompt {
                message: receipt.request.text.clone(),
                behavior: StreamingBehavior::FollowUp,
            },
        };
        let response = match self.call(state, &command).await {
            Ok(response) => response,
            Err(RpcError::Timeout) => return Ok(handed),
            Err(_) => return self.unknown(&handed),
        };
        if !response.success {
            // Pi refused before accepting the prompt, so nothing can land. Every prompt
            // carries streamingBehavior, so this is a refusal by an input handler or Pi
            // itself, not the busy-session refusal.
            state.checkpoint.anchors.remove(&id);
            self.save(state)?;
            return self.transition(
                &id,
                ReceiptState::NotSent {
                    reason: NotSentReason::AdapterRefused {
                        refusal: DeliverError::TransportUnavailable,
                    },
                },
            );
        }
        let disposition = response.data["disposition"].as_str().map(str::to_owned);
        if let Some(anchor) = state.checkpoint.anchors.get_mut(&id) {
            anchor.disposition = disposition.clone();
        }
        self.save(state)?;
        if notice && disposition.as_deref() != Some("handled") {
            // The bridge did not run the notice command, so Pi treated the command line as
            // ordinary input. The notice entry can never appear.
            state.checkpoint.anchors.remove(&id);
            self.save(state)?;
            return self.transition(
                &id,
                ReceiptState::NotSent {
                    reason: NotSentReason::AdapterRefused {
                        refusal: DeliverError::SystemNoticeUnsupported,
                    },
                },
            );
        }
        if disposition.as_deref() == Some("started") && !state.checkpoint.turn_open {
            self.open_turn(state)?;
            self.report_liveness(state, ReportedLiveness::Active);
        }
        Ok(handed)
    }

    async fn recheck(&self, receipt: &Receipt) -> Result<Option<Receipt>, RunnerError> {
        let id = &receipt.request.delivery_id;
        let expired = |runner: &Self| runner.inner.clock.now().0 > receipt.hold_deadline.0;
        let unavailable = ReceiptState::NotSent {
            reason: NotSentReason::RecheckUnavailable,
        };
        if expired(self) {
            return Ok(Some(self.transition(id, unavailable)?));
        }
        let current = tokio::time::timeout(
            self.inner.options.currentness_timeout,
            self.inner.currentness.still_current(
                id,
                &receipt.request.session,
                receipt.request.class,
            ),
        )
        .await;
        match current {
            Ok(Ok(true)) if !expired(self) => Ok(None),
            Ok(Ok(false)) => Ok(Some(self.transition(
                id,
                ReceiptState::NotSent {
                    reason: NotSentReason::NoLongerCurrent,
                },
            )?)),
            _ if expired(self) => Ok(Some(self.transition(id, unavailable)?)),
            // Unavailable but still within the hold: keep it accepted for the next attempt.
            _ => Ok(Some(receipt.clone())),
        }
    }

    pub(super) fn unknown(&self, receipt: &Receipt) -> Result<Receipt, RunnerError> {
        let id = &receipt.request.delivery_id;
        match self.record(id)?.state {
            ReceiptState::HandedToHost => self.transition(id, ReceiptState::OutcomeUnknown),
            _ => self.record(id),
        }
    }

    fn land(
        &self,
        state: &mut Session,
        receipt: &Receipt,
        entry: String,
    ) -> Result<Receipt, RunnerError> {
        let id = &receipt.request.delivery_id;
        let landed = self.transition(
            id,
            ReceiptState::Landed {
                // Queue deliveries are held by the module and handed over at settle.
                via: match receipt.request.class {
                    DeliveryClass::Steer => LandedVia::Native,
                    DeliveryClass::Queue => LandedVia::Emulated,
                },
                evidence: LandedEvidence::HostHistory {
                    message_id: MessageId(entry),
                },
            },
        )?;
        state.checkpoint.anchors.remove(id);
        self.emit(
            state,
            AdapterEventKind::DeliveryLanded {
                delivery_id: id.clone(),
            },
        )?;
        Ok(landed)
    }

    /// Settle a delivery as `outcome_unknown` for good: history can never identify it, so
    /// its anchor is dropped and later reads no longer consider it.
    fn give_up(&self, state: &mut Session, receipt: &Receipt) -> Result<Receipt, RunnerError> {
        if state
            .checkpoint
            .anchors
            .remove(&receipt.request.delivery_id)
            .is_some()
        {
            self.save(state)?;
        }
        self.unknown(receipt)
    }

    /// Person texts of deliveries still tracked by an anchor, with their counts.
    fn tracked_texts(&self, state: &Session) -> Result<BTreeMap<String, usize>, RunnerError> {
        let mut texts = BTreeMap::new();
        for receipt in self.receipts(&state.checkpoint.handle.id)? {
            if receipt.request.origin == DeliveryOrigin::Person
                && state
                    .checkpoint
                    .anchors
                    .contains_key(&receipt.request.delivery_id)
                && matches!(
                    receipt.state,
                    ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
                )
            {
                *texts.entry(receipt.request.text).or_insert(0) += 1;
            }
        }
        Ok(texts)
    }

    /// Read history after the delivery's anchor. `settled` means Pi is confirmed idle with
    /// an empty queue (or a new child replaced the one it was handed to), so absence is
    /// final. `pass` shares reads between deliveries sent at the same anchor and fixes the
    /// set of tracked texts for one pass over the session.
    pub(super) async fn check_landing(
        &self,
        state: &mut Session,
        receipt: &Receipt,
        settled: bool,
        pass: &mut Pass,
    ) -> Result<Receipt, RunnerError> {
        let id = &receipt.request.delivery_id;
        let Some(anchor) = state.checkpoint.anchors.get(id).cloned() else {
            // No anchor means no history position to read from; it can only stay unknown.
            return if settled || state.gone || receipt.state != ReceiptState::HandedToHost {
                self.unknown(receipt)
            } else {
                Ok(receipt.clone())
            };
        };
        if state.gone {
            // The anchor is deliberately kept: this child is gone, but a resumed child can still
            // read history after the anchor and land the delivery.
            return self.unknown(receipt);
        }
        if !pass.reads.contains_key(&anchor.leaf) {
            let read = match self.entries_since(state, anchor.leaf.as_deref()).await {
                Ok((entries, _)) => Some(entries),
                Err(EntriesError::UnknownAnchor) => None,
                Err(EntriesError::Transport) => return Ok(receipt.clone()),
            };
            pass.reads.insert(anchor.leaf.clone(), read);
        }
        let Some(entries) = pass.reads.get(&anchor.leaf).cloned().flatten() else {
            return self.give_up(state, receipt);
        };
        if pass.texts.is_none() {
            pass.texts = Some(self.tracked_texts(state)?);
        }
        // Another tracked delivery with the same text may still be stored after this one is
        // read, and either copy could be either delivery's. Pi has no send key to tell them
        // apart, so twins never land on a single match.
        let twin = receipt.request.origin == DeliveryOrigin::Person
            && pass
                .texts
                .as_ref()
                .and_then(|texts| texts.get(&receipt.request.text))
                .is_some_and(|count| *count > 1);
        match find(receipt, &entries) {
            Landing::Exact(entry) if !twin => self.land(state, receipt, entry),
            Landing::Conflict => self.give_up(state, receipt),
            _ if settled => self.give_up(state, receipt),
            _ => Ok(receipt.clone()),
        }
    }

    /// Check every delivery still tracked by an anchor: handed over, or uncertain after a
    /// host exit, a timeout or a module restart.
    pub(super) async fn check_outstanding(
        &self,
        state: &mut Session,
        settled: bool,
    ) -> Result<(), RunnerError> {
        let mut pass = Pass::default();
        for receipt in self.receipts(&state.checkpoint.handle.id)? {
            let tracked = receipt.state == ReceiptState::HandedToHost
                || (receipt.state == ReceiptState::OutcomeUnknown
                    && state
                        .checkpoint
                        .anchors
                        .contains_key(&receipt.request.delivery_id));
            if tracked {
                self.check_landing(state, &receipt, settled, &mut pass)
                    .await?;
            }
        }
        Ok(())
    }

    /// Hand over held deliveries in acceptance order. A queue delivery that starts a run
    /// holds the ones behind it until that run settles.
    pub(super) async fn drain(&self, state: &mut Session) -> Result<(), RunnerError> {
        for receipt in self.receipts(&state.checkpoint.handle.id)? {
            if state.gone || state.closed {
                break;
            }
            if receipt.state == ReceiptState::Accepted {
                match self.drive(state, receipt).await {
                    Err(RunnerError::NotAdmitted) => break,
                    other => {
                        other?;
                    }
                }
            }
        }
        Ok(())
    }
}
