use super::history::{after, entries, text_of};
use super::*;

impl Runner {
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
        let admitted = self.ledger().accept(request, self.inner.clock.now())?;
        self.drive(&mut state, admitted.receipt).await
    }
    pub(super) fn unknown(&self, receipt: &Receipt) -> Result<Receipt, RunnerError> {
        if receipt.state == ReceiptState::HandedToHost {
            self.transition(&receipt.request.delivery_id, ReceiptState::OutcomeUnknown)
        } else {
            Ok(receipt.clone())
        }
    }
    pub(super) fn idle(state: &Session) -> bool {
        !state.gone && !state.closed && !state.checkpoint.busy && !state.checkpoint.settle
    }
    pub(super) async fn drive(
        &self,
        state: &mut Session,
        receipt: Receipt,
    ) -> Result<Receipt, RunnerError> {
        match receipt.state {
            ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown => {
                self.check_outstanding(state, false).await?;
                return self.record(&receipt.request.delivery_id);
            }
            ReceiptState::Accepted => {}
            _ => return Ok(receipt),
        }
        let id = &receipt.request.delivery_id;
        if self.inner.clock.now().0 > receipt.hold_deadline.0 {
            return self.transition(
                id,
                ReceiptState::NotSent {
                    reason: NotSentReason::RecheckUnavailable,
                },
            );
        }
        if receipt.request.class == DeliveryClass::Queue && !Self::idle(state) {
            return Ok(receipt);
        }
        if !self
            .inner
            .options
            .admission
            .admitted(&state.checkpoint.handle.native_id)
        {
            return Err(RunnerError::NotAdmitted);
        }
        // Currentness is checked at the actual handoff, not at
        // initial acceptance while a module-held queue item may wait for minutes (§5).
        let current = tokio::time::timeout(
            self.inner.options.currentness_timeout,
            self.inner.currentness.still_current(
                id,
                &receipt.request.session,
                receipt.request.class,
            ),
        )
        .await;
        let expired = self.inner.clock.now().0 > receipt.hold_deadline.0;
        match current {
            Ok(Ok(false)) => {
                return self.transition(
                    id,
                    ReceiptState::NotSent {
                        reason: NotSentReason::NoLongerCurrent,
                    },
                )
            }
            Ok(Ok(true)) if !expired => {}
            _ if expired => {
                return self.transition(
                    id,
                    ReceiptState::NotSent {
                        reason: NotSentReason::RecheckUnavailable,
                    },
                )
            }
            _ => return Ok(receipt),
        }
        if !self
            .inner
            .options
            .admission
            .admitted(&state.checkpoint.handle.native_id)
        {
            return Err(RunnerError::NotAdmitted);
        }
        let Ok(snapshot) = entries(state).await else {
            return Ok(receipt);
        };
        let rpc_id = format!("delivery-{:032x}", rand::random::<u128>());
        let leaf = snapshot
            .last()
            .and_then(|entry| entry["id"].as_str())
            .map(str::to_owned);
        state.checkpoint.anchors.insert(
            id.clone(),
            Anchor {
                leaf,
                rpc_id: rpc_id.clone(),
                result: None,
                ambiguous: false,
            },
        );
        // Unlike Pi's started/queued/handled reply, OMP admission has no disposition
        // (design §4.3). Reserve activity before sending, including no-agent-start prompts.
        if !state.checkpoint.busy {
            state.checkpoint.status = None;
            state.checkpoint.last_stop = None;
            state.checkpoint.interrupt = false;
        }
        state.checkpoint.busy = true;
        state.checkpoint.settle = false;
        state.checkpoint.no_run_settle = false;
        self.save(state)?;
        let handed = self.transition(id, ReceiptState::HandedToHost)?;
        let command = Command::Prompt {
            message: if receipt.request.origin == DeliveryOrigin::SystemNotice {
                format!("{NOTICE_COMMAND} {}", id.0)
            } else {
                receipt.request.text.clone()
            },
            // OMP bare idle steer/follow_up also wake it (§4.3); prompt+behavior avoids
            // a client-side busy/idle race and uses the same path for idle and busy sends.
            behavior: if receipt.request.class == DeliveryClass::Queue {
                StreamingBehavior::FollowUp
            } else {
                StreamingBehavior::Steer
            },
        };
        match state
            .rpc
            .call(&rpc_id, &command, self.inner.options.rpc_timeout)
            .await
        {
            Ok(Reply::Accepted) => Ok(handed),
            Ok(Reply::Refused(_)) => {
                state.checkpoint.anchors.remove(id);
                state.checkpoint.no_run_settle = !state.checkpoint.turn_open;
                self.save(state)?;
                self.transition(
                    id,
                    ReceiptState::NotSent {
                        reason: NotSentReason::AdapterRefused {
                            refusal: DeliverError::TransportUnavailable,
                        },
                    },
                )
            }
            _ => self.unknown(&handed),
        }
    }
    /// Exact persisted rows only. Two possible rows or two outstanding equal person texts
    /// cannot identify one send; OMP has no idempotency key (design §5).
    pub(super) async fn check_outstanding(
        &self,
        state: &mut Session,
        final_read: bool,
    ) -> Result<(), RunnerError> {
        let snapshot = match entries(state).await {
            Ok(snapshot) => snapshot,
            Err(_) => {
                if final_read {
                    for receipt in self.receipts(state)? {
                        self.unknown(&receipt)?;
                    }
                }
                return Ok(());
            }
        };
        let receipts = self.receipts(state)?;
        let mut texts = BTreeMap::<&str, usize>::new();
        for receipt in &receipts {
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
                *texts.entry(&receipt.request.text).or_default() += 1;
            }
        }
        for receipt in &receipts {
            if !matches!(
                receipt.state,
                ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
            ) {
                continue;
            }
            let id = &receipt.request.delivery_id;
            let Some(anchor) = state.checkpoint.anchors.get(id).cloned() else {
                continue;
            };
            let Ok(rows) = after(&snapshot, anchor.leaf.as_deref()) else {
                self.unknown(receipt)?;
                continue;
            };
            let candidates: Vec<_> = rows
                .iter()
                .filter(|entry| match receipt.request.origin {
                    DeliveryOrigin::Person => {
                        entry["type"] == "message"
                            && entry["message"]["role"] == "user"
                            && text_of(&entry["message"]["content"]).as_deref()
                                == Some(&receipt.request.text)
                    }
                    DeliveryOrigin::SystemNotice => {
                        entry["type"] == "custom_message"
                            && entry["customType"] == NOTICE_CUSTOM_TYPE
                            && entry["details"]["delivery_id"] == id.0
                    }
                })
                .collect();
            let twin = receipt.request.origin == DeliveryOrigin::Person
                && texts
                    .get(receipt.request.text.as_str())
                    .is_some_and(|count| *count > 1);
            let exact = !anchor.ambiguous
                && candidates.len() == 1
                && !twin
                && (receipt.request.origin == DeliveryOrigin::Person
                    || text_of(&candidates[0]["content"]).as_deref()
                        == Some(&receipt.request.text));
            if exact {
                let entry = candidates[0]["id"]
                    .as_str()
                    .ok_or(RunnerError::InvalidResponse)?;
                self.transition(
                    id,
                    ReceiptState::Landed {
                        via: if receipt.request.class == DeliveryClass::Queue {
                            LandedVia::Emulated
                        } else {
                            LandedVia::Native
                        },
                        evidence: LandedEvidence::HostHistory {
                            message_id: MessageId(entry.into()),
                        },
                    },
                )?;
                self.emit(
                    state,
                    AdapterEventKind::DeliveryLanded {
                        delivery_id: id.clone(),
                    },
                )?;
            } else if final_read || !candidates.is_empty() {
                if !candidates.is_empty() || twin {
                    state.checkpoint.anchors.get_mut(id).unwrap().ambiguous = true;
                }
                self.unknown(receipt)?;
                // Keep uncertain anchors, including after restart. Never let a later pass
                // turn one of two indistinguishable sends into a unique match.
            }
        }
        self.save(state)
    }
    pub(super) async fn drain(&self, state: &mut Session) -> Result<(), RunnerError> {
        for receipt in self.receipts(state)? {
            if receipt.state == ReceiptState::Accepted {
                self.drive(state, receipt).await?;
            }
        }
        Ok(())
    }
}
