use super::*;

impl<W: AsyncWrite + Unpin + Send + 'static> Actor<W> {
    fn ledger_error(e: impl fmt::Display) -> RunnerError {
        RunnerError::Ledger(e.to_string())
    }

    pub(super) fn record(&self, id: &DeliveryId) -> Result<Receipt, RunnerError> {
        self.seams
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .record(id)
            .map_err(Self::ledger_error)?
            .ok_or_else(|| RunnerError::Ledger("missing accepted receipt".into()))
    }
    fn receipts(&self) -> Result<Vec<Receipt>, RunnerError> {
        self.seams
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .session_receipts(&self.session)
            .map_err(Self::ledger_error)
    }
    pub(super) fn transition(
        &self,
        id: &DeliveryId,
        to: ReceiptState,
    ) -> Result<Receipt, RunnerError> {
        self.seams
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .transition(id, to, self.seams.clock.now())
            .map_err(Self::ledger_error)
    }
    pub(super) fn busy(&self) -> bool {
        self.turns.open || self.turns.outstanding()
    }

    pub(super) async fn deliver(
        &mut self,
        request: DeliveryRequest,
    ) -> Result<Receipt, RunnerError> {
        if request.session != self.session {
            return Err(RunnerError::WrongSession);
        }
        if self.gone {
            return Err(RunnerError::Gone);
        }
        let receipt = self
            .seams
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .accept(request, self.seams.clock.now())
            .map_err(Self::ledger_error)?
            .receipt;
        self.drive(receipt).await
    }

    async fn drive(&mut self, receipt: Receipt) -> Result<Receipt, RunnerError> {
        let id = &receipt.request.delivery_id;
        match receipt.state {
            ReceiptState::Landed { .. } | ReceiptState::NotSent { .. } => return Ok(receipt),
            ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown => {
                self.reconcile(&receipt)?;
                let current = self.record(id)?;
                if !matches!(current.state, ReceiptState::HandedToHost) {
                    return Ok(current);
                }
                let uuid = prompt_uuid(id);
                // A lifecycle frame proves the CLI received this prompt. An untracked prompt
                // may belong to a previous process, whose queued commands may replay on resume.
                if self
                    .turns
                    .prompts
                    .get(&uuid)
                    .is_none_or(|p| p.seen_lifecycle)
                {
                    return Ok(current);
                }
                // Retry only an unacknowledged write from this live actor. After death, the CLI
                // may replay a saved queue-operation record even without a stored user row.
                self.write_delivery(&receipt).await?;
                return self.record(id);
            }
            ReceiptState::Accepted => {}
        }
        if self.seams.clock.now().0 >= receipt.hold_deadline.0 {
            return self.transition(
                id,
                ReceiptState::NotSent {
                    reason: NotSentReason::RecheckUnavailable,
                },
            );
        }
        if (receipt.request.class == DeliveryClass::Queue && self.busy())
            || self.compact_uuid.is_some()
        {
            return Ok(receipt);
        }
        if self.compact_pending && !self.busy() {
            self.write_compact().await?;
            return Ok(receipt);
        }
        let checked = tokio::time::timeout(
            self.options.currentness_timeout,
            self.seams
                .currentness
                .still_current(id, &self.session, receipt.request.class),
        )
        .await;
        if self.seams.clock.now().0 >= receipt.hold_deadline.0 {
            return self.transition(
                id,
                ReceiptState::NotSent {
                    reason: NotSentReason::RecheckUnavailable,
                },
            );
        }
        match checked {
            Ok(Ok(true)) => {}
            Ok(Ok(false)) => {
                return self.transition(
                    id,
                    ReceiptState::NotSent {
                        reason: NotSentReason::NoLongerCurrent,
                    },
                )
            }
            _ => return Ok(receipt),
        }
        if !self.seams.admission.admitted(&self.native_id) {
            return self.transition(
                id,
                ReceiptState::NotSent {
                    reason: NotSentReason::AdapterRefused {
                        refusal: thalamus_harness::contract::DeliverError::NotAdmitted,
                    },
                },
            );
        }
        // Record the send key and HandedToHost before writing. If a partial pipe write fails,
        // reconciliation must know that the CLI may already have received the prompt.
        self.seams
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .bind_host_metadata(
                id,
                HostDeliveryMetadata {
                    encoding: "claude-uuid-v1".into(),
                    message_id: MessageId(prompt_uuid(id).to_string()),
                    part_id: String::new(),
                },
            )
            .map_err(Self::ledger_error)?;
        self.transition(id, ReceiptState::HandedToHost)?;
        self.write_delivery(&receipt).await?;
        self.record(id)
    }

    async fn write_delivery(&mut self, receipt: &Receipt) -> Result<(), RunnerError> {
        let uuid = prompt_uuid(&receipt.request.delivery_id);
        let priority = if self.busy() {
            Some(Priority::Next)
        } else {
            None
        };
        self.turns.wrote(
            uuid,
            Some(receipt.request.delivery_id.0.clone()),
            receipt.request.text.clone(),
        );
        let result = self
            .send(Outbound::User {
                uuid,
                text: receipt.request.text.clone(),
                priority,
                client_composed: receipt.request.origin == DeliveryOrigin::SystemNotice,
            })
            .await;
        if result.is_err() {
            self.transition(&receipt.request.delivery_id, ReceiptState::OutcomeUnknown)?;
            self.exit(false, None)?;
        }
        result
    }

    pub(super) fn reconcile(&self, receipt: &Receipt) -> Result<(), RunnerError> {
        if !matches!(
            receipt.state,
            ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
        ) {
            return Ok(());
        }
        let uuid = prompt_uuid(&receipt.request.delivery_id);
        match self.seams.landing.landing(uuid, &receipt.request.text) {
            Landing::Landed { row } => {
                let via = if receipt.request.class == DeliveryClass::Queue
                    || receipt.request.origin == DeliveryOrigin::SystemNotice
                {
                    LandedVia::Emulated
                } else {
                    LandedVia::Native
                };
                self.transition(
                    &receipt.request.delivery_id,
                    ReceiptState::Landed {
                        via,
                        evidence: LandedEvidence::HostHistory {
                            message_id: row.clone(),
                        },
                    },
                )?;
                self.emit(Event::DeliveryLanded {
                    delivery_id: receipt.request.delivery_id.clone(),
                    row,
                });
            }
            Landing::Conflict if receipt.state == ReceiptState::HandedToHost => {
                self.transition(&receipt.request.delivery_id, ReceiptState::OutcomeUnknown)?;
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) async fn drain(&mut self) -> Result<(), RunnerError> {
        if self.gone {
            return Ok(());
        }
        if self.compact_pending && !self.busy() {
            self.write_compact().await?;
        }
        for receipt in self.receipts()? {
            if receipt.state == ReceiptState::Accepted {
                self.drive(receipt).await?;
            }
        }
        Ok(())
    }

    async fn write_compact(&mut self) -> Result<(), RunnerError> {
        self.compact_pending = false;
        let uuid = Uuid::new_v4();
        self.compact_uuid = Some(uuid);
        self.turns.wrote(uuid, None, "/compact".into());
        // client_composed must be false so the CLI executes /compact as a slash command.
        // Notices use true to prevent expansion from changing their sanitized text.
        self.send(Outbound::User {
            uuid,
            text: "/compact".into(),
            priority: None,
            client_composed: false,
        })
        .await
    }

    pub(super) async fn maintain(&mut self) -> Result<(), RunnerError> {
        if self.gone {
            return Ok(());
        }
        for receipt in self.receipts()? {
            self.reconcile(&receipt)?;
        }
        self.drain().await?;
        let outstanding = self.busy()
            || self.receipts()?.iter().any(|r| {
                matches!(
                    r.state,
                    ReceiptState::Accepted
                        | ReceiptState::HandedToHost
                        | ReceiptState::OutcomeUnknown
                )
            });
        if !outstanding {
            self.ping = None;
            return Ok(());
        }
        let now = self.seams.clock.now();
        if let Some((_, sent)) = &self.ping {
            if now.0.saturating_sub(sent.0) >= self.options.liveness_timeout.as_millis() as u64 {
                self.live(Liveness::Lapsed);
            }
        } else if now.0.saturating_sub(self.last_ping.0)
            >= self.options.ping_interval.as_millis() as u64
        {
            let request_id = self.control_id();
            self.send(Outbound::ContextUsage {
                request_id: request_id.clone(),
            })
            .await?;
            self.ping = Some((request_id, now));
            self.last_ping = now;
        }
        Ok(())
    }

    pub(super) fn exit(
        &mut self,
        confirmed: bool,
        reason: Option<ExitReason>,
    ) -> Result<(), RunnerError> {
        if !self.gone {
            self.gone = true;
            self.live(Liveness::Gone);
            if self.turns.open || self.turns.outstanding() {
                self.emit(Event::TurnEnded {
                    epoch: self.turns.epoch,
                    outcome: Outcome::Failed(Failure::HostExited),
                });
                self.turns.open = false;
            }
            for (_, task) in self.permissions.drain() {
                task.abort();
            }
        }
        if let Some(reason) = reason.filter(|_| !self.host_exit_emitted) {
            self.emit(Event::HostExited { reason });
            self.host_exit_emitted = true;
        }
        for receipt in self.receipts()? {
            self.reconcile(&receipt)?;
            let current = self.record(&receipt.request.delivery_id)?;
            if current.state == ReceiptState::HandedToHost {
                // No matching user/attachment row does not prove the delivery was lost:
                // the CLI may still replay its saved queue-operation record on resume.
                self.transition(&current.request.delivery_id, ReceiptState::OutcomeUnknown)?;
            } else if confirmed && current.state == ReceiptState::Accepted {
                self.transition(
                    &current.request.delivery_id,
                    ReceiptState::NotSent {
                        reason: NotSentReason::HostExitedBeforeLanding,
                    },
                )?;
            }
        }
        Ok(())
    }
}
