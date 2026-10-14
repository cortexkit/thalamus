use super::*;
use protocol_shim::{Frame, LifecycleState};

impl<W: AsyncWrite + Unpin + Send + 'static> Actor<W> {
    pub(super) async fn inbound(&mut self, frame: Inbound) -> Result<(), RunnerError> {
        if self.gone {
            return Ok(());
        }
        match frame {
            Inbound::Lifecycle {
                command_uuid,
                state,
            } => {
                let complete = state == LifecycleState::Completed;
                if self.turns.lifecycle(command_uuid, state) {
                    self.live(Liveness::Active);
                    self.emit(Event::TurnStarted {
                        epoch: self.turns.epoch,
                    });
                }
                if complete {
                    self.landing_hint(command_uuid)?;
                }
            }
            Inbound::Result(result) => {
                for uuid in &result.user_message_uuids {
                    self.landing_hint(*uuid)?;
                }
                self.turns.result(result);
            }
            Inbound::ControlResponse {
                request_id,
                response,
            } => {
                if self.interrupt_request.as_ref() == Some(&request_id) {
                    self.interrupt_request = None;
                    let still_queued = response["response"]["still_queued"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|v| v.as_str()?.parse().ok())
                        .collect();
                    self.emit(Event::InterruptAcknowledged { still_queued });
                }
                if self.ping.as_ref().is_some_and(|(id, _)| id == &request_id)
                    && response["subtype"] == "success"
                {
                    self.ping = None;
                    self.live(if self.turns.open {
                        Liveness::Active
                    } else {
                        Liveness::Idle
                    });
                    if tokens(&response["response"]) >= self.options.compact_threshold {
                        self.compact_pending = true;
                    }
                }
            }
            Inbound::ControlRequest {
                request_id,
                request,
            } => self.permission(request_id, request).await?,
            Inbound::Assistant(frame) | Inbound::User(frame) => self.message(frame),
            Inbound::System(raw) if raw["subtype"] == "compact_boundary" => {
                self.emit(Event::CompactBoundary {
                    uuid: raw["uuid"].as_str().and_then(|s| s.parse().ok()),
                });
            }
            _ => {}
        }
        if let Some((outcome, result)) = self.turns.finish() {
            let compacted = self.compact_uuid.take().is_some();
            if !compacted
                && result
                    .usage
                    .as_ref()
                    .is_some_and(|usage| tokens(usage) >= self.options.compact_threshold)
            {
                self.compact_pending = true;
            }
            self.live(Liveness::Idle);
            self.emit(Event::TurnEnded {
                epoch: self.turns.epoch,
                outcome,
            });
            self.drain().await?;
        }
        Ok(())
    }

    fn landing_hint(&self, uuid: Uuid) -> Result<(), RunnerError> {
        if let Some(prompt) = self.turns.prompts.get(&uuid) {
            if let Some(id) = &prompt.delivery_id {
                let receipt = self.record(&DeliveryId(id.clone()))?;
                // Lifecycle/results are hints only: the transcript is the receipt authority.
                if receipt.request.text == prompt.text {
                    self.reconcile(&receipt)?;
                }
            }
        }
        Ok(())
    }

    fn message(&self, frame: Frame) {
        let owner = frame.raw["agent_id"]
            .as_str()
            .or_else(|| frame.raw["agentID"].as_str())
            .map(|s| AgentRef(s.to_owned()))
            .or_else(|| {
                frame
                    .parent_tool_use_id
                    .as_deref()
                    .and_then(|id| self.owners.owner(id))
            })
            .unwrap_or_else(|| self.options.head.clone());
        if let Some(content) = frame.message["content"].as_array() {
            for block in content {
                match block["type"].as_str() {
                    Some("tool_use") => {
                        if let Some(id) = block["id"].as_str() {
                            self.owners.insert(id.into(), owner.clone());
                            self.emit(Event::ToolStarted {
                                tool_use_id: id.into(),
                                owner: owner.clone(),
                            });
                        }
                    }
                    Some("tool_result") => {
                        if let Some(id) = block["tool_use_id"].as_str() {
                            self.emit(Event::ToolEnded {
                                tool_use_id: id.into(),
                            });
                        }
                    }
                    _ => {}
                }
            }
        }
        self.emit(Event::MessageAppended {
            raw: frame.raw,
            parent_tool_use_id: frame.parent_tool_use_id,
        });
    }

    pub(super) async fn interrupt(&mut self) -> Result<(), RunnerError> {
        let request_id = self.control_id();
        self.send(Outbound::Interrupt {
            request_id: request_id.clone(),
        })
        .await?;
        self.interrupt_request = Some(request_id);
        self.turns.interrupted = self.busy();
        // Interrupt withdraws neither module-held deliveries nor prompts the CLI reports as
        // still queued. They remain pending for turn-end release or transcript reconciliation.
        Ok(())
    }

    async fn permission(
        &mut self,
        request_id: String,
        request: ControlAsk,
    ) -> Result<(), RunnerError> {
        if self.permissions.contains_key(&request_id) {
            return Ok(());
        }
        let raw = &request.raw["request"];
        let name = raw["tool_name"].as_str().unwrap_or_default();
        let id = raw["tool_use_id"].as_str().unwrap_or_default();
        let agent_id = raw["agent_id"]
            .as_str()
            .or_else(|| raw["agentID"].as_str())
            .map(str::to_owned);
        if request.subtype != "can_use_tool" || name == "AskUserQuestion" || id.is_empty() {
            let message = if name == "AskUserQuestion" {
                "Interactive questions are unavailable; ask the person in text."
            } else {
                "Unsupported permission request."
            };
            return self
                .send(Outbound::PermissionAnswer {
                    request_id,
                    decision: PermissionDecision::Deny {
                        message: message.into(),
                    },
                })
                .await;
        }
        self.owners.insert(
            id.into(),
            agent_id
                .as_ref()
                .map(|id| AgentRef(id.clone()))
                .unwrap_or_else(|| self.options.head.clone()),
        );
        let ask = ConsentAsk {
            session: self.session.clone(),
            tool_use_id: id.into(),
            agent_id,
            tool_name: name.into(),
            input: raw["input"].clone(),
            title: raw["title"].as_str().map(str::to_owned),
            description: raw["description"].as_str().map(str::to_owned),
        };
        let consent = self.seams.consent.clone();
        let timeout = self.options.consent_timeout;
        let tx = self.tx.clone();
        let response_id = request_id.clone();
        // Waiting on consent must not block lifecycle frames, interrupts or liveness pings.
        let task = tokio::spawn(async move {
            let decision = tokio::time::timeout(timeout, consent.decide(ask))
                .await
                .unwrap_or_else(|_| PermissionDecision::Deny {
                    message: "Permission deadline expired.".into(),
                });
            if let Some(tx) = tx.upgrade() {
                let _ = tx
                    .send(Command::Permission {
                        request_id: response_id,
                        decision,
                    })
                    .await;
            }
        });
        self.permissions.insert(request_id, task);
        Ok(())
    }
}

fn tokens(usage: &Value) -> u64 {
    if let Some(n) = usage["usedTokens"]
        .as_u64()
        .or_else(|| usage["totalTokens"].as_u64())
    {
        return n;
    }
    [
        "input_tokens",
        "cache_read_input_tokens",
        "cache_creation_input_tokens",
    ]
    .into_iter()
    .map(|key| usage[key].as_u64().unwrap_or(0))
    .fold(0u64, u64::saturating_add)
}
