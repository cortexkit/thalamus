use super::*;

impl Runner {
    fn turn_id(state: &Session) -> TurnId {
        TurnId(format!(
            "{}:{}",
            state.checkpoint.handle.id.0, state.checkpoint.epoch
        ))
    }
    fn open_turn(&self, state: &mut Session) -> Result<(), RunnerError> {
        if state.checkpoint.turn_open {
            return Ok(());
        }
        state.checkpoint.turn_open = true;
        state.checkpoint.epoch += 1;
        self.emit(
            state,
            AdapterEventKind::TurnStarted {
                turn_id: Self::turn_id(state),
            },
        )
    }
    pub(super) async fn pump(
        self,
        session: Arc<AsyncMutex<Session>>,
        mut events: Events,
        mut exited: Pin<Box<dyn Future<Output = ExitReason> + Send>>,
    ) {
        let reason = loop {
            tokio::select! {
                biased;
                frame = events.next() => match frame {
                    Some(frame) => { let mut state = session.lock().await; if !state.closed && !state.gone { let _ = self.on_event(&mut state, frame).await; } },
                    None => break tokio::time::timeout(Duration::from_millis(20), &mut exited).await.unwrap_or(ExitReason::TransportLost),
                },
                reason = &mut exited => break reason,
            }
        };
        // Child wait status, never diagnostic prose, determines the exit reason (§4.3).
        // Do not apply buffered events as landing evidence after loss: reopen native JSONL.
        let mut state = session.lock().await;
        if state.closed || state.gone {
            return;
        }
        state.gone = true;
        let _ = self.check_outstanding(&mut state, true).await;
        for receipt in self.receipts(&state).unwrap_or_default() {
            let _ = self.unknown(&receipt);
        }
        state.checkpoint.busy = false;
        // A host exit is not session_settled and cannot synthesize a turn end.
        let _ = self.emit(&mut state, AdapterEventKind::HostExited { reason });
    }
    async fn on_event(&self, state: &mut Session, event: Frame) -> Result<(), RunnerError> {
        match event {
            Frame::Other(value) if value["type"] == "tool_execution_end" => self.emit(
                state,
                AdapterEventKind::ToolEnded {
                    call_id: value["toolCallId"].as_str().unwrap_or_default().into(),
                    succeeded: value["isError"] != true,
                },
            ),
            Frame::Other(value) if value["type"] == "tool_execution_start" => self.emit(
                state,
                AdapterEventKind::ToolStarted {
                    call_id: value["toolCallId"].as_str().unwrap_or_default().into(),
                    tool: value["toolName"].as_str().unwrap_or_default().into(),
                },
            ),
            Frame::Other(value) if value["type"] == "agent_start" => {
                state.checkpoint.settle = false;
                state.checkpoint.no_run_settle = false;
                state.checkpoint.busy = true;
                self.open_turn(state)
            }
            Frame::MessageEnd { message } => {
                if message["role"] == "assistant" {
                    state.checkpoint.last_stop = message["stopReason"].as_str().map(str::to_owned);
                }
                // The streaming UI's msg-N ids are not stored entry ids. Never use them as
                // history read positions or as proof that delivery text was persisted (§5).
                self.check_outstanding(state, false).await?;
                self.advance_cursor(state).await
            }
            Frame::PromptResult(result) => {
                let Some((_, anchor)) = state
                    .checkpoint
                    .anchors
                    .iter_mut()
                    .find(|(_, anchor)| anchor.rpc_id == result.id)
                else {
                    return Ok(());
                };
                anchor.result = Some(result.status.clone());
                state.checkpoint.status = Some(result.status);
                self.save(state)?;
                // §4.3 / §11: local commands and early hook aborts may never emit agent_start.
                // Close their delivery as unknown if no exact persisted landing exists. No
                // agent turn occurred, so do not invent TurnStarted or TurnEnded for them.
                self.check_outstanding(state, false).await?;
                for receipt in self.receipts(state)? {
                    if state
                        .checkpoint
                        .anchors
                        .get(&receipt.request.delivery_id)
                        .is_some_and(|anchor| anchor.rpc_id == result.id)
                    {
                        self.unknown(&receipt)?;
                    }
                }
                // A per-prompt result is not session settlement (§4.3). Only the no-run
                // case may release activity here, and only with independent state confirmation.
                if result.session_settled && !state.checkpoint.turn_open {
                    state.checkpoint.no_run_settle = true;
                    self.save(state)?;
                    self.confirm_no_run(state).await?;
                }
                Ok(())
            }
            Frame::SessionSettled => {
                state.checkpoint.settle = true;
                self.save(state)?;
                self.confirm_settle(state).await
            }
            // In particular agent_end/turn_end are not whole-session quiescence (§4.3).
            Frame::Other(value)
                if matches!(
                    value["type"].as_str(),
                    Some("queue_update" | "compaction_end" | "auto_compaction_end")
                ) =>
            {
                self.confirm_settle(state).await
            }
            _ => Ok(()),
        }
    }
    async fn quiescent(&self, state: &Session) -> Result<bool, RunnerError> {
        let Reply::State(observed) = self
            .call(state, &Command::GetState)
            .await
            .map_err(|_| RunnerError::Transport)?
        else {
            return Err(RunnerError::InvalidResponse);
        };
        if !Self::valid_state(state, &observed) {
            return Err(RunnerError::NotAdmitted);
        }
        Ok(observed.quiescent())
    }
    async fn confirm_no_run(&self, state: &mut Session) -> Result<(), RunnerError> {
        if !self.quiescent(state).await.unwrap_or(false) {
            return Ok(());
        }
        state.checkpoint.busy = false;
        state.checkpoint.settle = false;
        state.checkpoint.no_run_settle = false;
        self.check_outstanding(state, true).await?;
        self.save(state)?;
        self.drain(state).await
    }
    async fn confirm_settle(&self, state: &mut Session) -> Result<(), RunnerError> {
        if !state.checkpoint.settle || !self.quiescent(state).await.unwrap_or(false) {
            return Ok(());
        }
        self.check_outstanding(state, true).await?;
        self.advance_cursor(state).await?;
        state.checkpoint.settle = false;
        state.checkpoint.busy = false;
        if state.checkpoint.turn_open {
            let outcome = if state.checkpoint.interrupt
                || state.checkpoint.status == Some(PromptStatus::Aborted)
                || state.checkpoint.last_stop.as_deref() == Some("aborted")
            {
                TurnOutcome::Interrupted
            } else if state.checkpoint.status == Some(PromptStatus::Error)
                || state.checkpoint.last_stop.as_deref() != Some("stop")
            {
                TurnOutcome::Failed
            } else {
                TurnOutcome::Succeeded
            };
            state.checkpoint.turn_open = false;
            self.emit(
                state,
                AdapterEventKind::TurnEnded {
                    turn_id: Self::turn_id(state),
                    outcome,
                },
            )?;
            self.emit(state, AdapterEventKind::Idle)?;
        }
        self.save(state)?;
        self.drain(state).await
    }
    pub async fn tick(&self, handle: &SessionHandle) -> Result<(), RunnerError> {
        let mut state = self.locked(handle).await?;
        if state.gone {
            return Err(RunnerError::Gone);
        }
        for receipt in self.receipts(&state)? {
            if receipt.state == ReceiptState::Accepted
                && self.inner.clock.now().0 > receipt.hold_deadline.0
            {
                self.transition(
                    &receipt.request.delivery_id,
                    ReceiptState::NotSent {
                        reason: NotSentReason::RecheckUnavailable,
                    },
                )?;
            }
        }
        self.confirm_settle(&mut state).await?;
        // Retry the exceptional no-run result after a transient busy state or lost probe.
        let no_run_done = !state.checkpoint.turn_open && state.checkpoint.no_run_settle;
        if state.checkpoint.busy && no_run_done {
            self.confirm_no_run(&mut state).await?;
        }
        self.check_outstanding(&mut state, false).await?;
        self.drain(&mut state).await
    }
    pub async fn interrupt_session(&self, handle: &SessionHandle) -> Result<(), RunnerError> {
        let mut state = self.locked(handle).await?;
        if state.gone {
            return Err(RunnerError::Gone);
        }
        state.checkpoint.interrupt = true;
        self.save(&state)?;
        // OMP has no clear_queue. abort_and_restore_queue withdraws queued user input
        // before aborting (design §2.6 / §4.3). Retain its image-bearing records and flags
        // that say images or tail records were omitted, rather than assuming a full list.
        let Reply::Interrupted(restored) = self
            .call(&state, &Command::Interrupt)
            .await
            .map_err(|_| RunnerError::Transport)?
        else {
            return Err(RunnerError::InvalidResponse);
        };
        state.checkpoint.restored.push(restored);
        self.save(&state)?;
        self.check_outstanding(&mut state, false).await?;
        for receipt in self.receipts(&state)? {
            if receipt.state == ReceiptState::Accepted
                && receipt.request.class == DeliveryClass::Queue
            {
                self.transition(
                    &receipt.request.delivery_id,
                    ReceiptState::NotSent {
                        reason: NotSentReason::WithdrawnByInterrupt,
                    },
                )?;
            } else if receipt.state == ReceiptState::HandedToHost {
                // Returned native texts lack delivery ids. Equal texts/images/truncation
                // cannot prove which handed item was withdrawn; keep them unknown (§2.6).
                self.unknown(&receipt)?;
            }
        }
        self.confirm_settle(&mut state).await
    }
}
