//! Pi has no turn ID, so the runner opens one at the first `agent_start` and closes it only
//! after `agent_settled` agrees that the host is idle with no queued work. The last assistant
//! `stopReason` and the settle's aborted flag determine the outcome. On child exit, buffered
//! events are drained first, then any delivery whose history can no longer be read stays
//! uncertain; this host behavior is recorded in
//! `.cortexkit/internal-docs/investigations/harness-step3-pi.md` §2.5 and §4.2, re-measured for
//! Pi 1.3.0 in `.cortexkit/internal-docs/investigations/harness-pi-1.3.0.md`.
use super::*;
use crate::rpc::Events;

/// The turn outcome rule: an aborted settle is an interrupt; otherwise the newest
/// assistant `stopReason` decides. `agent_settled` itself carries no outcome, and a
/// provider failure settles with `aborted:false`.
pub(super) fn outcome(aborted: bool, last_stop: Option<&str>) -> TurnOutcome {
    if aborted {
        return TurnOutcome::Interrupted;
    }
    match last_stop {
        Some("stop") => TurnOutcome::Succeeded,
        Some("aborted") => TurnOutcome::Interrupted,
        // `error`, `length`, and a run that ended with no assistant answer at all.
        _ => TurnOutcome::Failed,
    }
}

fn usage(message: &Value) -> Option<ProviderUsage> {
    let usage = message.get("usage")?;
    Some(ProviderUsage {
        input_tokens: usage["input"].as_u64()?,
        output_tokens: usage["output"].as_u64()?,
        cache_read_tokens: usage["cacheRead"].as_u64(),
        cache_write_tokens: usage["cacheWrite"].as_u64(),
    })
}

fn process_is_still_ours(recorded: &thalamus_harness::process_identity::ProcessIdentity) -> bool {
    matches!(
        thalamus_harness::process_identity::read_identity(recorded.pid),
        Ok(Some(current)) if current == *recorded
    )
}

impl Runner {
    pub(super) fn turn_id(state: &Session) -> TurnId {
        TurnId(format!(
            "{}:{}",
            state.checkpoint.handle.id.0, state.checkpoint.epoch
        ))
    }

    /// Pi has no turn id. One is allocated at the first `agent_start` after a confirmed
    /// settle (or at a `started` disposition, whichever the runner sees first) and every
    /// run joined before the next confirmed settle keeps it.
    pub(super) fn open_turn(&self, state: &mut Session) -> Result<(), RunnerError> {
        if state.checkpoint.turn_open {
            return Ok(());
        }
        state.checkpoint.turn_start_cursor = state.checkpoint.cursor.clone();
        state.checkpoint.turn_open = true;
        state.checkpoint.epoch += 1;
        state.checkpoint.last_stop = None;
        let turn_id = Self::turn_id(state);
        self.emit(state, AdapterEventKind::TurnStarted { turn_id })
    }

    pub(super) fn close_turn(
        &self,
        state: &mut Session,
        outcome: TurnOutcome,
    ) -> Result<(), RunnerError> {
        if !state.checkpoint.turn_open {
            return Ok(());
        }
        state.checkpoint.turn_open = false;
        state.checkpoint.finished = Some(read_surface::Finished {
            start: state.checkpoint.turn_start_cursor.clone(),
            end: state.checkpoint.cursor.clone(),
            turn: thalamus_harness::read_surface::LastTurn {
                outcome,
                ended_at_ms: self.inner.clock.now().0,
            },
        });
        state.checkpoint.settle = None;
        let turn_id = Self::turn_id(state);
        self.emit(state, AdapterEventKind::TurnEnded { turn_id, outcome })
    }

    pub(super) async fn pump(
        self,
        session: Arc<AsyncMutex<Session>>,
        mut events: Events,
        mut exited: Pin<Box<dyn Future<Output = ExitReason> + Send>>,
        process_identity: Option<thalamus_harness::process_identity::ProcessIdentity>,
    ) {
        let mut open = true;
        let reason = loop {
            tokio::select! {
                biased;
                event = events.next(), if open => match event {
                    Some(event) => {
                        let mut state = session.lock().await;
                        if state.closed || state.gone {
                            continue;
                        }
                        // A failed ledger write leaves the receipt as it was; maintenance and
                        // the next settle retry from durable state.
                        let _ = self.on_event(&mut state, event).await;
                    }
                    None => {
                        open = false;
                        if process_identity.as_ref().is_some_and(process_is_still_ours) {
                            break ExitReason::TransportLost;
                        }
                    }
                },
                reason = &mut exited => break reason,
            }
        };
        // Records already read before the exit still describe this child; apply them first.
        while open {
            match tokio::time::timeout(Duration::from_millis(200), events.next()).await {
                Ok(Some(event)) => {
                    let mut state = session.lock().await;
                    if !state.closed && !state.gone {
                        let _ = self.on_event(&mut state, event).await;
                    }
                }
                _ => open = false,
            }
        }
        let mut state = session.lock().await;
        let _ = self.on_exit(&mut state, reason);
    }

    async fn on_event(&self, state: &mut Session, event: Value) -> Result<(), RunnerError> {
        match event["type"].as_str().unwrap_or_default() {
            "agent_start" => {
                // A new run after an unconfirmed settle continues the same turn: Pi ran a
                // prompt it deferred during `agent_settled`, or started its own work.
                state.checkpoint.settle = None;
                self.open_turn(state)?;
                self.report_liveness(state, ReportedLiveness::Active);
                self.save(state)
            }
            "message_end" => {
                let message = &event["message"];
                match message["role"].as_str() {
                    Some("assistant") => {
                        state.checkpoint.last_stop =
                            message["stopReason"].as_str().map(str::to_owned);
                        self.save(state)?;
                    }
                    Some("user" | "custom") => {
                        // Pi emits message_end before persisting the entry, so this read may
                        // not see it yet; the settle check is the one that decides absence.
                        self.check_outstanding(state, false).await?;
                    }
                    _ => {}
                }
                self.advance_cursor(state).await
            }
            "tool_execution_start" => self.emit(
                state,
                AdapterEventKind::ToolStarted {
                    call_id: event["toolCallId"].as_str().unwrap_or_default().into(),
                    tool: event["toolName"].as_str().unwrap_or_default().into(),
                },
            ),
            "tool_execution_end" => self.emit(
                state,
                AdapterEventKind::ToolEnded {
                    call_id: event["toolCallId"].as_str().unwrap_or_default().into(),
                    succeeded: event["isError"] != true,
                },
            ),
            "agent_settled" => {
                state.checkpoint.settle = Some(event["aborted"] == true);
                self.save(state)?;
                self.confirm_settle(state).await
            }
            // Compaction ends with a compaction event and a drained queue with `queue_update`. A
            // settle that `get_state` showed still busy with that work can be confirmed now.
            "compaction_end" | "auto_compaction_end" | "queue_update" => {
                self.confirm_settle(state).await
            }
            _ => Ok(()),
        }
    }

    /// End the turn only when `get_state` agrees Pi is idle with nothing queued. A prompt
    /// arriving while Pi emits `agent_settled` is deferred and run afterwards, and an
    /// extension can start work after settle; either keeps the turn open.
    pub(super) async fn confirm_settle(&self, state: &mut Session) -> Result<(), RunnerError> {
        let Some(aborted) = state.checkpoint.settle else {
            return Ok(());
        };
        let Ok(response) = self.call(state, &Command::GetState).await else {
            return Ok(());
        };
        let data = &response.data;
        if !response.success
            || data["isStreaming"] != false
            || data["isCompacting"] == true
            || data["pendingMessageCount"].as_u64() != Some(0)
        {
            return Ok(());
        }
        state.checkpoint.settle = None;
        self.advance_cursor(state).await?;
        if state.checkpoint.turn_open {
            // Landing is decided before the turn is reported over, so core sees each
            // delivery's receipt ahead of the turn it belonged to.
            self.check_outstanding(state, true).await?;
            let outcome = outcome(aborted, state.checkpoint.last_stop.as_deref());
            self.close_turn(state, outcome)?;
            self.emit(state, AdapterEventKind::Idle)?;
        } else {
            self.check_outstanding(state, true).await?;
            self.save(state)?;
        }
        self.report_liveness(state, ReportedLiveness::Idle);
        self.drain(state).await
    }

    /// Announce entries appended since the cursor as `message_appended`.
    pub(super) async fn advance_cursor(&self, state: &mut Session) -> Result<(), RunnerError> {
        let since = state.checkpoint.cursor.clone();
        let (entries, leaf) = match self.entries_since(state, since.as_deref()).await {
            Ok(read) => read,
            // The cursor entry vanished (another branch or session file); restart from the
            // current leaf instead of replaying the whole history.
            Err(delivery::EntriesError::UnknownAnchor) => {
                if let Ok((_, leaf)) = self.entries_since(state, None).await {
                    state.checkpoint.cursor = leaf;
                    self.save(state)?;
                }
                return Ok(());
            }
            Err(delivery::EntriesError::Transport) => return Ok(()),
        };
        for entry in &entries {
            let Some(id) = entry["id"].as_str() else {
                continue;
            };
            if matches!(entry["type"].as_str(), Some("message" | "custom_message")) {
                self.emit(
                    state,
                    AdapterEventKind::MessageAppended {
                        message_id: MessageId(id.into()),
                        usage: usage(&entry["message"]),
                    },
                )?;
            }
            state.checkpoint.cursor = Some(id.into());
        }
        if entries.is_empty() && leaf.is_some() {
            state.checkpoint.cursor = leaf;
        }
        self.save(state)
    }

    /// `pump` uses the launcher's wait status or the recorded process identity after RPC EOF;
    /// it never derives an exit cause from diagnostic text.
    fn on_exit(&self, state: &mut Session, reason: ExitReason) -> Result<(), RunnerError> {
        if state.gone {
            return Ok(());
        }
        state.gone = true;
        self.report_liveness(state, ReportedLiveness::Gone);
        if state.closed {
            return Ok(());
        }
        // History can no longer be read from this child. Pi's queue was memory-only, so a
        // later resume decides from the anchors; until then each stays uncertain.
        for receipt in self.receipts(&state.checkpoint.handle.id)? {
            if receipt.state == ReceiptState::HandedToHost {
                self.unknown(&receipt)?;
            }
        }
        self.close_turn(state, TurnOutcome::Failed)?;
        self.emit(state, AdapterEventKind::HostExited { reason })
    }

    /// One maintenance pass: expire held deliveries, probe liveness while work is
    /// outstanding, retry an unconfirmed settle and hand over what became deliverable.
    /// Runs on `maintenance_interval`, and can be driven directly when that is off.
    pub async fn tick(&self, handle: &SessionHandle) -> Result<(), RunnerError> {
        let mut state = self.locked(handle).await?;
        if state.gone {
            return Err(RunnerError::Gone);
        }
        let receipts = self.receipts(&handle.id)?;
        let now = self.inner.clock.now();
        for receipt in &receipts {
            // Expiry does not depend on Pi answering; a dead pipe must not hold forever.
            if receipt.state == ReceiptState::Accepted && now.0 > receipt.hold_deadline.0 {
                self.transition(
                    &receipt.request.delivery_id,
                    ReceiptState::NotSent {
                        reason: NotSentReason::RecheckUnavailable,
                    },
                )?;
            }
        }
        let outstanding = state.checkpoint.turn_open
            || state.checkpoint.settle.is_some()
            || receipts
                .iter()
                .any(|r| matches!(r.state, ReceiptState::Accepted | ReceiptState::HandedToHost));
        if !outstanding {
            return Ok(());
        }
        let probe = state
            .rpc
            .call(&Command::GetState, self.inner.options.liveness_window)
            .await;
        match probe {
            Ok(response) if response.success => {
                let streaming = response.data["isStreaming"] == true;
                let reported = if streaming || state.checkpoint.turn_open {
                    ReportedLiveness::Active
                } else {
                    ReportedLiveness::Idle
                };
                self.report_liveness(&mut state, reported);
            }
            _ => {
                self.window_elapsed(&mut state);
                return Ok(());
            }
        }
        self.confirm_settle(&mut state).await?;
        self.check_outstanding(&mut state, false).await?;
        if Self::idle(&state) {
            self.drain(&mut state).await?;
        }
        Ok(())
    }
}
