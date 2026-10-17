//! Turn lifecycle from Codex notifications, and interruption. A turn ends only on a
//! `turn/completed` for the running turn with a terminal status; at that point handed-over
//! deliveries are settled from history and held queue work is rechecked and handed over.
use super::*;

fn outcome(status: &Value) -> Option<TurnOutcome> {
    match status.as_str()? {
        "completed" => Some(TurnOutcome::Succeeded),
        "interrupted" => Some(TurnOutcome::Interrupted),
        "failed" => Some(TurnOutcome::Failed),
        _ => None,
    }
}

impl Runner {
    /// Wait for and process one event from the session's process. A wait that reaches
    /// `turn_event_timeout` marks the session lapsed and leaves the process running: a
    /// stalled model stream is not proof the app-server died.
    pub(super) fn next(&self, state: &mut Session) -> Result<(), RunnerError> {
        let event = state.conn.next_event(self.inner.options.turn_event_timeout);
        match event {
            Ok(event) => {
                if state.checkpoint.active_turn.is_some() {
                    self.report_liveness(state, ReportedLiveness::Active);
                }
                self.process(state, event)
            }
            Err(EventError::Timeout) => {
                self.window_elapsed(state);
                Err(RunnerError::Timeout)
            }
            Err(EventError::Gone(reason)) => self.host_gone(state, &reason),
        }
    }

    fn process(&self, state: &mut Session, event: Event) -> Result<(), RunnerError> {
        let thread = state.checkpoint.handle.native_id.0.clone();
        match event {
            Event::Notification { method, params } => {
                if params["threadId"] != thread.as_str() {
                    return Ok(());
                }
                match method.as_str() {
                    "turn/started" => {
                        if let Some(turn) = params["turn"]["id"].as_str() {
                            self.open_turn(state, turn)?;
                        }
                    }
                    "item/started" | "item/completed"
                        if params["item"]["type"] == "userMessage" =>
                    {
                        if let Some(client) = params["item"]["clientId"].as_str() {
                            self.observe_user_item(state, client)?;
                        }
                    }
                    "turn/completed" => {
                        let turn = params["turn"]["id"].as_str();
                        let outcome = outcome(&params["turn"]["status"]);
                        if let (Some(turn), Some(outcome)) = (turn, outcome) {
                            self.end_turn(state, turn, outcome)?;
                        }
                    }
                    _ => {}
                }
                Ok(())
            }
            Event::ServerRequest { id, kind, .. } => {
                // Approvals and questions are not routed to module asks yet. Refuse each one
                // explicitly so the turn does not wait forever, and never approve anything.
                let refusal = match kind {
                    ReverseKind::CommandApproval | ReverseKind::FileApproval => {
                        json!({"decision": "decline"})
                    }
                    ReverseKind::PermissionsApproval => json!({"permissions": {}, "scope": "turn"}),
                    ReverseKind::McpElicitation => json!({"action": "decline"}),
                    ReverseKind::UserInput => json!({"answers": {}}),
                };
                if let Err(error) = state
                    .conn
                    .answer(&id, refusal, self.inner.options.rpc_timeout)
                {
                    if !state.conn.alive() {
                        self.host_gone(state, error.reason())?;
                    }
                }
                Ok(())
            }
            // Replies are correlated by the connection's own call.
            Event::Reply { .. } | Event::Error { .. } => Ok(()),
        }
    }

    pub(super) fn open_turn(&self, state: &mut Session, turn: &str) -> Result<(), RunnerError> {
        if state.checkpoint.active_turn.as_deref() == Some(turn) {
            return Ok(());
        }
        state.checkpoint.active_turn = Some(turn.to_owned());
        self.report_liveness(state, ReportedLiveness::Active);
        self.emit(
            state,
            AdapterEventKind::TurnStarted {
                turn_id: TurnId(turn.to_owned()),
            },
        )
    }

    fn end_turn(
        &self,
        state: &mut Session,
        turn: &str,
        outcome: TurnOutcome,
    ) -> Result<(), RunnerError> {
        if state.checkpoint.active_turn.as_deref() != Some(turn) {
            return Ok(());
        }
        let interrupt_won = outcome == TurnOutcome::Interrupted
            && state.checkpoint.interrupting.as_deref() == Some(turn);
        state.checkpoint.active_turn = None;
        state.checkpoint.interrupting = None;
        self.report_liveness(state, ReportedLiveness::Idle);
        self.emit(
            state,
            AdapterEventKind::TurnEnded {
                turn_id: TurnId(turn.to_owned()),
                outcome,
            },
        )?;
        self.emit(state, AdapterEventKind::Idle)?;
        // A steer Codex accepted but had not consumed when the turn ended is settled only
        // from history: `landed` if its client id is there, otherwise `outcome_unknown`,
        // never `withdrawn_by_interrupt`. Codex does not drop such input reliably: its own
        // test `abort_empty_active_turn_preserves_pending_input`
        // (codex-rs/core/src/session/tests.rs) keeps pending input across an abort, so it
        // can still land in a later turn, where its user item lands the receipt.
        self.settle_from_history(state)?;
        if interrupt_won {
            self.withdraw_held(state)?;
        }
        self.drain(state)
    }

    /// Interrupt the running turn. The intent and its target turn are saved first. If the
    /// correlated terminal event says `interrupted`, the interrupt won and deliveries still
    /// held by the module are withdrawn; if the turn finished first, they are handed over
    /// as usual. A lost connection is not proof of interruption and withdraws nothing.
    pub fn interrupt_session(&self, handle: &SessionHandle) -> Result<(), RunnerError> {
        self.with_session(handle, |state| {
            if state.gone {
                return Err(RunnerError::Gone);
            }
            let Some(turn) = state.checkpoint.active_turn.clone() else {
                return Ok(());
            };
            state.checkpoint.interrupting = Some(turn.clone());
            self.save(state)?;
            let thread = state.checkpoint.handle.native_id.0.clone();
            let reply = state.conn.call(
                Method::TurnInterrupt,
                json!({"threadId": thread, "turnId": turn}),
                self.inner.options.rpc_timeout,
            );
            match reply {
                // A refusal means the turn had already ended; its terminal event decides.
                Ok(_) | Err(CallError::Rejected { .. } | CallError::Refused(_)) => {}
                // Losing the process does not prove the turn was interrupted, so nothing is
                // withdrawn.
                Err(error @ (CallError::Unavailable(_) | CallError::Uncertain(_))) => {
                    self.host_gone(state, error.reason())?;
                    return Err(RunnerError::Transport);
                }
            }
            while !state.gone && state.checkpoint.active_turn.as_deref() == Some(turn.as_str()) {
                self.next(state)?;
            }
            if state.gone {
                return Err(RunnerError::Gone);
            }
            Ok(())
        })
    }

    /// End this attachment: deliveries handed to the process become `outcome_unknown`,
    /// held ones stay accepted for a later resume, and the process group is stopped.
    pub fn close(&self, handle: &SessionHandle) -> Result<(), RunnerError> {
        self.with_session(handle, |state| {
            for receipt in self.receipts(&handle.id)? {
                if receipt.state == ReceiptState::HandedToHost {
                    self.transition(&receipt.request.delivery_id, ReceiptState::OutcomeUnknown)?;
                }
            }
            state.closed = true;
            state.conn.stop();
            self.save(state)
        })
    }
}
