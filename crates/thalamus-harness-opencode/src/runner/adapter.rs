use super::*;
use tokio_stream::{wrappers::BroadcastStream, StreamExt};

impl Runner {
    async fn admit(
        &self,
        host: &HostHandle,
        native_id: NativeSessionId,
    ) -> Result<SessionHandle, RunnerError> {
        let _admission = self.inner.admission_lock.lock().await;
        if host.harness != HarnessIdentity::Opencode {
            return Err(RunnerError::NotAdmitted);
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        while !self.inner.options.admission.admitted(&native_id) {
            if tokio::time::Instant::now() >= deadline {
                return Err(RunnerError::NotAdmitted);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let id = self.inner.options.session_id.clone().unwrap_or_else(|| {
            SessionId(format!(
                "opencode:{:x}",
                Sha256::digest(format!("{}\0{}", host.id.0, native_id.0).as_bytes())
            ))
        });
        let handle = SessionHandle {
            id,
            host: host.clone(),
            native_id,
        };
        let existing = self
            .inner
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&handle.id)
            .cloned();
        if let Some(existing) = existing {
            let mut state = existing.lock().await;
            if state.checkpoint.handle != handle || state.checkpoint.status == SessionStatus::Closed
            {
                return Err(RunnerError::NotAdmitted);
            }
            self.reconcile_locked(&mut state).await?;
            return Ok(handle);
        }
        self.inner
            .ledger
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .prepare_adapter_session(
                &handle,
                &HarnessIdentity::Opencode,
                self.inner.options.project_root.as_deref(),
            )?;
        let saved = self
            .inner
            .ledger
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .adapter_checkpoint::<Checkpoint>(CHECKPOINT_KEY, &handle.id)?;
        let checkpoint = if let Some(mut saved) = saved {
            if saved.handle != handle || saved.status == SessionStatus::Closed {
                return Err(RunnerError::NotAdmitted);
            }
            saved.reconciled = false;
            saved.generation += 1;
            saved
        } else {
            let status = self.read_status(&handle).await?;
            let history = self.read_recent(&handle).await?;
            let mut baseline: Vec<String> = history
                .iter()
                .filter(|row| row["info"]["role"] == "assistant")
                .filter_map(|row| row["info"]["id"].as_str().map(str::to_owned))
                .collect();
            if status == SessionStatus::Busy {
                baseline.pop();
            }
            Checkpoint {
                reserved_deliveries: Default::default(),
                handle: handle.clone(),
                sequence: self
                    .inner
                    .ledger
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .adapter_sequence_floor_for(&handle.id)?,
                generation: 0,
                ingress: 0,
                epoch: u64::from(status == SessionStatus::Busy),
                active: status == SessionStatus::Busy,
                status,
                reconciled: false,
                error: None,
                assistant_baseline: baseline,
                epoch_parent: if status == SessionStatus::Busy {
                    history
                        .iter()
                        .rev()
                        .find(|row| row["info"]["role"] == "user")
                        .and_then(|row| row["info"]["id"].as_str().map(str::to_owned))
                } else {
                    None
                },
                epoch_announced: false,
            }
        };
        let (events, _) = broadcast::channel(256);
        let session = Arc::new(AsyncMutex::new(Session {
            checkpoint,
            events,
            pumping: false,
        }));
        self.inner
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(handle.id.clone(), session.clone());
        let mut state = session.lock().await;
        self.save(&state)?;
        // A resumed session may have lost HTTP receipts. Read status, history and every
        // unresolved message ID before allowing any accepted queue item to start.
        self.reconcile_locked(&mut state).await?;
        self.start_maintenance(handle.clone());
        Ok(handle)
    }

    fn start_maintenance(&self, handle: SessionHandle) {
        let Some(interval) = self.inner.options.maintenance_interval else {
            return;
        };
        let weak = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            let mut ticks = tokio::time::interval(interval.max(Duration::from_millis(10)));
            loop {
                ticks.tick().await;
                let Some(inner) = weak.upgrade() else {
                    break;
                };
                let runner = Runner { inner };
                let Ok(lock) = runner.session(&handle) else {
                    break;
                };
                let mut state = lock.lock().await;
                if state.checkpoint.status == SessionStatus::Closed {
                    break;
                }
                let pending = runner
                    .inner
                    .ledger
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .session_receipts(&handle.id);
                let Ok(pending) = pending else {
                    continue;
                };
                if !pending.iter().any(|r| {
                    matches!(
                        r.state,
                        ReceiptState::Accepted
                            | ReceiptState::HandedToHost
                            | ReceiptState::OutcomeUnknown
                    )
                }) {
                    continue;
                }
                // Expiry is independent of host reachability; a broken stream must not hold forever.
                for receipt in &pending {
                    if receipt.state == ReceiptState::Accepted
                        && runner.inner.clock.now().0 > receipt.hold_deadline.0
                    {
                        let _ = runner.transition(
                            &receipt.request.delivery_id,
                            ReceiptState::NotSent {
                                reason: NotSentReason::RecheckUnavailable,
                            },
                        );
                    }
                }
                if runner.reconcile_locked(&mut state).await.is_ok() {
                    let _ = runner.drain(&mut state).await;
                }
            }
        });
    }
}
#[async_trait]
impl Adapter for Runner {
    async fn open_session(
        &self,
        host: &HostHandle,
        plan: &LaunchPlan,
    ) -> Result<SessionHandle, OpenSessionError> {
        if host.harness != HarnessIdentity::Opencode {
            return Err(OpenSessionError::NotAdmitted);
        }
        if !plan.arguments.is_empty() || plan.permission_rules.iter().any(|r| r.is_empty()) {
            return Err(OpenSessionError::InvalidLaunchPlan);
        }
        let mut body = json!({"title": "Managed conversation"});
        if !plan.permission_rules.is_empty() {
            // Each rule names a permission the session denies, for every pattern.
            // OpenCode 1.18.35 takes a session's own rules at creation
            // (`Session.CreateInput.permission`, packages/opencode/src/session/session.ts:260-270)
            // and checks them after the agent's rules, the last matching rule winning
            // (`Permission.disabled`, packages/opencode/src/permission/index.ts:204-214;
            // `resolveTools`, packages/opencode/src/session/llm/request.ts:210-216). A
            // deny here therefore hides the tool from every model request of the
            // session, built-in, plugin and MCP tools alike. This adapter supplies the
            // rules at session creation and never updates them afterward.
            body["permission"] = plan
                .permission_rules
                .iter()
                .map(|rule| json!({"permission": rule, "pattern": "*", "action": "deny"}))
                .collect();
        }
        let row = self
            .inner
            .http
            .json(
                "POST",
                "/session",
                Some(body),
                self.inner.options.open_timeout,
            )
            .await
            .map_err(|_| OpenSessionError::TransportUnavailable)?
            .ok_or(OpenSessionError::HostGone)?;
        // OpenCode creates the session in the location the request named: the host's
        // private session folder. A session reporting any other directory was not.
        if let Some(folder) = &self.inner.options.host_directory {
            if !row["directory"]
                .as_str()
                .is_some_and(|actual| crate::same_project_root(folder, actual))
            {
                return Err(OpenSessionError::ProjectRootNotApplied);
            }
        }
        let id = row["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or(OpenSessionError::TransportUnavailable)?;
        self.admit(host, NativeSessionId(id.into()))
            .await
            .map_err(|error| match error {
                RunnerError::NotAdmitted => OpenSessionError::NotAdmitted,
                _ => OpenSessionError::TransportUnavailable,
            })
    }
    async fn resume_session(
        &self,
        host: &HostHandle,
        native_id: &NativeSessionId,
    ) -> Result<SessionHandle, ResumeSessionError> {
        if host.harness != HarnessIdentity::Opencode {
            return Err(ResumeSessionError::NotAdmitted);
        }
        let row = self
            .inner
            .http
            .json(
                "GET",
                &format!("/session/{}", http::segment(&native_id.0)),
                None,
                self.inner.options.http_timeout,
            )
            .await
            .map_err(|_| ResumeSessionError::TransportUnavailable)?
            .ok_or(ResumeSessionError::SessionGone)?;
        if row["id"] != native_id.0 {
            return Err(ResumeSessionError::TransportUnavailable);
        }
        if self
            .inner
            .options
            .host_directory
            .as_ref()
            .is_some_and(|folder| {
                !row["directory"]
                    .as_str()
                    .is_some_and(|actual| crate::same_project_root(folder, actual))
            })
        {
            return Err(ResumeSessionError::NotAdmitted);
        }
        self.admit(host, native_id.clone())
            .await
            .map_err(|error| match error {
                RunnerError::NotAdmitted => ResumeSessionError::NotAdmitted,
                _ => ResumeSessionError::TransportUnavailable,
            })
    }
    async fn deliver(
        &self,
        session: &SessionHandle,
        delivery_id: &DeliveryId,
        class: DeliveryClass,
        text: &str,
        origin: DeliveryOrigin,
    ) -> Result<Accepted, DeliverError> {
        let receipt = self
            .submit(
                session,
                DeliveryRequest {
                    delivery_id: delivery_id.clone(),
                    session: session.id.clone(),
                    class,
                    text: text.into(),
                    origin,
                    caller: DeliveryCaller::Core,
                    hold_limit: None,
                },
            )
            .await
            .map_err(|error| match error {
                RunnerError::NotAdmitted => DeliverError::NotAdmitted,
                RunnerError::Ledger(LedgerError::Refused(
                    LedgerRefusal::DeliveryIdTextMismatch
                    | LedgerRefusal::DeliveryIdMetadataMismatch
                    | LedgerRefusal::CallerIdReuse,
                )) => DeliverError::DeliveryIdReuse,
                _ => DeliverError::TransportUnavailable,
            })?;
        if receipt.state == ReceiptState::OutcomeUnknown {
            Err(DeliverError::OutcomeUnknown)
        } else {
            Ok(Accepted)
        }
    }
    async fn compact(&self, _: &SessionHandle, _: &str) -> Result<Accepted, CompactError> {
        Err(CompactError::CompactUnsupported)
    }
    async fn notify_ui(&self, _: &SessionHandle, _: &str) -> Result<Shown, NotifyUiError> {
        Err(NotifyUiError::UiNoticeUnsupported)
    }
    async fn interrupt(&self, session: &SessionHandle, _: &str) -> Result<Done, InterruptError> {
        let lock = self
            .session(session)
            .map_err(|_| InterruptError::NotAdmitted)?;
        let mut state = lock.lock().await;
        if state.checkpoint.handle != *session || state.checkpoint.status == SessionStatus::Closed {
            return Err(InterruptError::NotAdmitted);
        }
        let row = self
            .inner
            .http
            .json(
                "POST",
                &format!("/session/{}/abort", http::segment(&session.native_id.0)),
                Some(json!({})),
                self.inner.options.http_timeout,
            )
            .await
            .map_err(|_| InterruptError::TransportUnavailable)?
            .ok_or(InterruptError::SessionGone)?;
        if row != true {
            return Err(InterruptError::TransportUnavailable);
        }
        state.checkpoint.error = Some(TurnOutcome::Interrupted);
        self.save(&state)
            .map_err(|_| InterruptError::TransportUnavailable)?;
        Ok(Done)
    }
    async fn read_transcript(
        &self,
        _: &SessionHandle,
        _: Option<&TranscriptCursor>,
    ) -> Result<TranscriptPage, ReadTranscriptError> {
        // The shared projection cannot represent assistant/tool origins. Use complete history()
        // rather than silently dropping those rows or claiming they came from a person.
        Err(ReadTranscriptError::TranscriptPagesUnsupported)
    }
    async fn host_facts(&self, session: &SessionHandle) -> Result<HostFacts, HostFactsError> {
        let lock = self
            .session(session)
            .map_err(|_| HostFactsError::NotAdmitted)?;
        let state = lock.lock().await;
        if state.checkpoint.handle != *session || state.checkpoint.status == SessionStatus::Closed {
            return Err(HostFactsError::NotAdmitted);
        }
        let mut facts = self.inner.facts.clone();
        facts.capabilities.runner = Capability::Host { value: true };
        facts.capabilities.steer = Capability::Host {
            value: Some(LandedVia::Native),
        };
        facts.capabilities.queue = Capability::Host {
            value: Some(QueueMode::Emulated),
        };
        facts.capabilities.system_notice = Capability::Host {
            value: SystemNoticeMode::Emulated,
        };
        facts.capabilities.turn_end_quality = Capability::Host {
            value: Quality::Weak,
        };
        facts.capabilities.interrupt = Capability::Host { value: true };
        facts.capabilities.transcript_pages = Capability::Host { value: false };
        facts.capabilities.ui_notice = Capability::Host { value: false };
        Ok(facts)
    }
    async fn read_history(
        &self,
        session: &SessionHandle,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<thalamus_harness::read_surface::Page, thalamus_harness::read_surface::ReadError>
    {
        self.public_read(session, cursor, limit).await
    }
    async fn status_snapshot(
        &self,
        session: &SessionHandle,
    ) -> Result<thalamus_harness::read_surface::Status, thalamus_harness::read_surface::ReadError>
    {
        self.public_status(session).await
    }
    async fn close_session(&self, session: &SessionHandle) -> Result<Done, CloseSessionError> {
        let lock = self
            .session(session)
            .map_err(|_| CloseSessionError::NotAdmitted)?;
        let mut state = lock.lock().await;
        if state.checkpoint.handle != *session || state.checkpoint.status == SessionStatus::Closed {
            return Err(CloseSessionError::NotAdmitted);
        }
        let receipts = self
            .inner
            .ledger
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .session_receipts(&session.id)
            .map_err(|_| CloseSessionError::TransportUnavailable)?;
        for receipt in receipts {
            if receipt.state == ReceiptState::HandedToHost {
                self.unknown(&receipt)
                    .map_err(|_| CloseSessionError::TransportUnavailable)?;
            }
        }
        state.checkpoint.status = SessionStatus::Closed;
        state.checkpoint.reconciled = false;
        state.checkpoint.generation += 1;
        self.save(&state)
            .map_err(|_| CloseSessionError::TransportUnavailable)?;
        // Closing residence never calls DELETE, which would erase the host's conversation.
        Ok(Done)
    }
    async fn events(&self, session: &SessionHandle) -> Result<EventStream, EventsError> {
        let lock = self
            .session(session)
            .map_err(|_| EventsError::NotAdmitted)?;
        let mut state = lock.lock().await;
        if state.checkpoint.handle != *session || state.checkpoint.status == SessionStatus::Closed {
            return Err(EventsError::NotAdmitted);
        }
        let receiver = state.events.subscribe();
        if !state.pumping {
            state.pumping = true;
            state.checkpoint.generation += 1;
            state.checkpoint.ingress = 0;
            let generation = state.checkpoint.generation;
            self.save(&state)
                .map_err(|_| EventsError::TransportUnavailable)?;
            let runner = self.clone();
            let handle = session.clone();
            tokio::spawn(async move {
                let result = runner.pump(handle.clone(), generation).await;
                if let Ok(lock) = runner.session(&handle) {
                    let mut state = lock.lock().await;
                    state.pumping = false;
                    if result.is_err() {
                        let _ = state.events.send(Err(EventsError::TransportUnavailable));
                    }
                }
            });
        }
        Ok(Box::pin(BroadcastStream::new(receiver).map(|result| {
            result.unwrap_or(Err(EventsError::TransportUnavailable))
        })))
    }
}
