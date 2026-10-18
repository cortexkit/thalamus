use super::*;
use tokio_stream::{wrappers::BroadcastStream, StreamExt};

#[async_trait]
impl Adapter for Runner {
    async fn open_session(
        &self,
        host: &HostHandle,
        plan: &LaunchPlan,
    ) -> Result<SessionHandle, OpenSessionError> {
        if host.harness != HarnessIdentity::Omp {
            return Err(OpenSessionError::NotAdmitted);
        }
        if !plan.arguments.is_empty() || !plan.permission_rules.is_empty() {
            return Err(OpenSessionError::InvalidLaunchPlan);
        }
        let _opening = self.inner.opening.lock().await;
        let stdio = self
            .inner
            .launcher
            .launch(host, None)
            .await
            .map_err(|error| match error {
                LaunchError::HostBusy => OpenSessionError::HostBusy,
                LaunchError::HostGone | LaunchError::SessionGone => OpenSessionError::HostGone,
                LaunchError::Unavailable => OpenSessionError::TransportUnavailable,
            })?;
        self.attach(host, stdio, None).await.map_err(|e| match e {
            RunnerError::NotAdmitted => OpenSessionError::NotAdmitted,
            _ => OpenSessionError::TransportUnavailable,
        })
    }
    async fn resume_session(
        &self,
        host: &HostHandle,
        native_id: &NativeSessionId,
    ) -> Result<SessionHandle, ResumeSessionError> {
        if host.harness != HarnessIdentity::Omp {
            return Err(ResumeSessionError::NotAdmitted);
        }
        let _opening = self.inner.opening.lock().await;
        let id = self
            .ledger()
            .adapter_checkpoint::<SessionId>(NATIVE_MAP, &native_key(host, native_id))
            .map_err(|_| ResumeSessionError::TransportUnavailable)?
            .ok_or(ResumeSessionError::SessionGone)?;
        let saved = self
            .ledger()
            .adapter_checkpoint::<Checkpoint>(CHECKPOINT, &id)
            .map_err(|_| ResumeSessionError::TransportUnavailable)?
            .ok_or(ResumeSessionError::SessionGone)?;
        if let Ok(state) = self.locked(&saved.handle).await {
            if !state.gone {
                return Err(ResumeSessionError::HostBusy);
            }
        }
        if !saved.native.file.is_file() {
            return Err(ResumeSessionError::SessionGone);
        }
        let stdio = self
            .inner
            .launcher
            .launch(host, Some(&saved.native))
            .await
            .map_err(|error| match error {
                LaunchError::HostBusy => ResumeSessionError::HostBusy,
                LaunchError::HostGone => ResumeSessionError::HostGone,
                LaunchError::SessionGone => ResumeSessionError::SessionGone,
                LaunchError::Unavailable => ResumeSessionError::TransportUnavailable,
            })?;
        self.attach(host, stdio, Some(saved))
            .await
            .map_err(|e| match e {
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
        if origin == DeliveryOrigin::SystemNotice {
            return Err(DeliverError::SystemNoticeUnsupported);
        }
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
                RunnerError::Gone => DeliverError::SessionGone,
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
        self.interrupt_session(session)
            .await
            .map(|()| Done)
            .map_err(|error| match error {
                RunnerError::NotAdmitted => InterruptError::NotAdmitted,
                RunnerError::Gone => InterruptError::SessionGone,
                _ => InterruptError::TransportUnavailable,
            })
    }
    async fn read_transcript(
        &self,
        session: &SessionHandle,
        cursor: Option<&TranscriptCursor>,
    ) -> Result<TranscriptPage, ReadTranscriptError> {
        self.transcript(session, cursor).await
    }
    async fn host_facts(&self, session: &SessionHandle) -> Result<HostFacts, HostFactsError> {
        let state = self
            .locked(session)
            .await
            .map_err(|_| HostFactsError::NotAdmitted)?;
        if state.gone {
            return Err(HostFactsError::SessionGone);
        }
        let host = |value| Capability::Host { value };
        let mut facts = self.inner.facts.clone();
        let c = &mut facts.capabilities;
        c.runner = host(true);
        c.steer = Capability::Host {
            value: Some(LandedVia::Native),
        };
        c.steer_interrupts_tools = host(false);
        c.queue = Capability::Host {
            value: Some(QueueMode::Emulated),
        };
        c.start_turn_idle = host(true);
        c.interrupt = host(true);
        c.transcript_pages = host(true);
        c.turn_end_quality = Capability::Host {
            value: Quality::Weak,
        };
        c.ui_notice = host(false);
        // The notice primitive is tested here, not its full model-visible accounting or
        // MC classification. Do not transfer Pi's qualification to OMP (design §3 / §4.3).
        c.system_notice = Capability::Host {
            value: SystemNoticeMode::Unsupported,
        };
        Ok(facts)
    }
    async fn close_session(&self, session: &SessionHandle) -> Result<Done, CloseSessionError> {
        let mut state = self
            .locked(session)
            .await
            .map_err(|_| CloseSessionError::NotAdmitted)?;
        for receipt in self
            .receipts(&state)
            .map_err(|_| CloseSessionError::TransportUnavailable)?
        {
            self.unknown(&receipt)
                .map_err(|_| CloseSessionError::TransportUnavailable)?;
        }
        state.closed = true;
        self.save(&state)
            .map_err(|_| CloseSessionError::TransportUnavailable)?;
        state.rpc.shutdown().await;
        Ok(Done)
    }
    async fn events(&self, session: &SessionHandle) -> Result<EventStream, EventsError> {
        let state = self
            .locked(session)
            .await
            .map_err(|_| EventsError::NotAdmitted)?;
        Ok(Box::pin(
            BroadcastStream::new(state.events.subscribe())
                .map(|result| result.unwrap_or(Err(EventsError::TransportUnavailable))),
        ))
    }
}
