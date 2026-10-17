//! Implements the shared harness `Adapter` interface over the synchronous runner. Each call
//! runs on Tokio's blocking pool, because every Codex request blocks on its pipe.
use super::*;
use tokio_stream::{wrappers::BroadcastStream, StreamExt};

impl Runner {
    async fn blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce(Runner) -> T + Send + 'static,
    ) -> Option<T> {
        let runner = self.clone();
        tokio::task::spawn_blocking(move || work(runner)).await.ok()
    }
}

#[async_trait::async_trait]
impl Adapter for Runner {
    async fn open_session(
        &self,
        host: &HostHandle,
        plan: &LaunchPlan,
    ) -> Result<SessionHandle, OpenSessionError> {
        if host.harness != HarnessIdentity::Codex {
            return Err(OpenSessionError::NotAdmitted);
        }
        // The launch is fixed by the sealed private configuration; a plan cannot add to it.
        if !plan.arguments.is_empty() || !plan.permission_rules.is_empty() {
            return Err(OpenSessionError::InvalidLaunchPlan);
        }
        let host = host.clone();
        self.blocking(move |runner| runner.attach(&host, LaunchMode::Start))
            .await
            .ok_or(OpenSessionError::TransportUnavailable)?
            .map_err(|error| match error {
                RunnerError::Launch(LaunchError::HostBusy) => OpenSessionError::HostBusy,
                RunnerError::Launch(LaunchError::HostGone | LaunchError::SessionGone) => {
                    OpenSessionError::HostGone
                }
                RunnerError::Launch(LaunchError::Unsupported) => {
                    OpenSessionError::RunnerUnsupported
                }
                RunnerError::NotAdmitted => OpenSessionError::NotAdmitted,
                _ => OpenSessionError::TransportUnavailable,
            })
    }
    async fn resume_session(
        &self,
        host: &HostHandle,
        native_id: &NativeSessionId,
    ) -> Result<SessionHandle, ResumeSessionError> {
        if host.harness != HarnessIdentity::Codex || !valid_native_id(native_id) {
            return Err(ResumeSessionError::NotAdmitted);
        }
        let (host, thread) = (host.clone(), native_id.clone());
        // The runner fills the locator in from the session's saved checkpoint.
        self.blocking(move |runner| {
            runner.attach(
                &host,
                LaunchMode::Resume {
                    thread,
                    locator: None,
                },
            )
        })
        .await
        .ok_or(ResumeSessionError::TransportUnavailable)?
        .map_err(|error| match error {
            RunnerError::Launch(LaunchError::HostBusy) => ResumeSessionError::HostBusy,
            RunnerError::Launch(LaunchError::HostGone) => ResumeSessionError::HostGone,
            RunnerError::Launch(LaunchError::SessionGone) => ResumeSessionError::SessionGone,
            RunnerError::Launch(LaunchError::Unsupported) => ResumeSessionError::RunnerUnsupported,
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
        let handle = session.clone();
        let request = DeliveryRequest {
            delivery_id: delivery_id.clone(),
            session: session.id.clone(),
            class,
            text: text.into(),
            origin,
            caller: DeliveryCaller::Core,
            hold_limit: None,
        };
        let receipt = self
            .blocking(move |runner| runner.submit(&handle, request))
            .await
            .ok_or(DeliverError::TransportUnavailable)?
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
        // Native compaction changes the host's history epoch; it is not driven until the
        // module can fence delivery and rebase Magic Context around it.
        Err(CompactError::CompactUnsupported)
    }
    async fn notify_ui(&self, _: &SessionHandle, _: &str) -> Result<Shown, NotifyUiError> {
        Err(NotifyUiError::UiNoticeUnsupported)
    }
    async fn interrupt(&self, session: &SessionHandle, _: &str) -> Result<Done, InterruptError> {
        let handle = session.clone();
        self.blocking(move |runner| runner.interrupt_session(&handle))
            .await
            .ok_or(InterruptError::TransportUnavailable)?
            .map(|()| Done)
            .map_err(|error| match error {
                RunnerError::NotAdmitted => InterruptError::NotAdmitted,
                RunnerError::Gone => InterruptError::SessionGone,
                _ => InterruptError::TransportUnavailable,
            })
    }
    async fn read_transcript(
        &self,
        _: &SessionHandle,
        _: Option<&TranscriptCursor>,
    ) -> Result<TranscriptPage, ReadTranscriptError> {
        // Stable transcript rows need the versioned rollout reader; `thread/read` item ids
        // are reassigned on every read.
        Err(ReadTranscriptError::TranscriptPagesUnsupported)
    }
    async fn host_facts(&self, session: &SessionHandle) -> Result<HostFacts, HostFactsError> {
        let handle = session.clone();
        let gone = self
            .blocking(move |runner| runner.with_session(&handle, |state| Ok(state.gone)))
            .await
            .ok_or(HostFactsError::TransportUnavailable)?
            .map_err(|_| HostFactsError::NotAdmitted)?;
        if gone {
            return Err(HostFactsError::SessionGone);
        }
        let host = |value| Capability::Host { value };
        let mut facts = self.inner.facts.clone();
        let capabilities = &mut facts.capabilities;
        capabilities.runner = host(true);
        capabilities.steer = Capability::Host {
            value: Some(LandedVia::Native),
        };
        // A steer joins the turn at its next model request; it does not cut a tool short.
        capabilities.steer_interrupts_tools = host(false);
        capabilities.queue = Capability::Host {
            value: Some(QueueMode::Emulated),
        };
        capabilities.start_turn_idle = host(true);
        capabilities.interrupt = host(true);
        capabilities.transcript_pages = host(false);
        capabilities.ui_notice = host(false);
        capabilities.system_notice = Capability::Host {
            value: SystemNoticeMode::Unsupported,
        };
        capabilities.turn_end_quality = Capability::Host {
            value: Quality::Strong,
        };
        Ok(facts)
    }
    async fn close_session(&self, session: &SessionHandle) -> Result<Done, CloseSessionError> {
        let handle = session.clone();
        self.blocking(move |runner| runner.close(&handle))
            .await
            .ok_or(CloseSessionError::TransportUnavailable)?
            .map(|()| Done)
            .map_err(|error| match error {
                RunnerError::NotAdmitted => CloseSessionError::NotAdmitted,
                _ => CloseSessionError::TransportUnavailable,
            })
    }
    async fn events(&self, session: &SessionHandle) -> Result<EventStream, EventsError> {
        let handle = session.clone();
        let receiver = self
            .blocking(move |runner| {
                runner.with_session(&handle, |state| Ok(state.events.subscribe()))
            })
            .await
            .ok_or(EventsError::TransportUnavailable)?
            .map_err(|_| EventsError::NotAdmitted)?;
        Ok(Box::pin(BroadcastStream::new(receiver).map(|result| {
            result.unwrap_or(Err(EventsError::TransportUnavailable))
        })))
    }
}
