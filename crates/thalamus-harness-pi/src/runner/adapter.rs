//! Implements the shared harness `Adapter` interface for Pi. The executable, agent directory,
//! environment, provider/model and bridge credential are fixed by Thalamus's private launch
//! configuration; callers cannot add arguments or permission rules that could bypass those
//! controls. It maps deliveries to receipt-tracked prompts, interruption to queue clearing plus
//! abort, and transcript reads to paged active history; RPC details are recorded in
//! `.cortexkit/internal-docs/investigations/harness-step3-pi.md` §4.2, re-measured for Pi 1.3.0
//! in `.cortexkit/internal-docs/investigations/harness-pi-1.3.0.md`.
use super::*;
use tokio_stream::{wrappers::BroadcastStream, StreamExt};

fn new_native_id() -> NativeSessionId {
    NativeSessionId(format!("thalamus-{:032x}", rand::random::<u128>()))
}

impl Runner {
    /// Interrupt is `clear_queue` then `abort`. Clearing first matters: queued messages
    /// survive an abort and would run with the next prompt. Every person delivery the
    /// cleared queue returns was handed over and never reached history.
    pub async fn interrupt_session(&self, handle: &SessionHandle) -> Result<(), RunnerError> {
        let mut state = self.locked(handle).await?;
        if state.gone {
            return Err(RunnerError::Gone);
        }
        let cleared = self
            .call(&state, &Command::ClearQueue)
            .await
            .map_err(|_| RunnerError::Transport)?;
        if !cleared.success {
            return Err(RunnerError::InvalidResponse);
        }
        let texts: Vec<String> = ["steering", "followUp"]
            .iter()
            .flat_map(|key| cleared.data[*key].as_array().cloned().unwrap_or_default())
            .filter_map(|text| text.as_str().map(str::to_owned))
            .collect();
        // Pi answers abort only once the run is idle, so nothing it withdrew can land later.
        let aborted = self
            .call(&state, &Command::Abort)
            .await
            .map_err(|_| RunnerError::Transport)?;
        if !aborted.success {
            return Err(RunnerError::InvalidResponse);
        }
        for receipt in self.receipts(&handle.id)? {
            if receipt.state != ReceiptState::HandedToHost
                || receipt.request.origin != DeliveryOrigin::Person
                || !texts.contains(&receipt.request.text)
            {
                continue;
            }
            // The same text may also have landed earlier; only what history lacks was withdrawn.
            let checked = self
                .check_landing(&mut state, &receipt, false, &mut delivery::Pass::default())
                .await?;
            if checked.state == ReceiptState::HandedToHost {
                state
                    .checkpoint
                    .withdrawn
                    .insert(receipt.request.delivery_id.clone());
                state
                    .checkpoint
                    .anchors
                    .remove(&receipt.request.delivery_id);
                self.save(&state)?;
                self.unknown(&checked)?;
            }
        }
        Ok(())
    }

    /// Entries after `cursor` on the active branch (the `parentId` chain from Pi's leaf),
    /// projected to person and notice rows. The cursor is an entry id, durable across
    /// restarts; `next` is set while more entries remain.
    pub async fn transcript(
        &self,
        handle: &SessionHandle,
        cursor: Option<&TranscriptCursor>,
    ) -> Result<TranscriptPage, ReadTranscriptError> {
        let state = self
            .locked(handle)
            .await
            .map_err(|_| ReadTranscriptError::NotAdmitted)?;
        if state.gone {
            return Err(ReadTranscriptError::SessionGone);
        }
        let response = self
            .call(
                &state,
                &Command::GetEntries {
                    since: cursor.map(|c| c.0.clone()),
                },
            )
            .await
            .map_err(|_| ReadTranscriptError::TransportUnavailable)?;
        if !response.success {
            return Err(if cursor.is_some() {
                ReadTranscriptError::InvalidCursor
            } else {
                ReadTranscriptError::TransportUnavailable
            });
        }
        let entries = response.data["entries"]
            .as_array()
            .ok_or(ReadTranscriptError::TransportUnavailable)?;
        // Walk back from the leaf. Entries before the cursor are not in this read, so the walk
        // stops there; abandoned branches after it are never reached.
        let by_id: BTreeMap<&str, &Value> = entries
            .iter()
            .filter_map(|entry| entry["id"].as_str().map(|id| (id, entry)))
            .collect();
        let mut active = BTreeSet::new();
        let mut at = response.data["leafId"].as_str();
        while let Some(id) = at {
            let Some(entry) = by_id.get(id) else {
                break;
            };
            if !active.insert(id) {
                break;
            }
            at = entry["parentId"].as_str();
        }
        let limit = self.inner.options.transcript_page_entries.max(1);
        let mut messages = Vec::new();
        for entry in entries.iter().take(limit) {
            let Some(id) = entry["id"].as_str().filter(|id| active.contains(id)) else {
                continue;
            };
            let (origin, content) = match entry["type"].as_str() {
                Some("message") if entry["message"]["role"] == "user" => {
                    (DeliveryOrigin::Person, &entry["message"]["content"])
                }
                Some("custom_message") if entry["customType"] == NOTICE_CUSTOM_TYPE => {
                    (DeliveryOrigin::SystemNotice, &entry["content"])
                }
                _ => continue,
            };
            let bytes = match content {
                Value::String(text) => text.clone().into_bytes(),
                Value::Array(parts) => parts
                    .iter()
                    .filter_map(|part| part["text"].as_str())
                    .collect::<String>()
                    .into_bytes(),
                _ => continue,
            };
            messages.push(TranscriptMessage {
                id: MessageId(id.into()),
                origin,
                bytes,
            });
        }
        let next = (entries.len() > limit)
            .then(|| entries[limit - 1]["id"].as_str())
            .flatten()
            .map(|id| TranscriptCursor(id.into()));
        Ok(TranscriptPage { messages, next })
    }

    async fn launch_and_attach(
        &self,
        host: &HostHandle,
        native_id: NativeSessionId,
        mode: LaunchMode,
    ) -> Result<SessionHandle, Result<LaunchError, RunnerError>> {
        let stdio = self
            .inner
            .launcher
            .launch(host, &native_id, mode)
            .await
            .map_err(Ok)?;
        self.attach(host, native_id, stdio).await.map_err(Err)
    }
}

#[async_trait]
impl Adapter for Runner {
    async fn open_session(
        &self,
        host: &HostHandle,
        plan: &LaunchPlan,
    ) -> Result<SessionHandle, OpenSessionError> {
        if host.harness != HarnessIdentity::Pi {
            return Err(OpenSessionError::NotAdmitted);
        }
        // The launch is fixed by the module's private configuration; a plan cannot add to it.
        if !plan.arguments.is_empty() || !plan.permission_rules.is_empty() {
            return Err(OpenSessionError::InvalidLaunchPlan);
        }
        self.launch_and_attach(host, new_native_id(), LaunchMode::Create)
            .await
            .map_err(|error| match error {
                Ok(LaunchError::HostBusy) => OpenSessionError::HostBusy,
                Ok(LaunchError::HostGone | LaunchError::SessionGone) => OpenSessionError::HostGone,
                Ok(LaunchError::Unavailable) => OpenSessionError::TransportUnavailable,
                Err(RunnerError::NotAdmitted) => OpenSessionError::NotAdmitted,
                Err(_) => OpenSessionError::TransportUnavailable,
            })
    }
    async fn resume_session(
        &self,
        host: &HostHandle,
        native_id: &NativeSessionId,
    ) -> Result<SessionHandle, ResumeSessionError> {
        if host.harness != HarnessIdentity::Pi || !valid_native_id(native_id) {
            return Err(ResumeSessionError::NotAdmitted);
        }
        self.launch_and_attach(host, native_id.clone(), LaunchMode::Resume)
            .await
            .map_err(|error| match error {
                Ok(LaunchError::HostBusy) => ResumeSessionError::HostBusy,
                Ok(LaunchError::HostGone) => ResumeSessionError::HostGone,
                Ok(LaunchError::SessionGone) => ResumeSessionError::SessionGone,
                Ok(LaunchError::Unavailable) => ResumeSessionError::TransportUnavailable,
                Err(RunnerError::NotAdmitted) => ResumeSessionError::NotAdmitted,
                Err(_) => ResumeSessionError::TransportUnavailable,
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
        // This adapter cannot submit a native compaction through Pi, so it refuses the
        // operation rather than rewriting the host's session history.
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
        let capabilities = &mut facts.capabilities;
        capabilities.runner = host(true);
        capabilities.steer = Capability::Host {
            value: Some(LandedVia::Native),
        };
        capabilities.steer_interrupts_tools = host(false);
        capabilities.queue = Capability::Host {
            value: Some(QueueMode::Emulated),
        };
        capabilities.start_turn_idle = host(true);
        capabilities.interrupt = host(true);
        capabilities.transcript_pages = host(true);
        capabilities.ui_notice = host(false);
        capabilities.turn_end_quality = Capability::Host {
            value: Quality::Weak,
        };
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
        let mut state = self
            .locked(session)
            .await
            .map_err(|_| CloseSessionError::NotAdmitted)?;
        for receipt in self
            .receipts(&session.id)
            .map_err(|_| CloseSessionError::TransportUnavailable)?
        {
            if receipt.state == ReceiptState::HandedToHost {
                self.unknown(&receipt)
                    .map_err(|_| CloseSessionError::TransportUnavailable)?;
            }
        }
        self.save(&state)
            .map_err(|_| CloseSessionError::TransportUnavailable)?;
        state.closed = true;
        // Closing stdin is the first, orderly step of the launcher's stop ladder; the session
        // file stays and a later resume reopens it.
        state.rpc.shutdown().await;
        Ok(Done)
    }
    async fn events(&self, session: &SessionHandle) -> Result<EventStream, EventsError> {
        let state = self
            .locked(session)
            .await
            .map_err(|_| EventsError::NotAdmitted)?;
        let receiver = state.events.subscribe();
        Ok(Box::pin(BroadcastStream::new(receiver).map(|result| {
            result.unwrap_or(Err(EventsError::TransportUnavailable))
        })))
    }
}
