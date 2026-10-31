use super::*;
use http_body_util::BodyExt;

/// The limits a `/config/providers` listing gives `provider`/`model`.
fn listed_limits(listing: &Value, provider: &str, model: &str) -> Option<(u64, Option<u64>)> {
    let entry = listing["providers"]
        .as_array()?
        .iter()
        .find(|p| p["id"] == provider)?;
    let limit = &entry["models"][model]["limit"];
    let context = limit["context"].as_u64().filter(|c| *c > 0)?;
    Some((context, limit["output"].as_u64().filter(|o| *o > 0)))
}

fn listed_input(listing: &Value, provider: &str, model: &str) -> Value {
    let entry = listing["providers"]
        .as_array()
        .and_then(|providers| providers.iter().find(|p| p["id"] == provider))
        .and_then(|p| p["models"].get(model));
    let Some(entry) = entry else {
        return json!({"attachments":"unknown"});
    };
    let input = &entry["capabilities"]["input"];
    let Some(input) = input.as_object() else {
        return json!({"attachments":"unknown"});
    };
    // OpenCode resolves these booleans for the model it actually runs. Missing
    // flags remain unknown instead of being mistaken for a known refusal.
    let modalities: Vec<_> = input
        .iter()
        .filter(|(_, value)| **value == true)
        .map(|(key, _)| key.clone())
        .collect();
    let complete = ["image", "pdf", "audio", "video"]
        .iter()
        .all(|key| input.get(*key).is_some_and(Value::is_boolean));
    let accepts = modalities.iter().any(|m| m != "text");
    let mut result =
        json!({"attachments": if accepts {"yes"} else if complete {"no"} else {"unknown"}});
    if complete {
        result["modalities"] = json!(modalities);
        // The prompt adapter accepts these photo encodings and PDF documents;
        // other file types are not inferred from a provider's broad image flag.
        let mut mime_types = Vec::new();
        if input.get("image") == Some(&json!(true)) {
            mime_types.extend(["image/png", "image/jpeg", "image/webp"]);
        }
        if input.get("pdf") == Some(&json!(true)) {
            mime_types.push("application/pdf");
        }
        result["mime_types"] = json!(mime_types);
    }
    result
}

#[cfg(test)]
mod limit_tests {
    #[test]
    fn model_input_is_selected_by_frozen_model_and_missing_facts_stay_unknown() {
        let listing = serde_json::json!({"providers":[{"id":"p","models":{"image":{"capabilities":{"input":{"text":true,"image":true,"pdf":false,"audio":false,"video":false}}},"text":{"capabilities":{"input":{"text":true,"image":false,"pdf":false,"audio":false,"video":false}}}}}]});
        assert_eq!(
            super::listed_input(&listing, "p", "image"),
            serde_json::json!({"attachments":"yes","modalities":["image","text"],"mime_types":["image/png","image/jpeg","image/webp"]})
        );
        assert_eq!(
            super::listed_input(&listing, "p", "text"),
            serde_json::json!({"attachments":"no","modalities":["text"],"mime_types":[]})
        );
        assert_eq!(
            super::listed_input(&listing, "q", "image"),
            serde_json::json!({"attachments":"unknown"})
        );
    }
    #[test]
    fn listed_limits_name_only_the_listed_model_and_a_positive_window() {
        let listing = serde_json::json!({"providers": [
            {"id": "fake", "models": {"m": {"limit": {"context": 12000, "output": 1000}}, "z": {"limit": {"context": 0}}}},
            {"id": "other", "models": {"m": {"limit": {"context": 5}}}}
        ]});
        assert_eq!(
            super::listed_limits(&listing, "fake", "m"),
            Some((12000, Some(1000)))
        );
        assert_eq!(
            super::listed_limits(&listing, "other", "m"),
            Some((5, None))
        );
        assert_eq!(super::listed_limits(&listing, "fake", "z"), None);
        assert_eq!(super::listed_limits(&listing, "fake", "missing"), None);
        assert_eq!(super::listed_limits(&listing, "absent", "m"), None);
    }
}

/// A stream generation fences frames still buffered by a disconnected reader.
#[derive(Debug, Clone, Copy)]
pub struct EventStamp {
    pub generation: u64,
    pub sequence: u64,
}
impl Runner {
    /// The runner needs only the host's execution state, not a display/history
    /// projection. Keep polling it independent of message size and session age.
    pub async fn model_state(&self, handle: &SessionHandle) -> Result<SessionStatus, RunnerError> {
        let lock = self.session(handle)?;
        {
            let state = lock.lock().await;
            if state.checkpoint.handle != *handle {
                return Err(RunnerError::NotAdmitted);
            }
            if state.checkpoint.status == SessionStatus::Closed {
                return Ok(SessionStatus::Closed);
            }
        }
        self.read_status(handle).await
    }

    /// The newest prompt this session's host refused before its first model step, so a
    /// caller waiting on that prompt can end its run with OpenCode's own error rather
    /// than wait for an answer that never comes.
    pub async fn refused_prompt(
        &self,
        handle: &SessionHandle,
    ) -> Result<Option<RefusedPrompt>, RunnerError> {
        let lock = self.session(handle)?;
        let state = lock.lock().await;
        if state.checkpoint.handle != *handle {
            return Err(RunnerError::NotAdmitted);
        }
        Ok(state.checkpoint.refused.clone())
    }

    pub async fn model_input(&self, provider: &str, model: &str) -> Result<Value, RunnerError> {
        let value = self
            .inner
            .http
            .json(
                "GET",
                "/config/providers",
                None,
                self.inner.options.http_timeout,
            )
            .await?
            .ok_or(RunnerError::InvalidResponse)?;
        Ok(listed_input(&value, provider, model))
    }
    /// The context window and output limit OpenCode resolved for `provider`/`model`,
    /// from its own provider listing (`GET /config/providers`, the same model object
    /// whose `limit` OpenCode enforces). `None` when the host lists no such model or no
    /// positive window; the module then has no window to report and never invents one.
    pub async fn model_limits(
        &self,
        provider: &str,
        model: &str,
    ) -> Result<Option<(u64, Option<u64>)>, RunnerError> {
        let value = self
            .inner
            .http
            .json(
                "GET",
                "/config/providers",
                None,
                self.inner.options.http_timeout,
            )
            .await?
            .ok_or(RunnerError::InvalidResponse)?;
        Ok(listed_limits(&value, provider, model))
    }
    pub async fn history(&self, handle: &SessionHandle) -> Result<Vec<Value>, RunnerError> {
        let lock = self.session(handle)?;
        let state = lock.lock().await;
        if state.checkpoint.handle != *handle || state.checkpoint.status == SessionStatus::Closed {
            return Err(RunnerError::NotAdmitted);
        }
        self.read_history(handle).await
    }
    pub(super) async fn read_recent(
        &self,
        handle: &SessionHandle,
    ) -> Result<Vec<Value>, RunnerError> {
        let rows: Vec<Box<serde_json::value::RawValue>> = self
            .newest_raw(handle)
            .await
            .map_err(|_| RunnerError::Transport)?;
        if rows.len() > 2 {
            return Err(RunnerError::InvalidResponse);
        }
        rows.into_iter()
            .map(|raw| {
                let row: Value =
                    serde_json::from_str(raw.get()).map_err(|_| RunnerError::InvalidResponse)?;
                if !row["info"]["id"].is_string()
                    || row["info"]["sessionID"] != handle.native_id.0
                    || !row["parts"].is_array()
                {
                    return Err(RunnerError::InvalidResponse);
                }
                Ok(row)
            })
            .collect()
    }
    pub(super) async fn read_history(
        &self,
        handle: &SessionHandle,
    ) -> Result<Vec<Value>, RunnerError> {
        let value = self
            .inner
            .http
            .json(
                "GET",
                &format!("/session/{}/message", http::segment(&handle.native_id.0)),
                None,
                self.inner.options.http_timeout,
            )
            .await?
            .ok_or(RunnerError::Gone)?;
        let rows = value.as_array().ok_or(RunnerError::InvalidResponse)?;
        if rows.iter().any(|row| {
            !row["info"]["id"].is_string()
                || row["info"]["sessionID"] != handle.native_id.0
                || !row["parts"].is_array()
        }) {
            return Err(RunnerError::InvalidResponse);
        }
        Ok(rows.clone())
    }
    /// Read one native message, preserving the host's JSON bytes.
    pub async fn newest_raw(
        &self,
        handle: &SessionHandle,
    ) -> Result<Vec<Box<serde_json::value::RawValue>>, thalamus_harness::read_surface::ReadError>
    {
        use thalamus_harness::read_surface::ReadError;
        let bytes = self
            .inner
            .http
            .raw_json(
                &format!(
                    "/session/{}/message?limit=2",
                    http::segment(&handle.native_id.0)
                ),
                self.inner.options.http_timeout,
            )
            .await
            .map_err(|_| ReadError::TransportUnavailable)?
            .ok_or(ReadError::SessionGone)?;
        serde_json::from_slice(&bytes).map_err(|_| ReadError::TransportUnavailable)
    }
    /// Read one native message, preserving the host's JSON bytes.
    pub async fn message_raw(
        &self,
        handle: &SessionHandle,
        mid: &str,
    ) -> Result<Option<Box<serde_json::value::RawValue>>, thalamus_harness::read_surface::ReadError>
    {
        use thalamus_harness::read_surface::ReadError;
        self.inner
            .http
            .raw_json(
                &format!(
                    "/session/{}/message/{}",
                    http::segment(&handle.native_id.0),
                    http::segment(mid)
                ),
                self.inner.options.http_timeout,
            )
            .await
            .map_err(|_| ReadError::TransportUnavailable)?
            .map(|bytes| {
                serde_json::from_slice(&bytes).map_err(|_| ReadError::TransportUnavailable)
            })
            .transpose()
    }
    pub(super) async fn read_status(
        &self,
        handle: &SessionHandle,
    ) -> Result<SessionStatus, RunnerError> {
        let value = self
            .inner
            .http
            .json(
                "GET",
                "/session/status",
                None,
                self.inner.options.http_timeout,
            )
            .await?
            .ok_or(RunnerError::InvalidResponse)?;
        let statuses = value.as_object().ok_or(RunnerError::InvalidResponse)?;
        match statuses
            .get(&handle.native_id.0)
            .map(|v| v["type"].as_str())
        {
            None | Some(Some("idle")) => Ok(SessionStatus::Idle),
            Some(Some("busy" | "retry")) => Ok(SessionStatus::Busy),
            _ => Err(RunnerError::InvalidResponse),
        }
    }
    pub async fn session_status(
        &self,
        handle: &SessionHandle,
    ) -> Result<SessionStatus, RunnerError> {
        let session = self.session(handle)?;
        let state = session.lock().await;
        if state.checkpoint.handle != *handle {
            return Err(RunnerError::NotAdmitted);
        }
        if state.checkpoint.status == SessionStatus::Closed {
            return Ok(SessionStatus::Closed);
        }
        self.read_status(handle).await
    }
    /// Reconcile the host and retry policy checks for accepted deliveries that are still held.
    /// This can also be driven manually when automatic maintenance is disabled.
    pub async fn reconcile(&self, handle: &SessionHandle) -> Result<(), RunnerError> {
        let session = self.session(handle)?;
        let mut state = session.lock().await;
        if state.checkpoint.handle != *handle || state.checkpoint.status == SessionStatus::Closed {
            return Err(RunnerError::NotAdmitted);
        }
        self.reconcile_locked(&mut state).await?;
        self.drain(&mut state).await
    }
    pub(super) async fn reconcile_locked(&self, state: &mut Session) -> Result<(), RunnerError> {
        state.checkpoint.reconciled = false;
        self.save(state)?;
        let status = self.read_status(&state.checkpoint.handle).await?;
        let history = if status == SessionStatus::Busy
            && (!state.checkpoint.active
                || (!state.checkpoint.epoch_announced && state.checkpoint.epoch_parent.is_none()))
        {
            self.read_history(&state.checkpoint.handle).await?
        } else {
            self.read_recent(&state.checkpoint.handle).await?
        };
        let receipts = self
            .inner
            .ledger
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .session_receipts(&state.checkpoint.handle.id)?;
        let mut unresolved = false;
        for receipt in receipts {
            if matches!(
                receipt.state,
                ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
            ) {
                let resolved = self.resolve(state, &receipt).await?;
                unresolved |= !matches!(resolved.state, ReceiptState::Landed { .. });
            }
        }
        state.checkpoint.status = status;
        if status == SessionStatus::Busy {
            self.start_busy_epoch(state, &history)?;
        } else if state.checkpoint.active {
            // Host idle can arrive before the assistant's final error row. Wait for a
            // stored terminal outcome that agrees with any earlier error before ending the epoch.
            let assistant = history.iter().rev().find(|row| {
                row["info"]["role"] == "assistant"
                    && state
                        .checkpoint
                        .epoch_parent
                        .as_ref()
                        .is_none_or(|parent| row["info"]["parentID"] == *parent)
                    && !state
                        .checkpoint
                        .assistant_baseline
                        .iter()
                        .any(|id| row["info"]["id"] == *id)
            });
            let outcome = assistant.and_then(|row| {
                if let Some(error) = row["info"].get("error") {
                    Some(error_outcome(error))
                } else if row["info"]["finish"] == "stop" {
                    Some(TurnOutcome::Succeeded)
                } else {
                    None
                }
            });
            // OpenCode reports a prompt it refuses before its first model step (an
            // unknown model, say) only as `session.error`: it writes no assistant row
            // for it, so waiting for that row would hold this epoch, and every queued
            // prompt behind it, forever. A step that fails has its assistant row
            // stored before the error is published, so its own row still decides.
            let never_stepped = state
                .checkpoint
                .epoch_parent
                .as_ref()
                .is_some_and(|parent| {
                    !history.iter().any(|row| {
                        row["info"]["role"] == "assistant" && row["info"]["parentID"] == *parent
                    })
                });
            // A step a plugin refused in a hook (Thalamus refusing the step after a
            // run's `submit_result`, say) leaves the row OpenCode created for it with no
            // part, no completion, no finish and no error, and OpenCode never finalizes
            // it after a throw: once the host has reported that error and is no longer
            // busy, the turn is over, and its own row would never say so.
            let dead_step = assistant.is_some_and(|row| {
                row["info"].get("error").is_none_or(Value::is_null)
                    && row["info"].get("finish").is_none_or(Value::is_null)
                    && row["info"]["time"]["completed"].is_null()
                    && row["parts"].as_array().is_none_or(Vec::is_empty)
            });
            // A checkpoint saved by an older build may hold an active turn (an epoch)
            // that a busy status alone opened. If no message followed the last finished
            // turn, discard it silently: host housekeeping is not an interrupted turn
            // and must not hold the queue.
            let no_turn = state.checkpoint.epoch_parent.is_none() && {
                let last_finished = history.iter().rposition(|row| {
                    state
                        .checkpoint
                        .assistant_baseline
                        .iter()
                        .any(|id| row["info"]["id"] == *id)
                });
                match last_finished {
                    Some(index) => index + 1 == history.len(),
                    None => history.is_empty(),
                }
            };
            let outcome = match (state.checkpoint.error, outcome) {
                (Some(earlier), Some(later)) if earlier == later => Some(later),
                (None, later @ Some(_)) => later,
                (Some(TurnOutcome::Failed), None) if never_stepped || dead_step => {
                    Some(TurnOutcome::Failed)
                }
                _ => None,
            };
            if no_turn {
                state.checkpoint.active = false;
                state.checkpoint.epoch_parent = None;
                state.checkpoint.epoch_announced = false;
                state.checkpoint.error = None;
                state.checkpoint.error_detail = None;
            } else if let Some(outcome) = outcome {
                if never_stepped && outcome == TurnOutcome::Failed {
                    state.checkpoint.refused =
                        state
                            .checkpoint
                            .epoch_parent
                            .clone()
                            .map(|parent| RefusedPrompt {
                                parent,
                                error: state.checkpoint.error_detail.clone().unwrap_or(Value::Null),
                            });
                }
                self.start_epoch(state)?;
                state.checkpoint.active = false;
                state.checkpoint.epoch_parent = None;
                self.emit(
                    state,
                    AdapterEventKind::TurnEnded {
                        turn_id: self.turn_id(state),
                        outcome,
                    },
                    FactSource::Heuristic,
                )?;
            } else {
                self.save(state)?;
                return Ok(());
            }
        }
        if !state.checkpoint.active && status != SessionStatus::Busy {
            state.checkpoint.assistant_baseline = history
                .iter()
                .filter(|row| row["info"]["role"] == "assistant")
                .filter_map(|row| row["info"]["id"].as_str().map(str::to_owned))
                .collect();
        }
        state.checkpoint.reconciled = !unresolved;
        self.save(state)
    }
    fn start_busy_epoch(&self, state: &mut Session, history: &[Value]) -> Result<(), RunnerError> {
        if !state.checkpoint.active
            || (!state.checkpoint.epoch_announced && state.checkpoint.epoch_parent.is_none())
        {
            // OpenCode briefly reports busy again after completing a turn. Only a
            // user row stored after the finished assistant can start another turn;
            // a summary update to the old user row does not change its position.
            let after_finished = history
                .iter()
                .rposition(|row| {
                    state
                        .checkpoint
                        .assistant_baseline
                        .iter()
                        .any(|id| row["info"]["id"] == *id)
                })
                .map_or(0, |index| index + 1);
            let has_user = history[after_finished..]
                .iter()
                .any(|row| row["info"]["role"] == "user");
            if !has_user {
                state.checkpoint.active = false;
                state.checkpoint.epoch_announced = false;
                state.checkpoint.error = None;
                state.checkpoint.error_detail = None;
                return Ok(());
            };
            if !state.checkpoint.active {
                self.reserve_epoch(state)?;
            }
            // A turn OpenCode started from a person's message records no parent
            // message id: another message typed while the loop runs can become its
            // final assistant's parent. The history read above already found a user
            // message after the last finished turn, so later busy reports in this
            // turn need no further read.
        }
        self.start_epoch(state)
    }
    pub(super) async fn drain(&self, state: &mut Session) -> Result<(), RunnerError> {
        let receipts = self
            .inner
            .ledger
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .session_receipts(&state.checkpoint.handle.id)?;
        for receipt in receipts {
            if receipt.state == ReceiptState::Accepted {
                self.drive(state, receipt).await?;
            }
        }
        Ok(())
    }
    /// Plugin observations can be lost and are independent of the runner's SSE reconnect
    /// generations. Read history/status rather than treating an idle observation as proof of
    /// completion. Maintenance asks core whether queued deliveries are still current; this
    /// hook handler never asks core or dispatches a queued prompt.
    pub async fn observe(&self, handle: &SessionHandle, event: Value) -> Result<(), RunnerError> {
        let session = self.session(handle)?;
        let mut state = session.lock().await;
        if state.checkpoint.handle != *handle || state.checkpoint.status == SessionStatus::Closed {
            return Err(RunnerError::NotAdmitted);
        }
        if event["properties"]["sessionID"] != handle.native_id.0 {
            return Ok(());
        }
        if event["type"] == "session.error" {
            state.checkpoint.error = Some(error_outcome(&event["properties"]["error"]));
            state.checkpoint.error_detail = Some(event["properties"]["error"].clone());
            self.save(&state)?;
        }
        if matches!(
            event["type"].as_str(),
            Some("session.idle" | "session.status" | "session.error")
        ) {
            self.reconcile_locked(&mut state).await?;
        }
        Ok(())
    }
    pub async fn begin_stream(&self, handle: &SessionHandle) -> Result<u64, RunnerError> {
        let session = self.session(handle)?;
        let mut state = session.lock().await;
        if state.checkpoint.handle != *handle || state.checkpoint.status == SessionStatus::Closed {
            return Err(RunnerError::NotAdmitted);
        }
        state.checkpoint.generation += 1;
        state.checkpoint.ingress = 0;
        self.save(&state)?;
        Ok(state.checkpoint.generation)
    }
    pub async fn ingest(
        &self,
        handle: &SessionHandle,
        stamp: EventStamp,
        event: Value,
    ) -> Result<(), RunnerError> {
        let session = self.session(handle)?;
        let mut state = session.lock().await;
        if state.checkpoint.handle != *handle || state.checkpoint.status == SessionStatus::Closed {
            return Err(RunnerError::NotAdmitted);
        }
        if stamp.generation != state.checkpoint.generation
            || stamp.sequence <= state.checkpoint.ingress
        {
            return Ok(());
        }
        if event["properties"]["sessionID"] != handle.native_id.0 {
            return Ok(());
        }
        state.checkpoint.ingress = stamp.sequence;
        match event["type"].as_str() {
            Some("session.error") => {
                state.checkpoint.error = Some(error_outcome(&event["properties"]["error"]));
                state.checkpoint.error_detail = Some(event["properties"]["error"].clone());
                // A prompt refused before its first step never changes the session's
                // status, so no idle event follows to settle the turn.
                self.reconcile_locked(&mut state).await?;
                self.drain(&mut state).await?;
            }
            Some("session.status") if event["properties"]["status"]["type"] == "busy" => {
                if state.checkpoint.active
                    && (state.checkpoint.epoch_parent.is_some() || state.checkpoint.epoch_announced)
                {
                    self.start_epoch(&mut state)?;
                } else {
                    // Read once when busy might open a turn, never for each model step.
                    let history = self.read_history(handle).await?;
                    self.start_busy_epoch(&mut state, &history)?;
                }
            }
            Some("session.idle") | Some("session.status")
                if event["type"] == "session.idle"
                    || event["properties"]["status"]["type"] == "idle" =>
            {
                self.reconcile_locked(&mut state).await?;
                self.drain(&mut state).await?;
            }
            _ => {}
        }
        self.save(&state)
    }
    pub async fn stream_dropped(
        &self,
        handle: &SessionHandle,
        generation: u64,
    ) -> Result<(), RunnerError> {
        let session = self.session(handle)?;
        let mut state = session.lock().await;
        if generation != state.checkpoint.generation {
            return Ok(());
        }
        state.checkpoint.generation += 1;
        state.checkpoint.status = SessionStatus::Uncertain;
        state.checkpoint.reconciled = false;
        self.save(&state)?;
        let reconciliation = self.reconcile_locked(&mut state).await;
        // Reaching private status and history endpoints proves the host is alive and only its
        // SSE transport was lost. If reconciliation fails too, the process cause is unknown.
        let reason = if reconciliation.is_ok() {
            ExitReason::TransportLost
        } else {
            ExitReason::Unknown
        };
        self.emit(
            &mut state,
            AdapterEventKind::HostExited { reason },
            FactSource::Heuristic,
        )?;
        reconciliation?;
        self.drain(&mut state).await
    }
    pub(super) async fn pump(
        &self,
        handle: SessionHandle,
        generation: u64,
    ) -> Result<(), RunnerError> {
        let result = self.read_stream(&handle, generation).await;
        self.stream_dropped(&handle, generation).await?;
        result
    }
    async fn read_stream(
        &self,
        handle: &SessionHandle,
        generation: u64,
    ) -> Result<(), RunnerError> {
        let mut body = self
            .inner
            .http
            .stream(self.inner.options.http_timeout)
            .await?;
        let mut buffer = Vec::new();
        let mut sequence = 0;
        loop {
            let frame = tokio::time::timeout(self.inner.options.stream_timeout, body.frame())
                .await
                .map_err(|_| RunnerError::Transport)?;
            let Some(frame) = frame else {
                return Err(RunnerError::Transport);
            };
            let frame = frame.map_err(|_| RunnerError::Transport)?;
            if let Ok(data) = frame.into_data() {
                buffer.extend_from_slice(&data);
            }
            if buffer.len() > 1024 * 1024 {
                return Err(RunnerError::InvalidResponse);
            }
            // Normalize only SSE framing, never delivery text or stored history bytes.
            while let Some((end, length)) = boundary(&buffer) {
                let frame = String::from_utf8(buffer[..end].to_vec())
                    .map_err(|_| RunnerError::InvalidResponse)?;
                buffer.drain(..end + length);
                let data = frame
                    .lines()
                    .filter_map(|line| {
                        line.strip_prefix("data:")
                            .map(|v| v.strip_prefix(' ').unwrap_or(v))
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                if data.is_empty() {
                    continue;
                }
                let event =
                    serde_json::from_str(&data).map_err(|_| RunnerError::InvalidResponse)?;
                sequence += 1;
                self.ingest(
                    handle,
                    EventStamp {
                        generation,
                        sequence,
                    },
                    event,
                )
                .await?;
            }
        }
    }
}
fn boundary(bytes: &[u8]) -> Option<(usize, usize)> {
    for i in 0..bytes.len() {
        if bytes[i..].starts_with(b"\n\n") {
            return Some((i, 2));
        }
        if bytes[i..].starts_with(b"\r\n\r\n") {
            return Some((i, 4));
        }
    }
    None
}
fn error_outcome(error: &Value) -> TurnOutcome {
    if error["name"] == "MessageAbortedError" {
        TurnOutcome::Interrupted
    } else {
        TurnOutcome::Failed
    }
}

/// Split a host message list into its rows without re-encoding any of them, and check
/// each row belongs to `native_id` and has an id and a parts list.
#[cfg(test)]
pub(crate) fn split_rows(
    bytes: &[u8],
    native_id: &str,
) -> Result<Vec<Box<serde_json::value::RawValue>>, RunnerError> {
    #[derive(serde::Deserialize)]
    struct Info<'a> {
        #[serde(borrow)]
        id: Option<&'a serde_json::value::RawValue>,
        #[serde(rename = "sessionID")]
        session: Option<String>,
    }
    #[derive(serde::Deserialize)]
    struct Row<'a> {
        #[serde(borrow)]
        info: Info<'a>,
        parts: Option<Vec<&'a serde_json::value::RawValue>>,
    }
    let rows: Vec<Box<serde_json::value::RawValue>> =
        serde_json::from_slice(bytes).map_err(|_| RunnerError::InvalidResponse)?;
    for row in &rows {
        let row: Row<'_> =
            serde_json::from_str(row.get()).map_err(|_| RunnerError::InvalidResponse)?;
        if !row.info.id.is_some_and(|id| id.get().starts_with('"'))
            || row.info.session.as_deref() != Some(native_id)
            || row.parts.is_none()
        {
            return Err(RunnerError::InvalidResponse);
        }
    }
    Ok(rows)
}

#[cfg(test)]
mod raw_row_tests {
    use super::*;
    #[test]
    fn raw_rows_keep_key_order_and_number_spelling_byte_for_byte() {
        let row = r#"{"info":{"sessionID":"ses_a","id":"msg_1","role":"assistant","time":{"created":1.50e3}},"parts":[{"z":1,"a":2.0}]}"#;
        let body = format!("[ {row} ,\n{row}]");
        let rows = split_rows(body.as_bytes(), "ses_a").unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get(), row);
        assert_eq!(rows[1].get(), row);
        assert!(matches!(
            split_rows(body.as_bytes(), "ses_b"),
            Err(RunnerError::InvalidResponse)
        ));
        assert!(matches!(
            split_rows(
                br#"[{"info":{"sessionID":"ses_a","id":1},"parts":[]}]"#,
                "ses_a"
            ),
            Err(RunnerError::InvalidResponse)
        ));
    }
}
