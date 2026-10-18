use super::*;
use http_body_util::BodyExt;

/// OpenCode 2.0.26 refuses a history page larger than 200 rows. MAX_PAGES bounds how many
/// pages one reconciliation reads; a session whose unread history exceeds PAGE * MAX_PAGES
/// rows is refused rather than half-read.
const PAGE: usize = 200;
const MAX_PAGES: usize = 100;

impl Runner {
    /// The session's complete history, oldest first.
    pub async fn history(&self, handle: &SessionHandle) -> Result<Vec<Value>, RunnerError> {
        let lock = self.session(handle)?;
        let state = lock.lock().await;
        if state.checkpoint.handle != *handle || state.checkpoint.status == SessionStatus::Closed {
            return Err(RunnerError::NotAdmitted);
        }
        self.read_history(handle, None).await
    }
    /// Rows newer than the history row `stop`, oldest first; all rows when `stop` is None.
    /// OpenCode 2 pages newest first and follows `cursor.next` toward older rows.
    pub(super) async fn read_history(
        &self,
        handle: &SessionHandle,
        stop: Option<&str>,
    ) -> Result<Vec<Value>, RunnerError> {
        let base = format!(
            "/api/session/{}/message?limit={PAGE}",
            http::segment(&handle.native_id.0)
        );
        let mut rows = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let path = match &cursor {
                Some(cursor) => format!("{base}&cursor={}", http::segment(cursor)),
                None => base.clone(),
            };
            let value = self
                .inner
                .http
                .json("GET", &path, None, self.inner.options.http_timeout)
                .await?
                .ok_or(RunnerError::Gone)?;
            let next = value["cursor"]["next"].as_str().map(str::to_owned);
            let page = http::data(value)?
                .as_array()
                .cloned()
                .ok_or(RunnerError::InvalidResponse)?;
            if page
                .iter()
                .any(|row| !row["id"].is_string() || !row["type"].is_string())
            {
                return Err(RunnerError::InvalidResponse);
            }
            for row in page.iter() {
                if stop.is_some_and(|stop| row["id"] == stop) {
                    rows.reverse();
                    return Ok(rows);
                }
                rows.push(row.clone());
            }
            if page.len() < PAGE || next.is_none() {
                rows.reverse();
                return Ok(rows);
            }
            cursor = next;
        }
        Err(RunnerError::InvalidResponse)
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
                "/api/session/active",
                None,
                self.inner.options.http_timeout,
            )
            .await?
            .ok_or(RunnerError::InvalidResponse)?;
        let active = http::data(value)?;
        let active = active.as_object().ok_or(RunnerError::InvalidResponse)?;
        // A session absent from the active list is idle; any present entry is an execution
        // the host owns, whatever its sub-state.
        match active.get(&handle.native_id.0) {
            None => Ok(SessionStatus::Idle),
            Some(entry) if entry.is_object() => Ok(SessionStatus::Busy),
            Some(_) => Err(RunnerError::InvalidResponse),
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
    /// Turn ends come only from here. The event stream is volatile by contract, so every
    /// `idle` row newer than the baseline becomes exactly one turn end, in history order,
    /// and the baseline then moves past it; reading the same rows again emits nothing.
    pub(super) async fn reconcile_locked(&self, state: &mut Session) -> Result<(), RunnerError> {
        state.checkpoint.reconciled = false;
        self.save(state)?;
        let handle = state.checkpoint.handle.clone();
        // History before status: an execution that ends between the two reads then shows as
        // idle with its row not yet read (picked up next time), never as a stored end
        // followed by a running status that would open a turn no execution backs.
        let rows = self
            .read_history(&handle, state.checkpoint.idle_baseline.as_deref())
            .await?;
        let status = self.read_status(&handle).await?;
        let receipts = self.ledger().session_receipts(&handle.id)?;
        let mut unresolved = false;
        for receipt in receipts {
            if matches!(
                receipt.state,
                ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
            ) && receipt.host_metadata.is_some()
            {
                unresolved |= self.resolve(state, &receipt).await?.1;
            }
        }
        for (index, row) in rows.iter().enumerate() {
            if row["type"] != "idle" {
                continue;
            }
            let outcome = match row["outcome"].as_str() {
                Some("succeeded") => TurnOutcome::Succeeded,
                Some("interrupted") => TurnOutcome::Interrupted,
                // `failed`, and any outcome this pinned host version never produced.
                _ => TurnOutcome::Failed,
            };
            // Did the input this turn waits for reach history before this execution ended?
            let consumed =
                state.checkpoint.anchor.as_ref().is_none_or(|anchor| {
                    rows[..index].iter().any(|earlier| earlier["id"] == *anchor)
                });
            let waiting = state.checkpoint.anchor.clone();
            self.end_epoch(state, outcome)?;
            if !consumed {
                // That execution ended before taking our latest input, which still waits in
                // the host inbox; the host starts another execution for it.
                self.reserve_epoch(state);
                state.checkpoint.anchor = waiting;
            }
            state.checkpoint.idle_baseline = row["id"].as_str().map(str::to_owned);
            self.save(state)?;
        }
        state.checkpoint.status = status;
        if status == SessionStatus::Busy {
            self.start_epoch(state)?;
        }
        state.checkpoint.reconciled = !unresolved;
        self.save(state)
    }
    pub(super) async fn drain(&self, state: &mut Session) -> Result<(), RunnerError> {
        let receipts = self
            .ledger()
            .session_receipts(&state.checkpoint.handle.id)?;
        for receipt in receipts {
            if receipt.state == ReceiptState::Accepted {
                self.drive(state, receipt).await?;
            }
        }
        Ok(())
    }
    /// Plugin observations can be lost and are independent of the runner's stream
    /// generations. Read history and status rather than treating an observation as proof of
    /// completion; this hook handler never asks core or dispatches a queued prompt.
    pub async fn observe(&self, handle: &SessionHandle, event: Value) -> Result<(), RunnerError> {
        let session = self.session(handle)?;
        let mut state = session.lock().await;
        if state.checkpoint.handle != *handle || state.checkpoint.status == SessionStatus::Closed {
            return Err(RunnerError::NotAdmitted);
        }
        let named = [
            &event["sessionID"],
            &event["data"]["sessionID"],
            &event["properties"]["sessionID"],
        ];
        if !named.iter().any(|id| **id == handle.native_id.0) {
            return Ok(());
        }
        self.reconcile_locked(&mut state).await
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
    /// Apply one `/api/event` frame: `{type, data: {sessionID, …}, durable?: {seq}}`.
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
        if event["data"]["sessionID"] != handle.native_id.0 {
            return Ok(());
        }
        state.checkpoint.ingress = stamp.sequence;
        // Durable events carry a gap-free per-session sequence; one already applied is a
        // repeat and must not start or end anything twice.
        if let Some(seq) = event["durable"]["seq"].as_u64() {
            if seq <= state.checkpoint.durable_seq {
                return self.save(&state);
            }
            state.checkpoint.durable_seq = seq;
        }
        match event["type"].as_str() {
            Some("session.execution.started") => {
                if state.checkpoint.active && state.checkpoint.announced {
                    // A new execution while the last one is still open means its end was
                    // missed; settle it from history before opening this one.
                    self.reconcile_locked(&mut state).await?;
                }
                self.start_epoch(&mut state)?;
            }
            Some(
                "session.execution.succeeded"
                | "session.execution.failed"
                | "session.execution.interrupted",
            ) => {
                self.reconcile_locked(&mut state).await?;
                self.drain(&mut state).await?;
            }
            Some("session.inbox.delivered") => {
                let delivered = event["data"]["inboxID"].clone();
                let receipts = self.ledger().session_receipts(&handle.id)?;
                for receipt in receipts {
                    if matches!(
                        receipt.state,
                        ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
                    ) && receipt
                        .host_metadata
                        .as_ref()
                        .is_some_and(|ids| delivered == ids.message_id.0)
                    {
                        self.resolve(&mut state, &receipt).await?;
                    }
                }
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
