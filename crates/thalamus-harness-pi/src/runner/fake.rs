//! A scripted stand-in for a Pi 1.3.0 RPC child, using in-memory pipes. It reproduces the
//! measured host behaviors documented in
//! `.cortexkit/internal-docs/investigations/harness-step3-pi.md` (1.1.0) and re-measured unchanged
//! in `.cortexkit/internal-docs/investigations/harness-pi-1.3.0.md`: `prompt` starts a run when
//! idle and queues only with `streamingBehavior` when busy; a bare `steer`/`follow_up` is
//! accepted as `queued` and, when idle, never runs; steers join the running run and one
//! `agent_settled` closes it; `message_end` is written before the entry is stored; `abort`
//! answers once the run is idle and leaves queued work in place; `clear_queue` returns the
//! queued texts. Every byte the runner writes is recorded.
use super::*;
use serde_json::json;
use std::collections::HashMap;
use tokio::{
    io::{duplex, AsyncReadExt, AsyncWriteExt, DuplexStream},
    sync::{oneshot, Notify},
};

#[derive(Debug, Clone)]
pub(super) enum Input {
    User(String),
    Notice { id: String, content: String },
}
impl Input {
    fn text(&self) -> &str {
        match self {
            Input::User(text) | Input::Notice { content: text, .. } => text,
        }
    }
}

#[derive(Default)]
pub(super) struct Script {
    /// The next run waits for `release` (or an abort) before its first answer.
    pub hold: bool,
    /// The module's notice bytes by delivery id, as the bridge would fetch them.
    pub notices: HashMap<String, String>,
    /// The bridge has no notice command, so Pi treats the command line as plain input.
    pub no_notice_command: bool,
    /// The notice entry is stored with bytes other than the module's.
    pub alter_notice_bytes: bool,
    /// A prompt arrives while `agent_settled` is being written; Pi runs it right after.
    pub defer_after_settle: Option<String>,
    /// The deferred run waits for `release` before its first answer.
    pub hold_deferred: bool,
    /// Work (compaction) starts right after settle and runs until `finish_compaction`.
    pub compact_after_settle: bool,
    /// Write no session events at all, only responses.
    pub silent: bool,
    /// Act on prompts but never answer them.
    pub drop_prompt_responses: bool,
    /// Refuse every prompt with this error.
    pub refuse_prompts: Option<String>,
    /// An input handler consumes person text: accepted, never stored.
    pub swallow_user_text: bool,
    /// An input handler consumes the first person text equal to this one.
    pub swallow_once: Option<String>,
    /// Never answer `get_state`.
    pub stall_get_state: bool,
    /// Process identity supplied when the test models a broken pipe to a still-live host.
    pub process_identity: Option<thalamus_harness::process_identity::ProcessIdentity>,
}

pub(super) struct FakeState {
    pub session_id: String,
    pub wire: Vec<u8>,
    pub entries: Vec<Value>,
    pub streaming: bool,
    pub compacting: bool,
    pub steering: Vec<Input>,
    pub follow_up: Vec<Input>,
    pub script: Script,
    pub settles: usize,
    pub runs: usize,
    abort: bool,
    released: bool,
    exit: Option<oneshot::Sender<ExitReason>>,
}

pub(super) struct FakePi {
    pub state: Mutex<FakeState>,
    out: AsyncMutex<Option<DuplexStream>>,
    /// Wakes a held run (release or abort).
    wake: Notify,
    /// Signalled whenever a run ends.
    idle: Notify,
}

fn now_iso() -> &'static str {
    "2026-10-12T00:00:00.000Z"
}

impl FakePi {
    pub(super) fn start(
        session_id: &str,
        entries: Vec<Value>,
        script: Script,
    ) -> (Arc<Self>, PiStdio) {
        let (stdin_near, mut stdin_far) = duplex(1 << 20);
        let (stdout_near, stdout_far) = duplex(1 << 20);
        let (exit_tx, exit_rx) = oneshot::channel();
        let process_identity = script.process_identity.clone();
        let fake = Arc::new(Self {
            state: Mutex::new(FakeState {
                session_id: session_id.into(),
                wire: Vec::new(),
                entries,
                streaming: false,
                compacting: false,
                steering: Vec::new(),
                follow_up: Vec::new(),
                script,
                settles: 0,
                runs: 0,
                abort: false,
                released: false,
                exit: Some(exit_tx),
            }),
            out: AsyncMutex::new(Some(stdout_far)),
            wake: Notify::new(),
            idle: Notify::new(),
        });
        let reader = fake.clone();
        tokio::spawn(async move {
            let mut buffer = Vec::new();
            let mut chunk = vec![0u8; 8192];
            loop {
                let read = match stdin_far.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(read) => read,
                };
                reader.lock().wire.extend_from_slice(&chunk[..read]);
                buffer.extend_from_slice(&chunk[..read]);
                while let Some(end) = buffer.iter().position(|b| *b == b'\n') {
                    let line: Vec<u8> = buffer.drain(..=end).collect();
                    let command: Value = serde_json::from_slice(&line[..end]).unwrap();
                    reader.clone().command(command).await;
                }
            }
            // Pi exits when stdin closes.
            reader.exit(ExitReason::Exited).await;
        });
        let stdio = PiStdio {
            stdin: Box::new(stdin_near),
            stdout: Box::new(stdout_near),
            exited: Box::pin(async move { exit_rx.await.unwrap_or(ExitReason::Unknown) }),
            process_identity,
        };
        (fake, stdio)
    }

    pub(super) fn lock(&self) -> std::sync::MutexGuard<'_, FakeState> {
        self.state.lock().unwrap()
    }

    /// Every record the runner wrote, parsed.
    pub(super) fn wire(&self) -> Vec<Value> {
        self.lock()
            .wire
            .split(|b| *b == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect()
    }

    pub(super) fn release(&self) {
        self.lock().released = true;
        self.wake.notify_waiters();
    }

    pub(super) async fn finish_compaction(&self) {
        self.lock().compacting = false;
        self.send(json!({"type": "compaction_end"})).await;
    }

    pub(super) async fn out_closed(&self) -> bool {
        self.out.lock().await.is_none()
    }

    /// Close the RPC transport without resolving the child-exit future.
    pub(super) async fn drop_transport(&self) {
        self.out.lock().await.take();
    }

    /// The process ends: stdout closes and the exit future resolves.
    pub(super) async fn exit(&self, reason: ExitReason) {
        if let Some(mut out) = self.out.lock().await.take() {
            let _ = out.shutdown().await;
        }
        let exit = self.lock().exit.take();
        if let Some(exit) = exit {
            let _ = exit.send(reason);
        }
    }

    /// Append an entry as another writer of the session would (a person, a branch switch).
    pub(super) fn push_entry(&self, mut entry: Value) -> String {
        let mut state = self.lock();
        let id = format!("{:08x}", state.entries.len() + 1);
        entry["id"] = json!(id);
        if entry.get("parentId").is_none() {
            entry["parentId"] = state
                .entries
                .last()
                .map(|e| e["id"].clone())
                .unwrap_or(Value::Null);
        }
        entry["timestamp"] = json!(now_iso());
        state.entries.push(entry);
        id
    }

    async fn send(&self, value: Value) {
        if value["type"] != "response" && self.lock().script.silent {
            return;
        }
        let mut line = serde_json::to_vec(&value).unwrap();
        line.push(b'\n');
        if let Some(out) = self.out.lock().await.as_mut() {
            let _ = out.write_all(&line).await;
        }
    }

    async fn reply(&self, command: &Value, success: bool, data: Value, error: Option<&str>) {
        let mut response =
            json!({"type": "response", "command": command["type"], "success": success});
        if let Some(id) = command.get("id") {
            response["id"] = id.clone();
        }
        if !data.is_null() {
            response["data"] = data;
        }
        if let Some(error) = error {
            response["error"] = json!(error);
        }
        self.send(response).await;
    }

    async fn queue_update(&self) {
        let (steering, follow_up): (Vec<_>, Vec<_>) = {
            let state = self.lock();
            (
                state.steering.iter().map(|i| i.text().to_owned()).collect(),
                state
                    .follow_up
                    .iter()
                    .map(|i| i.text().to_owned())
                    .collect(),
            )
        };
        self.send(json!({"type": "queue_update", "steering": steering, "followUp": follow_up}))
            .await;
    }

    async fn command(self: Arc<Self>, command: Value) {
        match command["type"].as_str().unwrap_or_default() {
            "get_state" => {
                let data = {
                    let state = self.lock();
                    if state.script.stall_get_state {
                        return;
                    }
                    json!({
                        "sessionId": state.session_id,
                        "isStreaming": state.streaming,
                        "isCompacting": state.compacting,
                        "steeringMode": "all",
                        "pendingMessageCount": state.steering.len() + state.follow_up.len(),
                    })
                };
                self.reply(&command, true, data, None).await;
            }
            "get_entries" => {
                let found = {
                    let state = self.lock();
                    let leaf = state
                        .entries
                        .last()
                        .map(|e| e["id"].clone())
                        .unwrap_or(Value::Null);
                    match command["since"].as_str() {
                        None => Some((state.entries.clone(), leaf)),
                        Some(since) => state
                            .entries
                            .iter()
                            .position(|e| e["id"] == since)
                            .map(|at| (state.entries[at + 1..].to_vec(), leaf)),
                    }
                };
                match found {
                    Some((entries, leaf)) => {
                        self.reply(
                            &command,
                            true,
                            json!({"entries": entries, "leafId": leaf}),
                            None,
                        )
                        .await
                    }
                    None => {
                        let error =
                            format!("Entry not found: {}", command["since"].as_str().unwrap());
                        self.reply(&command, false, Value::Null, Some(&error)).await
                    }
                }
            }
            "prompt" => self.prompt(command).await,
            // Accepted and queued whatever the state; while idle nothing ever runs them.
            "steer" | "follow_up" => {
                let text = command["message"].as_str().unwrap_or_default().to_owned();
                {
                    let mut state = self.lock();
                    if command["type"] == "steer" {
                        state.steering.push(Input::User(text));
                    } else {
                        state.follow_up.push(Input::User(text));
                    }
                }
                self.reply(&command, true, json!({"disposition": "queued"}), None)
                    .await;
                self.queue_update().await;
            }
            "abort" => {
                loop {
                    let idle = self.idle.notified();
                    {
                        let mut state = self.lock();
                        if !state.streaming {
                            state.abort = false;
                            break;
                        }
                        state.abort = true;
                    }
                    self.wake.notify_waiters();
                    idle.await;
                }
                self.reply(&command, true, Value::Null, None).await;
            }
            "clear_queue" => {
                let (steering, follow_up): (Vec<_>, Vec<_>) = {
                    let mut state = self.lock();
                    (
                        state
                            .steering
                            .drain(..)
                            .map(|i| i.text().to_owned())
                            .collect(),
                        state
                            .follow_up
                            .drain(..)
                            .map(|i| i.text().to_owned())
                            .collect(),
                    )
                };
                self.reply(
                    &command,
                    true,
                    json!({"steering": steering, "followUp": follow_up}),
                    None,
                )
                .await;
            }
            _ => {
                self.reply(&command, false, Value::Null, Some("Unknown command"))
                    .await
            }
        }
    }

    async fn prompt(self: Arc<Self>, command: Value) {
        let message = command["message"].as_str().unwrap_or_default().to_owned();
        let behavior = command["streamingBehavior"].as_str().map(str::to_owned);
        let (refusal, drop_response, notice) = {
            let state = self.lock();
            let notice = message
                .strip_prefix("/thalamus-notice ")
                .filter(|_| !state.script.no_notice_command)
                .map(|id| {
                    let mut content = state.script.notices.get(id).cloned().unwrap_or_default();
                    if state.script.alter_notice_bytes {
                        content.push_str(" (altered)");
                    }
                    Input::Notice {
                        id: id.into(),
                        content,
                    }
                });
            (
                state.script.refuse_prompts.clone(),
                state.script.drop_prompt_responses,
                notice,
            )
        };
        if let Some(refusal) = refusal {
            return self
                .reply(&command, false, Value::Null, Some(&refusal))
                .await;
        }
        let answer = |disposition: &str| json!({"disposition": disposition});
        if let Some(notice) = notice {
            // Extension commands run immediately, busy or not.
            let start = {
                let mut state = self.lock();
                if state.streaming {
                    state.steering.push(notice.clone());
                    false
                } else {
                    state.streaming = true;
                    true
                }
            };
            if !drop_response {
                self.reply(&command, true, answer("handled"), None).await;
            }
            if start {
                tokio::spawn(self.run(notice));
            }
            return;
        }
        let input = Input::User(message);
        let busy = self.lock().streaming;
        if busy {
            match behavior.as_deref() {
                Some("steer") => self.lock().steering.push(input),
                Some("followUp") => self.lock().follow_up.push(input),
                _ => {
                    return self
                        .reply(&command, false, Value::Null, Some("Agent is already processing. Specify streamingBehavior ('steer' or 'followUp') to queue the message."))
                        .await
                }
            }
            if !drop_response {
                self.reply(&command, true, answer("queued"), None).await;
            }
            self.queue_update().await;
            return;
        }
        self.lock().streaming = true;
        if !drop_response {
            self.reply(&command, true, answer("started"), None).await;
        }
        tokio::spawn(self.run(input));
    }

    /// Pi writes `message_end` and then stores the entry.
    async fn store(&self, input: &Input) {
        match input {
            Input::User(text) => {
                {
                    let mut state = self.lock();
                    if state.script.swallow_user_text {
                        return;
                    }
                    if state.script.swallow_once.as_deref() == Some(text.as_str()) {
                        state.script.swallow_once = None;
                        return;
                    }
                }
                let content = json!([{"type": "text", "text": text}]);
                self.send(
                    json!({"type": "message_end", "message": {"role": "user", "content": content}}),
                )
                .await;
                self.push_entry(
                    json!({"type": "message", "message": {"role": "user", "content": content}}),
                );
            }
            Input::Notice { id, content } => {
                self.send(json!({"type": "message_end", "message": {"role": "custom", "customType": NOTICE_CUSTOM_TYPE, "content": content}}))
                    .await;
                self.push_entry(json!({"type": "custom_message", "customType": NOTICE_CUSTOM_TYPE, "content": content, "display": false, "details": {"delivery_id": id}}));
            }
        }
    }

    async fn answer(&self, stop: &str, tool: bool) {
        let mut message = json!({
            "role": "assistant",
            "content": [{"type": "text", "text": "PROBE_DONE"}],
            "stopReason": stop,
            "usage": {"input": 11, "output": 2, "cacheRead": 3, "cacheWrite": 0, "totalTokens": 13},
        });
        if tool {
            message["content"] = json!([{"type": "toolCall", "id": "call_1", "name": "bash"}]);
        }
        self.send(json!({"type": "message_end", "message": message}))
            .await;
        self.push_entry(json!({"type": "message", "message": message}));
    }

    /// Boxed so a run can spawn the deferred run after it without a recursive future type.
    fn run(self: Arc<Self>, first: Input) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(self.run_inner(first))
    }

    async fn run_inner(self: Arc<Self>, first: Input) {
        self.lock().runs += 1;
        self.send(json!({"type": "agent_start"})).await;
        let mut inputs = vec![first];
        let mut aborted = false;
        loop {
            self.send(json!({"type": "turn_start"})).await;
            let text: String = inputs.iter().map(Input::text).collect();
            for input in inputs.drain(..) {
                self.store(&input).await;
            }
            let hold = std::mem::take(&mut self.lock().script.hold);
            if hold {
                loop {
                    let notified = self.wake.notified();
                    {
                        let mut state = self.lock();
                        if state.abort || std::mem::take(&mut state.released) {
                            break;
                        }
                    }
                    notified.await;
                }
            }
            if self.lock().abort {
                self.answer("aborted", false).await;
                self.send(json!({"type": "turn_end"})).await;
                aborted = true;
                break;
            }
            if text.contains("TOOL_TURN") {
                self.answer("toolUse", true).await;
                self.send(json!({"type": "tool_execution_start", "toolCallId": "call_1", "toolName": "bash", "args": {}}))
                    .await;
                self.send(json!({"type": "tool_execution_end", "toolCallId": "call_1", "toolName": "bash", "isError": false}))
                    .await;
                self.push_entry(json!({"type": "message", "message": {"role": "toolResult", "content": [{"type": "text", "text": "PROBE_TOOL"}]}}));
            }
            let stop = if text.contains("FAIL") {
                "error"
            } else {
                "stop"
            };
            self.answer(stop, false).await;
            self.send(json!({"type": "turn_end"})).await;
            let mut state = self.lock();
            if !state.steering.is_empty() {
                inputs = std::mem::take(&mut state.steering);
            } else if !state.follow_up.is_empty() {
                inputs = std::mem::take(&mut state.follow_up);
            } else {
                break;
            }
        }
        self.send(json!({"type": "agent_end"})).await;
        let deferred = {
            let mut state = self.lock();
            state.streaming = false;
            state.settles += 1;
            if std::mem::take(&mut state.script.compact_after_settle) {
                state.compacting = true;
            }
            let deferred = state.script.defer_after_settle.take();
            if deferred.is_some() && std::mem::take(&mut state.script.hold_deferred) {
                state.script.hold = true;
            }
            if deferred.is_some() {
                // Already committed to the deferred prompt when the settle is written.
                state.streaming = true;
            }
            deferred
        };
        self.send(json!({"type": "agent_settled", "aborted": aborted}))
            .await;
        self.idle.notify_waiters();
        if let Some(text) = deferred {
            tokio::spawn(self.clone().run(Input::User(text)));
        }
    }
}

#[derive(Default)]
pub(super) struct FakeLauncher {
    pub fakes: Mutex<Vec<Arc<FakePi>>>,
    /// Script for the next launch.
    pub next: Mutex<Script>,
}

impl FakeLauncher {
    pub(super) fn last(&self) -> Arc<FakePi> {
        self.fakes.lock().unwrap().last().unwrap().clone()
    }
}

#[async_trait]
impl Launcher for FakeLauncher {
    async fn launch(
        &self,
        _: &HostHandle,
        native_id: &NativeSessionId,
        mode: LaunchMode,
    ) -> Result<PiStdio, LaunchError> {
        let entries = match mode {
            LaunchMode::Create => Vec::new(),
            // Only the session file survives a restart, so a resumed child starts from the
            // previous child's stored entries with an empty queue.
            LaunchMode::Resume => self
                .fakes
                .lock()
                .unwrap()
                .iter()
                .rev()
                .find(|fake| fake.lock().session_id == native_id.0)
                .map(|fake| fake.lock().entries.clone())
                .ok_or(LaunchError::SessionGone)?,
        };
        let script = std::mem::take(&mut *self.next.lock().unwrap());
        let (fake, stdio) = FakePi::start(&native_id.0, entries, script);
        self.fakes.lock().unwrap().push(fake);
        Ok(stdio)
    }
}
