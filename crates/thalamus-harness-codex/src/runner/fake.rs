//! A scripted Codex app-server for runner tests. Every frame it sends is cloned from the
//! protocol fixtures in `fixtures/` (normalized excerpts of the measured conversation) with
//! only the thread, turn, item and client ids replaced, and every request the runner writes
//! passes through the same `protocol::Reader` checks `Host` applies. Server-side state (the
//! running turn, accepted steers, the thread's history) mirrors the measured behavior in §1.2 of
//! `.cortexkit/internal-docs/investigations/harness-step3-codex.md`.
use super::*;
use crate::protocol::{self, Reader};
use std::collections::VecDeque;

const START: &str = include_str!("../../fixtures/start.jsonl");
const STEER: &str = include_str!("../../fixtures/steer.jsonl");
const INTERRUPT: &str = include_str!("../../fixtures/interrupt.jsonl");
const ERROR: &str = include_str!("../../fixtures/error.jsonl");
/// The private home every fake process reports, and requires back on resume.
const LOCATOR: &str = "fake-home";

/// The JSON-RPC message on one fixture line (0-based).
pub(super) fn fixture(file: &str, line: usize) -> Value {
    let record: Value =
        serde_json::from_str(file.lines().nth(line).expect("fixture line")).expect("fixture JSON");
    record["message"].clone()
}
/// The measured stale-steer error frame.
pub(super) fn stale_steer_error() -> Value {
    fixture(ERROR, 1)
}

#[derive(Clone, Debug)]
pub(super) struct FakeTurn {
    pub(super) id: String,
    pub(super) status: &'static str,
    /// (client id, text) of each user item Codex recorded in this turn.
    pub(super) users: Vec<(String, String)>,
}

/// The private Codex home: it outlives one process, like the rollout on disk.
#[derive(Default)]
pub(super) struct Home {
    pub(super) thread: Option<String>,
    pub(super) turns: Vec<FakeTurn>,
    /// Every request the runner wrote, across processes.
    pub(super) wire: Vec<Value>,
}

/// Inspects a request the runner is about to write.
pub(super) type WriteHook = Box<dyn FnMut(&Value) + Send>;

/// Test controls for how the fake behaves.
#[derive(Default)]
pub(super) struct Control {
    /// Keep a started turn running until the test completes or interrupts it.
    pub(super) hold: bool,
    /// Drop the connection right after the runner writes its next request of this method;
    /// when the flag is true, Codex acted on the request before the connection dropped.
    pub(super) disconnect_after: Option<(Method, bool)>,
    /// Keep accepted steer input across an interrupt and record it in the next turn.
    pub(super) preserve_pending_on_interrupt: bool,
    /// Answer the next `turn/steer` with this error frame (its id is replaced).
    pub(super) steer_error: Option<Value>,
    /// Called with each request after it passes the protocol checks and before Codex sees it.
    pub(super) on_write: Option<WriteHook>,
}

/// Server-side state of one app-server process.
#[derive(Default)]
pub(super) struct Process {
    active: Option<String>,
    /// Steers accepted for the running turn and not yet consumed.
    pending: Vec<(String, String)>,
    /// Input kept across an interrupt, recorded at the start of the next turn.
    carried: Vec<(String, String)>,
    /// Frames written by Codex and not yet read by the runner.
    outbox: VecDeque<Value>,
    alive: bool,
    observed_exit: Option<thalamus_harness::contract::ExitReason>,
}

fn with_id(mut frame: Value, id: &Value) -> Value {
    frame["id"] = id.clone();
    frame
}
fn error(id: &Value, message: String) -> Value {
    json!({"id": id, "error": {"code": -32600, "message": message}})
}
fn user_item(thread: &str, turn: &str, n: usize, client: &str, text: &str) -> Value {
    let mut frame = fixture(START, 8);
    frame["params"]["threadId"] = json!(thread);
    frame["params"]["turnId"] = json!(turn);
    let item = &mut frame["params"]["item"];
    item["id"] = json!(format!("user-{n}"));
    item["clientId"] = json!(client);
    item["content"][0]["text"] = json!(text);
    frame
}
fn turn_frame(file: &str, line: usize, thread: &str, turn: &str) -> Value {
    let mut frame = fixture(file, line);
    if frame["params"].is_object() {
        frame["params"]["threadId"] = json!(thread);
        frame["params"]["turn"]["id"] = json!(turn);
    } else {
        frame["result"]["turn"]["id"] = json!(turn);
    }
    frame
}

impl Process {
    /// Record `users` in the running turn and emit their user items.
    fn record(&mut self, home: &mut Home, users: Vec<(String, String)>) {
        let thread = home.thread.clone().unwrap_or_default();
        let turn = self.active.clone().expect("a running turn");
        for (client, text) in users {
            let record = home.turns.last_mut().expect("turn record");
            record.users.push((client.clone(), text.clone()));
            let n = record.users.len();
            self.outbox
                .push_back(user_item(&thread, &turn, n, &client, &text));
        }
    }

    /// End the running turn: consume accepted steers, answer, then the terminal event.
    pub(super) fn finish(&mut self, home: &mut Home) {
        let Some(turn) = self.active.clone() else {
            return;
        };
        let pending = std::mem::take(&mut self.pending);
        self.record(home, pending);
        let thread = home.thread.clone().unwrap_or_default();
        let mut answer = fixture(START, 9);
        answer["params"]["threadId"] = json!(thread);
        answer["params"]["turnId"] = json!(turn);
        self.outbox.push_back(answer);
        self.outbox.push_back(turn_frame(START, 10, &thread, &turn));
        home.turns.last_mut().expect("turn record").status = "completed";
        self.active = None;
    }

    fn serve(&mut self, home: &mut Home, control: &mut Control, request: &Value) -> Value {
        let id = &request["id"];
        let params = &request["params"];
        let thread = home.thread.clone().unwrap_or_else(|| "T".into());
        match request["method"].as_str().unwrap_or_default() {
            "thread/start" => {
                home.thread = Some(thread);
                with_id(fixture(START, 4), id)
            }
            "thread/resume" => {
                if home.thread.as_deref() == params["threadId"].as_str() {
                    json!({"id": id, "result": {"thread": {"id": thread, "turns": []}}})
                } else {
                    error(id, "thread not found".into())
                }
            }
            "thread/read" => {
                let turns: Vec<Value> = home
                    .turns
                    .iter()
                    .map(|turn| {
                        json!({
                            "id": turn.id,
                            "status": turn.status,
                            // Readback item ids differ from live ids (§2.3); client ids survive.
                            "items": turn.users.iter().enumerate().map(|(n, (client, text))| json!({
                                "type": "userMessage", "id": format!("item-{}", 2 * n + 1),
                                "clientId": client, "content": [{"type": "text", "text": text}],
                            })).collect::<Vec<_>>(),
                            "itemsView": "full",
                            "error": null,
                        })
                    })
                    .collect();
                json!({"id": id, "result": {"thread": {"id": thread, "turns": turns}}})
            }
            "turn/start" => {
                // Codex would fold this into the running turn as steering; the runner must
                // never send it, so the fake refuses to model it at all.
                assert!(self.active.is_none(), "turn/start reached a busy thread");
                let turn = format!("U{}", home.turns.len() + 1);
                home.turns.push(FakeTurn {
                    id: turn.clone(),
                    status: "inProgress",
                    users: Vec::new(),
                });
                self.active = Some(turn.clone());
                let reply = with_id(turn_frame(START, 6, &thread, &turn), id);
                self.outbox.push_back(turn_frame(START, 7, &thread, &turn));
                let mut users = std::mem::take(&mut self.carried);
                users.push((
                    params["clientUserMessageId"]
                        .as_str()
                        .unwrap_or_default()
                        .into(),
                    params["input"][0]["text"]
                        .as_str()
                        .unwrap_or_default()
                        .into(),
                ));
                self.record(home, users);
                if !control.hold {
                    self.finish(home);
                }
                reply
            }
            "turn/steer" => {
                if let Some(frame) = control.steer_error.take() {
                    return with_id(frame, id);
                }
                let expected = params["expectedTurnId"].as_str().unwrap_or_default();
                match self.active.as_deref() {
                    Some(active) if active == expected => {
                        self.pending.push((
                            params["clientUserMessageId"]
                                .as_str()
                                .unwrap_or_default()
                                .into(),
                            params["input"][0]["text"]
                                .as_str()
                                .unwrap_or_default()
                                .into(),
                        ));
                        let mut reply = with_id(fixture(STEER, 1), id);
                        reply["result"]["turnId"] = json!(active);
                        reply
                    }
                    // Message format Codex 0.144.0 returned for a stale `expectedTurnId`
                    // while another turn was running (fixtures/error.jsonl).
                    Some(active) => error(
                        id,
                        format!("expected active turn id {expected} but found {active}"),
                    ),
                    // Not measured: Codex's app-server source (`turn_processor.rs`) answers a
                    // steer with no running turn with this message.
                    None => error(id, "no active turn to steer".into()),
                }
            }
            "turn/interrupt" => {
                let target = params["turnId"].as_str().unwrap_or_default();
                if self.active.as_deref() != Some(target) {
                    return error(id, "no active turn to interrupt".into());
                }
                let reply = with_id(fixture(INTERRUPT, 1), id);
                self.outbox
                    .push_back(turn_frame(INTERRUPT, 2, &thread, target));
                home.turns.last_mut().expect("turn record").status = "interrupted";
                self.active = None;
                let pending = std::mem::take(&mut self.pending);
                if control.preserve_pending_on_interrupt {
                    self.carried = pending;
                }
                reply
            }
            other => panic!("the fake app-server does not model {other}"),
        }
    }
}

pub(super) struct FakeCodex {
    home: Arc<Mutex<Home>>,
    control: Arc<Mutex<Control>>,
    process: Arc<Mutex<Process>>,
    decoder: Reader<std::io::Empty>,
}

impl Connection for FakeCodex {
    fn thread_start_params(&self) -> Value {
        fixture(START, 3)["params"].clone()
    }
    fn locator(&self) -> Option<String> {
        Some(LOCATOR.into())
    }
    fn call(&mut self, method: Method, params: Value, _: Duration) -> Result<Value, CallError> {
        let mut process = lock(&self.process);
        if !process.alive {
            return Err(CallError::Unavailable("host is stopped".into()));
        }
        let request = self
            .decoder
            .request(method, params)
            .map_err(CallError::Refused)?;
        let mut control = lock(&self.control);
        if let Some(hook) = control.on_write.as_mut() {
            hook(&request);
        }
        let mut home = lock(&self.home);
        home.wire.push(request.clone());
        if let Some((target, applied)) = control.disconnect_after {
            if target == method {
                control.disconnect_after = None;
                if applied {
                    process.serve(&mut home, &mut control, &request);
                }
                process.alive = false;
                return Err(CallError::Uncertain("Codex RPC EOF".into()));
            }
        }
        let reply = process.serve(&mut home, &mut control, &request);
        drop((home, control, process));
        match self.decoder.decode(reply) {
            Ok(Event::Reply { result, .. }) => Ok(result),
            Ok(Event::Error { code, message, .. }) => Err(CallError::Rejected { code, message }),
            other => panic!("fake reply did not decode as a reply: {other:?}"),
        }
    }
    fn next_event(&mut self, _: Duration) -> Result<Event, EventError> {
        let frame = {
            let mut process = lock(&self.process);
            if !process.alive {
                return Err(EventError::Gone("host is stopped".into()));
            }
            // Like `Host`, a wait with nothing to read times out and the process stays up.
            process.outbox.pop_front().ok_or(EventError::Timeout)?
        };
        self.decoder.decode(frame).map_err(EventError::Gone)
    }
    fn answer(&mut self, id: &Id, result: Value, _: Duration) -> Result<(), CallError> {
        let frame = self
            .decoder
            .reply_to_server(id, result)
            .map_err(CallError::Refused)?;
        lock(&self.home).wire.push(frame);
        Ok(())
    }
    fn alive(&self) -> bool {
        lock(&self.process).alive
    }
    fn process_alive(&self) -> Option<bool> {
        Some(lock(&self.process).alive)
    }
    fn exit_reason(&mut self) -> thalamus_harness::contract::ExitReason {
        let process = lock(&self.process);
        process.observed_exit.unwrap_or_else(|| {
            if process.alive {
                thalamus_harness::contract::ExitReason::TransportLost
            } else {
                thalamus_harness::contract::ExitReason::Unknown
            }
        })
    }
    fn stop(&mut self) {
        lock(&self.process).alive = false;
    }
}

#[derive(Default)]
pub(super) struct FakeLauncher {
    pub(super) home: Arc<Mutex<Home>>,
    pub(super) control: Arc<Mutex<Control>>,
    current: Mutex<Option<Arc<Mutex<Process>>>>,
}
impl Launcher for FakeLauncher {
    fn launch(
        &self,
        _: &HostHandle,
        mode: &LaunchMode,
    ) -> Result<Box<dyn Connection>, LaunchError> {
        if let LaunchMode::Resume { thread, locator } = mode {
            if lock(&self.home).thread.as_deref() != Some(thread.0.as_str())
                || locator.as_deref() != Some(LOCATOR)
            {
                return Err(LaunchError::SessionGone);
            }
        }
        let process = Arc::new(Mutex::new(Process {
            alive: true,
            ..Process::default()
        }));
        *lock(&self.current) = Some(process.clone());
        let mut decoder = Reader::new(std::io::empty());
        decoder
            .request(Method::Initialize, protocol::initialize_params())
            .expect("initialize request");
        decoder.decode(fixture(START, 1)).expect("initialize reply");
        Ok(Box::new(FakeCodex {
            home: self.home.clone(),
            control: self.control.clone(),
            process,
            decoder,
        }))
    }
}
impl FakeLauncher {
    fn process(&self) -> Arc<Mutex<Process>> {
        lock(&self.current).clone().expect("a launched process")
    }
    /// The process dies without the runner having written or read anything.
    pub(super) fn kill(&self) {
        let process = self.process();
        let mut process = lock(&process);
        process.alive = false;
        process.observed_exit = Some(thalamus_harness::contract::ExitReason::Killed);
    }
    /// Record a natural child exit or a cause the fixture cannot establish.
    pub(super) fn exit_as(&self, reason: thalamus_harness::contract::ExitReason) {
        let process = self.process();
        let mut process = lock(&process);
        process.alive = false;
        process.observed_exit = Some(reason);
    }
    /// Codex finishes the running turn on its side; the runner has not read it yet.
    pub(super) fn complete(&self) {
        let process = self.process();
        let mut process = lock(&process);
        process.finish(&mut lock(&self.home));
    }
    /// Codex sends this server request (a frame from `fixtures/reverse.jsonl`) on the
    /// running turn; its thread and turn ids are replaced with the live ones.
    pub(super) fn server_request(&self, mut frame: Value) {
        let process = self.process();
        let mut process = lock(&process);
        frame["params"]["threadId"] = json!(lock(&self.home).thread.clone());
        if frame["params"].get("turnId").is_some() {
            frame["params"]["turnId"] = json!(process.active.clone());
        }
        process.outbox.push_back(frame);
    }
    /// Every reply the runner wrote to a server request, across processes.
    pub(super) fn answers(&self) -> Vec<Value> {
        lock(&self.home)
            .wire
            .iter()
            .filter(|frame| frame.get("method").is_none())
            .cloned()
            .collect()
    }
    pub(super) fn control(&self) -> MutexGuard<'_, Control> {
        lock(&self.control)
    }
    /// Params of every request of `method` the runner wrote, across processes.
    pub(super) fn wire(&self, method: &str) -> Vec<Value> {
        lock(&self.home)
            .wire
            .iter()
            .filter(|request| request["method"] == method)
            .map(|request| request["params"].clone())
            .collect()
    }
    /// Texts of every user item in the thread's history.
    pub(super) fn history_texts(&self) -> Vec<String> {
        lock(&self.home)
            .turns
            .iter()
            .flat_map(|turn| turn.users.iter().map(|(_, text)| text.clone()))
            .collect()
    }
}
