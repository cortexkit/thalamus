//! The RPC pipe against a stand-in for Pi's RPC mode, and that stand-in for the tests of
//! the Pi host that drive Pi through the pipe.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::AsyncReadExt;

/// What the stand-in answers with.
pub(crate) struct FakeState {
    pub streaming: bool,
    pub model: (String, String),
    /// The models `set_model` takes and `get_available_models` lists.
    pub models: Vec<Value>,
    /// Keep the answer to commands of this type back until [`FakePi::release_held`]; the
    /// events the command writes (Pi settling, for `abort`) still go out at once. Real
    /// Pi can answer `abort` well after it settled.
    pub hold: Option<&'static str>,
}

/// A stand-in for Pi's RPC mode on an in-memory pipe: it records every command the
/// module writes and answers it the way Pi 1.5.0 does (`docs/rpc-commands.md`), and
/// writes whatever events a test hands it.
pub(crate) struct FakePi {
    pub rpc: Arc<PiRpc>,
    pub commands: Arc<Mutex<Vec<Value>>>,
    pub state: Arc<Mutex<FakeState>>,
    out: tokio::sync::mpsc::UnboundedSender<Value>,
    /// The answers held back while `hold` names their command.
    held: Arc<Mutex<Vec<Value>>>,
}

pub(crate) fn model(provider: &str, id: &str) -> Value {
    json!({"provider": provider, "id": id, "api": "openai-completions",
        "contextWindow": 4000, "maxTokens": 300})
}

impl FakePi {
    pub fn start() -> Self {
        let (module, pi) = tokio::io::duplex(1 << 20);
        let (stdout, stdin) = tokio::io::split(module);
        let rpc = PiRpc::spawn("fake", stdout, stdin);
        let (pi_in, mut pi_out) = tokio::io::split(pi);
        let (out, mut outgoing) = tokio::sync::mpsc::unbounded_channel::<Value>();
        tokio::spawn(async move {
            while let Some(record) = outgoing.recv().await {
                let mut line = record.to_string();
                line.push('\n');
                if pi_out.write_all(line.as_bytes()).await.is_err() {
                    break;
                }
            }
        });
        let commands = Arc::new(Mutex::new(Vec::new()));
        let state = Arc::new(Mutex::new(FakeState {
            streaming: false,
            model: ("test".into(), "pi-model".into()),
            models: vec![model("test", "pi-model"), model("test", "other-model")],
            hold: None,
        }));
        let held = Arc::new(Mutex::new(Vec::new()));
        let (seen, answers, replies, holding) =
            (commands.clone(), state.clone(), out.clone(), held.clone());
        tokio::spawn(async move {
            let mut reader = tokio::io::BufReader::new(pi_in);
            let mut line = Vec::new();
            while let Ok(Some(_)) = next_record(&mut reader, &mut line, MAX_RECORD_BYTES).await {
                let Ok(command) = serde_json::from_slice::<Value>(&line) else {
                    continue;
                };
                seen.lock().unwrap().push(command.clone());
                let hold = answers
                    .lock()
                    .unwrap()
                    .hold
                    .is_some_and(|kind| command["type"] == kind);
                for record in answer(&command, &answers) {
                    if hold && record["type"] == "response" {
                        holding.lock().unwrap().push(record);
                    } else {
                        let _ = replies.send(record);
                    }
                }
            }
        });
        Self {
            rpc,
            commands,
            state,
            out,
            held,
        }
    }

    /// Write the answers held back by `hold`, once there is one, and hold no more.
    pub async fn release_held(&self) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while self.held.lock().unwrap().is_empty() {
            assert!(tokio::time::Instant::now() < deadline, "no answer was held");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.state.lock().unwrap().hold = None;
        for record in std::mem::take(&mut *self.held.lock().unwrap()) {
            self.out.send(record).unwrap();
        }
    }

    /// Have the stand-in write `record`, as Pi writes an event.
    pub fn emit(&self, record: Value) {
        if record["type"] == "agent_start" {
            self.state.lock().unwrap().streaming = true;
        }
        if record["type"] == "agent_settled" {
            self.state.lock().unwrap().streaming = false;
        }
        self.out.send(record).unwrap();
    }

    /// The type of every command written so far, in order, but for reads of the models
    /// list: the pipe reads it once, in the background, so when it does is left out.
    pub fn kinds(&self) -> Vec<String> {
        self.commands
            .lock()
            .unwrap()
            .iter()
            .filter_map(|command| command["type"].as_str().map(str::to_owned))
            .filter(|kind| kind != "get_available_models")
            .collect()
    }

    /// Waits until Pi's busy state, as the pipe has read it, is `busy`.
    pub async fn until_busy(&self, busy: Option<bool>) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while self.rpc.busy() != busy {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the pipe never read busy = {busy:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

fn answer(command: &Value, state: &Mutex<FakeState>) -> Vec<Value> {
    let id = command["id"].clone();
    let kind = command["type"].as_str().unwrap_or_default();
    let ok = |data: Option<Value>| {
        let mut reply = json!({"id": id, "type": "response", "command": kind, "success": true});
        if let Some(data) = data {
            reply["data"] = data;
        }
        reply
    };
    let mut state = state.lock().unwrap();
    match kind {
        "get_state" => vec![ok(Some(json!({
            "isStreaming": state.streaming, "pendingMessageCount": 0, "thinkingLevel": "off",
            "model": {"provider": state.model.0, "id": state.model.1},
        })))],
        "clear_queue" => vec![ok(Some(json!({"steering": [], "followUp": []})))],
        "abort" => {
            // Pi answers `abort` only once the turn it stops has settled.
            let mut records = Vec::new();
            if std::mem::take(&mut state.streaming) {
                records.push(json!({"type": "agent_settled", "aborted": true}));
            }
            records.push(ok(None));
            records
        }
        "set_model" => {
            let (provider, model) = (
                command["provider"].as_str().unwrap_or_default(),
                command["modelId"].as_str().unwrap_or_default(),
            );
            match state
                .models
                .iter()
                .find(|found| found["provider"] == provider && found["id"] == model)
                .cloned()
            {
                Some(found) => {
                    state.model = (provider.to_owned(), model.to_owned());
                    vec![ok(Some(found))]
                }
                None => vec![json!({"id": id, "type": "response", "command": kind,
                    "success": false, "error": format!("Model not found: {provider}/{model}")})],
            }
        }
        "set_thinking_level" => vec![ok(None)],
        "get_available_models" => vec![ok(Some(json!({"models": state.models})))],
        _ => vec![
            json!({"id": id, "type": "response", "command": kind, "success": false,
            "error": format!("Unknown command: {kind}")}),
        ],
    }
}

/// Answers are matched by id, not order, and a `get_state` answer sets the run state;
/// `agent_start` and `agent_settled` change it, and each change is heard once.
#[tokio::test]
async fn run_state_follows_get_state_and_pis_run_events() {
    let pi = FakePi::start();
    let heard = Arc::new(AtomicUsize::new(0));
    let count = heard.clone();
    pi.rpc.on_change(Arc::new(move || {
        count.fetch_add(1, Ordering::SeqCst);
    }));
    assert_eq!(pi.rpc.busy(), None);
    let state = pi.rpc.get_state().await.unwrap();
    assert_eq!(state["isStreaming"], false);
    assert_eq!(pi.rpc.busy(), Some(false));
    assert_eq!(
        pi.rpc.model(),
        Some(("test".to_owned(), "pi-model".to_owned()))
    );
    assert_eq!(heard.load(Ordering::SeqCst), 1);
    pi.emit(json!({"type": "agent_start"}));
    pi.until_busy(Some(true)).await;
    // A second low-level run inside the same turn changes nothing.
    pi.emit(json!({"type": "agent_start"}));
    pi.emit(json!({"type": "agent_settled", "aborted": false}));
    pi.until_busy(Some(false)).await;
    assert_eq!(heard.load(Ordering::SeqCst), 3);
}

/// Answers out of order reach their own callers; a refusal carries Pi's text.
#[tokio::test]
async fn answers_are_matched_by_id_and_a_refusal_carries_pis_error() {
    let (module, pi) = tokio::io::duplex(1 << 16);
    let (stdout, stdin) = tokio::io::split(module);
    let rpc = PiRpc::spawn("test", stdout, stdin);
    let (mut pi_in, mut pi_out) = tokio::io::split(pi);
    let first = tokio::spawn({
        let rpc = rpc.clone();
        async move {
            rpc.call(json!({"type": "get_state"}), COMMAND_DEADLINE)
                .await
        }
    });
    let second = tokio::spawn({
        let rpc = rpc.clone();
        async move {
            rpc.call(
                json!({"type": "set_model", "provider": "x", "modelId": "y"}),
                COMMAND_DEADLINE,
            )
            .await
        }
    });
    let mut written = Vec::new();
    while written.iter().filter(|byte| **byte == b'\n').count() < 2 {
        let mut chunk = [0u8; 256];
        let read = pi_in.read(&mut chunk).await.unwrap();
        written.extend_from_slice(&chunk[..read]);
    }
    let commands: Vec<Value> = written
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    let id = |kind: &str| {
        commands
            .iter()
            .find(|command| command["type"] == kind)
            .unwrap()["id"]
            .clone()
    };
    let (state, model) = (id("get_state"), id("set_model"));
    assert_ne!(state, model);
    // A record split by a CR LF, one Pi never asked for, and the two answers backwards.
    let records = format!(
        "{}\r\n{}\n{}\n",
        json!({"id": model, "type": "response", "command": "set_model", "success": false, "error": "Model not found: x/y"}),
        json!({"id": "someone-else", "type": "response", "command": "get_state", "success": true}),
        json!({"id": state, "type": "response", "command": "get_state", "success": true, "data": {"isStreaming": true}}),
    );
    pi_out.write_all(records.as_bytes()).await.unwrap();
    assert_eq!(
        second.await.unwrap(),
        Err(RpcError::Refused("Model not found: x/y".into()))
    );
    assert_eq!(first.await.unwrap().unwrap()["isStreaming"], true);
    assert_eq!(rpc.busy(), Some(true));
}

/// Stored user and extension messages are counted, an extension's question is answered
/// as cancelled, a record over the size limit is dropped, and the end of Pi's stdout
/// fails a waiting call and makes the run state unknown again.
#[tokio::test]
async fn messages_are_counted_questions_cancelled_and_the_end_of_stdout_fails_calls() {
    let (module, pi) = tokio::io::duplex(1 << 22);
    let (stdout, stdin) = tokio::io::split(module);
    let rpc = PiRpc::spawn("test", stdout, stdin);
    let (mut pi_in, mut pi_out) = tokio::io::split(pi);
    let long = "x".repeat(MAX_RECORD_BYTES + 10);
    let records = [
        json!({"type": "agent_start"}).to_string(),
        json!({"type": "message_end", "message": {"role": "user", "content": "one"}}).to_string(),
        json!({"type": "message_end", "message": {"role": "assistant", "content": []}})
            .to_string(),
        json!({"type": "message_end", "message": {"role": "custom", "customType": "cortexkit:note"}})
            .to_string(),
        // Too long to keep: dropped, and the records after it still read.
        json!({"type": "message_end", "message": {"role": "user", "content": long}}).to_string(),
        json!({"type": "extension_ui_request", "id": "q1", "method": "confirm", "title": "Proceed?"})
            .to_string(),
    ];
    pi_out
        .write_all(format!("{}\n", records.join("\n")).as_bytes())
        .await
        .unwrap();
    let mut answer = Vec::new();
    while !answer.ends_with(b"\n") {
        let mut chunk = [0u8; 256];
        let read = pi_in.read(&mut chunk).await.unwrap();
        answer.extend_from_slice(&chunk[..read]);
    }
    assert_eq!(
        serde_json::from_slice::<Value>(answer.strip_suffix(b"\n").unwrap()).unwrap(),
        json!({"type": "extension_ui_response", "id": "q1", "cancelled": true})
    );
    assert_eq!(rpc.stored(), 2);
    assert_eq!(rpc.busy(), Some(true));
    let waiting = tokio::spawn({
        let rpc = rpc.clone();
        async move { rpc.call(json!({"type": "abort"}), ABORT_DEADLINE).await }
    });
    let mut command = Vec::new();
    while !command.ends_with(b"\n") {
        let mut chunk = [0u8; 256];
        let read = pi_in.read(&mut chunk).await.unwrap();
        command.extend_from_slice(&chunk[..read]);
    }
    pi_out.shutdown().await.unwrap();
    assert_eq!(waiting.await.unwrap(), Err(RpcError::Closed));
    assert_eq!(rpc.busy(), None);
    assert_eq!(
        rpc.call(json!({"type": "get_state"}), COMMAND_DEADLINE)
            .await,
        Err(RpcError::Closed)
    );
}

/// Closing the pipe closes Pi's stdin, Pi's orderly shutdown; later commands fail.
#[tokio::test]
async fn close_ends_pis_stdin() {
    let (module, pi) = tokio::io::duplex(1 << 16);
    let (stdout, stdin) = tokio::io::split(module);
    let rpc = PiRpc::spawn("test", stdout, stdin);
    let (mut pi_in, _pi_out) = tokio::io::split(pi);
    rpc.close().await;
    let mut rest = Vec::new();
    assert_eq!(pi_in.read_to_end(&mut rest).await.unwrap(), 0);
    assert_eq!(
        rpc.call(json!({"type": "get_state"}), COMMAND_DEADLINE)
            .await,
        Err(RpcError::Closed)
    );
}
