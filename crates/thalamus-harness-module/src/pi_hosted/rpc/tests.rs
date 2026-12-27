//! The RPC pipe against a stand-in for Pi's RPC mode, and that stand-in for the tests of
//! the Pi host that drive Pi through the pipe.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::AsyncReadExt;

#[test]
fn only_an_explicit_handled_disposition_proves_input_was_consumed() {
    assert_eq!(
        PiRpc::delivery_result(Ok(json!({"disposition":"handled"}))),
        Err(RpcError::InputHandled)
    );
    for data in [
        json!({"disposition":"started"}),
        json!({"disposition":"queued"}),
        json!({"disposition":"future"}),
        json!({}),
        Value::Null,
    ] {
        assert_eq!(PiRpc::delivery_result(Ok(data)), Ok(()));
    }
    for error in [
        RpcError::Timeout,
        RpcError::Closed,
        RpcError::NotWritten,
        RpcError::Unreadable,
        RpcError::Refused {
            command: None,
            message: Some("handled".into()),
        },
    ] {
        assert_eq!(PiRpc::delivery_result(Err(error.clone())), Err(error));
    }
}

#[test]
fn text_only_delivery_commands_keep_the_pre_image_holder_fingerprint_shape() {
    assert_eq!(
        PiRpc::delivery_command("text", &[], false),
        json!({"type":"prompt","message":"text","streamingBehavior":"followUp"})
    );
    assert_eq!(
        PiRpc::delivery_command("text", &[], true),
        json!({"type":"steer","message":"text"})
    );
}

#[tokio::test]
async fn prompts_and_steers_carry_pi_image_content_without_changing_text() {
    let pi = FakePi::start();
    let images = [json!({"type":"image","data":"YWJj","mimeType":"image/png"})];
    for steer in [false, true] {
        pi.rpc.deliver("photo", "", &images, steer).await.unwrap();
    }
    let commands = pi.commands.lock().unwrap();
    for (command, kind) in commands.iter().zip(["prompt", "steer"]) {
        assert_eq!(command["type"], kind);
        assert_eq!(command["message"], "");
        assert_eq!(command["images"], json!(images));
    }
    assert_eq!(commands.len(), 2);
}

/// What the stand-in answers with.
pub(crate) struct FakeState {
    pub streaming: bool,
    pub model: (String, String),
    /// The models `set_model` takes and `get_available_models` lists; one whose
    /// `reasoning` is false runs only at thinking level `off`.
    pub models: Vec<Value>,
    /// Keep the answer to commands of this type back until [`FakePi::release_held`]; the
    /// events the command writes (Pi settling, for `abort`) still go out at once. Real
    /// Pi can answer `abort` well after it settled.
    pub hold: Option<&'static str>,
    /// The user texts waiting in Pi's queue, which `clear_queue` removes and lists. Pi
    /// queues an extension's own message too, but never lists it.
    pub queued: Vec<String>,
    /// The thinking level Pi runs.
    pub level: String,
    /// The level Pi's settings give a model (`defaultThinkingLevel`), if they give one.
    /// `set_model` applies it, and keeps the current level when there is none.
    pub settings_level: Option<String>,
}

impl FakeState {
    /// `level`, as Pi clamps it to what the model it runs supports.
    fn clamped(&self, level: &str) -> String {
        let reasoning = self
            .models
            .iter()
            .find(|found| found["provider"] == self.model.0 && found["id"] == self.model.1)
            .is_some_and(|found| found["reasoning"] != false);
        if reasoning { level } else { "off" }.to_owned()
    }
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
    /// A stand-in holder refuses this many prompt writes before they reach Pi.
    pub not_written: Arc<AtomicUsize>,
    pub zero_write_marker: Arc<std::sync::atomic::AtomicBool>,
}

pub(crate) fn model(provider: &str, id: &str) -> Value {
    json!({"provider": provider, "id": id, "api": "openai-completions",
        "contextWindow": 4000, "maxTokens": 300})
}

/// `value` written as Pi writes it: an object's `id`, `type`, `command`, `success`,
/// `error` and `role` first, in that order, as Pi builds its records, then the rest. A
/// record too long to keep is read from its first fields, so the order matters.
pub(crate) fn pi_order(value: &Value) -> String {
    const FIRST: [&str; 6] = ["id", "type", "command", "success", "error", "role"];
    match value {
        Value::Object(object) => {
            let mut keys: Vec<&String> = object.keys().collect();
            keys.sort_by_key(|key| {
                FIRST
                    .iter()
                    .position(|first| first == key)
                    .unwrap_or(FIRST.len())
            });
            let fields: Vec<String> = keys
                .into_iter()
                .map(|key| format!("{}:{}", Value::String(key.clone()), pi_order(&object[key])))
                .collect();
            format!("{{{}}}", fields.join(","))
        }
        Value::Array(items) => {
            let items: Vec<String> = items.iter().map(pi_order).collect();
            format!("[{}]", items.join(","))
        }
        other => other.to_string(),
    }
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
                let mut line = pi_order(&record);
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
            queued: Vec::new(),
            level: "medium".into(),
            settings_level: None,
        }));
        let held = Arc::new(Mutex::new(Vec::new()));
        let not_written = Arc::new(AtomicUsize::new(0));
        let zero_write_marker = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let marked = zero_write_marker.clone();
        let refused = not_written.clone();
        let outcomes = Arc::downgrade(&rpc);
        let (seen, answers, replies, holding) =
            (commands.clone(), state.clone(), out.clone(), held.clone());
        tokio::spawn(async move {
            let mut reader = tokio::io::BufReader::new(pi_in);
            let mut line = Vec::new();
            while let Ok(Some(_)) = next_record(&mut reader, &mut line, |_| MAX_RECORD_BYTES).await
            {
                let Ok(command) = serde_json::from_slice::<Value>(&line) else {
                    continue;
                };
                if command["type"] == "prompt"
                    && refused
                        .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                        .is_ok()
                {
                    let rpc = outcomes.upgrade().unwrap();
                    let id = command["id"].as_str().unwrap();
                    let subject = rpc.calls.lock().unwrap().subjects.get(id).cloned();
                    rpc.not_written(&thalamus_holder::protocol::OpRecord {
                        op_id: id.into(),
                        fingerprint: "stand-in-zero-write".into(),
                        conflict: Some("stdin".into()),
                        once: true,
                        subject,
                        state: thalamus_holder::protocol::OpState::Done,
                        result: Some(json!({"error": "not_sent", "not_forwarded": marked.load(Ordering::SeqCst)})),
                    });
                    continue;
                }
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
            not_written,
            zero_write_marker,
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

#[tokio::test]
async fn model_limits_use_the_model_switch_reply_without_another_command() {
    let pi = FakePi::start();
    pi.rpc.set_model("test", "other-model").await.unwrap();
    assert_eq!(
        pi.rpc.model_limits("test", "other-model").await.unwrap(),
        Some((4000, Some(300)))
    );
    assert_eq!(pi.kinds(), ["set_model"]);
    assert_eq!(pi.commands.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn model_limits_use_an_inventory_already_read_at_attach() {
    let pi = FakePi::start();
    pi.rpc.available_models().await.unwrap();
    assert_eq!(
        pi.rpc.model_limits("test", "other-model").await.unwrap(),
        Some((4000, Some(300)))
    );
    assert!(pi.kinds().is_empty());
    assert_eq!(pi.commands.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn model_limits_use_state_for_the_current_model_without_an_inventory() {
    let pi = FakePi::start();
    assert_eq!(
        pi.rpc.model_limits("test", "pi-model").await.unwrap(),
        Some((4000, Some(300)))
    );
    assert_eq!(pi.kinds(), ["get_state"]);
    assert_eq!(pi.commands.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn model_limits_fall_back_to_the_inventory_for_an_unselected_model() {
    let pi = FakePi::start();
    let mut unselected = model("another-provider", "pi-model");
    unselected["contextWindow"] = json!(8000);
    pi.state.lock().unwrap().models.push(unselected);
    assert_eq!(
        pi.rpc
            .model_limits("another-provider", "pi-model")
            .await
            .unwrap(),
        Some((8000, Some(300)))
    );
    let commands = pi.commands.lock().unwrap();
    assert_eq!(commands.len(), 2);
    assert_eq!(commands[0]["type"], "get_state");
    assert_eq!(commands[1]["type"], "get_available_models");
}

#[tokio::test]
async fn model_input_prefers_the_switch_reply_to_a_cached_inventory() {
    let pi = FakePi::start();
    let mut vision = model("test", "photo-model");
    vision["input"] = json!(["text", "image"]);
    pi.state.lock().unwrap().models.push(vision);
    pi.rpc.available_models().await.unwrap();
    assert_eq!(
        pi.rpc.model_input("test", "photo-model").await.unwrap(),
        Some(vec!["text".into(), "image".into()])
    );

    pi.state.lock().unwrap().models.last_mut().unwrap()["input"] = json!(["text"]);
    pi.rpc.set_model("test", "photo-model").await.unwrap();
    assert_eq!(
        pi.rpc.model_input("test", "photo-model").await.unwrap(),
        Some(vec!["text".into()])
    );
    assert_eq!(pi.kinds(), ["set_model"]);
    assert_eq!(pi.commands.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn model_input_leaves_an_uncached_unselected_model_unknown_without_fetching_inventory() {
    let pi = FakePi::start();
    let mut unselected = model("another-provider", "pi-model");
    unselected["input"] = json!(["text"]);
    pi.state.lock().unwrap().models.push(unselected);

    assert_eq!(
        pi.rpc
            .model_input("another-provider", "pi-model")
            .await
            .unwrap(),
        None
    );
    assert_eq!(pi.kinds(), ["get_state"]);
    assert_eq!(pi.commands.lock().unwrap().len(), 1);
}

impl PiRpc {
    pub(crate) fn model_roster_for_test(&self, models: Vec<Value>) -> ModelRoster {
        let revision = self.model_revision();
        let generation = revision.borrow().generation;
        ModelRoster {
            revision,
            generation,
            models: Arc::new(models),
        }
    }

    pub(crate) fn end_calls_for_test(&self) {
        self.ended();
    }
    #[cfg(feature = "test-support")]
    #[cfg(unix)]
    pub(crate) async fn close_held_stdin_for_test(&self) {
        self.held
            .get()
            .expect("a held Pi")
            .close_stdin_for_test()
            .await;
    }
    /// Close the calls channel after the host has chosen a delivery but before its
    /// handoff task builds the line. The stand-in's stdout remains available for state.
    pub(crate) fn close_calls_for_test(&self) {
        self.calls.lock().unwrap().closed = true;
    }
}

/// A checked closed channel refuses before constructing any line. Closing a pipe
/// after a line went out is different: that prompt's outcome remains unknown.
#[tokio::test]
async fn a_closed_rpc_before_building_a_prompt_proves_nothing_was_written() {
    let pi = FakePi::start();
    pi.rpc.close_calls_for_test();
    assert_eq!(
        pi.rpc
            .deliver("delivery", "never reaches Pi", &[], false)
            .await,
        Err(RpcError::NotWritten)
    );
    assert!(pi.commands.lock().unwrap().is_empty());
    assert_eq!(pi.rpc.calls.lock().unwrap().next, 0);
}

/// An old holder's unmarked answer, another delivery's answer, a partial write and a
/// missing answer do not prove non-delivery. Only the matching new holder's proof does.
#[tokio::test]
async fn a_zero_write_answer_needs_the_new_holders_marker_and_exact_operation_and_subject() {
    use thalamus_holder::protocol::{OpRecord, OpState};
    let (module, pi) = tokio::io::duplex(1 << 16);
    let (stdout, stdin) = tokio::io::split(module);
    let rpc = PiRpc::spawn("test", stdout, stdin);
    let (pi_in, _pi_out) = tokio::io::split(pi);
    let pending = tokio::spawn({
        let rpc = rpc.clone();
        async move { rpc.deliver("delivery", "prompt", &[], false).await }
    });
    let mut line = String::new();
    tokio::io::BufReader::new(pi_in)
        .read_line(&mut line)
        .await
        .unwrap();
    let command: Value = serde_json::from_str(&line).unwrap();
    assert!(
        command.get(DELIVERY_SUBJECT).is_none(),
        "a direct Pi sees no private member"
    );
    let good = OpRecord {
        op_id: command["id"].as_str().unwrap().into(),
        fingerprint: "proof".into(),
        conflict: Some("stdin".into()),
        once: true,
        subject: Some("delivery".into()),
        state: OpState::Done,
        result: Some(json!({"error": "not_sent", "not_forwarded": true})),
    };
    let mut old = good.clone();
    old.result = Some(json!({"error": "not_sent"}));
    let mut wrong_subject = good.clone();
    wrong_subject.subject = Some("another-delivery".into());
    let mut wrong_op = good.clone();
    wrong_op.op_id = "another-operation".into();
    let mut partial = good.clone();
    partial.state = OpState::Unknown;
    let mut written = good.clone();
    written.result = Some(json!({"written": true}));
    for inconclusive in [old, wrong_subject, wrong_op, partial, written] {
        rpc.not_written(&inconclusive);
        assert!(rpc.calls.lock().unwrap().waiting.contains_key(&good.op_id));
        assert!(!pending.is_finished());
    }
    rpc.not_written(&good);
    assert_eq!(pending.await.unwrap(), Err(RpcError::NotWritten));
    assert!(rpc.calls.lock().unwrap().subjects.is_empty());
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
        "get_state" => {
            let current = state
                .models
                .iter()
                .find(|model| model["provider"] == state.model.0 && model["id"] == state.model.1)
                .cloned()
                .unwrap_or_else(|| json!({"provider": state.model.0, "id": state.model.1}));
            vec![ok(Some(json!({
                "isStreaming": state.streaming, "pendingMessageCount": state.queued.len(),
                "thinkingLevel": state.level,
                "model": current,
            })))]
        }
        "clear_queue" => {
            let steering = std::mem::take(&mut state.queued);
            vec![ok(Some(json!({"steering": steering, "followUp": []})))]
        }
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
                    // Pi 1.5.0 `setModel`: the level its settings give the model, else
                    // the one it runs now, clamped to the new model.
                    let level = state.settings_level.clone().unwrap_or(state.level.clone());
                    state.level = state.clamped(&level);
                    vec![ok(Some(found))]
                }
                None => vec![json!({"id": id, "type": "response", "command": kind,
                    "success": false, "error": format!("Model not found: {provider}/{model}")})],
            }
        }
        "set_thinking_level" => {
            let level = command["level"].as_str().unwrap_or_default().to_owned();
            state.level = state.clamped(&level);
            vec![ok(None)]
        }
        "get_available_models" => vec![ok(Some(json!({"models": state.models})))],
        // A message for the running turn waits in Pi's queue until a test stores it.
        "steer" => {
            state
                .queued
                .push(command["message"].as_str().unwrap_or_default().to_owned());
            vec![ok(Some(json!({"disposition": "queued"})))]
        }
        // A message that starts a turn: the test writes the turn's events and entries.
        "prompt" => vec![ok(Some(json!({"disposition": "started"})))],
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
    assert_eq!(
        pi.rpc.held_classification(),
        crate::runner::host::HeldClassification::NotClassified
    );
    let state = pi.rpc.get_state().await.unwrap();
    assert_eq!(state["isStreaming"], false);
    assert_eq!(pi.rpc.busy(), Some(false));
    assert_eq!(
        pi.rpc.held_classification(),
        crate::runner::host::HeldClassification::Attached
    );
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
        Err(RpcError::Refused {
            command: Some("set_model"),
            message: Some("Model not found: x/y".into()),
        })
    );
    assert_eq!(first.await.unwrap().unwrap()["isStreaming"], true);
    assert_eq!(rpc.busy(), Some(true));
}

/// Stored user and extension messages are counted, a long one too, though a record over
/// the size limit is otherwise dropped; an extension's question is answered as cancelled,
/// and the end of Pi's stdout fails a waiting call and makes the run state unknown again.
#[tokio::test]
async fn messages_are_counted_questions_cancelled_and_the_end_of_stdout_fails_calls() {
    let (module, pi) = tokio::io::duplex(1 << 22);
    let (stdout, stdin) = tokio::io::split(module);
    let rpc = PiRpc::spawn("test", stdout, stdin);
    let (mut pi_in, mut pi_out) = tokio::io::split(pi);
    let long = "x".repeat(MAX_RECORD_BYTES + 10);
    let records = [
        json!({"type": "agent_start"}),
        json!({"type": "message_end", "message": {"role": "user", "content": "one"}}),
        json!({"type": "message_end", "message": {"role": "assistant", "content": []}}),
        json!({"type": "message_end", "message": {"role": "custom", "customType": "cortexkit:note"}}),
        // Too long to keep, but still a stored message: counted, and the records after
        // it still read.
        json!({"type": "message_end", "message": {"role": "user", "content": long}}),
        // A long reply isn't one.
        json!({"type": "message_end", "message": {"role": "assistant", "content": long}}),
        json!({"type": "extension_ui_request", "id": "q1", "method": "confirm", "title": "Proceed?"}),
        json!({"type": "extension_ui_request", "id": "q2", "method": "editor", "title": "Edit", "prefill": long}),
    ]
    .iter()
    .map(pi_order)
    .collect::<Vec<_>>();
    pi_out
        .write_all(format!("{}\n", records.join("\n")).as_bytes())
        .await
        .unwrap();
    let mut answers = Vec::new();
    while answers.iter().filter(|byte| **byte == b'\n').count() < 2 {
        let mut chunk = [0u8; 256];
        let read = pi_in.read(&mut chunk).await.unwrap();
        answers.extend_from_slice(&chunk[..read]);
    }
    let mut answers: Vec<Value> = answers
        .trim_ascii_end()
        .split(|byte| *byte == b'\n')
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    // Each is written from a task of its own.
    answers.sort_by_key(|answer| answer["id"].to_string());
    assert_eq!(
        answers,
        ["q1", "q2"]
            .map(|id| json!({"type": "extension_ui_response", "id": id, "cancelled": true}))
    );
    assert_eq!(rpc.stored(), 3);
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
        rpc.held_classification(),
        crate::runner::host::HeldClassification::Unknown
    );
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

/// A stop with a message longer than the size limit still in Pi's queue completes: Pi's
/// answer to the clear lists that message, so it is over the limit too, and is taken as
/// an answer whose list can't be read rather than left to time out.
#[tokio::test]
async fn a_stop_completes_when_pis_answer_to_the_clear_is_too_long_to_read() {
    let pi = FakePi::start();
    pi.emit(json!({"type": "agent_start"}));
    pi.until_busy(Some(true)).await;
    pi.state
        .lock()
        .unwrap()
        .queued
        .push("x".repeat(MAX_RECORD_BYTES + 10));
    let started = tokio::time::Instant::now();
    assert_eq!(pi.rpc.stop_turn(|| "noted").await, Ok("noted"));
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the stop waited out its deadline"
    );
    assert_eq!(pi.kinds(), ["clear_queue", "abort"]);
    assert_eq!(pi.rpc.busy(), Some(false));
}

/// A person with keys for several services can have thousands of models, and Pi lists them
/// in one record. A message of that length is still kept only in part.
#[tokio::test]
async fn a_list_of_thousands_of_models_is_read_whole() {
    let pi = FakePi::start();
    let name = "a-model-with-a-rather-long-name-".repeat(8);
    let models: Vec<Value> = (0..6_000)
        .map(|n| json!({"provider": "gateway", "id": format!("{name}{n}")}))
        .collect();
    assert!(json!(models).to_string().len() > MAX_RECORD_BYTES);
    pi.state.lock().unwrap().models = models.clone();
    let listed = pi.rpc.model_roster().await.unwrap();
    assert_eq!(listed.models.len(), models.len());

    let long = json!({"type": "message_update", "text": "x".repeat(2 * MAX_RECORD_BYTES)});
    let mut line = Vec::new();
    let record = format!("{long}\n");
    let whole = next_record(&mut record.as_bytes(), &mut line, record_limit).await;
    assert_eq!(whole.unwrap(), Some(false));
    assert_eq!(line.len(), MAX_RECORD_BYTES);
}

/// A holder of an earlier version keeps only the first MiB of the list. The call is answered
/// at once then, instead of waiting for its deadline.
#[tokio::test(start_paused = true)]
async fn a_list_of_models_that_an_older_holder_cut_is_unreadable_at_once() {
    let (module, pi) = tokio::io::duplex(4 << 20);
    let (stdout, stdin) = tokio::io::split(module);
    let rpc = PiRpc::spawn("older-holder", stdout, stdin);
    let (pi_in, mut pi_out) = tokio::io::split(pi);
    let asked = tokio::spawn(async move {
        let began = tokio::time::Instant::now();
        (rpc.available_models().await, began.elapsed())
    });
    let mut command = Vec::new();
    let mut reader = tokio::io::BufReader::new(pi_in);
    next_record(&mut reader, &mut command, record_limit)
        .await
        .unwrap();
    let command: Value = serde_json::from_slice(&command).unwrap();
    let answer = json!({"id": command["id"], "type": "response",
        "command": "get_available_models", "success": true,
        "data": {"models": vec![model("gateway", &"m".repeat(500)); 4_000]}});
    let mut line = pi_order(&answer).into_bytes();
    assert!(line.len() > thalamus_holder::rpc::RECORD_KEEP);
    line.truncate(thalamus_holder::rpc::RECORD_KEEP);
    line.push(b'\n');
    pi_out.write_all(&line).await.unwrap();
    let (answer, waited) = asked.await.unwrap();
    assert_eq!(answer, Err(RpcError::Unreadable));
    assert!(waited < COMMAND_DEADLINE, "{waited:?}");
}

/// Pi writes a record for every streamed delta and repeats a reply in several more, so the
/// pipe reads each record's own fields only, in whatever order the record holds them,
/// and parses only an answer whole: the stored messages are counted, an aborted turn is
/// seen and an answer settles its call, with one record parsed whole.
#[tokio::test]
async fn only_an_answer_is_parsed_whole_and_fields_are_read_in_any_order() {
    let (module, pi) = tokio::io::duplex(1 << 20);
    let (stdout, stdin) = tokio::io::split(module);
    let rpc = PiRpc::spawn("test", stdout, stdin);
    let (mut pi_in, mut pi_out) = tokio::io::split(pi);
    let asking = tokio::spawn({
        let rpc = rpc.clone();
        async move { rpc.get_state().await }
    });
    let mut command = Vec::new();
    while !command.ends_with(b"\n") {
        let mut chunk = [0u8; 256];
        let read = pi_in.read(&mut chunk).await.unwrap();
        command.extend_from_slice(&chunk[..read]);
    }
    let id = serde_json::from_slice::<Value>(&command).unwrap()["id"].clone();
    let mut records = vec![r#"{"type":"agent_start"}"#.to_owned()];
    for n in 0..50 {
        records.push(format!(
            r#"{{"type":"message_update","message":{{"role":"assistant","content":[]}},"assistantMessageEvent":{{"type":"text_delta","delta":"{n}"}}}}"#
        ));
    }
    records.extend([
        // The type after the message, and the role after the content.
        r#"{"message":{"content":"late","role":"user"},"type":"message_end"}"#.to_owned(),
        r#"{"type":"message_end","message":{"role":"custom","customType":"cortexkit:note"}}"#
            .to_owned(),
        r#"{"type":"message_end","message":{"role":"assistant","content":[]}}"#.to_owned(),
        r#"{"type":"turn_end","message":{"role":"user","content":"not stored here"}}"#
            .to_owned(),
        r#"{"type":"extension_ui_request","id":"n1","method":"notify","message":"hello","notifyType":"info"}"#
            .to_owned(),
        r#"{"aborted":true,"type":"agent_settled"}"#.to_owned(),
        format!(
            r#"{{"data":{{"isStreaming":false,"thinkingLevel":"low"}},"success":true,"command":"get_state","type":"response","id":{id}}}"#
        ),
    ]);
    pi_out
        .write_all(format!("{}\n", records.join("\n")).as_bytes())
        .await
        .unwrap();
    let answer = asking.await.unwrap().unwrap();
    assert_eq!(
        answer,
        json!({"isStreaming": false, "thinkingLevel": "low"})
    );
    assert_eq!(
        rpc.stored(),
        2,
        "the user and extension messages are counted"
    );
    assert_eq!(rpc.aborts(), 1);
    assert_eq!(rpc.busy(), Some(false));
    assert_eq!(
        rpc.parsed_whole.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "records other than the answer were parsed whole"
    );
}

/// What reading Pi's stdout costs the module, for a reply streamed in 1,000 and in 150,000
/// deltas. Pi writes each delta as a `message_update` record of a few hundred bytes, and
/// repeats the whole reply in `message_end`, `turn_end` and `agent_end` (the reply here is
/// 156 KB, as a long one is). Each stream also holds the user message that started the
/// turn and the answer to a `get_state`, so the reader still counts and answers what it
/// acts on. Prints the read's time, the stream's bytes and the time per record. Run in
/// release mode with `--nocapture`; `THALAMUS_COST_SIZES` (comma-separated) measures only
/// those sizes.
#[tokio::test]
#[ignore = "a measurement: run in release mode with --nocapture"]
async fn stdout_read_cost_at_1k_and_150k_records() {
    let sizes: Vec<usize> = std::env::var("THALAMUS_COST_SIZES")
        .map(|sizes| {
            sizes
                .split(',')
                .map(|s| s.trim().parse().unwrap())
                .collect()
        })
        .unwrap_or_else(|_| vec![1_000, 150_000]);
    let reply_text = "word ".repeat(156_000 / 5);
    let reply = json!({"role": "assistant", "content": [{"type": "text", "text": reply_text}],
        "api": "anthropic-messages", "provider": "anthropic", "model": "claude",
        "usage": {"input": 10, "output": 2000, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 2010},
        "stopReason": "stop", "timestamp": 1_762_000_000_000u64});
    for size in sizes {
        let mut lines = vec![
            json!({"type": "agent_start"}),
            json!({"type": "message_start", "message": {"role": "user", "content": "go"}}),
            json!({"type": "message_end", "message": {"role": "user", "content": "go"}}),
            json!({"type": "message_start", "message": {"role": "assistant", "content": []}}),
        ];
        for n in 0..size {
            lines.push(json!({"type": "message_update",
                "message": {"role": "assistant", "content": [], "api": "anthropic-messages",
                    "provider": "anthropic", "model": "claude", "stopReason": "stop",
                    "timestamp": 1_762_000_000_000u64},
                "assistantMessageEvent": {"type": "text_delta", "contentIndex": 0,
                    "delta": format!("delta {n:>32} ")}}));
        }
        lines.push(json!({"type": "message_end", "message": reply}));
        lines.push(json!({"type": "turn_end", "message": reply, "toolResults": []}));
        lines.push(json!({"type": "agent_end", "messages": [reply]}));
        lines.push(json!({"type": "agent_settled", "aborted": false}));
        lines.push(
            json!({"id": "thalamus-1", "type": "response", "command": "get_state",
            "success": true, "data": {"isStreaming": false, "thinkingLevel": "medium",
                "model": {"provider": "anthropic", "id": "claude"}}}),
        );
        let records = lines.len();
        let stream: Vec<u8> = lines
            .iter()
            .flat_map(|line| {
                let mut text = pi_order(line).into_bytes();
                text.push(b'\n');
                text
            })
            .collect();
        drop(lines);
        let rpc = PiRpc::spawn("cost", tokio::io::empty(), tokio::io::sink());
        let started = std::time::Instant::now();
        read(Arc::downgrade(&rpc), &stream[..]).await;
        let elapsed = started.elapsed();
        assert_eq!(rpc.stored(), 1, "the user message is counted");
        eprintln!(
            "stdout read cost: deltas={size} records={records} bytes={} | {elapsed:?} | {:?} per record",
            stream.len(),
            elapsed / records as u32
        );
    }
}
mod model_inventory;
