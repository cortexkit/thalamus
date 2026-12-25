//! Real Claude Code tests of sends delivered with a tool result (llm-runner
//! `delivery_order` modes `tool_result` and `turn_system`, and `notices`). Claude Code's
//! session file never holds such a send: the module's gateway lands it on the request
//! that first sends the result of the call it rides, before forwarding that request, and
//! renders it into that request and every later one from the runner's record. A ride is
//! appended to the call's result with the bytes OpenCode 2 and Pi send; a turn note is a
//! system message right after the message holding the result, while the request's model
//! takes one there, and is appended to the result otherwise. They use the parent
//! module's rig, with the module's gateway between Claude Code and the stand-in model.
use super::*;
use crate::runner::tests_ride_receipt::named_message;

/// A ride's text, sent as plain text: it may only ever ride a result.
const RIDE: &str = "RIDE_TEXT for the model.";

/// [`plan`] naming `magic-context` as a sender with the template `note`, and that
/// template's use for `NOTE <n>` as a send listing `turn_system`, then `tool_result`.
/// Only text a plan template renders may go out as a turn note.
pub(super) fn with_sender() -> (Value, impl Fn(u64) -> Value) {
    let template: cortexkit_role_llm_runner::delivery_order::Template =
        serde_json::from_value(json!({"id": "note", "text": "NOTE {n}",
            "slots": {"n": {"type": "integer", "min": 1, "max": 9}}}))
        .unwrap();
    let digest = cortexkit_role_llm_runner::delivery_order::template_digest(&template);
    let mut named = plan();
    named["senders"] = json!([{"module": "magic-context", "templates": [template]}]);
    let note = move |n: u64| {
        json!({"send_id": format!("note-{n}"), "delivery": ["turn_system", "tool_result"],
            "template": {"id": "note", "digest": digest, "slots": {"n": n}}})
    };
    (named, note)
}

/// The session's sender `magic-context`, on the owner's binding.
fn magic_context(binding: &super::super::Binding) -> super::super::Binding {
    let mut sender = binding.clone();
    sender.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    sender
}

/// Hold the plan tool `echo` until the returned gate gets a permit, so sends can arrive
/// while its call runs. The fake provider hands the permit back once a call is through.
fn hold_echo(rig: &Rig) -> Arc<tokio::sync::Semaphore> {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    gate
}

/// Wait until `count` calls of `echo` reached the tool provider.
async fn echo_started(rig: &Rig, count: usize) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let started = rig
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, body)| module == "prefrontal-core" && body["name"] == "echo")
            .count();
        if started >= count {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the echo call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// Send each of `sends` as `sender`; each is accepted to wait for its boundary.
async fn accepted(rig: &Rig, sender: &super::super::Binding, sends: &[Value]) {
    for send in sends {
        let reply = rig.call(sender, "session.send", send.clone()).await;
        assert!(reply.get("code").is_none(), "{reply}");
    }
}

/// The `tool_use` id of the request's call of `echo`.
fn echo_call(request: &Value) -> String {
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().cloned().unwrap_or_default())
        .find(|block| block["type"] == "tool_use" && block["name"] == "echo")
        .and_then(|block| block["id"].as_str().map(str::to_owned))
        .unwrap_or_else(|| panic!("no echo call: {request}"))
}

/// Where the result of call `tool_use` stands in `request`: the position of the message
/// holding it, and the result block.
fn result_of(request: &Value, tool_use: &str) -> (usize, Value) {
    let messages = request["messages"].as_array().unwrap();
    messages
        .iter()
        .enumerate()
        .find_map(|(at, message)| {
            message["content"]
                .as_array()?
                .iter()
                .find(|block| block["type"] == "tool_result" && block["tool_use_id"] == tool_use)
                .map(|block| (at, block.clone()))
        })
        .unwrap_or_else(|| panic!("no result of {tool_use}: {request}"))
}

/// The text a result ends with: its string content, or its last text block's.
fn result_text(result: &Value) -> String {
    match &result["content"] {
        Value::String(text) => text.clone(),
        Value::Array(blocks) => blocks
            .last()
            .filter(|block| block["type"] == "text")
            .and_then(|block| block["text"].as_str())
            .unwrap_or_default()
            .to_owned(),
        other => panic!("a result with content {other}"),
    }
}

/// `output` with `texts` appended as the llm-runner contract's shared `rides` helper
/// appends rides: the bytes OpenCode 2 and Pi send for the same result and sends.
fn ridden(output: &str, texts: &[&str]) -> String {
    use cortexkit_role_llm_runner::rides::{append, Ride};
    let rides: Vec<Ride> = texts
        .iter()
        .map(|text| Ride::new("", "", "", *text))
        .collect();
    append(output, &rides)
}

/// The requests the stand-in received that send the echo call's result: what the fake
/// provider answers it with.
fn sending_the_result(rig: &Rig) -> Vec<Value> {
    rig.requests()
        .into_iter()
        .filter(|request| request["messages"].to_string().contains("echo: hi"))
        .collect()
}

/// The notices a display-facts read serves, each with the message it is served on.
async fn notices(rig: &Rig, binding: &super::super::Binding) -> Vec<(Value, Value)> {
    let page = rig
        .call(
            binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
    page["messages"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"))
        .iter()
        .flat_map(|entry| {
            entry["notices"]
                .as_array()
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .map(|notice| (entry["message"].clone(), notice))
        })
        .collect()
}

/// A plain `tool_result` send and a template's `turn_system` send, both accepted while
/// the turn's plan tool call runs, go out with that call's result on a model that takes
/// system messages after a result (`claude-haiku-5-5`). The request that first sends
/// the result, and every later one (the next turn's included), carries the ride appended
/// to the result with exactly the shared helper's bytes and the note as a system message
/// right after the message holding the result; each text once. Both receipts name the
/// carrying call's key, as on OpenCode 2, and each send keeps the mode it went out in.
/// Reads serve both as notices on the message holding the result, with the mode each
/// went out in, while the stored result stays the tool's own output and no message holds
/// either text. Every request reached the stand-in, so each met the gateway's provider
/// rules (`outbound::check`), which it checks before forwarding.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_ride_and_a_turn_note_reach_the_model_with_their_result() {
    let rig = Rig::start("real-claude-code-rides").await;
    let _gateway = rig.through_gateway().await;
    let gate = hold_echo(&rig);
    let binding = rig.binding("cc-rides");
    let (named, note) = with_sender();
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo with sends", "send_id": "turn-1",
                "model": model(), "plan": named}),
        )
        .await;
    echo_started(&rig, 1).await;
    let sender = magic_context(&binding);
    let ride = json!({"prompt": RIDE, "send_id": "ride-1", "delivery": ["tool_result", "steer"]});
    accepted(&rig, &sender, &[ride.clone(), note(1)]).await;
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let later = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] a later turn", "send_id": "turn-2"}),
        )
        .await;
    assert_eq!(later["state"], "completed", "{later}");

    let carrying = sending_the_result(&rig);
    assert_eq!(
        carrying.len(),
        2,
        "the turn's answer step and the later turn send the result"
    );
    let call = echo_call(&carrying[0]);
    for request in &carrying {
        let (at, result) = result_of(request, &call);
        assert_eq!(
            result_text(&result),
            ridden("echo: hi", &[RIDE]),
            "the ride follows the result as the shared helper appends it: {request}"
        );
        assert_eq!(
            request["messages"][at + 1],
            json!({"role": "system", "content": [{"type": "text", "text": "NOTE 1"}]}),
            "the note stands right after the result's message: {request}"
        );
        let text = request.to_string();
        assert_eq!(text.matches(RIDE).count(), 1, "{text}");
        assert_eq!(text.matches("NOTE 1").count(), 1, "{text}");
    }

    // The receipts, as a repeated send reads them: delivered with the carrying call.
    let reference = binding.session_ref().unwrap();
    let mut key = None;
    let mut holders = Vec::new();
    for send in [ride, note(1)] {
        let receipt = rig.call(&sender, "session.send", send).await;
        assert_eq!(receipt["delivered"]["as"], "step", "{receipt}");
        let delivered = &receipt["delivered"];
        let named = delivered["call_key"].as_str().unwrap().to_owned();
        assert!(
            named.starts_with("msg_") && named.ends_with(&format!("/{call}")),
            "{receipt}"
        );
        holders.push(delivered["ref"].clone());
        assert!(key.as_ref().is_none_or(|key| *key == named), "{receipt}");
        key = Some(named);
    }
    let key = key.unwrap();
    let sends: Vec<super::super::SendRecord> =
        rig.runner.store.read(&reference, |tx| tx.sends()).unwrap();
    for (id, mode) in [("ride-1", "tool_result"), ("note-1", "turn_system")] {
        assert!(
            sends
                .iter()
                .any(|send| send.send_id.ends_with(&format!("\"{id}\"]")) && send.delivery == mode),
            "{id} did not go out as {mode}"
        );
    }

    // What readers are served: both as notices on the message holding the result.
    let served = notices(&rig, &binding).await;
    assert_eq!(served.len(), 2, "{served:?}");
    for ((message, notice), (send_id, text, mode)) in served.iter().zip([
        ("ride-1", RIDE, "tool_result"),
        ("note-1", "NOTE 1", "turn_system"),
    ]) {
        assert_eq!(
            *notice,
            json!({"part": 0, "call_key": key, "send_id": send_id, "sender": "magic-context",
                "text": text, "delivered_as": mode}),
            "{served:?}"
        );
        assert!(
            message["content"].as_array().is_some_and(|blocks| blocks
                .iter()
                .any(|block| block["tool_use_id"] == call.as_str())),
            "{message}"
        );
    }
    let page = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    for entry in page["messages"].as_array().unwrap() {
        let message = entry["message"].to_string();
        assert!(
            !message.contains(RIDE) && !message.contains("NOTE 1"),
            "a send is part of a stored message: {message}"
        );
        if message.contains("\"tool_result\"") {
            assert_eq!(holders, [entry["mid"].clone(), entry["mid"].clone()]);
        }
    }
}

/// Claude Code stores a call's result in a user message after the reply that made the call,
/// and the receipt of a send that went out with the result names that message.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_rides_receipt_names_the_message_that_holds_the_result() {
    let rig = Rig::start("real-claude-code-ride-receipt").await;
    let _gateway = rig.through_gateway().await;
    let gate = hold_echo(&rig);
    let binding = rig.binding("cc-ride-receipt");
    let (named, _) = with_sender();
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo with a send", "send_id": "turn-1",
                "model": model(), "plan": named}),
        )
        .await;
    echo_started(&rig, 1).await;
    let sender = magic_context(&binding);
    let ride = json!({"prompt": RIDE, "send_id": "ride-1", "delivery": ["tool_result"]});
    accepted(&rig, &sender, &[ride]).await;
    gate.add_permits(1);
    let ended = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let status = rig
        .call(&sender, "session.send_status", json!({"send_id": "ride-1"}))
        .await;
    let page = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
    let message = named_message(&status, &page, "ride-1", "echo: hi");
    assert_eq!(message["role"], "user", "{message}");
    assert_eq!(message["content"][0]["type"], "tool_result", "{message}");
}

/// [`plan`]'s system text changed, nothing else: its system-text item's params differ,
/// so a refresh to it is a new plan whose provider answers [`CHANGED`].
fn changed_text(mut plan: Value) -> Value {
    plan["system_text_items"][0]["params"]["role"] = json!("changed");
    plan
}

const CHANGED: &str = "Changed Claude Code system";
const SYSTEM_NOTE: &str = "The plan's system text changed: keep answers short.";

/// A session on a model with no note form (`claude-opus-4-5`: no Claude 5, older than
/// Opus 4.8). A template send listing `turn_system` first takes its list's next mode,
/// `tool_result`, and rides the result; and a waiting change to the system text alone
/// keeps waiting at the next run's start, told in no plan note: a route without a note
/// form is no reconcile point.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_on_a_model_without_a_note_form_a_note_rides_and_a_change_waits() {
    let rig = Rig::start("real-claude-code-no-note-form").await;
    let _gateway = rig.through_gateway().await;
    let gate = hold_echo(&rig);
    let binding = rig.binding("cc-no-note-form");
    let (named, note) = with_sender();
    let opus = json!({"provider": "anthropic", "model": "claude-opus-4-5"});
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo on opus", "send_id": "turn-1",
                "model": opus, "plan": named.clone()}),
        )
        .await;
    echo_started(&rig, 1).await;
    let sender = magic_context(&binding);
    accepted(&rig, &sender, &[note(1)]).await;
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let carrying = sending_the_result(&rig);
    assert!(!carrying.is_empty(), "no request sent the result");
    let call = echo_call(&carrying[0]);
    for request in &carrying {
        let (at, result) = result_of(request, &call);
        assert_eq!(
            result_text(&result),
            ridden("echo: hi", &["NOTE 1"]),
            "{request}"
        );
        assert!(
            request["messages"]
                .get(at + 1)
                .is_none_or(|next| next["role"] != "system"),
            "a note stands after the result: {request}"
        );
        assert_eq!(
            request.to_string().matches("NOTE 1").count(),
            1,
            "{request}"
        );
    }
    let reference = binding.session_ref().unwrap();
    let sends: Vec<super::super::SendRecord> =
        rig.runner.store.read(&reference, |tx| tx.sends()).unwrap();
    assert!(
        sends
            .iter()
            .any(|send| send.send_id.ends_with("\"note-1\"]") && send.delivery == "tool_result"),
        "the note did not take its list's next mode"
    );
    let served = notices(&rig, &binding).await;
    assert_eq!(served.len(), 1, "{served:?}");
    assert_eq!(served[0].1["delivered_as"], "tool_result", "{served:?}");

    // A change to the system text alone, waiting under `notes_until_rebuild`: on this
    // model it keeps waiting at the next run's start, and no note tells it.
    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), CHANGED.into());
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": changed_text(named), "policy": "notes_until_rebuild",
                "generation": 1, "system_note": SYSTEM_NOTE}),
        )
        .await;
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    let before = rig.requests().len();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] after the change", "send_id": "turn-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = rig.requests();
    let run_requests = &requests[before..];
    assert!(!run_requests.is_empty(), "the run sent no request");
    for request in run_requests {
        assert!(
            !system_texts(request).iter().any(|text| text == CHANGED),
            "the changed system text applied without a reconcile point: {request}"
        );
        assert!(
            !request.to_string().contains(SYSTEM_NOTE),
            "a note told the change: {request}"
        );
    }
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 0, "{baseline}");
}

/// The texts of a request's `system` blocks, in order.
fn system_texts(request: &Value) -> Vec<String> {
    match &request["system"] {
        Value::String(text) => vec![text.clone()],
        Value::Array(blocks) => blocks
            .iter()
            .map(|block| block["text"].as_str().unwrap_or_default().to_owned())
            .collect(),
        _ => Vec::new(),
    }
}

/// A turn note that went out as a system message on a model that takes one
/// (`claude-haiku-5-5`) rides its result instead once the session's requests go to a
/// model that doesn't (`claude-opus-4-5`, which a plan change selects: the mod's
/// `turn.step` hook sets it from the next run's start, with no relaunch): every request of
/// that run carries the note appended to the result, with the bytes the llm-runner
/// contract's `rides` helper appends (as OpenCode 2 and Pi send them, [`ridden`]), and
/// no system message holding it, and each reached the stand-in past the gateway's
/// provider rules. The note's record is unchanged: readers are served it as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_after_a_switch_to_a_model_without_a_note_form_notes_ride_their_results() {
    let rig = Rig::start("real-claude-code-note-switch").await;
    let _gateway = rig.through_gateway().await;
    let gate = hold_echo(&rig);
    let binding = rig.binding("cc-note-switch");
    let (named, note) = with_sender();
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo before the switch", "send_id": "turn-1",
                "model": model(), "plan": named.clone()}),
        )
        .await;
    echo_started(&rig, 1).await;
    accepted(&rig, &magic_context(&binding), &[note(1)]).await;
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let before = sending_the_result(&rig);
    assert_eq!(before.len(), 1, "{before:?}");
    let call = echo_call(&before[0]);
    let (at, _) = result_of(&before[0], &call);
    assert_eq!(
        before[0]["messages"][at + 1],
        json!({"role": "system", "content": [{"type": "text", "text": "NOTE 1"}]}),
        "the note went out as a system message first: {}",
        before[0]
    );
    let served = notices(&rig, &binding).await;

    // The plan selects the model with no note form; nothing else about it changes.
    let mut switched = named;
    switched["model"] = json!({"provider": "anthropic", "model": "claude-opus-4-5"});
    let starts = rig.host.process_starts(&binding.session_ref().unwrap());
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": switched, "policy": "notes_until_rebuild", "generation": 1}),
        )
        .await;
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] after the switch", "send_id": "turn-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        rig.host.process_starts(&binding.session_ref().unwrap()),
        starts,
        "the model changed with no relaunch"
    );
    let after: Vec<Value> = sending_the_result(&rig)
        .into_iter()
        .filter(|request| request["model"] == "claude-opus-4-5")
        .collect();
    assert!(
        !after.is_empty(),
        "the plan's model did not reach the requests"
    );
    for request in &after {
        let (at, result) = result_of(request, &call);
        assert_eq!(
            result_text(&result),
            ridden("echo: hi", &["NOTE 1"]),
            "{request}"
        );
        assert!(
            request["messages"]
                .get(at + 1)
                .is_none_or(|next| next["role"] != "system"),
            "a note still stands after the result: {request}"
        );
        assert_eq!(
            request.to_string().matches("NOTE 1").count(),
            1,
            "{request}"
        );
    }
    assert_eq!(notices(&rig, &binding).await, served);
}
