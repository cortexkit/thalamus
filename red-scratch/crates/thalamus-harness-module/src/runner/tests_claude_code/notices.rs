//! Sends delivered with a tool result on a Claude Code session (llm-runner
//! `delivery_order` modes `tool_result` and `turn_system`, and `notices`). The module's
//! gateway asks the host how to render each model request; for a request that sends a
//! call's result for the first time, the host names that call from the request itself
//! (Claude Code stores the answer holding it only once the request is on its way), and
//! the waiting sends land on it before the host answers, so before the request is
//! forwarded. Readers are served each as a notice on the user message holding the
//! result, never as a message of its own.
use super::*;
use crate::claude_code::gateway::ResultSend;
use serde_json::json;

/// The key of the facts fixture's one call: its answer's provider message id and its
/// `tool_use` id.
const CALL_KEY: &str = "msg_facts_call/toolu_facts";

/// The facts fixture's model request that first sends the result of its call, as Claude
/// Code sent it to `model`.
fn result_request(model: &str) -> Value {
    let call = json!({"type":"tool_use","id":"toolu_facts","name":"echo","input":{"text":"hi"}});
    json!({"model": model, "messages": [
        says("user", "facts please"),
        {"role":"assistant","content":[{"type":"text","text":"calling"},call]},
        {"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_facts",
            "content":"not allowed","is_error":true}]},
    ]})
}

/// A Claude Code session whose file holds the facts fixture, taken in, its turn owned by
/// an active run.
async fn rig() -> Rig {
    let rig = Rig::new(&facts_fixture()).await;
    own_fact_turn(&rig, &says("user", "facts please"));
    rig.catch_up().await;
    rig
}

/// A send as admission stores it, waiting for a boundary: from `notifier`, listing
/// `modes`, carrying `text`, rendered from the plan template `reminder` when `template`
/// says so (only such text may go out as a turn note).
fn wait(rig: &Rig, id: &str, modes: &[&str], template: bool, text: &str) {
    let session = rig.runner.session(&rig.reference()).unwrap().unwrap();
    let send: SendRecord = serde_json::from_value(json!({
        "send_id": id, "sender": "notifier", "lineage": session.lineage, "fields": {},
        "delivery": "", "run_id": format!("run-{id}"), "delivery_id": id,
        "state": "accepted", "first": false, "accepted_at": 1, "prompt": text,
        "ordered": {"modes": modes, "sender": "notifier", "dedupe_key": null,
            "expires_at_ms": null, "landed_as": null,
            "template": template.then_some("reminder")},
    }))
    .unwrap();
    rig.runner
        .store
        .write(&rig.reference(), |tx| tx.put_send(id, &send))
        .unwrap();
}

fn send(rig: &Rig, id: &str) -> SendRecord {
    rig.runner
        .store
        .read(&rig.reference(), |tx| tx.send::<SendRecord>(id))
        .unwrap()
        .unwrap()
}

/// The sends a model request to `model` with body `sent` renders, as the gateway asks.
async fn rendered(rig: &Rig, model: &str, sent: &Value) -> Vec<ResultSend> {
    rig.host
        .request_sends_for(&rig.reference(), model, sent)
        .await
        .unwrap()
}

fn on_the_call(text: &str, note: bool) -> ResultSend {
    ResultSend {
        mid: "msg_facts_call".into(),
        tool_use: "toolu_facts".into(),
        text: text.into(),
        note,
    }
}

/// A send's receipt, as `session.send_status` serves it.
fn receipt(rig: &Rig, id: &str) -> Value {
    serde_json::to_value(send(rig, id).delivered.expect("the send was delivered")).unwrap()
}

/// What a display-facts read serves on the user message holding the call's result (its
/// entry id and notices, and its stored result), and the notices on every other message.
async fn read_notices(rig: &Rig) -> (String, Value, Value, Vec<Value>) {
    let page = facts_page(&rig.runner, &rig.binding).await;
    let entries = page["messages"].as_array().unwrap();
    let holding = |entry: &&Value| entry["message"]["content"][0]["type"] == "tool_result";
    let result = entries
        .iter()
        .find(holding)
        .unwrap_or_else(|| panic!("no stored result: {page}"));
    let others = entries
        .iter()
        .filter(|entry| !holding(entry))
        .map(|entry| entry["notices"].clone())
        .collect();
    (
        result["mid"].as_str().unwrap().to_owned(),
        result["notices"].clone(),
        result["message"]["content"][0].clone(),
        others,
    )
}

fn notice(send_id: &str, text: &str, delivered_as: &str) -> Value {
    json!({"part": 0, "call_key": CALL_KEY, "send_id": send_id, "sender": "notifier",
        "text": text, "delivered_as": delivered_as})
}

/// The llm-runner conformance kit's `notices` cases `notices_display_fact`,
/// `notices_live_event`, `notices_no_transcript_entry`, `notices_stored_output_unchanged`
/// and `notices_tool_result_only_never_system`, repeated here with the carrying call
/// named by the host from the request.
///
/// The request that first sends a call's result carries the sends waiting for it: a
/// `tool_result` send and, on a model that takes system messages after a result, a
/// template's `turn_system` send. Both are recorded with the mode they went out in and a
/// receipt naming the carrying call by its key, as on OpenCode 2, before the gateway is
/// answered; readers see each as a notice on the user message holding the result, on
/// display-facts reads, display rows and the live stream, and neither becomes a message
/// or changes the stored result. A template send listing `tool_result` first is never a
/// note. The same results sent again (a retried request) land nothing new, and a request
/// to a model that takes no system messages appends the note to its result as a ride.
#[tokio::test]
async fn a_send_rides_the_result_a_request_first_sends_and_reads_serve_it_as_a_notice() {
    let rig = rig().await;
    wait(
        &rig,
        "ride-1",
        &["tool_result", "turn_system"],
        true,
        "RIDE TEXT",
    );
    wait(
        &rig,
        "note-1",
        &["turn_system", "tool_result"],
        true,
        "NOTE TEXT",
    );
    let haiku = result_request("claude-haiku-5-5");
    let sends = rendered(&rig, "claude-haiku-5-5", &haiku).await;
    assert_eq!(
        sends,
        [
            on_the_call("RIDE TEXT", false),
            on_the_call("NOTE TEXT", true)
        ]
    );
    for (id, mode) in [("ride-1", "tool_result"), ("note-1", "turn_system")] {
        assert_eq!(send(&rig, id).delivery, mode, "{id}");
        let receipt = receipt(&rig, id);
        assert_eq!(receipt["as"], "step", "{id}: {receipt}");
        assert_eq!(receipt["call_key"], CALL_KEY, "{id}: {receipt}");
    }

    let expected = json!([
        notice("ride-1", "RIDE TEXT", "tool_result"),
        notice("note-1", "NOTE TEXT", "turn_system"),
    ]);
    let (result_mid, on_result, stored, elsewhere) = read_notices(&rig).await;
    assert_eq!(on_result, expected);
    assert!(
        elsewhere
            .iter()
            .all(|notices| notices.as_array().is_none_or(Vec::is_empty)),
        "{elsewhere:?}"
    );
    assert_eq!(
        stored,
        json!({"type":"tool_result","tool_use_id":"toolu_facts","content":"not allowed","is_error":true})
    );
    // The message the live events name is the one reads serve the notices on: the
    // request's result message, by the entry id Claude Code's journal gives it.
    assert_eq!(
        result_mid,
        crate::claude_code::journal::message_hash(&haiku["messages"][2])
    );
    for id in ["ride-1", "note-1"] {
        assert_eq!(receipt(&rig, id)["ref"], result_mid, "{id}");
    }
    let mut live = rig
        .runner
        .subscribe(&rig.binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let delivered: Vec<Value> = rig
        .runner
        .poll(&mut live)
        .unwrap()
        .into_iter()
        .filter(|frame| frame["event"]["type"] == "notice_delivered")
        .map(|frame| frame["event"].clone())
        .collect();
    let event = |send_id: &str, text: &str| {
        json!({"type": "notice_delivered", "mid": result_mid, "part": 0, "call_key": CALL_KEY,
            "send_id": send_id, "sender": "notifier", "text": text})
    };
    // A turn note's event names the form it went out in, as its read fact does; a ride's
    // leaves it out, which means `tool_result`.
    let mut note = event("note-1", "NOTE TEXT");
    note["delivered_as"] = json!("turn_system");
    assert_eq!(delivered, [event("ride-1", "RIDE TEXT"), note]);
    let display = rig
        .call("session.history", json!({"form": "display", "limit": 50}))
        .await;
    let rows: Vec<&Value> = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| {
            entry["row"]["notices"]
                .as_array()
                .is_some_and(|notices| !notices.is_empty())
        })
        .collect();
    assert_eq!(rows.len(), 1, "{display}");
    assert_eq!(rows[0]["row"]["notices"], expected, "{display}");
    let page = facts_page(&rig.runner, &rig.binding).await;
    for entry in page["messages"].as_array().unwrap() {
        let message = entry["message"].to_string();
        assert!(
            !message.contains("RIDE TEXT") && !message.contains("NOTE TEXT"),
            "a send became part of a stored message: {message}"
        );
    }

    // The same results again: nothing new lands on them, and the request renders what
    // landed before.
    wait(&rig, "ride-2", &["tool_result"], false, "LATER TEXT");
    assert_eq!(rendered(&rig, "claude-haiku-5-5", &haiku).await, sends);
    assert_eq!(send(&rig, "ride-2").delivery, "");
    assert!(send(&rig, "ride-2").delivered.is_none());

    // After a switch to a model that takes no system message there, the note rides its
    // result, after the ride that landed before it.
    let opus = result_request("claude-opus-4-5");
    assert_eq!(
        rendered(&rig, "claude-opus-4-5", &opus).await,
        [
            on_the_call("RIDE TEXT", false),
            on_the_call("NOTE TEXT", false)
        ]
    );
    assert_eq!(read_notices(&rig).await.1, expected);
}

/// On a model that takes no system message after a tool result (`claude-opus-4-5`), a
/// template send listing `turn_system` first takes its list's next mode and rides the
/// result; one listing nothing else stays queued.
#[tokio::test]
async fn on_a_model_without_turn_notes_a_send_takes_its_lists_next_mode() {
    let rig = rig().await;
    wait(
        &rig,
        "note-1",
        &["turn_system", "tool_result"],
        true,
        "NOTE TEXT",
    );
    wait(&rig, "only-1", &["turn_system"], true, "ONLY TEXT");
    let opus = result_request("claude-opus-4-5");
    assert_eq!(
        rendered(&rig, "claude-opus-4-5", &opus).await,
        [on_the_call("NOTE TEXT", false)]
    );
    assert_eq!(send(&rig, "note-1").delivery, "tool_result");
    assert_eq!(receipt(&rig, "note-1")["call_key"], CALL_KEY);
    assert_eq!(send(&rig, "only-1").delivery, "");
    assert_eq!(
        read_notices(&rig).await.1,
        json!([notice("note-1", "NOTE TEXT", "tool_result")])
    );
}

/// A request that sends no result for the first time (a turn's prompt) lands nothing,
/// and the send keeps waiting for one.
#[tokio::test]
async fn a_request_without_a_fresh_result_lands_nothing() {
    let rig = rig().await;
    wait(&rig, "ride-1", &["tool_result"], false, "RIDE TEXT");
    let prompt = json!({"model": "claude-haiku-5-5",
        "messages": [says("user", "facts please")]});
    assert!(rendered(&rig, "claude-haiku-5-5", &prompt).await.is_empty());
    assert_eq!(send(&rig, "ride-1").delivery, "");
}
