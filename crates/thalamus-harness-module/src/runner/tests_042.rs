//! llm-runner 0.7.42: a successor sender's keyed send matches its predecessor's
//! (`sender_succession`), a delivery's deadline is not part of a send's identity, and a
//! read can ask for display facts beside each entry (`read_display_facts`).
use super::*;

fn steer(id: &str, prompt: &str) -> Value {
    json!({"send_id": id, "prompt": prompt, "delivery": ["steer"]})
}

fn sends_keyed(f: &Fixture, key: &str) -> Vec<String> {
    let reference = owner().session_ref().unwrap();
    f.runner
        .store
        .read(&reference, |tx| tx.sends())
        .unwrap()
        .into_iter()
        .map(|send: SendRecord| send.send_id)
        .filter(|id| id.ends_with(&format!(",\"{key}\"]")))
        .collect()
}

async fn with_senders(senders: Value) -> Fixture {
    let f = fixture();
    let mut first = send("hello", "first");
    let mut plan = worker_plan();
    plan["senders"] = senders;
    first["plan"] = plan;
    f.call(&owner(), "session.send", first).await.unwrap();
    f
}

/// A successor's retry of its predecessor's send answers that send; a different payload
/// under the key is refused, never sent as new; `send.status` finds it too; a key the
/// predecessor never used is the successor's own.
#[tokio::test]
async fn a_successors_retry_matches_its_predecessors_send() {
    let f = with_senders(json!([
        {"module": "magic-context"},
        {"module": "occipital", "succeeds": "magic-context"}
    ]))
    .await;
    let original = f
        .call(
            &binding_as("magic-context"),
            "session.send",
            steer("shared", "from the phone"),
        )
        .await
        .unwrap();
    let retried = f
        .call(
            &binding_as("occipital"),
            "session.send",
            steer("shared", "from the phone"),
        )
        .await
        .unwrap();
    assert_eq!(retried["state"], original["state"], "{retried}");
    assert_eq!(
        sends_keyed(&f, "shared"),
        [json!(["magic-context", "shared"]).to_string()],
        "the retry was sent again"
    );
    let refused = f
        .call(
            &binding_as("occipital"),
            "session.send",
            steer("shared", "something else"),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::SEND_ID_REUSE);
    f.call(
        &binding_as("occipital"),
        "send.status",
        json!({"send_id": "shared"}),
    )
    .await
    .unwrap();
    f.call(
        &binding_as("occipital"),
        "session.send",
        steer("own", "a new message"),
    )
    .await
    .unwrap();
    assert_eq!(
        sends_keyed(&f, "own"),
        [json!(["occipital", "own"]).to_string()]
    );
}

/// A sender may not succeed itself; the refusal names the member.
#[tokio::test]
async fn a_bad_succeeds_is_refused_by_name() {
    let f = fixture();
    let mut first = send("hello", "first");
    let mut plan = worker_plan();
    plan["senders"] = json!([{"module": "occipital", "succeeds": "occipital"}]);
    first["plan"] = plan;
    let refused = f.call(&owner(), "session.send", first).await.unwrap_err();
    assert_eq!(refused.code, "invalid_params");
    assert_eq!(refused.detail.unwrap()["field"], "plan.senders[0].succeeds");
}

/// A retry that computed a later deadline still matches the send first accepted.
#[tokio::test]
async fn a_retry_with_a_later_deadline_matches() {
    let f = with_senders(json!([{"module": "magic-context"}])).await;
    let mut first = steer("deadline", "reminder");
    first["expires_at_ms"] = json!(2_000_000);
    let original = f
        .call(&binding_as("magic-context"), "session.send", first.clone())
        .await
        .unwrap();
    let mut retry = first;
    retry["expires_at_ms"] = json!(3_000_000);
    let retried = f
        .call(&binding_as("magic-context"), "session.send", retry)
        .await
        .unwrap();
    assert_eq!(retried["state"], original["state"], "{retried}");
    assert_eq!(sends_keyed(&f, "deadline").len(), 1);
}

/// Display facts ride beside the entries of a read that asks for them: a sent user
/// message's client id, and each tool call's stored times in call order, a missing time
/// left out, with its call key and the schema pin stored for it (llm-runner 0.7.43).
/// A read without the opt-in carries neither.
#[tokio::test]
async fn display_facts_ride_beside_entries_only_when_asked() {
    let f = fixture();
    let mut first = send("hello", "first");
    first["plan"] = worker_plan();
    first["client_message_id"] = json!("phone-1");
    f.call(&owner(), "session.send", first).await.unwrap();
    let (native, user) = f.host.session(|s| {
        let user: Value = serde_json::from_str(s.rows.last().unwrap()).unwrap();
        (s.native.clone(), user)
    });
    f.host.push_raw(
        &json!({
            "info": {"id": "msg_9001", "sessionID": native, "role": "assistant",
                "parentID": user["info"]["id"], "finish": "stop",
                "path": {"cwd": "/project", "root": "/project"},
                "time": {"created": 9001, "completed": 9001}},
            "parts": [
                {"id": "prt_9001a", "type": "tool", "callID": "call_done", "tool": "read",
                 "state": {"status": "completed", "input": {}, "output": "ok",
                           "time": {"start": 1000, "end": 1250}}},
                {"id": "prt_9001b", "type": "tool", "callID": "call_failed", "tool": "read",
                 "state": {"status": "error", "input": {}, "error": "refused",
                           "time": {"start": 1300}}},
                {"id": "prt_9001c", "type": "text", "text": "done"}
            ]
        })
        .to_string(),
    );
    // A module tool call's definition was pinned when it was dispatched.
    let reference = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            tx.record_call_dispatch("prt_9001a", "conformance-tools", "pin-1")
        })
        .unwrap();
    let opted = f
        .call(
            &owner(),
            "session.read",
            json!({"include_display_facts": true}),
        )
        .await
        .unwrap();
    let entries = opted["messages"].as_array().unwrap();
    let user_entry = entries.iter().find(|e| e["role"] == "user").unwrap();
    assert_eq!(user_entry["client_message_id"], "phone-1", "{opted}");
    let reply = entries.iter().find(|e| e["mid"] == "msg_9001").unwrap();
    assert_eq!(
        reply["tool_times"],
        json!([
            {"tool_call_id": "call_done", "started_at": 1000, "finished_at": 1250,
             "call_key": "prt_9001a", "schema_pin": "pin-1"},
            {"tool_call_id": "call_failed", "started_at": 1300, "call_key": "prt_9001b"}
        ]),
        "{reply}"
    );
    // A descriptors read builds its entries from the described message, which keeps the
    // same facts.
    let described = f
        .call(
            &owner(),
            "session.read",
            json!({"include_display_facts": true, "media": "descriptors"}),
        )
        .await
        .unwrap();
    let described = described["messages"].as_array().unwrap();
    assert_eq!(
        described.iter().find(|e| e["mid"] == "msg_9001").unwrap()["tool_times"],
        reply["tool_times"]
    );
    assert_eq!(
        described.iter().find(|e| e["role"] == "user").unwrap()["client_message_id"],
        "phone-1"
    );
    let plain = f.call(&owner(), "session.read", json!({})).await.unwrap();
    for entry in plain["messages"].as_array().unwrap() {
        assert!(entry.get("client_message_id").is_none(), "{entry}");
        assert!(entry.get("tool_times").is_none(), "{entry}");
    }
}
