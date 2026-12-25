//! "Send now" (`session.promote`, llm-runner `send_promote`) on real OpenCode 2: a
//! person's message queued behind a turn whose tool call is still running joins that turn
//! at its next step, as OpenCode 2's own `steer` delivery, and never inside the tool's
//! result.
use super::*;

const TURN: &str = "TOOL_TURN before send now.";
const PROMOTED: &str = "PROMOTED_WHILE_THE_TOOL_RAN";

/// Each content block of `messages` with its message's index, its own index and its
/// message's role. A message whose content is not a list counts as one block.
fn blocks(messages: &Value) -> Vec<(usize, usize, String, Value)> {
    let mut out = Vec::new();
    for (at, message) in messages.as_array().into_iter().flatten().enumerate() {
        let role = message["role"].as_str().unwrap_or_default().to_owned();
        match message["content"].as_array() {
            Some(list) => out.extend(
                list.iter()
                    .enumerate()
                    .map(|(index, block)| (at, index, role.clone(), block.clone())),
            ),
            None => out.push((at, 0, role, message.clone())),
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_promoted_send_joins_the_turn_after_its_tools_result() {
    promoted_send_joins_the_turn(json!(["idle_start"])).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_legacy_queue_promoted_send_joins_the_turn() {
    promoted_send_joins_the_turn(json!("queue")).await;
}

async fn promoted_send_joins_the_turn(delivery: Value) {
    let rig = Rig::start("real-opencode2-promote").await;
    landed_person_round(&rig, delivery).await;
    rig.running.shutdown().await;
}

pub(super) async fn landed_person_round(rig: &Rig, delivery: Value) -> (Value, Value) {
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_promotesendnow1");
    let mut named = plan(&["aft", "prefrontal-core"]);
    // The phone may start runs, which is the steer grant `session.promote` checks.
    named["senders"] = json!([{"module": "phone-sender", "idle_start": true}]);
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": TURN, "send_id": "turn-1", "model": model(), "plan": named}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    // The model asked for `bash`, and the call is held in the tool provider.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == "bash")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the tool call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let mut phone = binding.clone();
    phone.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "phone-sender".into(),
    });
    let queued = rig
        .call(
            &phone,
            "session.send",
            json!({"prompt": PROMOTED, "send_id": "queued", "delivery": delivery}),
        )
        .await;
    assert_eq!(queued["state"], "pending", "{queued}");
    assert!(queued["submission_id"].is_string(), "{queued}");
    let pending = rig
        .call(&phone, "session.send_status", json!({"send_id": "queued"}))
        .await;
    assert_eq!(pending, queued);
    let promoted = rig
        .call(
            &phone,
            "session.promote",
            json!({"send_id": "queued", "request_id": "send-now-1"}),
        )
        .await;
    assert_eq!(promoted, json!({"outcome": "promoted"}), "{promoted}");
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");

    let requests: Vec<Value> = rig
        .captures()
        .iter()
        .map(|request| request["body"]["messages"].clone())
        .filter(|messages| messages.to_string().contains(TURN))
        .collect();
    let first_with_result = requests
        .iter()
        .position(|messages| messages.to_string().contains("PROBE_TOOL"))
        .unwrap_or_else(|| panic!("no request carried the tool's result: {requests:?}"));
    for messages in &requests[..first_with_result] {
        assert!(!messages.to_string().contains(PROMOTED), "{messages}");
    }
    // The model's next request after the tool ran carries the words as a user message of
    // their own, after the result and never inside it.
    let next = &requests[first_with_result];
    let all = blocks(next);
    let result = all
        .iter()
        .find(|(_, _, _, block)| block.to_string().contains("PROBE_TOOL"))
        .unwrap();
    assert!(
        !result.3.to_string().contains(PROMOTED),
        "the promoted message went inside the tool result: {next}"
    );
    let words = all
        .iter()
        .find(|(_, _, _, block)| block.to_string().contains(PROMOTED))
        .unwrap_or_else(|| panic!("the next request lacks the promoted message: {next}"));
    assert_eq!(words.2, "user", "{next}");
    assert!((words.0, words.1) > (result.0, result.1), "{next}");
    assert_eq!(next.to_string().matches(PROMOTED).count(), 1, "{next}");

    let receipt = rig
        .call(&phone, "session.send_status", json!({"send_id": "queued"}))
        .await;
    assert_eq!(receipt["delivered"]["as"], "step", "{receipt}");
    assert_eq!(receipt["run_id"], run_id, "{receipt}");
    let again = rig
        .call(
            &phone,
            "session.promote",
            json!({"send_id": "queued", "request_id": "send-now-1"}),
        )
        .await;
    assert_eq!(again, promoted);
    let delivered = rig
        .call(
            &phone,
            "session.promote",
            json!({"send_id": "queued", "request_id": "after-landing"}),
        )
        .await;
    assert_eq!(delivered, json!({"outcome": "delivered"}));
    let rows = rig.call(&binding, "session.read", json!({})).await;
    assert_eq!(rows.to_string().matches(PROMOTED).count(), 1, "{rows}");
    println!(
        "SEND_PROMOTE_SAMPLE_OPENCODE2 {}",
        json!({
            "delivery": delivery, "session.send": queued,
            "session.send_status.pending": pending, "session.promote": promoted,
            "session.send_status.landed": receipt, "session.promote.delivered": delivered,
        })
    );
    let rows = rows["messages"].as_array().unwrap();
    let at = rows
        .iter()
        .position(|row| row["message"]["text"] == PROMOTED)
        .unwrap();
    let tool = rows[..at]
        .iter()
        .rev()
        .find(|row| {
            row["message"]["content"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|part| {
                    part["type"] == "tool"
                        && part["state"]["status"] == "completed"
                        && part["state"]["content"].to_string().contains("PROBE_TOOL")
                })
        })
        .unwrap_or_else(|| panic!("the stored tool result is missing: {rows:?}"));
    (tool["message"].clone(), rows[at]["message"].clone())
}
