//! A steer that reaches Claude Code 2.1.318 as the running turn's last model request is
//! already on its way. No later request of that turn can carry it, so Claude Code ends the
//! turn with its `result` and then runs one more turn for the steer. That turn belongs to
//! the run the steer joined: the run stays open through it, counts its step, and the
//! steer's receipt lands on the run, for a delivery list that chose `steer` and a plain
//! steer alike. A steer that comes while a tool call runs joins the same turn after the
//! tool's result, as a message of its own and never inside that result.
use super::*;
use crate::runner::RunRecord;

const TURN: &str = "LAST_REQUEST_TURN";
const STEER: &str = "STEERED_AT_THE_LAST_REQUEST";
const SECOND: &str = "Second pass answered.";

/// A one-request turn whose answer (a final text, no tool call) waits for `release-first`,
/// then the answer to the request Claude Code makes for the steer, which waits for
/// `release-second`.
fn plans() -> Value {
    json!({"cc-last-request": [
        {"text": "The one-request run is done.", "hold": 120,
         "hold_file": "{out}/release-first"},
        {"text": SECOND, "hold": 120, "hold_file": "{out}/release-second"},
    ]})
}

/// The owner's session with a plan naming `occipital` (the phone) as a sender that may
/// start runs, after one turn, and the phone's binding.
async fn ready(rig: &Rig, binding: &super::super::Binding) -> super::super::Binding {
    let mut session_plan = plan();
    session_plan["senders"] = json!([{"module": "occipital", "idle_start": true}]);
    let ready = rig
        .turn(
            binding,
            json!({"prompt": "[[script:plain]] owner words", "send_id": "ready",
                "model": model(), "plan": session_plan}),
        )
        .await;
    assert_eq!(ready["state"], "completed", "{ready}");
    as_module(binding, "occipital")
}

/// The session's runs other than the one the setup turn ran. Stored send ids name
/// their sender too, as `["<module>","<send_id>"]`.
fn runs_after_setup(rig: &Rig, binding: &super::super::Binding) -> Vec<RunRecord> {
    let reference = binding.session_ref().unwrap();
    let runs: Vec<RunRecord> = rig
        .runner
        .store
        .read(&reference, |tx| tx.runs::<RunRecord>())
        .unwrap();
    runs.into_iter()
        .filter(|run| !run.send_id.contains("\"ready\""))
        .collect()
}

/// The phone starts a one-request run, then sends `steer` (a send body without its
/// prompt and id) while that request's answer is held. Claude Code makes a second request
/// for the steer after the first turn's `result`; while that request is held the run is
/// still open, and once it is answered the run ends with both steps and the steer's
/// receipt on it.
async fn steer_at_the_last_request(label: &str, mut steer: Value) {
    let rig = Rig::start_with(label, None, &plans()).await;
    let binding = rig.binding(label);
    let phone = ready(&rig, &binding).await;
    let before = rig.requests().len();
    let run = rig
        .start_run(
            &phone,
            json!({"prompt": format!("[[script:cc-last-request]] {TURN}"),
                "send_id": "turn", "delivery": ["steer", "idle_start"]}),
        )
        .await;
    rig.wait_for_request(TURN).await;
    rig.wait_started(&phone, "turn").await;
    steer["prompt"] = json!(STEER);
    steer["send_id"] = json!("steer");
    let sent = rig.call(&phone, "session.send", steer.clone()).await;
    assert!(sent.get("code").is_none(), "{sent}");
    // Claude Code takes a steer as a queued line; let it see the line before the held
    // request answers.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    rig.release("release-first");
    // Claude Code's request for the steer, held: the first turn's `result` came, and the
    // run must still be open.
    rig.wait_for_request(STEER).await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        let status = rig
            .call(&binding, "run.status", json!({"run_id": run}))
            .await;
        assert_eq!(
            status["state"], "active",
            "the run ended before the pass Claude Code runs for its steer: {status}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    rig.release("release-second");
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(status["usage"]["steps"], 2, "both passes count: {status}");
    assert_eq!(status["undelivered_steers"], json!([]), "{status}");
    let requests: Vec<String> = rig
        .requests()
        .into_iter()
        .skip(before)
        .map(|request| request["messages"].to_string())
        .collect();
    assert_eq!(requests.len(), 2, "two model requests: {requests:?}");
    assert!(!requests[0].contains(STEER), "{requests:?}");
    assert!(requests[1].contains(STEER), "{requests:?}");
    // The steer's receipt lands on the run, settled.
    let receipt = rig
        .call(&phone, "session.send_status", json!({"send_id": "steer"}))
        .await;
    assert_ne!(receipt["state"], "pending", "{receipt}");
    assert_eq!(receipt["delivered"]["as"], "step", "{receipt}");
    assert_eq!(receipt["run_id"], run, "{receipt}");
    // One run, which took the steer and ended once.
    let runs = runs_after_setup(&rig, &binding);
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(json!(runs[0].run_id), run);
    assert_eq!(runs[0].state, "completed");
    assert!(
        runs[0].steers.iter().any(|id| id.contains("\"steer\"")),
        "{runs:?}"
    );
    // The run's answer is the second pass's.
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    assert!(read.to_string().contains(SECOND), "{read}");
    // Nothing else follows: no further request, and the head names the run as last.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert_eq!(rig.requests().len() - before, 2);
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(head["last_run_state"]["run_id"], run, "{head}");
    assert_eq!(head["last_run_state"]["state"], "completed", "{head}");
}

/// The apps' delivery list `["steer", "idle_start"]`, sent while the run's only request
/// is in flight, chooses `steer`, and the pass Claude Code runs for it belongs to the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_list_steer_at_the_last_request_runs_its_pass_in_the_run() {
    steer_at_the_last_request(
        "cc-list-steer-last-request",
        json!({"delivery": ["steer", "idle_start"]}),
    )
    .await;
}

/// The same with a plain `delivery: "steer"`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_plain_steer_at_the_last_request_runs_its_pass_in_the_run() {
    steer_at_the_last_request("cc-plain-steer-last-request", json!({"delivery": "steer"})).await;
}

/// A steer sent while the run's tool call runs joins the same turn after the tool's
/// result: the next request carries the result and then the steer's words as a message of
/// their own (Claude Code's own mid-turn wrapper), never inside the `tool_result` block.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_steer_during_a_tool_call_joins_after_its_result() {
    const TOOL_STEER: &str = "STEERED_WHILE_THE_TOOL_RAN";
    let rig = Rig::start("cc-steer-during-tool").await;
    let binding = rig.binding("cc-steer-during-tool");
    let phone = ready(&rig, &binding).await;
    let before = rig.requests().len();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let run = rig
        .start_run(
            &phone,
            json!({"prompt": "[[script:cc-echo]] call echo", "send_id": "tool-turn",
                "delivery": ["steer", "idle_start"]}),
        )
        .await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "prefrontal-core" && body["name"] == "echo")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the held tool never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let sent = rig
        .call(
            &phone,
            "session.send",
            json!({"prompt": TOOL_STEER, "send_id": "tool-steer",
                "delivery": ["steer", "idle_start"]}),
        )
        .await;
    assert!(sent.get("code").is_none(), "{sent}");
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(status["usage"]["steps"], 2, "{status}");
    // The captured request bytes, as Claude Code sent them.
    let bodies: Vec<String> = std::fs::read_to_string(rig.out.join("requests.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|entry| entry["kind"] == "main")
        .filter_map(|entry| entry["body"].as_str().map(str::to_owned))
        .skip(before)
        .collect();
    assert_eq!(bodies.len(), 2, "one pass, two requests: {bodies:?}");
    assert!(!bodies[0].contains(TOOL_STEER), "{}", bodies[0]);
    let second: Value = serde_json::from_str(&bodies[1]).unwrap();
    let messages = second["messages"].as_array().unwrap();
    let result_at = messages
        .iter()
        .rposition(|message| {
            message["content"]
                .as_array()
                .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "tool_result"))
        })
        .unwrap_or_else(|| panic!("no tool result: {}", bodies[1]));
    for block in messages[result_at]["content"].as_array().unwrap() {
        assert!(
            !block.to_string().contains(TOOL_STEER),
            "the steer went inside the tool result's message: {block}"
        );
    }
    let steer_at = messages
        .iter()
        .position(|message| message.to_string().contains(TOOL_STEER))
        .unwrap_or_else(|| panic!("the steer never reached the model: {}", bodies[1]));
    assert!(steer_at > result_at, "{}", bodies[1]);
    assert!(
        matches!(messages[steer_at]["role"].as_str(), Some("user" | "system")),
        "{}",
        messages[steer_at]
    );
    let receipt = rig
        .call(
            &phone,
            "session.send_status",
            json!({"send_id": "tool-steer"}),
        )
        .await;
    assert_eq!(receipt["delivered"]["as"], "step", "{receipt}");
    assert_eq!(receipt["run_id"], run, "{receipt}");
    assert_eq!(runs_after_setup(&rig, &binding).len(), 1);
}
