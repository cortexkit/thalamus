//! A steer that reaches Claude Code 2.1.318 as the running turn's last model request is
//! already on its way. No later request of that turn can carry it, so Claude Code ends the
//! turn with its `result` and then runs one more turn for the steer. That turn belongs to
//! the run the steer joined: the run stays open through it, counts its step, and the
//! steer's receipt lands on the run, for a delivery list that chose `steer` and a plain
//! steer alike. A steer that comes while a tool call runs joins the same turn after the
//! tool's result, in its own text block and never inside that result. A run stopped
//! before Claude Code took its steer in ends at once, and the turn Claude Code runs for the
//! steer after the stop is a run of its own; one stopped after Claude Code took it in keeps
//! it.
use super::*;
use crate::runner::RunRecord;

const TURN: &str = "LAST_REQUEST_TURN";
const STEER: &str = "STEERED_AT_THE_LAST_REQUEST";
const SECOND: &str = "Second pass answered.";

/// `cc-last-request`: a one-request turn whose answer (a final text, no tool call) waits
/// for `release-first`, then the answer to the request Claude Code makes for the steer,
/// which waits for `release-second`. `cc-tool-then-held`: one `echo` call, then an answer
/// that waits for `release-after-steer`.
fn plans() -> Value {
    json!({
        "cc-last-request": [
            {"text": "The one-request run is done.", "hold": 120,
             "hold_file": "{out}/release-first"},
            {"text": SECOND, "hold": 120, "hold_file": "{out}/release-second"},
        ],
        "cc-tool-then-held": [
            {"text": "Calling echo.",
             "tools": [{"name": "mcp__thalamus__echo", "input": {"text": "hi"}}]},
            {"text": "Not reached.", "hold": 120, "hold_file": "{out}/release-after-steer"},
        ],
    })
}

const PHONE_SENDER: &str = "phone-sender";

/// Run one turn with a plan that lets the phone sender start runs, then return its binding.
async fn ready(rig: &Rig, binding: &super::super::Binding) -> super::super::Binding {
    let mut session_plan = plan();
    session_plan["senders"] = json!([{"module": PHONE_SENDER, "idle_start": true}]);
    let ready = rig
        .turn(
            binding,
            json!({"prompt": "[[script:plain]] owner words", "send_id": "ready",
                "model": model(), "plan": session_plan}),
        )
        .await;
    assert_eq!(ready["state"], "completed", "{ready}");
    as_module(binding, PHONE_SENDER)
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
    let mut status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    // This rig has no gateway that tells of the second request, so the run can end a moment
    // before Claude Code writes that request and its answer to its file.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while status["usage"]["steps"] == 1 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        status = rig
            .call(&binding, "run.status", json!({"run_id": run}))
            .await;
    }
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
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_list_steer_at_the_last_request_runs_its_pass_in_the_run() {
    steer_at_the_last_request(
        "cc-list-steer-last-request",
        json!({"delivery": ["steer", "idle_start"]}),
    )
    .await;
}

/// The same with a plain `delivery: "steer"`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_plain_steer_at_the_last_request_runs_its_pass_in_the_run() {
    steer_at_the_last_request("cc-plain-steer-last-request", json!({"delivery": "steer"})).await;
}

/// The same behind the module's gateway, which holds a run's first request until the run has
/// started. The request for the steer belongs to the run that is there, so it must not wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_steer_at_the_last_request_waits_for_no_run_start() {
    let rig = Rig::start("cc-steer-last-gateway").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-steer-last-gateway");
    // The answer takes its time, so that the steer comes while it's written.
    *routed.upstream.pace.lock().unwrap() = Some(std::time::Duration::from_millis(500));
    routed.answer([
        named_reply("msg_last", "The run is done."),
        named_reply("msg_steered", SECOND),
    ]);
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": TURN, "send_id": "turn", "model": model(), "plan": plan()}),
        )
        .await;
    rig.wait_started(&binding, "turn").await;
    let steer = json!({"prompt": STEER, "send_id": "steer", "delivery": "steer"});
    let sent = rig.call(&binding, "session.send", steer).await;
    assert!(sent.get("code").is_none(), "{sent}");
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(status["usage"]["steps"], 2, "{status}");
    assert_eq!(runs_after_setup(&rig, &binding).len(), 1);
    assert!(
        !crate::claude_code::host::UNMATCHED_PROMPTS
            .lock()
            .unwrap()
            .contains(&binding.session_ref().unwrap()),
        "the steer's request waited for a run to start"
    );
}

/// A steer sent while the run's tool call runs joins the same turn after the tool's
/// result: the next request carries the result and then the steer's wrapped words, never
/// inside the `tool_result` block.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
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
    let part = mid_turn::assert_wire(&second, real_claude_version(), TOOL_STEER, 1);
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
    mid_turn::assert_read(
        &rig,
        &binding,
        &receipt,
        TOOL_STEER,
        PHONE_SENDER,
        "tool-steer",
        part,
    )
    .await;
}

/// Poll `send_id`'s status until it names a run other than `stopped`, and return that run.
async fn next_run(
    rig: &Rig,
    sender: &super::super::Binding,
    send_id: &str,
    stopped: &Value,
) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let status = rig
            .call(sender, "session.send_status", json!({"send_id": send_id}))
            .await;
        if !status["run_id"].is_null() && status["run_id"] != *stopped {
            return status["run_id"].clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the steer never started a run of its own: {status}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// A run stopped while the steer sent into it was still waiting for Claude Code to take
/// it in: the run ends `cancelled` at once, without the steer, and the turn Claude Code
/// runs for the steer after the stop is a second run, which answers the steer and which
/// the steer's receipt lands on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_stop_before_a_steer_is_taken_in_starts_a_run_for_it() {
    const UNTAKEN: &str = "STEER_THE_STOP_LEFT_UNTAKEN";
    let rig = Rig::start_with("cc-stop-before-steer-intake", None, &plans()).await;
    let binding = rig.binding("cc-stop-before-steer-intake");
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
    let sent = rig
        .call(
            &phone,
            "session.send",
            json!({"prompt": format!("[[script:plain]] {UNTAKEN}"), "send_id": "steer",
                "delivery": ["steer", "idle_start"]}),
        )
        .await;
    assert!(sent.get("code").is_none(), "{sent}");
    // Claude Code takes a steer as a queued line; let it see the line before the stop.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    let cancelled = rig
        .call(&binding, "run.cancel", json!({"run_id": run}))
        .await;
    assert_eq!(cancelled, "ack", "{cancelled}");
    let stopped = settle(&rig.runner, &binding, &run, 120).await;
    // The stopped request's held answer may go now; Claude Code no longer reads it.
    rig.release("release-first");
    assert_eq!(stopped["state"], "cancelled", "{stopped}");
    assert_eq!(stopped["undelivered_steers"], json!([]), "{stopped}");
    let next = next_run(&rig, &phone, "steer", &run).await;
    let answered = settle(&rig.runner, &binding, &next, 120).await;
    assert_eq!(answered["state"], "completed", "{answered}");
    let receipt = rig
        .call(&phone, "session.send_status", json!({"send_id": "steer"}))
        .await;
    assert_eq!(receipt["delivered"]["as"], "turn", "{receipt}");
    assert_eq!(receipt["run_id"], next, "{receipt}");
    let runs = runs_after_setup(&rig, &binding);
    assert_eq!(runs.len(), 2, "{runs:?}");
    let first = runs.iter().find(|r| json!(r.run_id) == run).unwrap();
    assert_eq!(first.state, "cancelled", "{runs:?}");
    assert!(first.steers.is_empty(), "{runs:?}");
    let second = runs.iter().find(|r| json!(r.run_id) == next).unwrap();
    assert!(second.send_id.contains("\"steer\""), "{runs:?}");
    // The stopped request and the request Claude Code made for the steer, which answers it.
    let requests: Vec<String> = rig
        .requests()
        .into_iter()
        .skip(before)
        .map(|request| request["messages"].to_string())
        .collect();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert!(!requests[0].contains(UNTAKEN), "{requests:?}");
    assert!(requests[1].contains(UNTAKEN), "{requests:?}");
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    assert!(read.to_string().contains("Plain answer."), "{read}");
}

/// A run stopped after Claude Code took the steer in (at the request after the tool's
/// result, which is then stopped) keeps it: one run, ended `cancelled`, the steer's receipt
/// on it, and no turn after the stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_stop_after_a_steer_is_taken_in_keeps_it_in_the_run() {
    const TAKEN: &str = "STEER_TAKEN_BEFORE_THE_STOP";
    let rig = Rig::start_with("cc-stop-after-steer-intake", None, &plans()).await;
    let binding = rig.binding("cc-stop-after-steer-intake");
    let phone = ready(&rig, &binding).await;
    let before = rig.requests().len();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let run = rig
        .start_run(
            &phone,
            json!({"prompt": "[[script:cc-tool-then-held]] call echo", "send_id": "tool-turn",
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
            json!({"prompt": TAKEN, "send_id": "steer", "delivery": ["steer", "idle_start"]}),
        )
        .await;
    assert!(sent.get("code").is_none(), "{sent}");
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    gate.add_permits(1);
    // The request after the tool's result carries the steer: Claude Code took it in.
    rig.wait_for_request(TAKEN).await;
    let cancelled = rig
        .call(&binding, "run.cancel", json!({"run_id": run}))
        .await;
    assert_eq!(cancelled, "ack", "{cancelled}");
    let stopped = settle(&rig.runner, &binding, &run, 120).await;
    rig.release("release-after-steer");
    assert_eq!(stopped["state"], "cancelled", "{stopped}");
    let receipt = rig
        .call(&phone, "session.send_status", json!({"send_id": "steer"}))
        .await;
    assert_eq!(receipt["delivered"]["as"], "step", "{receipt}");
    assert_eq!(receipt["run_id"], run, "{receipt}");
    let runs = runs_after_setup(&rig, &binding);
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert!(
        runs[0].steers.iter().any(|id| id.contains("\"steer\"")),
        "{runs:?}"
    );
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert_eq!(
        rig.requests().len() - before,
        2,
        "no turn follows the stop: {:?}",
        rig.requests()
    );
}

/// The phone's run of `cc-last-request`, its only request held, with two more sends from
/// the phone written to Claude Code while that request is in flight: `ONE` as a delivery
/// list and `TWO` as a plain steer. Answers the run, after Claude Code has read both lines.
async fn two_waiting_steers(rig: &Rig, phone: &super::super::Binding) -> Value {
    let run = rig
        .start_run(
            phone,
            json!({"prompt": format!("[[script:cc-last-request]] {TURN}"),
                "send_id": "turn", "delivery": ["steer", "idle_start"]}),
        )
        .await;
    rig.wait_for_request(TURN).await;
    rig.wait_started(phone, "turn").await;
    for body in [
        json!({"prompt": ONE, "send_id": "one", "delivery": ["steer", "idle_start"]}),
        json!({"prompt": TWO, "send_id": "two", "delivery": "steer"}),
    ] {
        let sent = rig.call(phone, "session.send", body).await;
        assert!(sent.get("code").is_none(), "{sent}");
    }
    // Claude Code takes a steer as a queued line; let it read both lines.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    run
}

const ONE: &str = "FIRST_WAITING_STEER";
const TWO: &str = "SECOND_WAITING_STEER";

/// `send_status` of the phone's `send_id`, which must be final: not `pending`, delivered.
async fn delivered(rig: &Rig, phone: &super::super::Binding, send_id: &str) -> Value {
    let status = rig
        .call(phone, "session.send_status", json!({"send_id": send_id}))
        .await;
    assert_ne!(status["state"], "pending", "{status}");
    assert!(
        matches!(status["delivered"]["as"].as_str(), Some("turn" | "step")),
        "{status}"
    );
    status
}

/// The model requests after `before`, as text.
fn requests_after(rig: &Rig, before: usize) -> Vec<String> {
    rig.requests()
        .into_iter()
        .skip(before)
        .map(|request| request["messages"].to_string())
        .collect()
}

/// Two steers waiting when their run is cancelled: Claude Code takes both into one turn
/// after the stop, one user row under the newer one's uuid. The cancelled run ends
/// without them, the first starts a run on that row, and the second joins it there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_two_steers_waiting_at_a_stop_are_one_new_run() {
    let rig = Rig::start_with("cc-two-steers-at-stop", None, &plans()).await;
    let binding = rig.binding("cc-two-steers-at-stop");
    let phone = ready(&rig, &binding).await;
    let before = rig.requests().len();
    let run = two_waiting_steers(&rig, &phone).await;
    let cancelled = rig
        .call(&binding, "run.cancel", json!({"run_id": run}))
        .await;
    assert_eq!(cancelled, "ack", "{cancelled}");
    let stopped = settle(&rig.runner, &binding, &run, 120).await;
    rig.release("release-first");
    assert_eq!(stopped["state"], "cancelled", "{stopped}");
    assert_eq!(stopped["undelivered_steers"], json!([]), "{stopped}");
    let next = next_run(&rig, &phone, "one", &run).await;
    let answered = settle(&rig.runner, &binding, &next, 120).await;
    assert_eq!(answered["state"], "completed", "{answered}");
    let one = delivered(&rig, &phone, "one").await;
    assert_eq!(one["delivered"]["as"], "turn", "{one}");
    assert_eq!(one["run_id"], next, "{one}");
    let two = delivered(&rig, &phone, "two").await;
    assert_eq!(two["delivered"]["as"], "step", "{two}");
    assert_eq!(two["run_id"], next, "{two}");
    let runs = runs_after_setup(&rig, &binding);
    assert_eq!(runs.len(), 2, "{runs:?}");
    let started = runs.iter().find(|r| json!(r.run_id) == next).unwrap();
    assert_eq!(
        two["delivered"]["ref"],
        json!(started.start_message),
        "{runs:?}"
    );
    let requests = requests_after(&rig, before);
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert!(
        requests[1].contains(ONE) && requests[1].contains(TWO),
        "{requests:?}"
    );
}

/// An interrupting send from the owner while a steer of the running run waits: Claude
/// Code takes both into the turn after the stop, one row under the interrupting send's
/// uuid. The stopped run ends without the steer; the steer joins the interrupting send's
/// run on that row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_an_interrupting_send_takes_the_waiting_steer_into_its_run() {
    const INTERRUPTING: &str = "THE_INTERRUPTING_WORDS";
    let rig = Rig::start_with("cc-interrupting-with-steer", None, &plans()).await;
    let binding = rig.binding("cc-interrupting-with-steer");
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
    let sent = rig
        .call(
            &phone,
            "session.send",
            json!({"prompt": ONE, "send_id": "one", "delivery": ["steer", "idle_start"]}),
        )
        .await;
    assert!(sent.get("code").is_none(), "{sent}");
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    let interrupting = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": format!("[[script:plain]] {INTERRUPTING}"),
                "send_id": "interrupting", "delivery": "interrupt"}),
        )
        .await;
    assert!(interrupting.get("code").is_none(), "{interrupting}");
    let stopped = settle(&rig.runner, &binding, &run, 120).await;
    rig.release("release-first");
    assert_eq!(stopped["state"], "cancelled", "{stopped}");
    assert_eq!(stopped["undelivered_steers"], json!([]), "{stopped}");
    let next = next_run(&rig, &binding, "interrupting", &run).await;
    let answered = settle(&rig.runner, &binding, &next, 120).await;
    assert_eq!(answered["state"], "completed", "{answered}");
    let started = rig
        .call(
            &binding,
            "session.send_status",
            json!({"send_id": "interrupting"}),
        )
        .await;
    assert_eq!(started["delivered"]["as"], "turn", "{started}");
    let one = delivered(&rig, &phone, "one").await;
    assert_eq!(one["delivered"]["as"], "step", "{one}");
    assert_eq!(one["run_id"], next, "{one}");
    let runs = runs_after_setup(&rig, &binding);
    assert_eq!(runs.len(), 2, "{runs:?}");
    let record = runs.iter().find(|r| json!(r.run_id) == next).unwrap();
    assert_eq!(
        one["delivered"]["ref"],
        json!(record.start_message),
        "{runs:?}"
    );
    let requests = requests_after(&rig, before);
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert!(
        requests[1].contains(ONE) && requests[1].contains(INTERRUPTING),
        "{requests:?}"
    );
}

/// Two steers waiting when their run's last request answers on its own: Claude Code
/// takes both into one more turn, one row under the newer one's uuid. That turn is the
/// run's, and both steers land on that row, in the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_two_steers_waiting_at_a_turns_end_land_on_their_one_row() {
    let rig = Rig::start_with("cc-two-steers-at-end", None, &plans()).await;
    // Without the gateway the host doesn't know that the steers' request is under way.
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-two-steers-at-end");
    let phone = ready(&rig, &binding).await;
    let before = rig.requests().len();
    let run = two_waiting_steers(&rig, &phone).await;
    rig.release("release-first");
    rig.wait_for_request(TWO).await;
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(status["state"], "active", "{status}");
    // Claude Code writes a request's rows a moment after the request. A model takes longer to
    // answer than that, so the stand-in waits until the steers' row is there.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while rig
        .call(&phone, "session.send_status", json!({"send_id": "two"}))
        .await["state"]
        == "pending"
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the steers' row was never written"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    rig.release("release-second");
    let ended = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    assert_eq!(ended["usage"]["steps"], 2, "{ended}");
    assert_eq!(ended["undelivered_steers"], json!([]), "{ended}");
    let one = delivered(&rig, &phone, "one").await;
    let two = delivered(&rig, &phone, "two").await;
    for status in [&one, &two] {
        assert_eq!(status["delivered"]["as"], "step", "{status}");
        assert_eq!(status["run_id"], run, "{status}");
    }
    assert_eq!(one["delivered"]["ref"], two["delivered"]["ref"]);
    assert_eq!(runs_after_setup(&rig, &binding).len(), 1);
    let requests = requests_after(&rig, before);
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert!(
        requests[1].contains(ONE) && requests[1].contains(TWO),
        "{requests:?}"
    );
}

/// "Send now" (`session.promote`): the phone's message, queued behind a run whose tool
/// call is still running (`delivery: ["idle_start"]`), is promoted and joins that turn
/// after the tool's result, as Claude Code's own message for a line it was sent while it
/// worked: the next request carries the words as a message of their own, never inside the
/// `tool_result` block, and the send's receipt lands on the run as a step.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_promoted_send_joins_after_the_running_tools_result() {
    queued_send_during_tool(json!(["idle_start"]), true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_legacy_queue_promoted_send_joins_the_turn() {
    queued_send_during_tool(json!("queue"), true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_legacy_queue_waits_for_its_own_turn() {
    queued_send_during_tool(Value::Null, false).await;
}

async fn queued_send_during_tool(delivery: Value, promote_now: bool) {
    const PROMOTED: &str = "PROMOTED_WHILE_THE_TOOL_RAN";
    let rig = Rig::start("cc-promote-during-tool").await;
    let binding = rig.binding("cc-promote-during-tool");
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
    let prompt = if promote_now {
        PROMOTED.to_owned()
    } else {
        format!("[[script:plain]] {PROMOTED}")
    };
    let mut params = json!({"prompt": prompt, "send_id": "queued"});
    if !delivery.is_null() {
        params["delivery"] = delivery.clone();
    }
    let queued = rig.call(&phone, "session.send", params.clone()).await;
    assert_eq!(queued["state"], "pending", "{queued}");
    assert!(queued["submission_id"].is_string(), "{queued}");
    assert!(queued.get("run_id").is_none(), "{queued}");
    assert_eq!(rig.call(&phone, "session.send", params).await, queued);
    let pending = rig
        .call(&phone, "session.send_status", json!({"send_id": "queued"}))
        .await;
    assert_eq!(pending, queued);
    assert!(!rig
        .requests()
        .iter()
        .any(|request| request.to_string().contains(PROMOTED)));
    if !promote_now {
        gate.add_permits(1);
        let first = settle(&rig.runner, &binding, &run, 120).await;
        assert_eq!(first["state"], "completed", "{first}");
        let next = next_run(&rig, &phone, "queued", &run).await;
        let second = settle(&rig.runner, &binding, &next, 120).await;
        assert_eq!(second["state"], "completed", "{second}");
        let receipt = rig
            .call(&phone, "session.send_status", json!({"send_id": "queued"}))
            .await;
        assert_eq!(receipt["delivered"]["as"], "turn", "{receipt}");
        assert_eq!(receipt["run_id"], next);
        let requests = rig.requests();
        assert_eq!(requests.len() - before, 3, "{requests:?}");
        assert!(!requests[before]["messages"].to_string().contains(PROMOTED));
        assert!(!requests[before + 1]["messages"]
            .to_string()
            .contains(PROMOTED));
        assert_eq!(
            requests[before + 2]["messages"]
                .to_string()
                .matches(PROMOTED)
                .count(),
            1
        );
        assert_eq!(runs_after_setup(&rig, &binding).len(), 2);
        let rows = rig.call(&binding, "session.read", json!({})).await;
        assert_eq!(rows.to_string().matches(PROMOTED).count(), 1, "{rows}");
        return;
    }
    let promoted = rig
        .call(
            &phone,
            "session.promote",
            json!({"send_id": "queued", "request_id": "send-now-1"}),
        )
        .await;
    assert_eq!(promoted, json!({"outcome": "promoted"}), "{promoted}");
    // Claude Code takes the line in while the tool still runs.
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
    assert!(!bodies[0].contains(PROMOTED), "{}", bodies[0]);
    let second: Value = serde_json::from_str(&bodies[1]).unwrap();
    let part = mid_turn::assert_wire(&second, real_claude_version(), PROMOTED, 1);
    let receipt = rig
        .call(&phone, "session.send_status", json!({"send_id": "queued"}))
        .await;
    assert_eq!(receipt["delivered"]["as"], "step", "{receipt}");
    assert_eq!(receipt["run_id"], run, "{receipt}");
    assert_eq!(runs_after_setup(&rig, &binding).len(), 1);
    mid_turn::assert_read(
        &rig,
        &binding,
        &receipt,
        PROMOTED,
        PHONE_SENDER,
        "queued",
        part,
    )
    .await;
    // A repeat of the same request answers the first answer.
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
    assert_eq!(second["messages"].to_string().matches(PROMOTED).count(), 1);
    let rows = rig.call(&binding, "session.read", json!({})).await;
    assert_eq!(rows.to_string().matches(PROMOTED).count(), 1, "{rows}");
    println!(
        "SEND_PROMOTE_SAMPLE_CLAUDE_CODE {}",
        json!({
            "delivery": delivery, "session.send": queued,
            "session.send_status.pending": pending, "session.promote": promoted,
            "session.send_status.landed": receipt, "session.promote.delivered": delivered,
        })
    );
}
