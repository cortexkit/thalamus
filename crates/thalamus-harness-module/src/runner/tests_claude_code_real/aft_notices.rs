//! Background-command notices on the real host: queued reminders can be replaced or
//! expire, but a reminder already seen on a tool result remains delivered.
use super::*;

const ONE: &str = "REMINDER_ONE_STILL_RUNNING";
const TWO: &str = "REMINDER_TWO_STILL_RUNNING";
const DONE: &str = "COMMAND_FINISHED";

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn reminder(n: u64, text: &str, keyed: bool) -> Value {
    let mut body = json!({"prompt": text, "send_id": format!("aft:bash-reminder:task:{n}"),
        "notice": true, "delivery": ["tool_result", "steer"]});
    if keyed {
        body["dedupe_key"] = json!("aft:bash-task:task");
        body["expires_at_ms"] = json!(now_ms() + 600_000);
    }
    body
}

fn completion(keyed: bool) -> Value {
    let mut body = json!({"prompt": DONE, "send_id": "aft:bash:task", "notice": true,
        "delivery": ["tool_result", "steer", "idle_start"]});
    if keyed {
        body["dedupe_key"] = json!("aft:bash-task:task");
    }
    body
}

async fn idle(rig: &Rig, binding: &super::super::Binding) {
    let mut named = plan();
    named["senders"] = json!([{"module": "aft", "idle_start": true}]);
    let status = rig
        .turn(
            binding,
            json!({"prompt": "[[script:plain]] INITIAL_TURN",
        "send_id": "initial", "model": model(), "plan": named}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
}

async fn transcript(rig: &Rig, binding: &super::super::Binding) -> String {
    let page = rig
        .call(
            binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
    assert!(
        page["messages"].as_array().is_some_and(|m| !m.is_empty()),
        "{page}"
    );
    page["messages"].to_string()
}

async fn complete(
    rig: &Rig,
    owner: &super::super::Binding,
    sender: &super::super::Binding,
    body: Value,
) -> Value {
    let run = rig.start_run(sender, body).await;
    settle(&rig.runner, owner, &run, 120).await
}

/// A terminal runner record can precede Claude Code finishing its input queue. Wait
/// for the host itself to be idle, then allow a late queued turn to reach the model.
async fn host_idle(rig: &Rig, binding: &super::super::Binding) {
    use super::super::host::{Host, HostState};
    let session = rig
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap();
    let host = session.host.as_ref().unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let (state, _) = rig.host.state(&session.key, &host.id).await.unwrap();
        if state == HostState::Idle {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "host did not become idle: {state:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
}

async fn waiting_notices(keyed: bool) {
    let rig = Rig::start(if keyed {
        "real-cc-aft-replace"
    } else {
        "real-cc-aft-control"
    })
    .await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-aft-waiting");
    idle(&rig, &binding).await;
    let sender = as_module(&binding, "aft");
    let before = rig.requests().len();
    let first = reminder(600_000, ONE, keyed);
    let second = reminder(1_200_000, TWO, keyed);
    for body in [&first, &second] {
        let accepted = rig.call(&sender, "session.send", body.clone()).await;
        assert_eq!(accepted["state"], "pending", "{accepted}");
        assert!(accepted["delivered"].is_null(), "{accepted}");
    }
    if keyed {
        let replaced = rig.call(&sender, "session.send", first.clone()).await;
        assert_eq!(replaced["state"], "superseded", "{replaced}");
    }
    assert_eq!(
        rig.requests().len(),
        before,
        "an idle reminder started a run"
    );
    let mut done = completion(keyed);
    if !keyed {
        done["prompt"] = json!("[[script:cc-echo]] COMMAND_FINISHED");
    }
    let status = complete(&rig, &binding, &sender, done.clone()).await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests: Vec<String> = rig
        .requests()
        .into_iter()
        .skip(before)
        .map(|request| request["messages"].to_string())
        .collect();
    assert!(
        requests.iter().any(|request| request.contains(DONE)),
        "{requests:?}"
    );
    if keyed {
        for request in &requests {
            assert!(
                !request.contains(ONE) && !request.contains(TWO),
                "a superseded reminder reached the model: {request}"
            );
        }
        let read = transcript(&rig, &binding).await;
        assert!(read.contains(DONE), "{read}");
        assert!(!read.contains(ONE) && !read.contains(TWO), "{read}");
        for body in [first, second] {
            let replaced = rig.call(&sender, "session.send", body).await;
            assert_eq!(replaced["state"], "superseded", "{replaced}");
        }
    } else {
        assert_eq!(
            requests.len(),
            2,
            "the control needs a request after the tool call"
        );
        for text in [ONE, TWO] {
            assert!(
                requests.iter().any(|request| {
                    match (request.find(DONE), request.find(text)) {
                        (Some(done), Some(reminder)) => done < reminder,
                        _ => false,
                    }
                }),
                "the unkeyed reminder did not reach the model after completion: {requests:?}"
            );
        }
    }
    let receipt = rig.call(&sender, "session.send", done).await;
    assert_eq!(receipt["delivered"]["as"], "turn", "{receipt}");
}

/// Completion supersedes both queued reminders without exposing either stale text
/// to the model or transcript; duplicate sends retain their terminal receipts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_aft_notice_replaces_waiting_reminders() {
    waiting_notices(true).await;
}

/// A completion making one tool call opens the tool-result boundary for both waiting
/// reminders. Both reach the model with the tool's result, after the completion.
/// Sharing a `dedupe_key` would instead let the completion supersede both reminders.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_aft_notice_without_key_delivers_waiting_reminders() {
    waiting_notices(false).await;
}

/// A list without `idle_start` stays waiting when the completion has no tool result:
/// neither reminder may make Claude Code start a turn outside the completion's run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_aft_notice_without_key_waits_past_a_single_request_turn() {
    let rig = Rig::start("real-cc-aft-single-request").await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-aft-single-request");
    idle(&rig, &binding).await;
    host_idle(&rig, &binding).await;
    let sender = as_module(&binding, "aft");
    let before = rig.requests().len();
    let first = reminder(600_000, ONE, false);
    let second = reminder(1_200_000, TWO, false);
    for body in [&first, &second] {
        let waiting = rig.call(&sender, "session.send", body.clone()).await;
        assert_eq!(waiting["state"], "pending", "{waiting}");
        assert!(waiting["submission_id"].is_string(), "{waiting}");
    }
    let mut done = completion(false);
    done["prompt"] = json!(format!("[[script:plain]] {DONE}"));
    let run = rig.start_run(&sender, done).await;
    let ended = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    host_idle(&rig, &binding).await;
    let requests = rig.requests();
    assert_eq!(
        requests.len() - before,
        1,
        "a single-request completion must not be followed by a reminder turn: {requests:?}"
    );
    assert!(requests[before]["messages"].to_string().contains(DONE));
    for request in &requests {
        let messages = request["messages"].to_string();
        assert!(
            !messages.contains(ONE) && !messages.contains(TWO),
            "{messages}"
        );
    }
    let read = transcript(&rig, &binding).await;
    assert!(read.contains(DONE), "{read}");
    assert!(!read.contains(ONE) && !read.contains(TWO), "{read}");
    for body in [first, second] {
        let waiting = rig.call(&sender, "session.send", body).await;
        assert_eq!(waiting["state"], "pending", "{waiting}");
        assert!(waiting["submission_id"].is_string(), "{waiting}");
        assert!(waiting["delivered"].is_null(), "{waiting}");
    }
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(status["undelivered_steers"], json!([]), "{status}");
    assert_eq!(status["usage"]["steps"], 1, "{status}");
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(head["last_run_state"]["run_id"], run, "{head}");
    assert_eq!(head["last_run_state"]["state"], "completed", "{head}");
}

/// A different task's completion starts the next run after the reminder expires,
/// proving that expiry alone prevents delivery.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_aft_notice_expired_reminder_never_delivered() {
    let rig = Rig::start("real-cc-aft-expiry").await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-aft-expiry");
    idle(&rig, &binding).await;
    let sender = as_module(&binding, "aft");
    let mut body = reminder(600_000, "EXPIRED_REMINDER_STILL_RUNNING", true);
    body["expires_at_ms"] = json!(now_ms() + 2_000);
    let waiting = rig.call(&sender, "session.send", body.clone()).await;
    assert_eq!(waiting["state"], "pending", "{waiting}");
    tokio::time::sleep(std::time::Duration::from_millis(2_100)).await;
    let mut done = completion(true);
    done["dedupe_key"] = json!("aft:bash-task:another-task");
    let status = complete(&rig, &binding, &sender, done).await;
    assert_eq!(status["state"], "completed", "{status}");
    let expired = rig.call(&sender, "session.send", body).await;
    assert_eq!(expired["state"], "expired", "{expired}");
    let requests = rig.requests();
    assert!(
        !json!(requests)
            .to_string()
            .contains("EXPIRED_REMINDER_STILL_RUNNING"),
        "{requests:?}"
    );
    let read = transcript(&rig, &binding).await;
    assert!(read.contains(DONE), "{read}");
    assert!(!read.contains("EXPIRED_REMINDER_STILL_RUNNING"), "{read}");
}

/// A reminder that rode an actual tool result stays delivered when completion
/// reuses its key, and both notices remain readable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_aft_notice_delivered_reminder_is_not_replaced() {
    let rig = Rig::start("real-cc-aft-delivered").await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-aft-delivered");
    idle(&rig, &binding).await;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo",
        "send_id": "tool-turn", "model": model()}),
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
    let sender = as_module(&binding, "aft");
    let body = reminder(600_000, ONE, true);
    let accepted = rig.call(&sender, "session.send", body.clone()).await;
    assert!(accepted.get("code").is_none(), "{accepted}");
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(
        rig.requests().iter().any(
            |request| request["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(
                    |message| message["content"].as_array().is_some_and(|blocks| blocks
                        .iter()
                        .any(|block| block["type"] == "tool_result"
                            && block.to_string().contains(ONE)))
                )
        ),
        "the reminder never rode the tool result: {:?}",
        rig.requests()
    );
    let before = rig.call(&sender, "session.send", body.clone()).await;
    assert_eq!(before["delivered"]["as"], "step", "{before}");
    assert!(before["delivered"]["call_key"].is_string(), "{before}");
    let status = complete(&rig, &binding, &sender, completion(true)).await;
    assert_eq!(status["state"], "completed", "{status}");
    let after = rig.call(&sender, "session.send", body).await;
    assert_ne!(after["state"], "superseded", "{after}");
    assert_eq!(after["delivered"], before["delivered"], "{after}");
    let read = transcript(&rig, &binding).await;
    assert!(read.contains(ONE) && read.contains(DONE), "{read}");
    assert!(rig
        .requests()
        .iter()
        .any(|request| request["messages"].to_string().contains(DONE)));
}
