//! Background-command notices on the real host: only notices still waiting may be
//! replaced or expire. The unkeyed control shows why suppressing stale reminders matters.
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

fn named_plan() -> Value {
    let mut named = plan(&["aft", "prefrontal-core"]);
    named["senders"] = json!([{"module": "aft", "idle_start": true}]);
    named
}

fn aft(binding: &super::super::Binding) -> super::super::Binding {
    let mut sender = binding.clone();
    sender.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "aft".into(),
    });
    sender
}

async fn idle(rig: &Rig, binding: &super::super::Binding) {
    let status = rig
        .turn(
            binding,
            json!({"prompt": "INITIAL_TURN", "send_id": "initial",
            "model": model(), "plan": named_plan()}),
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
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let run = loop {
        let reply = rig.call(sender, "session.send", body.clone()).await;
        if !reply["run_id"].is_null() {
            break reply["run_id"].clone();
        }
        assert_eq!(reply["state"], "pending", "{reply}");
        assert!(
            std::time::Instant::now() < deadline,
            "no run started: {reply}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    settle(&rig.runner, owner, &run, 120).await
}

async fn waiting_notices(keyed: bool) {
    let rig = Rig::start(if keyed {
        "real-oc-aft-replace"
    } else {
        "real-oc-aft-control"
    })
    .await;
    let binding = rig.binding("ses_aftwaiting001");
    idle(&rig, &binding).await;
    let sender = aft(&binding);
    let before = rig.captures().len();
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
        rig.captures().len(),
        before,
        "an idle reminder started a run"
    );
    let done = completion(keyed);
    let status = complete(&rig, &binding, &sender, done.clone()).await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests: Vec<String> = rig
        .captures()
        .into_iter()
        .skip(before)
        .map(|request| request["body"]["messages"].to_string())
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
    rig.running.shutdown().await;
}

/// Completion replaces both queued reminders; neither stale text reaches the model
/// or the transcript, and retrying either reminder preserves its terminal state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_aft_notice_replaces_waiting_reminders() {
    waiting_notices(true).await;
}

/// Without dedupe or expiry, the same idle reminders join the completion's run,
/// after the completion text. This is the positive control for suppression.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_aft_notice_without_key_delivers_waiting_reminders() {
    waiting_notices(false).await;
}

/// Expiry, not replacement, suppresses a reminder when an unrelated completion
/// starts the next run after the reminder's deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_aft_notice_expired_reminder_never_delivered() {
    let rig = Rig::start("real-oc-aft-expiry").await;
    let binding = rig.binding("ses_aftexpiry0001");
    idle(&rig, &binding).await;
    let sender = aft(&binding);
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
    let requests = rig.captures();
    assert!(
        !json!(requests)
            .to_string()
            .contains("EXPIRED_REMINDER_STILL_RUNNING"),
        "{requests:?}"
    );
    let read = transcript(&rig, &binding).await;
    assert!(read.contains(DONE), "{read}");
    assert!(!read.contains("EXPIRED_REMINDER_STILL_RUNNING"), "{read}");
    rig.running.shutdown().await;
}

/// A reminder already seen on a tool result keeps its delivery receipt and its
/// transcript notice when the completion later uses the same key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_aft_notice_delivered_reminder_is_not_replaced() {
    let rig = Rig::start("real-oc-aft-delivered").await;
    let binding = rig.binding("ses_aftdelivered01");
    idle(&rig, &binding).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN go",
        "send_id": "tool-turn", "model": model()}),
        )
        .await;
    let run = started["run_id"].clone();
    assert!(!run.is_null(), "{started}");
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
            "the held tool never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let sender = aft(&binding);
    let body = reminder(600_000, ONE, true);
    let accepted = rig.call(&sender, "session.send", body.clone()).await;
    assert!(accepted.get("code").is_none(), "{accepted}");
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(
        rig.captures().iter().any(|request| {
            let messages = request["body"]["messages"].to_string();
            messages.contains("PROBE_TOOL\\n\\nREMINDER_ONE_STILL_RUNNING")
        }),
        "the reminder never rode the tool result: {:?}",
        rig.captures()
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
        .captures()
        .iter()
        .any(|request| request["body"]["messages"].to_string().contains(DONE)));
    rig.running.shutdown().await;
}
