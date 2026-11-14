//! Background-command notices on real Pi. The unkeyed control demonstrates stale
//! reminders joining a completion; keyed and expired reminders must not join it.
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

struct Notices {
    f: Fixture,
    pi: RealPi,
    core: crate::runner::Binding,
    aft: crate::runner::Binding,
}

impl Notices {
    async fn idle() -> Self {
        let f = fixture();
        let pi = start_real_pi(&f).await;
        let core = head_binding(&pi.session, "prefrontal-core");
        let aft = head_binding(&pi.session, "aft");
        let runner = &f.endpoint.runner;
        let mut named = head_plan(false, false, false);
        let identity = crate::runner::plan::identity(named.as_object().unwrap()).unwrap();
        call_as(
            runner,
            &core,
            "session.adopt",
            json!({"send_id": format!("adopt:{identity}"), "plan": named.clone()}),
        )
        .await
        .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
        // The session is adopted with the plan the Pi head attached under, which
        // names no sender. A plan change before the first turn then names the notice
        // sender, as it would reach a head that is already running.
        named["senders"] = json!([{"module": "aft", "idle_start": true}]);
        let refreshed = call_as(
            runner,
            &core,
            "session.refresh",
            json!({"plan": named, "policy": "immediately", "generation": 1}),
        )
        .await
        .unwrap_or_else(|refusal| panic!("session.refresh refused: {refusal:?}"));
        assert_eq!(refreshed["accepted_generation"], 1, "{refreshed}");
        let started = went_out(
            runner,
            &core,
            &json!({"send_id": "initial", "prompt": "INITIAL_TURN"}),
        )
        .await;
        let status = run_end(runner, &core, &started["run_id"]).await;
        assert_eq!(status["state"], "completed", "{status}");
        Self { f, pi, core, aft }
    }

    async fn call(&self, binding: &crate::runner::Binding, method: &str, body: Value) -> Value {
        call_as(&self.f.endpoint.runner, binding, method, body)
            .await
            .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
    }

    async fn send(&self, body: Value) -> Value {
        self.call(&self.aft, "session.send", body).await
    }

    async fn complete(&self, body: &Value) {
        let started = went_out(&self.f.endpoint.runner, &self.aft, body).await;
        let status = run_end(&self.f.endpoint.runner, &self.core, &started["run_id"]).await;
        assert_eq!(status["state"], "completed", "{status}");
    }

    fn requests(&self) -> Vec<String> {
        captures(self.pi.port)
            .iter()
            .map(|capture| capture["body"]["messages"].to_string())
            .collect()
    }

    async fn transcript(&self) -> String {
        let page = self
            .call(
                &self.core,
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
}

async fn waiting_notices(keyed: bool) {
    let rig = Notices::idle().await;
    let before = rig.requests().len();
    let first = reminder(600_000, ONE, keyed);
    let second = reminder(1_200_000, TWO, keyed);
    for body in [&first, &second] {
        let accepted = rig.send(body.clone()).await;
        assert_eq!(accepted["state"], "pending", "{accepted}");
        assert!(accepted["delivered"].is_null(), "{accepted}");
    }
    if keyed {
        let replaced = rig.send(first.clone()).await;
        assert_eq!(replaced["state"], "superseded", "{replaced}");
    }
    assert_eq!(
        rig.requests().len(),
        before,
        "an idle reminder started a run"
    );
    let done = completion(keyed);
    rig.complete(&done).await;
    let requests: Vec<String> = rig.requests().into_iter().skip(before).collect();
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
        let read = rig.transcript().await;
        assert!(read.contains(DONE), "{read}");
        assert!(!read.contains(ONE) && !read.contains(TWO), "{read}");
        for body in [first, second] {
            let replaced = rig.send(body).await;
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
    let receipt = rig.send(done).await;
    assert_eq!(receipt["delivered"]["as"], "turn", "{receipt}");
}

/// Each new keyed notice replaces the queued one. Neither superseded reminder
/// reaches the model or transcript, including when its send id is retried.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_aft_notice_replaces_waiting_reminders() {
    waiting_notices(true).await;
}

/// Without dedupe and expiry, both waiting reminders reach the model after the
/// completion. This positive control makes the suppression assertions meaningful.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_aft_notice_without_key_delivers_waiting_reminders() {
    waiting_notices(false).await;
}

/// A reminder expires while idle before an unrelated completion starts the next
/// run; expiry alone keeps its text out of requests and the transcript.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_aft_notice_expired_reminder_never_delivered() {
    let rig = Notices::idle().await;
    let mut body = reminder(600_000, "EXPIRED_REMINDER_STILL_RUNNING", true);
    body["expires_at_ms"] = json!(now_ms() + 2_000);
    let waiting = rig.send(body.clone()).await;
    assert_eq!(waiting["state"], "pending", "{waiting}");
    tokio::time::sleep(Duration::from_millis(2_100)).await;
    let mut done = completion(true);
    done["dedupe_key"] = json!("aft:bash-task:another-task");
    rig.complete(&done).await;
    let expired = rig.send(body).await;
    assert_eq!(expired["state"], "expired", "{expired}");
    let requests = rig.requests();
    assert!(
        requests
            .iter()
            .all(|request| !request.contains("EXPIRED_REMINDER_STILL_RUNNING")),
        "{requests:?}"
    );
    let read = rig.transcript().await;
    assert!(read.contains(DONE), "{read}");
    assert!(!read.contains("EXPIRED_REMINDER_STILL_RUNNING"), "{read}");
}

/// A reminder already seen on a tool result keeps its receipt and transcript
/// notice when completion reuses the same key, and completion is delivered too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_head_aft_notice_delivered_reminder_is_not_replaced() {
    let rig = Notices::idle().await;
    rig.f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.f.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let started = went_out(
        &rig.f.endpoint.runner,
        &rig.core,
        &json!({"send_id": "tool-turn", "prompt": "TOOL_TURN go"}),
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !rig
        .f
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == "bash")
    {
        assert!(Instant::now() < deadline, "the held tool never started");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let body = reminder(600_000, ONE, true);
    let accepted = rig.send(body.clone()).await;
    assert!(accepted.get("code").is_none(), "{accepted}");
    gate.add_permits(1);
    let status = run_end(&rig.f.endpoint.runner, &rig.core, &started["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(
        captures(rig.pi.port)
            .iter()
            .any(|request| request["body"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|message| message["role"] == "tool"
                    && message.to_string().contains("PROBE_TOOL")
                    && message.to_string().contains(ONE))),
        "the reminder never rode the tool result: {:?}",
        rig.requests()
    );
    let before = rig.send(body.clone()).await;
    assert_eq!(before["delivered"]["as"], "step", "{before}");
    assert!(before["delivered"]["call_key"].is_string(), "{before}");
    rig.complete(&completion(true)).await;
    let after = rig.send(body).await;
    assert_ne!(after["state"], "superseded", "{after}");
    assert_eq!(after["delivered"], before["delivered"], "{after}");
    let read = rig.transcript().await;
    assert!(read.contains(ONE) && read.contains(DONE), "{read}");
    assert!(rig.requests().iter().any(|request| request.contains(DONE)));
}
