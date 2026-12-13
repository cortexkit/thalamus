use crate::runner::host_retry::tests::wait_frames;
use crate::runner::host_retry::Runner;
use serde_json::json;
use serde_json::Value;

const NOW: u64 = 1_000_000;

#[derive(Clone, Copy)]
enum Host {
    OpenCode,
    Pi,
    ClaudeCode,
}

impl Host {
    fn start(self) -> Value {
        serde_json::from_str(match self {
            Self::OpenCode => include_str!("../../../../../thalamus-harness-runner/src/runner/host_retry/fixtures/opencode2-event.json"),
            Self::Pi => include_str!("../../../../../thalamus-harness-runner/src/runner/host_retry/fixtures/pi-event.json"),
            Self::ClaudeCode => include_str!("../../../../../thalamus-harness-runner/src/runner/host_retry/fixtures/claude-code-event.json"),
        })
        .unwrap()
    }

    fn announce(self, runner: &Runner, session: &str, body: &Value) {
        match self {
            Self::OpenCode => crate::opencode2::driver::observe_retry(runner, session, body),
            Self::Pi => runner.observe_retry(
                session,
                crate::pi_hosted::rpc::retry_event(body.to_string().as_bytes()).unwrap(),
            ),
            Self::ClaudeCode => {
                if let Some(retry) = crate::claude_code::stream::record(&body.to_string())
                    .unwrap()
                    .1
                {
                    runner.observe_retry(session, retry);
                }
            }
        }
    }

    fn with_delay(self, body: &mut Value, delay: u64) {
        match self {
            Self::OpenCode => body["data"]["at"] = json!(NOW + delay),
            Self::Pi => body["delayMs"] = json!(delay),
            Self::ClaudeCode => body["retry_delay_ms"] = json!(delay),
        }
    }

    fn resumed(self, start: &Value) -> Value {
        match self {
            Self::OpenCode => json!({"type":"session.step.started", "data":{
                "sessionID": start["data"]["sessionID"],
                "assistantMessageID": start["data"]["assistantMessageID"]
            }}),
            Self::Pi => {
                serde_json::from_str(include_str!("../../../../../thalamus-harness-runner/src/runner/host_retry/fixtures/pi-end-event.json")).unwrap()
            }
            Self::ClaudeCode => unreachable!("Claude resumes at the gateway"),
        }
    }
}

async fn replay(host: Host, reason: &str, attempt: u32) {
    let f = crate::runner::stand_in::fixture();
    let binding = crate::runner::tests::owner();
    let session = binding.session_ref().unwrap();
    let send = f
        .call(
            &binding,
            "session.send",
            json!({"prompt":"hello", "send_id":"retry"}),
        )
        .await
        .unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    f.clock.store(NOW, std::sync::atomic::Ordering::SeqCst);
    let run = &send["run_id"];
    let status = async || {
        f.call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap()
    };
    let head = async || f.call(&binding, "session.head", json!({})).await.unwrap();
    let mut live = f.runner.subscribe(&binding, &json!({})).await.unwrap();
    let mut announcement = host.start();

    host.with_delay(&mut announcement, 999);
    host.announce(&f.runner, &session, &announcement);
    assert!(status().await.get("awaits").is_none());
    assert!(head().await["last_run_state"].get("awaits").is_none());
    assert!(wait_frames(&f, &mut live).is_empty());

    host.with_delay(&mut announcement, 1_000);
    host.announce(&f.runner, &session, &announcement);
    let wait = json!({"party":"runner", "reason":reason, "since_ms":1_000_000,
        "next_ms":1_001_000, "attempt":attempt});
    let active = status().await;
    assert_eq!(active["state"], "active");
    assert_eq!(active["awaits"], wait);
    let active_head = head().await;
    assert_eq!(active_head["last_run_state"]["state"], "active");
    assert_eq!(active_head["last_run_state"]["run_id"], *run);
    assert_eq!(active_head["last_run_state"]["awaits"], wait);

    if matches!(host, Host::ClaudeCode) {
        f.runner.host_retry_cleared(&session);
    } else {
        let mut resumed = host.resumed(&announcement);
        if matches!(host, Host::OpenCode) {
            // OpenCode retries a step that already stored output under a fresh assistant
            // message (OpenCode 2.4.5 `freshAssistant`), so the step that resumes names a
            // reply the retry did not.
            resumed["data"]["assistantMessageID"] = json!("msg_fresh_assistant");
        }
        host.announce(&f.runner, &session, &resumed);
    }
    assert!(status().await.get("awaits").is_none());
    assert!(head().await["last_run_state"].get("awaits").is_none());
    assert_eq!(
        wait_frames(&f, &mut live),
        vec![
            json!({"type":"run_status", "awaits":wait}),
            json!({"type":"run_status"})
        ]
    );

    // A turn can finish without ever announcing that its retry resumed.
    host.announce(&f.runner, &session, &announcement);
    f.host.answer(&f.host.only(), "answer from the last step");
    f.observe(&session).await;
    let ended = status().await;
    assert_eq!(ended["state"], "completed", "{ended}");
    assert!(ended.get("awaits").is_none());
    assert!(head().await["last_run_state"].get("awaits").is_none());
    assert_eq!(
        wait_frames(&f, &mut live),
        vec![
            json!({"type":"run_status", "awaits":wait}),
            json!({"type":"run_status"})
        ]
    );
    host.announce(&f.runner, &session, &announcement);
    assert!(
        wait_frames(&f, &mut live).is_empty(),
        "late retry for an ended run"
    );
}

#[tokio::test]
async fn opencode2_retry_wait_clears_when_the_next_step_starts() {
    replay(Host::OpenCode, "server_busy", 2).await;
}

#[tokio::test]
async fn pi_retry_wait_ignores_the_error_message() {
    replay(Host::Pi, "provider_retry", 1).await;
}

#[tokio::test]
async fn claude_code_retry_wait_clears_on_gateway_dispatch() {
    replay(Host::ClaudeCode, "server_busy", 1).await;
}

#[test]
fn claude_code_retry_wait_ignores_unrelated_stdout() {
    use crate::claude_code::stream::record;

    for body in [
        json!({"type":"system", "subtype":"status", "status":null}),
        json!({"type":"command_lifecycle", "state":"queued", "command_uuid":"steer"}),
        json!({"type":"user", "message":{"role":"user", "content":"steer"}}),
        json!({"type":"stream_event", "event":{"type":"message_start"}, "parent_tool_use_id":"side"}),
        json!({"type":"stream_event", "event":{"type":"message_start"}, "parent_tool_use_id":null}),
    ] {
        assert!(record(&body.to_string()).unwrap().1.is_none(), "{body}");
    }
}

#[test]
fn retry_wait_reason_uses_only_status_or_known_category() {
    use crate::runner::host_retry::RetryScheduled;
    use cortexkit_role_llm_runner::run::RunReason;

    for (status, category, expected) in [
        (Some(429), None, RunReason::RateLimited),
        (Some(503), None, RunReason::ServerBusy),
        (Some(529), None, RunReason::ServerBusy),
        (None, Some("rate_limit"), RunReason::RateLimited),
        (None, Some("overloaded"), RunReason::ServerBusy),
        (Some(500), Some("server_error"), RunReason::ProviderRetry),
        (None, None, RunReason::ProviderRetry),
    ] {
        assert_eq!(RetryScheduled::reason(status, category), expected);
    }
}
