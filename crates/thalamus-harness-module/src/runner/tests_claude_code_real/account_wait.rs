//! Runs that end because routing gave Claude Code's requests no account. The module's
//! gateway answers such a request itself and forwards nothing, so the run's end is the
//! account's doing, and its error is built from routing's answer (the llm-runner
//! contract's account wait), never from the gateway's answer that Claude Code reported.
//!
//! With `THALAMUS_ACCOUNT_WAIT_RECORD_DIR` set (a folder relative to the repository root),
//! `session.head`, `run.status` and `session.send_status` of each refused run are written
//! there for the apps' sample set, with the test's scratch folder replaced by `/scratch`.
use super::*;

/// What a caller reads of a run that has ended: polled until the run is neither pending,
/// active nor paused.
async fn ended(rig: &Rig, binding: &super::super::Binding, run: &Value) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(300);
    loop {
        let status = rig
            .call(binding, "run.status", json!({"run_id": run}))
            .await;
        if !matches!(
            status["state"].as_str(),
            Some("pending" | "active" | "paused")
        ) {
            return status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "run {run} did not end: {status}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

/// Writes `value` as `<name>.json` into the record folder, when one is named.
fn record(root: &Path, name: &str, value: &Value) {
    let Some(dir) = std::env::var_os("THALAMUS_ACCOUNT_WAIT_RECORD_DIR") else {
        return;
    };
    let text = serde_json::to_string_pretty(value)
        .unwrap()
        .replace(root.to_str().unwrap(), "/scratch");
    for private in ["/home/", "/Users/", "@"] {
        assert!(!text.contains(private), "{name} holds {private}: {text}");
    }
    let dir = repo().join(dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(format!("{name}.json")), text + "\n").unwrap();
}

/// The error a run refused an account ends with: routing's answer, mapped, and nothing of
/// what the gateway or Claude Code said. No request reached the model, yet the run may
/// count one step whose usage nobody reported: Claude Code writes its own error row for the
/// request the gateway answered itself, and when Claude Code's request journal records
/// when that request started and ended, the runner counts the row as a failed step, as it
/// does for every request the gateway answers without forwarding. Runs on the pinned
/// Claude Code show it counted for a session's first run and not for a later one.
fn assert_account_error(status: &Value, expected: &Value) {
    assert_eq!(status["state"], "error", "{status}");
    let steps = status["usage"]["steps"].as_u64().unwrap();
    assert!(steps <= 1, "{status}");
    assert_eq!(status["usage"]["unreported_steps"], steps, "{status}");
    let error = &status["error"];
    for (key, value) in expected.as_object().unwrap() {
        assert_eq!(&error[key], value, "{key}: {status}");
    }
    for absent in ["status", "retry_after_secs", "resets_at_ms", "routing_code"] {
        if expected.get(absent).is_none() {
            assert!(error.get(absent).is_none(), "{absent}: {status}");
        }
    }
    let text = error.to_string();
    for host in [
        "thalamus gateway",
        "invalid_request",
        "overloaded",
        "API Error",
    ] {
        assert!(
            !text.contains(host),
            "the host's text is in the error: {status}"
        );
    }
}

/// Three runs of one session, each refused an account by routing: the pool exhausted
/// with a time to ask again, a selection routing can't make now with a wait, and a
/// refusal waiting can't change. Each ends `error` with the code the contract's table
/// maps routing's code to, routing's code and its wait (never routing's time as the
/// provider's reset); no request reached the model. The head carries the same code and
/// wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_runs_refused_an_account_end_with_routings_answer() {
    let rig = Rig::start("real-claude-code-account-wait").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-account-wait");
    let resets_at_ms = 4_102_444_800_000u64;
    let cases = [
        (
            "limit-with-reset",
            // Routing's `reset_at_ms` is its time to ask again, not the provider's reset:
            // the run error keeps routing's wait and leaves the reset out.
            json!({"code": "account_pool_exhausted",
                "detail": {"retry_after_s": 90, "reset_at_ms": resets_at_ms}}),
            json!({"class": "transient", "provider_code": "account_limit_exhausted",
                "routing_code": "account_pool_exhausted", "retry_after_secs": 90.0}),
        ),
        (
            "selection-refused-with-retry",
            json!({"code": "pin_generation_conflict", "detail": {"retry_after_s": 30}}),
            json!({"class": "transient", "provider_code": "account_selection_refused",
                "routing_code": "pin_generation_conflict", "retry_after_secs": 30.0}),
        ),
        (
            "final",
            json!({"code": "account_not_authorized", "detail": {"account": "acct2"}}),
            json!({"class": "permanent", "provider_code": "account_selection_final",
                "routing_code": "account_not_authorized"}),
        ),
    ];
    let mut plan = Some(plan());
    for (name, refusal, expected) in cases {
        *routed.fake.answer.lock().unwrap() = Err(refusal);
        let send_id = format!("cc-wait-{name}");
        let mut send = json!({"prompt": format!("turn {name}"), "send_id": send_id,
            "model": model()});
        if let Some(plan) = plan.take() {
            send["plan"] = plan;
        }
        let run = rig.start_run(&binding, send).await;
        let status = ended(&rig, &binding, &run).await;
        assert_account_error(&status, &expected);
        let head = rig.call(&binding, "session.head", json!({})).await;
        let mut head_error = json!({"class": expected["class"],
            "provider_code": expected["provider_code"]});
        for timing in ["retry_after_secs", "resets_at_ms"] {
            if let Some(value) = expected.get(timing) {
                head_error[timing] = value.clone();
            }
        }
        assert_eq!(head["last_run_error"], head_error, "{head}");
        let send_status = rig
            .call(&binding, "session.send_status", json!({"send_id": send_id}))
            .await;
        assert_eq!(send_status["state"], "finished", "{send_status}");
        assert_eq!(send_status["run_id"], run, "{send_status}");
        record(
            &rig.root,
            &format!("claude-code-{name}-run-status"),
            &status,
        );
        record(
            &rig.root,
            &format!("claude-code-{name}-session-head"),
            &head,
        );
        record(
            &rig.root,
            &format!("claude-code-{name}-session-send-status"),
            &send_status,
        );
    }
    assert!(
        routed.upstream.received.lock().unwrap().is_empty(),
        "a refused request reached the model"
    );
}

/// Routing can't be reached, and the run holds no account yet. The gateway forwards
/// nothing and doesn't end the run either: it holds Claude Code's request and asks routing
/// again (llm-runner §12.1, "Routing that does not answer"), while the run shows it
/// waits on routing. The run ends only by an answer, its cancel or its own limits; here
/// its cancel, and no request ever reached the model.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_run_with_routing_unreachable_waits_until_cancelled() {
    use std::sync::atomic::Ordering::Relaxed;
    let rig = Rig::start("real-claude-code-account-unreachable").await;
    let routed = rig.route_through_gateway().await;
    routed.fake.unreachable.store(true, Relaxed);
    let binding = rig.binding("cc-account-unreachable");
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "turn unreachable", "send_id": "cc-unreachable",
                "model": model(), "plan": plan()}),
        )
        .await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let waiting = loop {
        let status = rig
            .call(&binding, "run.status", json!({"run_id": run}))
            .await;
        if status["awaits"]["reason"] == "account_selection_unavailable" {
            break status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the run never showed it waits on routing: {status}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    assert_eq!(waiting["state"], "active", "{waiting}");
    // Still waiting a while later: silence never ends the run.
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    let still = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(still["state"], "active", "{still}");
    let cancelled = rig
        .call(&binding, "run.cancel", json!({"run_id": run}))
        .await;
    assert_eq!(cancelled, "ack", "{cancelled}");
    let status = ended(&rig, &binding, &run).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    assert!(
        routed.upstream.received.lock().unwrap().is_empty(),
        "a request reached the model"
    );
}
