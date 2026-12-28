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
    // Routing's recheck has already passed. Even with a longer relative delay,
    // the runner must report zero seconds rather than the delay or a reset date.
    let resets_at_ms = rig.runner.now() - 1;
    let cases = [
        (
            "limit-with-reset",
            // Routing's `reset_at_ms` is its time to ask again, not the provider's reset:
            // the run error keeps routing's wait and leaves the reset out.
            json!({"code": "account_pool_exhausted",
                "detail": {"retry_after_s": 90, "reset_at_ms": resets_at_ms}}),
            json!({"class": "transient", "provider_code": "account_limit_exhausted",
                "routing_code": "account_pool_exhausted", "retry_after_secs": 0.0}),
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

/// A little longer than the minute that routing says to wait for a saved reset.
const WAITS: usize = 13;

fn at_limit(ask_again_ms: u64) -> crate::routing::tests::AccountAnswer {
    Box::new(move || {
        Err(
            json!({"code": "no_route", "detail": {"reason": "concurrency_full",
            "waiting_for": "saved_reset", "reset_at_ms": crate::now().0 + ask_again_ms}}),
        )
    })
}

fn own_account() -> crate::routing::tests::AccountAnswer {
    Box::new(|| {
        Ok(json!({"account": {"account_id": "acct-2",
            "credential_id": crate::claude_code::gateway::tests::TWO},
            "reason": {"decision_id": "first-choice"}}))
    })
}

pub(super) fn usage_limit() -> crate::claude_code::gateway::tests::Reply {
    refusal(
        429,
        "rate_limit_error",
        &[
            ("anthropic-ratelimit-unified-status", "rejected"),
            (
                "anthropic-ratelimit-unified-representative-claim",
                "five_hour",
            ),
            ("anthropic-ratelimit-unified-reset", "1900000000"),
        ],
    )
}

async fn waiting(rig: &Rig, binding: &super::super::Binding, run: &Value) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(90);
    loop {
        let status = rig
            .call(binding, "run.status", json!({"run_id": run}))
            .await;
        if status["state"] == "paused" {
            return status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the run never showed its wait: {status}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// Claude Code keeps its request open for more than a minute, at the start of a turn and in
/// the middle of one, where its own account reached its usage limit and is offered again.
/// It never sees the limit, and the run completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_waits_for_an_account_before_and_in_the_middle_of_a_turn() {
    let rig = Rig::start("real-claude-code-saved-reset").await;
    let routed = rig.route_through_gateway().await;
    *routed.fake.capabilities.lock().unwrap() = Some(["account_continue".to_owned()].into());
    let mut script: Vec<_> = (0..WAITS).map(|_| at_limit(5_000)).collect();
    script.push(own_account());
    script.extend((0..WAITS).map(|_| at_limit(5_000)));
    script.push(Box::new(|| {
        Ok(json!({"kind": "offer", "account": "acct-2",
            "credential_id": crate::claude_code::gateway::tests::TWO,
            "decision_id": "after-reset", "valid_until_ms": 4_000_000_000_000u64}))
    }));
    routed.fake.account_script.lock().unwrap().extend(script);
    routed.answer([
        echo_call_reply("msg_before_limit", "toolu_before_limit"),
        usage_limit(),
        text_reply("Done after the reset."),
    ]);
    let binding = rig.binding("cc-saved-reset");
    let began = std::time::Instant::now();
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "call echo, then answer", "send_id": "cc-reset",
                "model": model(), "plan": plan()}),
        )
        .await;
    let shown = waiting(&rig, &binding, &run).await;
    assert_eq!(shown["awaits"]["reason"], "concurrency_full", "{shown}");
    assert!(shown["awaits"]["next_ms"].is_u64(), "{shown}");
    assert!(routed.tokens().is_empty());
    let status = settle(&rig.runner, &binding, &run, 240).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(began.elapsed() >= std::time::Duration::from_secs(10 * WAITS as u64));
    assert_eq!(
        routed.asked(),
        2 * WAITS + 2,
        "Claude Code gave up on a held request and sent another"
    );
    let received = routed.upstream.received.lock().unwrap();
    assert_eq!(received.len(), 3);
    assert_eq!(received[1].body, received[2].body);
}

/// A person stops the run while its request waits for an account. The run ends at once,
/// nothing goes out, and routing isn't asked again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_stop_ends_the_wait_for_an_account_at_once() {
    for middle in [false, true] {
        let rig = Rig::start(&format!("real-claude-code-stopped-wait-{middle}")).await;
        let routed = rig.route_through_gateway().await;
        {
            let mut script = routed.fake.account_script.lock().unwrap();
            if middle {
                script.push_back(own_account());
            }
            script.push_back(at_limit(4_000));
        }
        *routed.fake.answer.lock().unwrap() = Err(json!({"code": "asked_after_the_stop"}));
        if middle {
            routed.answer([usage_limit()]);
        }
        let binding = rig.binding(&format!("cc-stopped-wait-{middle}"));
        let run = rig
            .start_run(
                &binding,
                json!({"prompt": "say something", "send_id": "cc-stopped",
                    "model": model(), "plan": plan()}),
            )
            .await;
        waiting(&rig, &binding, &run).await;
        let sent = routed.tokens().len();
        let stopped = std::time::Instant::now();
        let reply = rig
            .call(&binding, "run.cancel", json!({"run_id": run}))
            .await;
        assert_eq!(reply, "ack", "{reply}");
        let status = ended(&rig, &binding, &run).await;
        assert_eq!(status["state"], "cancelled", "{status}");
        assert!(
            stopped.elapsed() < std::time::Duration::from_secs(3),
            "middle: {middle}"
        );
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        assert_eq!(routed.tokens().len(), sent, "middle: {middle}");
        assert_eq!(routed.asked(), 1 + usize::from(middle), "middle: {middle}");
    }
}
