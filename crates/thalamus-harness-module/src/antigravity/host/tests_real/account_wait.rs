//! Antigravity: model requests held for an account while routing says to wait, before a
//! run's first request and after one of its requests met the usage limit.
use super::*;
use crate::routing::tests::{AccountAnswer, Fake};

/// A little longer than the minute that routing says to wait for a saved reset.
const WAITS: usize = 13;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_plan_pause_resumes_the_request_after_a_tool() {
    let rig = Rig::new();
    let (module, routes) = routed(&rig, Vec::new()).await;
    // Let the quota response end the host's turn rather than switching accounts inside the request.
    *routes.capabilities.lock().unwrap() = Some(["pool_block_runner".into()].into());
    *routes.answer.lock().unwrap() = account("own")();
    *routes.pool_block.lock().unwrap() =
        Ok(json!({"blocked":true,"resets_at_ms":1_893_456_000_000u64}));
    module.runner.set_plan_pauses(true);
    let mut binding = rig.binding();
    binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    let run = module
        .start_run(&binding, "plan-wait", "ANTIGRAVITY_TOOL_THEN_QUOTA_ONCE")
        .await;
    let paused = waiting(&module, &binding, &run).await;
    assert_eq!(paused["reason"], "account_limit", "{paused}");
    module.runner.sweep().await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if routes
                .calls
                .lock()
                .unwrap()
                .iter()
                .any(|(_, method, _)| method == "route.pool_block")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the runner did not look at the waiting plan");
    let before = planners_from(&rig, 0);
    assert_eq!(before.len(), 2, "{before:?}");
    assert!(before[1]["contents"]
        .to_string()
        .contains("functionResponse"));
    *routes.pool_block.lock().unwrap() = Ok(json!({"blocked":false}));
    // The first look can still be on its way to the store, which would then count a minute
    // from the later clock. So the clock goes on until the runner has looked again.
    tokio::time::timeout(Duration::from_secs(60), async {
        while planners_from(&rig, 0).len() < 3 {
            module.runner.advance_clock_for_test(61_000);
            module.runner.sweep().await;
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("the turn didn't go on after the reset");
    let status = settle(&module.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let after = planners_from(&rig, 0);
    assert_eq!(after.len(), 3, "{after:#?}");
    assert_eq!(after[2]["contents"], before[1]["contents"]);
    let page = module
        .call(&binding, "session.read", json!({}))
        .await
        .to_string();
    assert!(!page.contains("RESOURCE_EXHAUSTED"), "{page}");
    assert_eq!(
        page.matches("Stand-in final response.").count(),
        1,
        "{page}"
    );
    module.stop().await;
}

fn at_limit(ask_again_ms: u64) -> AccountAnswer {
    Box::new(move || {
        Err(
            json!({"code": "no_route", "detail": {"reason": "concurrency_full",
            "waiting_for": "saved_reset", "reset_at_ms": crate::now().0 + ask_again_ms}}),
        )
    })
}

fn account(account: &str) -> AccountAnswer {
    let answer = json!({"account": {"account_id": account,
        "credential_id": format!("{account}-credential")},
        "reason": {"decision_id": format!("{account}-decision")}});
    Box::new(move || Ok(answer))
}

fn offer(account: &str) -> AccountAnswer {
    let answer = json!({"kind": "offer", "account": account,
        "credential_id": format!("{account}-credential"),
        "decision_id": "after-reset", "valid_until_ms": 4_000_000_000_000u64});
    Box::new(move || Ok(answer))
}

async fn routed(rig: &Rig, script: Vec<AccountAnswer>) -> (Module, Arc<Fake>) {
    let vault = FakeResolver::new(
        (0..12).map(|_| credential(37, Some("fixture-project"), "stand-in-token")),
    );
    let module = rig.start_with_vault(Some(vault)).await;
    let routes = Fake::new();
    *routes.capabilities.lock().unwrap() = Some(["account_continue".to_owned()].into());
    routes.account_script.lock().unwrap().extend(script);
    module
        .runner
        .set_routing(crate::routing::Relay::new(routes.clone()));
    (module, routes)
}

async fn waiting(module: &Module, binding: &crate::runner::Binding, run: &Value) -> Value {
    tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            let status = module
                .call(binding, "run.status", json!({"run_id": run}))
                .await;
            if status["state"] == "paused" {
                return status;
            }
            assert_eq!(status["state"], "active", "{status}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the run never showed its wait")
}

/// Google's agent keeps its request open for more than a minute, at the start of a turn and
/// in the middle of one. It gets one answer, from the account the wait ended on, and the
/// run completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_waits_for_an_account_before_and_in_the_middle_of_a_turn() {
    let rig = Rig::new();
    let mut script: Vec<_> = (0..WAITS).map(|_| at_limit(5_000)).collect();
    script.push(account("own"));
    script.extend((0..WAITS).map(|_| at_limit(5_000)));
    script.push(offer("own"));
    let (module, routes) = routed(&rig, script).await;
    let binding = rig.binding();
    let began = std::time::Instant::now();
    let run = module
        .start_run(&binding, "waits", "ANTIGRAVITY_TOOL_THEN_QUOTA_ONCE")
        .await;
    let shown = waiting(&module, &binding, &run).await;
    assert_eq!(shown["awaits"]["reason"], "concurrency_full", "{shown}");
    assert!(shown["awaits"]["next_ms"].is_u64(), "{shown}");
    assert!(
        rig.requests().is_empty(),
        "a request went out without an account"
    );
    let status = settle(&module.runner, &binding, &run, 240).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(began.elapsed() >= Duration::from_secs(10 * WAITS as u64));
    let asks = routes.account_requests();
    assert_eq!(
        asks.len(),
        2 * WAITS + 2,
        "the agent gave up on a held request and sent another"
    );
    assert!(asks[WAITS + 1..]
        .iter()
        .all(|ask| ask["mode"] == "continue"));
    let planners = planners_from(&rig, 0);
    assert_eq!(planners.len(), 3, "{planners:#?}");
    assert_eq!(
        planners[1], planners[2],
        "the held request goes out as it was"
    );
    module.stop().await;
}

/// A person stops the run while its request waits for an account. The run ends at once,
/// nothing goes out, and routing isn't asked again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_stop_ends_the_wait_for_an_account_at_once() {
    // Long enough that a slow computer stops the run before the wait is over.
    const WAIT: Duration = Duration::from_secs(10);
    for middle in [false, true] {
        let rig = Rig::new();
        let mut script = vec![at_limit(WAIT.as_millis() as u64)];
        if middle {
            script.insert(0, account("own"));
        }
        let (module, routes) = routed(&rig, script).await;
        *routes.answer.lock().unwrap() = Err(json!({"code": "asked_after_the_stop"}));
        let binding = rig.binding();
        let run = module
            .start_run(&binding, "stopped", "ANTIGRAVITY_TOOL_THEN_QUOTA_ONCE")
            .await;
        waiting(&module, &binding, &run).await;
        let sent = rig.requests().len();
        let stopped = std::time::Instant::now();
        let reply = module
            .call(&binding, "run.cancel", json!({"run_id": run}))
            .await;
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(
            reply,
            "ack",
            "middle: {middle}, {status}, asked: {:?}",
            routes.account_requests()
        );
        assert_eq!(status["state"], "cancelled", "{status}");
        assert!(
            stopped.elapsed() < Duration::from_secs(3),
            "middle: {middle}"
        );
        tokio::time::sleep(WAIT + Duration::from_secs(1)).await;
        assert_eq!(rig.requests().len(), sent, "middle: {middle}");
        assert_eq!(
            routes.account_requests().len(),
            1 + usize::from(middle),
            "middle: {middle}"
        );
        module.stop().await;
    }
}
