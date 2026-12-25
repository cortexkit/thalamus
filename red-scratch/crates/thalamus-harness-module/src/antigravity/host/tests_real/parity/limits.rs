//! How a run's calls, its end and its account's limits are told.
use super::*;

async fn calls(module: &Module, binding: &Binding, run: &Value) -> Vec<Value> {
    let page = module
        .call(binding, "run.tool_calls", json!({"run_id": run}))
        .await;
    assert!(page.get("next").is_none_or(Value::is_null), "{page}");
    page["calls"].as_array().unwrap().clone()
}

/// A chat of at most two model steps per run. The second step asks for a tool again: the
/// call never reaches its tool, no third request goes out, and the run ends `max_steps`.
/// Each of its calls is listed with what became of it, also while the first one still runs.
/// The chat goes on afterwards, and a run whose last allowed step answers is `completed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_run_ends_at_its_last_allowed_step() {
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    let module = rig.start().await;
    let owner = rig.binding();
    let run = module
        .start_run_with(
            &owner,
            json!({"send_id": "rounds", "prompt": "ANTIGRAVITY_ROUNDS please", "plan": plan(),
                "model": {"provider": "google", "model": AGENT_MODEL},
                "stop_when": {"max_steps": 2}}),
        )
        .await;
    let mut subscription = module
        .runner
        .subscribe(&owner, &json!({"from": "start"}))
        .await
        .unwrap();
    called(&rig, 1).await;
    let open = until("the running call is listed", async || {
        calls(&module, &owner, &run).await.pop()
    })
    .await;
    assert_eq!(open["outcome"], "indeterminate", "{open}");
    assert_eq!(open["name"], "echo", "{open}");
    assert!(open.get("result_ordinal").is_none(), "{open}");
    tools.add_permits(8);
    let status = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(status["state"], "max_steps", "{status}");
    assert_eq!(status["finish"], "tool_calls", "{status}");
    assert_eq!(planners_from(&rig, 0).len(), 2);
    assert_eq!(
        echo_calls(&rig),
        1,
        "a call past the limit reached its tool"
    );
    let listed = calls(&module, &owner, &run).await;
    let told: Vec<_> = listed
        .iter()
        .map(|call| {
            (
                call["outcome"].as_str().unwrap(),
                call["args"]["text"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        told,
        [("succeeded", "round 1"), ("not_executed", "round 2")]
    );
    assert_eq!(listed[0]["dispatched_to"], "prefrontal-core", "{listed:?}");
    assert!(listed[1].get("dispatched_to").is_none(), "{listed:?}");
    // Each call has the key its message shows, and its result is the entry it names.
    let read = module
        .call(
            &owner,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
    let rows = read["messages"].as_array().unwrap();
    let at = |ordinal: &Value| {
        rows.iter()
            .find(|row| row["ordinal"] == *ordinal)
            .unwrap_or_else(|| panic!("no entry {ordinal}: {rows:#?}"))
    };
    for call in &listed {
        assert!(
            at(&call["ordinal"])
                .to_string()
                .contains(call["call_key"].as_str().unwrap()),
            "{call}"
        );
        assert_eq!(
            at(&call["result_ordinal"])["message"]["toolCallId"],
            call["tool_call_id"],
            "{call}"
        );
    }
    let mut frames = Vec::new();
    until("the run's end is told", async || {
        frames.extend(module.runner.poll_later(&mut subscription).await.unwrap());
        frames
            .iter()
            .any(|frame| frame["event"]["type"] == "run_finished")
            .then_some(())
    })
    .await;
    let events: Vec<_> = frames
        .iter()
        .filter_map(|frame| match frame["event"]["type"].as_str()? {
            "tool_finished" => frame["event"]["outcome"].as_str(),
            "run_finished" => frame["event"]["reason"].as_str(),
            _ => None,
        })
        .collect();
    assert_eq!(events, ["ok", "denied", "max_steps"], "{frames:#?}");

    // The next run has two steps of its own and needs both.
    let next = go_on(&module, &owner, "next", PROMPT).await;
    let status = settle(&module.runner, &owner, &next, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(status["finish"], "stop", "{status}");
    assert_eq!(planners_from(&rig, 0).len(), 4);
    module.stop().await;
}

/// A run says why its last answer ended: cut at Google's output limit, or done. The reason
/// stays with the run after a module restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_run_says_why_its_answer_ended() {
    let rig = Rig::new();
    let mut module = rig.start().await;
    let owner = rig.binding();
    let mut runs = Vec::new();
    for (id, prompt, finish) in [
        ("cut", "ANTIGRAVITY_CUT_ANSWER please", "length"),
        ("whole", "ANTIGRAVITY_WHOLE please", "stop"),
    ] {
        let run = module.start_run(&owner, id, prompt).await;
        let status = settle(&module.runner, &owner, &run, 45).await;
        assert_eq!(status["state"], "completed", "{id}: {status}");
        runs.push((run, status["state"].clone(), finish));
    }
    for restarted in [false, true] {
        if restarted {
            module.stop().await;
            module = rig.start().await;
            module.runner.background_recovery().await;
            let after = module.start_run(&owner, "after", "ANTIGRAVITY_AFTER").await;
            settle(&module.runner, &owner, &after, 45).await;
        }
        for (run, state, finish) in &runs {
            for method in ["run.status", "run.result"] {
                let answer = module.call(&owner, method, json!({"run_id": run})).await;
                assert_eq!(answer["state"], *state, "{method}: {answer}");
                assert_eq!(
                    answer["finish"], *finish,
                    "{method}, restarted {restarted}: {answer}"
                );
            }
        }
    }
    module.stop().await;
}

/// Google limits an account's rate without naming a time. The runner itself tells routing
/// to leave the account alone until the gateway asks again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_the_runner_reports_its_accounts_limits() {
    use cortexkit_role_routing::capabilities::OBSERVE_BACKOFF;
    let rig = Rig::new();
    let vault = FakeResolver::new(
        (0..12).map(|_| credential(37, Some("fixture-project"), "stand-in-token")),
    );
    let module = rig.start_with_vault(Some(vault)).await;
    let routes = crate::routing::tests::Fake::new();
    *routes.answer.lock().unwrap() = Ok(json!({"account": {
        "account_id": "fixture-account", "credential_id": "fixture-credential"
    }}));
    *routes.capabilities.lock().unwrap() = Some([OBSERVE_BACKOFF.to_owned()].into());
    module
        .runner
        .set_routing(crate::routing::Relay::new(routes.clone()));
    let owner = rig.binding();
    let run = module
        .start_run(&owner, "limited", "ANTIGRAVITY_RATE_LIMITED please")
        .await;
    let status = settle(&module.runner, &owner, &run, 90).await;
    assert_eq!(status["state"], "completed", "{status}");
    let seen = |kind: &str| -> Vec<Value> {
        routes
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|(_, _, call)| call.clone())
            .filter(|call| call.to_string().contains(&format!("\"{kind}\"")))
            .collect()
    };
    let backoffs = until("three backoffs are reported", async || {
        let seen = seen("transient_backoff");
        (seen.len() >= 3).then_some(seen)
    })
    .await;
    let until_ms: Vec<u64> = backoffs
        .iter()
        .map(|call| {
            let text = call.to_string();
            let (_, rest) = text.split_once("\"retry_at_ms\":").unwrap();
            rest.split(|c: char| !c.is_ascii_digit())
                .next()
                .unwrap()
                .parse()
                .unwrap()
        })
        .collect();
    // The gateway asks again after two, four and eight seconds, and routing hears each time
    // when that will be.
    assert!(
        (3_900..7_000).contains(&(until_ms[1] - until_ms[0])),
        "{until_ms:?}"
    );
    assert!(until_ms[2] - until_ms[1] >= 7_900, "{until_ms:?}");
    let quota = module
        .start_run(&owner, "quota", "ANTIGRAVITY_QUOTA_EXHAUSTED")
        .await;
    settle(&module.runner, &owner, &quota, 45).await;
    until("the exhausted account is reported", async || {
        (!seen("account_limit_exhausted").is_empty()).then_some(())
    })
    .await;
    module.stop().await;
}
