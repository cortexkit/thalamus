//! Another model in the middle of a turn, with the real Claude Code: its next request, the
//! way back when the picked model refuses, and another effort alone.
use super::*;

const FIRST: (&str, &str) = ("claude-haiku-5-5", "high");
const PICKED: (&str, &str) = ("claude-opus-4-5", "low");

fn on(model: (&str, &str)) -> Value {
    let mut plan = plan();
    plan["model"] = json!({"provider": "anthropic", "model": model.0, "variant": model.1});
    plan
}

/// Start a turn of `replies`, pick `next` while the first of them is streaming, and answer
/// how the turn ended.
async fn change_in_a_turn(
    name: &str,
    next: (&str, &str),
    replies: Vec<crate::claude_code::gateway::tests::Reply>,
) -> (Rig, super::super::Binding, Value, Routed) {
    let rig = Rig::start(name).await;
    rig.runner.set_mid_run_model(true);
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding(name);
    let reference = binding.session_ref().unwrap();
    *routed.upstream.pace.lock().unwrap() = Some(std::time::Duration::from_millis(300));
    routed.answer(replies);
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "work in steps", "send_id": "turn", "plan": on(FIRST)}),
        )
        .await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    while routed.upstream.received.lock().unwrap().is_empty() {
        assert!(tokio::time::Instant::now() < deadline, "no first request");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let picked = json!({"provider": "anthropic", "model": next.0, "variant": next.1});
    let mut samples =
        crate::runner::model_change_samples::Samples::begin(&rig.runner, &binding).await;
    let costs = rig
        .call(
            &binding,
            "session.model_change_costs",
            json!({"model": picked}),
        )
        .await;
    let accepted = rig
        .call(
            &binding,
            "session.refresh",
            json!({"generation": 1, "plan": on(next), "policy": "on_history_rebuild",
                "model_from": "next_step", "model_basis": costs["basis"]}),
        )
        .await;
    while !rig
        .runner
        .run_models(&reference)
        .unwrap()
        .is_some_and(|models| models.offered.is_some())
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "never offered: {costs} {accepted}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    if let Some(samples) = &mut samples {
        samples.waiting(&rig.runner, &costs, &run).await;
    }
    *routed.upstream.pace.lock().unwrap() = None;
    let status = super::super::tests::settle(&rig.runner, &binding, &run, 90).await;
    if let Some(samples) = samples {
        samples.ended(&rig.runner, &run).await;
    }
    (rig, binding, status, routed)
}

/// What each main request asked for: the model, the effort and the effort settings among its
/// messages.
fn asked(routed: &Routed) -> Vec<Value> {
    routed
        .upstream
        .received
        .lock()
        .unwrap()
        .iter()
        .filter_map(|got| serde_json::from_slice::<Value>(&got.body).ok())
        .filter(|body| {
            body["tools"]
                .as_array()
                .is_some_and(|tools| !tools.is_empty())
        })
        .map(|body| {
            let settings: Vec<_> = body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .enumerate()
                .filter(|(_, message)| message["role"] == "system")
                .map(|(at, message)| json!([at, message["output_config"]["effort"]]))
                .collect();
            json!({"model": body["model"], "effort": body["output_config"]["effort"],
                "max_tokens": body["max_tokens"], "thinking": body["thinking"],
                "messages": body["messages"].as_array().unwrap().len(), "settings": settings})
        })
        .collect()
}

fn models(asked: &[Value]) -> Vec<(&str, &str)> {
    asked
        .iter()
        .map(|one| {
            (
                one["model"].as_str().unwrap(),
                one["effort"].as_str().unwrap_or("none"),
            )
        })
        .collect()
}

fn call(id: &str, tool: &str) -> crate::claude_code::gateway::tests::Reply {
    calls_reply(id, &[(tool, json!({"text": tool}))])
}

/// Claude Code records the model in the provider's answer. The stand-in otherwise
/// names the original model even when the request went to the new one.
fn picked(
    mut reply: crate::claude_code::gateway::tests::Reply,
) -> crate::claude_code::gateway::tests::Reply {
    let body = String::from_utf8(reply.body).unwrap();
    assert!(body.contains(FIRST.0));
    reply.body = body.replace(FIRST.0, PICKED.0).into_bytes();
    reply
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_switches_before_the_first_request_can_go_out() {
    let rig = Rig::start("cc-wait-change").await;
    rig.runner.set_mid_run_model(true);
    rig.runner.set_plan_pauses(true);
    let routed = rig.route_through_gateway().await;
    let mut binding = rig.binding("cc-wait-change");
    binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    let account = routed.fake.answer.lock().unwrap().clone();
    *routed.fake.answer.lock().unwrap() = Err(json!({"code":"account_pool_exhausted",
        "message":"every scripted account is used up", "detail":{"retry_after_s":300}}));
    let run = rig
        .start_run(
            &binding,
            json!({"send_id":"waiting", "prompt":"Answer once.", "plan":on(FIRST)}),
        )
        .await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(40);
    loop {
        let status = rig
            .call(&binding, "run.status", json!({"run_id":run}))
            .await;
        if status["state"] == "paused" {
            assert_eq!(status["reason"], "account_limit", "{status}");
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{status}");
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(asked(&routed).is_empty());
    *routed.fake.answer.lock().unwrap() = account;
    routed.answer([picked(named_reply("msg_after_wait", "Done."))]);
    let costs = rig
        .call(
            &binding,
            "session.model_change_costs",
            json!({"model":on(PICKED)["model"]}),
        )
        .await;
    rig.call(
        &binding,
        "session.refresh",
        json!({"generation":1, "plan":on(PICKED),
        "policy":"on_history_rebuild", "model_from":"next_step", "model_basis":costs["basis"]}),
    )
    .await;
    let status = settle(&rig.runner, &binding, &run, 40).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(models(&asked(&routed)), [PICKED]);
    let events = model_events(&rig, &binding);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["type"], "model_changed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_takes_a_picked_model_at_its_next_request() {
    let replies = vec![
        call("msg_one", "toolu_one"),
        picked(call("msg_two", "toolu_two")),
        picked(named_reply("msg_done", "Done.")),
    ];
    let (rig, binding, status, routed) =
        change_in_a_turn("claude-code-model-change", PICKED, replies).await;
    let asked = asked(&routed);
    eprintln!("MODEL_CHANGE {}", serde_json::to_string(&asked).unwrap());
    assert_eq!(status["state"], "completed", "{status} {asked:?}");
    assert_eq!(models(&asked), [FIRST, PICKED, PICKED]);
    let history = rig
        .call(
            &binding,
            "session.history",
            json!({"form":"display", "limit":50}),
        )
        .await;
    let written: Vec<_> = history["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["row"]["role"] == "assistant")
        .map(|message| message["row"]["model"].as_str().unwrap())
        .collect();
    assert_eq!(written, [FIRST.0, PICKED.0, PICKED.0]);
    let events = model_events(&rig, &binding);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["type"], "model_changed");
    // The next turn stays on it.
    let read = rig.call(&binding, "session.head", json!({})).await;
    assert!(read.to_string().contains(PICKED.0), "{read}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_goes_on_with_the_earlier_model_when_the_picked_one_refuses() {
    let replies = vec![
        call("msg_one", "toolu_one"),
        super::account_wait::usage_limit(),
        call("msg_two", "toolu_two"),
        named_reply("msg_done", "Done."),
    ];
    let (rig, binding, status, routed) =
        change_in_a_turn("claude-code-model-back", PICKED, replies).await;
    let asked = asked(&routed);
    eprintln!("MODEL_CHANGE {}", serde_json::to_string(&asked).unwrap());
    assert_eq!(status["state"], "completed", "{status} {asked:?}");
    assert_eq!(models(&asked), [FIRST, PICKED, FIRST, FIRST]);
    for shape in ["max_tokens", "thinking"] {
        assert_eq!(asked[2][shape], asked[0][shape], "{shape}: {asked:?}");
    }
    let events = model_events(&rig, &binding);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["type"], "model_change_failed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_takes_another_effort_at_its_next_request() {
    let next = (FIRST.0, "low");
    let replies = vec![
        call("msg_one", "toolu_one"),
        call("msg_two", "toolu_two"),
        named_reply("msg_done", "Done."),
    ];
    let (rig, binding, status, routed) =
        change_in_a_turn("claude-code-effort-change", next, replies).await;
    assert_eq!(status["state"], "completed", "{status}");
    // Two more turns, the first back at the effort that Claude Code itself stated last.
    for effort in ["high", "low"] {
        let name = format!("back-{effort}");
        routed.answer([
            call(&format!("msg_{name}"), &format!("toolu_{name}")),
            named_reply(&format!("msg_{name}_done"), "Again."),
        ]);
        let model = json!({"provider": "anthropic", "model": FIRST.0, "variant": effort});
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "go on", "send_id": name, "model": model}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let asked = asked(&routed);
    eprintln!("MODEL_CHANGE {}", serde_json::to_string(&asked).unwrap());
    let settings: Vec<String> = asked
        .iter()
        .map(|one| one["settings"].to_string())
        .collect();
    assert_eq!(
        settings,
        [
            // The turn: at the third request, the second one's change still stands there.
            r#"[[1,"high"]]"#,
            r#"[[1,"high"],[4,"low"]]"#,
            r#"[[1,"high"],[4,"low"]]"#,
            r#"[[1,"high"],[4,"low"],[9,"high"]]"#,
            r#"[[1,"high"],[4,"low"],[9,"high"]]"#,
            r#"[[1,"high"],[4,"low"],[9,"high"],[14,"low"]]"#,
            r#"[[1,"high"],[4,"low"],[9,"high"],[14,"low"]]"#,
        ],
        "{asked:?}"
    );
}

fn model_events(rig: &Rig, binding: &super::super::Binding) -> Vec<Value> {
    rig.runner
        .store
        .events_after(&binding.session_ref().unwrap(), None, 1_000)
        .unwrap()
        .into_iter()
        .map(|(_, event)| event["event"].clone())
        .filter(|event| {
            event["type"]
                .as_str()
                .is_some_and(|kind| kind.starts_with("model_change"))
        })
        .collect()
}
