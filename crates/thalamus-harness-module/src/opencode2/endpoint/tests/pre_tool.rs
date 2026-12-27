//! What the OpenCode 2 plugin is told of a plan's checks of a tool call: how long it may wait
//! for the tool, and to ask again while the checks are out.
use super::*;
use crate::runner::test_providers::{attach_to_runner, Mc};

/// A session with a running turn, whose plan names a guard of every tool call when `checked`.
async fn guarded(checked: bool) -> (Fixture, Arc<Mc>) {
    guarded_tool(checked, "bash").await
}

async fn guarded_tool(checked: bool, name: &str) -> (Fixture, Arc<Mc>) {
    let f = fixture();
    let mc = Arc::new(Mc::default());
    let mut guard = json!({"hook": "pre_tool", "phase": "validate", "ops": [],
        "on_unavailable": "refuse", "budget_ms": 20_000});
    if name != "bash" {
        guard["tools"] = json!([name]);
        f.host
            .serves_admitted
            .store(true, std::sync::atomic::Ordering::SeqCst);
        f.provider
            .tool_reply_max_ms
            .lock()
            .unwrap()
            .insert(("aft".into(), name.into()), 5_000);
    }
    *mc.declaration.lock().unwrap() = Some(json!({"subscriptions": [guard]}));
    *mc.hook_answer.lock().unwrap() = Some(json!({"answer": "pass"}));
    attach_to_runner(&f.runner, &f.store, &mc);
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), name.into()),
        json!({"content":[{"type":"text","text":"RAN"}]}),
    );
    let mut plan = crate::pi_head::open::tests::head_plan(false, false, false);
    if name != "bash" {
        f.provider.probe_tools(&mut plan, "aft", &[name]);
    }
    if checked {
        plan["step_transform_items"] = json!([{"provider": "rules", "params": {},
            "subscriptions": [guard]}]);
    }
    let send = json!({"prompt":"hello", "send_id":"guarded",
        "model":{"provider":"anthropic","model":"claude-opus-5"}, "plan":plan});
    f.call(&owner(), "session.send", send).await.unwrap();
    let reference = owner().session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    (f, mc)
}

async fn surface(f: &Fixture) -> Value {
    let reference = owner().session_ref().unwrap();
    // The stand-in host's sessions keep no tool definitions of their own.
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    let tool = |name: &str, reply: Value| {
        json!({"name": name, "schema_digest": "d", "schema_epoch": 1,
            "input_schema": {"type": "object"}, "reply": reply})
    };
    session.frozen.make_mut().insert(
        crate::runner::HOST_TOOLS.into(),
        json!([
            tool("bash", json!({"max_ms": 5_000})),
            tool("read", Value::Null)
        ]),
    );
    let write = |tx: &mut crate::runner::store::Tx<'_>| tx.put_session(&session, 1_000_000);
    f.runner.store.write(&reference, write).unwrap();
    request_surface(f).await
}

async fn request_surface(f: &Fixture) -> Value {
    let endpoint = endpoint_for(f);
    let request = json!({"session_id":f.host.only(),"request_id":uuid::Uuid::new_v4(),
        "step":true,"provider":"anthropic","model":"claude-opus-5"});
    let (status, answer) = endpoint.exchange(endpoint.token(), SURFACE, request).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert!(answer.get("refused").is_none(), "{answer}");
    answer
}

#[tokio::test]
async fn opencode2_tool_alias_runs_under_the_plan_name() {
    let name = "probe.search_code";
    let alias = "probe_search_code_HuyCFG";
    let (f, mc) = guarded_tool(true, name).await;
    let tools = request_surface(&f).await;
    let offered = tools["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == alias)
        .unwrap_or_else(|| panic!("the alias is missing: {tools}"));
    assert_eq!(offered["reply"]["max_ms"], 25_000);

    let endpoint = endpoint_for(&f);
    let call = json!({"session_id":f.host.only(),"request_id":uuid::Uuid::new_v4(),
        "call_id":"dotted","call_key":"message/dotted","tool":alias,"args":{}});
    let (status, answer) = endpoint
        .exchange(endpoint.token(), TOOLS_EXECUTE, call)
        .await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(mc.calls_to("transform.hook").len(), 1);
    assert!(f
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == name));
    let record = f
        .runner
        .tool_call_record(&owner().session_ref().unwrap(), "message/dotted")
        .unwrap()
        .unwrap();
    assert_eq!(record.tool, name);
}

/// The plugin ends a call at the tool's own limit, counted from its first request, so the
/// limit it gets has room for the checks. The tools are the same ones: their digest, by which
/// the module tells whether the plugin's kept request still fits, doesn't move.
#[tokio::test]
async fn the_plugin_waits_longer_for_a_checked_tool_and_keeps_its_tools() {
    let (plain, _) = guarded(false).await;
    let (checked, _) = guarded(true).await;
    let (plain, mut checked) = (surface(&plain).await, surface(&checked).await);
    assert_eq!(checked["tools_digest"], plain["tools_digest"]);
    assert!(checked.get("pre_tool_wait_ms").is_none(), "{checked}");
    assert_eq!(checked["tools"][0]["name"], "bash", "{checked}");
    let limit = &mut checked["tools"][0]["reply"]["max_ms"];
    assert_eq!(*limit, 25_000);
    *limit = json!(5_000);
    assert_eq!(checked["tools"].to_string(), plain["tools"].to_string());
}

/// While the checks are out nothing of the call is stored, so the plugin asks for the call
/// again with its arguments. It gets the answer as soon as there is one.
#[tokio::test]
async fn a_request_that_outlasts_its_slice_is_asked_again_and_joins_the_checks() {
    crate::head_tools::set_thread_wait_slice_for_test(std::time::Duration::from_millis(200));
    let (f, mc) = guarded(true).await;
    let endpoint = endpoint_for(&f);
    let (entered, arrived) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    *mc.hook_gate.lock().unwrap() = Some((entered, released));
    let call = json!({"session_id":f.host.only(), "request_id":uuid::Uuid::new_v4(),
        "call_id":"guarded", "call_key":"message/guarded", "tool":"bash",
        "args":{"command":"true"}});
    let ask = || endpoint.exchange(endpoint.token(), TOOLS_EXECUTE, call.clone());
    let (status, answer) = ask().await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
    assert_eq!(answer, json!({"error":"recovering"}));
    arrived.await.unwrap();
    release.send(()).unwrap();
    let (status, answer) = ask().await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(mc.calls_to("transform.hook").len(), 1);
}
