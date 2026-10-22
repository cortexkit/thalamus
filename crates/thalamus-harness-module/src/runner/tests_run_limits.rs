//! The per-send run limits on OpenCode 1: `tools: []` only at admission, with or
//! without a plan,
//! `generation.max_output_tokens` frozen and carried to every model step, and
//! `stop_when.max_steps` ending the run `max_steps` at the step past its limit, with that
//! limit's tool calls sealed never-executed.
use super::*;

fn limited(prompt: &str, send_id: &str) -> Value {
    let mut params = send(prompt, send_id);
    params["tools"] = json!([]);
    params["generation"] = json!({"max_output_tokens": 300});
    params["stop_when"] = json!({"max_steps": 1});
    params
}

/// An OpenCode assistant row for one model step that answered `parent` with a tool call
/// the plugin blocked before execution, as OpenCode stores it.
fn blocked_step(id: &str, parent: &Value) -> String {
    json!({"info": {"id": id, "role": "assistant", "parentID": parent, "finish": "tool-calls", "time": {"created": 5, "completed": 6}},
        "parts": [{"id": format!("{id}-tool"), "type": "tool", "callID": "call_1", "tool": "bash",
            "state": {"status": "error", "input": {"command": "printf PROBE_TOOL"}, "error": "THALAMUS_TOOL_NOT_EXECUTED: max_steps", "time": {"start": 5, "end": 6}}}]})
    .to_string()
}

fn user_row(f: &Fixture) -> Value {
    f.host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone())
}

#[tokio::test]
async fn no_tools_is_honoured_at_admission_with_or_without_a_plan_and_refused_later() {
    let f = fixture();
    // A non-empty list is not a tool policy this runner honours.
    let mut params = send("hello", "listed");
    params["tools"] = json!([{"name": "read"}]);
    let refused = f.call(&owner(), "session.send", params).await.unwrap_err();
    assert_eq!(refused.detail, Some(json!({"field": "tools"})));
    assert_eq!(f.sessions_written(), 0);

    // `tools: []` beside a plan: the session is admitted with its plan, and its host is
    // launched with every tool denied, the plan's tools included (§9.3.1).
    let mut planned = binding_as("prefrontal-core");
    planned.identity = BindIdentity::new("/tmp/project", "opencode", "planned");
    let mut params = send("hello", "planned");
    params["plan"] = worker_plan();
    params["tools"] = json!([]);
    f.call(&planned, "session.send", params).await.unwrap();
    {
        let launches = f.host.launches.lock().unwrap();
        assert!(launches[0].no_tools);
        assert!(
            !launches[0].selections.is_empty(),
            "the plan was not applied beside tools: []"
        );
    }
    let id = f.host.only();
    f.host.answer(&id, "done", None);
    // The plan froze the session's tools: any later `tools` is refused, even `[]`.
    let written = f.sessions_written();
    for tools in [json!([]), json!([{"name": "read"}])] {
        let mut later = send("again", "planned-later");
        later["tools"] = tools;
        let refused = f.call(&planned, "session.send", later).await.unwrap_err();
        assert_eq!(refused.detail, Some(json!({"field": "tools"})));
    }
    assert_eq!(f.sessions_written(), written);

    // A plan-less admission with `tools: []` launches its host with every tool denied.
    f.call(&owner(), "session.send", limited("hello", "first"))
        .await
        .unwrap();
    assert!(f.host.launches.lock().unwrap()[1].no_tools);
    let id = f.host.only();
    f.host.answer(&id, "done", None);

    // Any later send naming `tools` is refused by name, even `[]`; without it, it lands.
    let written = f.sessions_written();
    let mut later = send("again", "later");
    later["tools"] = json!([]);
    let refused = f.call(&owner(), "session.send", later).await.unwrap_err();
    assert_eq!(refused.detail, Some(json!({"field": "tools"})));
    assert_eq!(f.sessions_written(), written);
    // The frozen cap may be repeated, not changed.
    let mut changed = send("again", "later");
    changed["generation"] = json!({"max_output_tokens": 301});
    let refused = f.call(&owner(), "session.send", changed).await.unwrap_err();
    assert_eq!(
        refused.detail,
        Some(json!({"field": "generation.max_output_tokens"}))
    );
    let mut repeated = send("again", "later");
    repeated["generation"] = json!({"max_output_tokens": 300});
    f.call(&owner(), "session.send", repeated).await.unwrap();
}

#[tokio::test]
async fn max_steps_ends_the_run_at_the_step_past_its_limit_with_the_calls_never_executed() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", limited("hello", "first"))
        .await
        .unwrap();
    let run_id = reply["run_id"].as_str().unwrap().to_owned();
    let session_ref = owner().session_ref().unwrap();
    // The first step is the run's last allowed one: it carries the cap and the flag that
    // blocks its tool calls.
    assert_eq!(
        f.runner.step_limits(&session_ref).await,
        Ok(crate::bridge::shim::StepLimits {
            max_output_tokens: Some(300),
            final_step: true
        })
    );
    // The model asked for a tool anyway; the plugin refused it before execution and
    // OpenCode moved on to a second step, which reaches the runner held.
    let parent = user_row(&f);
    f.host.push_raw(&blocked_step("msg_step1", &parent));
    assert_eq!(
        f.runner.step_limits(&session_ref).await,
        Err("max_steps"),
        "the step past the limit was not refused"
    );
    assert_eq!(
        f.host.session(|s| s.interrupts),
        1,
        "the host run was not aborted"
    );
    let status = f
        .call(&owner(), "run.status", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "max_steps", "{status}");
    let calls = f
        .call(&owner(), "run.tool_calls", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(calls["calls"][0]["outcome"], "not_executed", "{calls}");
    assert!(calls["calls"][0].get("dispatched_to").is_none(), "{calls}");
    // The aborted step OpenCode records afterwards never reopens or changes the run.
    assert_eq!(f.runner.step_limits(&session_ref).await, Err("max_steps"));
    let status = f
        .call(&owner(), "run.status", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "max_steps", "{status}");
}

#[tokio::test]
async fn a_run_inside_its_step_limit_keeps_going_and_one_that_answers_completes() {
    let f = fixture();
    let mut params = limited("hello", "first");
    params["stop_when"] = json!({"max_steps": 2});
    let reply = f.call(&owner(), "session.send", params).await.unwrap();
    let run_id = reply["run_id"].as_str().unwrap().to_owned();
    let session_ref = owner().session_ref().unwrap();
    let first = f.runner.step_limits(&session_ref).await.unwrap();
    assert!(
        !first.final_step,
        "the first of two steps blocked its tools"
    );
    // A first step that called a tool which ran: the second is the last allowed.
    let parent = user_row(&f);
    f.host.push_raw(
        &json!({"info": {"id": "msg_step1", "role": "assistant", "parentID": parent, "finish": "tool-calls", "time": {"created": 5, "completed": 6}},
            "parts": [{"id": "p1", "type": "tool", "callID": "call_1", "tool": "read", "state": {"status": "completed", "input": {}, "output": "ok", "time": {"start": 5, "end": 6}}}]})
        .to_string(),
    );
    assert!(f.runner.step_limits(&session_ref).await.unwrap().final_step);
    let status = f
        .call(&owner(), "run.status", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "active", "{status}");
    // The last step answers in full: the run completes, not `max_steps`.
    let id = f.host.only();
    f.host.answer(&id, "done", None);
    let status = settle(&f.runner, &owner(), &json!(run_id), 5).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(f.host.session(|s| s.interrupts), 0);
}

/// An OpenCode assistant row for one finished model step answering `parent`, with
/// OpenCode's recorded `finish` and the step's own parts.
fn step_row(id: &str, parent: &Value, finish: &str, parts: Value) -> String {
    json!({"info": {"id": id, "role": "assistant", "parentID": parent, "finish": finish, "time": {"created": 5, "completed": 6}},
        "parts": parts})
    .to_string()
}

/// §9.3.1: the step that reached the limit decides by its own tool calls, not by the
/// finish reason OpenCode copied from the provider. A provider can report `unknown` for
/// a step that only answered; that step is the run's answer, and the run completes.
#[tokio::test]
async fn a_last_step_reported_unknown_without_a_tool_call_completes_the_run_with_its_answer() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", limited("hello", "first"))
        .await
        .unwrap();
    let run_id = reply["run_id"].as_str().unwrap().to_owned();
    let session_ref = owner().session_ref().unwrap();
    assert!(f.runner.step_limits(&session_ref).await.unwrap().final_step);
    let parent = user_row(&f);
    f.host.push_raw(&step_row(
        "msg_step1",
        &parent,
        "unknown",
        json!([{"id": "p1", "type": "text", "text": "THE ANSWER"}]),
    ));
    // OpenCode loops after an `unknown` finish, so a second step reaches the runner. The
    // run has already completed at its limit, so that step is refused and never sent.
    assert_eq!(
        f.runner.step_limits(&session_ref).await,
        Err("max_steps"),
        "the step past the limit was not refused"
    );
    assert_eq!(f.host.session(|s| s.interrupts), 1);
    let result = f
        .call(&owner(), "run.result", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(result["final_message"]["text"], "THE ANSWER", "{result}");
    assert_eq!(result["final_message"]["mid"], "msg_step1", "{result}");
    assert!(result.get("error").is_none(), "{result}");
    // The refused step, which OpenCode records afterwards as aborted, neither reopens
    // the run nor replaces its answer.
    f.host.push_raw(
        &json!({"info": {"id": "msg_step2", "role": "assistant", "parentID": parent,
            "error": {"name": "MessageAbortedError", "data": {"message": "aborted"}},
            "time": {"created": 7, "completed": 8}}, "parts": []})
        .to_string(),
    );
    assert_eq!(f.runner.step_limits(&session_ref).await, Err("max_steps"));
    let result = f
        .call(&owner(), "run.result", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(result["final_message"]["text"], "THE ANSWER", "{result}");
}

/// The other way round: a provider can report `stop` for a step that called a tool, and
/// OpenCode would run that tool and take another step. At the limit that step ends the
/// run `max_steps`, whatever its finish says.
#[tokio::test]
async fn a_last_step_reported_stop_with_a_tool_call_ends_the_run_max_steps() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", limited("hello", "first"))
        .await
        .unwrap();
    let run_id = reply["run_id"].as_str().unwrap().to_owned();
    let session_ref = owner().session_ref().unwrap();
    assert!(f.runner.step_limits(&session_ref).await.unwrap().final_step);
    let parent = user_row(&f);
    f.host.push_raw(&step_row(
        "msg_step1",
        &parent,
        "stop",
        json!([
            {"id": "p1", "type": "text", "text": "calling a tool"},
            {"id": "p2", "type": "tool", "callID": "call_1", "tool": "bash",
                "state": {"status": "error", "input": {"command": "true"}, "error": "THALAMUS_TOOL_NOT_EXECUTED: max_steps", "time": {"start": 5, "end": 6}}}
        ]),
    ));
    assert_eq!(f.runner.step_limits(&session_ref).await, Err("max_steps"));
    let result = f
        .call(&owner(), "run.result", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(result["state"], "max_steps", "{result}");
    assert!(result.get("final_message").is_none(), "{result}");
}

/// A tool the provider ran itself (`metadata.providerExecuted`) needs no further step,
/// so OpenCode does not loop for it; a last step whose only tool is such a call answered
/// in full and completes the run.
#[tokio::test]
async fn a_last_step_whose_only_tool_ran_at_the_provider_completes_the_run() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", limited("hello", "first"))
        .await
        .unwrap();
    let run_id = reply["run_id"].as_str().unwrap().to_owned();
    let session_ref = owner().session_ref().unwrap();
    f.runner.step_limits(&session_ref).await.unwrap();
    let parent = user_row(&f);
    f.host.push_raw(&step_row(
        "msg_step1",
        &parent,
        "unknown",
        json!([
            {"id": "p1", "type": "tool", "callID": "srv_1", "tool": "web_search", "metadata": {"providerExecuted": true},
                "state": {"status": "completed", "input": {}, "output": "found", "time": {"start": 5, "end": 6}}},
            {"id": "p2", "type": "text", "text": "searched"}
        ]),
    ));
    assert_eq!(f.runner.step_limits(&session_ref).await, Err("max_steps"));
    let result = f
        .call(&owner(), "run.result", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(result["final_message"]["text"], "searched", "{result}");
}

#[tokio::test]
async fn a_limit_the_host_cannot_enforce_is_refused_by_name_and_never_run() {
    let f = fixture();
    *f.host.run_limits.lock().unwrap() = crate::runner::host::RunLimitSupport {
        no_tools: true,
        max_output_tokens: false,
        max_steps: false,
    };
    for (member, value, field) in [
        ("stop_when", json!({"max_steps": 1}), "stop_when.max_steps"),
        (
            "generation",
            json!({"max_output_tokens": 300}),
            "generation.max_output_tokens",
        ),
    ] {
        let mut params = send("hello", "first");
        params[member] = value;
        let refused = f.call(&owner(), "session.send", params).await.unwrap_err();
        assert_eq!(refused.code, errors::INVALID_PARAMS);
        assert_eq!(refused.detail, Some(json!({"field": field})));
    }
    assert_eq!(f.sessions_written(), 0);
    assert!(f.host.launches.lock().unwrap().is_empty());
    *f.host.run_limits.lock().unwrap() = Default::default();
    let mut params = send("hello", "first");
    params["tools"] = json!([]);
    let refused = f.call(&owner(), "session.send", params).await.unwrap_err();
    assert_eq!(refused.detail, Some(json!({"field": "tools"})));
    assert_eq!(f.sessions_written(), 0);
}

#[tokio::test]
async fn a_session_that_froze_limits_runs_nothing_once_they_cannot_be_enforced() {
    let f = fixture();
    let mut params = send("hello", "first");
    params["stop_when"] = json!({"max_steps": 1});
    f.call(&owner(), "session.send", params).await.unwrap();
    let id = f.host.only();
    f.host.answer(&id, "done", None);
    // The module restarted without the step hook: a later send that names no limit
    // still carries the frozen one, and is refused naming it.
    *f.host.run_limits.lock().unwrap() = Default::default();
    let written = f.sessions_written();
    let refused = f
        .call(&owner(), "session.send", send("again", "later"))
        .await
        .unwrap_err();
    assert_eq!(
        refused.detail,
        Some(json!({"field": "stop_when.max_steps"}))
    );
    assert_eq!(f.sessions_written(), written);
    assert_eq!(f.host.session(|s| s.model_requests), 1);
}

#[tokio::test]
async fn describe_declares_each_run_limit_group_only_while_the_host_enforces_it() {
    let f = fixture();
    let groups = |value: &Value| -> Vec<String> {
        cortexkit_role_llm_runner::describe::check_describe(value)
            .expect("describe fails the consumer check");
        let decoded: cortexkit_role_llm_runner::describe::RoleDescribe =
            serde_json::from_value(value.clone()).unwrap();
        [
            cortexkit_role_llm_runner::capabilities::MAX_STEPS,
            cortexkit_role_llm_runner::capabilities::MAX_OUTPUT_TOKENS,
            cortexkit_role_llm_runner::capabilities::NO_TOOLS,
        ]
        .into_iter()
        .filter(|g| decoded.declares(g))
        .map(str::to_owned)
        .collect()
    };
    let described = f.call(&owner(), "role.describe", json!({})).await.unwrap();
    assert_eq!(
        groups(&described),
        ["max_steps", "max_output_tokens", "no_tools"]
    );
    // The step hook is gone: only `tools: []`, which the adapter applies at creation.
    *f.host.run_limits.lock().unwrap() = crate::runner::host::RunLimitSupport {
        no_tools: true,
        max_output_tokens: false,
        max_steps: false,
    };
    let described = f.call(&owner(), "role.describe", json!({})).await.unwrap();
    assert_eq!(groups(&described), ["no_tools"]);
    *f.host.run_limits.lock().unwrap() = Default::default();
    let described = f.call(&owner(), "role.describe", json!({})).await.unwrap();
    assert!(groups(&described).is_empty());
}
