//! `run_usage` (per-run token usage from OpenCode's assistant rows) and the
//! `run.tool_calls` fields filled from what the runner knows: `dispatched_to` from the
//! session's native-tool registrations, and `indeterminate` for a call the host is
//! still running.
use super::*;
use cortexkit_role_llm_runner::run::RunUsage;

/// The run started by the session's first send, with its user row's host id.
async fn first_run(f: &Fixture, plan: bool) -> (String, Value) {
    let mut params = send("hello", "first");
    if plan {
        params["plan"] = worker_plan();
    }
    let reply = f.call(&owner(), "session.send", params).await.unwrap();
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    (reply["run_id"].as_str().unwrap().to_owned(), parent)
}

/// One OpenCode assistant row: a model step of `provider`/`model` (and `variant`,
/// when given) whose stored usage is `tokens`, answering `parent`.
fn step(
    id: &str,
    parent: &Value,
    model: (&str, &str, Option<&str>),
    tokens: Value,
    finish: &str,
) -> String {
    let mut info = json!({"id": id, "role": "assistant", "parentID": parent, "providerID": model.0, "modelID": model.1, "finish": finish, "time": {"created": 5, "completed": 6}, "tokens": tokens});
    if let Some(variant) = model.2 {
        info["variant"] = json!(variant);
    }
    json!({"info": info, "parts": [{"id": format!("{id}-text"), "type": "text", "text": "ok"}]})
        .to_string()
}

/// OpenCode's stored counts: `tokens.input` already excludes cache reads and writes,
/// and `tokens.output` excludes reasoning.
fn tokens(input: u64, output: u64, reasoning: u64, read: u64, write: u64) -> Value {
    json!({"total": input + output + reasoning + read + write, "input": input, "output": output, "reasoning": reasoning, "cache": {"read": read, "write": write}})
}

/// What OpenCode stores for a step whose provider reported nothing, and for an
/// aborted or failed step: every count `0`.
fn zero() -> Value {
    json!({"input": 0, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}})
}

fn idle(f: &Fixture) {
    let id = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&id).unwrap().busy = false;
}

/// The run's `usage` on `run.result`, checked equal to `run.status`'s and consistent.
async fn usage(f: &Fixture, run_id: &str) -> Value {
    let result = f
        .call(&owner(), "run.result", json!({"run_id": run_id}))
        .await
        .unwrap();
    let status = f
        .call(&owner(), "run.status", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(
        status["usage"], result["usage"],
        "run.status and run.result differ"
    );
    let decoded: RunUsage = serde_json::from_value(result["usage"].clone()).unwrap();
    assert!(
        decoded.consistent(),
        "inconsistent usage {}",
        result["usage"]
    );
    result["usage"].clone()
}

#[tokio::test]
async fn a_cache_heavy_step_reports_uncached_input_and_both_cache_counts() {
    let f = fixture();
    let (run, parent) = first_run(&f, false).await;
    f.host.push_raw(&step(
        "a1",
        &parent,
        ("anthropic", "claude-opus-5", None),
        tokens(12, 300, 0, 48_000, 2_000),
        "stop",
    ));
    idle(&f);
    assert_eq!(
        usage(&f, &run).await,
        json!({"steps": 1, "unreported_steps": 0, "input_tokens": 12, "cached_input_tokens": 48_000, "cache_write_tokens": 2_000, "output_tokens": 300,
               "by_model": [{"provider": "anthropic", "model": "claude-opus-5", "steps": 1, "unreported_steps": 0, "input_tokens": 12, "cached_input_tokens": 48_000, "cache_write_tokens": 2_000, "output_tokens": 300}]}),
        "reasoning was never reported, so it is absent rather than 0"
    );
}

#[tokio::test]
async fn an_all_zero_step_counts_as_unreported_and_adds_to_no_total() {
    let f = fixture();
    let (run, parent) = first_run(&f, false).await;
    let model = ("anthropic", "claude-opus-5", None);
    f.host
        .push_raw(&step("a1", &parent, model, zero(), "tool-calls"));
    // Reasoning is reported here; the output total is the provider's own count,
    // reasoning included, which OpenCode stored split.
    f.host
        .push_raw(&step("a2", &parent, model, tokens(7, 9, 4, 0, 0), "stop"));
    idle(&f);
    assert_eq!(
        usage(&f, &run).await,
        json!({"steps": 2, "unreported_steps": 1, "input_tokens": 7, "output_tokens": 13, "reasoning_tokens": 4,
               "by_model": [{"provider": "anthropic", "model": "claude-opus-5", "steps": 2, "unreported_steps": 1, "input_tokens": 7, "output_tokens": 13, "reasoning_tokens": 4}]}),
        "the zero step and the zero cache counts must not read as reported zeros"
    );
}

#[tokio::test]
async fn two_models_in_one_run_split_in_by_model_in_order_of_first_use() {
    let f = fixture();
    let (run, parent) = first_run(&f, false).await;
    let opus = ("anthropic", "claude-opus-5", None);
    let gpt = ("openai", "gpt-5", Some("high"));
    f.host.push_raw(&step(
        "a1",
        &parent,
        opus,
        tokens(10, 20, 0, 100, 5),
        "tool-calls",
    ));
    f.host.push_raw(&step(
        "a2",
        &parent,
        gpt,
        tokens(30, 40, 6, 200, 0),
        "tool-calls",
    ));
    f.host
        .push_raw(&step("a3", &parent, opus, tokens(1, 2, 0, 300, 7), "stop"));
    idle(&f);
    assert_eq!(
        usage(&f, &run).await,
        json!({"steps": 3, "unreported_steps": 0, "input_tokens": 41, "cached_input_tokens": 600, "cache_write_tokens": 12, "output_tokens": 68, "reasoning_tokens": 6,
        "by_model": [
            {"provider": "anthropic", "model": "claude-opus-5", "steps": 2, "unreported_steps": 0, "input_tokens": 11, "cached_input_tokens": 400, "cache_write_tokens": 12, "output_tokens": 22},
            {"provider": "openai", "model": "gpt-5", "variant": "high", "steps": 1, "unreported_steps": 0, "input_tokens": 30, "cached_input_tokens": 200, "output_tokens": 46, "reasoning_tokens": 6}
        ]})
    );
}

#[tokio::test]
async fn a_run_with_no_reported_step_has_every_total_absent() {
    let f = fixture();
    let (run, parent) = first_run(&f, false).await;
    // Before any step completes, the run reports zero steps and no total.
    assert_eq!(
        usage(&f, &run).await,
        json!({"steps": 0, "unreported_steps": 0, "by_model": []})
    );
    let mut aborted: Value = serde_json::from_str(&step(
        "a1",
        &parent,
        ("anthropic", "claude-opus-5", None),
        zero(),
        "stop",
    ))
    .unwrap();
    aborted["info"]["error"] =
        json!({"name": "MessageAbortedError", "data": {"message": "aborted"}});
    f.host.push_raw(&aborted.to_string());
    idle(&f);
    let result = f
        .call(&owner(), "run.result", json!({"run_id": run}))
        .await
        .unwrap();
    assert_eq!(result["state"], "interrupted");
    assert_eq!(
        usage(&f, &run).await,
        json!({"steps": 1, "unreported_steps": 1, "by_model": [{"provider": "anthropic", "model": "claude-opus-5", "steps": 1, "unreported_steps": 1}]})
    );
}

#[tokio::test]
async fn usage_counts_only_the_runs_own_steps() {
    let f = fixture();
    let (first, parent) = first_run(&f, false).await;
    f.host.push_raw(&step(
        "a1",
        &parent,
        ("anthropic", "claude-opus-5", None),
        tokens(5, 5, 0, 0, 0),
        "stop",
    ));
    idle(&f);
    assert_eq!(usage(&f, &first).await["steps"], 1);
    let second = f
        .call(&owner(), "session.send", send("again", "second"))
        .await
        .unwrap();
    let second = second["run_id"].as_str().unwrap().to_owned();
    assert_ne!(second, first);
    assert_eq!(
        usage(&f, &second).await,
        json!({"steps": 0, "unreported_steps": 0, "by_model": []}),
        "the first run's step leaked into the second run's usage"
    );
}

/// Replace host row `index` of the only session, as the host does while it writes it.
fn set_row(f: &Fixture, index: usize, row: &Value) {
    let id = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&id).unwrap().rows[index] = row.to_string();
}

fn tool(id: &str, name: &str, status: &str) -> Value {
    let mut state = json!({"status": status, "input": {"call": id}});
    if status == "completed" {
        state["output"] = json!(format!("result of {id}"));
    }
    json!({"id": format!("p-{id}"), "type": "tool", "callID": id, "tool": name, "state": state})
}

async fn listed(f: &Fixture, run: &str) -> Vec<Value> {
    f.call(&owner(), "run.tool_calls", json!({"run_id": run}))
        .await
        .unwrap()["calls"]
        .as_array()
        .unwrap()
        .clone()
}

#[tokio::test]
async fn a_running_call_is_indeterminate_until_its_finished_row_is_ingested() {
    let f = fixture();
    let (run, parent) = first_run(&f, true).await;
    // The host is still writing the step: one call has a result, one is running and
    // the model is still writing the third.
    let mut row = json!({"info": {"id": "a1", "role": "assistant", "parentID": parent, "time": {"created": 5}},
        "parts": [tool("c1", "read", "completed"), tool("c2", "ask", "running"), tool("c3", "bash", "pending")]});
    f.host.push_raw(&row.to_string());
    let during = listed(&f, &run).await;
    assert_eq!(
        during.len(),
        2,
        "the call the model is still writing is listed: {during:?}"
    );
    for (call, (id, module)) in during
        .iter()
        .zip([("c1", "aft"), ("c2", "prefrontal-core")])
    {
        assert_eq!(call["tool_call_id"], id);
        assert_eq!(call["outcome"], "indeterminate", "{call}");
        assert!(call.get("result_bytes").is_none(), "{call}");
        assert_eq!(call["dispatched_to"], module);
        assert_eq!(call["ordinal"], 1);
        assert_eq!(call["args"], json!({"call": id}));
    }
    // The page reads the runner's record: nothing in the transcript yet.
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(page["messages"].as_array().unwrap().len(), 1);
    // The step finishes; the same calls keep their places and now carry results.
    row["info"]["time"]["completed"] = json!(6);
    row["info"]["finish"] = json!("stop");
    row["parts"] = json!([
        tool("c1", "read", "completed"),
        tool("c2", "ask", "completed"),
        tool("c3", "bash", "completed")
    ]);
    set_row(&f, 1, &row);
    idle(&f);
    let after = listed(&f, &run).await;
    assert_eq!(
        after
            .iter()
            .map(|c| c["tool_call_id"].clone())
            .collect::<Vec<_>>(),
        ["c1", "c2", "c3"]
    );
    for call in &after {
        assert_eq!(call["outcome"], "succeeded", "{call}");
        assert!(
            call["result_bytes"].as_u64().is_some_and(|b| b > 0),
            "{call}"
        );
        assert_eq!(call["ordinal"], 1);
    }
}

#[tokio::test]
async fn dispatched_to_names_the_registered_module_and_nothing_for_host_tools() {
    let f = fixture();
    let (run, parent) = first_run(&f, true).await;
    let row = json!({"info": {"id": "a1", "role": "assistant", "parentID": parent, "finish": "stop", "time": {"created": 5, "completed": 6}},
        "parts": [tool("c1", "sidekick", "completed"), tool("c2", "read", "error"), tool("c3", "todowrite", "completed"), tool("c4", "edit", "pending")]});
    f.host.push_raw(&row.to_string());
    idle(&f);
    let calls = listed(&f, &run).await;
    let dispatched: Vec<_> = calls
        .iter()
        .map(|c| c.get("dispatched_to").cloned())
        .collect();
    assert_eq!(
        dispatched,
        [
            Some(json!("prefrontal-core")),
            Some(json!("aft")),
            // OpenCode's own tool: no module served it.
            None,
            // Never handed to its tool.
            None,
        ]
    );
}
