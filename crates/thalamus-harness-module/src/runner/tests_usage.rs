//! `run_usage` (per-run token usage from OpenCode's assistant rows) and the
//! `run.tool_calls` fields filled from what the runner knows: `dispatched_to` from the
//! session's native-tool registrations, and `indeterminate` for a call the host is
//! still running.
use super::*;
use cortexkit_role_llm_runner::run::RunUsage;

#[tokio::test]
async fn held_status_omits_empty_and_preserves_legacy_bytes() {
    let f = fixture();
    let (run_id, _) = first_run(&f, false).await;
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    let mut run: super::super::read::RunMeta = f
        .runner
        .store
        .snapshot(&key, |tx| tx.run_summary(&run_id))
        .unwrap()
        .unwrap();
    let before = f
        .runner
        .run_status_of(&key, &session, &run)
        .await
        .unwrap()
        .to_string();
    assert!(!before.contains("held_calls"));
    run.held_calls
        .push(cortexkit_role_llm_runner::run::HeldCall::new(
            "call", "read", "aft", "consent", 123,
        ));
    let status = f.runner.run_status_of(&key, &session, &run).await.unwrap();
    assert_eq!(
        status["held_calls"],
        json!([{"call_key":"call","tool":"read","provider":"aft","reason":"consent","held_at_ms":123}])
    );
    run.held_calls.clear();
    assert_eq!(
        before,
        f.runner
            .run_status_of(&key, &session, &run)
            .await
            .unwrap()
            .to_string()
    );
}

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
        assert_eq!(call["ordinal"], 2);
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
        assert_eq!(call["ordinal"], 2);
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

#[derive(serde::Deserialize)]
struct StoredEntry {
    ordinal: u64,
    mid: String,
    message: Box<serde_json::value::RawValue>,
}

#[derive(serde::Deserialize)]
struct StoredPage {
    history_version: u64,
    messages: Vec<StoredEntry>,
}

async fn stored_page(f: &Fixture) -> StoredPage {
    f.batch(vec![]).await;
    let request = json!({"method":"session.read", "params":{"from_ordinal":0}}).to_string();
    let reply = f
        .runner
        .dispatch(&owner(), request.as_bytes())
        .await
        .unwrap();
    serde_json::from_str(&reply).unwrap()
}

#[tokio::test]
async fn embedded_open_call_reserves_its_ordinal_until_finished_and_then_freezes_bytes() {
    let mut f = fixture();
    let (run, parent) = first_run(&f, true).await;
    let args = json!({"marker":"held-call-arguments", "nested":{"verbatim":17}});
    let output = json!("held-call-output");
    let mut call = tool("held-call", "read", "running");
    call["state"]["input"] = args.clone();
    let mut row = json!({"info":{"id":"held-step", "role":"assistant", "parentID":parent,
        "time":{"created":5}}, "parts":[
        {"id":"thinking", "type":"reasoning", "text":"not a call"}, call
    ]});
    f.host.push_raw(&row.to_string());

    for poll in 0..3 {
        if poll == 1 {
            // A finished row behind the held step cannot claim its reserved slot.
            f.host.push_raw(&step(
                "later-step",
                &parent,
                ("anthropic", "claude-opus-5", None),
                zero(),
                "stop",
            ));
        }
        let page = stored_page(&f).await;
        assert_eq!(page.messages.len(), 1);
        assert_eq!(page.messages[0].ordinal, 1);
        assert_eq!(page.messages[0].mid, parent.as_str().unwrap());
        assert!(page.messages.iter().all(|entry| entry.ordinal != 2));
        let calls = listed(&f, &run).await;
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["ordinal"], 2);
        assert_eq!(calls[0]["position"], 0);
        assert_eq!(calls[0]["args"], args);
        assert_eq!(calls[0]["outcome"], "indeterminate");
        assert!(calls[0].get("result_ordinal").is_none());
        assert!(calls[0].get("result_bytes").is_none());
    }

    row["info"]["time"]["completed"] = json!(6);
    row["info"]["finish"] = json!("tool-calls");
    row["parts"][1]["state"]["status"] = json!("completed");
    row["parts"][1]["state"]["output"] = output.clone();
    set_row(&f, 1, &row);
    idle(&f);
    let calls = listed(&f, &run).await;
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["ordinal"], 2);
    assert_eq!(calls[0]["result_ordinal"], 2);
    assert_eq!(calls[0]["position"], 0);
    assert_eq!(calls[0]["args"], args);
    assert_eq!(calls[0]["outcome"], "succeeded");
    assert_eq!(calls[0]["result_bytes"], 18);
    let page = stored_page(&f).await;
    assert_eq!(
        page.messages
            .iter()
            .map(|entry| entry.ordinal)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(page.messages[1].mid, "held-step");
    assert_eq!(page.messages[2].mid, "later-step");
    let body: Value = serde_json::from_str(page.messages[1].message.get()).unwrap();
    assert_eq!(body["parts"][1]["state"]["input"], args);
    assert_eq!(body["parts"][1]["state"]["output"], output);
    let version = page.history_version;
    // Capture the actual message JSON bytes, not a re-encoded Value that could
    // hide changes to the stored wire representation.
    let frozen = page.messages[1].message.get().as_bytes().to_vec();

    row["info"]["cost"] = json!(987);
    set_row(&f, 1, &row);
    f.host.push_raw(&step(
        "after-step",
        &parent,
        ("anthropic", "claude-opus-5", None),
        zero(),
        "stop",
    ));
    for restart in [false, true] {
        if restart {
            forget_hosts(&f.host);
            f.restart();
            f.runner.recover().await.unwrap();
        }
        let page = stored_page(&f).await;
        assert_eq!(page.history_version, version);
        assert_eq!(
            page.messages
                .iter()
                .map(|entry| entry.ordinal)
                .collect::<Vec<_>>(),
            [1, 2, 3, 4]
        );
        let at_ordinal = page
            .messages
            .iter()
            .find(|entry| entry.ordinal == 2)
            .unwrap();
        assert_eq!(at_ordinal.mid, "held-step");
        assert_eq!(at_ordinal.message.get().as_bytes(), frozen.as_slice());
        let calls = listed(&f, &run).await;
        assert_eq!(calls[0]["ordinal"], 2);
        assert_eq!(calls[0]["result_ordinal"], 2);
        assert_eq!(calls[0]["result_bytes"], 18);
        assert_eq!(calls[0]["args"], args);
    }
}

#[tokio::test]
async fn status_events_follow_the_provider_wait() {
    let f = fixture();
    let (run_id, _) = first_run(&f, false).await;
    let call =
        cortexkit_role_llm_runner::run::HeldCall::new("call", "read", "aft", "future_reason", 123);
    *f.host.held.lock().unwrap() = vec![call.clone()];
    let status = f
        .call(&owner(), "run.status", json!({"run_id":run_id}))
        .await
        .unwrap();
    assert_eq!(status["held_calls"], json!([call]));
    let last = || -> Value {
        let raw: String = f.store.with_conn(|c|c.query_row("SELECT event FROM harness_runner_event WHERE json_extract(event,'$.event')='run_status' ORDER BY wal_seq DESC,sub_index DESC LIMIT 1",[],|r|r.get(0))).unwrap();
        serde_json::from_str(&raw).unwrap()
    };
    assert_eq!(last()["held_calls"], status["held_calls"]);
    f.host.held.lock().unwrap().clear();
    let status = f
        .call(&owner(), "run.status", json!({"run_id":run_id}))
        .await
        .unwrap();
    assert!(status.get("held_calls").is_none());
    assert!(last().get("held_calls").is_none());
}
