//! Real Claude Code tests of `session.stop_all` on a Claude Code session: the turn
//! ends through Claude Code's interrupt, each of its plan tool calls still out is stopped
//! in the module's tool lane by its key, and only then is every tool provider of the plan
//! asked to stop what it runs for the session. They use the parent module's rig.
use super::live::Watch;
use super::*;
use crate::runner::store::tool_call_records::CallState;

/// `prefrontal-core`, the plan's one tool provider, serves `tool.stop_session` and answers
/// it with the consult it stopped.
fn answering_stop(rig: &Rig) {
    rig.provider
        .stop_session
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    rig.provider.stop_replies.lock().unwrap().insert(
        "prefrontal-core".into(),
        json!({"items": [{"kind": "consult", "id": "consult-1",
            "label": "Asking the reviewer", "outcome": "stopped"}]}),
    );
}

/// The stop requests that reached the providers, as `(provider, request)`.
fn stop_requests(rig: &Rig) -> Vec<(String, Value)> {
    rig.provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["name"] == "tool.stop_session")
        .cloned()
        .collect()
}

/// Start Claude Code session `session` on the plan with a turn that only answers, so a
/// subscription has a session to follow, and answer the owner's binding to it.
async fn ready(rig: &Rig, session: &str) -> super::super::Binding {
    let binding = rig.binding(session);
    let ready = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] get ready", "send_id": "ready",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(ready["state"], "completed", "{ready}");
    binding
}

/// Ask for `session.stop_all` as `request_id` of `run`, and answer the reply once it came
/// within the contract's one budget.
async fn stop_all(
    rig: &Rig,
    binding: &super::super::Binding,
    request_id: &str,
    run: &Value,
) -> Value {
    let begun = std::time::Instant::now();
    let reply = rig
        .call(
            binding,
            "session.stop_all",
            json!({"request_id": request_id, "run_id": run}),
        )
        .await;
    let took = begun.elapsed();
    assert!(
        took < std::time::Duration::from_millis(cortexkit_role_llm_runner::stop_all::BUDGET_MS),
        "the stop answered past its budget: {took:?}"
    );
    reply
}

/// The live `tool_finished` events of call `tool_use`.
fn finished_events(watch: &Watch, tool_use: &str) -> Vec<Value> {
    watch
        .events()
        .iter()
        .filter(|event| event["type"] == "tool_finished" && event["tool_call_id"] == tool_use)
        .cloned()
        .collect()
}

/// A long plan tool call of a `mutating` tool (`echo`, whose provider declares no
/// execution mode, so it counts as one) runs when the owner asks to stop everything the
/// session runs. The reply comes within the contract's budget: the turn ended
/// `cancelled`, the call was stopped in the module's lane by its key (its record holds the
/// stopped outcome, and its provider was sent it once), and the plan's provider was then
/// asked to stop the session's work, once, its answer passed through. A subscriber sees the
/// call's end, `cancelled`, once, and the run's end once and last.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_stop_all_stops_a_long_mutating_call_and_ends_the_turn_once() {
    let rig = Rig::start("real-claude-code-stop-all").await;
    answering_stop(&rig);
    // The provider holds every `echo` call until the test ends.
    *rig.provider.tool_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Semaphore::new(0)));
    let binding = ready(&rig, "cc-stop-all").await;
    let reference = binding.session_ref().unwrap();
    let mut watch = Watch::live(&rig, &binding).await;
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo, then stop everything",
                "send_id": "cc-long", "model": model()}),
        )
        .await;
    let key = rig.wait_for_echoes(1).await[0].clone();
    let record = rig
        .runner
        .tool_call_record(&reference, &key)
        .unwrap()
        .unwrap_or_else(|| panic!("{key} has no record while its provider runs it"));
    assert!(record.state.open(), "{record:?}");
    assert_eq!(record.execution_mode, None);

    let reply = stop_all(&rig, &binding, "cc-stop-1", &run).await;
    assert_eq!(
        reply,
        json!({"providers": [{"provider": "prefrontal-core", "outcome": "answered",
            "items": [{"kind": "consult", "id": "consult-1",
                "label": "Asking the reviewer", "outcome": "stopped"}]}],
            "runner": {"items": []}})
    );
    // The provider was asked only once the turn's end was stored.
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(status["state"], "cancelled", "{status}");
    assert_eq!(
        stop_requests(&rig),
        vec![(
            "prefrontal-core".to_owned(),
            json!({"name": "tool.stop_session", "arguments": {"request_id": "cc-stop-1"}})
        )]
    );
    let record = rig.wait_for_record(&reference, &key, CallState::Done).await;
    assert_eq!(
        record.outcome.as_ref().unwrap()["outcome"],
        "cancelled",
        "{record:?}"
    );
    assert_eq!(
        rig.echo_keys(),
        std::slice::from_ref(&key),
        "the call was sent once"
    );

    watch.until_ended(&rig, &run).await;
    watch.each_once_and_ended_last(&run);
    let (_, tool_use) = key.split_once('/').unwrap();
    let finished = finished_events(&watch, tool_use);
    assert_eq!(finished.len(), 1, "{:#?}", watch.events());
    assert_eq!(finished[0]["outcome"], "cancelled", "{}", finished[0]);
    assert_eq!(finished[0]["call_key"], key, "{}", finished[0]);
}

/// A call its provider holds (waiting on a person's approval) when the owner stops
/// everything is withdrawn from its provider, which answers only after the run ended:
/// the call ran after all. That late result settles the call's record and publishes
/// nothing: the run's end stays the last event, and the call's end, told `cancelled`
/// before it, isn't told again, then or when the next run starts. On reread,
/// `run.tool_calls` and the tool facts serve the record (the provider's answer, not the
/// result the model read), and `session.history` serves the result Claude Code wrote when
/// the call was stopped, which the next run's first request carries to the model. Storing
/// that result doesn't put the record away, though it disagrees with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_result_after_stop_alls_run_end_settles_the_record_and_publishes_nothing(
) {
    const LATE: &str = "echo: approved and ran after the stop";
    let rig = Rig::start("real-claude-code-stop-all-late").await;
    answering_stop(&rig);
    rig.provider.result_formats.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        "tool-result/v1".into(),
    );
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "awaiting_consent"}}),
    );
    let ran = json!({"answer": "completed", "result_retained": true,
        "result": {"content": [{"type": "text", "text": LATE}]}});
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "tool.withdraw".into()),
        ran.clone(),
    );
    let binding = ready(&rig, "cc-stop-all-late").await;
    let reference = binding.session_ref().unwrap();
    let mut watch = Watch::live(&rig, &binding).await;
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo, then stop everything",
                "send_id": "cc-held", "model": model()}),
        )
        .await;
    let key = rig.wait_for_echoes(1).await[0].clone();
    let (_, tool_use) = key.split_once('/').unwrap();
    rig.wait_for_record(&reference, &key, CallState::Held).await;
    // From here the provider answers the withdrawal only once the test lets it.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());

    stop_all(&rig, &binding, "cc-stop-late", &run).await;
    watch.until_ended(&rig, &run).await;
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(status["state"], "cancelled", "{status}");
    let withdrawals = || {
        rig.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == "tool.withdraw")
            .count()
    };
    assert_eq!(withdrawals(), 1, "the held call was withdrawn once");
    // The run ended with the call still out at its provider: it is listed as such, and
    // its end was told from the result Claude Code stored for it.
    assert_eq!(
        rig.runner
            .tool_call_record(&reference, &key)
            .unwrap()
            .unwrap()
            .state,
        CallState::Held
    );
    let finished = finished_events(&watch, tool_use);
    assert_eq!(finished.len(), 1, "{:#?}", watch.events());
    assert_eq!(finished[0]["outcome"], "cancelled", "{}", finished[0]);
    let told = watch.events().len();

    // The provider's answer comes after the run's end, and settles the record.
    gate.add_permits(1);
    let record = rig.wait_for_record(&reference, &key, CallState::Done).await;
    assert_eq!(record.withdrawal, Some(ran.clone()), "{record:?}");
    assert_eq!(
        record.outcome,
        Some(json!({"outcome": "completed", "result": ran["result"]})),
        "{record:?}"
    );
    // Nothing is published for it: no event follows the run's end.
    watch.until_ended(&rig, &run).await;
    assert_eq!(
        watch.events().len(),
        told,
        "published after the run's end: {:#?}",
        &watch.events()[told..]
    );
    watch.each_once_and_ended_last(&run);

    // `run.tool_calls` lists what the record holds: the stopped call's provider answer.
    let page = rig
        .call(&binding, "run.tool_calls", json!({"run_id": run}))
        .await;
    let calls = page["calls"].as_array().unwrap();
    assert_eq!(calls.len(), 1, "{page}");
    assert_eq!(calls[0]["call_key"], key, "{page}");
    assert_eq!(calls[0]["outcome"], "failed", "{page}");
    assert_eq!(
        calls[0]["result_bytes"],
        ran.to_string().len(),
        "the record's answer is listed: {page}"
    );
    // Claude Code's own result for the stopped call reaches the model with the next
    // request, the next run's first, and is stored from it. That next run publishes its
    // own events, and nothing of the stopped run or its call.
    let next_run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:plain]] carry on", "send_id": "cc-next",
                "model": model()}),
        )
        .await;
    let next = settle(&rig.runner, &binding, &next_run, 120).await;
    assert_eq!(next["state"], "completed", "{next}");
    watch.until_ended(&rig, &next_run).await;
    watch.each_once_and_ended_last(&next_run);
    let later = &watch.events()[told..];
    assert!(
        later.iter().all(|event| event["run_id"] != run
            && event["tool_call_id"] != tool_use
            && event["call_key"] != key),
        "the stopped run's events after its end: {later:#?}"
    );
    // History serves the result Claude Code wrote when the call was stopped.
    let history = rig
        .call(&binding, "session.history", json!({"limit": 50}))
        .await;
    let results: Vec<Value> = entries(&history)
        .iter()
        .flat_map(|entry| {
            entry["message"]["content"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .filter(|block| block["type"] == "tool_result" && block["tool_use_id"] == tool_use)
        .collect();
    assert_eq!(results.len(), 1, "{history}");
    assert!(
        !results[0].to_string().contains(LATE),
        "history serves the provider's late result, not Claude Code's: {}",
        results[0]
    );
    // Storing that result leaves the record whole, so reads still serve it: the run's
    // calls list the record's answer, and the tool facts carry the call's key and the pin
    // it was dispatched under.
    let record = rig
        .runner
        .tool_call_record(&reference, &key)
        .unwrap()
        .unwrap();
    assert_eq!(record.state, CallState::Done, "{record:?}");
    let after = rig
        .call(&binding, "run.tool_calls", json!({"run_id": run}))
        .await;
    let listed = &after["calls"][0];
    assert_eq!(listed["call_key"], key, "{after}");
    assert_eq!(listed["outcome"], "failed", "{after}");
    assert_eq!(listed["result_bytes"], ran.to_string().len(), "{after}");
    // The listing now also names the message holding Claude Code's result.
    assert!(listed["result_ordinal"].is_u64(), "{after}");
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
    let times: Vec<Value> = entries(&read)
        .iter()
        .flat_map(|entry| entry["tool_times"].as_array().cloned().unwrap_or_default())
        .filter(|time| time["tool_call_id"] == tool_use)
        .collect();
    assert_eq!(times.len(), 1, "{read}");
    assert_eq!(times[0]["call_key"], key, "{read}");
    assert_eq!(times[0]["schema_pin"], json!(record.schema_pin), "{read}");
    assert_eq!(
        rig.echo_keys(),
        std::slice::from_ref(&key),
        "the call was sent once"
    );
}
