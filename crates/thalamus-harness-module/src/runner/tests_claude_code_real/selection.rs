//! Real Claude Code tests of each run's model and effort (`head_selection`): the
//! module writes a run's selection where the mod's `turn.step` hook reads it after
//! launch, the hook sets it on every model request of a turn the run's prompt started,
//! and the gateway holds a request that doesn't carry it. They use the parent module's
//! rig.
use super::*;

/// A pre-5.6 CLI can accept the model ID but substitute high for medium.
/// Check the first request and the continuation after a real tool call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.354 or later in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_preserves_medium_on_both_56_models() {
    let rig = Rig::start("cc-medium-56").await;
    let _gateway = rig.through_gateway().await;
    let catalog = std::sync::Arc::new(crate::runner::effort_catalog::tests::Fusiform::default());
    *catalog.fact.lock().unwrap() = Some(true);
    rig.runner
        .set_effort_catalog(crate::runner::effort_catalog::Catalog::new(catalog));
    for model in ["claude-opus-5-6", "claude-sonnet-5-6"] {
        let binding = rig.binding(&format!("cc-{model}"));
        let before = rig.requests().len();
        let status = rig
            .turn(
                &binding,
                json!({
                    "prompt":"[[script:cc-echo]] test medium", "send_id":"check",
                    "model":selected(model, Some("medium")), "plan":plan()
                }),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let requests = rig.requests();
        assert_eq!(requests.len(), before + 2);
        for request in &requests[before..] {
            let control = request["messages"]
                .as_array()
                .unwrap()
                .iter()
                .rfind(|row| row["role"] == "system")
                .unwrap();
            assert_eq!(request["model"], model);
            assert_eq!(request["max_tokens"], 128_000);
            assert_eq!(request["thinking"]["type"], "adaptive");
            assert_eq!(request["output_config"]["effort"], "medium");
            assert_eq!(control["output_config"]["effort"], "medium");
        }
    }
}

/// A send's `model` member: Anthropic's `model`, at `effort` when one is named.
fn selected(model: &str, effort: Option<&str>) -> Value {
    let mut selected = json!({"provider": "anthropic", "model": model});
    if let Some(effort) = effort {
        selected["variant"] = json!(effort);
    }
    selected
}

/// The requests the stand-in received for each run, by the run's prompt text, in order:
/// a request belongs to the newest run whose prompt it carries.
fn requests_by_run(rig: &Rig, prompts: &[&str]) -> Vec<Vec<Value>> {
    let mut runs = vec![Vec::new(); prompts.len()];
    for request in rig.requests() {
        let text = request["messages"].to_string();
        if let Some(run) = prompts.iter().rposition(|prompt| text.contains(prompt)) {
            runs[run].push(request);
        }
    }
    runs
}

/// The rows of the session's file, as Claude Code wrote them.
fn session_rows(rig: &Rig, binding: &super::super::Binding) -> Vec<Value> {
    let reference = binding.session_ref().unwrap();
    let Some(super::super::store::harness_content::ContentLocator::ClaudeCode { file, .. }) = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.content_locator())
        .unwrap()
    else {
        panic!("a Claude Code session names its session file");
    };
    std::fs::read_to_string(file)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// The `requestedModel` and `message.model` of each answer row of the session file, by
/// the run whose prompt row stands before it.
fn answer_models_by_run(rows: &[Value], prompts: &[&str]) -> Vec<Vec<(Value, Value)>> {
    let mut runs = vec![Vec::new(); prompts.len()];
    let mut run = None;
    for row in rows {
        if row["type"] == "user" {
            let text = row["message"]["content"].to_string();
            if let Some(found) = prompts.iter().position(|prompt| text.contains(prompt)) {
                run = Some(found);
            }
        } else if row["type"] == "assistant" {
            if let Some(run) = run {
                runs[run].push((
                    row["requestedModel"].clone(),
                    row["message"]["model"].clone(),
                ));
            }
        }
    }
    runs
}

/// What a request was rendered with: its model, its `output_config.effort`, and its
/// `role: system` messages, by index.
fn rendered(request: &Value) -> Value {
    json!({
        "model": request["model"],
        "effort": request["output_config"]["effort"],
        "system_messages": request["messages"].as_array().unwrap().iter().enumerate()
            .filter(|(_, message)| message["role"] == "system")
            .map(|(at, message)| json!({"at": at, "message": message}))
            .collect::<Vec<_>>(),
    })
}

/// Where `text` first stands among a request's messages.
fn message_holding(request: &Value, text: &str) -> usize {
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .position(|message| message.to_string().contains(text))
        .unwrap_or_else(|| panic!("no message holds {text:?}: {request}"))
}

/// Call `method` with `params`, which must be refused; answers the refusal.
async fn refused(
    rig: &Rig,
    binding: &super::super::Binding,
    method: &str,
    params: Value,
) -> super::super::Refusal {
    let body = json!({"method": method, "params": params}).to_string();
    match rig.runner.dispatch(binding, body.as_bytes()).await {
        Ok(answer) => panic!("{method} was taken: {answer}"),
        Err(refusal) => refusal,
    }
}

/// First tests of the head selection, on one session's process, never started again:
/// - the hook reads each run's model and effort, which the module writes after launch,
///   before each run's prompt goes out: runs on the launch's model, on it at another
///   effort, on another model at another effort, and on another model alone, each reach
///   every request of the run and the rows Claude Code writes for its answers;
/// - the hook knows a run by the prompt that started its turn: a run whose selection
///   the module didn't write isn't given the previous run's, and goes out on Claude
///   Code's own (the launch's model);
/// - where 2.1.318 renders an effort the hook sets on every request of a run: the
///   params' `output_config.effort` of each request, and, for an effort other than the
///   one before on the session's model (which takes effort per message), Claude Code's
///   `role: system` control message right after the run's prompt, kept in its place on
///   the run's tool-result step. A run naming no effort keeps the effort Claude Code
///   renders.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_runs_each_run_on_the_model_and_effort_it_selected() {
    let rig = Rig::start("real-claude-code-selection").await;
    let binding = rig.binding("cc-selection");
    let reference = binding.session_ref().unwrap();
    let prompts = ["run one", "run two", "run three", "run four", "run five"];
    let runs = [
        ("claude-haiku-5-5", None),
        ("claude-haiku-5-5", Some("high")),
        ("claude-opus-4-5", Some("low")),
        ("claude-opus-4-5", None),
    ];
    let mut starts = None;
    for (index, (model, effort)) in runs.iter().enumerate() {
        let mut send = json!({"prompt": format!("[[script:cc-echo]] {}", prompts[index]),
            "send_id": format!("run-{index}"), "model": selected(model, *effort)});
        if index == 0 {
            send["plan"] = plan();
        }
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{}: {status}", prompts[index]);
        starts.get_or_insert(rig.host.process_starts(&reference));
    }
    // The fifth run names nothing, so it runs on the session's own model (the launch's);
    // its selection is never written, so the file still holds the fourth run's.
    crate::claude_code::host::UNWRITTEN_SELECTIONS
        .lock()
        .unwrap()
        .insert(reference.clone());
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] run five", "send_id": "run-4"}),
        )
        .await;
    crate::claude_code::host::UNWRITTEN_SELECTIONS
        .lock()
        .unwrap()
        .remove(&reference);
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        Some(rig.host.process_starts(&reference)),
        starts,
        "Claude Code was started again"
    );

    let by_run = requests_by_run(&rig, &prompts);
    let record: Vec<Vec<Value>> = by_run
        .iter()
        .map(|requests| requests.iter().map(rendered).collect())
        .collect();
    eprintln!(
        "each run's requests, as rendered:\n{}",
        serde_json::to_string_pretty(&json!(prompts.iter().zip(&record).collect::<Vec<_>>()))
            .unwrap()
    );
    for (index, requests) in by_run.iter().enumerate() {
        assert_eq!(requests.len(), 2, "{}: two steps", prompts[index]);
    }
    let expected = [
        ("claude-haiku-5-5", "medium"),
        ("claude-haiku-5-5", "high"),
        ("claude-opus-4-5", "low"),
    ];
    for (index, (model, effort)) in expected.iter().enumerate() {
        for request in &by_run[index] {
            assert_eq!(request["model"], *model, "{}: {record:?}", prompts[index]);
            assert_eq!(
                request["output_config"]["effort"], *effort,
                "{}: {record:?}",
                prompts[index]
            );
        }
    }
    for request in &by_run[3] {
        assert_eq!(request["model"], "claude-opus-4-5", "{record:?}");
    }
    // Not the fourth run's selection: Claude Code's own model.
    for request in &by_run[4] {
        assert_eq!(request["model"], "claude-haiku-5-5", "{record:?}");
        assert_eq!(request["output_config"]["effort"], "medium", "{record:?}");
    }
    // The second run's effort differs from the level before on the session's model:
    // Claude Code's control message stands right after its prompt, at that effort, on
    // both its requests.
    let control = json!({"role": "system", "content": [], "output_config": {"effort": "high"}});
    for request in &by_run[1] {
        let prompt = message_holding(request, "run two");
        assert_eq!(request["messages"][prompt + 1], control, "{request}");
    }

    // Claude Code's own rows record each answer's model as the run's.
    let rows = session_rows(&rig, &binding);
    let models = answer_models_by_run(&rows, &prompts);
    let run_models = [
        "claude-haiku-5-5",
        "claude-haiku-5-5",
        "claude-opus-4-5",
        "claude-opus-4-5",
        "claude-haiku-5-5",
    ];
    for (index, model) in run_models.iter().enumerate() {
        assert!(
            !models[index].is_empty(),
            "{}: no answer rows",
            prompts[index]
        );
        for (requested, answered) in &models[index] {
            assert_eq!(requested, model, "{}: {:?}", prompts[index], models[index]);
            assert_eq!(answered, model, "{}: {:?}", prompts[index], models[index]);
        }
    }
}

/// Through the module's gateway: a run naming no effort goes out at the effort Claude
/// Code renders and is not held, and a run naming one goes out at it. A run whose
/// selection the hook can't read goes out on Claude Code's own model and effort: when
/// the run selected another model, or another effort, its request is held, never
/// forwarded, and the run ends `error` naming the mismatch, with its end told once, last.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_holds_a_request_that_doesnt_carry_its_runs_selection() {
    let rig = Rig::start("real-claude-code-selection-held").await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-selection-held");
    let reference = binding.session_ref().unwrap();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] Claude Code's own effort", "send_id": "unnamed",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] a named effort", "send_id": "named",
                "model": selected("claude-haiku-5-5", Some("high"))}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let by_run = requests_by_run(&rig, &["Claude Code's own effort", "a named effort"]);
    for (requests, effort) in by_run.iter().zip(["medium", "high"]) {
        assert_eq!(requests.len(), 2, "{by_run:?}");
        for request in requests {
            assert_eq!(request["output_config"]["effort"], effort, "{request}");
            assert_eq!(request["model"], "claude-haiku-5-5", "{request}");
        }
    }

    for (prompt, send, reason) in [
        (
            "another model",
            selected("claude-opus-4-5", None),
            crate::claude_code::gateway::MODEL_MISMATCH,
        ),
        (
            "another effort",
            selected("claude-haiku-5-5", Some("low")),
            crate::claude_code::gateway::EFFORT_MISMATCH,
        ),
    ] {
        crate::claude_code::host::UNWRITTEN_SELECTIONS
            .lock()
            .unwrap()
            .insert(reference.clone());
        let sent_before = rig.requests().len();
        let mut watch = super::live::Watch::live(&rig, &binding).await;
        let run = rig
            .start_run(
                &binding,
                json!({"prompt": format!("[[script:cc-echo]] {prompt}"), "send_id": prompt,
                    "model": send}),
            )
            .await;
        watch.until_ended(&rig, &run).await;
        crate::claude_code::host::UNWRITTEN_SELECTIONS
            .lock()
            .unwrap()
            .remove(&reference);
        let status = rig
            .call(&binding, "run.status", json!({"run_id": run}))
            .await;
        assert_eq!(status["state"], "error", "{prompt}: {status}");
        assert_eq!(status["error"]["reason"], reason, "{prompt}: {status}");
        assert_eq!(
            rig.requests().len(),
            sent_before,
            "{prompt}: a held request reached the model"
        );
        watch.each_once_and_ended_last(&run);
        // The session goes on: the next run, whose selection is written, goes out on it.
        // (Its first request also carries the stopped prompt merged with Claude Code's
        // record of the interruption, a history rewrite a subscription is told to
        // reattach after; the next held run's subscription starts after it.)
        let status = rig
            .turn(
                &binding,
                json!({"prompt": format!("[[script:cc-echo]] after {prompt}"),
                    "send_id": format!("after {prompt}"), "model": model()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "after {prompt}: {status}");
        assert_eq!(rig.requests().len(), sent_before + 2, "after {prompt}");
    }
}

/// A send's selection the module can't run is refused before anything is written: a model named
/// by one of Claude Code's aliases as one that isn't available here, and by the member an effort
/// level Claude Code doesn't name, and, on a send joining a running run, another model or another effort
/// (the effort is the model's `variant`, so both are refused as `model`). A plan's model
/// is refused the same way at `session.refresh`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_refuses_a_selection_it_cant_run() {
    let rig = Rig::start("real-claude-code-selection-refused").await;
    let binding = rig.binding("cc-selection-refused");
    let alias = json!({"prompt": "never sent", "send_id": "refused",
        "model": selected("sonnet", None), "plan": plan()});
    let refusal = refused(&rig, &binding, "session.send", alias).await;
    assert_eq!(
        refusal.code,
        cortexkit_role_llm_runner::errors::MODEL_UNKNOWN,
        "{refusal:?}"
    );
    assert_eq!(refusal.detail.unwrap()["model"], "sonnet");
    for (model, field) in [
        (selected("claude-haiku-5-5", Some("4000")), "model.variant"),
        (selected("claude-haiku-5-5", Some("turbo")), "model.variant"),
    ] {
        let refusal = refused(
            &rig,
            &binding,
            "session.send",
            json!({"prompt": "never sent", "send_id": "refused", "model": model, "plan": plan()}),
        )
        .await;
        assert_eq!(
            refusal.code,
            cortexkit_role_llm_runner::errors::INVALID_PARAMS,
            "{refusal:?}"
        );
        assert_eq!(
            refusal.detail.as_ref().unwrap()["field"],
            field,
            "{refusal:?}"
        );
    }
    assert!(
        rig.runner
            .session(&binding.session_ref().unwrap())
            .unwrap()
            .is_none(),
        "a refused send wrote the session"
    );

    let high = selected("claude-haiku-5-5", Some("high"));
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-steer]] start slow", "send_id": "slow",
                "model": high, "plan": plan()}),
        )
        .await;
    rig.wait_for_request("start slow").await;
    rig.wait_started(&binding, "slow").await;
    for (index, model) in [
        selected("claude-opus-4-5", Some("high")),
        selected("claude-haiku-5-5", Some("low")),
        selected("claude-haiku-5-5", None),
    ]
    .into_iter()
    .enumerate()
    {
        let refusal = refused(
            &rig,
            &binding,
            "session.send",
            json!({"prompt": "steer: never sent", "send_id": format!("steer-{index}"),
                "delivery": "steer", "model": model}),
        )
        .await;
        assert_eq!(
            refusal.detail.as_ref().unwrap()["field"],
            "model",
            "{refusal:?}"
        );
    }
    // The run's own selection joins it.
    rig.call(
        &binding,
        "session.send",
        json!({"prompt": "steer: also mention the weather", "send_id": "steer-same",
            "delivery": "steer", "model": high}),
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    rig.release("release-steer");
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    for request in &rig.requests() {
        assert_eq!(request["output_config"]["effort"], "high", "{request}");
        assert!(!request.to_string().contains("never sent"), "{request}");
    }

    for model in [
        selected("opus", None),
        selected("claude-opus-4-5", Some("turbo")),
    ] {
        let mut changed = plan();
        changed["model"] = model;
        let refusal = refused(
            &rig,
            &binding,
            "session.refresh",
            json!({"plan": changed, "policy": "notes_until_rebuild", "generation": 1}),
        )
        .await;
        assert_eq!(
            refusal.detail,
            Some(json!({"field": "plan.model", "reason": "unsupported_model"})),
            "{refusal:?}"
        );
    }
}

/// A plan's `model` change selects the model and effort of every later run: from the
/// next run's start, the mod's `turn.step` hook sets them on each request, with no
/// relaunch, and the gateway forwards them. A run that names its own model runs on it,
/// and the run after it on the plan's again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_applies_a_plan_model_change_at_the_next_run_start() {
    let rig = Rig::start("real-claude-code-plan-model").await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-plan-model");
    let reference = binding.session_ref().unwrap();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] before the change", "send_id": "before",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let starts = rig.host.process_starts(&reference);
    let mut changed = plan();
    changed["model"] = selected("claude-opus-4-5", Some("high"));
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": changed, "policy": "notes_until_rebuild", "generation": 1}),
        )
        .await;
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    for (prompt, send) in [
        ("after the change", None),
        ("a run of its own", Some(selected("claude-haiku-5-5", None))),
        ("the plan's again", None),
    ] {
        let mut params =
            json!({"prompt": format!("[[script:cc-echo]] {prompt}"), "send_id": prompt});
        if let Some(model) = send {
            params["model"] = model;
        }
        let status = rig.turn(&binding, params).await;
        assert_eq!(status["state"], "completed", "{prompt}: {status}");
    }
    assert_eq!(
        rig.host.process_starts(&reference),
        starts,
        "Claude Code was started again"
    );
    let prompts = [
        "before the change",
        "after the change",
        "a run of its own",
        "the plan's again",
    ];
    let by_run = requests_by_run(&rig, &prompts);
    for (index, (model, effort)) in [
        ("claude-haiku-5-5", "medium"),
        ("claude-opus-4-5", "high"),
        ("claude-haiku-5-5", "medium"),
        ("claude-opus-4-5", "high"),
    ]
    .iter()
    .enumerate()
    {
        assert_eq!(by_run[index].len(), 2, "{}: {by_run:?}", prompts[index]);
        for request in &by_run[index] {
            assert_eq!(request["model"], *model, "{}: {request}", prompts[index]);
            assert_eq!(
                request["output_config"]["effort"], *effort,
                "{}: {request}",
                prompts[index]
            );
        }
    }
    let head = rig.call(&binding, "session.head", json!({})).await;
    eprintln!("the head after the plan's model change: {head}");
}
