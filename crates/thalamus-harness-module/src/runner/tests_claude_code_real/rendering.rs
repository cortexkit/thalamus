//! Real Claude Code 2.1.318 tests of how the module's gateway renders each model request
//! from the plan in effect: the plan text Claude Code was launched with, found in the
//! request's `system` blocks, Claude Code's own per-turn `role: system` control message,
//! and where both stand from request to request. They use the parent module's rig.
use super::*;

/// The folder Claude Code session `reference` runs in: its session file sits in
/// `<folder>/config/projects/<project slug>/`.
fn session_folder(rig: &Rig, reference: &str) -> PathBuf {
    let Some(super::super::store::harness_content::ContentLocator::ClaudeCode { file, .. }) = rig
        .runner
        .store
        .snapshot(reference, |tx| tx.content_locator())
        .unwrap()
    else {
        panic!("a Claude Code session names its session file");
    };
    file.ancestors()
        .nth(4)
        .expect("the session file sits four folders under the session's own")
        .to_path_buf()
}

/// What the session's latest launch wrote to `--system-prompt-file`.
fn launch_system_text(rig: &Rig, reference: &str) -> String {
    std::fs::read_to_string(crate::claude_code::process::system_prompt_file(
        &session_folder(rig, reference),
    ))
    .unwrap()
}

/// The texts of a request's `system` blocks, in order.
fn system_texts(request: &Value) -> Vec<String> {
    match &request["system"] {
        Value::String(text) => vec![text.clone()],
        Value::Array(blocks) => blocks
            .iter()
            .map(|block| block["text"].as_str().unwrap_or_default().to_owned())
            .collect(),
        _ => Vec::new(),
    }
}

/// [`plan`] with its system-text item naming no preset (its params kept), so the provider
/// answers it with its default text (`system_text_default`).
fn default_text_plan() -> Value {
    let mut plan = plan();
    for item in plan["system_text_items"].as_array_mut().unwrap() {
        item.as_object_mut().unwrap().remove("preset");
    }
    plan
}

/// The text a provider answers a preset-less system-text item with. It ends with a line
/// break and holds a blank line, so the test shows whether 2.1.318 sends the file's
/// bytes as they are or trims them.
const DEFAULT_TEXT: &str = "A provider's default plan text.\n\nIt has two paragraphs.\n";

/// First test of the rendering: on a fresh launch and after a `--resume` relaunch (a
/// module restart stops Claude Code, and the next send resumes it), with the plan's own
/// system text and with a provider's default text, every main-thread request 2.1.318
/// sends carries exactly one `system` block whose text equals, byte for byte, what that
/// launch wrote to `--system-prompt-file`. The gateway finds the plan text by that
/// equality, so this is what it rests on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_sends_its_launch_system_text_as_exactly_one_system_block() {
    let mut rig = Rig::start("real-claude-code-system-block").await;
    rig.provider
        .system_text_default
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    let cases = [
        ("cc-plan-text", plan(), SYSTEM),
        ("cc-default-text", default_text_plan(), DEFAULT_TEXT),
    ];
    let mut seen = Vec::new();
    for (session, plan, text) in &cases {
        // A session's system text is fetched once, at its admission.
        rig.provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), (*text).to_owned());
        let binding = rig.binding(session);
        let before = rig.requests().len();
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "[[script:cc-echo]] call echo please", "send_id": format!("{session}-1"),
                    "model": model(), "plan": plan}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{session}: {status}");
        let reference = binding.session_ref().unwrap();
        seen.push((
            *session,
            "fresh launch",
            launch_system_text(&rig, &reference),
            rig.requests()[before..].to_vec(),
        ));
    }
    // A deploy: every Claude Code process stops, and each session's next send relaunches
    // it with `--resume`, writing the system text file again.
    rig.restart().await;
    for (session, plan, _) in &cases {
        let binding = rig.binding(session);
        let before = rig.requests().len();
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "[[script:cc-echo]] and again", "send_id": format!("{session}-2"),
                    "model": model(), "plan": plan}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{session}: {status}");
        let reference = binding.session_ref().unwrap();
        seen.push((
            *session,
            "after --resume",
            launch_system_text(&rig, &reference),
            rig.requests()[before..].to_vec(),
        ));
    }
    // Everything observed first, so one run shows every case.
    for (session, when, launched, requests) in &seen {
        eprintln!(
            "{session} {when}: launch file {launched:?}; system blocks per request: {:?}",
            requests.iter().map(system_texts).collect::<Vec<_>>()
        );
    }
    assert_eq!(seen.len(), 4, "each session on both launches");
    for (session, when, launched, requests) in &seen {
        let plan_text = cases
            .iter()
            .find(|(name, _, _)| name == session)
            .map(|(_, _, text)| *text)
            .unwrap();
        assert_eq!(
            launched.as_str(),
            plan_text,
            "{session} {when}: the launch wrote the plan's text"
        );
        assert_eq!(requests.len(), 2, "{session} {when}: one request per step");
        for (index, request) in requests.iter().enumerate() {
            let texts = system_texts(request);
            let matching = texts.iter().filter(|text| *text == launched).count();
            assert_eq!(
                matching, 1,
                "{session} {when}: request {index} has exactly one system block equal to the launch's file: {texts:?}"
            );
        }
    }
}

/// Where a request's `role: system` messages stand and what they hold, and the effort its
/// params name: `(index, message)` pairs and `output_config.effort`.
fn control_messages(request: &Value) -> (Vec<(usize, Value)>, Value) {
    let system = request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .filter(|(_, message)| message["role"] == "system")
        .map(|(index, message)| (index, message.clone()))
        .collect();
    (system, request["output_config"]["effort"].clone())
}

/// First test of the rendering, its record half: where 2.1.318 places its per-turn
/// `role: system` control message (`{"role":"system","content":[],"output_config":{..}}`)
/// on a session's first run, on its tool-result steps, and on later runs, when the
/// `turn.step` hook sets an effort on a later run's first step and on its tool-result
/// step. A plan note joins that message where it stands right after a run's starting
/// user message, so the note's position is checked against what this records.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_records_where_its_control_message_stands() {
    // The hook sets effort `high` on the second run's first step and `low` on its
    // tool-result step; the third run is left alone.
    let hook = r#"
    let turns = 0;
    on("turn.start", async ($, e, next) => {
      if (e.agentId === undefined) turns += 1;
      return next(e);
    });
    let steps = 0;
    let turnOf = 0;
    on("turn.step", async function* ($, e, next) {
      if (e.agentId !== undefined) return yield* next(e);
      if (turnOf !== turns) { turnOf = turns; steps = 0; }
      const step = steps;
      steps += 1;
      if (turns === 2 && step === 0) return yield* next({ ...e, effort: "high" });
      if (turns === 2 && step === 1) return yield* next({ ...e, effort: "low" });
      return yield* next(e);
    });
    "#;
    let rig = Rig::start_with_hook("real-claude-code-control-message", Some(hook)).await;
    let binding = rig.binding("cc-control");
    for (index, prompt) in ["first run", "second run", "third run"].iter().enumerate() {
        let status = rig
            .turn(
                &binding,
                json!({"prompt": format!("[[script:cc-echo]] {prompt}"), "send_id": format!("control-{index}"),
                    "model": model(), "plan": plan()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{prompt}: {status}");
    }
    let requests = rig.requests();
    let record: Vec<Value> = requests
        .iter()
        .map(|request| {
            let (system, effort) = control_messages(request);
            json!({
                "roles": request["messages"].as_array().unwrap().iter().map(|m| m["role"].clone()).collect::<Vec<_>>(),
                "system": system.iter().map(|(index, message)| json!({"at": index, "message": message})).collect::<Vec<_>>(),
                "effort": effort,
            })
        })
        .collect();
    eprintln!(
        "control messages per request:\n{}",
        serde_json::to_string_pretty(&record).unwrap()
    );
    assert_eq!(requests.len(), 6, "two steps per run");
    // The session's first run: its first request carries the control message right after
    // the run's starting user message, the request's first message.
    let (first, _) = control_messages(&requests[0]);
    assert_eq!(
        first.first().map(|(index, _)| *index),
        Some(1),
        "{record:?}"
    );
    assert_eq!(first[0].1["content"], json!([]), "{record:?}");
    // Every later request keeps that message where it stood.
    for (index, request) in requests.iter().enumerate().skip(1) {
        let (system, _) = control_messages(request);
        assert!(
            system.iter().any(|(at, message)| *at == 1 && *message == first[0].1),
            "request {index} keeps the first run's control message: {record:?}"
        );
    }
}
