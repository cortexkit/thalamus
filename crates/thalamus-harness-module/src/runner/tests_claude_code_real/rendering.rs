//! Real Claude Code 2.1.326 tests of how the module's gateway renders each model request
//! from the plan in effect: the plan text Claude Code was launched with, found in the
//! request's `system` blocks, Claude Code's own per-turn `role: system` control message,
//! and where both stand from request to request. They use the parent module's rig.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_reads_and_resumes_a_deep_project_journal() {
    let mut rig = Rig::start("cc-deep-project").await;
    let mut binding = rig.binding("cc-deep");
    let project = rig.root.join("deep-segment-0123456789/".repeat(13));
    std::fs::create_dir_all(&project).unwrap();
    binding.set_folder(&project);
    let first = rig
        .turn(
            &binding,
            json!({"prompt":"[[script:cc-echo]] first deep turn", "send_id":"deep-first",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let reference = binding.session_ref().unwrap();
    assert!(rig.runner.stored_entry_index(&reference).unwrap().len() >= 2);
    let before = rig.requests().len();
    rig.restart().await;
    let second = rig
        .turn(
            &binding,
            json!({"prompt":"[[script:cc-echo]] second deep turn", "send_id":"deep-second",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    let requests = rig.requests();
    assert!(requests[before]["messages"]
        .to_string()
        .contains("first deep turn"));
    assert!(requests[before]["messages"]
        .to_string()
        .contains("second deep turn"));
}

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
pub(super) fn system_texts(request: &Value) -> Vec<String> {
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
pub(super) fn default_text_plan() -> Value {
    let mut plan = plan();
    for item in plan["system_text_items"].as_array_mut().unwrap() {
        item.as_object_mut().unwrap().remove("preset");
    }
    plan
}

/// The text a provider answers a preset-less system-text item with. It ends with a line
/// break and holds a blank line, so the test shows whether 2.1.318 sends the file's
/// bytes as they are or trims them.
pub(super) const DEFAULT_TEXT: &str = "A provider's default plan text.\n\nIt has two paragraphs.\n";

/// First test of the rendering: on a fresh launch and after a `--resume` relaunch (a
/// module restart stops Claude Code, and the next send resumes it), with the plan's own
/// system text and with a provider's default text, every main-thread request 2.1.318
/// sends carries exactly one `system` block whose text equals, byte for byte, what that
/// launch wrote to `--system-prompt-file`. The plan here never changes, so every launch
/// writes the first launch's text; after a change, a resume still sends that first text
/// ([`real_claude_code_resumes_with_its_first_launchs_system_text`]). The gateway finds
/// the plan text by that equality, so this is what it rests on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.326 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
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
        // A session's system text is fetched once, when its first send admits it.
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

/// First test of the rendering, recording where 2.1.318 places its per-turn
/// `role: system` control message (`{"role":"system","content":[],"output_config":{..}}`)
/// on a session's first run, on its tool-result steps, and on later runs, when a later
/// run selects another effort (`head_selection`), which the mod's `turn.step` hook sets
/// on each of that run's steps. A plan note joins that message where it stands right after
/// a run's starting user message, so the note's position is checked against what this
/// records.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.326 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_records_where_its_control_message_stands() {
    // The second run is at effort `high`; the third names none.
    let rig = Rig::start("real-claude-code-control-message").await;
    let binding = rig.binding("cc-control");
    let high = json!({"provider": "anthropic", "model": "claude-haiku-5-5", "variant": "high"});
    for (index, (prompt, model)) in [
        ("first run", model()),
        ("second run", high),
        ("third run", model()),
    ]
    .into_iter()
    .enumerate()
    {
        let status = rig
            .turn(
                &binding,
                json!({"prompt": format!("[[script:cc-echo]] {prompt}"), "send_id": format!("control-{index}"),
                    "model": model, "plan": plan()}),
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
            system
                .iter()
                .any(|(at, message)| *at == 1 && *message == first[0].1),
            "request {index} keeps the first run's control message: {record:?}"
        );
    }
}

/// The owner's note the model reads about a changed system text.
const SYSTEM_NOTE: &str = "The plan's system text changed: keep answers short.";

/// The system text a changed plan's provider answers.
pub(super) const CHANGED_TEXT: &str = "Changed Claude Code system";

/// [`plan`] offering the tools `tools` of the provider, with another identity (its
/// system-text item's params differ), so a refresh to it is a new plan.
pub(super) fn changed_plan(tools: &[&str]) -> Value {
    let mut plan = plan();
    plan["system_text_items"][0]["params"]["role"] = json!("changed");
    plan["composition"]["providers"] = json!([{
        "provider": "prefrontal-core",
        "tools": tools.iter().map(|name| json!({"name": name, "capabilities": ["prefrontal-core:knowhow.read/v1"]})).collect::<Vec<_>>(),
    }]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

/// Where the messages holding `text` stand in `request`.
fn holding(request: &Value, text: &str) -> Vec<usize> {
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .filter(|(_, message)| message.to_string().contains(text))
        .map(|(index, _)| index)
        .collect()
}

/// The names of the tools a request offers.
pub(super) fn tool_names(request: &Value) -> Vec<String> {
    request["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
        .collect()
}

/// The requests the stand-in received that carry `text`, in arrival order.
pub(super) fn carrying(rig: &Rig, text: &str) -> Vec<Value> {
    rig.requests()
        .into_iter()
        .filter(|request| request.to_string().contains(text))
        .collect()
}

/// First test of the rendering, for plan notes: a plan note on a run whose first
/// request carries Claude Code's control message (the run selects another effort, which
/// the mod's `turn.step` hook sets, so 2.1.318 puts one right after the run's prompt)
/// joins that message: the request holds one system message after the prompt, with the
/// control message's `output_config` and the note's text, it passes the gateway's provider
/// rules and reaches the model, and the run's tool-result step keeps that message as it
/// was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.326 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_joins_a_plan_note_to_its_control_message() {
    let rig = Rig::start("real-claude-code-note-joins-control").await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-note-control");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] first run", "send_id": "first",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), CHANGED_TEXT.into());
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": changed_plan(&["echo"]), "policy": "notes_until_rebuild",
                "generation": 1, "system_note": SYSTEM_NOTE}),
        )
        .await;
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] second run", "send_id": "second",
                "model": {"provider": "anthropic", "model": "claude-haiku-5-5", "variant": "high"}}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let second = carrying(&rig, "second run");
    assert_eq!(
        second.len(),
        2,
        "the second run's two steps reached the model"
    );
    let prompt = holding(&second[0], "second run")[0];
    let joined = second[0]["messages"][prompt + 1].clone();
    eprintln!("the message after the second run's prompt: {joined}");
    assert_eq!(
        joined,
        json!({"role": "system", "content": [{"type": "text", "text": SYSTEM_NOTE}],
            "output_config": {"effort": "high"}}),
        "the note joins the control message: {}",
        second[0]
    );
    assert_eq!(holding(&second[0], SYSTEM_NOTE), [prompt + 1]);
    // The tool-result step keeps the joined message where it stood, as it was.
    assert_eq!(second[1]["messages"][prompt + 1], joined, "{}", second[1]);
    assert_eq!(holding(&second[1], SYSTEM_NOTE), [prompt + 1]);
    for request in &second {
        assert!(
            system_texts(request).iter().any(|text| text == SYSTEM),
            "the system text stays until the reconcile point: {request}"
        );
        assert!(!request.to_string().contains(CHANGED_TEXT), "{request}");
    }
}

/// A plan change to both the system text and the tools waits for its reconcile point:
/// the next run's requests keep the system text and tools byte for byte, with the
/// owner's note after the run's prompt; a module restart with the tools change still
/// waiting keeps the tools (and the system text) as they were, and the request after it
/// rebuilds, up to the note, exactly the bytes sent before the restart, with the note
/// told once. A flush is the reconcile point: the next run's first request carries the
/// new system text and the new tools together, and no note.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.326 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_applies_system_text_and_tools_together_at_the_reconcile_point() {
    let mut rig = Rig::start("real-claude-code-reconcile-point").await;
    let mut gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-reconcile");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] first run", "send_id": "first",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let first = carrying(&rig, "first run").pop().unwrap();
    assert_eq!(tool_names(&first), ["echo"]);

    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), CHANGED_TEXT.into());
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": changed_plan(&["echo", "shout"]), "policy": "notes_until_rebuild",
                "generation": 1, "system_note": SYSTEM_NOTE}),
        )
        .await;
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");

    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] second run", "send_id": "second"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let second = carrying(&rig, "second run");
    assert_eq!(second.len(), 2, "{second:?}");
    for request in &second {
        assert_eq!(
            request["system"], first["system"],
            "the system text changed"
        );
        assert_eq!(request["tools"], first["tools"], "the tools changed");
        let prompt = holding(request, "second run")[0];
        assert_eq!(holding(request, SYSTEM_NOTE), [prompt + 1], "{request}");
        assert!(!request.to_string().contains(CHANGED_TEXT), "{request}");
    }
    let before_restart = second[1].clone();
    let note_at = holding(&before_restart, SYSTEM_NOTE)[0];

    // A deploy with the tools change still waiting.
    rig.restart().await;
    gateway = {
        drop(gateway);
        rig.through_gateway().await
    };
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] third run", "send_id": "third"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let third = carrying(&rig, "third run");
    assert_eq!(third.len(), 2, "{third:?}");
    for request in &third {
        assert_eq!(
            request["system"], first["system"],
            "after the restart: system"
        );
        assert_eq!(request["tools"], first["tools"], "after the restart: tools");
        assert_eq!(
            request["messages"].as_array().unwrap()[..=note_at],
            before_restart["messages"].as_array().unwrap()[..=note_at],
            "the request after the restart differs up to the note: {request}"
        );
        assert_eq!(holding(request, SYSTEM_NOTE), [note_at], "{request}");
    }

    // The flush is the reconcile point.
    rig.call(
        &binding,
        "session.flush_prefix",
        json!({"send_id": "flush"}),
    )
    .await;
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] fourth run", "send_id": "fourth"}),
        )
        .await;
    let reference = binding.session_ref().unwrap();
    let held: Vec<Vec<String>> = crate::claude_code::gateway::HELD
        .lock()
        .unwrap()
        .iter()
        .filter(|(session, _)| *session == reference)
        .map(|(_, body)| system_texts(&serde_json::from_slice(body).unwrap()))
        .collect();
    assert_eq!(
        status["state"],
        "completed",
        "{status}; held requests' system blocks: {held:?}; the launch wrote {:?}",
        launch_system_text(&rig, &reference)
    );
    let fourth = carrying(&rig, "fourth run");
    assert!(!fourth.is_empty());
    for request in &fourth {
        assert!(
            system_texts(request)
                .iter()
                .any(|text| text == CHANGED_TEXT),
            "the new system text: {request}"
        );
        assert!(
            !system_texts(request).iter().any(|text| text == SYSTEM),
            "{request}"
        );
        assert_eq!(tool_names(request), ["echo", "shout"], "the new tools");
        assert!(holding(request, SYSTEM_NOTE).is_empty(), "{request}");
    }
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    assert!(baseline["baseline"].get("pending").is_none(), "{baseline}");
    drop(gateway);
}

/// A model request with no `system` block equal to the text Claude Code sends for the
/// session's plan (here the gateway is told that text is another one) is held: nothing
/// reaches the model, the host stops the turn, and the run ends `error` naming the
/// missing plan text. Its send is not delivered again, and a subscriber sees the run's
/// end once, last.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.326 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_holds_a_request_without_its_plan_text() {
    let rig = Rig::start("real-claude-code-held").await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-held");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "get ready", "send_id": "ready", "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let sent_before = rig.requests().len();
    crate::claude_code::host::PLAN_TEXTS
        .lock()
        .unwrap()
        .insert(reference.clone(), "A text this launch never wrote".into());
    let mut watch = super::live::Watch::live(&rig, &binding).await;
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-echo]] held run", "send_id": "held"}),
        )
        .await;
    watch.until_ended(&rig, &run).await;
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    crate::claude_code::host::PLAN_TEXTS
        .lock()
        .unwrap()
        .remove(&reference);
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"]["reason"],
        crate::claude_code::gateway::PLAN_TEXT_MISSING,
        "{status}"
    );
    assert_eq!(
        rig.requests().len(),
        sent_before,
        "a held request reached the model"
    );
    // Nothing delivers the send again: no other run starts for it, and nothing more
    // reaches the model.
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    watch.until_ended(&rig, &run).await;
    assert_eq!(rig.requests().len(), sent_before);
    watch.each_once_and_ended_last(&run);
}

/// Deploying the rendering over a session whose requests a build before it sent as
/// Claude Code wrote them: the first run after the deploy, on the same model and effort,
/// sends every request byte for byte as that build would have (`system`, `tools` and
/// `messages` alike).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.326 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_renders_the_first_run_after_the_deploy_as_before() {
    let mut rig = Rig::start("real-claude-code-deploy-rendering").await;
    let mut gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-deploy-rendering");
    let reference = binding.session_ref().unwrap();
    crate::claude_code::host::AS_WRITTEN
        .lock()
        .unwrap()
        .insert(reference.clone());
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] before the deploy", "send_id": "before",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    crate::claude_code::host::AS_WRITTEN
        .lock()
        .unwrap()
        .remove(&reference);
    let forwarded = || -> Vec<(Vec<u8>, Vec<u8>)> {
        crate::claude_code::gateway::FORWARDED
            .lock()
            .unwrap()
            .iter()
            .filter(|(session, _, _)| *session == reference)
            .map(|(_, written, sent)| (written.clone(), sent.clone()))
            .collect()
    };
    let before = forwarded().len();
    assert_eq!(
        before, 2,
        "the build before the deploy sent the run's two steps"
    );

    rig.restart().await;
    gateway = {
        drop(gateway);
        rig.through_gateway().await
    };
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] after the deploy", "send_id": "after"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let after = forwarded();
    assert_eq!(
        after.len(),
        before + 2,
        "the run's two steps after the deploy"
    );
    for (written, sent) in &after[before..] {
        assert_eq!(
            String::from_utf8_lossy(sent),
            String::from_utf8_lossy(written),
            "a request after the deploy differs from the build before it"
        );
    }
    drop(gateway);
}

/// First test of the rendering, for a `--resume` on a changed plan: 2.1.318 sends the
/// session's first launch's system text after every `--resume` relaunch, whatever that
/// relaunch's `--system-prompt-file` holds (the plan's text changed twice, each change
/// applied, each followed by two module restarts), and the session file records that text
/// in its prompt snapshot, where the gateway reads it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.326 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_resumes_with_its_first_launchs_system_text() {
    let mut rig = Rig::start("real-claude-code-resume-system").await;
    let binding = rig.binding("cc-resume-system");
    let reference = binding.session_ref().unwrap();
    let texts = ["Text A of the first launch", "Text B", "Text C"];
    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), texts[0].into());
    let mut seen = Vec::new();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "turn 0", "send_id": "t0", "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    seen.push((
        "fresh",
        launch_system_text(&rig, &reference),
        rig.requests().last().map(system_texts),
    ));
    for (index, text) in texts.iter().enumerate().skip(1) {
        rig.provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), (*text).into());
        let mut changed = plan();
        changed["system_text_items"][0]["params"]["role"] = json!(format!("role-{index}"));
        let reply = rig
            .call(
                &binding,
                "session.refresh",
                json!({"plan": changed, "policy": "immediately", "generation": index}),
            )
            .await;
        assert_eq!(reply["accepted_generation"], index, "{reply}");
        for round in 0..2 {
            rig.restart().await;
            let status = rig
                .turn(
                    &binding,
                    json!({"prompt": format!("turn {index}.{round}"), "send_id": format!("t{index}-{round}")}),
                )
                .await;
            assert_eq!(status["state"], "completed", "{status}");
            seen.push((
                "after --resume",
                launch_system_text(&rig, &reference),
                rig.requests().last().map(system_texts),
            ));
        }
    }
    for (when, launched, sent) in &seen {
        eprintln!("{when}: launch file {launched:?}; sent {sent:?}");
    }
    // Every launch, the fresh one and each `--resume`, sends the first launch's text as
    // its one plan-text block, whatever the relaunch's own file says.
    for (when, launched, sent) in &seen {
        let sent = sent.as_ref().expect("a request reached the model");
        assert_eq!(
            sent.iter().filter(|text| *text == texts[0]).count(),
            1,
            "{when} (file {launched:?}): {sent:?}"
        );
        assert!(
            !sent.iter().any(|text| texts[1..].contains(&text.as_str())),
            "{when}: {sent:?}"
        );
    }
    // That text is the session file's own record, its prompt snapshot, which the
    // module's session-file reader finds.
    let file = session_folder(&rig, &reference);
    let Some(super::super::store::harness_content::ContentLocator::ClaudeCode {
        file: path, ..
    }) = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.content_locator())
        .unwrap()
    else {
        panic!("a Claude Code session names its session file");
    };
    assert!(path.starts_with(&file));
    let mut journal = crate::claude_code::journal::Journal::new(&path);
    journal.refresh().unwrap();
    assert_eq!(
        journal.prompt_snapshot(),
        Some(Some(&[texts[0].to_owned()][..])),
        "the prompt snapshot the session file holds"
    );
}
