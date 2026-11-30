//! Agent streams on real Claude Code: a session's file streamed to a stand-in
//! session door while it runs turns with a plan tool call and an edit, then, with Claude
//! Code stopped, deleted and rebuilt from the stream for Claude Code to resume.
use super::{model, plan, Rig};
use crate::agent_streams::round_trip::{FileHosts, Listed, Streaming};
use crate::runner::store::harness_content::ContentLocator;
use serde_json::{json, Value};
use std::sync::Arc;

const EDIT: &str = "mcp__thalamus__edit";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_agent_data_freeze_blocks_send_until_abort() {
    let rig = Rig::start_with("move-freeze-claude-code", None, &json!({})).await;
    let binding = rig.binding("cc-move-freeze");
    let first = rig
        .turn(
            &binding,
            json!({"prompt":"First turn", "send_id":"first", "model":model(), "plan":plan()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    crate::agent_streams::round_trip::check_move_cut(
        &rig.runner,
        &binding,
        "claude-code-session",
        Arc::new(FileHosts(
            crate::claude_code::process::PINNED_VERSION.into(),
        )),
    )
    .await;
    let after = rig
        .turn(&binding, json!({"prompt":"After abort", "send_id":"after"}))
        .await;
    assert_eq!(after["state"], "completed", "{after}");
}

/// [`plan`] offering `edit` beside `echo`, both served by the plan's provider.
fn edit_plan() -> Value {
    let mut plan = plan();
    let tools: Vec<Value> = ["echo", "edit"]
        .iter()
        .map(|name| json!({"name": name, "capabilities": ["prefrontal-core:knowhow.read/v1"]}))
        .collect();
    plan["composition"]["providers"] = json!([{"provider": "prefrontal-core", "tools": tools}]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

/// The model request bodies the stand-in received, exactly as it recorded their text.
fn sent(rig: &Rig) -> Vec<String> {
    let text = std::fs::read_to_string(rig.out.join("requests.jsonl")).unwrap();
    text.lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|entry| entry["kind"] == "main")
        .filter_map(|entry| entry["body"].as_str().map(str::to_owned))
        .collect()
}

/// The newest model request whose body holds `text`.
fn sent_with(rig: &Rig, text: &str) -> String {
    sent(rig)
        .into_iter()
        .rev()
        .find(|body| body.contains(text))
        .unwrap_or_else(|| panic!("no request held {text:?}"))
}

/// A real Claude Code 2.1.318 session streamed while it runs four turns, one with a plan
/// tool call and one with an edit. With Claude Code stopped, the session file is what the
/// stream rebuilds, byte for byte. Claude Code resumes it and takes a fifth turn; stopped
/// again, the file is deleted and rebuilt from the stream, byte for byte the file before the
/// fifth turn, and the rebuilt session's request for the same fifth prompt is byte for byte
/// the one sent before the deletion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_session_file_is_rebuilt_exactly_from_its_stream() {
    let plans = json!({"cc-edit": [
        {"text": "Editing.", "tools": [{"name": EDIT,
            "input": {"file_path": "notes.txt", "old_string": "draft", "new_string": "final"}}]},
        {"text": "Edited the notes."},
    ]});
    let mut rig = Rig::start_with("agent-streams-claude-code", None, &plans).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "edit".into()),
        json!({"content": [{"type": "text", "text": "EDITED notes.txt"}]}),
    );
    let binding = rig.binding("cc-agent-stream");
    let reference = binding.session_ref().unwrap();
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo please", "send_id": "t1",
                "model": model(), "plan": edit_plan()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let file = match rig.runner.session(&reference).unwrap().unwrap().content {
        Some(ContentLocator::ClaudeCode { file, .. }) => file,
        other => panic!("no Claude Code locator: {other:?}"),
    };
    let listed = Listed::new(&rig.runner, &[&reference]);
    let mut streaming = Streaming::start(
        listed.clone(),
        Arc::new(FileHosts(
            crate::claude_code::process::PINNED_VERSION.into(),
        )),
    );
    streaming.settle().await;
    for (send, prompt) in [
        ("t2", "[[script:cc-edit]] edit the notes"),
        ("t3", "Third turn."),
        ("t4", "Fourth turn."),
    ] {
        let status = rig
            .turn(&binding, json!({"prompt": prompt, "send_id": send}))
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        streaming.settle().await;
    }
    let ran: Vec<String> = rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter_map(|(_, body)| body["name"].as_str().map(str::to_owned))
        .filter(|name| name == "echo" || name == "edit")
        .collect();
    assert_eq!(ran, ["echo", "edit"], "the plan tool call and the edit ran");

    // Claude Code stops, as it does when the module stops; its file then holds the whole
    // session, and the stream all of it.
    rig.restart().await;
    listed.set_runner(&rig.runner);
    streaming.settle().await;
    let original = std::fs::read(&file).unwrap();
    assert!(
        streaming.replay(&reference).file == original,
        "the stream doesn't rebuild the session file"
    );
    streaming.stop();

    let fifth = json!({"prompt": "Fifth turn.", "send_id": "t5"});
    let before = rig.turn(&binding, fifth).await;
    assert_eq!(before["state"], "completed", "{before}");
    let sent_before = sent_with(&rig, "Fifth turn.");
    let requests = sent(&rig).len();
    rig.restart().await;
    listed.set_runner(&rig.runner);

    std::fs::remove_file(&file).unwrap();
    streaming.restore(&reference, None).await;
    assert!(
        std::fs::read(&file).unwrap() == original,
        "the rebuilt file differs from the one the stream ended on"
    );
    let again = json!({"prompt": "Fifth turn.", "send_id": "t5-again"});
    let after = rig.turn(&binding, again).await;
    assert_eq!(after["state"], "completed", "{after}");
    assert!(sent(&rig).len() > requests, "no new request went out");
    assert_eq!(sent_with(&rig, "Fifth turn."), sent_before);
}
