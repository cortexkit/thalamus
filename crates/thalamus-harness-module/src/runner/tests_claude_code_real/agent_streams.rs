//! Agent streams on real Claude Code: a session's file streamed to a stand-in
//! session door while it runs turns with a plan tool call and an edit, then, with Claude
//! Code stopped, deleted and rebuilt from the stream for Claude Code to resume.
use super::{model, plan, real_claude_version, Rig};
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
        Arc::new(FileHosts(real_claude_version().into())),
    )
    .await;
    let after = rig
        .turn(&binding, json!({"prompt":"After abort", "send_id":"after"}))
        .await;
    assert_eq!(after["state"], "completed", "{after}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_move_preserves_next_request_except_device_id() {
    claude_move_and_return(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a move-proven Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_move_with_registered_name_preserves_next_request() {
    claude_move_and_return(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_rebuilds_after_return_preserving_request_except_device_id() {
    claude_move_and_return(true, false).await;
}

async fn claude_move_and_return(rebuild: bool, named: bool) {
    claude_move_with_backup(rebuild, named, None).await;
}

use crate::agent_streams::round_trip::RestoreStory;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_restored_open_copy_allows_the_move_back() {
    claude_move_with_backup(true, false, Some(RestoreStory::WasOpen)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_restored_closed_copy_opens_with_its_new_history() {
    claude_move_with_backup(true, false, Some(RestoreStory::WasClosed)).await;
}

async fn claude_move_with_backup(rebuild: bool, named: bool, story: Option<RestoreStory>) {
    use crate::agent_data::receive::FileHost;
    use crate::agent_streams::round_trip::{
        change_cwd_for_measurement, check_move_ride, check_running_move, for_agent_move,
        queue_move_ride, StreamMove, MOVE_RIDE,
    };
    use crate::claude_code::process::session_file;
    use crate::runner::host::Host;

    let mut a = Rig::start_with("cc-move-source", None, &json!({})).await;
    let b = Rig::start_with("cc-move-receiver", None, &json!({})).await;
    let c = Rig::start_with("cc-move-cwd-control", None, &json!({})).await;
    let with_ride = !rebuild && !named;
    let _gateways = if with_ride {
        Some((
            a.through_gateway().await,
            b.through_gateway().await,
            c.through_gateway().await,
        ))
    } else {
        None
    };
    let from = for_agent_move(a.binding("cc-cross-folder"));
    let to = for_agent_move(b.binding("cc-cross-folder"));
    let reference = from.session_ref().unwrap();
    let name = named.then_some(from.identity.session.as_str());
    assert_eq!(to.session_ref().unwrap(), reference);
    let old_folder = from.project_root().unwrap();
    let new_folder = to.project_root().unwrap();
    let mut control = c.binding("cc-cross-folder");
    control.set_folder(new_folder);
    let control = for_agent_move(control);
    assert_ne!(old_folder, new_folder);
    let mut surface = plan();
    if with_ride {
        surface["senders"] = json!([{"module":"magic-context"}]);
    }
    for (send, prompt) in [
        ("t1", "Start the conversation."),
        ("t2", "Keep this context."),
    ] {
        let mut params = json!({"send_id":send,"prompt":prompt});
        if send == "t1" {
            params["model"] = model();
            params["plan"] = surface.clone();
        } else if with_ride {
            queue_move_ride(&a.runner, &from, "move-ride", MOVE_RIDE).await;
            params["prompt"] = json!("[[script:cc-echo]] Call echo before the move.");
        }
        let done = if !rebuild && send == "t1" {
            // Hold a plain answer so the refusal names the run rather than a tool call.
            params["prompt"] = json!(format!("[[script:slowfinal]] {prompt}"));
            let run = a.start_run(&from, params).await;
            a.wait_for_request(prompt).await;
            check_running_move(
                &a.runner,
                "claude-code-session",
                name.unwrap_or(&reference),
                &run,
            )
            .await;
            a.release("release");
            super::settle(&a.runner, &from, &run, 120).await
        } else {
            a.turn(&from, params).await
        };
        assert_eq!(done["state"], "completed", "{done}");
    }
    if with_ride {
        check_move_ride(&a.runner, &from, "move-ride").await;
    }
    let before = a.runner.session(&reference).unwrap().unwrap();
    assert!(crate::agent_streams::is_agent_head(&before));
    let ends = run_ends(&a, &from).await;
    let Some(ContentLocator::ClaudeCode { file, session }) = before.content.as_ref() else {
        panic!("missing source journal")
    };
    let id = uuid::Uuid::parse_str(session).unwrap();
    let target = session_file(
        &b.root.join("claude-code/sessions").join(id.to_string()),
        new_folder,
        id,
    );
    let backup = a.root.join("store-backup");
    if story == Some(RestoreStory::WasOpen) {
        crate::agent_streams::round_trip::back_up_store(&a.root, &backup);
    }
    let mut cut =
        StreamMove::export(&a.runner, &reference, name, "claude-code-session", rebuild).await;
    // Claude Code has written the lines it adds as it ends, so its file stays as it was cut.
    assert!(a.host.running_processes().is_empty());
    let original = std::fs::read(file).unwrap();
    assert!(String::from_utf8_lossy(&original).contains(old_folder.to_str().unwrap()));
    cut.receive(
        &b.runner,
        &b.root,
        new_folder,
        FileHost::ClaudeCode(b.host.clone()),
        &target,
        true,
    )
    .await;
    assert!(std::fs::read(&target).unwrap() == original);
    cut.restart_receiver(&b.runner).await;

    let control_target = session_file(
        &c.root.join("claude-code/sessions").join(id.to_string()),
        new_folder,
        id,
    );
    cut.receive(
        &c.runner,
        &c.root,
        new_folder,
        FileHost::ClaudeCode(c.host.clone()),
        &control_target,
        false,
    )
    .await;
    change_cwd_for_measurement(&control_target, old_folder, new_folder);
    advance_mock_ids(&a, &[&b, &c]).await;

    for (rig, binding) in [(&b, &to), (&c, &control)] {
        let started = rig
            .call(
                binding,
                "harness.host_start",
                json!({"send_id":"start-moved","plan":surface,"model":model()}),
            )
            .await;
        assert_eq!(started["started"], true, "{started}");
        rig.call(
            binding,
            "session.adopt",
            json!({"send_id":"adopt-moved","plan":surface}),
        )
        .await;
    }
    let after = b.runner.session(&reference).unwrap().unwrap();
    assert_eq!(after.lineage, before.lineage);
    assert_eq!(run_ends(&b, &to).await, ends);
    assert_eq!(after.project_root, new_folder.to_str().unwrap());
    assert_eq!(
        after.host.unwrap().native_id,
        before.host.unwrap().native_id
    );

    if rebuild {
        for (rig, binding) in [(&b, &to), (&c, &control)] {
            let done = rig
                .turn(
                    binding,
                    json!({"send_id":"away","prompt":"A turn on the other computer."}),
                )
                .await;
            assert_eq!(done["state"], "completed", "{done}");
        }
        let appended = std::fs::read(&target).unwrap();
        assert_eq!(
            cut.file_tail(&b.runner).await,
            appended.strip_prefix(original.as_slice()).unwrap()
        );
        advance_mock_ids(&b, &[&a]).await;
    }
    if let Some(story) = story {
        use crate::agent_data::receive::{test_root, Receiver, TestInventory};
        use crate::agent_streams::round_trip::{
            append_return, back_up_store, check_restored_chat, whole_chat,
        };
        const RETURN: &str = "f5dd0b926aba4700a6389615b5e43a90";
        cut.release(&a.runner, None).await;
        cut.stop_source();
        if story == RestoreStory::WasClosed {
            back_up_store(&a.root, &backup);
        } else {
            use_claude_backup(&mut a, &backup).await;
            check_restored_chat(&a.runner, &from, cut.door(), None, story).await;
        }
        let state = b.runner.move_snapshot_with_source_for_test(
            &reference,
            Some(crate::runner_snapshot::Source {
                agent_id: "agent-1".into(),
                harness: "claude-code".into(),
                host_version: real_claude_version().into(),
            }),
        );
        let end = cut.door().records(&reference).last().unwrap().1;
        let end = append_return(
            cut.door(),
            &reference,
            end,
            crate::agent_streams::frame::Kind::FileSnapshot,
            &std::fs::read(&target).unwrap(),
            &state,
        )
        .await;
        cut.door().seal_for_move(RETURN, &reference, end);
        let inventory = TestInventory {
            roots: vec![test_root(old_folder, "bound")],
            resolves: "the-project",
        };
        a.runner.set_move_receiver(
            Receiver::new(&a.root, cut.door().clone(), Arc::new(inventory), None)
                .with_file_hosts(None, Some(FileHost::ClaudeCode(a.host.clone()))),
        );
        for op in [
            "agent_data.diverged",
            "agent_data.import",
            "agent_data.activate",
        ] {
            let reply = a
                .runner
                .agent_data(cut.request_at(op, RETURN))
                .await
                .unwrap();
            if op == "agent_data.diverged" {
                assert_eq!(reply["refs"][0]["state"], "at_cut");
            }
        }
        adopt_moved(&a, &from).await;
        let said = whole_chat(&a.runner, &from).await;
        assert_eq!(said, whole_chat(&b.runner, &to).await);
        if story == RestoreStory::WasClosed {
            use_claude_backup(&mut a, &backup).await;
            check_restored_chat(&a.runner, &from, cut.door(), None, story).await;
            assert_eq!(whole_chat(&a.runner, &from).await, said);
        }
        return;
    }
    cut.return_copy(
        &a.runner,
        &from,
        &a.root,
        FileHost::ClaudeCode(a.host.clone()),
        file,
        rebuild.then_some((b.runner.as_ref(), target.as_path())),
    )
    .await;
    if rebuild {
        let started = a
            .call(
                &from,
                "harness.host_start",
                json!({"send_id":"start-returned","plan":surface,"model":model()}),
            )
            .await;
        assert_eq!(started["started"], true, "{started}");
        a.call(
            &from,
            "session.adopt",
            json!({"send_id":"adopt-returned","plan":surface}),
        )
        .await;
    }
    let next = "What comes after the move?";
    for (rig, binding) in [(&a, &from), (&b, &to), (&c, &control)] {
        let done = rig
            .turn(binding, json!({"send_id":"after-move","prompt":next}))
            .await;
        assert_eq!(done["state"], "completed", "{done}");
    }
    assert!(std::fs::metadata(&target).unwrap().len() > original.len() as u64);
    crate::agent_streams::round_trip::check_move_billing_root(
        &b.host.billing().roots_file(),
        "claude-code",
        &reference,
        original.len() as u64,
        named,
    );
    let actual = sent_with(&b, next);
    if with_ride {
        assert_eq!(actual.matches(MOVE_RIDE).count(), 1, "{actual}");
    }
    assert!(
        !actual.contains(old_folder.to_str().unwrap()),
        "the source working folder reached the model"
    );
    assert_only_device_id_differs(&actual, &sent_with(&a, next));
    assert_only_device_id_differs(&actual, &sent_with(&c, next));
}

async fn use_claude_backup(rig: &mut Rig, backup: &std::path::Path) {
    (rig.store, rig.ledger) = crate::tests::open(&backup.join("store.db"));
    assert!(crate::agent_streams::bring_back::prepare(&rig.store, true).unwrap());
    rig.reopen().await;
}

/// Which message ends which run, as a reader is told.
async fn run_ends(rig: &Rig, binding: &super::super::Binding) -> Vec<(Value, Value)> {
    let page = rig
        .call(binding, "session.read", json!({"limit": 50}))
        .await;
    let rows = page["messages"].as_array().unwrap().iter();
    let ends: Vec<_> = rows
        .filter(|row| row["run"]["final"] == true)
        .map(|row| (row["mid"].clone(), row["run"]["run_id"].clone()))
        .collect();
    assert_eq!(ends.len(), 2, "{page}");
    ends
}

async fn advance_mock_ids(source: &Rig, receivers: &[&Rig]) {
    for receiver in receivers {
        skip_mock_ids(receiver, used_mock_ids(source)).await;
    }
}

/// How many message IDs the stand-in of `rig` has gone through.
fn used_mock_ids(rig: &Rig) -> usize {
    let sent = std::fs::read_to_string(rig.out.join("requests.jsonl")).unwrap();
    sent.lines().count()
}

/// Have the stand-in of `receiver` leave out its next `count` message IDs.
async fn skip_mock_ids(receiver: &Rig, count: usize) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // The stand-in generates message IDs from its HTTP request counter. Even a GET
    // that returns 404 advances that counter without adding messages to a session.
    // This keeps a resumed turn from reusing an ID already in the imported journal.
    for _ in 0..count {
        let mut socket = tokio::net::TcpStream::connect(("127.0.0.1", receiver.port))
            .await
            .unwrap();
        socket
            .write_all(
                b"GET /reserve-message-id HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        let mut reply = Vec::new();
        socket.read_to_end(&mut reply).await.unwrap();
        assert!(reply.starts_with(b"HTTP/1.1 404"));
    }
}

fn assert_only_device_id_differs(left: &str, right: &str) {
    fn split(body: &str) -> (&str, &str, String) {
        let parsed: Value = serde_json::from_str(body).unwrap();
        let user: Value =
            serde_json::from_str(parsed["metadata"]["user_id"].as_str().unwrap()).unwrap();
        let id = user["device_id"].as_str().unwrap();
        assert_eq!(id.len(), 64);
        assert!(id.bytes().all(|byte| byte.is_ascii_hexdigit()));
        let marker = format!(r#"\"device_id\":\"{id}\""#);
        let (prefix, suffix) = body
            .split_once(&marker)
            .expect("CLI device_id field in the raw request");
        assert!(!suffix.contains(&marker));
        (prefix, suffix, id.to_owned())
    }
    let (left_before, left_after, left_id) = split(left);
    let (right_before, right_after, right_id) = split(right);
    assert_ne!(
        left_id, right_id,
        "each isolated device has its own CLI metadata"
    );
    assert_eq!(
        (left_before, left_after),
        (right_before, right_after),
        "all other request bytes must match"
    );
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

/// A real Claude Code session streamed while it runs four turns, one with a plan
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
        Arc::new(FileHosts(real_claude_version().into())),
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

/// A quick session on real Claude Code whose starter asked for a backup. Its file is lost
/// and comes back by itself, and its next request is byte for byte the one it would have
/// sent without the loss.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_quick_session_comes_back_by_itself() {
    use crate::agent_streams::round_trip::{backed_up, comes_back_by_itself};

    let mut rig = Rig::start_with("cc-comes-back", None, &json!({})).await;
    let binding = rig.binding("cc-quick");
    let reference = binding.session_ref().unwrap();
    for (send, prompt) in [("t1", "First turn."), ("t2", "Second turn.")] {
        let mut params = json!({"prompt": prompt, "send_id": send});
        if send == "t1" {
            params["model"] = model();
            params["plan"] = plan();
            params["retention_policy"] = backed_up();
        }
        let done = rig.turn(&binding, params).await;
        assert_eq!(done["state"], "completed", "{done}");
    }
    let record = rig.runner.session(&reference).unwrap().unwrap();
    assert!(!crate::agent_streams::is_agent_head(&record));
    let Some(ContentLocator::ClaudeCode { file, .. }) = record.content else {
        panic!("no Claude Code locator")
    };
    rig.restart().await;
    let mut streaming = Streaming::start(
        Listed::new(&rig.runner, &[&reference]),
        Arc::new(FileHosts(real_claude_version().into())),
    );
    streaming.settle().await;
    streaming.stop();
    let original = std::fs::read(&file).unwrap();

    let before = rig
        .turn(&binding, json!({"prompt": "Third turn.", "send_id": "t3"}))
        .await;
    assert_eq!(before["state"], "completed", "{before}");
    let sent_before = sent_with(&rig, "Third turn.");
    let requests = sent(&rig).len();
    rig.restart().await;

    std::fs::remove_file(&file).unwrap();
    comes_back_by_itself(&rig.runner, &binding, &streaming.door, None).await;
    assert!(std::fs::read(&file).unwrap() == original);
    let after = rig
        .turn(
            &binding,
            json!({"prompt": "Third turn.", "send_id": "t3-again"}),
        )
        .await;
    assert_eq!(after["state"], "completed", "{after}");
    assert!(sent(&rig).len() > requests, "no new request went out");
    assert_eq!(sent_with(&rig, "Third turn."), sent_before);
}

/// The computer of a quick session is lost, and its store comes back on a computer whose user
/// has another home folder. The store is older than the session's stream. The session waits for
/// its folder, comes back whole in this computer's places, and goes on there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_session_comes_back_on_another_computer() {
    comes_back_elsewhere(false, false).await;
}

/// The same for an agent's chat that had come to the lost computer by a move. What was counted
/// where it came from stays behind the same limit. It can move on afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_moved_session_comes_back_on_another_computer() {
    comes_back_elsewhere(true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_follows_folder_then_moves_to_another_computer() {
    comes_back_elsewhere(true, true).await;
}

/// Start and adopt the chat that a move brought to `rig`.
async fn adopt_moved(rig: &Rig, binding: &super::super::Binding) {
    let start = json!({"send_id": "start-moved", "plan": plan(), "model": model()});
    let started = rig.call(binding, "harness.host_start", start).await;
    assert_eq!(started["started"], true, "{started}");
    let adopt = json!({"send_id": "adopt-moved", "plan": plan()});
    rig.call(binding, "session.adopt", adopt).await;
}

async fn comes_back_elsewhere(moved: bool, follows_folder: bool) {
    use crate::agent_data::receive::FileHost;
    use crate::agent_streams::round_trip::{
        back_up_store, backed_up, billed, comes_back_on_another_computer, whole_chat, NewComputer,
    };
    use crate::agent_streams::round_trip::{for_agent_move, keep_for_billing, StreamMove};
    use crate::claude_code::process::session_file;

    let homes = crate::tests::scratch::scratch("cc-other-computer");
    let mut old = Rig::start_at(homes.join("lost-user"), None, &json!({})).await;
    let bound = |rig: &Rig| match rig.binding("cc-restored") {
        chat if moved => for_agent_move(chat),
        chat => chat,
    };
    let mut there = bound(&old);
    let reference = there.session_ref().unwrap();
    // Where a move puts the chat of the native session `id` at `rig`.
    let target = |rig: &Rig, folder: &std::path::Path, id: &str| {
        let id = uuid::Uuid::parse_str(id).unwrap();
        let sessions = rig.root.join("claude-code/sessions");
        session_file(&sessions.join(id.to_string()), folder, id)
    };
    let mut first = json!({"prompt": "First turn.", "send_id": "t1"});
    let mut limit = None;
    let mut brought = None;
    if moved {
        let origin = Rig::start_at(homes.join("first-user"), None, &json!({})).await;
        let from = bound(&origin);
        let start = json!({"prompt": "On the first computer.", "send_id": "t0",
            "model": model(), "plan": plan()});
        let done = origin.turn(&from, start).await;
        assert_eq!(done["state"], "completed", "{done}");
        let record = origin.runner.session(&reference).unwrap().unwrap();
        let Some(ContentLocator::ClaudeCode { file, session }) = record.content else {
            panic!("no Claude Code locator")
        };
        let kind = "claude-code-session";
        let cut = StreamMove::export(&origin.runner, &reference, None, kind, true).await;
        let folder = there.project_root().unwrap();
        let host = FileHost::ClaudeCode(old.host.clone());
        let place = target(&old, folder, &session);
        cut.receive(&old.runner, &old.root, folder, host, &place, false)
            .await;
        adopt_moved(&old, &there).await;
        limit = Some(std::fs::metadata(&file).unwrap().len());
        brought = Some(cut);
        advance_mock_ids(&origin, &[&old]).await;
        origin.host.shutdown().await;
    } else {
        first["model"] = model();
        first["plan"] = plan();
        first["retention_policy"] = backed_up();
    }
    let first = old.turn(&there, first).await;
    assert_eq!(first["state"], "completed", "{first}");
    let new_root = homes.join("new-user/data");
    back_up_store(&old.root, &new_root);
    // The restored copy knows the folder of the time of the backup, not a later name.
    let old_folder = old
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .project_root;
    let kept = if moved {
        "claude-code-moved"
    } else {
        "claude-code"
    };
    keep_for_billing(&format!("{kept}/1-at-the-backup"), &old.root);

    // What comes after the backup: a question with its answer, a tool call, and a turn that
    // the person stopped.
    for (send, prompt) in [
        ("t2", "Second turn."),
        ("t3", "[[script:cc-echo]] call echo please"),
    ] {
        let done = old
            .turn(&there, json!({"prompt": prompt, "send_id": send}))
            .await;
        assert_eq!(done["state"], "completed", "{done}");
    }
    if follows_folder {
        let history = json!({"from_ordinal": 1, "limit": 4});
        let before = old.call(&there, "session.read", history.clone()).await;
        let before = before["messages"].as_array().unwrap();
        assert_eq!(before.len(), 4);
        let prior = sent_with(&old, "call echo please");
        let record = old.runner.session(&reference).unwrap().unwrap();
        let Some(ContentLocator::ClaudeCode { file, .. }) = record.content else {
            panic!("a running Claude Code chat has a journal");
        };
        let original = std::fs::read(&file).unwrap();
        let folder = there
            .project_root()
            .unwrap()
            .with_file_name("renamed-project");
        std::fs::rename(there.project_root().unwrap(), &folder).unwrap();
        there.set_folder(&folder);
        there.stamp.as_mut().unwrap().scope_epoch += 1;
        old.runner.set_follows_folder(true);
        let done = old
            .turn(
                &there,
                json!({"prompt": "After the folder rename.", "send_id": "renamed"}),
            )
            .await;
        assert_eq!(done["state"], "completed", "{done}");
        let moved = old.runner.session(&reference).unwrap().unwrap();
        let Some(ContentLocator::ClaudeCode { file: current, .. }) = moved.content else {
            panic!("the relocated chat has a journal");
        };
        assert_ne!(file, current);
        assert!(
            !file.exists(),
            "remove the old name after storing the new locator"
        );
        assert!(std::fs::read(&current).unwrap().starts_with(&original));
        assert_eq!(moved.project_root, folder.to_str().unwrap());
        let after = old.call(&there, "session.read", history).await;
        assert_eq!(after["messages"].as_array().unwrap(), before);
        let next = sent_with(&old, "After the folder rename.");
        super::super::assert_request_message_prefix(&prior, &next);
    }
    let held = json!({"prompt": "[[script:cc-hold]] start long", "send_id": "t4"});
    let run = old.start_run(&there, held).await;
    old.wait_started(&there, "t4").await;
    old.call(&there, "run.cancel", json!({"run_id": run})).await;
    let stopped = super::settle(&old.runner, &there, &run, 60).await;
    assert_ne!(stopped["state"], "completed", "{stopped}");
    old.restart().await;
    let versions = Arc::new(FileHosts(real_claude_version().into()));
    let door = match brought {
        Some(cut) => cut.go_on(&old.runner, versions).await,
        None => {
            let listed = Listed::new(&old.runner, &[&reference]);
            let mut streaming = Streaming::start(listed, versions);
            streaming.settle().await;
            streaming.stop();
            streaming.door.clone()
        }
    };
    let said = whole_chat(&old.runner, &there).await;
    let record = old.runner.session(&reference).unwrap().unwrap();
    let Some(ContentLocator::ClaudeCode { file, .. }) = record.content else {
        panic!("no Claude Code locator")
    };
    let original = std::fs::read(&file).unwrap();
    old.host.shutdown().await;
    old.watcher.abort();
    let old_root = old.root.clone();
    let used = used_mock_ids(&old);
    drop(old);
    keep_for_billing(&format!("{kept}/2-when-it-was-lost"), &old_root);
    std::fs::remove_dir_all(&old_root).unwrap();

    let new = Rig::start_at(new_root, None, &json!({})).await;
    skip_mock_ids(&new, used).await;
    let here = bound(&new);
    comes_back_on_another_computer(
        &new.runner,
        &here,
        &door,
        &NewComputer::default(),
        &old_folder,
    )
    .await;
    let record = new.runner.session(&reference).unwrap().unwrap();
    let Some(ContentLocator::ClaudeCode { file, session }) = &record.content else {
        panic!("no Claude Code locator")
    };
    assert!(
        file.starts_with(new.root.canonicalize().unwrap()),
        "{file:?}"
    );
    assert!(std::fs::read(file).unwrap() == original);
    assert_eq!(whole_chat(&new.runner, &here).await, said);
    assert!(sent(&new).is_empty(), "nothing was sent to the model");
    let manifest = new.root.join("claude-code/roots.json");
    let entry = billed(&manifest, &reference).expect("the session is on the billing list");
    assert_eq!(entry["imported_through_bytes"], json!(limit), "{entry}");

    let next = json!({"prompt": "Fifth turn.", "send_id": "t5"});
    let done = new.turn(&here, next).await;
    assert_eq!(done["state"], "completed", "{done}");
    let request = sent_with(&new, "Fifth turn.");
    for earlier in ["First turn.", "Second turn.", "echo: hi", "start long"] {
        assert!(request.contains(earlier), "{earlier}: {request}");
    }
    // Claude Code notes the folder it works in on each line it writes.
    let written = std::fs::read_to_string(file).unwrap();
    let line = written
        .lines()
        .rev()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|line| line["cwd"].is_string())
        .unwrap();
    assert_eq!(line["cwd"], record.project_root.as_str());
    assert!(!old_root.exists());
    keep_for_billing(&format!("{kept}/3-back-and-one-more-turn"), &new.root);
    if !moved {
        return;
    }

    let next = Rig::start_at(homes.join("next-user"), None, &json!({})).await;
    advance_mock_ids(&new, &[&next]).await;
    let last = bound(&next);
    let kind = "claude-code-session";
    let lost = door.stream(&reference);
    let cut = StreamMove::export_restored(&new.runner, &reference, kind, door.clone()).await;
    let went_on = door.stream(&reference);
    assert_eq!(went_on.0, lost.0);
    assert!(went_on.1.len() > lost.1.len() && went_on.1.starts_with(&lost.1));
    let whole = std::fs::read(file).unwrap();
    let folder = last.project_root().unwrap();
    let place = target(&next, folder, session);
    let host = FileHost::ClaudeCode(next.host.clone());
    cut.receive(&next.runner, &next.root, folder, host, &place, false)
        .await;
    assert!(std::fs::read(place).unwrap() == whole);
    adopt_moved(&next, &last).await;
    let words = json!({"prompt": "On the last computer.", "send_id": "t6"});
    let done = next.turn(&last, words).await;
    assert_eq!(done["state"], "completed", "{done}");
    let request = sent_with(&next, "On the last computer.");
    for earlier in ["On the first computer.", "Second turn.", "Fifth turn."] {
        assert!(request.contains(earlier), "{earlier}: {request}");
    }
}
