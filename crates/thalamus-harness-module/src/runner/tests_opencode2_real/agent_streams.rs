//! Agent streams on a real OpenCode 2 server: a head streamed to a stand-in session
//! door while it runs turns with a shell call and an edit, deleted from the server, and
//! rebuilt from its stream through OpenCode's import; and a turn that completes while the
//! door answers nothing.
use super::{model, plan, Rig};
use crate::agent_streams::producer::LiveHosts;
use crate::agent_streams::restore::ImportHost;
use crate::agent_streams::round_trip::{Listed, Streaming};
use crate::agent_streams::stand_in::StandInDoor;
use crate::agent_streams::{note, Change, Pacing};
use crate::runner::store::harness_content::ContentLocator;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_agent_data_freeze_blocks_send_until_abort() {
    let rig = Rig::start("move-freeze-opencode2").await;
    let binding = rig.binding("ses_move_freeze");
    let first = rig
        .turn(
            &binding,
            json!({"prompt":"First turn", "send_id":"first", "model":model(),
        "plan":plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    crate::agent_streams::round_trip::check_move_cut(
        &rig.runner,
        &binding,
        "opencode2-session",
        Arc::new(LiveHosts {
            opencode2: Some(rig.running.host().clone()),
            claude_code_version: None,
        }),
    )
    .await;
    let after = rig
        .turn(&binding, json!({"prompt":"After abort", "send_id":"after"}))
        .await;
    assert_eq!(after["state"], "completed", "{after}");
}

/// A rig whose stand-in tool provider answers `bash` and `edit` calls.
async fn rig(label: &str) -> Rig {
    let rig = Rig::start(label).await;
    for (tool, text) in [("bash", "PROBE_TOOL"), ("edit", "EDITED notes.txt")] {
        rig.provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), tool.into()),
            json!({"content": [{"type": "text", "text": text}]}),
        );
    }
    rig
}

/// The OpenCode 2 session the runner hosts `reference` on.
fn native(rig: &Rig, reference: &str) -> String {
    match rig.runner.session(reference).unwrap().unwrap().content {
        Some(ContentLocator::Opencode2 { session, .. }) => session,
        other => panic!("no OpenCode 2 locator: {other:?}"),
    }
}

/// The newest model request whose body holds `text`, as the JSON text it arrived as.
fn sent_with(rig: &Rig, text: &str) -> String {
    rig.raw_captures()
        .into_iter()
        .rev()
        .map(|(_, _, body)| body)
        .find(|body| body.contains(text))
        .unwrap_or_else(|| panic!("no request held {text:?}"))
}

/// An export with what OpenCode's import may change taken out: the session's slug,
/// project, `location`, `subpath` and update time (the import's own write time), and each
/// message's `seq` and update time.
fn comparable(export: &[u8]) -> Value {
    let mut export: Value = serde_json::from_slice(export).unwrap();
    if let Some(info) = export["info"].as_object_mut() {
        for key in ["slug", "projectID", "location", "subpath"] {
            info.remove(key);
        }
        if let Some(Value::Object(time)) = info.get_mut("time") {
            time.remove("updated");
        }
    }
    for message in export["messages"].as_array_mut().into_iter().flatten() {
        if let Some(message) = message.as_object_mut() {
            message.remove("seq");
            if let Some(Value::Object(time)) = message.get_mut("time") {
                time.remove("updated");
            }
        }
    }
    export
}

/// The session's export once its stream holds all of it. OpenCode edits a finished
/// message for its own bookkeeping shortly after the run ends, so the stream is brought up
/// to date and the session exported again until two exports either side of that agree.
async fn settled_export(
    client: &thalamus_harness_opencode::v2::Client,
    native: &str,
    reference: &str,
    streaming: &mut Streaming,
) -> bytes::Bytes {
    let mut last = client.session_export(native).await.unwrap().unwrap();
    for _ in 0..20 {
        // As the OpenCode 2 driver notes a run's end.
        note(reference, Change::RunEnded);
        streaming.settle().await;
        let now = client.session_export(native).await.unwrap().unwrap();
        if now == last {
            return now;
        }
        last = now;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("the session kept changing after its run ended");
}

/// A real OpenCode 2 head streamed while it runs four turns, one with a shell call and
/// one with an edit, then deleted from the server and rebuilt from its stream through
/// OpenCode's import. The exports of the original and the rebuilt session are equal apart
/// from what an import renumbers or re-homes, and the model request the rebuilt session
/// sends next is byte for byte the one the original sent for the same prompt.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_session_is_rebuilt_exactly_from_its_stream() {
    let rig = rig("agent-streams-opencode2").await;
    let binding = rig.binding("ses_agentstream");
    let reference = binding.session_ref().unwrap();
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "Say hello.", "send_id": "t1", "model": model(),
                "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let native = native(&rig, &reference);
    let host = rig.running.host().clone();
    let listed = Listed::new(&rig.runner, &[&reference]);
    let mut streaming = Streaming::start(
        listed,
        Arc::new(LiveHosts {
            opencode2: Some(host.clone()),
            claude_code_version: None,
        }),
    );
    streaming.settle().await;
    for (send, prompt) in [
        ("t2", "TOOL_TURN Run the probe."),
        ("t3", "EDIT_TURN Edit the notes."),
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
        .filter(|(module, _)| module == "aft")
        .filter_map(|(_, body)| body["name"].as_str().map(str::to_owned))
        .filter(|name| name == "bash" || name == "edit")
        .collect();
    assert_eq!(ran, ["bash", "edit"], "the shell call and the edit ran");
    let client = host.running_client().await.unwrap();
    let original = settled_export(&client, &native, &reference, &mut streaming).await;
    // The stream stops here: what the session holds now is what it must come back as.
    streaming.stop();
    let fifth = json!({"prompt": "Fifth turn.", "send_id": "t5"});
    let before = rig.turn(&binding, fifth).await;
    assert_eq!(before["state"], "completed", "{before}");
    let sent_before = sent_with(&rig, "Fifth turn.");
    let requests = rig.raw_captures().len();

    client.remove(&native).await.unwrap();
    assert!(client.session(&native).await.unwrap().is_none());
    streaming
        .restore(&reference, Some(host.clone() as Arc<dyn ImportHost>))
        .await;
    let rebuilt = client.session_export(&native).await.unwrap().unwrap();
    assert_eq!(
        comparable(&rebuilt),
        comparable(&original),
        "original: {}\nrebuilt: {}",
        String::from_utf8_lossy(&original),
        String::from_utf8_lossy(&rebuilt)
    );
    let again = json!({"prompt": "Fifth turn.", "send_id": "t5-again"});
    let after = rig.turn(&binding, again).await;
    assert_eq!(after["state"], "completed", "{after}");
    assert!(
        rig.raw_captures().len() > requests,
        "no new request went out"
    );
    assert_eq!(sent_with(&rig, "Fifth turn."), sent_before);
    rig.running.shutdown().await;
}

/// A head's turn completes in its normal time while the producer is held inside a call to
/// a session door that never answers: the producer works on its own task with the module's
/// own store, and the host only notes a change to it. The turn's time is measured against
/// the turn before it, taken with no producer running.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_turn_never_waits_on_a_stalled_stream() {
    let rig = rig("agent-streams-stalled-door").await;
    let binding = rig.binding("ses_stalled");
    let reference = binding.session_ref().unwrap();
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "Say hello.", "send_id": "s1", "model": model(),
                "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let started = Instant::now();
    let plain = rig
        .turn(
            &binding,
            json!({"prompt": "TOOL_TURN Unstreamed.", "send_id": "s2"}),
        )
        .await;
    assert_eq!(plain["state"], "completed", "{plain}");
    let unstreamed = started.elapsed();

    let door = Arc::new(StandInDoor::uploading());
    for method in [
        "session.offsets",
        "session.digest",
        "session.read",
        "session.admit",
        "session.cover",
        "session.checkpoint",
        "session.trim",
    ] {
        door.stall(method);
    }
    let _producer = crate::agent_streams::producer::spawn(crate::agent_streams::producer::Parts {
        store: rig.store.clone(),
        door: door.clone(),
        heads: Listed::new(&rig.runner, &[&reference]),
        hosts: Arc::new(LiveHosts {
            opencode2: Some(rig.running.host().clone()),
            claude_code_version: None,
        }),
        pacing: Pacing::default(),
        restored: false,
        naming: crate::agent_streams::ContainerNaming::SessionRef,
        stops: Arc::new(|_| {}),
    })
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while door.held() == 0 {
        assert!(
            Instant::now() < deadline,
            "the producer never reached the door"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let started = Instant::now();
    let stalled = rig
        .turn(
            &binding,
            json!({"prompt": "EDIT_TURN Streamed.", "send_id": "s3"}),
        )
        .await;
    let streamed = started.elapsed();
    assert_eq!(stalled["state"], "completed", "{stalled}");
    assert!(door.held() > 0, "the door answered during the turn");
    assert!(
        streamed <= unstreamed * 3 + Duration::from_secs(5),
        "the turn took {streamed:?} with the door stalled, {unstreamed:?} without a producer"
    );
    rig.running.shutdown().await;
}
