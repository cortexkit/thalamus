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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_moves_between_servers_and_renders_the_same_next_request() {
    opencode_move_and_return(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_rebuilds_after_return_and_renders_the_same_next_request() {
    opencode_move_and_return(true).await;
}

async fn opencode_move_and_return(rebuild: bool) {
    use crate::agent_data::receive::{test_root, Receiver, TestInventory};
    use crate::agent_streams::{producer, ContainerNaming};
    use cortexkit_role_agent_data::{errors::RefusalCode, request::Request};

    let source = rig("opencode-move-source").await;
    let receiver = rig("opencode-move-receiver").await;
    let astrocyte = Arc::new(super::Astrocyte {
        response: std::sync::Mutex::new(Ok(json!({"watermark_ms":null}))),
    });
    if rebuild {
        source
            .runner
            .enable_billing(&source.root, Some(astrocyte.clone()))
            .unwrap();
    }
    let binding = |rig: &Rig| {
        let mut binding = rig.binding("ses_move_across_folders");
        let stamp = binding.stamp.as_mut().unwrap();
        stamp.kind = subc_protocol::scope::ScopeKind::Head;
        stamp.owner_authorized = true;
        stamp.attributes.agent_id = Some("agent-1".into());
        stamp.project_id = Some("the-project".into());
        binding
    };
    let from = binding(&source);
    let to = binding(&receiver);
    let folder = to.project_root().unwrap();
    assert_ne!(from.project_root().unwrap(), folder);
    let source_host = source.running.host().clone();
    let destination_host = receiver.running.host().clone();
    for host in [&source_host, &destination_host] {
        let client = host.running_client().await.unwrap();
        assert_eq!(
            crate::agent_streams::server::client_version(&client)
                .await
                .unwrap(),
            "2.4.3"
        );
    }
    let surface = plan(&["aft", "prefrontal-core"]);
    for (send, prompt) in [
        ("t1", "Start this chat."),
        ("t2", "EDIT_TURN Edit the notes."),
    ] {
        let mut params = json!({"prompt":prompt,"send_id":send});
        if send == "t1" {
            params["model"] = model();
            params["plan"] = surface.clone();
        }
        let reply = source.turn(&from, params).await;
        assert_eq!(reply["state"], "completed", "{reply}");
    }
    let reference = from.session_ref().unwrap();
    assert_eq!(to.session_ref().unwrap(), reference);
    assert!(crate::agent_streams::is_agent_head(
        &source.runner.session(&reference).unwrap().unwrap()
    ));
    let native = native(&source, &reference);
    let door = Arc::new(StandInDoor::uploading());
    let producer = producer::spawn(producer::Parts {
        store: source.runner.move_store_for_test(),
        door: door.clone(),
        heads: Listed::new(&source.runner, &[&reference]),
        hosts: Arc::new(LiveHosts {
            opencode2: Some(source_host.clone()),
            claude_code_version: None,
        }),
        pacing: Pacing::default(),
        restored: false,
        naming: ContainerNaming::SessionRef,
        stops: Arc::new(|_| {}),
    })
    .unwrap();
    source.runner.set_move_cover(producer.cover.clone());
    let cut = "3ca04221932c46e1bddce3c22c15ad97";
    let params = json!({"cutId":cut, "refs":[{"ref_kind":"opencode2-session","ref":reference}]});
    let req = |op| Request::decode(op, &params).unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match source.runner.agent_data(req("agent_data.prepare")).await {
            Ok(_) => break,
            Err(error) if error.code == RefusalCode::Busy && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await
            }
            Err(error) => panic!("source prepare refused: {error:?}"),
        }
    }
    let exported = source
        .runner
        .agent_data(req("agent_data.export"))
        .await
        .unwrap();
    door.seal_for_move(
        cut,
        &reference,
        exported["items"][0]["endOffset"].as_u64().unwrap(),
    );
    receiver.runner.set_move_receiver(Receiver::new(
        &receiver.root,
        door.clone(),
        Arc::new(TestInventory {
            roots: vec![test_root(folder, "bound")],
            resolves: "the-project",
        }),
        Some(destination_host.clone()),
    ));
    receiver
        .runner
        .agent_data(req("agent_data.import"))
        .await
        .unwrap();
    let client = destination_host.running_client().await.unwrap();
    assert!(
        client.session(&native).await.unwrap().is_none(),
        "staging touched OpenCode"
    );
    receiver
        .runner
        .agent_data(req("agent_data.activate"))
        .await
        .unwrap();
    assert!(
        receiver.runner.session(&reference).unwrap().is_none(),
        "activation admitted a runner session"
    );
    assert_eq!(
        client.session(&native).await.unwrap().unwrap()["location"]["directory"],
        folder.to_str().unwrap()
    );

    let started = receiver
        .call(
            &to,
            "harness.host_start",
            json!({"send_id":"start-moved","plan":surface,"model":model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    receiver
        .call(
            &to,
            "session.adopt",
            json!({"send_id":"adopt-moved","plan":surface}),
        )
        .await;
    let adopted = receiver.runner.session(&reference).unwrap().unwrap();
    let original = source.runner.session(&reference).unwrap().unwrap();
    assert_eq!(adopted.lineage, original.lineage);
    let render_seq = |rig: &Rig| {
        rig.store.with_read(|conn| conn.query_row(
            "SELECT json_extract(record,'$.render_seq') FROM harness_runner_session WHERE session_ref=?1",
                [&reference], |row| row.get::<_, i64>(0),
        )).unwrap()
    };
    assert_eq!(render_seq(&receiver), render_seq(&source));
    assert_eq!(adopted.project_root, folder.to_str().unwrap());
    assert_eq!(self::native(&receiver, &reference), native);

    let restored_cut = "3ca04221932c46e1bddce3c22c15ad98";
    let archive = "3ca04221932c46e1bddce3c22c15ad99";
    source.runner.set_move_receiver(Receiver::new(
        &source.root,
        door.clone(),
        Arc::new(TestInventory {
            roots: vec![test_root(from.project_root().unwrap(), "bound")],
            resolves: "the-project",
        }),
        Some(source_host.clone()),
    ));
    let mut release = params.clone();
    if rebuild {
        release["holder"] = json!("the-receiver");
    } else {
        release["archive"] = json!(archive);
    }
    assert_eq!(
        source
            .runner
            .agent_data(Request::decode("agent_data.release", &release).unwrap())
            .await
            .unwrap(),
        json!({"enforced":true})
    );
    let body =
        json!({"method":"session.send","params":{"prompt":"must not run","send_id":"closed"}})
            .to_string();
    let refused = Box::pin(source.runner.dispatch(&from, body.as_bytes()))
        .await
        .unwrap_err();
    assert_eq!(
        refused.code,
        cortexkit_role_llm_runner::errors::SESSION_HELD_ELSEWHERE
    );
    if !rebuild {
        assert_eq!(refused.detail.unwrap()["archive"], archive);
    }
    let source_client = source_host.running_client().await.unwrap();
    let before_restore = source_client.session(&native).await.unwrap().unwrap();
    let mut end = exported["items"][0]["endOffset"].as_u64().unwrap();
    if rebuild {
        let away = receiver
            .turn(
                &to,
                json!({"prompt":"A turn on the other computer.", "send_id":"away"}),
            )
            .await;
        assert_eq!(away["state"], "completed", "{away}");
        let info = client.session(&native).await.unwrap().unwrap();
        let mut messages = Vec::new();
        let mut cursor = None;
        loop {
            let (page, cursors) = client
                .messages_text(&native, cursor.as_deref(), 64)
                .await
                .unwrap();
            messages.extend(page);
            let next = cursors["next"].as_str().map(str::to_owned);
            if next.is_none() {
                break;
            }
            assert_ne!(cursor, next);
            cursor = next;
        }
        #[derive(serde::Serialize)]
        struct History {
            info: Value,
            messages: Vec<Box<serde_json::value::RawValue>>,
        }
        let history = serde_json::to_vec(&History { info, messages }).unwrap();
        let state = receiver.runner.move_snapshot_with_source_for_test(
            &reference,
            Some(crate::runner_snapshot::Source {
                harness: "opencode2".into(),
                host_version: "2.4.3".into(),
                agent_id: "agent-1".into(),
            }),
        );
        end = crate::agent_streams::round_trip::append_return(
            &door,
            &reference,
            end,
            crate::agent_streams::frame::Kind::RecordSnapshot,
            &history,
            &state,
        )
        .await;
    }
    door.seal_for_move(restored_cut, &reference, end);
    let payload_reads = door.cut_payload_reads();
    let mut restore = params.clone();
    restore["cutId"] = json!(restored_cut);
    for method in [
        "agent_data.diverged",
        "agent_data.import",
        "agent_data.activate",
    ] {
        if rebuild && method == "agent_data.activate" {
            let refused = source
                .runner
                .agent_data(Request::decode(method, &restore).unwrap())
                .await
                .unwrap_err();
            assert_eq!(refused.code, RefusalCode::Unavailable);
            assert!(refused.message.contains("Astrocyte"), "{refused:?}");
            assert_eq!(
                source_client.session(&native).await.unwrap().unwrap(),
                before_restore
            );
            *astrocyte.response.lock().unwrap() = Ok(json!({"watermark_ms":i64::MAX}));
            source.runner.billing_watermark_forget().await;
        }
        let reply = source
            .runner
            .agent_data(Request::decode(method, &restore).unwrap())
            .await
            .unwrap();
        if method == "agent_data.diverged" {
            assert_eq!(reply["refs"][0]["state"], "at_cut");
        }
        let actual = source_client.session(&native).await.unwrap().unwrap();
        if rebuild && method == "agent_data.activate" {
            assert!(source.runner.session(&reference).unwrap().is_none());
            assert_eq!(actual["id"], native);
        } else {
            assert_eq!(actual, before_restore);
        }
    }
    if rebuild {
        let started = source
            .call(
                &from,
                "harness.host_start",
                json!({"send_id":"start-returned","plan":surface,"model":model()}),
            )
            .await;
        assert_eq!(started["started"], true, "{started}");
        source
            .call(
                &from,
                "session.adopt",
                json!({"send_id":"adopt-returned","plan":surface}),
            )
            .await;
    } else {
        assert_eq!(
            door.cut_payload_reads(),
            payload_reads,
            "an equal cut was downloaded"
        );
        let applied = source
            .runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .plan_identity
            .unwrap();
        let mut changed_plan = surface.clone();
        changed_plan["senders"] = json!([]);
        assert_ne!(
            super::super::plan::identity(changed_plan.as_object().unwrap()).unwrap(),
            applied
        );
        let adopted = source
            .call(
                &from,
                "session.adopt",
                json!({"send_id":"adopt-reopened","plan":changed_plan}),
            )
            .await;
        assert_eq!(adopted["applied_plan_digest"], applied);
        source
            .call(
                &from,
                "session.refresh",
                json!({"plan":changed_plan,"policy":"immediately","generation":1}),
            )
            .await;
    }
    let next = "What comes after the move?";
    for (rig, binding) in [(&source, &from), (&receiver, &to)] {
        let turn = rig
            .turn(binding, json!({"prompt":next, "send_id":"after-move"}))
            .await;
        assert_eq!(turn["state"], "completed", "{turn}");
    }
    assert_eq!(sent_with(&receiver, next), sent_with(&source, next));

    // Give the receiver's producer an empty door: an unfenced head would try a first
    // fill here. A moved head writes nothing until Engram hands its stream over to this
    // computer, which a later step builds.
    let receiver_door = Arc::new(StandInDoor::uploading());
    let mut driver = producer::Driver::new(producer::Parts {
        store: receiver.runner.move_store_for_test(),
        door: receiver_door.clone(),
        heads: Listed::new(&receiver.runner, &[&reference]),
        hosts: Arc::new(LiveHosts {
            opencode2: Some(destination_host),
            claude_code_version: None,
        }),
        pacing: Pacing::default(),
        restored: false,
        naming: ContainerNaming::SessionRef,
        stops: Arc::new(|_| {}),
    })
    .unwrap();
    driver.settle().await;
    assert_eq!(receiver_door.calls("session.admit"), 0);
    assert!(driver.cursors().load(&reference).unwrap().is_none());
    let head = producer::head_of(&reference, &adopted).unwrap();
    let refused = tokio::time::timeout(Duration::from_secs(5), driver.request_cover(head))
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(refused.code, "stream_handoff_pending");

    source.running.shutdown().await;
    receiver.running.shutdown().await;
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
