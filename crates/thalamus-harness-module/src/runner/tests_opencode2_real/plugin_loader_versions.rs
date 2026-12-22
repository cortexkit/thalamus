use super::*;
use crate::tests::loader_versions::Versions;

async fn rig(label: &str, versions: &Versions, initial: &std::path::Path) -> Rig {
    Rig::start_full_loader_version(
        label,
        None,
        Default::default(),
        false,
        None,
        Some(versions.loader.clone()),
        Some(initial.to_owned()),
    )
    .await
}

fn bash_calls(rig: &Rig) -> Vec<Value> {
    rig.provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(module, body)| module == "aft" && body["name"] == "bash")
        .map(|(_, body)| body.clone())
        .collect()
}

fn report(rig: &Rig, binding: &super::super::Binding, version: &std::path::Path) -> Value {
    let session = rig
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap();
    let rows = rig.running.host().loader_report_for_test(false);
    let row = rows
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["location"] == session.project_root)
        .unwrap_or_else(|| panic!("no location report: {rows}"))
        .clone();
    assert_eq!(row["loader"], "opencode2-loader/1", "{rows}");
    assert_eq!(row["version"], Versions::digest(version), "{rows}");
    assert!(rig.runner.step_refusal(&session.key).is_none());
    row
}

async fn turn(rig: &Rig, binding: &super::super::Binding, id: &str) {
    let status = rig
        .turn(
            binding,
            json!({"prompt":format!("EACH_TOOL {id}"), "send_id":id,
        "model":model(), "plan":plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status["reason"].is_null(), "{status}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; real loader and loopback model"]
async fn real_opencode2_real_loader_switch_between_turns_preserves_requests() {
    let versions = Versions::new("opencode2-plugin");
    let mut switched = rig("real-loader-between", &versions, &versions.a).await;
    let binding = switched.binding("ses_real_loader");
    turn(&switched, &binding, "one").await;
    report(&switched, &binding, &versions.a);
    let pid = server_api(&switched, "GET", "/api/info", None)["pid"].clone();
    assert!(pid.as_u64().unwrap() > 0);
    switched.config.plugin = versions.b.clone();
    switched.restart_keeping_hosts(None).await.unwrap();
    turn(&switched, &binding, "two").await;
    assert_eq!(server_api(&switched, "GET", "/api/info", None)["pid"], pid);
    report(&switched, &binding, &versions.b);
    assert_eq!(bash_calls(&switched).len(), 2);

    let control = rig("real-loader-unswitched", &versions, &versions.a).await;
    let control_binding = control.binding("ses_real_loader");
    turn(&control, &control_binding, "one").await;
    turn(&control, &control_binding, "two").await;
    assert_eq!(bash_calls(&control).len(), 2);
    let changed = switched.raw_captures();
    let unchanged = control.raw_captures();
    assert_eq!(changed.len(), 4, "{changed:?}");
    assert_eq!(unchanged.len(), 4, "{unchanged:?}");
    for (actual, expected) in changed[2..].iter().zip(&unchanged[2..]) {
        assert_eq!(actual.0, expected.0);
        assert_eq!(
            actual.2.as_bytes(),
            expected.2.as_bytes(),
            "second turn changed"
        );
    }
    switched.running.shutdown().await;
    control.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; real loader and loopback model"]
async fn real_opencode2_real_loader_switch_with_a_held_tool_delivers_once() {
    use crate::runner::store::tool_call_records::CallState;
    let versions = Versions::new("opencode2-plugin");
    let mut rig = rig("real-loader-held", &versions, &versions.a).await;
    rig.provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "Waiting."}], "held":{"reason":"awaiting_consent"}}),
    );
    let binding = rig.binding("ses_real_loader_held");
    let reference = binding.session_ref().unwrap();
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt":"TOOL_TURN held",
        "send_id":"held", "model":model(), "plan":plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert!(!started["run_id"].is_null(), "{started}");
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let call_key = loop {
        if let Some(sent) = bash_calls(&rig).first() {
            let key = sent["call_key"].as_str().unwrap();
            if rig
                .runner
                .tool_call_record(&reference, key)
                .unwrap()
                .is_some_and(|record| record.state == CallState::Held)
            {
                break key.to_owned();
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "tool was never held"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    let pid = server_api(&rig, "GET", "/api/info", None)["pid"].clone();
    rig.config.plugin = versions.b.clone();
    rig.restart_keeping_hosts(None).await.unwrap();
    let scope = rig
        .provider
        .opened
        .lock()
        .unwrap()
        .iter()
        .find(|(module, _, _)| module == "aft")
        .unwrap()
        .2
        .clone();
    let owner = match &scope.owner {
        subc_protocol::Principal::Reserved { module_id } => format!("reserved:{module_id}"),
        other => panic!("{other:?}"),
    };
    let entry = cortexkit_role_tool_provider::late_results::LateEntry::new(
        "result",
        &owner,
        &scope.scope_ref,
        scope.epoch,
        format!("reserved:{}", crate::MODULE_ID),
        &call_key,
        "loader-held",
        1_780_000_000_000,
    )
    .with_result(json!({"content":[{"type":"text", "text":"LOADER_HELD_RESULT"}]}));
    rig.provider
        .late
        .lock()
        .unwrap()
        .push(serde_json::to_value(entry).unwrap());
    let status = settle(&rig.runner, &binding, &started["run_id"], 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status["reason"].is_null(), "{status}");
    assert_eq!(server_api(&rig, "GET", "/api/info", None)["pid"], pid);
    report(&rig, &binding, &versions.b);
    assert_eq!(bash_calls(&rig).len(), 1, "tool ran twice");
    let captures = rig.captures();
    assert_eq!(captures.len(), 2, "{captures:?}");
    let results = captures[1]["body"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| {
            message["role"] == "tool" && message.to_string().contains("LOADER_HELD_RESULT")
        })
        .count();
    assert_eq!(
        results, 1,
        "late result was not delivered exactly once: {captures:?}"
    );
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; real loader and loopback model"]
async fn real_opencode2_real_loader_broken_version_keeps_a_and_imports_once() {
    let versions = Versions::new("opencode2-plugin");
    let mut rig = rig("real-loader-broken", &versions, &versions.a).await;
    let binding = rig.binding("ses_real_loader_broken");
    turn(&rig, &binding, "before").await;
    rig.config.plugin = versions.broken.clone();
    rig.restart_keeping_hosts(None).await.unwrap();
    for id in ["after", "retry"] {
        turn(&rig, &binding, id).await;
        let row = report(&rig, &binding, &versions.a);
        assert_eq!(
            row["failed"],
            json!([Versions::digest(&versions.broken)]),
            "{row}"
        );
        versions.assert_imported_once();
    }
    assert_eq!(bash_calls(&rig).len(), 3);
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; real loader and loopback model"]
async fn real_opencode2_real_loader_three_versions_complete() {
    let versions = Versions::new("opencode2-plugin");
    let mut rig = rig("real-loader-three", &versions, &versions.a).await;
    let binding = rig.binding("ses_real_loader_three");
    turn(&rig, &binding, "a").await;
    report(&rig, &binding, &versions.a);
    let pid = server_api(&rig, "GET", "/api/info", None)["pid"].clone();
    for (id, folder) in [("b", &versions.b), ("a-prime", &versions.again)] {
        rig.config.plugin = folder.clone();
        rig.restart_keeping_hosts(None).await.unwrap();
        turn(&rig, &binding, id).await;
        report(&rig, &binding, folder);
        assert_eq!(server_api(&rig, "GET", "/api/info", None)["pid"], pid);
    }
    assert_eq!(bash_calls(&rig).len(), 3);
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; real loader and loopback model"]
async fn real_opencode2_real_loader_without_a_version_cannot_run_tools() {
    let versions = Versions::new("opencode2-plugin");
    let rig = rig("real-loader-empty", &versions, &versions.broken).await;
    let binding = rig.binding("ses_real_loader_empty");
    let send = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt":"EACH_TOOL forbidden",
        "send_id":"blocked", "model":model(), "plan":plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let mut aged = false;
    let status = loop {
        rig.runner.observe(&binding.session_ref().unwrap()).await;
        let status = rig
            .call(
                &binding,
                "session.send_status",
                json!({"send_id":"blocked"}),
            )
            .await;
        if status["state"] != "pending" {
            break status;
        }
        let reference = binding.session_ref().unwrap();
        let id = json!(["prefrontal-core", "blocked"]).to_string();
        let waiting = rig
            .runner
            .store
            .read(&reference, |tx| tx.send::<crate::runner::SendRecord>(&id))
            .unwrap()
            .is_some_and(|send| send.host_wait.is_some());
        if waiting && !aged {
            // Exercise the real five-minute retirement without waiting five minutes
            // in wall time. The host and loader remain real; only the due time ages.
            rig.runner.age_host_wait_for_test(&reference, &id, 300_001);
            aged = true;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "handover never settled: {status}; initial {send}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    assert_eq!(status["state"], "not_delivered", "{status}");
    assert_eq!(status["reason"], "host_unavailable", "{status}");
    let ended = rig
        .call(&binding, "run.status", json!({"run_id":status["run_id"]}))
        .await;
    assert_eq!(ended["state"], "error", "run left open: {ended}");
    eprintln!("loader without a version: send={status}; run={ended}");
    assert!(
        rig.captures().is_empty(),
        "an unmanaged model request escaped"
    );
    assert!(bash_calls(&rig).is_empty(), "a tool ran without a version");
    versions.assert_imported_once();
    rig.running.shutdown().await;
}

/// A photo kept below a compaction marker still reaches the model when a freshly started
/// server switches plugin versions before its first request, as at a placement right
/// after a daemon cut. Otherwise as the restart test above.
/// (Was:) A photo kept below a compaction marker still reaches the model after the server
/// restarts. OpenCode builds requests only from the marker on, so the plugin rebuilds the
/// kept rows below it, and a rebuilt image must be an instance of OpenCode's own media
/// class. A freshly started server hasn't shown the plugin one yet; the photo must still
/// go out exactly as it did before the restart, never as a stand-in note.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; real loader and loopback stand-in model"]
async fn real_opencode2_a_photo_below_a_marker_survives_a_fresh_server_and_a_plugin_switch() {
    use base64::Engine;
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let versions = crate::tests::loader_versions::Versions::new("opencode2-plugin");
    let mut rig = Rig::start_full_loader_version(
        "real-opencode2-marker-photo-switch",
        Some(mc),
        Default::default(),
        true,
        None,
        Some(versions.loader.clone()),
        Some(versions.a.clone()),
    )
    .await;
    let binding = rig.binding("ses_markerphoto");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "photo-0",
                "model": {"provider": "claude", "model": "claude-opus-5-5", "variant": "high"},
                "plan": managed}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let png = base64::engine::general_purpose::STANDARD
        .decode(PNG)
        .unwrap();
    let id = upload(&rig, &binding, &png).await;
    let photo = rig
        .turn(
            &binding,
            json!({"prompt": "Look at this.", "send_id": "photo-1",
                "content": [{"type": "upload", "upload_id": id}]}),
        )
        .await;
    assert_eq!(photo["state"], "completed", "{photo}");

    // The provider cuts the first turn, so the photo's turn is kept below the marker.
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let provider_call = |method: &'static str, params: Value| {
        let runner = rig.runner.clone();
        let provider = provider.clone();
        async move {
            let body = json!({"method": method, "params": params}).to_string();
            let text = runner
                .dispatch(&provider, body.as_bytes())
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
            serde_json::from_str::<Value>(&text).unwrap()
        }
    };
    let page = provider_call(
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await;
    let through = page["entries"]
        .as_array()
        .and_then(|entries| entries.iter().find(|entry| entry["ordinal"] == 2))
        .and_then(|entry| entry["mid"].as_str())
        .unwrap_or_else(|| panic!("no second entry: {page}"))
        .to_owned();
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["SUMMARY_MARKER of the first turn.".into()],
                    ),
                },
            ),
            Edit::new(1, EditOp::Cut { through }),
        ],
    );
    let accepted = provider_call("session.apply_view", json!({"view": view})).await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");

    // This turn renders from the view, and the marker is written after it.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Third turn.", "send_id": "photo-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let host = rig.runner.host_for(&session).unwrap().clone();
    let handle = session.host.clone().unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    while !host
        .transcript(&session.key, &handle.id)
        .await
        .unwrap()
        .iter()
        .any(|row| row["type"] == "compaction" && row["status"] == "completed")
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no compaction marker was written"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    drop(host);

    // OpenCode hands the plugin the checkpoint as a plain object with metadata. Put an
    // effort change right after it so the first class instance is a SystemMessage, whose
    // schema cannot decode media. The later assistant reply supplies a class that can.
    let switched = server_api(
        &rig,
        "POST",
        &format!("/api/session/{}/model", handle.id.0),
        Some(
            &json!({"model": {"providerID": "claude", "id": "claude-opus-5-5", "variant": "low"}}),
        ),
    );
    assert!(switched.is_null(), "{switched}");

    // Below the marker now: rebuilt by a plugin that has seen the photo go out live.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Fourth turn.", "send_id": "photo-3"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let messages_with = |rig: &Rig, marker: &str| -> Vec<Value> {
        claude_requests(rig)
            .iter()
            .rfind(|body| body["messages"].to_string().contains(marker))
            .unwrap_or_else(|| panic!("no request carried {marker}"))["messages"]
            .as_array()
            .unwrap()
            .clone()
    };
    let assert_image = |messages: &[Value]| {
        assert!(
            messages
                .iter()
                .filter(|message| message["role"] == "user")
                .filter_map(|message| message["content"].as_array())
                .flatten()
                .any(|part| part["type"] == "image"
                    && part["source"]["type"] == "base64"
                    && part["source"]["media_type"] == "image/png"
                    && part["source"]["data"] == PNG),
            "the user's PNG didn't reach the model as an image block: {messages:?}"
        );
    };
    let before = messages_with(&rig, "Fourth turn.");
    assert_image(&before);

    // A fresh server, whose plugin has seen no request with an image yet.
    let original_pid = rig.running.server_pid().await.expect("the original server");
    rig.restart().await;
    let fresh_pid = rig
        .running
        .server_pid()
        .await
        .expect("the restarted server");
    assert_ne!(original_pid, fresh_pid, "OpenCode reused the old process");
    // As at a placement right after a daemon cut: the fresh server loaded one plugin
    // version, and the module now switches the loader to another before any request.
    rig.config.plugin = versions.b.clone();
    rig.restart_keeping_hosts(None).await.unwrap();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Fifth turn.", "send_id": "photo-4"}),
        )
        .await;
    assert_photo_replay_completed(&rig, &status, "Fifth turn.");
    let after = messages_with(&rig, "Fifth turn.");
    assert_image(&after);
    assert!(after.len() > before.len(), "{after:?}");
    if let Some(at) = (0..before.len()).find(|&at| after[at] != before[at]) {
        panic!(
            "the request after the restart changed message {at} of {}:\n after: {}\nbefore: {}",
            before.len(),
            after[at],
            before[at]
        );
    }
    rig.running.shutdown().await;
}
