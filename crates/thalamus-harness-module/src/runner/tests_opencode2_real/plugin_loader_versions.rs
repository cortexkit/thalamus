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
#[ignore = "needs OpenCode 2.3.0 in THALAMUS_OPENCODE2_BIN; real loader and loopback model"]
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
#[ignore = "needs OpenCode 2.3.0 in THALAMUS_OPENCODE2_BIN; real loader and loopback model"]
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
        json!({"held":{"reason":"waiting for consent"}}),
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
#[ignore = "needs OpenCode 2.3.0 in THALAMUS_OPENCODE2_BIN; real loader and loopback model"]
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
#[ignore = "needs OpenCode 2.3.0 in THALAMUS_OPENCODE2_BIN; real loader and loopback model"]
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
#[ignore = "needs OpenCode 2.3.0 in THALAMUS_OPENCODE2_BIN; real loader and loopback model"]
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
