use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode in THALAMUS_OPENCODE2_BIN and THALAMUS_TEST_HOLDER_IMAGE; loopback stand-in model"]
async fn real_opencode2_launch_update_drains_before_replacing_the_server() {
    drain(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode in THALAMUS_OPENCODE2_BIN and THALAMUS_TEST_HOLDER_IMAGE; loopback stand-in model"]
async fn real_opencode2_launch_update_interrupts_only_at_the_drain_bound() {
    drain(true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode in THALAMUS_OPENCODE2_BIN and THALAMUS_TEST_HOLDER_IMAGE; loopback stand-in model"]
async fn real_opencode2_missing_relay_grant_drains_then_launches_with_a_fresh_grant() {
    drain(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode in THALAMUS_OPENCODE2_BIN and THALAMUS_TEST_HOLDER_IMAGE; loopback stand-in model"]
async fn real_opencode2_model_facts_path_change_drains_without_a_module_restart() {
    let rig = Rig::start("oc2-model-facts-drain").await;
    let running = rig.binding("ses_model_facts");
    let setup = rig.turn(&running, json!({
        "prompt":"First turn", "send_id":"initial", "model":model(), "plan":plan(&["prefrontal-core"])
    })).await;
    assert_eq!(setup["state"], "completed", "{setup}");
    let long = landed_while_pending(&rig, &running, "long-draining-turn").await;
    let old = held_record(&rig).host.unwrap().identity;
    let compat = std::sync::Arc::new(crate::holder_launch::compat::Compat::this_build());
    let config = std::sync::Arc::new(crate::config::LaunchConfig {
        model_facts_enabled: true,
        opencode2: Some(rig.config.clone()),
        ..Default::default()
    });
    rig.running.host().set_compat(compat.clone());
    let facts = rig.root.join("model-facts-42-sample.json");
    std::fs::write(
        &facts,
        br#"{"schema":1,"catalog_version":42,"resolved_at_ms":1,"models":{},"sign_ins":{}}"#,
    )
    .unwrap();
    let models = rig.root.join("models-dev-42-sample.json");
    std::fs::copy(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("test-vectors/model-facts-v1/models-dev-42-9dd5f249.json"),
        &models,
    )
    .unwrap();
    let paths = crate::model_facts::Paths {
        facts,
        models: Some(models),
    };
    compat.update_model_paths(&rig.root, config, paths.clone());

    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while rig.runner.host_drain_health()[crate::opencode2::held::HOST_ID].is_null() {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("changing the model facts path should put the running server into its update drain");
    assert_eq!(rig.running.server_pid().await, Some(old.pid));
    assert!(!stored_run(&rig, &running, &long).terminal());
    let send = json!({"prompt":"Held for model facts replacement", "send_id":"held-model-facts"});
    assert_held_for_update(&rig, &running, &send).await;
    rig.runner
        .hold_run_starts
        .store(false, std::sync::atomic::Ordering::SeqCst);
    rig.runner.observe(&running.session_ref().unwrap()).await;
    model_control(&rig, "release");
    let result = settle(&rig.runner, &running, &long, 90).await;
    assert_eq!(result["state"], "completed", "{result}");
    assert_ne!(new_server(&rig, old.pid).await, old.pid);
    let resumed = started(&rig, &running, send).await;
    let result = settle(&rig.runner, &running, &resumed, 90).await;
    assert_eq!(result["state"], "completed", "{result}");
    assert_wait_cleared(&rig, &running, "held-model-facts").await;
    let mut expected = rig.config.clone();
    paths.apply(&mut expected.hosts.env);
    assert_eq!(
        held_record(&rig).launch_digest,
        crate::opencode2::launch_digests(&expected, rig.vault.is_some())
            .unwrap()
            .launch
    );
    #[cfg(target_os = "linux")]
    {
        let pid = rig.running.server_pid().await.unwrap();
        let env = std::fs::read(format!("/proc/{pid}/environ")).unwrap();
        for key in [crate::model_facts::MARKER, crate::model_facts::MODELS_PATH] {
            let entry = format!("{key}={}", expected.hosts.env[key]);
            assert!(env
                .split(|byte| *byte == 0)
                .any(|value| value == entry.as_bytes()));
        }
    }
    rig.running.shutdown().await;
}

async fn drain(bound: bool, missing_relay: bool) {
    let versions = crate::tests::loader_versions::Versions::new("opencode2-plugin");
    let mut rig = Rig::start_full_loader_version(
        if missing_relay {
            "vrd"
        } else {
            "real-opencode2-host-drain"
        },
        None,
        Default::default(),
        false,
        missing_relay.then_some(true),
        Some(versions.loader.clone()),
        Some(versions.a.clone()),
    )
    .await;
    let running = rig.binding("ses_draining");
    let waiting = rig.binding("ses_drain_waiting");
    for session in [&running, &waiting] {
        let setup = rig
            .turn(
                session,
                json!({"prompt":"First turn", "send_id":"initial",
            "model":model(), "plan":plan(&["prefrontal-core"])}),
            )
            .await;
        assert_eq!(setup["state"], "completed", "{setup}");
    }
    let long = landed_while_pending(&rig, &running, "long-draining-turn").await;
    let old = held_record(&rig).host.unwrap().identity;
    let grant_name = crate::module_secrets::relay_name(crate::opencode2::held::HOST_ID);
    let old_grant = if missing_relay {
        let stored = rig.secrets.get(&grant_name).await.unwrap().unwrap();
        let old: crate::vault_relay::capability::Saved =
            serde_json::from_slice(stored.value.expose()).unwrap();
        rig.secrets.delete(&grant_name).await.unwrap();
        Some(old)
    } else {
        // A changed environment needs a new launch, not a database migration.
        rig.config
            .hosts
            .env
            .insert("THALAMUS_TEST_DRAIN_LAUNCH".into(), "changed".into());
        None
    };
    let (rig, reached) = rig
        .reopened_with(None, std::time::Duration::ZERO, |_| {}, true)
        .await;
    reached.expect("the held server should be adopted through its keeper");
    let adopted = stored_run(&rig, &running, &long);
    assert!(
        !adopted.terminal(),
        "the old turn ended during adoption: {:?}",
        adopted.reason
    );
    // A landed turn counts as busy even before the new runner folds the landing.
    assert_eq!(
        rig.runner.host_drain_health()[crate::opencode2::held::HOST_ID]["running_turns"],
        1
    );
    assert_eq!(rig.running.server_pid().await, Some(old.pid));
    if missing_relay {
        assert!(rig.secrets.relay_grant("opencode2").is_none());
    }
    let send = json!({"prompt":"Held for host replacement", "send_id":"held-after-update"});
    assert_held_for_update(&rig, &waiting, &send).await;
    rig.runner
        .hold_run_starts
        .store(false, std::sync::atomic::Ordering::SeqCst);
    rig.runner.observe(&running.session_ref().unwrap()).await;
    if bound {
        // Advance this drain to its deadline only after the other session is held.
        rig.runner
            .expire_host_drain(crate::opencode2::held::HOST_ID);
    } else {
        model_control(&rig, "release");
    }
    let long_result = settle(&rig.runner, &running, &long, 90).await;
    if bound {
        // Replacing the server at the drain's bound cuts the turn with no tool call in
        // flight, so the run keeps its run id and the new server takes its cut step again
        // (ARCHITECTURE.md, Lifecycle, Stop).
        assert_resumed(&rig, &running, &long, &long_result, "long-draining-turn");
        model_control(&rig, "release");
    } else {
        assert_eq!(long_result["state"], "completed", "{long_result}");
        assert!(long_result["reason"].is_null(), "{long_result}");
    }
    let new = new_server(&rig, old.pid).await;
    assert_ne!(new, old.pid);
    if let Some(old_grant) = old_grant {
        assert!(held_record(&rig).relay_provisioned);
        let stored = rig.secrets.get(&grant_name).await.unwrap().unwrap();
        let fresh: crate::vault_relay::capability::Saved =
            serde_json::from_slice(stored.value.expose()).unwrap();
        assert!(fresh.bearer != old_grant.bearer);
        assert!(rig.secrets.relay_grant("opencode2").is_some());
    }
    let resumed = started(&rig, &waiting, send).await;
    let resumed_result = settle(&rig.runner, &waiting, &resumed, 90).await;
    assert_eq!(resumed_result["state"], "completed", "{resumed_result}");
    assert_wait_cleared(&rig, &waiting, "held-after-update").await;
    let launched_at = held_record(&rig).host.unwrap().launched_at_ms.unwrap();
    assert!(stored_run(&rig, &waiting, &resumed).started_at.unwrap() >= launched_at);
    let state = rig.root.join("opencode2-server");
    let api = crate::opencode2::server_endpoint(&state.to_string_lossy())
        .unwrap()
        .client()
        .unwrap();
    let info: Value = serde_json::from_slice(&api.get_bytes("/api/info").await.unwrap()).unwrap();
    let version = info["version"]
        .as_str()
        .expect("the destination host's version");
    assert!(
        !state
            .join(format!("data/opencode/opencode.db.before-{version}"))
            .exists(),
        "an environment-only launch update must not make a rollback copy"
    );
    rig.running.shutdown().await;
}

async fn assert_held_for_update(rig: &Rig, binding: &crate::runner::Binding, send: &Value) {
    let deadline = rig.runner.host_drain_health()[crate::opencode2::held::HOST_ID]["deadline_ms"]
        .as_u64()
        .unwrap();
    let before = rig.runner.now();
    let reply = rig.call(binding, "session.send", send.clone()).await;
    let since = reply["send_awaits"]["since_ms"].as_u64().unwrap();
    assert!((before..=rig.runner.now()).contains(&since), "{reply}");
    assert_eq!(reply["state"], "pending", "{reply}");
    assert!(reply["run_id"].is_null(), "{reply}");
    assert_eq!(
        reply["send_awaits"],
        json!({
            "party":"runner", "reason":"runner_restart", "since_ms":since, "deadline_ms":deadline + 60_000
        })
    );
    assert_eq!(
        rig.call(
            binding,
            "session.send_status",
            json!({"send_id":send["send_id"]})
        )
        .await,
        reply
    );
}

async fn assert_wait_cleared(rig: &Rig, binding: &crate::runner::Binding, send_id: &str) {
    let status = rig
        .call(binding, "session.send_status", json!({"send_id":send_id}))
        .await;
    assert!(status.get("send_awaits").is_none(), "{status}");
}
