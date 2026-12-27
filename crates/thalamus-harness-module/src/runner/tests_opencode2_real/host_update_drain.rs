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
async fn real_opencode2_model_facts_path_change_waits_for_the_next_launch() {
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
        trust_id: None,
    };
    compat.update_model_paths(&rig.root, config, paths.clone());

    // A catalog change mid-turn must not drain the shared server: a drain holds every
    // new message for up to its bound. The running server keeps the files it started
    // with, and the new ones apply at its next launch.
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    assert!(
        rig.runner.host_drain_health()[crate::opencode2::held::HOST_ID].is_null(),
        "a model facts change put the running server into an update drain"
    );
    assert_eq!(rig.running.server_pid().await, Some(old.pid));
    assert!(!stored_run(&rig, &running, &long).terminal());
    rig.runner
        .hold_run_starts
        .store(false, std::sync::atomic::Ordering::SeqCst);
    rig.runner.observe(&running.session_ref().unwrap()).await;
    model_control(&rig, "release");
    let result = settle(&rig.runner, &running, &long, 90).await;
    assert_eq!(result["state"], "completed", "{result}");
    // This server was started without a list of models of its own, so new models can't reach
    // it. Once no turn runs on it, a server that has the new files takes its place.
    let replaced = tokio::time::timeout(std::time::Duration::from_secs(90), async {
        loop {
            match rig.running.server_pid().await {
                Some(pid) if pid != old.pid => break pid,
                _ => tokio::time::sleep(std::time::Duration::from_millis(250)).await,
            }
        }
    })
    .await
    .expect("the server kept its old models");
    let next = rig
        .turn(
            &running,
            json!({"prompt":"On the new files", "send_id":"after-models"}),
        )
        .await;
    assert_eq!(next["state"], "completed", "{next}");
    assert_eq!(rig.running.server_pid().await, Some(replaced));
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN and THALAMUS_TEST_HOLDER_IMAGE; loopback stand-in model"]
async fn real_opencode2_adopts_carried_server_with_older_model_facts() {
    use crate::model_facts::{held, publish_test_version};

    let rig = Rig::start_configured_host(
        "ocf",
        None,
        Default::default(),
        false,
        Some(false),
        (None, None),
        |root, _| {
            publish_test_version(root, 42, true);
        },
    )
    .await;
    let binding = rig.binding("ses_carried_facts");
    let turn = |id| {
        json!({"prompt":"A turn with model facts", "send_id":id,
        "model":model(), "plan":plan(&["prefrontal-core"])})
    };
    let first = rig.turn(&binding, turn("before-restart")).await;
    assert_eq!(first["state"], "completed", "{first}");
    let holders = thalamus_holder::holders_dir(&rig.root);
    let before = held_record(&rig);
    let old =
        crate::model_facts::cached(&rig.root, &crate::catalog_trust::Checker::open(&rig.root))
            .unwrap();
    assert_eq!(held::read(&holders, &before), Some(old.clone()));
    let pid = before.host.as_ref().unwrap().identity.pid;
    let new = publish_test_version(&rig.root, 43, true);

    let config = Arc::new(crate::config::LaunchConfig {
        model_facts_enabled: true,
        opencode2: Some(rig.config.clone()),
        ..Default::default()
    });
    let candidate = crate::wire::start_compat(&rig.root, config);
    let placement = crate::staging::check(&holders, &candidate).unwrap();
    assert_eq!(
        placement.placement,
        crate::staging::Placement::Restart,
        "{placement:?}"
    );
    assert!(placement.replaced.is_empty(), "{placement:?}");
    assert_eq!(placement.flagged.len(), 1, "{placement:?}");
    assert!(
        placement.flagged[0].contains(new.facts.to_str().unwrap()),
        "{placement:?}"
    );
    assert!(
        placement.flagged[0].contains("next launch"),
        "{placement:?}"
    );

    let (rig, reached) = rig.reopened(None).await;
    reached.unwrap();
    let result = rig.turn(&binding, turn("after-restart")).await;
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(rig.running.server_pid().await, Some(pid));
    assert!(rig.runner.host_drain_health()[crate::opencode2::held::HOST_ID].is_null());
    assert_eq!(held::read(&holders, &held_record(&rig)), Some(old.clone()));
    #[cfg(target_os = "linux")]
    crate::model_facts::assert_process_paths(pid, &rig.running.host().own_paths(&old));

    rig.running.shutdown().await;
    let (rig, reached) = rig.reopened(None).await;
    reached.unwrap();
    let fresh = held_record(&rig);
    assert_ne!(fresh.holder, before.holder);
    assert_ne!(fresh.launch_digest, before.launch_digest);
    assert_eq!(held::read(&holders, &fresh), Some(new.clone()));
    #[cfg(target_os = "linux")]
    crate::model_facts::assert_process_paths(
        fresh.host.unwrap().identity.pid,
        &rig.running.host().own_paths(&new),
    );
    rig.running.shutdown().await;
}

/// A withdrawal in the middle of a turn: the request that is out is answered and its turn
/// ends as usual, no chat of the shared server starts another, and the server stops without
/// a successor. After the recovery a new server starts with facts of the new trust period.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode in THALAMUS_OPENCODE2_BIN and THALAMUS_TEST_HOLDER_IMAGE; loopback stand-in model"]
async fn real_opencode2_a_withdrawn_catalog_stops_the_server_until_it_is_trusted_again() {
    use crate::catalog_trust::tests::{recover, verified, withdrawn, write_trust};
    use crate::model_facts::{held, publish_trusted_version};

    let (first_id, second_id) = ("a".repeat(32), "b".repeat(32));
    let rig = Rig::start_configured_host(
        "octrust",
        None,
        Default::default(),
        false,
        None,
        (None, None),
        |root, _| {
            publish_trusted_version(root, 42, true, Some(&first_id));
            write_trust(root, &verified(&first_id));
        },
    )
    .await;
    let config = Arc::new(crate::config::LaunchConfig {
        model_facts_enabled: true,
        opencode2: Some(rig.config.clone()),
        ..Default::default()
    });
    // The rig built its own at the start; this one is the test's to change.
    let compat = Arc::new(crate::wire::start_compat(&rig.root, config.clone()));
    rig.running.host().set_compat(compat.clone());
    let (running, waiting) = (rig.binding("ses_trust"), rig.binding("ses_trust_other"));
    let turn = |id: &str| {
        json!({"prompt":format!("Turn {id}"), "send_id":id,
        "model":model(), "plan":plan(&["prefrontal-core"])})
    };
    for session in [&running, &waiting] {
        let setup = rig.turn(session, turn("setup")).await;
        assert_eq!(setup["state"], "completed", "{setup}");
    }
    let long = landed_while_pending(&rig, &running, "long-turn").await;
    let old = held_record(&rig).host.unwrap().identity;

    write_trust(&rig.root, &withdrawn());
    compat.trust.expire();
    let refused = async |id: &str| {
        let before = rig.captures().len();
        let body = json!({"method":"session.send", "params":turn(id)}).to_string();
        let refusal = Box::pin(rig.runner.dispatch(&waiting, body.as_bytes()))
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "catalog_withdrawn", "{refusal:?}");
        assert_eq!(refusal.detail, Some(json!({})));
        assert_eq!(rig.captures().len(), before);
    };
    refused("during").await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    while rig.runner.host_drain_health()[crate::opencode2::held::HOST_ID].is_null() {
        assert!(tokio::time::Instant::now() < deadline, "no drain began");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(rig.running.server_pid().await, Some(old.pid));
    rig.runner
        .hold_run_starts
        .store(false, std::sync::atomic::Ordering::SeqCst);
    rig.runner.observe(&running.session_ref().unwrap()).await;
    model_control(&rig, "release");
    let result = settle(&rig.runner, &running, &long, 90).await;
    assert_eq!(result["state"], "completed", "{result}");
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    while !thalamus_harness::process_identity::proven_gone(&old) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the server with withdrawn facts still runs"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    assert!(!rig.running.reach_server().await);
    assert_eq!(rig.running.server_pid().await, None);
    refused("after").await;

    let facts = recover(&rig.root, &compat, config, 43, &second_id);
    let new = new_server(&rig, old.pid).await;
    let holders = thalamus_holder::holders_dir(&rig.root);
    assert_eq!(
        held::read(&holders, &held_record(&rig)),
        Some(facts.clone())
    );
    #[cfg(target_os = "linux")]
    crate::model_facts::assert_process_paths(new, &rig.running.host().own_paths(&facts));
    let result = rig.turn(&waiting, turn("recovered")).await;
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(rig.running.server_pid().await, Some(new));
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
    let held = ["held-first", "held-second", "held-third"].map(|id| {
        json!({"prompt":format!("Held for host replacement: {id}"), "send_id":id,
            "delivery":["tool_result", "idle_start"]})
    });
    for send in &held {
        assert_held_for_update(&rig, &waiting, send).await;
    }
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
    let launched_at = held_record(&rig).host.unwrap().launched_at_ms.unwrap();
    let mut run_ids = Vec::new();
    let mut message_ids = Vec::new();
    for send in held {
        let run = started(&rig, &waiting, send.clone()).await;
        let result = settle(&rig.runner, &waiting, &run, 90).await;
        assert_eq!(result["state"], "completed", "{result}");
        assert_wait_cleared(&rig, &waiting, send["send_id"].as_str().unwrap()).await;
        let stored = stored_run(&rig, &waiting, &run);
        assert!(stored.started_at.unwrap() >= launched_at);
        message_ids.push(stored.start_message.unwrap());
        run_ids.push(run);
    }
    let state = rig.root.join("opencode2-server");
    let api = crate::opencode2::server_endpoint(&state.to_string_lossy())
        .unwrap()
        .client()
        .unwrap();
    let native = native_of(&rig, &waiting);
    let (rows, _) = api.messages(&native, "asc", None, 100).await.unwrap();
    let host_order: Vec<_> = rows
        .iter()
        .filter_map(|row| row["id"].as_str())
        .filter(|id| message_ids.iter().any(|message| message == id))
        .collect();
    assert_eq!(host_order, message_ids);
    let events = rig
        .runner
        .store
        .events_after(&waiting.session_ref().unwrap(), None, 1000)
        .unwrap();
    let start_order: Vec<_> = events
        .into_iter()
        .filter(|(_, event)| event["event"] == "run_started" && run_ids.contains(&event["run_id"]))
        .map(|(_, event)| event["run_id"].clone())
        .collect();
    assert_eq!(start_order, run_ids);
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
            "party":"runner", "reason":"runner_restart", "since_ms":since, "deadline_ms":deadline + 60_000,
            "causes":[{"code":"restarting", "group":"wait", "module":"llm-runner", "started":"no"}]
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
