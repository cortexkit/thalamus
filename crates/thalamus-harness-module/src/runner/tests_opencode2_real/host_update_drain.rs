use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode in THALAMUS_OPENCODE2_BIN and THALAMUS_TEST_HOLDER_IMAGE; loopback stand-in model"]
async fn real_opencode2_launch_update_drains_before_replacing_the_server() {
    drain(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode in THALAMUS_OPENCODE2_BIN and THALAMUS_TEST_HOLDER_IMAGE; loopback stand-in model"]
async fn real_opencode2_launch_update_interrupts_only_at_the_drain_bound() {
    drain(true).await;
}

async fn drain(bound: bool) {
    let versions = crate::tests::loader_versions::Versions::new("opencode2-plugin");
    let mut rig = Rig::start_full_loader_version(
        "real-opencode2-host-drain",
        None,
        Default::default(),
        false,
        None,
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
    let long = stalled(&rig, &running, "long-draining-turn").await;
    let old = held_record(&rig).host.unwrap().identity;
    // Each run uses one OpenCode executable. Change the launch environment to exercise a
    // replacement that does not migrate the database.
    rig.config
        .hosts
        .env
        .insert("THALAMUS_TEST_DRAIN_LAUNCH".into(), "changed".into());
    let (rig, reached) = rig.reopened(None).await;
    reached.expect("the held server should be adopted through its keeper");
    let ended = status_of(&rig, &running, &long);
    assert_eq!(
        ended.state, "active",
        "the old turn ended during adoption: {:?}",
        ended.reason
    );
    assert_eq!(rig.running.server_pid().await, Some(old.pid));
    let held = rig
        .call(
            &waiting,
            "session.send",
            json!({"prompt":"Held for host replacement", "send_id":"held-after-update"}),
        )
        .await;
    assert_eq!(held["state"], "pending", "{held}");
    assert!(
        held["run_id"].is_null(),
        "a run was created while the old server was draining: {held}"
    );
    if bound {
        // Advance this drain to its deadline only after the other session is held.
        rig.runner
            .expire_host_drain(crate::opencode2::held::HOST_ID);
    }
    let long_result = settle(&rig.runner, &running, &long, 90).await;
    if bound {
        assert_eq!(long_result["state"], "interrupted", "{long_result}");
        assert_eq!(long_result["reason"], "plugin_replaced", "{long_result}");
    } else {
        assert_eq!(long_result["state"], "completed", "{long_result}");
        assert!(long_result["reason"].is_null(), "{long_result}");
    }
    let new = new_server(&rig, old.pid).await;
    assert_ne!(new, old.pid);
    let resumed = started(
        &rig,
        &waiting,
        json!({"prompt":"Held for host replacement", "send_id":"held-after-update"}),
    )
    .await;
    let resumed_result = settle(&rig.runner, &waiting, &resumed, 90).await;
    assert_eq!(resumed_result["state"], "completed", "{resumed_result}");
    let launched_at = held_record(&rig).host.unwrap().launched_at_ms.unwrap();
    assert!(status_of(&rig, &waiting, &resumed).started_at.unwrap() >= launched_at);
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

fn status_of(rig: &Rig, binding: &super::super::Binding, run: &Value) -> super::super::RunRecord {
    rig.runner
        .store
        .snapshot(&binding.session_ref().unwrap(), |tx| {
            tx.run(run.as_str().unwrap())
        })
        .unwrap()
        .unwrap()
}
