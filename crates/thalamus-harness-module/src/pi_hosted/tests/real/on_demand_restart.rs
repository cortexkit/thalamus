use super::*;
use std::sync::Arc;

fn boot(rig: &Rig) -> Hosted {
    let runner = open_tests::runner(&rig.f);
    let host = open_tests::host(&rig.f);
    runner.set_carry_containment(true);
    runner.seed_pi_session_files(&host).unwrap();
    crate::pi_hosted::recovering(&rig.data, &host);
    tokio::spawn(runner.background_recovery());
    let mut settings = rig.settings(host);
    settings.update = crate::pi_hosted::supervise::drain::Settings::new(
        Arc::downgrade(&runner),
        Duration::from_secs(60),
    );
    start_with(settings)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3; also runs on the macOS restart-survival builder"]
async fn real_pi_session_turn_survives_module_restart() {
    let mut rig = rig().await;
    assert_eq!(
        run(args(&[
            "remove",
            "--data",
            rig.data.to_str().unwrap(),
            "--name",
            "demo"
        ])),
        0
    );
    let agent = crate::pi_hosted::sessions::prepare_agent(&rig.data, None).unwrap();
    std::fs::write(
        agent.join("models.json"),
        probe_models(rig.mock.1).to_string(),
    )
    .unwrap();
    // Start on the mock provider before the extension reports its model in open.
    std::fs::write(agent.join("settings.json"), json!({
        "defaultProvider":"probe", "defaultModel":"probe", "compaction":{"enabled":false}, "cacheWarming":"off"
    }).to_string()).unwrap();
    let mut owner = crate::runner::stand_in::owner();
    owner.identity.harness = "pi".into();
    owner.identity.session = "on-demand-restart-worker".into();
    owner.set_folder(rig.data.parent().unwrap().join("work"));
    let reference = owner.session_ref().unwrap();
    let hosted = boot(&rig);
    let runner = open_tests::runner(&rig.f);
    let marker = "HOLD_TURN on-demand across a restart";
    let turn = open_tests::went_out(
        &runner,
        &owner,
        &json!({"send_id":"across", "prompt":marker,
        "tools":[], "model":{"provider":"probe", "model":"probe"}}),
    )
    .await;
    rig.requested(marker).await;
    let session = runner.session(&reference).unwrap().unwrap();
    let generation = session.host.as_ref().unwrap().host.id.0.clone();
    let path = crate::holder::record::record_path(
        &crate::holder::holders_dir(&rig.data),
        &session
            .launch
            .private_host_paths
            .as_ref()
            .unwrap()
            .holder_id,
    );
    let holder = crate::holder::record::read_record(&path).unwrap().unwrap();
    assert_eq!(holder.pi.as_ref().unwrap().head, session.key);
    assert_eq!(holder.pi.as_ref().unwrap().launch_token_hash, generation);
    let pi = holder.host.as_ref().unwrap().identity.clone();
    let epoch = open_tests::epoch(&rig.f);
    drop(runner);

    rig.go_away(hosted).await;
    assert!(open_tests::epoch(&rig.f) > epoch);
    rig.generation
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let hosted = boot(&rig);
    let runner = open_tests::runner(&rig.f);
    let host = open_tests::host(&rig.f);
    until(
        "the original on-demand Pi to reopen",
        60,
        &rig.stderr,
        || {
            host.session_generation(&generation)
                .is_some_and(|generation| generation.is_active())
        },
    )
    .await;
    assert_eq!(open_tests::listed_plan_calls(&rig.f), 0);
    assert_eq!(read_identity(pi.pid).unwrap(), Some(pi));
    assert_eq!(
        crate::holder::record::read_record(&path)
            .unwrap()
            .unwrap()
            .holder,
        holder.holder
    );
    assert_eq!(
        runner.session(&reference).unwrap().unwrap().incarnation,
        session.incarnation
    );
    open_tests::release_held_reply(rig.mock.1);
    let end = ended(&runner, &owner, &turn["run_id"], 60).await;
    assert_eq!(end["state"], "completed", "{end}");
    assert_eq!(
        open_tests::captures(rig.mock.1)
            .iter()
            .filter(|capture| capture["body"].to_string().contains(marker))
            .count(),
        1
    );
    hosted.shutdown().await;
}
