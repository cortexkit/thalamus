use super::*;
use std::{
    fs,
    sync::{atomic::Ordering::SeqCst, Arc},
};
use thalamus_harness::process_identity::{proven_gone, ProcessIdentity};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), THALAMUS_TEST_HOLDER_IMAGE, Node and python3"]
async fn real_hosted_pi_launch_update_replaces_idle_and_busy_heads_independently() {
    let mut rig = rig_with_commit("123456789".into()).await;
    let versions = crate::tests::loader_versions::Versions::new("pi-extension");
    let loader = TestLoader {
        folder: versions.loader.clone(),
        version: versions.a.clone(),
        health: Arc::new(crate::health::Health::default()),
    };
    let hosted = start_with(rig.settings_for_loader(
        open_tests::host(&rig.f),
        &rig.f.endpoint,
        Some(&loader),
    ));
    until("the busy head to attach", 60, &rig.stderr, || {
        open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    add_idle_head(&rig);
    until("the idle head to attach", 60, &rig.stderr, || {
        identity(&rig, "idle")
            .is_some_and(|pi| Path::new(&format!("{}.{}", rig.probe.display(), pi.pid)).exists())
    })
    .await;
    let idle = identity(&rig, "idle").unwrap();
    let busy = identity(&rig, "demo").unwrap();
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id":"drain-pi-long", "prompt":"HOLD_TURN across a Pi launch update"}),
    )
    .await;
    rig.requested("HOLD_TURN across a Pi launch update").await;
    drop(runner);
    rig.go_away(hosted).await;

    // The shared settings name a different auth package. The head extension loader
    // and the Pi executable stay byte-for-byte the same across the restart.
    let old = rig
        .home
        .join("auth/node_modules/@cortexkit/pi-anthropic-auth");
    let auth = rig.home.join("auth-next/@cortexkit/pi-anthropic-auth");
    fs::create_dir_all(&auth).unwrap();
    for file in ["package.json", "index.js"] {
        fs::copy(old.join(file), auth.join(file)).unwrap();
    }
    fs::write(
        rig.home.join(".pi/agent/settings.json"),
        json!({"packages":["../../auth-next/@cortexkit/pi-anthropic-auth"]}).to_string(),
    )
    .unwrap();
    let runner = open_tests::runner(&rig.f);
    let host = open_tests::host(&rig.f);
    crate::pi_hosted::recovering(&rig.data, &host);
    rig.generation.fetch_add(1, SeqCst);
    let mut settings = rig.settings_for_loader(host, &rig.f.endpoint, Some(&loader));
    let mut compat = crate::holder_launch::compat::Compat::this_build();
    for record in crate::pi_hosted::read_records(&crate::pi_hosted::folder(&rig.data))
        .0
        .into_values()
    {
        let mut expected: crate::holder_launch::compat::Expectation =
            crate::pi_hosted::head_digests(
                &record,
                &settings.hosted,
                &settings.home,
                false,
                &settings.data,
                settings.commit.as_deref(),
            )
            .unwrap()
            .into();
        expected.replace_changed_launch = true;
        compat
            .digests
            .insert(format!("pi-{}", record.name), expected);
    }
    settings.compat = Arc::new(compat);
    settings.update = crate::pi_hosted::supervise::drain::Settings::new(
        Arc::downgrade(&runner),
        Duration::from_secs(600),
    );
    let hosted = start_with(settings);
    tokio::spawn(runner.clone().background_recovery());
    until(
        "the idle head to start fresh while the busy head still runs",
        60,
        &rig.stderr,
        || identity(&rig, "idle").is_some_and(|pi| pi != idle),
    )
    .await;
    assert!(proven_gone(&idle));
    assert_eq!(
        identity(&rig, "demo"),
        Some(busy.clone()),
        "the busy head was replaced before its turn ended"
    );
    assert!(!proven_gone(&busy));
    let deadline = runner.host_drain_health()["pi-demo"]["deadline_ms"]
        .as_u64()
        .unwrap();
    let send = json!({"send_id":"drain-pi-held", "prompt":"Held for Pi replacement"});
    let before = runner.now();
    let held = open_tests::call_as(&runner, &core, "session.send", send.clone())
        .await
        .unwrap();
    let since = held["send_awaits"]["since_ms"].as_u64().unwrap();
    assert!((before..=runner.now()).contains(&since), "{held}");
    assert_eq!(held["state"], "pending", "{held}");
    assert!(held["run_id"].is_null(), "{held}");
    assert_eq!(
        held["send_awaits"],
        json!({
            "party":"runner", "reason":"runner_restart", "since_ms":since, "deadline_ms":deadline + 60_000
        })
    );
    let send_status = json!({"send_id":"drain-pi-held"});
    assert_eq!(
        open_tests::call_as(&runner, &core, "session.send_status", send_status.clone())
            .await
            .unwrap(),
        held
    );
    open_tests::release_held_reply(rig.mock.1);
    let status = ended(&runner, &core, &turn["run_id"], 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status["reason"].is_null(), "{status}");
    until(
        "the drained busy head to start fresh",
        60,
        &rig.stderr,
        || identity(&rig, "demo").is_some_and(|pi| pi != busy),
    )
    .await;
    assert!(proven_gone(&busy));
    let resumed = open_tests::went_out(&runner, &core, &send).await;
    let result = ended(&runner, &core, &resumed["run_id"], 60).await;
    assert_eq!(result["state"], "completed", "{result}");
    let recovered = open_tests::call_as(&runner, &core, "session.send_status", send_status)
        .await
        .unwrap();
    assert!(recovered.get("send_awaits").is_none(), "{recovered}");
    hosted.shutdown().await;
}

fn identity(rig: &Rig, name: &str) -> Option<ProcessIdentity> {
    use thalamus_holder::{holders_dir, record};
    let path = record::record_path(&holders_dir(&rig.data), &format!("pi-{name}"));
    Some(record::read_record(&path).unwrap()?.host?.identity)
}

fn add_idle_head(rig: &Rig) {
    let agent = agent_folder(&rig.data, "idle");
    fs::create_dir_all(&agent).unwrap();
    for file in ["settings.json", "auth.json", "models.json"] {
        fs::copy(agent_folder(&rig.data, "demo").join(file), agent.join(file)).unwrap();
    }
    let work = rig.home.join("idle-work");
    fs::create_dir(&work).unwrap();
    let file = first_session(&rig.pi, &rig.node, &rig.home, &agent, &work);
    assert_eq!(
        run(args(&[
            "add",
            "--data",
            rig.data.to_str().unwrap(),
            "--name",
            "idle",
            "--session-file",
            file.to_str().unwrap()
        ])),
        0
    );
}
