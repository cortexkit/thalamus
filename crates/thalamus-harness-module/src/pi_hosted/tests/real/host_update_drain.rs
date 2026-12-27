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
            "party":"runner", "reason":"runner_restart", "since_ms":since, "deadline_ms":deadline + 60_000,
            "causes":[{"code":"restarting", "group":"wait", "module":"llm-runner", "started":"no"}]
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

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Pi 1.12.0 in PI_BIN, THALAMUS_TEST_HOLDER_IMAGE, Node and python3"]
async fn real_hosted_pi_adopts_carried_head_with_older_model_facts() {
    use crate::{
        model_facts::{held, publish_test_version},
        vault_relay::{self, HostVault},
    };

    let mut rig = rig_with_commit("123456789".into()).await;
    let vault = vault_relay::stand_in::StandIn::new();
    let relay = vault_relay::Relay::start(&rig.data, vault.clone()).unwrap();
    rig.secrets.set_relay(relay.hosted());
    *rig.relay.lock().unwrap() = Some(HostVault::Relay(relay.hosted()));
    let old = publish_test_version(&rig.data, 42, true);
    let hosted = start_with(model_facts_settings(&rig));
    until("the head to attach", 60, &rig.stderr, || {
        open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    let before = head_holder(&rig.data);
    let holders = thalamus_holder::holders_dir(&rig.data);
    let first = before.host.as_ref().unwrap().identity.clone();
    assert_eq!(held::read(&holders, &before), Some(old.clone()));
    let core = rig.core();
    let runner = open_tests::runner(&rig.f);
    rig.adopt(&runner, false).await;
    drop(runner);
    let new = publish_test_version(&rig.data, 43, true);

    rig.go_away(hosted).await;
    drop(relay);
    rig.secrets = rig.secrets.new_instance();
    let relay = vault_relay::Relay::start(&rig.data, vault).unwrap();
    rig.secrets.set_relay(relay.hosted());
    *rig.relay.lock().unwrap() = Some(HostVault::Relay(relay.hosted()));
    crate::pi_hosted::recovering(&rig.data, &open_tests::host(&rig.f));
    rig.generation.fetch_add(1, SeqCst);
    let hosted = start_with(model_facts_settings(&rig));
    let runner = open_tests::runner(&rig.f);
    tokio::spawn(runner.clone().background_recovery());
    until("the carried head to attach", 60, &rig.stderr, || {
        open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id":"kept-model-facts", "prompt":"A turn on the carried Pi"}),
    )
    .await;
    let status = ended(&runner, &core, &turn["run_id"], 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(runner.host_drain_health()["pi-demo"].is_null());
    assert_eq!(identity(&rig, "demo"), Some(first.clone()));
    assert_eq!(
        held::read(&holders, &head_holder(&rig.data)),
        Some(old.clone())
    );
    #[cfg(target_os = "linux")]
    crate::model_facts::assert_process_paths(
        first.pid,
        &crate::model_facts::server::pi_paths(&old),
    );

    assert!(thalamus_harness::process_identity::signal_process(&first, libc::SIGKILL).unwrap());
    until("a new Pi to attach", 60, &rig.stderr, || {
        identity(&rig, "demo").is_some_and(|pi| {
            pi != first && Path::new(&format!("{}.{}", rig.probe.display(), pi.pid)).is_file()
        }) && open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    let fresh = head_holder(&rig.data);
    assert_ne!(fresh.launch_digest, before.launch_digest);
    assert_eq!(held::read(&holders, &fresh), Some(new.clone()));
    #[cfg(target_os = "linux")]
    crate::model_facts::assert_process_paths(
        fresh.host.unwrap().identity.pid,
        &crate::model_facts::server::pi_paths(&new),
    );
    hosted.shutdown().await;
}

/// A listed Pi whose model catalog is withdrawn is stopped and not started again until the
/// catalog is trusted under a new id, and then holds the facts read under that one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Pi 1.12.0 in PI_BIN, THALAMUS_TEST_HOLDER_IMAGE, Node and python3"]
async fn real_hosted_pi_stays_stopped_while_its_model_catalog_is_withdrawn() {
    use crate::catalog_trust::tests::{recover, verified, withdrawn, write_trust};
    use crate::model_facts::{held, publish_trusted_version};

    let rig = rig_with_commit("123456789".into()).await;
    let (first_id, second_id) = ("a".repeat(32), "b".repeat(32));
    let old = publish_trusted_version(&rig.data, 42, true, Some(&first_id));
    write_trust(&rig.data, &verified(&first_id));
    let settings = model_facts_settings(&rig);
    let (compat, config) = (
        settings.compat.clone(),
        settings.compat.source.as_ref().unwrap().config.clone(),
    );
    let hosted = start_with(settings);
    until("the head to attach", 60, &rig.stderr, || {
        open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    let holders = thalamus_holder::holders_dir(&rig.data);
    let before = head_holder(&rig.data);
    let first = before.host.as_ref().unwrap().identity.clone();
    assert_eq!(held::read(&holders, &before), Some(old.clone()));
    #[cfg(target_os = "linux")]
    crate::model_facts::assert_process_paths(
        first.pid,
        &crate::model_facts::server::pi_paths(&old),
    );

    write_trust(&rig.data, &withdrawn());
    until(
        "the Pi with withdrawn facts to stop",
        60,
        &rig.stderr,
        || proven_gone(&first),
    )
    .await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(
        identity(&rig, "demo").is_none_or(|pi| proven_gone(&pi)),
        "a Pi was started while the catalog was withdrawn"
    );

    let new = recover(&rig.data, &compat, config, 43, &second_id);
    until("a new Pi to attach", 120, &rig.stderr, || {
        identity(&rig, "demo").is_some_and(|pi| pi != first && !proven_gone(&pi))
            && open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    let fresh = head_holder(&rig.data);
    assert_eq!(held::read(&holders, &fresh), Some(new.clone()));
    #[cfg(target_os = "linux")]
    crate::model_facts::assert_process_paths(
        fresh.host.unwrap().identity.pid,
        &crate::model_facts::server::pi_paths(&new),
    );
    hosted.shutdown().await;
}

fn model_facts_settings(rig: &Rig) -> Settings {
    with_model_facts(rig, rig.settings(open_tests::host(&rig.f)))
}

/// `settings`, launching each Pi with the model facts saved in its data folder.
pub(super) fn with_model_facts(rig: &Rig, mut settings: Settings) -> Settings {
    use crate::{
        config::{LaunchConfig, PiConfig},
        holder_launch::compat::{Compat, Source},
    };

    let source = Source {
        root: settings.data.clone(),
        home: Some(settings.home.clone()),
        commit: settings.commit.clone(),
        config: Arc::new(LaunchConfig {
            model_facts_enabled: true,
            pi: Some(PiConfig {
                hosted_heads: Some(settings.hosted.clone()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    };
    let mut compat = Compat::this_build();
    compat.trust = crate::catalog_trust::Checker::open(&settings.data);
    compat.digests = crate::holder_launch::digest::expectations(&source);
    compat.install_model_paths(
        source.clone(),
        crate::model_facts::cached(&settings.data, &compat.trust).unwrap(),
    );
    compat.source = Some(source);
    settings.compat = Arc::new(compat);
    settings.update = crate::pi_hosted::supervise::drain::Settings::new(
        Arc::downgrade(&open_tests::runner(&rig.f)),
        Duration::from_secs(600),
    );
    settings
}

pub(super) fn identity(rig: &Rig, name: &str) -> Option<ProcessIdentity> {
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
