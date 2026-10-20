use super::*;

#[path = "../tests/fixtures/executable.rs"]
mod executable_fixture;

#[test]
#[cfg(target_os = "linux")]
fn fixture_executable_writer_is_not_owned_by_the_test_runner() {
    let root = Scratch(scratch::scratch("fixture-writer"));
    let executable = root.0.join("writer-fixture");
    executable_fixture::write_fixture_executable(&executable, "#!/bin/sh\nexit 0\n", || {
        // A descriptor owned by the runner could be inherited by any concurrent fork.
        // Inspect the actual descriptor table rather than relying on CLOEXEC flags.
        let owned = fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|entry| fs::read_link(entry.unwrap().path()).ok())
            .any(|target| target == executable);
        assert!(!owned, "test runner owns an executable fixture descriptor");
    });
    assert!(std::process::Command::new(&executable)
        .status()
        .unwrap()
        .success());
}

#[tokio::test]
async fn session_event_subscription_reaches_opencode1() {
    let root = Scratch(scratch::scratch("session-event-subscription"));
    let (store, ledger) = open(&root.0.join("ledger.db"));
    let mut config = fake_config(&root.0, true);
    config.session_events = true;
    let manager = Managed::new(
        Manager::new_with_store(
            config,
            root.0.clone(),
            ledger,
            Arc::new(Core(std::sync::Mutex::new(vec![]))),
            Arc::new(Health::default()),
            Some(store),
        )
        .unwrap(),
    );
    let model = crate::management::OpenModel {
        provider: "probe".into(),
        id: "probe".into(),
    };
    let session = manager
        .open_session(
            "caller",
            OpenOptions {
                project_root: Some(&root.0),
                model: Some(&model),
                ..OpenOptions::default()
            },
        )
        .await
        .unwrap();
    manager
        .deliver(
            "caller",
            request(
                &session,
                "EVENTS",
                DeliveryClass::Steer,
                DeliveryOrigin::Person,
            ),
        )
        .await
        .unwrap();
    let publisher = manager.session_events.as_ref().unwrap();
    let notices = tokio::time::timeout(Duration::from_secs(5), publisher.pending_for_test(1))
        .await
        .expect("adapter subscription produced no event");
    assert!(notices.iter().all(|notice| notice.agent.is_none()));
    assert!(
        notices.iter().all(|notice| {
            let body: Value = serde_json::from_str(&notice.body).unwrap();
            body["harness"] == serde_json::to_value(HarnessIdentity::Opencode).unwrap()
                && crate::session_events::EVENT_NAMES.contains(&notice.event_name.as_str())
        }),
        "{notices:?}"
    );
    let slot = manager.slot("caller").await;
    assert!(slot.lock().await.as_ref().unwrap().event_monitor.is_some());
    manager.shutdown().await;
}

#[test]
fn provider_configuration_is_an_object_before_model_override() {
    let root = Scratch(scratch::scratch("invalid-provider-config"));
    let config = fake_config(&root.0, true);
    let path = root.0.join("harness.json");
    for providers in [json!([]), json!(true), json!(null)] {
        fs::write(
            &path,
            json!({"executable":config.executable,"plugin":config.plugin,"providers":providers})
                .to_string(),
        )
        .unwrap();
        assert!(
            Config::from_path(path.clone()).is_err(),
            "non-object providers could panic at the model override"
        );
    }
}
