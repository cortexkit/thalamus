use super::*;
use crate::management::{Bootstrap, OpenParams};

fn params(root: &std::path::Path) -> OpenParams {
    OpenParams {
        project_root: root.to_string_lossy().into_owned(),
        model: None,
        native_id: None,
        scope: None,
        native_tools: vec![],
        open_id: "e3c5f960-d53d-4eca-8eb4-c1d92ebcc060".parse().unwrap(),
        bootstrap: Bootstrap::default(),
        model_variant: None,
        runner_session_ref: None,
    }
}
/// The host key the runner launches under.
const OWNER: &str = "runner:owner:1";
/// How many host slots hold a live host.
async fn hosts(manager: &Manager) -> usize {
    let slots: Vec<_> = manager.callers.lock().await.values().cloned().collect();
    let mut live = 0;
    for slot in slots {
        if slot.lock().await.is_some() {
            live += 1;
        }
    }
    live
}
fn manager(root: &std::path::Path, config: Config) -> (SharedLedger, Managed) {
    let (_, ledger) = open(&root.join("ledger.db"));
    let manager = Managed::new(
        Manager::new(
            config,
            root.to_owned(),
            ledger.clone(),
            Arc::new(Core(Default::default())),
            Arc::new(Health::default()),
        )
        .unwrap(),
    );
    (ledger, manager)
}

#[tokio::test]
async fn scope_epoch_rotation_keeps_the_same_host() {
    let root = Scratch(scratch::scratch("core-epoch"));
    let (_, manager) = manager(&root.0, fake_config(&root.0, true));
    let mut params = params(&root.0);
    params.scope = Some(
        serde_json::from_value(
            json!({"owner":"reserved:prefrontal-core","ref":"worker","epoch":1}),
        )
        .unwrap(),
    );
    let first = manager.open_managed(OWNER, &params, None).await.unwrap();
    assert_eq!(first["ok"], true, "{first}");
    params.scope.as_mut().unwrap().epoch = 2;
    assert_eq!(
        manager.open_managed(OWNER, &params, None).await.unwrap(),
        first
    );
    params.open_id = uuid::Uuid::new_v4();
    let again = manager.open_managed(OWNER, &params, None).await.unwrap();
    assert_eq!(again["session"], first["session"]);
    assert_eq!(hosts(&manager).await, 1);
}

#[tokio::test]
async fn open_retry_does_not_start_a_second_host() {
    let root = Scratch(scratch::scratch("core-retry"));
    let (ledger, manager) = manager(&root.0, fake_config(&root.0, true));
    let params = params(&root.0);
    let first = manager.open_managed(OWNER, &params, None).await.unwrap();
    assert_eq!(first["ok"], true, "{first}");
    assert_eq!(
        manager.open_managed(OWNER, &params, None).await.unwrap(),
        first
    );
    assert_eq!(hosts(&manager).await, 1, "a retry started another host");
    let records = ledger
        .lock()
        .unwrap()
        .open_records::<Value>(Some(OWNER))
        .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0].session.0,
        first["session"]["id"].as_str().unwrap()
    );
}

#[tokio::test]
async fn same_open_id_refuses_different_params() {
    let root = Scratch(scratch::scratch("core-conflict"));
    let (_, manager) = manager(&root.0, fake_config(&root.0, true));
    let mut params = params(&root.0);
    assert_eq!(
        manager.open_managed(OWNER, &params, None).await.unwrap()["ok"],
        true
    );
    params.bootstrap.system = Some("changed instructions".into());
    assert_eq!(
        manager.open_managed(OWNER, &params, None).await.unwrap(),
        json!({"ok":false,"error":"open_id_conflict"})
    );
}

#[tokio::test]
async fn restart_replays_host_lost() {
    let root = Scratch(scratch::scratch("core-restart"));
    let config = fake_config(&root.0, true);
    let (ledger, first_manager) = manager(&root.0, config.clone());
    let mut params = params(&root.0);
    let first = first_manager
        .open_managed(OWNER, &params, None)
        .await
        .unwrap();
    first_manager.shutdown().await;
    drop(first_manager);
    let manager = Managed::new(
        Manager::new(
            config,
            root.0.clone(),
            ledger,
            Arc::new(Core(Default::default())),
            Arc::new(Health::default()),
        )
        .unwrap(),
    );
    let retry = manager.open_managed(OWNER, &params, None).await.unwrap();
    assert_eq!(retry["session"], first["session"]);
    assert_eq!(retry["ended"], "host_lost");
    params.open_id = uuid::Uuid::new_v4();
    let fresh = manager.open_managed(OWNER, &params, None).await.unwrap();
    assert_eq!(fresh["ok"], true, "{fresh}");
    assert_ne!(fresh["session"], first["session"]);
}

#[tokio::test]
async fn open_reservation_precedes_the_host_process() {
    let root = Scratch(scratch::scratch("core-reserve"));
    let config = fake_config(&root.0, true);
    let script = fs::read_to_string(&config.executable).unwrap();
    let check = format!("import sqlite3\nassert sqlite3.connect({:?}).execute('SELECT count(*) FROM harness_open_request').fetchone()[0] == 1\n", root.0.join("ledger.db").to_str().unwrap());
    let (shebang, rest) = script.split_once('\n').unwrap();
    fs::write(&config.executable, format!("{shebang}\n{check}{rest}")).unwrap();
    let (_, manager) = manager(&root.0, config);
    let reply = manager
        .open_managed(OWNER, &params(&root.0), None)
        .await
        .unwrap();
    assert_eq!(reply["ok"], true, "host ran before reservation: {reply}");
}

#[tokio::test]
async fn bootstrap_fields_reach_the_private_host_config() {
    let root = Scratch(scratch::scratch("core-bootstrap"));
    let (_, manager) = manager(&root.0, fake_config(&root.0, true));
    let mut params = params(&root.0);
    params.bootstrap = serde_json::from_value(json!({"system":"frozen instructions","agent":"plan","permissions":{"deny":["bash",{"read":{"*.secret":"deny"}}]},"disabled_builtins":["edit"]})).unwrap();
    let reply = manager.open_managed(OWNER, &params, None).await.unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    let launch = root
        .0
        .join(reply["session"]["host"]["id"].as_str().unwrap());
    let config: Value =
        serde_json::from_slice(&fs::read(launch.join("opencode.json")).unwrap()).unwrap();
    assert_eq!(
        fs::read_to_string(config["instructions"][0].as_str().unwrap()).unwrap(),
        "frozen instructions"
    );
    assert_eq!(config["default_agent"], "plan");
    assert_eq!(config["permission"]["bash"], "deny");
    assert_eq!(config["permission"]["read"]["*.secret"], "deny");
    assert_eq!(config["tools"]["edit"], false);
}

#[test]
fn permissions_only_add_denies_and_never_accept_allows() {
    use crate::management::Permissions;
    for deny in [
        json!([{"bash":"allow"}]),
        json!([{"bash":"ask"}]),
        json!([{"bash":{"git *":"allow"}}]),
        json!([{"bash":{"git *":{"nested":"deny"}}}]),
        json!([42]),
    ] {
        let permissions: Permissions = serde_json::from_value(json!({"deny":deny})).unwrap();
        assert!(!permissions.valid(), "permission widened: {permissions:?}");
    }
    let permissions: Permissions = serde_json::from_value(
        json!({"deny":["bash",{"read":{"*.secret":"deny"}},{"edit":"deny"}]}),
    )
    .unwrap();
    assert!(permissions.valid());
    let mut config = json!({"permission":{"bash":"deny","read":{"*":"ask"},"edit":"deny"}});
    permissions.apply(&mut config);
    assert_eq!(
        config["permission"],
        json!({"bash":"deny","read":{"*":"ask","*.secret":"deny"},"edit":"deny"})
    );
    let mut denied = json!({"permission":"deny"});
    permissions.apply(&mut denied);
    assert_eq!(denied["permission"], "deny");
    let mut ask = json!({"permission":"ask"});
    permissions.apply(&mut ask);
    assert_eq!(ask["permission"]["*"], "ask");
    let mut tool_ask = json!({"permission":{"read":"ask"}});
    permissions.apply(&mut tool_ask);
    assert_eq!(
        tool_ask["permission"]["read"],
        json!({"*":"ask","*.secret":"deny"})
    );
}

#[tokio::test]
async fn bootstrap_invalid_and_unsupported_are_named_before_launch() {
    let root = Scratch(scratch::scratch("core-unsupported"));
    let (_, manager) = manager(&root.0, fake_config(&root.0, true));
    let mut params = params(&root.0);
    params.bootstrap.permissions =
        Some(serde_json::from_value(json!({"deny":[{"bash":"allow"}]})).unwrap());
    assert_eq!(
        manager.open_managed(OWNER, &params, None).await.unwrap(),
        json!({"ok":false,"error":"bootstrap_invalid","field":"permissions"})
    );
    params.bootstrap = Bootstrap {
        agent: Some("worker".into()),
        ..Default::default()
    };
    assert_eq!(
        manager.open_managed(OWNER, &params, None).await.unwrap(),
        json!({"ok":false,"error":"bootstrap_unsupported","field":"agent"})
    );
    assert_eq!(hosts(&manager).await, 0);
}

#[tokio::test]
async fn allowed_roots_reject_outside_and_symlink_escapes() {
    let root = Scratch(scratch::scratch("core-roots"));
    let allowed = root.0.join("allowed");
    fs::create_dir(&allowed).unwrap();
    fs::create_dir(allowed.join("child")).unwrap();
    fs::create_dir(root.0.join("allowed-sibling")).unwrap();
    std::os::unix::fs::symlink(&root.0, allowed.join("escape")).unwrap();
    let mut config = fake_config(&root.0, true);
    config.allowed_roots = vec![allowed.clone()];
    let (_, manager) = manager(&root.0, config);
    assert!(manager.root_allowed(&allowed));
    assert!(manager.root_allowed(&allowed.join("child")));
    for denied in [
        root.0.clone(),
        root.0.join("allowed-sibling"),
        allowed.join("escape"),
    ] {
        let reply = manager
            .open_managed(OWNER, &params(&denied), None)
            .await
            .unwrap();
        assert_eq!(
            reply,
            json!({"ok":false,"error":"project_root_not_allowed"})
        );
    }
    assert_eq!(hosts(&manager).await, 0);
}

#[tokio::test]
async fn no_configured_roots_refuses_every_project() {
    let root = Scratch(scratch::scratch("core-no-roots"));
    let mut config = fake_config(&root.0, true);
    config.allowed_roots.clear();
    let (_, manager) = manager(&root.0, config);
    assert_eq!(
        manager
            .open_managed(OWNER, &params(&root.0), None)
            .await
            .unwrap(),
        json!({"ok":false,"error":"project_root_not_allowed"})
    );
    assert_eq!(hosts(&manager).await, 0);
}

#[tokio::test]
async fn launch_refuses_a_relative_root_and_an_empty_model_by_name() {
    let root = Scratch(scratch::scratch("core-check"));
    let (_, manager) = manager(&root.0, fake_config(&root.0, true));
    let mut relative = params(&root.0);
    relative.project_root = "work/project".into();
    assert_eq!(
        manager.open_managed(OWNER, &relative, None).await.unwrap(),
        json!({"ok":false,"error":"project_root_relative"})
    );
    let mut empty_model = params(&root.0);
    empty_model.model = Some(crate::management::OpenModel {
        provider: "probe".into(),
        id: String::new(),
    });
    assert_eq!(
        manager
            .open_managed(OWNER, &empty_model, None)
            .await
            .unwrap(),
        json!({"ok":false,"error":"model_invalid"})
    );
    assert_eq!(hosts(&manager).await, 0);
}

#[tokio::test]
async fn a_crash_before_admission_replays_a_lost_host_not_success() {
    let root = Scratch(scratch::scratch("core-pre-admission"));
    let config = fake_config(&root.0, true);
    // The fake host waits before serving, so the open is still starting when the
    // module stops.
    fs::write(
        root.0.join("options.json"),
        json!({"bridge":true,"delay":5}).to_string(),
    )
    .unwrap();
    let (ledger, first) = manager(&root.0, config.clone());
    let params = params(&root.0);
    assert!(
        tokio::time::timeout(
            Duration::from_millis(500),
            first.open_managed(OWNER, &params, None)
        )
        .await
        .is_err(),
        "the delayed host admitted a session"
    );
    drop(first);
    let manager = Managed::new(
        Manager::new(
            config,
            root.0.clone(),
            ledger,
            Arc::new(Core(Default::default())),
            Arc::new(Health::default()),
        )
        .unwrap(),
    );
    let replay = manager.open_managed(OWNER, &params, None).await.unwrap();
    assert_eq!(replay["ok"], false, "{replay}");
    assert_eq!(replay["error"], "host_lost");
    assert_eq!(replay["ended"], "host_lost");
}
