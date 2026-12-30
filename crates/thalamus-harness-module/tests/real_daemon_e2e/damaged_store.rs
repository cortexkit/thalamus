use super::*;
use std::path::Path;

/// The folder's files with their bytes. SQLite's own side files may come and go.
fn stored(folder: &Path) -> (Vec<u8>, bool) {
    let kept = std::fs::read(folder.join("store.db")).unwrap();
    (kept, folder.join("store.db-journal").exists())
}

/// A module that ended here would be started again and again, and one that isn't ready would
/// have every caller ask again. Only a person can bring the database back.
#[tokio::test]
#[ignore = "requires THALAMUS_SUBCONSCIOUS_ROOT at the pinned test daemon revision"]
async fn real_daemon_reports_a_damaged_database_and_leaves_it_alone() {
    let dir = tempfile::Builder::new().prefix("th-d-").tempdir().unwrap();
    let rig = dir.path();
    let daemon = ckdev_binary(pinned_daemon::build_ck_subc());
    let harness = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let fixture = ckdev_binary(env!("CARGO_BIN_EXE_harness-native-fixture"));
    let home = rig.join("config");
    let config = home.join("cortexkit");
    let runtime = rig.join("runtime");
    let data = rig.join("data");
    for path in [&config, &runtime, &data] {
        scratch::create_private_dir_all(path).unwrap();
    }
    let folder = data.join("cortexkit").join(MODULE_ID);
    let store = folder.join("store.db");
    {
        let ack = turn_event_fetch::store_ack(&store);
        let (_store, ledger, _) = thalamus_harness_module::wire::open_ledger(&ack).unwrap();
        let ledger = ledger.lock().unwrap();
        ledger.high_water().unwrap().close().unwrap();
    }
    // Its first page still says that it is a database.
    let mut bytes = std::fs::read(&store).unwrap();
    assert!(bytes.len() > 8192);
    bytes[4096..].fill(0x5a);
    std::fs::write(&store, &bytes).unwrap();
    let before = stored(&folder);
    let harness_config = rig.join("harness.json");
    std::fs::write(&harness_config, br#"{"format":2}"#).unwrap();
    std::fs::write(
        config.join("subc.jsonc"),
        json!({
            "version":1,"storage":{"backend":"sqlite","data_home":data},
            "modules":{
                MODULE_ID:{"program":harness,"reserved":true,"registration_channel":true,"args":[],
                    "env":{"THALAMUS_HARNESS_CONFIG":harness_config,"XDG_CONFIG_HOME":home}},
                "claustrum":{"program":fixture,"reserved":true,
                    "env":{"FIXTURE_EVIDENCE":rig.join("vault.json")}},
            }
        })
        .to_string(),
    )
    .unwrap();
    let mut command = Command::new(daemon);
    #[cfg(unix)]
    command.process_group(0);
    command
        .env("XDG_CONFIG_HOME", &home)
        .env("XDG_RUNTIME_DIR", &runtime)
        .env("XDG_DATA_HOME", &data)
        .env("SUBC_PORT", "0")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    #[cfg(windows)]
    command
        .env("USERPROFILE", rig)
        .env("APPDATA", &home)
        .env("LOCALAPPDATA", &data);
    set_test_child_umask(&mut command);
    let _daemon = Daemon {
        child: command.spawn().unwrap(),
    };
    let connection_path = runtime.join("subc-connection.json");
    wait_for_file(&connection_path).await;
    let connection = connection_file::read(&connection_path).unwrap();
    let endpoint = &connection.endpoints[0];
    let mut client = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .unwrap();
    authenticate_client(&mut client, &connection, Duration::from_secs(2))
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(60);
    let mut corr = 1;
    // The request is refused at the first moment the module takes one, so nobody waits.
    let route = route_open(
        &mut client,
        &mut corr,
        json!({"op":"route.open","target":RouteTarget::ManagementSurface { module_id: MODULE_ID.into() },
            "identity":BindIdentity::new("harness-e2e", "test-session")}),
        deadline,
    )
    .await
    .unwrap();
    let refusal = loop {
        corr += 1;
        let (kind, body) = rpc_frame(
            &mut client,
            route["route_channel"].as_u64().unwrap().try_into().unwrap(),
            route["route_epoch"].as_u64().unwrap().try_into().unwrap(),
            corr,
            json!({"method":"role.describe","params":{}}),
        )
        .await;
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(kind, FrameType::Error, "{body}");
        // Before it has looked at its database, the module can still be waiting for the vault.
        if body["code"] != "transient" {
            break body;
        }
        assert!(Instant::now() < deadline, "{body}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(refusal["code"], "host_unavailable", "{refusal}");
    assert_eq!(
        refusal["detail"],
        json!({"host_error":"store_damaged"}),
        "{refusal}"
    );
    corr += 1;
    let health = rpc(
        &mut client,
        0,
        0,
        corr,
        json!({"op":"supervisor.health_probe","module_id":MODULE_ID}),
    )
    .await;
    let status = health["status"].as_str().unwrap_or_default();
    assert!(status.eq_ignore_ascii_case("failing"), "{health}");
    assert_eq!(health["detail"], refusal["message"], "{health}");
    assert!(stored(&folder) == before, "the damaged file was changed");
}
