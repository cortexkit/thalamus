use super::*;
use subc_protocol::config::CONFIG_GATE_CAPABILITY;
use subc_transport::connection_file::LocalEndpoint;

#[tokio::test]
#[ignore = "requires THALAMUS_SUBCONSCIOUS_ROOT at the pinned test daemon revision"]
async fn real_daemon_converted_settings_without_config_gate() {
    converted_settings(false).await;
}

#[tokio::test]
#[ignore = "requires THALAMUS_SUBCONSCIOUS_ROOT at the pinned test daemon revision"]
async fn real_daemon_converted_settings_with_config_gate() {
    converted_settings(true).await;
}

async fn converted_settings(gate: bool) {
    // The daemon's data folder also contains its Unix socket, whose path is bounded.
    let dir = tempfile::Builder::new().prefix("th-g-").tempdir().unwrap();
    let rig = dir.path();
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let vault = ckdev_binary(env!("CARGO_BIN_EXE_harness-native-fixture"));
    let daemon = ckdev_binary(pinned_daemon::build_ck_subc());
    let home = rig.join("config");
    let config = home.join("cortexkit");
    let runtime = rig.join("runtime");
    let data = rig.join("data");
    for dir in [&config, &runtime, &data] {
        scratch::create_private_dir_all(dir).unwrap();
    }
    let vault_ready = rig.join("vault-ready");
    std::fs::write(&vault_ready, "ready").unwrap();
    let deployment = rig.join("deployment.json");
    // Pi is installed but has no hosted heads, so startup brings up the Pi adapter
    // without launching an idle process. The converter is the only source of user settings.
    #[cfg(unix)]
    let legacy = json!({"carry_containment":false, "pi":{"fork_tools":false},
                        "payer":{"declare":["pi"]}});
    // On Windows this rig tests conversion and the config gate without configuring a host.
    #[cfg(windows)]
    let legacy = json!({"carry_containment":false});
    std::fs::write(&deployment, serde_json::to_vec(&legacy).unwrap()).unwrap();
    std::fs::write(config.join("subc.jsonc"), serde_json::to_vec(&json!({
        "version":1,"storage":{"backend":"sqlite","data_home":data},
        "modules":{
            MODULE_ID:{"program":binary,"reserved":true,"registration_channel":true,"args":[],
                "env":{"THALAMUS_HARNESS_CONFIG":deployment,"XDG_CONFIG_HOME":home}},
            "claustrum":{"program":vault,"reserved":true,
                "env":{"FIXTURE_EVIDENCE":rig.join("vault.json"),"FIXTURE_VAULT_READY":vault_ready}}
        }
    })).unwrap()).unwrap();
    let mut command = Command::new(daemon);
    #[cfg(unix)]
    command.process_group(0);
    command
        .env("XDG_CONFIG_HOME", &home)
        .env("XDG_RUNTIME_DIR", &runtime)
        .env("XDG_DATA_HOME", &data)
        .env("SUBC_PORT", "0")
        .stdout(std::fs::File::create(rig.join("daemon.log")).unwrap())
        .stderr(Stdio::inherit());
    #[cfg(windows)]
    command
        .env("USERPROFILE", rig)
        .env("APPDATA", &home)
        .env("LOCALAPPDATA", &data);
    if gate {
        command
            .arg("--config-store-root")
            .arg(rig.join("approved-config"));
    }
    set_test_child_umask(&mut command);
    let _daemon = Daemon {
        child: command.spawn().unwrap(),
    };

    let connection = runtime.join("subc-connection.json");
    wait_for_file(&connection).await;
    let published = connection_file::read_with_local_endpoint(&connection).unwrap();
    #[cfg(unix)]
    let mut client = {
        let Some(LocalEndpoint::Unix { path }) = published.local_endpoint else {
            panic!("missing local endpoint");
        };
        tokio::net::UnixStream::connect(path).await.unwrap()
    };
    #[cfg(windows)]
    let mut client = {
        let Some(LocalEndpoint::Pipe { name }) = published.local_endpoint else {
            panic!("missing local named pipe");
        };
        tokio::net::windows::named_pipe::ClientOptions::new()
            .open(name)
            .unwrap()
    };
    authenticate_client(&mut client, &published.info, Duration::from_secs(3))
        .await
        .unwrap();
    let server = rpc(&mut client, 0, 0, 10, json!({"op":"server.describe"})).await;
    assert_eq!(
        server["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry == CONFIG_GATE_CAPABILITY),
        gate
    );

    let deadline = Instant::now() + Duration::from_secs(60);
    let mut corr = 11;
    loop {
        let (_, bytes) = rpc_frame(
            &mut client,
            0,
            0,
            corr,
            json!({"op":"supervisor.health_probe","module_id":MODULE_ID}),
        )
        .await;
        corr += 1;
        let health: Value = serde_json::from_slice(&bytes).unwrap();
        if health["metrics"].get("placement_live_runs").is_some() {
            assert_eq!(health["metrics"]["carry_containment"], false, "{health}");
            assert_eq!(
                health["metrics"]["components"]["settings"]["ready"], true,
                "{health}"
            );
            assert_eq!(
                health["metrics"]["components"]["agent_streams"]["ready"], true,
                "{health}"
            );
            break;
        }
        assert!(Instant::now() < deadline, "runner did not start: {health}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let user = config.join("thalamus-harness.jsonc");
    let converted: Value = serde_json::from_slice(&std::fs::read(user).unwrap()).unwrap();
    assert_eq!(converted["carry_containment"], false);
    #[cfg(unix)]
    {
        assert_eq!(converted["pi"], json!({"enabled":true,"fork_tools":false}));
        assert_eq!(converted["payer"]["declare"], json!(["pi"]));
    }
    let route = rpc(
        &mut client,
        0,
        0,
        corr,
        json!({
            "op":"route.open",
            "target":RouteTarget::ManagementSurface { module_id: MODULE_ID.into() },
            "identity":BindIdentity::new(if cfg!(unix) { "pi" } else { "harness-e2e" }, "converted-settings"),
        }),
    )
    .await;
    corr += 1;
    let describe = rpc(
        &mut client,
        route["route_channel"].as_u64().unwrap() as u16,
        route["route_epoch"].as_u64().unwrap() as u32,
        corr,
        json!({"method":"role.describe","params":{}}),
    )
    .await;
    #[cfg(unix)]
    {
        let groups = describe["result"]["capabilities"].as_array().unwrap();
        assert!(
            groups.iter().any(|group| group == "step_events"),
            "Pi is not served: {describe}"
        );
        assert!(
            !groups.iter().any(|group| group == "fork_tools"),
            "converted setting was not used: {describe}"
        );
        for group in [
            "causes",
            "wait_for_account",
            "session_hold",
            "on_spend_limit",
            "turn_end_stamp",
        ] {
            assert!(
                groups.contains(&json!(group)),
                "Pi did not declare {group}: {describe}"
            );
        }
        assert!(
            describe["result"]["majors"][0]["ops"]
                .as_array()
                .unwrap()
                .contains(&json!("session.hold")),
            "{describe}"
        );
    }
    #[cfg(windows)]
    assert_eq!(
        describe["result"]["extensions"],
        json!(["harness.host_start"])
    );
    corr += 1;
    let (ty, body) = rpc_frame(
        &mut client,
        0,
        0,
        corr,
        json!({"op":"config.show","module_id":MODULE_ID}),
    )
    .await;
    let answer: Value = serde_json::from_slice(&body).unwrap();
    if gate {
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert_eq!(answer["stamped"], false);
        assert_eq!(answer["effective"]["pi"]["sessions_max"], 6);
        assert_eq!(answer["effective"]["pi"]["idle_stop_minutes"], 2);
        assert_eq!(answer["sources"]["/carry_containment"], "user");
        let field = if cfg!(unix) {
            "/pi/fork_tools"
        } else {
            "/carry_containment"
        };
        // Planning makes the daemon ask the running module to review the supplied
        // bytes, without changing the file or the runner's active settings.
        let plan = rpc(
            &mut client,
            0,
            0,
            corr + 1,
            json!({
                "op":"config.plan", "base_generations":{MODULE_ID:0},
                    "edits":[{"module_id":MODULE_ID,"layer":"user","path":field,"set":true}],
            }),
        )
        .await;
        assert!(
            plan["view"].get("refusals").is_none(),
            "{}",
            plan["view"]["refusals"]
        );
        assert!(
            plan["view"]["plan"]["changeset"]["fields"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row["path"] == field && row["apply"] == "module_restart"),
            "{plan}"
        );
    } else {
        assert_eq!(
            ty,
            FrameType::Error,
            "a module on a daemon without the config gate reads its file and declares nothing: {answer}"
        );
    }
}
