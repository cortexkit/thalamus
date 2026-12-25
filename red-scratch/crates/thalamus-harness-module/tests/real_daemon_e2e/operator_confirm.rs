use super::*;

#[tokio::test]
#[ignore = "requires THALAMUS_SUBCONSCIOUS_ROOT at the pinned test daemon revision"]
async fn real_daemon_locked_refuses_direct_retention_apply_without_a_prompt() {
    let rig = scratch::scratch("operator-confirm");
    let daemon = ckdev_binary(pinned_daemon::build_ck_subc());
    let harness = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let vault = ckdev_binary(env!("CARGO_BIN_EXE_harness-native-fixture"));
    let home = rig.join("config");
    let config = home.join("cortexkit");
    let runtime = rig.join("runtime");
    let data = rig.join("data");
    for path in [&config, &runtime, &data] {
        scratch::create_private_dir_all(path).unwrap();
    }
    let harness_config = rig.join("harness.json");
    std::fs::write(&harness_config, br#"{"format":2}"#).unwrap();
    std::fs::write(
        config.join("daemon.jsonc"),
        json!({"routine_actions":"prompt", "dangerous_from_terminal":"refuse"}).to_string(),
    )
    .unwrap();
    std::fs::write(config.join("subc.jsonc"), json!({
        "version":1,"storage":{"backend":"sqlite","data_home":data},
        "modules":{
            MODULE_ID:{"program":harness,"reserved":true,"registration_channel":true,"args":[],
                "env":{"THALAMUS_HARNESS_CONFIG":harness_config,"XDG_CONFIG_HOME":home}},
            "claustrum":{"program":vault,"reserved":true,"env":{"FIXTURE_EVIDENCE":rig.join("vault.json")}},
        }
    }).to_string()).unwrap();
    let mut command = Command::new(daemon);
    command
        .process_group(0)
        .env("XDG_CONFIG_HOME", &home)
        .env("XDG_RUNTIME_DIR", &runtime)
        .env("XDG_DATA_HOME", &data)
        .env("SUBC_PORT", "0")
        .arg("--config-store-root")
        .arg(rig.join("config-store"));
    set_test_child_umask(&mut command);
    let _daemon = Daemon {
        child: command.spawn().unwrap(),
    };

    let connection_path = runtime.join("subc-connection.json");
    wait_for_file(&connection_path).await;
    let connection = connection_file::read(&connection_path).unwrap();
    let endpoint = &connection.endpoints[0];
    let mut direct = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .unwrap();
    authenticate_client(&mut direct, &connection, Duration::from_secs(2))
        .await
        .unwrap();
    let mut corr = 1;
    let route = route_open(
        &mut direct, &mut corr,
        json!({"op":"route.open","target":RouteTarget::ManagementSurface {module_id:MODULE_ID.into()},
            "identity":BindIdentity::new("retention-apply", "")}),
        Instant::now() + Duration::from_secs(60),
    ).await.unwrap();
    let (kind, body) = rpc_frame(
        &mut direct,
        route["route_channel"].as_u64().unwrap().try_into().unwrap(),
        route["route_epoch"].as_u64().unwrap().try_into().unwrap(),
        corr + 1,
        json!({"method":"session.retention_apply","params":{
            "owner":{"kind":"reserved","module_id":"example"},"sessions":[],
            "policy":{"keep":{"days":7},"archive_after_days":0,"backup":false,"request_dumps":false}
        }}),
    )
    .await;
    assert_eq!(kind, FrameType::Error, "{}", String::from_utf8_lossy(&body));
    let refusal: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        refusal["code"], "operator_presence_unavailable",
        "{refusal}"
    );
    assert_eq!(refusal["detail"]["reason"], "app_only", "{refusal}");
}
