use super::*;

#[tokio::test]
async fn plugin_loader_pi_registrations_can_bootstrap_before_holder_adoption() {
    let f = fixture();
    let opened = open(&f, "pi-one").await;
    let endpoint = restarted(&f);
    let file = f._dir.path().join("held-session.jsonl");
    std::fs::write(
        &file,
        "{\"type\":\"session\",\"version\":3,\"id\":\"pi-one\",\"cwd\":\"/project\"}\n",
    )
    .unwrap();
    let hash = crate::pi_head::launch_hash(TEST_LAUNCH);
    endpoint.host.recovering_pi(&hash, file);
    endpoint.runner.expect_recovery();
    let version = f._dir.path().join("version-before-adoption");
    std::fs::create_dir(&version).unwrap();
    std::fs::write(version.join("index.ts"), "export default {};").unwrap();
    endpoint.configure_loader(&version, &version, &f.health);
    let (status, reply) = endpoint
        .exchange_held_protocol(
            &hash,
            "demo",
            "/pi/registrations",
            &[("x-thalamus-loader".into(), "starting".into())],
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["sessions"][0]["session_id"], "pi-one");
    assert_eq!(reply["sessions"][0]["tools"], opened["tools"]);
    assert!(reply["plugin"]["version"]
        .as_str()
        .unwrap()
        .starts_with("sha256:"));
}

#[tokio::test]
async fn plugin_loader_pi_registrations_and_metadata_follow_the_held_head() {
    let f = fixture();
    let folder = f._dir.path().join("version");
    std::fs::create_dir(&folder).unwrap();
    std::fs::write(folder.join("index.ts"), "export default {};").unwrap();
    f.endpoint.configure_loader(&folder, &folder, &f.health);
    let reply = open(&f, "pi-one").await;
    assert!(reply["plugin"]["version"]
        .as_str()
        .unwrap()
        .starts_with("sha256:"));
    let hash = crate::pi_head::launch_hash(TEST_LAUNCH);
    let headers = vec![
        ("x-thalamus-loader".into(), "pi-fixed".into()),
        ("x-thalamus-plugin".into(), "old".into()),
        ("x-thalamus-plugin-failed".into(), "bad-pi".into()),
    ];
    let (status, registrations) = f
        .endpoint
        .exchange_held_protocol(&hash, "demo", "/pi/registrations", &headers, json!({}))
        .await;
    assert_eq!(status, StatusCode::OK, "{registrations}");
    assert_eq!(registrations["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(registrations["sessions"][0]["session_id"], "pi-one");
    assert_eq!(registrations["sessions"][0]["tools"], reply["tools"]);
    assert_eq!(registrations["plugin"], reply["plugin"]);
    assert!(registrations["sessions"][0]["allowed"]
        .as_array()
        .unwrap()
        .contains(&json!("bash")));
    assert!(
        f.health.report().2["components"]["plugin_loaders"]["reason"]
            .as_str()
            .unwrap()
            .contains("bad-pi")
    );
    assert_eq!(
        f.endpoint
            .exchange_held("other-head", "/pi/registrations", json!({}))
            .await
            .1,
        json!({"sessions":[], "plugin":reply["plugin"]})
    );
    for path in [
        shim_v4::PI_STEP,
        shim_v4::PI_TOOLS_EXECUTE,
        shim_v4::PI_TOOLS_WAIT,
    ] {
        // A request from an unbound session is refused, but its answer still names
        // the desired version without executing a tool or a model request.
        let (_, answer) = f
            .endpoint
            .exchange_held(&hash, path, json!({"session_id":"not-bound"}))
            .await;
        assert_eq!(answer["plugin"], reply["plugin"], "{path}: {answer}");
    }
    let legacy = fixture();
    assert!(open(&legacy, "pi-legacy").await.get("plugin").is_none());
    assert_eq!(
        legacy
            .endpoint
            .exchange_held(&hash, "/pi/registrations", json!({}))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
}
