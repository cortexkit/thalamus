#[tokio::test]
async fn plugin_loader_oc2_registrations_restore_only_live_location_tools_and_allowed() {
    let mut caller = owner();
    caller.set_folder(crate::tests::absolute_path("/tmp/project").to_str().unwrap());
    let f = request_fixture_for(&caller, json!({})).await;
    let reference = caller.session_ref().unwrap();
    let mut record = f.runner.session(&reference).unwrap().unwrap();
    // The stand-in host does not freeze native tool definitions as OpenCode does.
    record.launch.no_tools = false;
    record.frozen.make_mut().insert("host_tools".into(), json!([{"name":"bash", "description":"Run a shell command", "input_schema":{"type":"object"}}]));
    let store = crate::runner::store::Store::open(f.store.clone()).unwrap();
    store
        .write(&reference, |tx| tx.put_session(&record, 1))
        .unwrap();
    f.runner.expect_recovery();
    let folder = f._dir.path().join("loader-version");
    std::fs::create_dir(&folder).unwrap();
    std::fs::write(folder.join("index.ts"), "export default {};").unwrap();
    let endpoint = Endpoint::new(
        f.runner.clone(),
        Arc::new(Opencode2Host::new(
            f.ledger.clone(),
            crate::opencode2::Config {
                fork_tools: false,
                worker_server: false,
                drain_max_minutes: crate::config::default_drain_max_minutes(),
                executable: "/not-executed".into(),
                plugin: folder.clone(),
                loader: Some(folder),
                providers: json!({}),
                hosts: Default::default(),
            },
            f._dir.path(),
        )),
    );
    let headers = vec![
        ("x-thalamus-loader".into(), "fixed".into()),
        ("x-thalamus-plugin".into(), "old".into()),
    ];
    let (status, registrations) = endpoint
        .exchange_headers(
            endpoint.token(),
            REGISTRATIONS,
            &headers,
            json!({"location":record.project_root}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{registrations}");
    assert!(registrations["plugin"]["version"]
        .as_str()
        .unwrap()
        .starts_with("sha256:"));
    assert_eq!(registrations["sessions"].as_array().unwrap().len(), 1);
    let session = &registrations["sessions"][0];
    assert_eq!(session["session_id"], f.host.only());
    assert_eq!(
        session["tools"],
        f.runner.surface_on_record(&reference).unwrap()["tools"]
    );
    assert!(session["allowed"]
        .as_array()
        .unwrap()
        .contains(&json!("bash")));
    assert!(endpoint.host.loader.reported(&record.project_root));
    let (_, elsewhere) = endpoint
        .exchange(
            endpoint.token(),
            REGISTRATIONS,
            json!({"location":crate::tests::absolute_path("/unrelated")}),
        )
        .await;
    assert_eq!(elsewhere["sessions"], json!([]));
    assert_eq!(elsewhere["plugin"], registrations["plugin"]);
    let legacy = endpoint_for(&f);
    assert_eq!(
        legacy.exchange("wrong", "/unknown", json!({})).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        legacy
            .exchange(
                legacy.token(),
                REGISTRATIONS,
                json!({"location":record.project_root})
            )
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    let (_, unauthorized) = endpoint
        .exchange_headers(
            "wrong",
            REGISTRATIONS,
            &headers,
            json!({"location":"/not-heard"}),
        )
        .await;
    assert_eq!(unauthorized["error"], "not_admitted");
    assert!(!endpoint.host.loader.reported("/not-heard"));
    for path in [SURFACE, TOOLS_EXECUTE, TOOLS_WAIT] {
        let (_, answer) = endpoint
            .exchange(endpoint.token(), path, json!({"session_id":"not-managed"}))
            .await;
        assert!(
            answer["plugin"]["version"]
                .as_str()
                .unwrap()
                .starts_with("sha256:"),
            "{path}: {answer}"
        );
        assert!(answer["plugin"]["entry"]
            .as_str()
            .unwrap()
            .ends_with("index.ts"));
        assert!(legacy
            .exchange(legacy.token(), path, json!({"session_id":"not-managed"}))
            .await
            .1
            .get("plugin")
            .is_none());
    }
    record.launch.no_tools = true;
    store
        .write(&reference, |tx| tx.put_session(&record, 2))
        .unwrap();
    let (_, no_tools) = endpoint
        .exchange(
            endpoint.token(),
            REGISTRATIONS,
            json!({"location":record.project_root}),
        )
        .await;
    assert_eq!(no_tools["sessions"][0]["tools"], json!([]));
    assert_eq!(no_tools["sessions"][0]["allowed"], json!([]));
    record.ended_reason = Some("closed".into());
    crate::runner::store::Store::open(f.store.clone())
        .unwrap()
        .write(&reference, |tx| tx.put_session(&record, 1))
        .unwrap();
    assert_eq!(
        endpoint
            .exchange(
                endpoint.token(),
                REGISTRATIONS,
                json!({"location":record.project_root})
            )
            .await
            .1["sessions"],
        json!([])
    );
    f.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_session SET record='{bad' WHERE session_ref=?1",
                [&reference],
            )?;
            Ok(())
        })
        .unwrap();
    let (status, unreadable) = endpoint
        .exchange(
            endpoint.token(),
            REGISTRATIONS,
            json!({"location":record.project_root}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{unreadable}");
    assert_eq!(unreadable["sessions"], json!([]));
}
