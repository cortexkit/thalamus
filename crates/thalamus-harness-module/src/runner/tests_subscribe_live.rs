//! Stream the actual pinned host's plugin hook, not a synthetic event source.
use super::*;
use std::{io::BufRead, path::Path};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 1.18.35 in THALAMUS_OPENCODE_BIN; loopback fake model, no quota"]
async fn real_opencode1_subscribe_streams_reasoning_and_a_tool() {
    let executable = std::env::var_os("THALAMUS_OPENCODE_BIN").expect("set THALAMUS_OPENCODE_BIN");
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut child = std::process::Command::new("python3")
        .arg(repo.join("probes/opencode/mock_provider.py"))
        .current_dir(repo.join("probes/opencode"))
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    struct Kill(std::process::Child);
    impl Drop for Kill {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let mut line = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let port: u16 = line.trim().parse().unwrap();
    let _model = Kill(child);
    let root = crate::tests::scratch::scratch("real-subscribe-events");
    let project = root.join("project");
    std::fs::create_dir_all(&project).unwrap();
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let config = crate::opencode::Config {
        allowed_roots: vec![root.clone()],
        session_events: false,
        executable: executable.into(),
        plugin: repo.join("opencode-plugin/thalamus/index.mjs"),
        providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{"npm":"@ai-sdk/openai-compatible","name":"Loopback probe","options":{"baseURL":format!("http://127.0.0.1:{port}/v1"),"apiKey":"fake"},"models":{"probe":{"name":"Probe","limit":{"context":32768,"output":1024}}}}}}),
        native_tools: Default::default(),
        mc_ui: Default::default(),
        hosts: Default::default(),
    };
    let plans = FakeProvider::with_modules(&["aft", "prefrontal-core"]);
    plans.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        Value::String("PROBE_TOOL".into()),
    );
    let mut manager = crate::opencode::Manager::new_with_store(
        config,
        root.clone(),
        ledger.clone(),
        Arc::new(crate::health::Health::default()),
        Some(store.clone()),
    )
    .unwrap();
    manager.serve_native_tools_from(Arc::new(ProviderHandle(plans.clone())));
    let manager = Arc::new(manager);
    let runner = Runner::new(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        manager.clone(),
        Some(Arc::new(ProviderHandle(plans))),
    )
    .unwrap();
    manager.set_runner(&runner);
    let watcher = runner.spawn_watcher();
    let mut binding = owner();
    binding.identity = BindIdentity::new("opencode", "live-events");
    binding.set_folder(&project);
    let request = json!({"method":"session.send","params":{"prompt":"LIVE_EVENTS TOOL_TURN then answer.","send_id":"stream","model":{"provider":"probe","model":"probe"},"plan":worker_plan()}});
    runner
        .dispatch(&binding, request.to_string().as_bytes())
        .await
        .unwrap();
    let mut subscription = runner.subscribe(&binding,&json!({"from":"start","limits":{"arguments_bytes":2048,"result_bytes":16384,"error_result_bytes":65536}})).await.unwrap();
    let mut frames = Vec::new();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
    loop {
        let batch = tokio::time::timeout_at(deadline, runner.next_events(&mut subscription))
            .await
            .expect("stream never finished")
            .unwrap();
        let finished = batch.iter().any(|f| f["event"]["type"] == "run_finished");
        for frame in &batch {
            println!(
                "LIVE_SUBSCRIBE {}",
                json!({"seq":frame["seq"],"kind":frame["kind"],"event":frame.get("event"),"runner_event":frame.get("runner_event")})
            );
        }
        frames.extend(batch);
        if finished {
            break;
        }
    }
    let types: std::collections::BTreeSet<_> = frames
        .iter()
        .filter_map(|f| f["event"]["type"].as_str())
        .collect();
    for name in [
        "message_started",
        "tool_started",
        "tool_finished",
        "message_finished",
        "run_finished",
    ] {
        assert!(types.contains(name), "missing {name}: {types:?}");
    }
    for name in ["reasoning_delta", "text_delta"] {
        assert!(
            types.contains(name)
                || types.contains("display_gap")
                || types.contains("display_reset"),
            "missing {name} without a display-loss signal: {types:?}"
        );
    }
    for (index, frame) in frames.iter().enumerate() {
        assert_eq!(frame["seq"], index + 1);
    }
    let page: Value = serde_json::from_str(
        &runner
            .dispatch(
                &binding,
                json!({"method":"session.read","params":{}})
                    .to_string()
                    .as_bytes(),
            )
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["message"]["parts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|part| part["type"] == "text" && part["text"] == "PROBE_DONE")),
        "{page}"
    );
    for row in page["messages"].as_array().unwrap() {
        for kind in ["message_started", "message_finished"] {
            assert_eq!(
                frames
                    .iter()
                    .filter(|frame| frame["event"]["type"] == kind
                        && frame["event"]["mid"] == row["mid"])
                    .count(),
                1,
                "missing or duplicate {kind} for {}: {frames:?}",
                row["mid"]
            );
        }
        for part in row["message"]["parts"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|part| part["type"] == "tool")
        {
            for kind in ["tool_started", "tool_finished"] {
                assert_eq!(
                    frames
                        .iter()
                        .filter(|frame| frame["event"]["type"] == kind
                            && frame["event"]["tool_call_id"] == part["callID"])
                        .count(),
                    1,
                    "missing or duplicate {kind} for {}: {frames:?}",
                    part["callID"]
                );
            }
        }
    }
    watcher.abort();
    manager.shutdown().await;
    for started in frames
        .iter()
        .filter(|f| f["event"]["type"] == "tool_started")
    {
        assert_eq!(
            started["event"]["name"], "bash",
            "the requested tool was replaced instead of dispatched"
        );
        let mid = started["event"]["mid"].as_str().unwrap();
        let call = &started["event"]["tool_call_id"];
        assert!(page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["mid"] == mid
                && m["message"]["parts"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|p| p["callID"] == *call)));
    }
    let _ = std::fs::remove_dir_all(root);
}
