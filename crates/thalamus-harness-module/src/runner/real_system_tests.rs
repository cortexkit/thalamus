//! Loopback-provider proof at OpenCode's actual model-send boundary.
use super::{tests::owner, *};
use base64::Engine;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use std::{io::BufRead, path::Path};

pub(super) async fn http(url: &str, auth: Option<&str>, method: &str, body: Value) -> Value {
    let client = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
        .build_http::<Full<Bytes>>();
    let mut request = hyper::Request::builder()
        .method(method)
        .uri(url)
        .header("content-type", "application/json");
    if let Some(auth) = auth {
        request = request.header("authorization", auth);
    }
    let response = client
        .request(
            request
                .body(Full::new(Bytes::from(body.to_string())))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert!(
        status.is_success() || (method == "POST" && status.is_server_error()),
        "HTTP {status}: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

async fn call(runner: &Runner, binding: &Binding, method: &str, params: Value) -> Value {
    serde_json::from_str(
        &runner
            .dispatch(
                binding,
                json!({"method":method,"params":params})
                    .to_string()
                    .as_bytes(),
            )
            .await
            .unwrap(),
    )
    .unwrap()
}

async fn turn(runner: &Runner, binding: &Binding, id: &str, first: bool) {
    let mut params = json!({"prompt":"Say hello.", "send_id":id});
    if first {
        params["system"] = json!("Persona\n\nAFT\n\nMagic Context");
    }
    let reply = call(runner, binding, "session.send", params).await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
    let mut reply = reply;
    while reply["run_id"].is_null() {
        assert!(tokio::time::Instant::now() < deadline, "no run: {reply}");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let mut params = json!({"prompt":"Say hello.","send_id":id});
        if first {
            params["system"] = json!("Persona\n\nAFT\n\nMagic Context");
        }
        reply = call(runner, binding, "session.send", params).await;
    }
    let status = super::tests::settle(runner, binding, &reply["run_id"], 120).await;
    assert_eq!(status["state"], "completed", "{status}");
}

fn system(capture: &Value) -> Option<&str> {
    let systems: Vec<_> = capture["body"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["role"] == "system")
        .collect();
    assert_eq!(
        systems.len(),
        1,
        "provider request did not have exactly one system entry"
    );
    let text = systems[0]["content"].as_str().unwrap();
    (!text.starts_with("You are a title generator. You output ONLY a thread title. Nothing else."))
        .then_some(text)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 1.18.35 in THALAMUS_OPENCODE_BIN; loopback fake model, no quota"]
async fn real_opencode1_frozen_system_and_fail_closed() {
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
    let root = crate::tests::scratch::scratch("real-frozen-runner-system");
    let project = root.join("project");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::write(project.join("AGENTS.md"), "Original host instructions").unwrap();
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let config = crate::opencode::Config {
        allowed_roots: vec![root.clone()],
        session_events: false,
        opencode2: None,
        pi: None,
        claude_code: None,
        executable: executable.into(),
        plugin: repo.join("opencode-plugin/thalamus/index.mjs"),
        providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{"npm":"@ai-sdk/openai-compatible","name":"Loopback probe","options":{"baseURL":format!("http://127.0.0.1:{port}/v1"),"apiKey":"fake"},"models":{"probe":{"name":"Probe","limit":{"context":32768,"output":1024}}}}}}),
        magic_context: Default::default(),
        native_tools: Default::default(),
        mc_relay: Default::default(),
        mc_ui: Default::default(),
        mc_historian: false,
        mc_dreamer: false,
        user_bridge: Default::default(),
    };
    struct Core;
    #[async_trait::async_trait]
    impl crate::core_client::CoreClient for Core {
        async fn call(
            &self,
            _: &str,
            _: Vec<u8>,
        ) -> Result<Vec<u8>, crate::core_client::CoreError> {
            Ok(br#"{"current":false}"#.to_vec())
        }
    }
    let wake = Arc::new(tokio::sync::Notify::new());
    let mut manager = Arc::new(
        crate::opencode::Manager::new_with_store(
            config,
            root.clone(),
            ledger.clone(),
            Arc::new(RunnerCore::new(Arc::new(Core), wake.clone())),
            Arc::new(crate::health::Health::default()),
            Some(store.clone()),
        )
        .unwrap(),
    );
    let mut runner = Runner::new(
        store.clone(),
        ledger.clone(),
        manager.clone(),
        None,
        wake.clone(),
    )
    .unwrap();
    let mut binding = owner();
    binding.identity = BindIdentity::new(&project, "opencode", "system-proof");
    turn(&runner, &binding, "first", true).await;
    let record = runner.session(&binding.session_ref()).unwrap().unwrap();
    let (endpoint, host_record, log_path) = manager.runner_test_endpoint(&record.key).await;
    assert!(
        !host_record.state_dir.join("bootstrap-system.md").exists(),
        "runner wrote an instructions file"
    );
    let first = http(
        &format!("http://127.0.0.1:{port}/"),
        None,
        "GET",
        Value::Null,
    )
    .await;
    let texts: Vec<_> = first["captures"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(system)
        .collect();
    assert_eq!(texts.len(), 1, "{first}");
    let expected = texts[0].to_owned();
    assert!(
        expected.contains("Original host instructions"),
        "host omitted AGENTS.md"
    );
    assert!(
        expected.contains("Today's date:"),
        "host omitted environment date"
    );
    let frozen: String = store
        .with_conn(|c| {
            c.query_row(
                "SELECT host FROM harness_runner_system WHERE session_ref=?1",
                [binding.session_ref()],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        expected,
        format!("{frozen}\n\nPersona\n\nAFT\n\nMagic Context")
    );
    std::fs::write(project.join("AGENTS.md"), "Changed host instructions").unwrap();
    turn(&runner, &binding, "second", false).await;
    let second = http(
        &format!("http://127.0.0.1:{port}/"),
        None,
        "GET",
        Value::Null,
    )
    .await;
    let texts: Vec<_> = second["captures"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(system)
        .collect();
    assert_eq!(texts, [expected.as_str(), expected.as_str()]);
    drop(runner);
    manager.reopen_runner_system_store();
    runner = Runner::new(store.clone(), ledger, manager.clone(), None, wake).unwrap();
    turn(&runner, &binding, "third", false).await;
    let third = http(
        &format!("http://127.0.0.1:{port}/"),
        None,
        "GET",
        Value::Null,
    )
    .await;
    let texts: Vec<_> = third["captures"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(system)
        .collect();
    assert_eq!(
        texts,
        [expected.as_str(), expected.as_str(), expected.as_str()]
    );
    let mut planless = binding.clone();
    planless.identity = BindIdentity::new(&project, "opencode", "system-proof-no-plan");
    turn(&runner, &planless, "without-plan", false).await;
    let planless_frozen: String = store
        .with_conn(|c| {
            c.query_row(
                "SELECT host FROM harness_runner_system WHERE session_ref=?1",
                [planless.session_ref()],
                |r| r.get(0),
            )
        })
        .unwrap();
    let before_stop = http(
        &format!("http://127.0.0.1:{port}/"),
        None,
        "GET",
        Value::Null,
    )
    .await;
    let texts: Vec<_> = before_stop["captures"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(system)
        .collect();
    assert_eq!(texts.len(), 4);
    assert_eq!(
        texts[3], planless_frozen,
        "plan-less request changed the host bytes"
    );
    drop(runner);
    Arc::get_mut(&mut manager)
        .expect("only the test owns the manager")
        .stop_runner_bridge();
    let auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("opencode:{}", endpoint.password))
    );
    // A synchronous host prompt completes with an error when the bridge is stopped.
    // Waiting for its response makes the provider's unchanged count meaningful.
    let refused = http(
        &format!(
            "{}/session/{}/message?directory={}",
            endpoint.base_url,
            record.host.unwrap().native_id.0,
            project.display()
        ),
        Some(&auth),
        "POST",
        json!({"parts":[{"type":"text","text":"Must not reach provider"}]}),
    )
    .await;
    let refusal_log = std::fs::read_to_string(log_path).unwrap();
    assert!(
        refused.to_string().contains("THALAMUS_MODEL_SEND_REFUSED")
            || refusal_log.contains("THALAMUS_MODEL_SEND_REFUSED"),
        "{refused}; {refusal_log}"
    );
    let after = http(
        &format!("http://127.0.0.1:{port}/"),
        None,
        "GET",
        Value::Null,
    )
    .await;
    assert_eq!(
        after["requests"], before_stop["requests"],
        "raw host prompt reached provider"
    );
    if let Some(evidence) = std::env::var_os("THALAMUS_RUNNER_SYSTEM_EVIDENCE") {
        let dir = std::path::PathBuf::from(evidence);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("captures.json"),
            serde_json::to_vec_pretty(&after).unwrap(),
        )
        .unwrap();
        std::fs::write(
            dir.join("refused.json"),
            serde_json::to_vec_pretty(&refused).unwrap(),
        )
        .unwrap();
        std::fs::write(dir.join("opencode.log"), refusal_log).unwrap();
    }
    manager.shutdown().await;
    let _ = std::fs::remove_dir_all(root);
}
