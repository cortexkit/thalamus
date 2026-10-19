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
        executable: executable.into(),
        plugin: repo.join("opencode-plugin/thalamus/index.mjs"),
        providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{"npm":"@ai-sdk/openai-compatible","name":"Loopback probe","options":{"baseURL":format!("http://127.0.0.1:{port}/v1"),"apiKey":"fake"},"models":{"probe":{"name":"Probe","limit":{"context":32768,"output":1024}}}}}}),
        native_tools: Default::default(),
        mc_ui: Default::default(),
    };
    let mut manager = Arc::new(
        crate::opencode::Manager::new_with_store(
            config,
            root.clone(),
            ledger.clone(),
            Arc::new(crate::health::Health::default()),
            Some(store.clone()),
        )
        .unwrap(),
    );
    let mut runner = Runner::new(
        store.clone().clone(),
        crate::high_water::test_handle(&store.clone()),
        ledger.clone(),
        manager.clone(),
        None,
    )
    .unwrap();
    let mut binding = owner();
    binding.identity = BindIdentity::new(&project, "opencode", "system-proof");
    turn(&runner, &binding, "first", true).await;
    let record = runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap();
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
                [binding.session_ref().unwrap()],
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
    // When the runner moves the session to a new lineage (history line), it freezes
    // OpenCode's system prompt again from the current AGENTS.md, and this test fails.
    // Print every lineage change so far, with the row that caused it.
    let changes = super::events::lineage_diagnostics::of(&binding.session_ref().unwrap());
    eprintln!(
        "LINEAGE_CHANGES {}",
        serde_json::to_string(&changes).unwrap()
    );
    assert_eq!(
        texts,
        [expected.as_str(), expected.as_str()],
        "lineage changes: {changes:?}"
    );
    drop(runner);
    manager.reopen_runner_system_store();
    runner = Runner::new(
        store.clone().clone(),
        crate::high_water::test_handle(&store.clone()),
        ledger,
        manager.clone(),
        None,
    )
    .unwrap();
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
                [planless.session_ref().unwrap()],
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

/// Send `params` on a fresh session and wait for its run to end.
async fn run_to_end(runner: &Runner, binding: &Binding, params: Value) -> (Value, Value) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
    let mut reply = call(runner, binding, "session.send", params.clone()).await;
    while reply["run_id"].is_null() {
        assert!(tokio::time::Instant::now() < deadline, "no run: {reply}");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        reply = call(runner, binding, "session.send", params.clone()).await;
    }
    let status = super::tests::settle(runner, binding, &reply["run_id"], 120).await;
    (reply["run_id"].clone(), status)
}

/// The provider requests whose messages carry `marker`, in the order the loopback
/// model received them.
fn requests_with(captures: &Value, marker: &str) -> Vec<Value> {
    captures["captures"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["body"]["messages"].to_string().contains(marker))
        .map(|c| c["body"].clone())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 1.18.35 in THALAMUS_OPENCODE_BIN; loopback fake model, no quota"]
async fn real_opencode1_run_limits_reach_the_provider_request() {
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
    assert_ne!(port, 9999);
    let _model = Kill(child);
    let root = crate::tests::scratch::scratch("real-run-limits");
    let project = root.join("project");
    std::fs::create_dir_all(&project).unwrap();
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let config = crate::opencode::Config {
        allowed_roots: vec![root.clone()],
        session_events: false,
        executable: executable.into(),
        plugin: repo.join("opencode-plugin/thalamus/index.mjs"),
        // The model's own output limit is 1024: a larger cap must never raise it.
        providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{"npm":"@ai-sdk/openai-compatible","name":"Loopback probe","options":{"baseURL":format!("http://127.0.0.1:{port}/v1"),"apiKey":"fake"},"models":{"probe":{"name":"Probe","limit":{"context":32768,"output":1024}}}}}}),
        native_tools: Default::default(),
        mc_ui: Default::default(),
    };
    let manager = Arc::new(
        crate::opencode::Manager::new_with_store(
            config,
            root.clone(),
            ledger.clone(),
            Arc::new(crate::health::Health::default()),
            Some(store.clone()),
        )
        .unwrap(),
    );
    let runner = Arc::new(
        Runner::new(
            store.clone().clone(),
            crate::high_water::test_handle(&store.clone()),
            ledger,
            manager.clone(),
            None,
        )
        .unwrap(),
    );
    // The module installs the runner's step hook with its compaction service. These
    // sessions have no compaction provider, so the hook here answers the run limits from
    // the runner and sends the history unchanged.
    struct Limits(std::sync::Weak<Runner>);
    #[async_trait::async_trait]
    impl crate::bridge::shim::StepHook for Limits {
        async fn run_limits(
            &self,
            session_ref: &str,
        ) -> Result<crate::bridge::shim::StepLimits, &'static str> {
            self.0
                .upgrade()
                .ok_or("runner_gone")?
                .step_limits(session_ref)
                .await
        }
        async fn step(
            &self,
            _: &str,
            _: &[String],
        ) -> Result<crate::bridge::shim::View, &'static str> {
            Ok((0, Arc::new(vec![])))
        }
        fn enforces_run_limits(&self) -> bool {
            true
        }
        fn limits(&self, _: &str, _: Option<u64>, _: Option<u64>) {}
        fn budget_ms(&self, _: &str) -> u64 {
            30_000
        }
    }
    manager.set_step_hook(Arc::new(Limits(Arc::downgrade(&runner))));
    let session = |name: &str| {
        let mut binding = owner();
        binding.identity = BindIdentity::new(&project, "opencode", name);
        binding
    };
    let url = format!("http://127.0.0.1:{port}/");
    let captures = || http(&url, None, "GET", Value::Null);

    // `tools: []` with a cap below the model's own limit: the model is offered no tool
    // at all and asked for at most the cap.
    let (_, status) = run_to_end(
        &runner,
        &session("no-tools"),
        json!({"prompt":"NO_TOOLS_TURN say hello", "send_id":"a", "tools":[], "generation":{"max_output_tokens":7}}),
    )
    .await;
    assert_eq!(status["state"], "completed", "{status}");
    let sent = requests_with(&captures().await, "NO_TOOLS_TURN");
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(
        sent[0]
            .get("tools")
            .is_none_or(|t| t.as_array().is_some_and(Vec::is_empty)),
        "the model was offered tools: {}",
        sent[0]["tools"]
    );
    assert_eq!(
        sent[0]["max_tokens"], 7,
        "the cap did not reach the provider"
    );

    // A cap above the model's own limit leaves the model's limit.
    let (_, status) = run_to_end(
        &runner,
        &session("high-cap"),
        json!({"prompt":"HIGH_CAP_TURN say hello", "send_id":"a", "generation":{"max_output_tokens":5000}}),
    )
    .await;
    assert_eq!(status["state"], "completed", "{status}");
    let sent = requests_with(&captures().await, "HIGH_CAP_TURN");
    assert_eq!(
        sent[0]["max_tokens"], 1024,
        "the cap raised the model's limit"
    );
    // Without the plan-less `tools: []` the session keeps OpenCode's tools.
    assert!(
        sent[0]["tools"].as_array().is_some_and(|t| !t.is_empty()),
        "{}",
        sent[0]["tools"]
    );

    // `max_steps: 1` and a model that calls a tool at its only step: the call is refused
    // before it executes, nothing is sent for a second step, and the run ends
    // `max_steps` with the call never executed.
    let limited = session("max-steps");
    let (run_id, status) = run_to_end(
        &runner,
        &limited,
        json!({"prompt":"TOOL_TURN run the probe tool", "send_id":"a", "stop_when":{"max_steps":1}}),
    )
    .await;
    assert_eq!(status["state"], "max_steps", "{status}");
    let sent = requests_with(&captures().await, "TOOL_TURN run the probe tool");
    assert_eq!(sent.len(), 1, "a request was sent past the step limit");
    let calls = call(
        &runner,
        &limited,
        "run.tool_calls",
        json!({"run_id": run_id}),
    )
    .await;
    assert_eq!(calls["calls"][0]["name"], "bash", "{calls}");
    assert_eq!(calls["calls"][0]["outcome"], "not_executed", "{calls}");
    let page = call(&runner, &limited, "session.read", json!({})).await;
    assert!(
        !page.to_string().contains("PROBE_TOOL\\n")
            && !page.to_string().contains("\"output\":\"PROBE_TOOL"),
        "the blocked tool ran: {page}"
    );
    if let Some(evidence) = std::env::var_os("THALAMUS_RUN_LIMITS_EVIDENCE") {
        let dir = std::path::PathBuf::from(evidence);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("captures.json"),
            serde_json::to_vec_pretty(&captures().await).unwrap(),
        )
        .unwrap();
        std::fs::write(
            dir.join("max-steps-tool-calls.json"),
            serde_json::to_vec_pretty(&calls).unwrap(),
        )
        .unwrap();
    }
    manager.shutdown().await;
    let _ = std::fs::remove_dir_all(root);
}
