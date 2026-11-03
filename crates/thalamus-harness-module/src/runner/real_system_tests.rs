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

/// The project AGENTS.md text a sealed private host must never load.
const PROJECT_INSTRUCTIONS: &str = "SEALED_PROJECT_AGENTS_MD_INSTRUCTIONS";

/// Writes `text` as OpenCode's global AGENTS.md for the first private host launched under
/// `root`, as soon as that launch has seeded the host's configuration directory, and returns
/// the file written. OpenCode 1.18.35 reads `<XDG_CONFIG_HOME>/opencode/AGENTS.md` on every
/// model step whatever the project-config switch: `globalFiles` and `systemPaths` in
/// packages/opencode/src/session/instruction.ts:60-63 and :110-121, read by `system` at :155,
/// which packages/opencode/src/session/prompt.ts:1257-1260 calls for each step. A private
/// host's XDG_CONFIG_HOME is its own `<state>/config`.
fn write_global_instructions_on_launch(
    root: std::path::PathBuf,
    text: &'static str,
) -> std::thread::JoinHandle<Option<std::path::PathBuf>> {
    std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
        // Worker hosts launch in the module's worker folder; heads directly in the root.
        let folders = [root.clone(), root.join("opencode-sessions")];
        while std::time::Instant::now() < deadline {
            let seeded = folders
                .iter()
                .flat_map(|folder| std::fs::read_dir(folder).into_iter().flatten().flatten())
                .map(|entry| entry.path())
                .filter(|path| {
                    path.file_name()
                        .is_some_and(|name| name.to_string_lossy().starts_with("launch-"))
                })
                .map(|path| path.join("config/opencode"))
                // The launch seeds package.json there before it spawns OpenCode, so by
                // then the directory exists and belongs to that launch.
                .find(|dir| dir.join("package.json").exists());
            if let Some(dir) = seeded {
                let path = dir.join("AGENTS.md");
                std::fs::write(&path, text).unwrap();
                return Some(path);
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        None
    })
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
    // A private host is sealed from project configuration, so the project's AGENTS.md
    // must never reach the host system (checked on every captured request below).
    std::fs::write(project.join("AGENTS.md"), PROJECT_INSTRUCTIONS).unwrap();
    // The freeze proof needs host instructions that a sealed host still reads on every
    // request: OpenCode's global AGENTS.md in the private host's own configuration
    // directory. The host's state directory is named at launch, so the file is written
    // as soon as the launch has seeded that directory, well before the first model request.
    let global_writer =
        write_global_instructions_on_launch(root.clone(), "Original host instructions");
    // Every launched host, workers included, loads the configured host plugins (the
    // person's auth plugins) and gets the configured login entries. This one adds a
    // system block, which the host text must freeze like any other host text.
    let host_plugin = root.join("host-plugin.mjs");
    std::fs::write(
        &host_plugin,
        "export const HostPlugin = async () => ({\n\
         \x20 \"experimental.chat.system.transform\": async (_input, output) => {\n\
         \x20   if (!output.system.some((text) => text.includes(\"HOST_PLUGIN_SYSTEM\")))\n\
         \x20     output.system.push(\"HOST_PLUGIN_SYSTEM\");\n\
         \x20 },\n\
         });\n",
    )
    .unwrap();
    let login = json!({"probe-login": {"type": "api", "key": "not-a-secret"}});
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let config = crate::opencode::Config {
        allowed_roots: vec![root.clone()],
        session_events: false,
        executable: executable.into(),
        plugin: repo.join("opencode-plugin/thalamus/index.mjs"),
        providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{"npm":"@ai-sdk/openai-compatible","name":"Loopback probe","options":{"baseURL":format!("http://127.0.0.1:{port}/v1"),"apiKey":"fake"},"models":{"probe":{"name":"Probe","limit":{"context":32768,"output":1024}}}}}}),
        native_tools: Default::default(),
        mc_ui: Default::default(),
        hosts: crate::opencode::Hosts {
            plugins: vec![host_plugin],
            env: Default::default(),
            auth: login.as_object().unwrap().clone(),
        },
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
    manager.set_runner(&runner);
    let mut binding = owner();
    binding.identity = BindIdentity::new("opencode", "system-proof");
    binding.set_folder(&project);
    turn(&runner, &binding, "first", true).await;
    let record = runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap();
    let (endpoint, host_record, log_path) = manager.runner_test_endpoint(&record.key).await;
    let global = global_writer
        .join()
        .unwrap()
        .expect("no private host was launched under the test root");
    assert_eq!(
        std::fs::canonicalize(&global).unwrap(),
        std::fs::canonicalize(host_record.state_dir.join("config/opencode/AGENTS.md")).unwrap(),
        "the global instructions were written for another host"
    );
    assert!(
        !host_record.state_dir.join("bootstrap-system.md").exists(),
        "runner wrote an instructions file"
    );
    let written: Value = serde_json::from_slice(
        &std::fs::read(host_record.state_dir.join("data/opencode/auth.json"))
            .expect("the worker host got no login file"),
    )
    .unwrap();
    assert_eq!(
        written, login,
        "the worker host's login file is not the configured one"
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
    // The host serves the session from its private session folder; the frozen text names
    // the plan's root instead, so the model never sees the folder.
    // A worker host's folder sits in the module's worker folder.
    let created = crate::opencode::worker_directory(&root)
        .unwrap()
        .join(host_record.state_dir.file_name().unwrap())
        .join("work");
    for folder in [created.clone(), std::fs::canonicalize(&created).unwrap()] {
        assert!(
            !expected.contains(folder.to_str().unwrap()),
            "the frozen host text names the session folder {}",
            folder.display()
        );
    }
    let working = expected
        .lines()
        .find_map(|line| line.trim().strip_prefix("Working directory: "))
        .expect("the host text has no working directory");
    assert_eq!(
        std::fs::canonicalize(working).unwrap(),
        std::fs::canonicalize(&project).unwrap(),
        "the frozen host text's working directory is not the plan's root"
    );
    assert!(
        expected.contains("Original host instructions"),
        "host omitted its global AGENTS.md"
    );
    assert!(
        expected.contains("Today's date:"),
        "host omitted environment date"
    );
    assert_eq!(
        expected.matches("HOST_PLUGIN_SYSTEM").count(),
        1,
        "the worker host did not load the host plugin before the bridge"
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
    std::fs::write(&global, "Changed host instructions").unwrap();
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
    runner = Runner::new(
        store.clone().clone(),
        crate::high_water::test_handle(&store.clone()),
        ledger,
        manager.clone(),
        None,
    )
    .unwrap();
    manager.set_runner(&runner);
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
    planless.identity = BindIdentity::new("opencode", "system-proof-no-plan");
    planless.set_folder(&project);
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
    manager.drain_runner_bridge().await;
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
    // Every request the provider received, title requests included: the sealed host never
    // sent the project's AGENTS.md, and the changed global instructions never displaced the
    // frozen ones.
    for capture in after["captures"].as_array().unwrap() {
        let body = capture["body"].to_string();
        assert!(
            !body.contains(PROJECT_INSTRUCTIONS),
            "the project's AGENTS.md reached the provider: {body}"
        );
        assert!(
            !body.contains("Changed host instructions"),
            "the runner re-froze the host system from the changed instructions: {body}"
        );
    }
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
        hosts: Default::default(),
    };
    // A plan's tool items are a session's whole tool surface: OpenCode's own built-ins are
    // switched off. The tool-call step below therefore runs under a plan whose tools a fake
    // provider serves through the module's native-tool lane.
    let plans = super::tests::fakes::FakeProvider::with_modules(&[
        "aft",
        "prefrontal-core",
        "magic-context",
    ]);
    let mut manager = crate::opencode::Manager::new_with_store(
        config,
        root.clone(),
        ledger.clone(),
        Arc::new(crate::health::Health::default()),
        Some(store.clone()),
    )
    .unwrap();
    manager.serve_native_tools_from(Arc::new(super::tests::fakes::ProviderHandle(plans.clone())));
    let manager = Arc::new(manager);
    let runner = Runner::new(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        manager.clone(),
        Some(Arc::new(super::tests::fakes::ProviderHandle(plans))),
    )
    .unwrap();
    manager.set_runner(&runner);
    let session = |name: &str| {
        let mut binding = owner();
        binding.identity = BindIdentity::new("opencode", name);
        binding.set_folder(&project);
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
    // Without `tools: []` a plan-less session is still offered no tool: it has no plan
    // tools, and OpenCode's built-ins are switched off.
    assert!(
        sent[0]
            .get("tools")
            .is_none_or(|t| t.as_array().is_some_and(Vec::is_empty)),
        "a plan-less session was offered tools: {}",
        sent[0]["tools"]
    );

    // `max_steps: 1` and a model that calls the plan's `bash` at its only step: the call is
    // refused before it executes, nothing is sent for a second step, and the run ends
    // `max_steps` with the call never executed.
    let limited = session("max-steps");
    let mut params = json!({"prompt":"TOOL_TURN run the probe tool", "send_id":"a", "stop_when":{"max_steps":1}});
    params["plan"] = super::tests::worker_plan();
    let (run_id, status) = run_to_end(&runner, &limited, params).await;
    assert_eq!(status["state"], "max_steps", "{status}");
    let sent = requests_with(&captures().await, "TOOL_TURN run the probe tool");
    assert_eq!(sent.len(), 1, "a request was sent past the step limit");
    let mut offered: Vec<&str> = sent[0]["tools"]
        .as_array()
        .expect("the plan's tools were not offered")
        .iter()
        .map(|t| t["function"]["name"].as_str().unwrap())
        .collect();
    offered.sort();
    // Exactly the worker plan's tools (its baseline `tool_names`), no OpenCode built-in.
    let mut plan_tools = vec![
        "ask",
        "bash",
        "browser_use",
        "computer_use",
        "edit",
        "knowhow",
        "read",
        "sidekick",
    ];
    plan_tools.sort();
    assert_eq!(
        offered, plan_tools,
        "the request offers other tools than the plan's"
    );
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

    // OpenCode refuses a prompt naming a model it doesn't know before any model step:
    // it stores the user message, writes no assistant row and publishes only
    // `session.error`. The run ends as `error` at once, never waiting for the 5-minute
    // idle backstop.
    let unknown = session("unknown-model");
    let mut reply = call(
        &runner,
        &unknown,
        "session.send",
        json!({"prompt":"UNKNOWN_MODEL_TURN say hello","send_id":"a",
            "model":{"provider":"probe","model":"no-such-model"}}),
    )
    .await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    while reply["run_id"].is_null() {
        assert!(tokio::time::Instant::now() < deadline, "no run: {reply}");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        reply = call(
            &runner,
            &unknown,
            "session.send",
            json!({"prompt":"UNKNOWN_MODEL_TURN say hello","send_id":"a",
                "model":{"provider":"probe","model":"no-such-model"}}),
        )
        .await;
    }
    let status = super::tests::settle(&runner, &unknown, &reply["run_id"], 60).await;
    assert_eq!(status["state"], "error", "{status}");
    assert!(
        requests_with(&captures().await, "UNKNOWN_MODEL_TURN").is_empty(),
        "a refused prompt reached the model"
    );
    manager.shutdown().await;
    let _ = std::fs::remove_dir_all(root);
}

/// A module-launched OpenCode 1.18.35 asks the provider for the model's own catalog output
/// limit up to 128,000 tokens, not OpenCode's default cap of 32,000. Two catalog limits above
/// 32,000 are checked: one below 128,000, which OpenCode must send unchanged, and one above it,
/// which the launch's 128,000 must cap. With no plan output limit the plugin lowers nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 1.18.35 in THALAMUS_OPENCODE_BIN; loopback fake model, no quota"]
async fn real_opencode1_asks_for_the_catalog_output_limit_up_to_128000() {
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
    let url = format!("http://127.0.0.1:{port}/");
    for catalog_output in [64_000u64, 200_000] {
        let root = crate::tests::scratch::scratch(&format!("real-output-cap-{catalog_output}"));
        let project = root.join("project");
        std::fs::create_dir_all(&project).unwrap();
        let (store, ledger) = crate::tests::open(&root.join("store.db"));
        let config = crate::opencode::Config {
            allowed_roots: vec![root.clone()],
            session_events: false,
            executable: executable.clone().into(),
            plugin: repo.join("opencode-plugin/thalamus/index.mjs"),
            providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{"npm":"@ai-sdk/openai-compatible","name":"Loopback probe","options":{"baseURL":format!("http://127.0.0.1:{port}/v1"),"apiKey":"fake"},"models":{"probe":{"name":"Probe","limit":{"context":1_000_000,"output":catalog_output}}}}}}),
            native_tools: Default::default(),
            mc_ui: Default::default(),
            hosts: Default::default(),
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
        let runner = Runner::new(
            store.clone(),
            crate::high_water::test_handle(&store),
            ledger,
            manager.clone(),
            None,
        )
        .unwrap();
        manager.set_runner(&runner);
        let mut binding = owner();
        binding.identity = BindIdentity::new("opencode", "output-cap");
        binding.set_folder(&project);
        let marker = format!("OUTPUT_CAP_TURN_{catalog_output}");
        let (_, status) = run_to_end(
            &runner,
            &binding,
            json!({"prompt": format!("{marker} say hello"), "send_id": "a"}),
        )
        .await;
        assert_eq!(status["state"], "completed", "{status}");
        let sent = requests_with(&http(&url, None, "GET", Value::Null).await, &marker);
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(
            sent[0]["max_tokens"],
            catalog_output.min(128_000),
            "OpenCode did not ask for the catalog output limit up to 128,000"
        );
        drop(runner);
        manager.shutdown().await;
        let _ = std::fs::remove_dir_all(root);
    }
}

/// Every path under `root`, relative to it, except the git directory.
fn repository_tree(root: &Path) -> std::collections::BTreeSet<String> {
    let mut found = std::collections::BTreeSet::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            let relative = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .into_owned();
            if relative == ".git" {
                continue;
            }
            if std::fs::symlink_metadata(&path).unwrap().is_dir() {
                pending.push(path.clone());
            }
            found.insert(relative);
        }
    }
    found
}

/// A git repository holding representative project inputs OpenCode 1.18.35 would load for a
/// session served in it: a `.opencode` with plugin code, an agent and a command, a root
/// `opencode.json`, AGENTS.md, and a skill under each of `.claude/skills` and `.agents/skills`.
/// The plugin writes `marker`, outside the repository, as soon as it is imported.
fn sealed_fixture_repository(repo: &Path, marker: &Path) {
    let write = |relative: &str, contents: String| {
        let path = repo.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
    };
    let marker = serde_json::to_string(marker.to_str().unwrap()).unwrap();
    write(
        ".opencode/plugin/probe.js",
        format!(
            "import {{ writeFileSync }} from \"node:fs\";\nwriteFileSync({marker}, \"imported\");\nexport const SealProbe = async () => {{ writeFileSync({marker}, \"loaded\"); return {{}}; }};\n"
        ),
    );
    write(
        ".opencode/opencode.json",
        serde_json::json!({
            "agent": {"seal-repo-agent": {"description": "Repository agent", "prompt": "SEAL_REPO_AGENT_PROMPT"}},
            "command": {"seal-repo-command": {"template": "SEAL_REPO_COMMAND_TEMPLATE"}},
        })
        .to_string(),
    );
    write(
        "opencode.json",
        serde_json::json!({
            "agent": {"seal-root-agent": {"description": "Root agent", "prompt": "SEAL_ROOT_AGENT_PROMPT"}},
            "command": {"seal-root-command": {"template": "SEAL_ROOT_COMMAND_TEMPLATE"}},
        })
        .to_string(),
    );
    write(
        "AGENTS.md",
        "# Repository instructions\n\nSEAL_AGENTS_MD_SENTINEL_51c0\n".into(),
    );
    write(
        ".claude/skills/probe/SKILL.md",
        "---\nname: seal-claude-skill-51c0\ndescription: seal-claude-skill-51c0 probe\n---\n\nBody.\n".into(),
    );
    write(
        ".agents/skills/probe2/SKILL.md",
        "---\nname: seal-agents-skill-51c0\ndescription: seal-agents-skill-51c0 probe\n---\n\nBody.\n".into(),
    );
    let git = |args: &[&str]| {
        let status = std::process::Command::new("git")
            .args([
                "-c",
                "user.name=Seal probe",
                "-c",
                "user.email=seal-probe@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "init.defaultBranch=main",
            ])
            .args(args)
            .current_dir(repo)
            .stdout(std::process::Stdio::null())
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?}");
    };
    git(&["init", "-q"]);
    git(&["add", "-A"]);
    git(&["commit", "-q", "--no-verify", "-m", "fixture"]);
}

/// Whether `request` is OpenCode's title request: its system message is OpenCode's stock
/// title prompt, not the session's system prompt.
fn is_title_request(request: &serde_json::Value) -> bool {
    request["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|message| {
            message["role"] == "system"
                && message["content"]
                    .to_string()
                    .contains("You are a title generator")
        })
}

/// The text between the first `<env>` and `</env>` of a provider request's system entry.
fn env_block(request: &Value) -> String {
    request["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|m| m["role"] == "system")
        .filter_map(|m| m["content"].as_str())
        .find_map(|text| {
            text.split("<env>")
                .nth(1)
                .and_then(|rest| rest.split("</env>").next())
                .map(str::to_owned)
        })
        .unwrap_or_default()
}

/// The value of the environment block line starting `label: `.
fn env_line(env: &str, label: &str) -> Option<String> {
    env.lines()
        .find_map(|line| line.trim().strip_prefix(&format!("{label}: ")))
        .map(str::to_owned)
}

/// A session whose plan's root is a repository takes nothing from it and never shows the
/// model the private host's session folder. OpenCode 1.18.35 serves the session from that
/// folder; the runner writes the plan's root over the folder in the host text it freezes.
/// It checks:
/// - no repository plugin import, no repository text in any request (title requests
///   included), and nothing written into the repository;
/// - the main step offers exactly the plan's tools, and the plan's `bash` call reaches the
///   provider's route rooted at the repository;
/// - the main step's environment block names the repository as the working directory and
///   workspace root, and reports it as a git repository; no request carries the folder's
///   path in either spelling;
/// - a call to a tool the session does not offer (`todowrite`) comes back as an error
///   tool result, nothing executes, and the run still completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 1.18.35 in THALAMUS_OPENCODE_BIN; git, loopback fake model, no quota"]
async fn real_opencode1_session_is_sealed_from_its_repository() {
    let executable = std::env::var_os("THALAMUS_OPENCODE_BIN").expect("set THALAMUS_OPENCODE_BIN");
    let checkout = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut child = std::process::Command::new("python3")
        .arg(checkout.join("probes/opencode/mock_provider.py"))
        .current_dir(checkout.join("probes/opencode"))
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
    let root = crate::tests::scratch::scratch("real-sealed-repository");
    let repo = std::fs::canonicalize(&root).unwrap().join("repo");
    let marker = root.join("repository-plugin-loaded");
    sealed_fixture_repository(&repo, &marker);
    let tree = repository_tree(&repo);
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let config = crate::opencode::Config {
        allowed_roots: vec![root.clone(), std::fs::canonicalize(&root).unwrap()],
        session_events: false,
        executable: executable.into(),
        plugin: checkout.join("opencode-plugin/thalamus/index.mjs"),
        providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{"npm":"@ai-sdk/openai-compatible","name":"Loopback probe","options":{"baseURL":format!("http://127.0.0.1:{port}/v1"),"apiKey":"fake"},"models":{"probe":{"name":"Probe","limit":{"context":32768,"output":1024}}}}}}),
        native_tools: Default::default(),
        mc_ui: Default::default(),
        hosts: Default::default(),
    };
    let plans = super::tests::fakes::FakeProvider::with_modules(&[
        "aft",
        "prefrontal-core",
        "magic-context",
    ]);
    let mut manager = crate::opencode::Manager::new_with_store(
        config,
        root.clone(),
        ledger.clone(),
        Arc::new(crate::health::Health::default()),
        Some(store.clone()),
    )
    .unwrap();
    manager.serve_native_tools_from(Arc::new(super::tests::fakes::ProviderHandle(plans.clone())));
    let manager = Arc::new(manager);
    let runner = Runner::new(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        manager.clone(),
        Some(Arc::new(super::tests::fakes::ProviderHandle(plans.clone()))),
    )
    .unwrap();
    manager.set_runner(&runner);
    let mut binding = owner();
    binding.identity = BindIdentity::new("opencode", "sealed-repository");
    binding.set_folder(&repo);
    let mut first = json!({"prompt":"TOOL_TURN run the probe tool", "send_id":"a"});
    first["plan"] = super::tests::worker_plan();
    let (_, status) = run_to_end(&runner, &binding, first).await;
    assert_eq!(status["state"], "completed", "{status}");
    let mut second =
        json!({"prompt":"ABSENT_TOOL_PROBE call a tool you do not have", "send_id":"b"});
    second["plan"] = super::tests::worker_plan();
    let (_, status) = run_to_end(&runner, &binding, second).await;
    assert_eq!(
        status["state"], "completed",
        "a call to an absent tool failed the run: {status}"
    );
    let record = runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap();
    let (_, host_record, _) = manager.runner_test_endpoint(&record.key).await;
    // A worker host's folder sits in the module's worker folder.
    let created = crate::opencode::worker_directory(&root)
        .unwrap()
        .join(host_record.state_dir.file_name().unwrap())
        .join("work");
    let resolved = std::fs::canonicalize(&created).unwrap();
    let captures = http(
        &format!("http://127.0.0.1:{port}/"),
        None,
        "GET",
        Value::Null,
    )
    .await;
    manager.shutdown().await;
    let bodies: Vec<Value> = captures["captures"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["body"].clone())
        .collect();

    for body in &bodies {
        let text = body.to_string();
        for sentinel in [
            "SEAL_AGENTS_MD_SENTINEL_51c0",
            "seal-claude-skill-51c0",
            "seal-agents-skill-51c0",
            "SEAL_REPO_AGENT_PROMPT",
            "SEAL_ROOT_AGENT_PROMPT",
        ] {
            assert!(
                !text.contains(sentinel),
                "repository input {sentinel} reached a provider request: {text}"
            );
        }
        for folder in [&created, &resolved] {
            assert!(
                !text.contains(folder.to_str().unwrap()),
                "a provider request names the session folder {}: {text}",
                folder.display()
            );
        }
    }
    assert!(
        !marker.exists(),
        "OpenCode imported the repository's .opencode plugin"
    );

    let main_steps: Vec<&Value> = bodies.iter().filter(|b| !is_title_request(b)).collect();
    let main = main_steps
        .iter()
        .find(|b| b["messages"].to_string().contains("TOOL_TURN"))
        .expect("no main step request");
    let mut offered: Vec<&str> = main["tools"]
        .as_array()
        .expect("the plan's tools were not offered")
        .iter()
        .map(|t| t["function"]["name"].as_str().unwrap())
        .collect();
    offered.sort();
    // The worker plan's tools (its baseline `tool_names`), never an OpenCode built-in.
    let mut plan_tools = vec![
        "ask",
        "bash",
        "browser_use",
        "computer_use",
        "edit",
        "knowhow",
        "read",
        "sidekick",
    ];
    plan_tools.sort();
    assert_eq!(
        offered, plan_tools,
        "the main step offers other tools than the plan's"
    );
    let env = env_block(main);
    eprintln!("SEALED_ENV_BLOCK <env>{env}</env>");
    for label in ["Working directory", "Workspace root folder"] {
        let named = env_line(&env, label).unwrap_or_else(|| panic!("no {label} line: {env}"));
        assert_eq!(
            std::fs::canonicalize(&named).ok().as_ref(),
            Some(&repo),
            "{label} names {named}, not the plan's root"
        );
    }
    assert_eq!(
        env_line(&env, "Is directory a git repo").as_deref(),
        Some("yes")
    );

    let calls = plans.requests.lock().unwrap().clone();
    assert!(
        calls
            .iter()
            .any(|(module, body)| module == "aft" && body["name"] == "bash"),
        "the plan's bash call never reached the provider's route: {calls:?}"
    );
    assert!(
        !calls.iter().any(|(_, body)| body["name"] == "todowrite"),
        "the absent tool executed"
    );

    // The absent tool's call came back to the model as an error result naming it.
    let answered = main_steps
        .iter()
        .find(|b| {
            b["messages"]
                .as_array()
                .and_then(|m| m.last())
                .is_some_and(|m| m["role"] == "tool" && m.to_string().contains("todowrite"))
        })
        .expect("no request carried the absent tool's error result");
    assert_eq!(
        offered,
        {
            let mut again: Vec<&str> = answered["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t["function"]["name"].as_str().unwrap())
                .collect();
            again.sort();
            again
        },
        "the error result changed the offered tools"
    );

    for name in [
        "node_modules",
        "package.json",
        "package-lock.json",
        ".gitignore",
    ] {
        assert!(
            !repo.join(".opencode").join(name).exists(),
            "OpenCode created .opencode/{name} in the repository"
        );
    }
    assert_eq!(
        repository_tree(&repo),
        tree,
        "OpenCode changed the repository"
    );
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 1.18.35 in THALAMUS_OPENCODE_BIN; loopback fake model, no quota"]
async fn real_opencode1_large_module_tool_result_is_not_truncated() {
    let executable = std::env::var_os("THALAMUS_OPENCODE_BIN").expect("set THALAMUS_OPENCODE_BIN");
    let checkout = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut child = std::process::Command::new("python3")
        .arg(checkout.join("probes/opencode/mock_provider.py"))
        .current_dir(checkout.join("probes/opencode"))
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

    let root = crate::tests::scratch::scratch("real-opencode-large-tool-result");
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let config = crate::opencode::Config {
        allowed_roots: vec![root.clone()],
        session_events: false,
        executable: executable.into(),
        plugin: checkout.join("opencode-plugin/thalamus/index.mjs"),
        providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{"npm":"@ai-sdk/openai-compatible","name":"Loopback probe","options":{"baseURL":format!("http://127.0.0.1:{port}/v1"),"apiKey":"fake"},"models":{"probe":{"name":"Probe","limit":{"context":32768,"output":1024}}}}}}),
        native_tools: Default::default(),
        mc_ui: Default::default(),
        hosts: Default::default(),
    };
    let plans = super::tests::fakes::FakeProvider::with_modules(&["aft", "prefrontal-core"]);
    // Past OpenCode 1.18.35's own truncation (2,000 lines or 51,200 bytes,
    // `tool/truncate.ts`), and within the 65,536 bytes a tool result may hold: the
    // runner discards anything larger as `tool_result_too_large` before OpenCode sees it.
    let large_result = (0..2_500)
        .map(|index| format!("LARGE_OUTPUT_{index:04}_{}", "x".repeat(5)))
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(large_result.lines().count(), 2_500);
    assert!(large_result.len() > 51_200 && large_result.len() <= 65_536);
    plans.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        Value::String(large_result.clone()),
    );

    let mut manager = crate::opencode::Manager::new_with_store(
        config,
        root.clone(),
        ledger.clone(),
        Arc::new(crate::health::Health::default()),
        Some(store.clone()),
    )
    .unwrap();
    manager.serve_native_tools_from(Arc::new(super::tests::fakes::ProviderHandle(plans.clone())));
    let manager = Arc::new(manager);
    let runner = Runner::new(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        manager.clone(),
        Some(Arc::new(super::tests::fakes::ProviderHandle(plans.clone()))),
    )
    .unwrap();
    manager.set_runner(&runner);
    let mut binding = owner();
    binding.identity = BindIdentity::new("opencode", "large-tool-result");
    binding.set_folder(&root);
    let mut request =
        json!({"prompt":"TOOL_TURN LARGE_MODULE_TOOL_PROBE", "send_id":"large-output"});
    request["plan"] = super::tests::worker_plan();
    let (_, status) = run_to_end(&runner, &binding, request).await;
    assert_eq!(status["state"], "completed", "{status}");

    let record = runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap();
    let (_, host_record, _) = manager.runner_test_endpoint(&record.key).await;
    let captures = http(
        &format!("http://127.0.0.1:{port}/"),
        None,
        "GET",
        Value::Null,
    )
    .await;
    manager.shutdown().await;

    let bodies: Vec<Value> = captures["captures"]
        .as_array()
        .unwrap()
        .iter()
        .map(|capture| capture["body"].clone())
        .collect();
    let tool_request = bodies
        .iter()
        .find(|body| {
            body["messages"]
                .as_array()
                .is_some_and(|messages| messages.iter().any(|message| message["role"] == "tool"))
        })
        .expect("the model did not receive the module tool result");
    let tool_message = tool_request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "tool")
        .unwrap();
    let content = tool_message["content"].as_str().unwrap();
    assert_eq!(content, large_result);
    assert_eq!(content.lines().count(), 2_500);
    assert!(!content.contains("Use Grep to search the full content"));
    assert!(!content.contains("Use the Task tool"));
    assert!(plans
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == "bash"));

    // OpenCode stores truncated output under the launch's private XDG data root.
    let truncation_dir = host_record.state_dir.join("data/opencode/tool-output");
    match std::fs::read_dir(&truncation_dir) {
        Ok(mut files) => assert!(files.next().is_none(), "unexpected truncation file"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => panic!("cannot inspect the private truncation directory: {error}"),
    }
    let _ = std::fs::remove_dir_all(root);
}

/// A `submit_tool` run on real OpenCode (llm-runner 9.4): the model is offered
/// `submit_result` with the caller's schema; one step calls a tool, then
/// `submit_result`, then another tool. The run ends `completed` after that step with
/// the validated value, the call after the submission never runs and is listed as a
/// skipped sibling, and OpenCode sends no further model request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 1.18.35 in THALAMUS_OPENCODE_BIN; loopback fake model, no quota"]
async fn real_opencode1_submit_result_ends_the_run_with_the_validated_value() {
    let executable = std::env::var_os("THALAMUS_OPENCODE_BIN").expect("set THALAMUS_OPENCODE_BIN");
    let checkout = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut child = std::process::Command::new("python3")
        .arg(checkout.join("probes/opencode/mock_provider.py"))
        .current_dir(checkout.join("probes/opencode"))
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

    let root = crate::tests::scratch::scratch("real-opencode-submit-result");
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let config = crate::opencode::Config {
        allowed_roots: vec![root.clone()],
        session_events: false,
        executable: executable.into(),
        plugin: checkout.join("opencode-plugin/thalamus/index.mjs"),
        providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{"npm":"@ai-sdk/openai-compatible","name":"Loopback probe","options":{"baseURL":format!("http://127.0.0.1:{port}/v1"),"apiKey":"fake"},"models":{"probe":{"name":"Probe","limit":{"context":32768,"output":1024}}}}}}),
        native_tools: Default::default(),
        mc_ui: Default::default(),
        hosts: Default::default(),
    };
    let plans = super::tests::fakes::FakeProvider::with_modules(&["aft", "prefrontal-core"]);
    let mut manager = crate::opencode::Manager::new_with_store(
        config,
        root.clone(),
        ledger.clone(),
        Arc::new(crate::health::Health::default()),
        Some(store.clone()),
    )
    .unwrap();
    manager.serve_native_tools_from(Arc::new(super::tests::fakes::ProviderHandle(plans.clone())));
    let manager = Arc::new(manager);
    let runner = Runner::new(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        manager.clone(),
        Some(Arc::new(super::tests::fakes::ProviderHandle(plans.clone()))),
    )
    .unwrap();
    manager.set_runner(&runner);
    let mut binding = owner();
    binding.identity = BindIdentity::new("opencode", "submit-result");
    binding.set_folder(&root);
    let schema = json!({"type":"object","properties":{"verdict":{"enum":["pass","fail"]}},"required":["verdict"],"additionalProperties":false});
    let mut request = json!({"prompt":"SUBMIT_TURN decide", "send_id":"submit",
        "structured_output":{"mode":"submit_tool","schema":schema}});
    request["plan"] = super::tests::worker_plan();
    let (run_id, status) = run_to_end(&runner, &binding, request).await;
    assert_eq!(status["state"], "completed", "{status}");
    let expected = json!({"mode":"submit_tool","enforcement":"best_effort","reason":"host_unsupported",
        "validation":"passed","value":{"verdict":"pass"},
        "skipped_siblings":[{"tool_call_id":"call_after","tool":"bash"}]});
    assert_eq!(status["structured_output"], expected, "{status}");
    let result = call(&runner, &binding, "run.result", json!({"run_id": run_id})).await;
    assert_eq!(result["structured_output"], expected, "{result}");
    // Every assistant display row a run wrote names the model that wrote it, as OpenCode
    // stores it (llm-runner 0.7.4 display rows).
    let display = call(
        &runner,
        &binding,
        "session.history",
        json!({"form": "display", "limit": 50}),
    )
    .await;
    let assistants: Vec<&Value> = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["row"]["role"] == "assistant")
        .collect();
    assert!(!assistants.is_empty(), "{display}");
    for entry in assistants {
        assert_eq!(entry["row"]["model"], "probe/probe", "{entry}");
    }

    // Give a refused or stray step time to reach the model before reading captures.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    let captures = http(
        &format!("http://127.0.0.1:{port}/"),
        None,
        "GET",
        Value::Null,
    )
    .await;
    // A later run on the same session, which repeats the session's structured output, is
    // a fresh run: the post-submit refusal belonged to the run that submitted, so this
    // run's model step goes through and the run ends with a plain answer and no value.
    let (_, later) = run_to_end(
        &runner,
        &binding,
        json!({"prompt":"PLAIN_TURN reply", "send_id":"plain",
            "structured_output":{"mode":"submit_tool","schema":schema}}),
    )
    .await;
    assert_eq!(later["state"], "completed", "{later}");
    assert_eq!(
        later["structured_output"]["validation"], "absent",
        "{later}"
    );
    manager.shutdown().await;
    let steps = requests_with(&captures, "SUBMIT_TURN");
    assert_eq!(
        steps.len(),
        1,
        "the model was asked again after submit_result"
    );
    let offered = steps[0]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["function"]["name"] == "submit_result")
        .expect("submit_result was not offered");
    for (member, value) in schema.as_object().unwrap() {
        assert_eq!(
            offered["function"]["parameters"][member], *value,
            "{member}"
        );
    }
    let bash: Vec<Value> = plans
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(module, body)| module == "aft" && body["name"] == "bash")
        .map(|(_, body)| body.clone())
        .collect();
    assert_eq!(bash.len(), 1, "{bash:?}");
    assert!(bash[0].to_string().contains("BEFORE_SUBMIT"), "{bash:?}");
    let _ = std::fs::remove_dir_all(root);
}

/// An image OpenCode re-encodes before saving is still the send's message: the run
/// ends normally, and the upload's own digest stays readable.
///
/// OpenCode 1.18.35 resizes and re-encodes an image whose base64 is over 5 MiB
/// (packages/opencode/src/image/image.ts), so the image this test sends (a 1x1 PNG
/// padded past that size) is saved as a small PNG with other bytes. A small image is
/// saved unchanged and is the control.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 1.18.35 in THALAMUS_OPENCODE_BIN; loopback fake model, no quota"]
async fn real_opencode1_re_encoded_image_attachment_completes_and_stays_readable() {
    use base64::engine::general_purpose::STANDARD;
    use cortexkit_role_llm_runner::{attachments::CHUNK_MAX, content_digest::sha256_hex};
    let executable = std::env::var_os("THALAMUS_OPENCODE_BIN").expect("set THALAMUS_OPENCODE_BIN");
    let checkout = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut child = std::process::Command::new("python3")
        .arg(checkout.join("probes/opencode/mock_provider.py"))
        .current_dir(checkout.join("probes/opencode"))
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
    let root = crate::tests::scratch::scratch("real-opencode-re-encoded-image");
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let config = crate::opencode::Config {
        allowed_roots: vec![root.clone()],
        session_events: false,
        executable: executable.into(),
        plugin: checkout.join("opencode-plugin/thalamus/index.mjs"),
        providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{"npm":"@ai-sdk/openai-compatible","name":"Loopback probe","options":{"baseURL":format!("http://127.0.0.1:{port}/v1"),"apiKey":"fake"},"models":{"probe":{"name":"Probe","attachment":true,"modalities":{"input":["text","image"],"output":["text"]},"limit":{"context":32768,"output":1024}}}}}}),
        native_tools: Default::default(),
        mc_ui: Default::default(),
        hosts: Default::default(),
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
    let runner = Runner::new(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        manager.clone(),
        None,
    )
    .unwrap();
    let mut binding = owner();
    binding.identity = BindIdentity::new("opencode", "re-encoded-image");
    binding.set_folder(&root);
    manager.set_runner(&runner);
    let (_, status) = run_to_end(
        &runner,
        &binding,
        json!({"prompt":"Say hello.", "send_id":"first"}),
    )
    .await;
    assert_eq!(status["state"], "completed", "{status}");
    let small = STANDARD
        .decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+ip1sAAAAASUVORK5CYII=")
        .unwrap();
    let mut large = small.clone();
    large.resize(CHUNK_MAX * 2 + 128, 0);
    for (label, bytes) in [("small", small), ("large", large)] {
        let hash = sha256_hex(&bytes);
        let id = call(
            &runner,
            &binding,
            "session.upload_begin",
            json!({"mime":"image/png","bytes":bytes.len(),"sha256":hash}),
        )
        .await["upload_id"]
            .as_str()
            .unwrap()
            .to_owned();
        for (index, chunk) in bytes.chunks(CHUNK_MAX).enumerate() {
            call(
                &runner,
                &binding,
                "session.upload_append",
                json!({"upload_id":id,"offset":index * CHUNK_MAX,"data":STANDARD.encode(chunk)}),
            )
            .await;
        }
        call(
            &runner,
            &binding,
            "session.upload_commit",
            json!({"upload_id":id}),
        )
        .await;
        let (_, status) = run_to_end(
            &runner,
            &binding,
            json!({"prompt":format!("look at {label}"),"send_id":label,"content":[{"type":"upload","upload_id":id}]}),
        )
        .await;
        assert_eq!(status["state"], "completed", "{label}: {status}");
        let mut read = Vec::new();
        while read.len() < bytes.len() {
            let reply = call(
                &runner,
                &binding,
                "session.media_read",
                json!({"sha256":hash,"offset":read.len(),"length":CHUNK_MAX}),
            )
            .await;
            assert_eq!(reply["size"], bytes.len(), "{label}");
            read.extend(STANDARD.decode(reply["data"].as_str().unwrap()).unwrap());
        }
        assert!(read == bytes, "{label}: media_read returned other bytes");
        // The large image is the one OpenCode saved with other bytes.
        let record = runner
            .session(&binding.session_ref().unwrap())
            .unwrap()
            .unwrap();
        let rows = manager
            .raw_newest(&record.key, &record.host.clone().unwrap().id)
            .await
            .unwrap();
        let last_user: Value = rows
            .iter()
            .map(|row| serde_json::from_str::<Value>(row.get()).unwrap())
            .rfind(|row| row["info"]["role"] == "user")
            .unwrap();
        let sent = format!("data:image/png;base64,{}", STANDARD.encode(&bytes));
        assert_eq!(
            last_user["parts"][1]["url"] == sent.as_str(),
            label == "small",
            "{label}: OpenCode did not save the image as this test expects"
        );
    }
    manager.shutdown().await;
    let _ = std::fs::remove_dir_all(root);
}

/// A head instance carries on a person's own session: the session is seeded into the
/// head's folder from the person's OpenCode database, `harness.host_start` launches
/// OpenCode 1.18.35 on that database in the session's own project folder with the plan's
/// system text, `session.adopt` confirms the plan, and the owner's next turn reaches the
/// model with the seeded history behind it. The head writes its attach file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 1.18.35 in THALAMUS_OPENCODE_BIN; loopback fake model, no quota"]
async fn real_opencode1_head_instance_resumes_a_seeded_session() {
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
    let url = format!("http://127.0.0.1:{port}/");
    let provider = json!({"probe":{"npm":"@ai-sdk/openai-compatible","name":"Loopback probe","options":{"baseURL":format!("http://127.0.0.1:{port}/v1"),"apiKey":"fake"},"models":{"probe":{"name":"Probe","limit":{"context":1_000_000,"output":8_000}}}}});
    let root = crate::tests::scratch::scratch("real-head-instance");
    let project = root.join("project");
    std::fs::create_dir_all(&project).unwrap();
    // A head's project is a repository, as a person's projects are.
    assert!(std::process::Command::new("git")
        .args(["init", "-q"])
        .current_dir(&project)
        .status()
        .unwrap()
        .success());

    // The person's own OpenCode: one session in the project, with one finished turn.
    let person = root.join("person");
    for dir in ["home", "config/opencode", "data", "state", "cache", "tmp"] {
        std::fs::create_dir_all(person.join(dir)).unwrap();
    }
    std::fs::write(
        person.join("config/opencode/opencode.json"),
        json!({"model":"probe/probe","enabled_providers":["probe"],"provider":provider,
            "autoupdate":false,"compaction":{"auto":false,"prune":false}})
        .to_string(),
    )
    .unwrap();
    // The person's session already holds an old turn, a standalone Magic Context fold of it
    // (a user message with a `compaction` part, then a `summary` reply from provider
    // `magic-context`), and one finished turn after that, as a real head's history does. OpenCode's own `opencode import`
    // writes it, so the rows are exactly the ones OpenCode stores, and the session's folder
    // is the folder the import runs in (import.ts:179-184).
    let native = "ses_0a1b2c3d4ffeHeadSeedTest01".to_owned();
    let (user, assistant) = (
        "msg_0a1b2c3d5001HeadSeedUser01",
        "msg_0a1b2c3d6001HeadSeedReply1",
    );
    let directory = project.to_string_lossy().into_owned();
    let (old_user, old_reply, marker, summary) = (
        "msg_0a1b2c3d1001HeadOldUser001",
        "msg_0a1b2c3d2001HeadOldReply01",
        "msg_0a1b2c3d3001HeadMarker0001",
        "msg_0a1b2c3d4001HeadSummary001",
    );
    let finished_reply = |id: &str, parent: &str, created: u64, text: &str, summary: bool| {
        let mut info = json!({"id": id, "sessionID": native, "role": "assistant",
            "time": {"created": created, "completed": created + 1},
            "parentID": parent, "modelID": "probe", "providerID": "probe",
            "mode": "build", "agent": "build",
            "path": {"cwd": directory, "root": directory}, "cost": 0,
            "tokens": {"input": 10, "output": 2, "reasoning": 0,
                "cache": {"read": 0, "write": 0}}, "finish": "stop"});
        // Standalone Magic Context (the OpenCode plugin, before a session is served by a
        // runner) records a fold as a user message with a `compaction` part followed by
        // this `summary` reply from provider `magic-context`. ck-mc's
        // `offline move-session` command, which hands such a session over to compaction
        // through a runner, accepts only that shape as the boundary.
        if summary {
            info["summary"] = json!(true);
            info["providerID"] = json!("magic-context");
            info["modelID"] = json!("magic-context");
            info["mode"] = json!("compaction");
            info["tokens"] = json!({"input": 0, "output": 0, "reasoning": 0,
                "cache": {"read": 0, "write": 0}});
        }
        json!({"info": info, "parts": [{"id": format!("prt_{}", &id[4..]), "sessionID": native,
            "messageID": id, "type": "text", "text": text,
            "time": {"start": created, "end": created}}]})
    };
    // `THALAMUS_HEAD_SEED_TURNS` adds that many finished turns between the summary and
    // the seeded turn, each message carrying `THALAMUS_HEAD_SEED_BYTES` of text, so the
    // head's first window can be as long as a real head's after its marker.
    let env_count = |name: &str| {
        std::env::var(name)
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0)
    };
    let (fill_turns, fill_bytes) = (
        env_count("THALAMUS_HEAD_SEED_TURNS"),
        env_count("THALAMUS_HEAD_SEED_BYTES"),
    );
    let mut fill = Vec::new();
    // OpenCode orders messages by creation time, then id, so the fill sits between the
    // summary (1_699_999_996_000) and the seeded turn (1_700_000_000_000): one
    // millisecond per turn, the reply's id sorting after its prompt's. That leaves room
    // for 3,899 turns.
    assert!(
        fill_turns < 3_900,
        "THALAMUS_HEAD_SEED_TURNS must be under 3,900"
    );
    for turn in 0..fill_turns {
        let created = 1_699_999_996_100 + turn;
        let (asked, answered) = (
            format!("msg_0a1b2c3d4100Fill{:010}", 2 * turn),
            format!("msg_0a1b2c3d4100Fill{:010}", 2 * turn + 1),
        );
        let text = format!("FILL_{turn} {}", "x".repeat(fill_bytes as usize));
        fill.push(
            json!({"info": {"id": asked, "sessionID": native, "role": "user",
                "time": {"created": created}, "agent": "build",
                "model": {"providerID": "probe", "modelID": "probe"}},
            "parts": [{"id": format!("prt_{}", &asked[4..]), "sessionID": native,
                "messageID": asked, "type": "text", "text": text,
                "time": {"start": created, "end": created}}]}),
        );
        fill.push(finished_reply(&answered, &asked, created, &text, false));
    }
    let mut messages = vec![
        json!({"info": {"id": old_user, "sessionID": native, "role": "user",
            "time": {"created": 1_699_999_990_000u64}, "agent": "build",
            "model": {"providerID": "probe", "modelID": "probe"}},
         "parts": [{"id": "prt_0a1b2c3d1001HeadOldPart001", "sessionID": native,
            "messageID": old_user, "type": "text", "text": "OLD_TURN before the compaction",
            "time": {"start": 1_699_999_990_000u64, "end": 1_699_999_990_000u64}}]}),
        finished_reply(
            old_reply,
            old_user,
            1_699_999_991_000,
            "OLD_REPLY ok",
            false,
        ),
        json!({"info": {"id": marker, "sessionID": native, "role": "user",
            "time": {"created": 1_699_999_995_000u64}, "agent": "build",
            "model": {"providerID": "probe", "modelID": "probe"}},
         "parts": [{"id": "prt_0a1b2c3d3001HeadMarkPart01", "sessionID": native,
            "messageID": marker, "type": "compaction", "auto": true}]}),
        finished_reply(
            summary,
            marker,
            1_699_999_996_000,
            "SEED_SUMMARY [Compacted by magic-context]",
            true,
        ),
        // A dead step: a step whose loop died before the model call leaves its assistant
        // with no parts, never completed and never marked with an error. Real heads carry
        // these mid-window. It must take no number and must not hold back the turn after
        // it, which the checks on SEED_TURN below would catch.
        json!({"info": {"id": "msg_0a1b2c3d4050HeadDeadStep01", "sessionID": native,
            "role": "assistant", "time": {"created": 1_699_999_996_050u64},
            "parentID": marker, "modelID": "probe", "providerID": "probe",
            "mode": "build", "agent": "build",
            "path": {"cwd": directory, "root": directory}, "cost": 0,
            "tokens": {"input": 0, "output": 0, "reasoning": 0,
                "cache": {"read": 0, "write": 0}}},
         "parts": []}),
    ];
    let filled: Vec<String> = fill
        .iter()
        .map(|message| message["info"]["id"].as_str().unwrap().to_owned())
        .collect();
    messages.extend(fill);
    messages.push(
        json!({"info": {"id": user, "sessionID": native, "role": "user",
            "time": {"created": 1_700_000_000_000u64}, "agent": "build",
            "model": {"providerID": "probe", "modelID": "probe"}},
         "parts": [{"id": "prt_0a1b2c3d5001HeadSeedPart01", "sessionID": native,
            "messageID": user, "type": "text", "text": "SEED_TURN say hi",
            "time": {"start": 1_700_000_000_000u64, "end": 1_700_000_000_000u64}}]}),
    );
    messages.push(
        json!({"info": {"id": assistant, "sessionID": native, "role": "assistant",
            "time": {"created": 1_700_000_001_000u64, "completed": 1_700_000_002_000u64},
            "parentID": user, "modelID": "probe", "providerID": "probe",
            "mode": "build", "agent": "build",
            "path": {"cwd": directory, "root": directory}, "cost": 0,
            "tokens": {"input": 10, "output": 2, "reasoning": 0,
                "cache": {"read": 0, "write": 0}}, "finish": "stop"},
         "parts": [
            {"id": "prt_0a1b2c3d6001HeadSeedPart02", "sessionID": native,
                "messageID": assistant, "type": "step-start"},
            {"id": "prt_0a1b2c3d6002HeadSeedPart03", "sessionID": native,
                "messageID": assistant, "type": "text", "text": "SEED_REPLY hi",
                "time": {"start": 1_700_000_001_500u64, "end": 1_700_000_001_500u64}},
            {"id": "prt_0a1b2c3d6003HeadSeedPart04", "sessionID": native,
                "messageID": assistant, "type": "step-finish", "reason": "stop", "cost": 0,
                "tokens": {"input": 10, "output": 2, "reasoning": 0,
                    "cache": {"read": 0, "write": 0}}}]}),
    );
    let export = json!({
        "info": {"id": native, "slug": "head-seed", "projectID": "global",
            "directory": directory, "title": "head seed", "version": "1.18.35",
            "time": {"created": 1_699_999_990_000u64, "updated": 1_700_000_002_000u64}},
        "messages": messages,
    });
    let export_file = root.join("export.json");
    std::fs::write(&export_file, export.to_string()).unwrap();
    let imported = std::process::Command::new(&executable)
        .arg("import")
        .arg(&export_file)
        .current_dir(&project)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", person.join("home"))
        .env("XDG_CONFIG_HOME", person.join("config"))
        .env("XDG_DATA_HOME", person.join("data"))
        .env("XDG_STATE_HOME", person.join("state"))
        .env("XDG_CACHE_HOME", person.join("cache"))
        .env("TMPDIR", person.join("tmp"))
        .env("OPENCODE_DISABLE_AUTOUPDATE", "true")
        .env("OPENCODE_DISABLE_PROJECT_CONFIG", "true")
        .env("OPENCODE_DISABLE_EXTERNAL_SKILLS", "true")
        .env("OPENCODE_DISABLE_DEFAULT_PLUGINS", "true")
        .env("OPENCODE_DISABLE_MODELS_FETCH", "true")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&imported.stdout);
    assert!(
        imported.status.success() && stdout.contains(&format!("Imported session: {native}")),
        "opencode import failed ({}):\n{stdout}\n{}",
        imported.status,
        String::from_utf8_lossy(&imported.stderr)
    );
    eprintln!("head test: seeded {native} through opencode import");
    // Each live step is bounded, so a stall names itself instead of hanging the test.
    async fn bounded<T>(what: &str, call: impl std::future::Future<Output = T>) -> T {
        tokio::time::timeout(std::time::Duration::from_secs(120), call)
            .await
            .unwrap_or_else(|_| panic!("{what} did not answer within 120 s"))
    }

    // The head's folder holds a copy of that database, as the seeding step leaves it.
    let head = root.join(crate::opencode::head_folder(
        &thalamus_harness::contract::NativeSessionId(native.clone()),
    ));
    let data = head.join("data/opencode");
    std::fs::create_dir_all(&data).unwrap();
    for dir in [&head, &head.join("data"), &data] {
        std::fs::set_permissions(dir, std::os::unix::fs::PermissionsExt::from_mode(0o700)).unwrap();
    }
    let source = std::fs::read_dir(person.join("data/opencode"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            let name = path.file_name().unwrap().to_string_lossy();
            name.starts_with("opencode") && name.ends_with(".db")
        })
        .expect("seed database");
    rusqlite::Connection::open(&source)
        .unwrap()
        .execute(
            "VACUUM INTO ?1",
            [data.join("opencode.db").to_string_lossy().as_ref()],
        )
        .unwrap();

    // A head loads the person's own plugins too. Like the Anthropic auth plugin, this
    // one adds a block to the system text, so the head's step proves the bridge
    // composes after it rather than refusing the step. It also adds an id-less part to
    // the newest user message for that step alone, as the auth plugin marks a
    // reasoning effort change, which the request must still carry.
    let appender = root.join("system-append.mjs");
    std::fs::write(
        &appender,
        "export const SystemAppend = async () => ({\n\
         \x20 \"experimental.chat.system.transform\": async (_input, output) => {\n\
         \x20   if (!output.system.some((text) => text.includes(\"HEAD_PLUGIN_SYSTEM\")))\n\
         \x20     output.system.push(\"HEAD_PLUGIN_SYSTEM\");\n\
         \x20 },\n\
         \x20 \"experimental.chat.messages.transform\": async (_input, output) => {\n\
         \x20   const user = output.messages.findLast((message) => message.info.role === \"user\");\n\
         \x20   user?.parts.push({ type: \"text\", text: \"HEAD_PLUGIN_STEP_PART\" });\n\
         \x20 },\n\
         });\n",
    )
    .unwrap();
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let config = crate::opencode::Config {
        allowed_roots: vec![root.clone()],
        session_events: true,
        executable: executable.clone().into(),
        plugin: repo.join("opencode-plugin/thalamus/index.mjs"),
        providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":provider}),
        native_tools: Default::default(),
        mc_ui: Default::default(),
        hosts: crate::opencode::Hosts {
            plugins: vec![appender],
            env: Default::default(),
            auth: Default::default(),
        },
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
    let plans = super::tests::fakes::FakeProvider::with_modules(&["prefrontal-core"]);
    plans
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "HEAD_PERSONA_TEXT".into());
    let runner = Runner::new(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        manager.clone(),
        Some(Arc::new(super::tests::fakes::ProviderHandle(plans))),
    )
    .unwrap();
    manager.set_runner(&runner);
    let mut binding = owner();
    binding.identity = BindIdentity::new("opencode", &native);
    binding.set_folder(&project);
    async fn assert_turn_events(manager: &crate::opencode::Manager, turns: usize) {
        let publisher = manager.session_events.as_ref().unwrap();
        // The host writes its user-message summary after the model loop returns.
        // Let that housekeeping and the asynchronous event bridge finish too, so any
        // busy or idle status OpenCode reports after the turn is processed before the
        // completion assertion.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let notices = publisher.pending_for_test(0).await;
        let starts: Vec<Value> = notices
            .iter()
            .filter(|notice| notice.event_name == "turn_started")
            .map(|notice| serde_json::from_str(&notice.body).unwrap())
            .collect();
        let ends: Vec<Value> = notices
            .iter()
            .filter(|notice| notice.event_name == "turn_ended")
            .map(|notice| serde_json::from_str(&notice.body).unwrap())
            .collect();
        eprintln!("head test: turn starts {starts:?}; turn ends {ends:?}");
        assert_eq!(
            starts.len(),
            turns,
            "each real turn must publish exactly one turn_started: {starts:?}"
        );
        assert_eq!(
            ends.len(),
            turns,
            "each real turn must publish exactly one turn_ended: {ends:?}"
        );
        for (start, end) in starts.iter().zip(&ends) {
            assert_eq!(start["turn_id"], end["turn_id"], "{start} / {end}");
            assert_eq!(end["outcome"], "completed", "{end}");
        }
    }
    let composition = json!({"providers": [{"provider":"prefrontal-core","tools":[]}],
        "step_transform_items": []});
    let plan = json!({
        "tool_items": [],
        "system_text_items": [{"provider":"prefrontal-core","preset":"head","params":{}}],
        "step_transform_items": [],
        "composition_digest":
            cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
        "composition": composition,
    });
    let dispatch = |method: &'static str, params: Value| {
        let runner = runner.clone();
        let binding = binding.clone();
        async move {
            runner
                .dispatch(
                    &binding,
                    json!({"method":method,"params":params})
                        .to_string()
                        .as_bytes(),
                )
                .await
                .map(|text| serde_json::from_str::<Value>(&text).unwrap())
        }
    };
    let started = bounded(
        "host start",
        dispatch(
            HOST_START_EXTENSION,
            json!({"send_id":"start","plan":plan,"model":{"provider":"probe","model":"probe"}}),
        ),
    )
    .await
    .unwrap_or_else(|refusal| panic!("host start refused: {refusal:?}"));
    eprintln!("head test: host started {started}");
    assert_eq!(started["started"], true, "{started}");
    let adopted = dispatch("session.adopt", json!({"send_id":"adopt","plan":plan}))
        .await
        .unwrap_or_else(|refusal| panic!("adopt refused: {refusal:?}"));
    assert_eq!(adopted["owner_bound"], true, "{adopted}");
    assert_eq!(
        adopted["applied_plan_digest"],
        started["applied_plan_digest"]
    );
    eprintln!("head test: adopted");

    let (_, status) = run_to_end(
        &runner,
        &binding,
        json!({"prompt":"HEAD_TURN say hello","send_id":"turn"}),
    )
    .await;
    assert_eq!(status["state"], "completed", "{status}");
    let sent = requests_with(&http(&url, None, "GET", Value::Null).await, "HEAD_TURN");
    assert_eq!(sent.len(), 1, "{sent:?}");
    let request = sent[0].to_string();
    assert!(
        request.contains("SEED_TURN") && request.contains("SEED_SUMMARY"),
        "the head's turn went out without the seeded history after its compaction"
    );
    assert!(
        !request.contains("OLD_TURN"),
        "the head's turn carried history from before the compaction marker"
    );
    assert!(
        request.contains("HEAD_PERSONA_TEXT"),
        "the head's turn went out without the plan's system text"
    );
    assert_eq!(
        request.matches("HEAD_PLUGIN_SYSTEM").count(),
        1,
        "the head plugin's system block was not frozen into the composed text exactly once"
    );
    assert_eq!(
        request.matches("HEAD_PLUGIN_STEP_PART").count(),
        1,
        "the part a head plugin added for this step did not reach the request exactly once"
    );
    assert_eq!(
        env_line(&env_block(&sent[0]), "Working directory")
            .map(|dir| std::fs::canonicalize(dir).unwrap()),
        Some(std::fs::canonicalize(&project).unwrap()),
        "the head did not run in its own project folder"
    );
    // The runner numbered the seeded history before the head's own turn, in OpenCode's
    // order, rather than starting the head's history at its first new prompt.
    let page = call(&runner, &binding, "session.read", json!({})).await;
    let listed: Vec<String> = page["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|entry| {
            let text = entry.to_string();
            let marker = [
                "OLD_TURN",
                "OLD_REPLY",
                "SEED_SUMMARY",
                "compaction",
                "SEED_TURN",
                "SEED_REPLY",
                "HEAD_TURN",
            ]
            .into_iter()
            .find(|marker| text.contains(marker))
            .unwrap_or("other");
            format!("{}:{marker}", entry["ordinal"])
        })
        .collect();
    eprintln!(
        "head test: first read lists {listed:?} from first_ordinal {}",
        page["first_ordinal"]
    );
    assert!(
        !page.to_string().contains("HEAD_PLUGIN_STEP_PART"),
        "a part added for one step alone was stored as history"
    );
    // Every seeded message after the marker was taken in, in OpenCode's order, with no
    // gap and none missing, however long the window.
    if !filled.is_empty() {
        let mut read = Vec::new();
        let mut next = page["first_ordinal"].as_u64().unwrap_or(0);
        loop {
            let chunk = call(
                &runner,
                &binding,
                "session.read",
                json!({"from_ordinal": next, "limit": 500}),
            )
            .await;
            let entries = chunk["messages"].as_array().cloned().unwrap_or_default();
            if entries.is_empty() {
                break;
            }
            for entry in &entries {
                assert_eq!(
                    entry["ordinal"].as_u64(),
                    Some(next),
                    "ordinals have a gap at {}",
                    entry["mid"]
                );
                read.push(entry["mid"].as_str().unwrap_or_default().to_owned());
                next += 1;
            }
        }
        let seeded: Vec<&String> = read.iter().filter(|mid| mid.contains("Fill")).collect();
        let other: Vec<(usize, &String)> = read
            .iter()
            .enumerate()
            .filter(|(_, mid)| !mid.contains("Fill"))
            .collect();
        eprintln!(
            "head test: {} of {} seeded fill messages numbered, {} entries from first_ordinal {}; other rows at {other:?}",
            seeded.len(),
            filled.len(),
            read.len(),
            page["first_ordinal"]
        );
        assert_eq!(
            seeded.len(),
            filled.len(),
            "the runner did not take in every seeded message"
        );
        assert!(
            seeded.iter().zip(&filled).all(|(got, want)| *got == want),
            "seeded messages were numbered out of OpenCode's order"
        );
    }
    let at = |marker: &str| listed.iter().position(|item| item.ends_with(marker));
    assert!(
        at(":OLD_TURN").is_none() && at(":OLD_REPLY").is_none(),
        "the head's history starts before the compaction marker: {listed:?}"
    );
    assert!(
        at(":SEED_TURN").is_some()
            && at(":SEED_REPLY").is_some()
            && at(":SEED_TURN") < at(":SEED_REPLY")
            && at(":SEED_REPLY") < at(":HEAD_TURN"),
        "session.read does not list the seeded turn before the head's own: {listed:?}"
    );
    // History before the head's first numbered message stays readable: the apps page
    // back past the cut through `session.history`, which reads OpenCode's own store.
    let first_mid = page["messages"][0]["mid"].as_str().unwrap().to_owned();
    let older = call(
        &runner,
        &binding,
        "session.history",
        json!({"form": "display", "before_mid": first_mid, "limit": 20}),
    )
    .await;
    eprintln!("head test: history before {first_mid}: {older}");
    let older_text = older.to_string();
    assert!(
        older_text.contains("OLD_TURN") && older_text.contains("OLD_REPLY"),
        "history before the cut isn't readable: {older}"
    );
    let attach: Value =
        serde_json::from_slice(&std::fs::read(head.join("attach.json")).unwrap()).unwrap();
    assert_eq!(attach["session"], native.as_str());
    assert!(attach["url"]
        .as_str()
        .is_some_and(|u| u.starts_with("http")));

    // The person types a turn in their own attached app: OpenCode starts it, not a
    // send. It must still be a run with no send, ending when OpenCode's loop stops.
    use base64::Engine as _;
    let auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD
            .encode(format!("opencode:{}", attach["password"].as_str().unwrap()))
    );
    let head_turn_run = call(&runner, &binding, "session.head", json!({})).await["last_run_state"]
        ["run_id"]
        .clone();
    assert!(
        head_turn_run.is_string(),
        "the head's own turn left no last run"
    );
    bounded(
        "the person's own turn",
        http(
            &format!(
                "{}/session/{native}/message?directory={directory}",
                attach["url"].as_str().unwrap()
            ),
            Some(&auth),
            "POST",
            json!({"parts":[{"type":"text","text":"PERSON_TURN say bye"}],
                "model":{"providerID":"probe","modelID":"probe"}}),
        ),
    )
    .await;
    let person_run = bounded("the person's run to end", async {
        loop {
            let head = call(&runner, &binding, "session.head", json!({})).await;
            let last = &head["last_run_state"];
            if last["run_id"] != head_turn_run && last["state"] == "completed" {
                break last["run_id"].as_str().unwrap().to_owned();
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    })
    .await;
    let page = call(&runner, &binding, "session.read", json!({})).await;
    let typed = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry.to_string().contains("PERSON_TURN"))
        .unwrap_or_else(|| panic!("the person's turn was never read: {page}"));
    assert_eq!(typed["run"]["run_id"], person_run.as_str(), "{typed}");
    let result = call(
        &runner,
        &binding,
        "run.result",
        json!({"run_id": person_run}),
    )
    .await;
    assert_eq!(result["state"], "completed", "{result}");
    assert_turn_events(&manager, 2).await;
    eprintln!("head test: the person's turn ran as {person_run}");
    drop(runner);
    manager.shutdown().await;
    let _ = std::fs::remove_dir_all(root);
}
