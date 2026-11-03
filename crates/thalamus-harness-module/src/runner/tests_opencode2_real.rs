//! The runner driving a real OpenCode 2.2.3 server: the module starts the shared server,
//! creates each session, posts its prompts under its own message ids, and stores the
//! finished messages the server holds, numbered from 1. Each session's model requests
//! carry only its own plan's system text and tools, and plan tools run in the module.
use super::tests::fakes::{FakeProvider, ProviderHandle};
use super::tests::{owner, settle};
use super::Runner;
use serde_json::{json, Value};
use std::sync::Arc;
use subc_protocol::BindIdentity;

struct Kill(std::process::Child);
impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A runner hosting OpenCode 2 sessions on one real server, against a stand-in model.
struct Rig {
    runner: Arc<Runner>,
    running: crate::opencode2::Running,
    provider: Arc<FakeProvider>,
    root: std::path::PathBuf,
    port: u16,
    _model: Kill,
    _watcher: tokio::task::JoinHandle<()>,
}

/// The stand-in model: an OpenAI-compatible server on loopback that answers each turn
/// (`TOOL_TURN` asks for one `bash` call first) and records every request it receives.
fn stand_in_model(repo: &std::path::Path) -> (Kill, u16) {
    use std::io::BufRead;
    let mut model = std::process::Command::new("python3")
        .arg(repo.join("probes/opencode/mock_provider.py"))
        .current_dir(repo.join("probes/opencode"))
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    std::io::BufReader::new(model.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let port = line
        .trim()
        .parse()
        .expect("the stand-in model published no port");
    (Kill(model), port)
}

impl Rig {
    async fn start(label: &str) -> Self {
        let executable = std::path::PathBuf::from(
            std::env::var_os("THALAMUS_OPENCODE2_BIN")
                .expect("set THALAMUS_OPENCODE2_BIN to OpenCode 2.2.3"),
        );
        let repo = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let (model, port) = stand_in_model(&repo);
        let root = crate::tests::scratch::scratch(label);
        let (store, ledger) = crate::tests::open(&root.join("store.db"));
        let config = crate::opencode2::Config {
            executable,
            plugin: repo.join("opencode2-plugin/thalamus"),
            providers: json!({
                "model": "probe/probe",
                "enabled_providers": ["probe"],
                "provider": {"probe": {
                    "npm": "@ai-sdk/openai-compatible",
                    "name": "Loopback probe",
                    "options": {"baseURL": format!("http://127.0.0.1:{port}/v1"), "apiKey": "fake"},
                    "models": {"probe": {"name": "Probe", "limit": {"context": 32768, "output": 1024}}},
                }},
            }),
            hosts: Default::default(),
        };
        let host = Arc::new(crate::opencode2::Opencode2Host::new(
            ledger.clone(),
            config,
            &root,
        ));
        let provider = FakeProvider::with_modules(&["aft", "prefrontal-core"]);
        provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), "Frozen OpenCode 2 system".into());
        let runner = Runner::with_hosts(
            store.clone(),
            crate::high_water::test_handle(&store),
            ledger,
            std::collections::BTreeMap::from([(
                crate::opencode2::HARNESS.to_owned(),
                host.clone() as Arc<dyn super::host::Host>,
            )]),
            Some(Arc::new(ProviderHandle(provider.clone()))),
        )
        .unwrap();
        // As a module start does: the watcher ends runs whose host went quiet.
        let watcher = runner.spawn_watcher();
        let running = crate::opencode2::start(&runner, host.clone())
            .await
            .unwrap();
        host.start_server()
            .await
            .unwrap_or_else(|error| panic!("the OpenCode 2 server did not start: {error}"));
        Self {
            runner,
            running,
            provider,
            root,
            port,
            _model: model,
            _watcher: watcher,
        }
    }

    /// The owner's binding for OpenCode 2 session `session` in its own project folder.
    fn binding(&self, session: &str) -> super::Binding {
        let project = self.root.join(format!("project-{session}"));
        std::fs::create_dir_all(&project).unwrap();
        let mut binding = owner();
        binding.identity = BindIdentity::new(crate::opencode2::HARNESS, session);
        binding.set_folder(&project);
        binding
    }

    async fn call(&self, binding: &super::Binding, method: &str, params: Value) -> Value {
        let body = json!({"method": method, "params": params}).to_string();
        let text = self
            .runner
            .dispatch(binding, body.as_bytes())
            .await
            .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
        serde_json::from_str(&text).unwrap()
    }

    /// Send, replaying the send until it names its run (it answers `pending` until the
    /// run starts), then wait for that run to end and return its status.
    async fn turn(&self, binding: &super::Binding, send: Value) -> Value {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
        let run_id = loop {
            let reply = self.call(binding, "session.send", send.clone()).await;
            if !reply["run_id"].is_null() {
                break reply["run_id"].clone();
            }
            assert_eq!(reply["state"], "pending", "{reply}");
            assert!(
                tokio::time::Instant::now() < deadline,
                "no run started: {reply}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        };
        settle(&self.runner, binding, &run_id, 120).await
    }

    /// Every request the stand-in model received.
    fn captures(&self) -> Vec<Value> {
        let body = std::process::Command::new("curl")
            .args(["-s", &format!("http://127.0.0.1:{}/", self.port)])
            .output()
            .unwrap()
            .stdout;
        serde_json::from_slice::<Value>(&body).unwrap()["captures"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }
}

fn model() -> Value {
    json!({"provider": "probe", "model": "probe"})
}

/// The tool names a captured model request offered, sorted.
fn offered(request: &Value) -> Vec<String> {
    let mut names: Vec<String> = request["body"]["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["function"]["name"].as_str().map(str::to_owned))
        .collect();
    names.sort();
    names
}

/// A worker plan from core, with the tools of `providers` only.
fn plan(providers: &[&str]) -> Value {
    let mut plan: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/fetch-plan-v1/broca-worker.json"
    ))
    .unwrap();
    let keep = |item: &Value| {
        item["provider"]
            .as_str()
            .is_some_and(|provider| providers.contains(&provider))
    };
    for list in ["tool_items", "system_text_items"] {
        let items: Vec<Value> = plan[list]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| keep(item))
            .cloned()
            .collect();
        plan[list] = json!(items);
    }
    let composition: Vec<Value> = plan["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| keep(item))
        .cloned()
        .collect();
    plan["composition"]["providers"] = json!(composition);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.2.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_session_runs_a_turn_and_stores_it() {
    let rig = Rig::start("real-opencode2").await;
    let binding = rig.binding("ses_turn");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Say hello.", "send_id": "real-1", "model": model()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 20}),
        )
        .await;
    let entries = read["messages"]
        .as_array()
        .unwrap_or_else(|| panic!("not a read page: {read}"));
    let types: Vec<&str> = entries
        .iter()
        .filter_map(|entry| entry["message"]["type"].as_str())
        .collect();
    assert_eq!(types.first(), Some(&"user"), "{read}");
    assert!(types.contains(&"assistant"), "{read}");
    let ordinals: Vec<u64> = entries
        .iter()
        .filter_map(|entry| entry["ordinal"].as_u64())
        .collect();
    assert_eq!(ordinals.first(), Some(&1), "{read}");
    assert!(
        entries[0]["message"].to_string().contains("Say hello."),
        "{read}"
    );
    rig.running.shutdown().await;
}

/// Two sessions on the one server, each on its own plan: every model request carries
/// only that session's plan system text and tools (OpenCode's own built-ins never), and
/// a plan tool the model calls runs in the module through the provider that serves it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.2.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_sessions_each_get_their_own_plan_tools() {
    let rig = Rig::start("real-opencode2-plans").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let full = rig.binding("ses_full");
    let status = rig
        .turn(
            &full,
            json!({"prompt": "TOOL_TURN for the full plan.", "send_id": "full-1",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let narrow = rig.binding("ses_narrow");
    let status = rig
        .turn(
            &narrow,
            json!({"prompt": "Say hello from the narrow plan.", "send_id": "narrow-1",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");

    let requests = rig.captures();
    let of = |marker: &str| -> Vec<Value> {
        requests
            .iter()
            .filter(|request| request["body"]["messages"].to_string().contains(marker))
            .cloned()
            .collect()
    };
    let full_requests = of("TOOL_TURN for the full plan.");
    let narrow_requests = of("Say hello from the narrow plan.");
    assert!(!full_requests.is_empty() && !narrow_requests.is_empty());
    for request in full_requests.iter().chain(&narrow_requests) {
        let system = request["body"]["messages"][0].to_string();
        assert!(
            system.contains("Frozen OpenCode 2 system"),
            "the plan's system text didn't replace OpenCode's: {system}"
        );
    }
    let full_tools = offered(&full_requests[0]);
    let narrow_tools = offered(&narrow_requests[0]);
    for builtin in [
        "shell", "glob", "grep", "webfetch", "todo", "subagent", "patch",
    ] {
        assert!(
            !full_tools
                .iter()
                .chain(&narrow_tools)
                .any(|name| name == builtin),
            "OpenCode's built-in {builtin} was offered: {full_tools:?} {narrow_tools:?}"
        );
    }
    assert!(
        full_tools.iter().any(|name| name == "bash"),
        "{full_tools:?}"
    );
    let expected_narrow: Vec<String> = full_tools
        .iter()
        .filter(|name| !matches!(name.as_str(), "bash" | "edit" | "read"))
        .cloned()
        .collect();
    assert_eq!(
        narrow_tools, expected_narrow,
        "the narrow session was offered tools its plan doesn't name"
    );
    let ran = rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(module, body)| module == "aft" && body["name"] == "bash")
        .count();
    assert_eq!(ran, 1, "the plan tool didn't run once in the module");
    let last = full_requests.last().unwrap()["body"]["messages"].to_string();
    assert!(
        last.contains("PROBE_TOOL"),
        "the module's tool result never reached the model: {last}"
    );
    rig.running.shutdown().await;
}
