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
        Self::start_with(label, None).await
    }

    /// A rig whose sessions' compaction provider is the scripted `mc`.
    async fn start_with(label: &str, mc: Option<Arc<super::test_providers::Mc>>) -> Self {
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
        if let Some(mc) = &mc {
            super::test_providers::attach_to_runner(&runner, &store, mc);
        }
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
    // Apps read the session as display rows, built by the contract's OpenCode 2 rules.
    let history = rig
        .call(
            &binding,
            "session.history",
            json!({"limit": 20, "form": "display"}),
        )
        .await;
    let rows = history["messages"]
        .as_array()
        .unwrap_or_else(|| panic!("not a display page: {history}"));
    let roles: Vec<&str> = rows
        .iter()
        .filter_map(|entry| entry["row"]["role"].as_str())
        .collect();
    assert_eq!(roles, ["user", "assistant"], "{history}");
    assert!(rows[0].to_string().contains("Say hello."), "{history}");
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

/// A session whose plan names a compaction provider. Its first model request waits for
/// Setup and goes out with no view: a session's first request asks the provider for a
/// view first (a ride) only when it wouldn't fit. The provider then reads the session and hands a view over on its own
/// `compaction-runner/v1` route, which only it may call; the next request renders from
/// that view (a summary inserted at the start), and each turn's writes reach the
/// provider in notices.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.2.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_session_renders_its_compaction_view() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-compaction", Some(mc.clone())).await;
    let binding = rig.binding("ses_compacted");
    let mut managed = plan(&["prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "compacted-1",
                "model": model(), "plan": managed}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        mc.calls_to("compaction.setup").len(),
        1,
        "{:?}",
        mc.calls.lock().unwrap()
    );

    // The provider's own route: another module is refused; the provider reads the
    // session and hands its view over.
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let mut stranger = provider.clone();
    stranger.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "someone-else".into(),
    });
    let call = |binding: super::Binding, method: &'static str, params: Value| {
        let runner = rig.runner.clone();
        async move {
            let body = json!({"method": method, "params": params}).to_string();
            runner
                .dispatch(&binding, body.as_bytes())
                .await
                .map(|text| serde_json::from_str::<Value>(&text).unwrap())
        }
    };
    let refused = call(
        stranger,
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "compaction_not_permitted", "{refused:?}");
    let page = call(
        provider.clone(),
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.entries refused: {refusal:?}"));
    let entries = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"));
    assert_eq!(entries[0]["ordinal"], 1, "{page}");
    assert!(entries[0].to_string().contains("First turn."), "{page}");
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Insert {
                at: InsertAt::Start,
                message: InsertedMessage::new(
                    "head",
                    Role::User,
                    vec!["SUMMARY_MARKER of what came before.".into()],
                ),
            },
        )],
    );
    let accepted = call(provider, "session.apply_view", json!({"view": view}))
        .await
        .unwrap_or_else(|refusal| panic!("session.apply_view refused: {refusal:?}"));
    assert_eq!(accepted["answer"], "accepted", "{accepted}");

    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Say hello after the summary.", "send_id": "compacted-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let request = rig
        .captures()
        .into_iter()
        .find(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("Say hello after the summary.")
        })
        .expect("the model got the second turn");
    let messages = request["body"]["messages"].as_array().unwrap();
    let first_turn = messages
        .iter()
        .position(|message| message["role"] != "system")
        .unwrap();
    assert!(
        messages[first_turn].to_string().contains("SUMMARY_MARKER"),
        "the view's summary isn't the first message: {messages:?}"
    );
    assert!(
        request["body"]["messages"]
            .to_string()
            .contains("First turn."),
        "the view dropped nothing, yet the first turn is gone: {messages:?}"
    );
    // What the turns wrote reaches the provider.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while mc.calls_to("compaction.notice").is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no notice: {:?}",
            mc.calls.lock().unwrap()
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    rig.running.shutdown().await;
}

/// How core starts a fresh head: `harness.host_start` applies the plan under the session
/// id core chose, creating that session on the shared server with no message and no run;
/// `session.adopt` confirms the plan; the first turn is a later plain send.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.2.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_head_starts_without_a_turn_and_takes_its_first_send() {
    let rig = Rig::start("real-opencode2-host-start").await;
    let binding = rig.binding("ses_corechosenhead0001");
    // The module serving OpenCode 2 describes what OpenCode 2 sessions get.
    let described = rig.call(&binding, "role.describe", json!({})).await;
    assert_eq!(described, super::describe_opencode2());
    let head_plan = plan(&["prefrontal-core"]);
    let started = rig
        .call(
            &binding,
            "harness.host_start",
            json!({"send_id": "start-1", "plan": head_plan, "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(head["active_run"], Value::Null, "{head}");
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 20}),
        )
        .await;
    assert_eq!(
        read["messages"],
        json!([]),
        "a started head holds no message: {read}"
    );
    let adopted = rig
        .call(
            &binding,
            "session.adopt",
            json!({"send_id": "adopt-1", "plan": head_plan}),
        )
        .await;
    assert_eq!(
        adopted["applied_plan_digest"], started["applied_plan_digest"],
        "{adopted}"
    );
    assert!(
        rig.captures().is_empty(),
        "the model was called before the first send"
    );
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First words from the person.", "send_id": "first"}),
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
    assert!(
        read["messages"][0]["message"]
            .to_string()
            .contains("First words from the person."),
        "{read}"
    );
    rig.running.shutdown().await;
}

/// OpenCode 2 sessions are described by what their host, plugin and the shared runner
/// serve for them: the description is valid under the contract, and it leaves out every
/// group whose OpenCode 2 path isn't built.
#[test]
fn opencode2_describe_is_valid_and_declares_only_what_opencode2_serves() {
    let value = super::describe_opencode2();
    if let Err(problems) = cortexkit_role_llm_runner::describe::check_describe(&value) {
        panic!("OpenCode 2 describe is invalid: {problems:?}");
    }
    let capabilities: Vec<String> = serde_json::from_value(value["capabilities"].clone()).unwrap();
    for absent in [
        "output_refs",
        "call_identity",
        "held_calls",
        "live_events",
        "step_events",
        "run_tool_calls",
        "attachments",
        "structured_output",
        "message_senders",
        "max_steps",
        "max_output_tokens",
        "no_tools",
    ] {
        assert!(
            !capabilities.iter().any(|c| c == absent),
            "declares {absent}"
        );
    }
    assert_eq!(
        value["delivery_order_modes"],
        json!(["steer", "idle_start"])
    );
    assert_eq!(value["extensions"], json!([super::HOST_START_EXTENSION]));
}

/// A plan change on a running OpenCode 2 session: the owner narrows its tools with an
/// `immediately` refresh, the change is put in effect at the next run's first model
/// request once the plugin confirms it, and that request offers only the new plan's
/// tools, with no server restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.2.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_plan_change_applies_at_the_next_run() {
    let rig = Rig::start("real-opencode2-plan-change").await;
    let binding = rig.binding("ses_planchange");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Before the change.", "send_id": "before",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": plan(&["prefrontal-core"]), "policy": "immediately", "generation": 1}),
        )
        .await;
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "After the change.", "send_id": "after"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = rig.captures();
    // The second turn's requests carry the first turn's prompt too, so each turn is
    // found by its own prompt: the first request with it, and the last with the second.
    let carrying = |marker: &str| -> Vec<&Value> {
        requests
            .iter()
            .filter(|request| request["body"]["messages"].to_string().contains(marker))
            .collect()
    };
    let before = offered(carrying("Before the change.")[0]);
    let after = offered(
        carrying("After the change.")
            .last()
            .expect("the second turn"),
    );
    assert!(before.iter().any(|name| name == "bash"), "{before:?}");
    let expected: Vec<String> = before
        .iter()
        .filter(|name| !matches!(name.as_str(), "bash" | "edit" | "read"))
        .cloned()
        .collect();
    assert_eq!(
        after, expected,
        "the next run wasn't offered the new plan's tools"
    );
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    rig.running.shutdown().await;
}

/// The replies apps read from an OpenCode 2 session, recorded from a real 2.2.3 server:
/// a turn with one plan tool call and a plain turn, then the reads Occipital makes. With
/// `THALAMUS_RECORD_DIR` set (a folder relative to the repository root), each reply is
/// written there as one file, with the test's scratch folder replaced by `/scratch`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.2.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_records_the_pages_apps_read() {
    let rig = Rig::start("real-opencode2-pages").await;
    let binding = rig.binding("ses_pagesrecorded01");
    let send = json!({"prompt": "TOOL_TURN, then answer.", "send_id": "pages-1",
        "client_message_id": "app-message-1",
        "model": model(), "plan": plan(&["aft", "prefrontal-core"])});
    let run_id = loop {
        let reply = rig.call(&binding, "session.send", send.clone()).await;
        if !reply["run_id"].is_null() {
            break reply["run_id"].clone();
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    let first = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(first["state"], "completed", "{first}");
    let second = rig
        .turn(
            &binding,
            json!({"prompt": "Say hello.", "send_id": "pages-2", "client_message_id": "app-message-2"}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");

    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    let facts = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
    let head = rig.call(&binding, "session.head", json!({})).await;
    let history = rig
        .call(&binding, "session.history", json!({"limit": 50}))
        .await;
    let display = rig
        .call(
            &binding,
            "session.history",
            json!({"limit": 50, "form": "display"}),
        )
        .await;
    let newest = rig
        .call(
            &binding,
            "session.history",
            json!({"limit": 2, "form": "display"}),
        )
        .await;
    let older = rig
        .call(
            &binding,
            "session.history",
            json!({"cursor": newest["older"], "limit": 2, "form": "display"}),
        )
        .await;
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run_id}))
        .await;
    let describe = rig.call(&binding, "role.describe", json!({})).await;

    // What the set has to show: every message numbered from 1, the person's message ids,
    // the tool's display row and times, and both turns' runs.
    let messages = read["messages"].as_array().expect("a read page");
    assert!(messages.len() >= 5, "{read}");
    assert_eq!(messages[0]["ordinal"], 1, "{read}");
    let facts_text = facts.to_string();
    assert!(facts_text.contains("app-message-1"), "{facts}");
    assert!(facts_text.contains("started_at"), "{facts}");
    let rows = display["messages"].as_array().expect("display rows");
    assert!(
        rows.iter().any(|row| row.to_string().contains("\"bash\"")),
        "{display}"
    );
    assert!(newest.get("older").is_some(), "{newest}");
    assert_eq!(status["state"], "completed", "{status}");
    // The owner is granted only the delivery modes OpenCode 2 sessions take.
    assert_eq!(
        head["sender"]["modes"],
        json!(["steer", "idle_start"]),
        "{head}"
    );

    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_DIR") {
        let repo = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let dir = repo.join(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let scratch = rig.root.to_string_lossy().into_owned();
        for (name, reply) in [
            ("01-session-read.json", &read),
            ("02-session-read-display-facts.json", &facts),
            ("03-session-head.json", &head),
            ("04-session-history.json", &history),
            ("05-session-history-display.json", &display),
            ("06-session-history-newest.json", &newest),
            ("07-session-history-older.json", &older),
            ("08-run-status.json", &status),
            ("09-role-describe.json", &describe),
        ] {
            let text = serde_json::to_string_pretty(reply)
                .unwrap()
                .replace(&scratch, "/scratch");
            std::fs::write(dir.join(name), text + "\n").unwrap();
        }
    }
    rig.running.shutdown().await;
}
