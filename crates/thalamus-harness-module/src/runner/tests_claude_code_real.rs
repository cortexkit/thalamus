//! The runner driving real Claude Code 2.1.318 sessions against the spike's stand-in
//! Anthropic server: the host starts one headless `claude` per session, delivers prompts
//! and steers on stdin, stops a turn with Claude Code's interrupt, resumes a session after
//! a module restart, and serves the session's history from Claude Code's own session file.
//!
//! These need the pinned Claude Code (`probes/claude-code-linux/fetch.sh` stages it; name
//! the binary in `THALAMUS_CLAUDE_CODE_BIN`) and `python3`, and run on Linux. Each
//! session gets its own private HOME and config folder under the test's scratch folder,
//! its launch secret as API key, the module's mod, and the loopback stand-in as its model
//! in the gateway's place; nothing reaches a real account. The plan's one tool, `echo`,
//! is served by the module's MCP server and runs in its tool lane, answered by the fake
//! provider the runner tests use.
use super::tests::fakes::{FakeProvider, ProviderHandle};
use super::tests::{owner, settle};
use super::Runner;
use crate::claude_code::host::{ClaudeCodeHost, Tools};
use crate::claude_code::mcp;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use subc_protocol::BindIdentity;

struct Kill(std::process::Child);
impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Rig {
    runner: Arc<Runner>,
    host: Arc<ClaudeCodeHost>,
    provider: Arc<FakeProvider>,
    root: PathBuf,
    out: PathBuf,
    port: u16,
    store: Arc<cortexkit_store::SqliteStore>,
    ledger: crate::management::SharedLedger,
    config: crate::claude_code::Config,
    _listener: mcp::Listener,
    _standin: Kill,
    watcher: tokio::task::JoinHandle<()>,
}

const SYSTEM: &str = "Frozen Claude Code system";

fn model() -> Value {
    json!({"provider": "anthropic", "model": "claude-haiku-5-5"})
}

/// A worker plan from core with `prefrontal-core` alone, whose one tool is `echo` (the
/// tool the stub MCP server serves) and whose system text is [`SYSTEM`].
fn plan() -> Value {
    let mut plan: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/fetch-plan-v1/broca-worker.json"
    ))
    .unwrap();
    let keep = |item: &Value| item["provider"] == "prefrontal-core";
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
    plan["composition"]["providers"] = json!([{
        "provider": "prefrontal-core",
        "tools": [{"name": "echo", "capabilities": ["prefrontal-core:knowhow.read/v1"]}],
    }]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The stand-in Anthropic server, writing what it receives under `out`.
fn standin(out: &Path) -> (Kill, u16) {
    use std::io::BufRead;
    std::fs::create_dir_all(out).unwrap();
    let mut server = std::process::Command::new("python3")
        .arg(repo().join("probes/claude-code-linux/standin.py"))
        .arg("--out")
        .arg(out)
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    std::io::BufReader::new(server.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let port = line.trim().parse().expect("the stand-in published no port");
    (Kill(server), port)
}

impl Rig {
    async fn start(label: &str) -> Self {
        let level = std::env::var("THALAMUS_TEST_LOG_LEVEL")
            .ok()
            .and_then(|level| level.parse().ok())
            .unwrap_or(tracing::Level::WARN);
        let _ = tracing_subscriber::fmt()
            .with_max_level(level)
            .with_ansi(false)
            .with_test_writer()
            .try_init();
        let executable = PathBuf::from(
            std::env::var_os("THALAMUS_CLAUDE_CODE_BIN")
                .expect("set THALAMUS_CLAUDE_CODE_BIN to Claude Code 2.1.318"),
        );
        let root = crate::tests::scratch::scratch(label);
        let out = root.join("standin");
        let (server, port) = standin(&out);
        let (store, ledger) = crate::tests::open(&root.join("store.db"));
        let config = crate::claude_code::Config {
            executable,
            version: crate::claude_code::process::PINNED_VERSION.into(),
            plugin: Some(repo().join("claude-code-plugin/thalamus")),
        };
        let provider = FakeProvider::with_modules(&["prefrontal-core"]);
        provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), SYSTEM.into());
        provider.tool_replies.lock().unwrap().insert(
            ("prefrontal-core".into(), "echo".into()),
            json!({"content": [{"type": "text", "text": "echo: hi"}]}),
        );
        let (runner, host, listener, watcher) =
            Self::open(&store, &ledger, &config, &root, &provider, port).await;
        Self {
            runner,
            host,
            provider,
            root,
            out,
            port,
            store,
            ledger,
            config,
            _listener: listener,
            _standin: server,
            watcher,
        }
    }

    /// A runner, its Claude Code host and the module's MCP server over `store`, as a
    /// module start brings them up.
    async fn open(
        store: &Arc<cortexkit_store::SqliteStore>,
        ledger: &crate::management::SharedLedger,
        config: &crate::claude_code::Config,
        root: &Path,
        provider: &Arc<FakeProvider>,
        port: u16,
    ) -> (
        Arc<Runner>,
        Arc<ClaudeCodeHost>,
        mcp::Listener,
        tokio::task::JoinHandle<()>,
    ) {
        let host = ClaudeCodeHost::new(ledger.clone(), config.clone(), root);
        let runner = Runner::with_hosts(
            store.clone(),
            crate::high_water::test_handle(store),
            ledger.clone(),
            std::collections::BTreeMap::from([(
                crate::claude_code::HARNESS.to_owned(),
                host.clone() as Arc<dyn super::host::Host>,
            )]),
            Some(Arc::new(ProviderHandle(provider.clone()))),
        )
        .unwrap();
        host.attach_runner(&runner);
        // The stand-in in the gateway's place: Claude Code sends it its requests as they
        // are, plan tools under Claude Code's names.
        host.set_gateway(format!("http://127.0.0.1:{port}"));
        let server = mcp::Server::new();
        let listener = mcp::listen(server.clone()).await.unwrap();
        host.set_tools(Tools {
            server,
            url: listener.url.clone(),
            lane: mcp::ModuleLane::new(runner.clone(), ledger.clone()),
        });
        let watcher = runner.spawn_watcher();
        (runner, host, listener, watcher)
    }

    /// Stop the module and start it again over the same store and folders, as a deploy
    /// does: every Claude Code process stops, and a new runner and host come up.
    async fn restart(&mut self) {
        self.host.shutdown().await;
        self.watcher.abort();
        let (runner, host, listener, watcher) = Self::open(
            &self.store,
            &self.ledger,
            &self.config,
            &self.root,
            &self.provider,
            self.port,
        )
        .await;
        runner.background_recovery().await;
        self.runner = runner;
        self.host = host;
        self._listener = listener;
        self.watcher = watcher;
    }

    /// The owner's binding for Claude Code session `session`, in its own project folder.
    fn binding(&self, session: &str) -> super::Binding {
        let project = self.root.join(format!("project-{session}"));
        std::fs::create_dir_all(&project).unwrap();
        let mut binding = owner();
        binding.identity = BindIdentity::new(crate::claude_code::HARNESS, session);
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

    /// Send, replaying the send until it names its run, and return the run's id.
    async fn start_run(&self, binding: &super::Binding, send: Value) -> Value {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
        loop {
            let reply = self.call(binding, "session.send", send.clone()).await;
            if !reply["run_id"].is_null() {
                return reply["run_id"].clone();
            }
            assert_eq!(reply["state"], "pending", "{reply}");
            assert!(
                tokio::time::Instant::now() < deadline,
                "no run started: {reply}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
    }

    /// Wait until send `send_id`'s prompt reached the model: its run started, as a model
    /// request Claude Code journalled shows. (`run.status` already says `active` while the
    /// run waits for that; `run.cancel` stops only a run that started.)
    async fn wait_started(&self, binding: &super::Binding, send_id: &str) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let status = self
                .call(binding, "session.send_status", json!({"send_id": send_id}))
                .await;
            if status["delivered"]["as"] == "turn" {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the run never started: {status}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    /// Send, then wait for the run to end and return its status.
    async fn turn(&self, binding: &super::Binding, send: Value) -> Value {
        let run = self.start_run(binding, send).await;
        settle(&self.runner, binding, &run, 120).await
    }

    /// The bodies of the model requests the stand-in received (not Claude Code's side
    /// requests), in arrival order.
    fn requests(&self) -> Vec<Value> {
        let Ok(text) = std::fs::read_to_string(self.out.join("requests.jsonl")) else {
            return Vec::new();
        };
        text.lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|entry| entry["kind"] == "main")
            .filter_map(|entry| serde_json::from_str(entry["body"].as_str()?).ok())
            .collect()
    }

    /// Wait until the stand-in has received a model request whose newest user text holds
    /// `text`.
    async fn wait_for_request(&self, text: &str) -> Value {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            if let Some(found) = self
                .requests()
                .into_iter()
                .find(|body| body["messages"].to_string().contains(text))
            {
                return found;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "no request carried {text:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    /// Let the stand-in answer a step held on `name`.
    fn release(&self, name: &str) {
        std::fs::write(self.out.join(name), "go").unwrap();
    }
}

fn entries(page: &Value) -> Vec<Value> {
    page["messages"]
        .as_array()
        .unwrap_or_else(|| panic!("not a page: {page}"))
        .clone()
}

/// A turn that calls a plan tool runs to its answer, and the session's history serves
/// every message the model was sent, as it was sent (cache markers aside), with each plan
/// tool under the name the model sees, then the answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_runs_a_plan_tool_and_serves_what_the_model_was_sent() {
    let rig = Rig::start("real-claude-code-turn").await;
    let binding = rig.binding("cc-turn");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo please", "send_id": "cc-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let calls = rig.provider.requests.lock().unwrap().clone();
    assert!(
        calls
            .iter()
            .any(|(_, request)| request.to_string().contains("echo")),
        "the plan tool ran in the module's lane: {calls:?}"
    );
    let sent = rig.requests();
    assert_eq!(sent.len(), 2, "one request per step");
    let last = sent.last().unwrap();
    // Only the plan's tools are offered (Claude Code keeps one placeholder of its own),
    // under the plan's system text.
    let tools: Vec<&str> = last["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .filter(|name| *name != "DeferredToolPlaceholder")
        .collect();
    assert_eq!(tools, ["mcp__thalamus__echo"]);
    assert!(
        last["system"].to_string().contains(SYSTEM),
        "the plan's system text: {}",
        last["system"]
    );
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    let read = entries(&read);
    let wire = last["messages"].as_array().unwrap();
    assert_eq!(
        read.len(),
        wire.len() + 1,
        "the request's messages and the answer"
    );
    for (at, sent) in wire.iter().enumerate() {
        assert_eq!(
            read[at]["message"],
            crate::claude_code::journal::served_form(sent),
            "entry {at}"
        );
    }
    let answer = &read[wire.len()]["message"];
    assert_eq!(answer["role"], "assistant");
    assert_eq!(answer["content"][0]["text"], "Echo said hi.");
    // The call reads under the name the model sees; its result as the tool gave it.
    let call = read
        .iter()
        .find(|entry| entry["message"].to_string().contains("tool_use"))
        .unwrap();
    assert!(
        call["message"].to_string().contains("\"name\":\"echo\""),
        "{call}"
    );
    assert!(read
        .iter()
        .any(|entry| entry["message"].to_string().contains("echo: hi")));
    // History raw and display name the same entries.
    let history = rig
        .call(&binding, "session.history", json!({"limit": 50}))
        .await;
    let history: Vec<Value> = entries(&history)
        .iter()
        .map(|entry| entry["mid"].clone())
        .collect();
    let read_ids: Vec<Value> = read.iter().map(|entry| entry["mid"].clone()).collect();
    assert_eq!(history, read_ids);
    let display = rig
        .call(
            &binding,
            "session.history",
            json!({"limit": 50, "form": "display"}),
        )
        .await;
    assert_eq!(entries(&display).len(), read.len());
}

/// A steer sent while a turn runs joins that turn: Claude Code carries it to the model
/// with the next tool result, the run ends once, and the steer lands in the entry that
/// carried it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_takes_a_steer_into_the_running_turn() {
    let rig = Rig::start("real-claude-code-steer").await;
    let binding = rig.binding("cc-steer");
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-steer]] start slow", "send_id": "cc-1", "model": model(), "plan": plan()}),
        )
        .await;
    rig.wait_for_request("start slow").await;
    rig.wait_started(&binding, "cc-1").await;
    rig.call(
        &binding,
        "session.send",
        json!({"prompt": "steer: also mention the weather", "send_id": "cc-2",
            "delivery": "steer", "model": model()}),
    )
    .await;
    // Claude Code takes a steer as a queued line; let it see the line before the held
    // step answers.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    rig.release("release-steer");
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let sent = rig.requests();
    assert_eq!(sent.len(), 2, "the steer joined the running turn");
    assert!(
        sent[1]["messages"]
            .to_string()
            .contains("steer: also mention the weather"),
        "the second step carried the steer: {}",
        sent[1]["messages"]
    );
    let read = entries(
        &rig.call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await,
    );
    let carrier = read
        .iter()
        .find(|entry| {
            entry["message"]["role"] == "system"
                && entry["message"]
                    .to_string()
                    .contains("steer: also mention the weather")
        })
        .unwrap_or_else(|| panic!("no entry carries the steer: {read:?}"));
    let status = rig
        .call(&binding, "session.send_status", json!({"send_id": "cc-2"}))
        .await;
    assert_eq!(status["delivered"]["ref"], carrier["mid"], "{status}");
    assert_eq!(status["run_id"], run, "{status}");
}

/// A run stopped by its owner ends `cancelled`: Claude Code's interrupt stops the turn,
/// and the session takes its next prompt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_stops_a_running_turn() {
    let rig = Rig::start("real-claude-code-stop").await;
    let binding = rig.binding("cc-stop");
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-hold]] start long", "send_id": "cc-1", "model": model(), "plan": plan()}),
        )
        .await;
    rig.wait_for_request("start long").await;
    rig.wait_started(&binding, "cc-1").await;
    let cancelled = rig
        .call(&binding, "run.cancel", json!({"run_id": run}))
        .await;
    let now = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(cancelled, "ack", "{now}");
    let status = settle(&rig.runner, &binding, &run, 120).await;
    rig.release("release-hold");
    assert_eq!(status["state"], "cancelled", "{status}");
    let next = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] after the stop", "send_id": "cc-2", "model": model()}),
        )
        .await;
    assert_eq!(next["state"], "completed", "{next}");
}

/// After a module restart the session stays, and its next send resumes Claude Code from
/// its own session file (`--resume`): the model is sent the first turn's messages again,
/// and the history keeps their ids.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_resumes_after_a_module_restart() {
    let mut rig = Rig::start("real-claude-code-restart").await;
    let binding = rig.binding("cc-restart");
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] first turn", "send_id": "cc-1", "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let before: Vec<Value> = entries(
        &rig.call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await,
    )
    .iter()
    .map(|entry| entry["mid"].clone())
    .collect();
    rig.restart().await;
    let second = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] second turn", "send_id": "cc-2", "model": model()}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    let sent = rig.requests();
    let resumed = sent.last().unwrap()["messages"].to_string();
    assert!(
        resumed.contains("first turn") && resumed.contains("second turn"),
        "the resumed process sent the first turn again: {resumed}"
    );
    let after: Vec<Value> = entries(
        &rig.call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await,
    )
    .iter()
    .map(|entry| entry["mid"].clone())
    .collect();
    assert!(after.len() > before.len(), "{before:?} then {after:?}");
    assert_eq!(
        after[..before.len()],
        before[..],
        "the first turn keeps its ids"
    );
}

/// The binding of `module` calling on the same route as `binding`: a module the plan names
/// as a sender or a reader, or one it doesn't name.
fn as_module(binding: &super::Binding, module: &str) -> super::Binding {
    let mut other = binding.clone();
    other.principal = Some(subc_protocol::Principal::Reserved {
        module_id: module.into(),
    });
    other
}

/// A worker plan naming `occipital` as a sender that may start a run, and the modules
/// besides the owner that read the session: `occipital` (which reads its grant on
/// `session.head`) and `hippocampus`, which only reads.
fn head_plan() -> Value {
    let mut plan = plan();
    plan["senders"] = json!([{"module": "occipital", "idle_start": true}]);
    plan["readers"] = json!(["occipital", "hippocampus"]);
    plan
}

/// A head starts as core starts every runner head. `harness.host_start` applies the plan
/// and registers the session idle: no turn runs and no Claude Code starts. The first
/// `session.adopt` with that plan makes its caller the owner. The head's first message
/// comes from a sender the plan names, as an ordered delivery list: the idle head takes
/// it as `idle_start`, which starts Claude Code and runs the turn, and a reader the plan
/// names reads the message back as delivered so; a module the plan doesn't name reads
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_head_starts_idle_and_takes_its_first_message_from_a_plan_sender() {
    let rig = Rig::start("real-claude-code-head").await;
    let binding = rig.binding("cctest-head");
    let plan = head_plan();
    let started = rig
        .call(
            &binding,
            super::HOST_START_EXTENSION,
            json!({"send_id": "start-1", "plan": plan, "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    let id = crate::claude_code::host::session_uuid("cctest-head");
    let folder = rig.root.join("claude-code/sessions").join(id.to_string());
    assert!(folder.is_dir(), "the head's folder is prepared");
    let project = std::fs::canonicalize(rig.root.join("project-cctest-head")).unwrap();
    let file = crate::claude_code::process::session_file(&folder, &project, id);

    let adopted = rig
        .call(
            &binding,
            "session.adopt",
            json!({"send_id": "adopt-1", "plan": plan}),
        )
        .await;
    assert_eq!(adopted["owner_bound"], true, "{adopted}");
    assert_eq!(
        adopted["applied_plan_digest"], started["applied_plan_digest"],
        "{adopted}"
    );
    // No turn ran: the model was asked nothing, Claude Code wrote no session file, and
    // the head holds no message.
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert!(head.get("last_ordinal").is_none(), "{head}");
    assert!(rig.requests().is_empty(), "{:?}", rig.requests());
    assert!(!file.exists(), "Claude Code ran before the first send");
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    assert!(entries(&read).is_empty(), "{read}");

    // The sender sees its grant, then sends the head's first message.
    let phone = as_module(&binding, "occipital");
    let grant = rig.call(&phone, "session.head", json!({})).await;
    assert_eq!(
        grant["sender"],
        json!({"modes": ["steer", "idle_start"], "interrupt": false}),
        "{grant}"
    );
    let send = json!({"prompt": "[[script:plain]] first words from the phone",
        "send_id": "phone-1", "delivery": ["steer", "idle_start"]});
    let run = rig.start_run(&phone, send).await;
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(file.exists(), "the first send started Claude Code");
    let sent = rig
        .call(&phone, "session.send_status", json!({"send_id": "phone-1"}))
        .await;
    assert_eq!(sent["delivered"]["as"], "turn", "{sent}");
    assert_eq!(sent["run_id"], run, "{sent}");

    // The reader the plan names reads the message, delivered as the run's start.
    let reader = as_module(&binding, "hippocampus");
    let read = entries(
        &rig.call(
            &reader,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await,
    );
    let message = read
        .iter()
        .find(|entry| {
            entry["message"]["role"] == "user"
                && entry["message"]
                    .to_string()
                    .contains("first words from the phone")
        })
        .unwrap_or_else(|| panic!("no entry holds the sender's message: {read:?}"));
    assert_eq!(message["delivered_as"]["mode"], "idle_start", "{message}");
    let answer = read.last().unwrap();
    assert_eq!(answer["message"]["role"], "assistant", "{answer}");
    let history = rig
        .call(&reader, "session.history", json!({"limit": 50}))
        .await;
    assert_eq!(entries(&history).len(), read.len());
    // A module the plan doesn't name reads nothing.
    let stranger = as_module(&binding, "aft");
    let body = json!({"method": "session.read", "params": {"from_ordinal": 1}}).to_string();
    let refused = rig
        .runner
        .dispatch(&stranger, body.as_bytes())
        .await
        .expect_err("an unnamed module reads");
    assert_eq!(refused.code, "scope_owner_mismatch");
}

/// A head is started and adopted on one plan only: once host start applied a plan,
/// another plan is refused `plan_drift`, by host start and by adoption alike, and binds
/// nothing; the head then adopts its own plan.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_head_refuses_another_plan_as_plan_drift() {
    let rig = Rig::start("real-claude-code-head-drift").await;
    let binding = rig.binding("cctest-drift");
    let plan = head_plan();
    let mut other = head_plan();
    other["readers"] = json!(["hippocampus"]);
    rig.call(
        &binding,
        super::HOST_START_EXTENSION,
        json!({"send_id": "start-1", "plan": plan, "model": model()}),
    )
    .await;
    let refuse = |method: &str, params: Value| {
        let body = json!({"method": method, "params": params}).to_string();
        let runner = rig.runner.clone();
        let binding = binding.clone();
        async move {
            runner
                .dispatch(&binding, body.as_bytes())
                .await
                .expect_err("another plan is taken")
        }
    };
    let restarted = refuse(
        super::HOST_START_EXTENSION,
        json!({"send_id": "start-2", "plan": other, "model": model()}),
    )
    .await;
    assert_eq!(restarted.code, "plan_drift", "{restarted:?}");
    let drift = refuse(
        "session.adopt",
        json!({"send_id": "adopt-1", "plan": other}),
    )
    .await;
    assert_eq!(drift.code, "plan_drift", "{drift:?}");
    let adopted = rig
        .call(
            &binding,
            "session.adopt",
            json!({"send_id": "adopt-2", "plan": plan}),
        )
        .await;
    assert_eq!(adopted["owner_bound"], true, "{adopted}");
    assert!(rig.requests().is_empty(), "no turn ran");
}
