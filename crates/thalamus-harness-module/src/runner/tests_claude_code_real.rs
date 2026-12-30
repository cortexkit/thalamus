//! The runner driving real Claude Code sessions against a stand-in
//! Anthropic server: the host starts one headless `claude` per session, delivers prompts
//! and steers on stdin, stops a turn with Claude Code's interrupt, resumes a session after
//! a module restart, and serves the session's history from Claude Code's own session file.
//!
//! These need the pinned Claude Code (`probes/claude-code-linux/fetch.sh` on Linux,
//! `probes/claude-code-windows/fetch.sh` on Windows or `probes/macos-hosts/fetch.sh` on macOS;
//! name the binary in `THALAMUS_CLAUDE_CODE_BIN`) and `python3`. Each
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
use crate::RunnerAssembly;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use subc_protocol::BindIdentity;

mod account_wait;
mod aft_notices;
mod agent_streams;
mod attest;
pub(super) use pages::private as sample_has_private_data;
mod cache_ttl;
mod child;
mod compaction;
mod compaction_live;
mod effort_cache;
mod error_limit;
mod forks;
mod groups;
mod host_parts;
#[cfg(unix)]
mod host_unavailable;
mod idle_stop;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
mod installed;
mod length_refusal;
mod limits;
mod live;
mod media;
mod message_hooks;
mod mid_run_apply;
mod mid_turn;
mod mid_turn_samples;
mod model_change;
#[cfg(unix)]
mod not_delivered;
mod notices;
mod ordered_pace;
mod output_refs;
pub(super) mod pages;
mod parity;
mod payer_refusal_sample;
mod plan_pause;
mod post_tool;
mod pre_tool;
mod queue_controls;
mod read_tool;
mod refusal_fallback_probe;
mod rendering;
mod restart_waits;
mod retention;
mod say_live;
mod selection;
mod send_answers_early;
mod senders_refresh;
#[cfg(target_os = "linux")]
mod spend_limit;
mod steer_samples;
mod stop_all;
mod stopped_reply;
mod structured_output;
mod structured_output_probe;
mod through_a_proxy;
mod tool_input_delta;
mod tool_versions;
mod tools;
mod turn_end_steers;
mod whole_reply;

pub(super) struct Kill(std::process::Child);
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
    /// Set for a host that looks for its program instead of taking `config`'s.
    programs: Option<Arc<crate::harness_programs::Programs>>,
    _listener: mcp::Listener,
    /// The module's MCP server, whose calls a restart ends as the module's exit would.
    mcp: Arc<mcp::Server>,
    _standin: Kill,
    watcher: tokio::task::JoinHandle<()>,
}

/// Run either side of the real two-host restore test on its shared data directory.
pub(super) async fn turn_in_carried_claude_chat(root: &std::path::Path, after_restore: bool) {
    let mut rig = Rig::start_at(root.to_owned(), None, &json!({})).await;
    let binding = rig.binding("carry-claude");
    let mut send = json!({"prompt":"The first Claude message.", "send_id":"first"});
    if after_restore {
        let history = rig
            .call(&binding, "session.read", json!({"from_ordinal":1}))
            .await;
        assert!(
            history.to_string().contains("The first Claude message."),
            "{history}"
        );
        send = json!({"prompt":"The next Claude message.", "send_id":"next"});
    } else {
        send["plan"] = plan();
        send["model"] = model();
    }
    let done = rig.turn(&binding, send).await;
    assert_eq!(done["state"], "completed", "{done}");
    rig.host.shutdown().await;
    rig.watcher.abort();
    let _ = (&mut rig.watcher).await;
    rig.mcp.abort_calls();
    crate::native_tools::end_late_feeds(&rig.ledger);
    // The host owns the tool lane, which holds the runner and thus the host.
    rig.host.release_test_tool_lane();
}

#[cfg(windows)]
impl Drop for Rig {
    fn drop(&mut self) {
        self.watcher.abort();
        // The MCP lane holds the runner, which owns the host. Break the cycle so the
        // runtime can drop the process jobs and unblock the pipe readers, even on panic.
        self.host.release_test_tool_lane();
        if std::thread::panicking() {
            eprintln!("Claude Code test: {} model requests", self.requests().len());
            let sessions = self.root.join("claude-code/sessions");
            for session in std::fs::read_dir(sessions).into_iter().flatten().flatten() {
                let projects = session.path().join("config/projects");
                for project in std::fs::read_dir(projects).into_iter().flatten().flatten() {
                    eprintln!(
                        "Claude Code test journal folder: {}",
                        project.path().display()
                    );
                }
            }
        }
    }
}

const SYSTEM: &str = "Frozen Claude Code system";

/// Select wire expectations from the executable, not the deployment pin: the
/// supported releases run under the same configuration.
pub(super) fn real_claude_version() -> &'static str {
    use crate::claude_code::process::{parse_version, SUPPORTED_VERSIONS};
    static VERSION: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    VERSION.get_or_init(|| {
        let executable = std::env::var_os("THALAMUS_CLAUDE_CODE_BIN")
            .expect("set THALAMUS_CLAUDE_CODE_BIN to a supported Claude Code executable");
        let output = std::process::Command::new(executable)
            .arg("--version")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let text = String::from_utf8(output.stdout).unwrap();
        let version = parse_version(&text).unwrap();
        assert!(SUPPORTED_VERSIONS.contains(&version), "{version}");
        version.to_owned()
    })
}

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
    PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("../..")
}

/// The stand-in Anthropic server, writing what it receives under `out`, with `plans` (a
/// JSON object of the stand-in's scripted plans, by name) added to its own.
pub(super) fn standin(out: &Path, plans: &Value) -> (Kill, u16) {
    use std::io::BufRead;
    std::fs::create_dir_all(out).unwrap();
    let script = repo().join("probes/claude-code-linux/standin.py");
    let mut command = std::process::Command::new("python3");
    if plans.as_object().is_some_and(|plans| !plans.is_empty()) {
        // The spike's stand-in, which the Linux one builds on, takes the plans first; the
        // Linux one then runs as its own script would, finding that module loaded.
        let file = out.join("extra-plans.json");
        std::fs::write(&file, plans.to_string()).unwrap();
        command.arg("-c").arg(format!(
            "import json, runpy, sys\n\
             sys.path.insert(0, {spike:?})\n\
             import standin\n\
             standin.PLANS.update(json.load(open({file:?})))\n\
             sys.argv = [{script:?}] + sys.argv[1:]\n\
             runpy.run_path({script:?}, run_name='__main__')\n",
            spike = repo().join("probes/claude-code-spike"),
        ));
    } else {
        command.arg(&script);
    }
    let mut server = command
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
        Self::start_with_hook(label, None).await
    }

    async fn start_with_hook(label: &str, hook: Option<&str>) -> Self {
        Self::start_with(label, hook, &json!({})).await
    }

    /// [`Self::start_with_hook`], with the stand-in also scripting `plans`.
    async fn start_with(label: &str, hook: Option<&str>, plans: &Value) -> Self {
        Self::start_at(crate::tests::scratch::scratch(label), hook, plans).await
    }

    /// [`Self::start_with`], keeping the module's folders, its store and the stand-in's
    /// record in `root`.
    async fn start_at(root: PathBuf, hook: Option<&str>, plans: &Value) -> Self {
        let executable = PathBuf::from(
            std::env::var_os("THALAMUS_CLAUDE_CODE_BIN")
                .expect("set THALAMUS_CLAUDE_CODE_BIN to the pinned Claude Code executable"),
        );
        Self::start_running(root, hook, plans, executable).await
    }

    /// [`Self::start_at`], with the host starting `executable` as Claude Code.
    async fn start_running(
        root: PathBuf,
        hook: Option<&str>,
        plans: &Value,
        executable: PathBuf,
    ) -> Self {
        Self::start_configured(root, hook, plans, executable, false).await
    }

    /// [`Self::start_at`], with a host that starts what `programs` finds at each start, in
    /// `programs`' own data folder.
    async fn start_installed(programs: Arc<crate::harness_programs::Programs>) -> Self {
        let root = programs.root().to_owned();
        let mut rig = Self::start_running(root, None, &json!({}), "/not/used".into()).await;
        rig.programs = Some(programs);
        rig.reopen().await;
        rig
    }

    async fn start_configured(
        root: PathBuf,
        hook: Option<&str>,
        plans: &Value,
        executable: PathBuf,
        fork_tools: bool,
    ) -> Self {
        Self::start_configured_with(root, hook, plans, executable, fork_tools, |_, _| {}).await
    }

    async fn start_configured_with(
        root: PathBuf,
        hook: Option<&str>,
        plans: &Value,
        executable: PathBuf,
        fork_tools: bool,
        configure: impl FnOnce(&Path, &mut crate::claude_code::Config),
    ) -> Self {
        let level = std::env::var("THALAMUS_TEST_LOG_LEVEL")
            .ok()
            .and_then(|level| level.parse().ok())
            .unwrap_or(tracing::Level::WARN);
        // Two tests start a script instead of Claude Code and so run with the unit tests,
        // whose own observer can't be installed once this one is.
        if std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").is_some() {
            let _ = tracing_subscriber::fmt()
                .with_max_level(level)
                .with_ansi(false)
                .with_test_writer()
                .try_init();
        }
        std::fs::create_dir_all(&root).unwrap();
        let out = root.join("standin");
        let (server, port) = standin(&out, plans);
        let (store, ledger) = crate::tests::open(&root.join("store.db"));
        let plugin = if let Some(hook) = hook {
            let plugin = root.join("test-plugin");
            std::fs::create_dir_all(plugin.join("hooks")).unwrap();
            std::fs::create_dir_all(plugin.join(".claude-plugin")).unwrap();
            std::fs::write(
                plugin.join(".claude-plugin/plugin.json"),
                include_str!("../../../../claude-code-plugin/thalamus/.claude-plugin/plugin.json"),
            )
            .unwrap();
            std::fs::write(
                plugin.join("hooks/hooks.json"),
                r#"{"modules":["./thalamus.mjs"]}"#,
            )
            .unwrap();
            let source = include_str!("../../../../claude-code-plugin/thalamus/hooks/thalamus.mjs")
                .replace(
                    "export function register(on) {",
                    &format!("export function register(on) {{\n{hook}\n"),
                );
            std::fs::write(plugin.join("hooks/thalamus.mjs"), source).unwrap();
            plugin
        } else {
            repo().join("claude-code-plugin/thalamus")
        };
        let mut config = crate::claude_code::Config {
            fork_tools,
            executable,
            version: crate::claude_code::process::PINNED_VERSION.into(),
            plugin: Some(plugin),
        };
        configure(&root, &mut config);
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
        let (runner, host, listener, watcher, mcp) =
            Self::open(&store, &ledger, &config, None, &root, &provider, port).await;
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
            programs: None,
            _listener: listener,
            mcp,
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
        programs: Option<&Arc<crate::harness_programs::Programs>>,
        root: &Path,
        provider: &Arc<FakeProvider>,
        port: u16,
    ) -> (
        Arc<Runner>,
        Arc<ClaudeCodeHost>,
        mcp::Listener,
        tokio::task::JoinHandle<()>,
        Arc<mcp::Server>,
    ) {
        let host = match programs {
            Some(programs) => ClaudeCodeHost::installed(ledger.clone(), programs.clone()),
            None => ClaudeCodeHost::new(ledger.clone(), config.clone(), root),
        };
        let plans: Arc<dyn crate::native_tools::Provider> = if config.fork_tools {
            Arc::new(forks::tools_tests::ReadOnlyEcho(ProviderHandle(
                provider.clone(),
            )))
        } else {
            Arc::new(ProviderHandle(provider.clone()))
        };
        let runner = Runner::with_hosts(
            store.clone(),
            crate::high_water::test_handle(store),
            ledger.clone(),
            std::collections::BTreeMap::from([(
                crate::runner::host::CLAUDE_CODE.to_owned(),
                host.clone() as Arc<dyn super::host::Host>,
            )]),
            Some(plans),
        )
        .unwrap();
        runner.set_fork_tools_on(crate::runner::host::CLAUDE_CODE, config.fork_tools);
        host.attach_runner(&runner);
        // The stand-in in the gateway's place: Claude Code sends it its requests as they
        // are, plan tools under Claude Code's names.
        host.set_gateway(format!("http://127.0.0.1:{port}"));
        #[cfg(feature = "test-support")]
        host.use_direct_model_standin();
        let server = mcp::Server::new();
        let listener = mcp::listen(server.clone()).await.unwrap();
        host.set_tools(Tools {
            server: server.clone(),
            url: listener.url.clone(),
            lane: mcp::ModuleLane::new(runner.clone(), ledger.clone()),
        });
        let watcher = runner.spawn_watcher();
        (runner, host, listener, watcher, server)
    }

    /// Stop the module and start it again over the same store and folders, as a deploy
    /// does: every Claude Code process stops, and a new runner and host come up.
    async fn restart(&mut self) {
        self.reopen().await;
        self.runner.background_recovery().await;
    }

    /// Like [`Self::restart`], leaving recovery to the caller so it can first connect
    /// the new runner to the compaction provider and the new host to the gateway.
    async fn reopen(&mut self) {
        self.host.shutdown().await;
        self.watcher.abort();
        // The module process's exit ends every call its MCP server was still running; in
        // this one test process they would run on beside the new module's, as a second
        // module over the same store, which a deploy never leaves.
        self.mcp.abort_calls();
        let (runner, host, listener, watcher, mcp) = Self::open(
            &self.store,
            &self.ledger,
            &self.config,
            self.programs.as_ref(),
            &self.root,
            &self.provider,
            self.port,
        )
        .await;
        self.runner = runner;
        self.host = host;
        self._listener = listener;
        self.mcp = mcp;
        self.watcher = watcher;
    }

    /// The owner's binding for Claude Code session `session`, in its own project folder.
    fn binding(&self, session: &str) -> super::Binding {
        let project = self.root.join(format!("project-{session}"));
        std::fs::create_dir_all(&project).unwrap();
        let mut binding = owner();
        binding.identity = BindIdentity::new(crate::runner::host::CLAUDE_CODE, session);
        binding.set_folder(&project);
        binding
    }

    async fn call(&self, binding: &super::Binding, method: &str, params: Value) -> Value {
        let body = json!({"method": method, "params": params}).to_string();
        // Boxed: a dispatch is a large future, and every helper and test body that awaits
        // this call would otherwise carry a copy of it. An unoptimised build keeps one such
        // copy per call site on the test thread's stack, and a test with many calls ran out
        // of the default 2 MiB.
        let text = Box::pin(self.runner.dispatch(binding, body.as_bytes()))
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_deployment_turn_with_placed_and_bundled_plugins() {
    use crate::config::{Deployment, LaunchConfig};

    let executable = PathBuf::from(std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").unwrap());
    for (label, override_plugin) in [("cc-placed", true), ("cc-bundled", false)] {
        let rig = Rig::start_configured_with(
            crate::tests::scratch::scratch(label),
            None,
            &json!({}),
            executable.clone(),
            false,
            |root, config| {
                let mut file = json!({"format": 2, "claude_code": {
                    "executable": config.executable, "version": config.version
                }});
                if override_plugin {
                    file["claude_code"]["plugin"] = json!(config.plugin);
                }
                let deployment = Deployment::parse(file.to_string().as_bytes()).unwrap();
                let resolved = LaunchConfig::resolve(root, deployment, Default::default());
                config.plugin = resolved.claude_code.unwrap().plugin;
            },
        )
        .await;
        let binding = rig.binding("deployment-plugin");
        let status = rig
            .turn(
                &binding,
                json!({"prompt":"Say hello", "send_id":"one",
            "model": model(), "plan": plan()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{label}: {status}");
        rig.host.shutdown().await;
        rig.watcher.abort();
        rig.mcp.abort_calls();
        rig.host.release_test_tool_lane();
    }
}

/// A turn that calls a plan tool runs to its answer, and the session's history serves
/// every message the model was sent, as it was sent (cache markers aside), with each plan
/// tool under the name the model sees, then the answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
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
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_takes_a_steer_into_the_running_turn() {
    const WORDS: &str = "steer: also mention the weather";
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
        json!({"prompt": WORDS, "send_id": "cc-2",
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
    let part = mid_turn::assert_wire(&sent[1], real_claude_version(), WORDS, 1);
    let status = rig
        .call(&binding, "session.send_status", json!({"send_id": "cc-2"}))
        .await;
    mid_turn::assert_read(
        &rig,
        &binding,
        &status,
        WORDS,
        "prefrontal-core",
        "cc-2",
        part,
    )
    .await;
    assert_eq!(status["run_id"], run, "{status}");
}

/// A run stopped by its owner ends `cancelled`: Claude Code's interrupt stops the turn,
/// and the session takes its next prompt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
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
/// and the history keeps their ids. The plain resumed turn leaves the history line and
/// its version unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_resumes_after_a_module_restart() {
    let mut rig = Rig::start("real-claude-code-restart").await;
    // IDs and rewrite counting don't require a gateway, but this also checks that an
    // ordinary resume leaves history unchanged through production request observation.
    let gateway = rig.through_gateway().await;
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
    // The listener's session callback points at this host. Stop accepting requests on
    // it before restart replaces the host, then attach a gateway to the new host below.
    drop(gateway);
    rig.restart().await;
    let _gateway = rig.through_gateway().await;
    let reference = binding.session_ref().unwrap();
    let before_resume = rig.runner.session(&reference).unwrap().unwrap();
    let cuts = || {
        super::lineage::REWRITE_STEPS
            .lock()
            .unwrap()
            .get(&(reference.clone(), super::lineage::RewriteStep::Moved))
            .copied()
            .unwrap_or(0)
    };
    let cuts_before = cuts();
    let second = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] second turn", "send_id": "cc-2", "model": model()}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    let after_resume = rig.runner.session(&reference).unwrap().unwrap();
    let cuts_during_turn = cuts() - cuts_before;
    eprintln!(
        "ordinary resumed turn: cuts={cuts_during_turn}, history_version={} -> {}",
        before_resume.history_version, after_resume.history_version
    );
    assert_eq!(after_resume.lineage, before_resume.lineage);
    assert_eq!(
        after_resume.history_version - before_resume.history_version,
        cuts_during_turn
    );
    assert_eq!(cuts_during_turn, 0, "a plain resume rewrote history");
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

/// After a restart, the session's next `--resume` waits until the Claude Code launched
/// before it is proven gone. Here that earlier process stays alive past the barrier's
/// (shortened) bound: the send is held, nothing reaches the model, and health is Degraded
/// naming the wait. Once the earlier process is gone the send launches Claude Code once and
/// its turn completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_resume_waits_for_the_earlier_process_and_launches_once() {
    let mut rig = Rig::start("real-claude-code-barrier").await;
    let binding = rig.binding("cc-barrier");
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] first turn", "send_id": "cc-b1", "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    rig.restart().await;
    let health = Arc::new(crate::health::Health::default());
    rig.host.set_health(health.clone());
    rig.host
        .set_barrier_bound(std::time::Duration::from_millis(500));
    // The session's folder holds the one launch record so far: the first turn's Claude Code,
    // which the restart stopped. In its place the record now names a process this test
    // started and keeps alive, standing in for an earlier Claude Code whose exit is paused.
    let sessions = rig.root.join("claude-code/sessions");
    let folders: Vec<PathBuf> = std::fs::read_dir(&sessions)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| crate::claude_code::process::launch_record_file(path).exists())
        .collect();
    let [folder] = folders.as_slice() else {
        panic!(
            "one launched session folder in {}: {folders:?}",
            sessions.display()
        );
    };
    let first_launch = crate::claude_code::process::earlier_launch(folder)
        .unwrap()
        .unwrap();
    assert!(thalamus_harness::process_identity::proven_gone(
        &first_launch
    ));
    let mut paused = thalamus_harness::process_identity::OwnedChild::spawn(
        std::process::Command::new("/bin/sleep").arg("120"),
    )
    .unwrap();
    let paused_identity = paused.process().identity().clone();
    crate::claude_code::process::record_launch(folder, &paused_identity).unwrap();
    let requests_before = rig.requests().len();

    // Sent once: while the launch is held the send stays pending, and the runner offers its
    // delivery again on every pass by itself.
    let send =
        json!({"prompt": "[[script:plain]] held turn", "send_id": "cc-b2", "model": model()});
    rig.call(&binding, "session.send", send.clone()).await;
    let waiting = format!("earlier process {}", paused_identity.pid);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while !format!("{:?}", health.report()).contains(&waiting) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "health never named the held launch: {:?}; model requests {} (before {requests_before}); launch record {:?}",
            health.report(),
            rig.requests().len(),
            crate::claude_code::process::earlier_launch(folder),
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert_eq!(
        rig.requests().len(),
        requests_before,
        "a model request went out while the earlier process lived"
    );
    assert_eq!(
        crate::claude_code::process::earlier_launch(folder).unwrap(),
        Some(paused_identity.clone()),
        "a Claude Code launched while the earlier process lived"
    );

    paused.kill().unwrap();
    paused.wait().unwrap();
    let run = rig.start_run(&binding, send).await;
    let ended = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let launched = crate::claude_code::process::earlier_launch(folder)
        .unwrap()
        .unwrap();
    assert_ne!(launched.pid, paused_identity.pid);
    assert_eq!(
        rig.requests()
            .iter()
            .filter(|body| body["messages"].to_string().contains("held turn"))
            .count(),
        1,
        "the held send launched once"
    );
    assert!(
        !format!("{:?}", health.report()).contains(&waiting),
        "{:?}",
        health.report()
    );
}

/// A session is declared to Astrocyte before Claude Code sends its first request: once its
/// turn completed, `roots.json` lists it, active, with its config folder's exact path and
/// its owner, and the file was last written before the stand-in model received anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_declares_its_session_to_astrocyte_before_its_first_request() {
    let rig = Rig::start("real-claude-code-billing-roots").await;
    let binding = rig.binding("cc-billing");
    let done = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] a declared turn", "send_id": "cc-billing-1", "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(done["state"], "completed", "{done}");
    let reference = binding.session_ref().unwrap();
    let id = rig
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    let roots_file = rig.root.join("claude-code/roots.json");
    let roots: Value = serde_json::from_slice(&std::fs::read(&roots_file).unwrap()).unwrap();
    let config = rig
        .root
        .canonicalize()
        .unwrap()
        .join("claude-code/sessions")
        .join(&id)
        .join("config");
    assert!(
        config.is_dir(),
        "Claude Code's config folder is {}",
        config.display()
    );
    // `owner_session` is the name the session's owner addresses it by, which its step
    // events carry, never Claude Code's own id or the runner's reference.
    assert_eq!(
        roots,
        json!({"version": 1, "roots": [{"session": id, "session_ref": reference,
            "owner_session": "cc-billing",
            "path": config, "owner_principal": "prefrontal-core", "state": "active",
            "done_at_ms": null}]})
    );
    // The stand-in stamps each request it receives with its arrival time.
    let first = std::fs::read_to_string(rig.out.join("requests.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter_map(|entry| entry["t"].as_f64())
        .fold(f64::INFINITY, f64::min);
    assert!(first.is_finite(), "the stand-in received no request");
    let written = std::fs::metadata(&roots_file)
        .unwrap()
        .modified()
        .unwrap()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    assert!(
        written <= first,
        "roots.json was written at {written}, after the first request reached the model at {first}"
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

/// A plan that lets the phone sender start a run and read its grant on `session.head`.
/// The separate history reader can read the session but cannot send to it.
fn head_plan() -> Value {
    head_plan_with_roles("phone-sender", "history-reader")
}

fn head_plan_with_roles(sender: &str, reader: &str) -> Value {
    let mut plan = plan();
    plan["senders"] = json!([{"module": sender, "idle_start": true}]);
    plan["readers"] = json!([sender, reader]);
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
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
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
    // The idle head is declared to Astrocyte by the time host_start answers, before any
    // Claude Code starts.
    let roots: Value = serde_json::from_slice(
        &std::fs::read(rig.root.join("claude-code/roots.json"))
            .expect("host_start declared the head"),
    )
    .unwrap();
    assert_eq!(
        roots["roots"],
        json!([{"session": id.to_string(), "session_ref": binding.session_ref().unwrap(),
            "owner_session": "cctest-head",
            "path": folder.canonicalize().unwrap().join("config"),
            "owner_principal": "prefrontal-core", "state": "active", "done_at_ms": null}]),
        "{roots}"
    );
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

    // The sender sees its grant (every delivery mode the runner takes, since the plan
    // names it with `idle_start`), then sends the head's first message.
    let phone = as_module(&binding, "phone-sender");
    let grant = rig.call(&phone, "session.head", json!({})).await;
    assert_eq!(
        grant["sender"],
        json!({"modes": ["tool_result", "turn_system", "steer", "idle_start"], "interrupt": false}),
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
    let reader = as_module(&binding, "history-reader");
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
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_head_refuses_another_plan_as_plan_drift() {
    let rig = Rig::start("real-claude-code-head-drift").await;
    let binding = rig.binding("cctest-drift");
    let plan = head_plan();
    let mut other = head_plan();
    other["readers"] = json!(["history-reader"]);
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

/// What `wire::start_claude_code` adds to a module start, on top of `Rig`: the module's
/// gateway, serving the same host the runner drives, between Claude Code and the model,
/// with routing in front of the account. Here the gateway's provider is an in-process
/// stand-in, its vault lists two subscriptions (`ONE` first, which the gateway takes
/// when routing has no say), and a stand-in router answers `route.account_for` with the
/// other one, `TWO`.
struct Routed {
    fake: Arc<crate::routing::tests::Fake>,
    upstream: crate::claude_code::gateway::tests::Provider,
    _gateway: crate::claude_code::gateway::Gateway,
}

impl Rig {
    async fn route_through_gateway(&self) -> Routed {
        let upstream = crate::claude_code::gateway::tests::provider().await;
        let (fake, gateway) = self.route_gateway_to(&upstream.authority).await;
        Routed {
            fake,
            upstream,
            _gateway: gateway,
        }
    }

    async fn route_gateway_to(
        &self,
        authority: &str,
    ) -> (
        Arc<crate::routing::tests::Fake>,
        crate::claude_code::gateway::Gateway,
    ) {
        let upstream = crate::claude_code::gateway::Upstream::plain_http(authority).unwrap();
        self.route_gateway_upstream(upstream).await
    }

    async fn route_gateway_upstream(
        &self,
        upstream: crate::claude_code::gateway::Upstream,
    ) -> (
        Arc<crate::routing::tests::Fake>,
        crate::claude_code::gateway::Gateway,
    ) {
        use crate::claude_code::gateway::{self, tests as stand_in};
        let fake = crate::routing::tests::Fake::new();
        *fake.answer.lock().unwrap() =
            Ok(json!({"account": {"account_id": "acct-2", "credential_id": stand_in::TWO}}));
        self.runner
            .set_routing(crate::routing::Relay::new(fake.clone()));
        let gateway = gateway::Gateway::start(gateway::GatewayConfig {
            upstream,
            sessions: self.host.clone(),
            vault: gateway::Vault::new(Arc::new(stand_in::FakeVault::new())),
        })
        .await
        .unwrap();
        self.host.set_gateway(gateway.base_url());
        (fake, gateway)
    }
}

impl Routed {
    /// The stand-in provider's next answers, in turn.
    fn answer(&self, replies: impl IntoIterator<Item = crate::claude_code::gateway::tests::Reply>) {
        self.upstream.replies.lock().unwrap().extend(replies);
    }

    /// The `route.account_for` calls routing received.
    fn asked(&self) -> usize {
        self.fake
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, method, _)| method == "route.account_for")
            .count()
    }

    /// The token each request the provider received went out with.
    fn tokens(&self) -> Vec<String> {
        self.upstream
            .received
            .lock()
            .unwrap()
            .iter()
            .map(|got| got.headers["authorization"].to_str().unwrap().to_owned())
            .collect()
    }
}

/// A model answer that only says `text` and ends the turn, streamed as Anthropic does.
fn text_reply(text: &str) -> crate::claude_code::gateway::tests::Reply {
    let events = [
        json!({"type": "message_start", "message": {"id": "msg_routed", "type": "message",
            "role": "assistant", "model": "claude-haiku-5-5", "content": [],
            "stop_reason": null, "usage": {"input_tokens": 10, "output_tokens": 1}}}),
        json!({"type": "content_block_start", "index": 0,
            "content_block": {"type": "text", "text": ""}}),
        json!({"type": "content_block_delta", "index": 0,
            "delta": {"type": "text_delta", "text": text}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "message_delta", "delta": {"stop_reason": "end_turn",
            "stop_sequence": null}, "usage": {"output_tokens": 5}}),
        json!({"type": "message_stop"}),
    ];
    let body: String = events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect();
    crate::claude_code::gateway::tests::Reply {
        status: 200,
        headers: vec![
            ("content-type", "text/event-stream".to_owned()),
            ("anthropic-ratelimit-unified-status", "allowed".to_owned()),
        ],
        body: body.into_bytes(),
    }
}

/// A refusal with `status`, Anthropic's error `kind` and `x-should-retry: false`.
fn refusal(
    status: u16,
    kind: &str,
    extra: &[(&'static str, &str)],
) -> crate::claude_code::gateway::tests::Reply {
    let mut headers = vec![
        ("content-type", "application/json".to_owned()),
        ("x-should-retry", "false".to_owned()),
    ];
    headers.extend(
        extra
            .iter()
            .map(|(name, value)| (*name, (*value).to_owned())),
    );
    crate::claude_code::gateway::tests::Reply {
        status,
        headers,
        body:
            json!({"type": "error", "error": {"type": kind, "message": format!("stand-in {kind}")}})
                .to_string()
                .into_bytes(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_provider_400_keeps_only_the_needed_sends() {
    let rig = Rig::start("real-claude-code-400-repairs").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-400-repairs");
    let message = "prompt is too long: 213456 tokens > 200000 maximum";
    let length_body =
        json!({"type":"error", "error":{"type":"invalid_request_error", "message":message}})
            .to_string()
            .into_bytes();
    routed.answer((0..10).map(|_| {
        let mut length = refusal(400, "invalid_request_error", &[]);
        length.body = length_body.clone();
        length
    }));
    let too_long = rig
        .turn(
            &binding,
            json!({"send_id":"too-long", "prompt":"First prompt.",
        "model":model(), "plan":plan()}),
        )
        .await;
    super::length_refusal_support::assert_context_overflow(&too_long, message, "prompt_too_long");
    assert_eq!(routed.upstream.received.lock().unwrap().len(), 1);

    // Keep refusing until the CLI gives up: a later successful response would hide
    // how many repairs it actually tries.
    routed.upstream.replies.lock().unwrap().clear();
    routed.answer((0..10).map(|_| refusal(400, "invalid_request_error", &[])));
    let unknown = rig
        .turn(
            &rig.binding("cc-unknown-400"),
            json!({"send_id":"unknown", "prompt":"Second prompt.", "model":model(), "plan":plan()}),
        )
        .await;
    assert_eq!(unknown["state"], "error", "{unknown}");
    assert_eq!(
        unknown["error"]["provider_code"], "provider_error",
        "{unknown}"
    );
    assert_eq!(unknown["error"]["status"], 400, "{unknown}");
    let sends = routed.upstream.received.lock().unwrap().len() - 1;
    assert!(
        (1..=3).contains(&sends),
        "unknown 400 sent {sends} provider requests, expected at most 3"
    );
    rig.host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_reports_host_retry_wait() {
    let rig = Rig::start("cc-host-retry-wait").await;
    let routed = rig.route_through_gateway().await;
    let mut overloaded = refusal(529, "overloaded_error", &[("retry-after", "3")]);
    overloaded
        .headers
        .retain(|(name, _)| *name != "x-should-retry");
    routed.answer([overloaded, text_reply("Retried successfully.")]);
    let binding = rig.binding("cc-retry");
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "RETRY_ONCE_TURN", "send_id": "retry", "model": model(), "plan": plan()}),
        )
        .await;
    super::host_retry::tests::check_real_wait(
        &rig.runner,
        &binding,
        &run,
        "claude-code",
        "server_busy",
        1,
    )
    .await;
    let reply = Arc::new(tokio::sync::Notify::new());
    *routed.upstream.headers_held.lock().unwrap() = Some(reply.clone());
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while routed.tokens().len() < 2 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the retry reached the stand-in provider");
    let active = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(active["state"], "active", "{active}");
    assert!(
        active.get("awaits").is_none(),
        "the retry started before provider output: {active}"
    );
    reply.notify_one();
    let ended = settle(&rig.runner, &binding, &run, 30).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    assert!(ended.get("awaits").is_none(), "{ended}");
    assert_eq!(
        routed.tokens().len(),
        2,
        "one refused request and one retry"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_gateway_backs_off_an_upstream_502_but_not_a_refused_connect() {
    use std::os::unix::fs::PermissionsExt;

    let executable = std::fs::canonicalize(
        std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").expect("the pinned Claude Code executable"),
    )
    .unwrap();
    for upstream_answered in [false, true] {
        let root = crate::tests::scratch::scratch("real-claude-code-connect-backoff");
        // Limit retries in this child, without changing the gateway or its HTTP response.
        std::os::unix::fs::symlink(&executable, root.join("claude-real")).unwrap();
        let wrapper = root.join("claude-no-retries");
        std::fs::write(
            &wrapper,
            "#!/bin/sh\nexport CLAUDE_CODE_MAX_RETRIES=0\nexec \"${0%/*}/claude-real\" \"$@\"\n",
        )
        .unwrap();
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
        let rig = Rig::start_running(root, None, &json!({}), wrapper).await;

        let closed = crate::tests::model_failure::refused_socket().await;
        let upstream = crate::claude_code::gateway::tests::provider().await;
        let authority = if upstream_answered {
            upstream
                .replies
                .lock()
                .unwrap()
                .push_back(refusal(502, "api_error", &[]));
            upstream.authority.clone()
        } else {
            closed.local_addr().unwrap().to_string()
        };
        let (fake, _gateway) = rig.route_gateway_to(&authority).await;
        let binding = rig.binding("cc-502-backoff");
        let run = rig
            .start_run(
                &binding,
                json!({"prompt":"Say hello.", "send_id":"cc-502",
            "model":model(), "plan":plan()}),
            )
            .await;
        let status = settle(&rig.runner, &binding, &run, 120).await;
        assert_eq!(status["state"], "error", "{status}");
        let error = &status["error"];
        assert_eq!(error["class"], "transient", "{error}");
        assert_eq!(error["provider_code"], "provider_error", "{error}");
        assert_eq!(error["status"], 502, "{error}");
        let (detail, expected): (_, &[_]) = if upstream_answered {
            (
                "api_error",
                &["admission_started", "transient_backoff", "run_finished"],
            )
        } else {
            (
                "thalamus.claude_code.upstream_unreachable",
                &["admission_started", "run_finished"],
            )
        };
        assert_eq!(error["provider_detail_code"], detail, "{error}");
        let observations = fake.observations(expected.len()).await;
        let kinds: Vec<_> = observations
            .iter()
            .map(|o| o["kind"].as_str().unwrap())
            .collect();
        assert_eq!(kinds, expected, "{observations:?}");
    }
}

/// Through the production wiring, a run's first model request is the run's own to
/// routing: Claude Code's prompt lands only once that request has carried it, and still
/// routing is asked, the request goes out on the account routing chose, and the answer
/// it reports is the run's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_runs_first_request_goes_out_on_the_account_routing_chose() {
    let rig = Rig::start("real-claude-code-routed-first-request").await;
    let routed = rig.route_through_gateway().await;
    // One answer per request the turn might make; the turn needs only the first.
    routed.answer([
        text_reply("Routed answer."),
        text_reply("Routed answer."),
        text_reply("Routed answer."),
    ]);
    let binding = rig.binding("cc-routed");
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "say something", "send_id": "cc-1", "model": model(),
                "plan": plan()}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(
        routed.asked() >= 1,
        "routing was asked for the run's account"
    );
    let tokens = routed.tokens();
    assert_eq!(
        tokens.first().map(String::as_str),
        Some("Bearer token-two"),
        "the first request went out on the account routing chose: {tokens:?}"
    );
    assert!(
        tokens.iter().all(|token| token == "Bearer token-two"),
        "{tokens:?}"
    );
    // The hand-over start binds the run's admission; the served reply is a separate
    // attempt on that admission, not the signal that the admission started.
    let observed = routed.fake.observations(2).await;
    let attempt = observed
        .iter()
        .find(|o| o["kind"] == "attempt")
        .unwrap_or_else(|| panic!("{observed:?}"));
    assert_eq!(attempt["run_id"], run, "{observed:?}");
    assert_eq!(attempt["served_account_id"], "acct-2");
    assert!(
        observed.iter().any(|o| o["kind"] == "admission_started"
            && o["run_id"] == run
            && o["admission_id"] == attempt["admission_id"]),
        "{observed:?}"
    );
}

/// A turn that ends on the provider's refusal carries the runner contract's class for
/// it, from the status Claude Code reports. A plain 429 is transient provider backoff;
/// a proved quota-window 429 is account exhaustion with the provider's reset time.
/// A refused sign-in (401) needs a sign-in, and a refused request (400) is permanent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_turns_ending_on_a_provider_refusal_carry_its_class() {
    let rig = Rig::start("real-claude-code-refusal-classes").await;
    let routed = rig.route_through_gateway().await;
    *routed.fake.capabilities.lock().unwrap() =
        Some([cortexkit_role_routing::capabilities::OBSERVE_BACKOFF.to_owned()].into());
    let binding = rig.binding("cc-refusals");
    let mut plan = Some(plan());
    let mut turn = |send_id: &'static str| {
        let mut send = json!({"prompt": format!("turn {send_id}"), "send_id": send_id,
            "model": model()});
        if let Some(plan) = plan.take() {
            send["plan"] = plan;
        }
        let rig = &rig;
        let binding = &binding;
        async move { rig.turn(binding, send).await }
    };

    let retryable = || {
        let mut reply = refusal(429, "rate_limit_error", &[("retry-after", "1")]);
        reply.headers.retain(|(name, _)| *name != "x-should-retry");
        reply
    };
    routed.answer([
        retryable(),
        refusal(429, "rate_limit_error", &[("retry-after", "7")]),
    ]);
    let asked_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let limited = turn("cc-429").await;
    assert_eq!(limited["state"], "error", "{limited}");
    let error = &limited["error"];
    assert_eq!(error["class"], "transient", "{limited}");
    assert_eq!(error["provider_code"], "provider_error", "{limited}");
    assert_eq!(error["status"], 429, "{limited}");
    assert!(error.get("resets_at_ms").is_none(), "{limited}");
    assert_eq!(routed.tokens().len(), 2, "the provider saw both attempts");
    assert_eq!(routed.asked(), 1, "the retry reused the first admission");
    let observed = routed.fake.observations(3).await;
    let kinds: Vec<_> = observed
        .iter()
        .map(|o| o["kind"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        ["admission_started", "transient_backoff", "run_finished"],
        "{observed:?}"
    );
    assert!(
        observed[1]["event_id"]
            .as_str()
            .unwrap()
            .ends_with(":end:transient_backoff"),
        "{observed:?}"
    );
    let retry_at = observed[1]["retry_at_ms"].as_u64().unwrap();
    assert!(
        (asked_at + 7_000..asked_at + 120_000).contains(&retry_at),
        "{observed:?}"
    );

    routed.answer([refusal(
        429,
        "rate_limit_error",
        &[
            ("anthropic-ratelimit-unified-status", "rejected"),
            (
                "anthropic-ratelimit-unified-representative-claim",
                "five_hour",
            ),
            ("anthropic-ratelimit-unified-reset", "1900000000"),
        ],
    )]);
    let spent = turn("cc-quota").await;
    let error = &spent["error"];
    assert_eq!(error["provider_code"], "account_limit_exhausted", "{spent}");
    assert_eq!(error["resets_at_ms"], 1_900_000_000_000u64, "{spent}");
    let observed = routed.fake.observations(6).await;
    let walled = observed[3..]
        .iter()
        .find(|o| o["kind"] == "account_limit_exhausted")
        .unwrap_or_else(|| panic!("{observed:?}"));
    assert_eq!(walled["resets_at_source"], "header", "{walled}");
    assert_eq!(walled["limit_window"], "five_hour", "{walled}");

    let (asked, sent) = (routed.asked(), routed.tokens().len());
    routed.answer([retryable(), text_reply("Succeeded on retry.")]);
    let recovered = turn("cc-retried").await;
    assert_eq!(recovered["state"], "completed", "{recovered}");
    assert_eq!(
        routed.tokens().len(),
        sent + 2,
        "the provider saw both attempts"
    );
    assert_eq!(
        routed.asked(),
        asked + 1,
        "the retry reused the first admission"
    );
    let observed = routed.fake.observations(9).await;
    assert!(
        !observed[6..]
            .iter()
            .any(|o| o["kind"] == "transient_backoff"),
        "{observed:?}"
    );

    routed.answer([refusal(401, "authentication_error", &[])]);
    let unsigned = turn("cc-401").await;
    assert_eq!(unsigned["state"], "error", "{unsigned}");
    assert_eq!(unsigned["error"]["class"], "auth_required", "{unsigned}");
    assert_eq!(unsigned["error"]["status"], 401, "{unsigned}");

    // Claude Code 2.1.318 sends a main-thread request the provider refused as invalid
    // again at once, several times, though told not to retry, so the stand-in refuses
    // every try.
    routed.answer((0..10).map(|_| refusal(400, "invalid_request_error", &[])));
    let refused = turn("cc-400").await;
    assert_eq!(refused["state"], "error", "{refused}");
    assert_eq!(refused["error"]["class"], "permanent", "{refused}");
    assert_eq!(refused["error"]["status"], 400, "{refused}");
    // The CLI reports terminal_reason "api_error", with no finer code for this 400.
    assert_eq!(
        refused["error"]["provider_code"], "provider_error",
        "{refused}"
    );
    assert_eq!(
        refused["error"]["provider_detail_code"], "api_error",
        "{refused}"
    );
}

/// The ids of the entries `page` serves, oldest first.
fn mids(page: &Value) -> Vec<Value> {
    entries(page)
        .iter()
        .map(|entry| entry["mid"].clone())
        .collect()
}

fn is_runner_entry(entry: &Value) -> bool {
    entry["message"][super::request_rides::RUNNER_ENTRY_KEY] == true
}

fn host_mids(page: &Value) -> Vec<Value> {
    entries(page)
        .into_iter()
        .filter(|entry| !is_runner_entry(entry))
        .map(|entry| entry["mid"].clone())
        .collect()
}

/// A turn that ends on the provider's 429 is one Claude Code drops: the next turn's
/// request starts again from its first message, sending the new prompt and then the
/// reminder (a `system` message) Claude Code sends with every request. The reminder's id
/// is its content hash, so it comes back under the id the runner gave it before the turn
/// was dropped. The history keeps every message of the newest request, in order, after the
/// dropped turn and after each turn that follows, and the history version rises only for
/// the dropped turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_keeps_every_turn_after_one_it_dropped() {
    let rig = Rig::start("real-claude-code-dropped-turn").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-dropped");
    let (on, as_owner) = (&rig, &binding);
    let head = move || async move { on.call(as_owner, "session.head", json!({})).await };
    let history = move || async move {
        on.call(as_owner, "session.history", json!({"limit": 100}))
            .await
    };
    routed.answer([refusal(429, "rate_limit_error", &[("retry-after", "1")])]);
    let first_run = rig
        .start_run(
            &binding,
            json!({"prompt": "turn one", "send_id": "cc-1", "model": model(), "plan": plan()}),
        )
        .await;
    let limited = settle(&rig.runner, &binding, &first_run, 120).await;
    assert_eq!(limited["state"], "error", "{limited}");
    let dropped_result = rig
        .call(&binding, "run.result", json!({"run_id": first_run}))
        .await;
    assert!(
        dropped_result["final_message"].is_null(),
        "{dropped_result}"
    );
    let reference = binding.session_ref().unwrap();
    let Some(super::store::harness_content::ContentLocator::ClaudeCode { file, .. }) = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.content_locator())
        .unwrap()
    else {
        panic!("a Claude Code session names its session file");
    };
    // The session file's entries (every message of the newest request, then its answer)
    // and the history page, once the history holds them. A run ends on Claude Code's own
    // report of the turn's end, which can come before the host has taken the newest
    // messages in from the file, so this waits for the history up to a minute.
    let file = &file;
    let caught_up = move || async move {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let mut journal = crate::claude_code::journal::Journal::new(file);
            journal.refresh().unwrap();
            let journalled: Vec<String> = journal
                .entries(true)
                .unwrap()
                .into_iter()
                .map(|entry| entry.mid)
                .collect();
            let shown = history().await;
            if host_mids(&shown) == journalled || tokio::time::Instant::now() >= deadline {
                return (journal, journalled, shown);
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    };
    let (_, journalled, shown) = caught_up().await;
    let mut held = mids(&shown);
    assert_eq!(held, journalled, "the dropped turn: {shown}");
    let mut version = head().await["history_version"].as_u64().unwrap();
    let mut placeholder = None;
    for (at, text) in ["turn two", "turn three", "turn four"]
        .into_iter()
        .enumerate()
    {
        let mut reply = text_reply(&format!("Answered {text}."));
        reply.body = String::from_utf8(reply.body)
            .unwrap()
            .replace("msg_routed", &format!("msg_routed_{}", at + 2))
            .into_bytes();
        routed.answer([reply]);
        let run = rig
            .start_run(
                &binding,
                json!({"prompt": text, "send_id": format!("cc-{}", at + 2), "model": model()}),
            )
            .await;
        let status = settle(&rig.runner, &binding, &run, 120).await;
        assert_eq!(status["state"], "completed", "{text}: {status}");
        let (journal, journalled, shown) = caught_up().await;
        let now = host_mids(&shown);
        assert_eq!(now, journalled, "{text}: {shown}");
        let read = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": 1, "limit": 100}),
            )
            .await;
        assert_eq!(mids(&read), mids(&shown), "{text}: session.read");
        let wanted: Vec<&str> = journalled.iter().map(String::as_str).collect();
        let bodies = journal.bodies(&wanted).unwrap();
        let mut runner_entries = Vec::new();
        for (position, entry) in entries(&read).iter().enumerate() {
            assert_eq!(entry["ordinal"], position as u64 + 1, "{text}");
            if is_runner_entry(entry) {
                runner_entries.push(entry.clone());
                continue;
            }
            assert_eq!(
                entry["message"],
                bodies[entry["mid"].as_str().unwrap()],
                "{text}: entry {position}"
            );
        }
        let [empty] = runner_entries.as_slice() else {
            panic!("{text}: expected exactly one runner-only answer: {read}");
        };
        if at == 0 {
            // The first run ended in error. Its successor completed, but the reply on
            // Claude Code's merged turn was not attributed to the successor.
            assert_eq!(empty["run"]["run_id"], run, "{read}");
            assert_eq!(empty["run"]["final"], true, "{read}");
            assert_eq!(empty["role"], "assistant", "{read}");
            assert_eq!(empty["message"]["content"], json!([]), "{read}");
            assert!(empty["mid"]
                .as_str()
                .unwrap()
                .starts_with("thalamus-final-"));
            let result = rig
                .call(&binding, "run.result", json!({"run_id": run}))
                .await;
            assert_eq!(
                result["final_message"],
                json!({"mid": empty["mid"], "ordinal": empty["ordinal"], "text": ""})
            );
            placeholder = Some(empty.clone());
        } else {
            assert_eq!(Some(empty), placeholder.as_ref(), "{text}");
        }
        let shown = shown.to_string();
        for earlier in ["turn two", "turn three", "turn four"].iter().take(at + 1) {
            assert!(
                shown.contains(earlier),
                "{text}: {earlier} is gone: {shown}"
            );
            assert!(
                shown.contains(&format!("Answered {earlier}.")),
                "{text}: the answer to {earlier} is gone: {shown}"
            );
        }
        // Claude Code dropped the turn before only when its request didn't begin with
        // what the history held after that turn.
        let dropped = !now.starts_with(&held);
        let after = head().await["history_version"].as_u64().unwrap();
        if dropped {
            assert!(
                after > version,
                "{text}: the dropped turn raised the version"
            );
        } else {
            assert_eq!(
                after, version,
                "{text}: a turn that only extends rewrites nothing"
            );
        }
        assert_eq!(dropped, at == 0, "{text}: only the 429 turn was dropped");
        version = after;
        held = now;
    }
}

/// A Claude Code answer's body (a bare Messages API message) names neither the model
/// that wrote it nor what it cost. The host reports each step's model and usage from the
/// response Claude Code recorded with it, so the session's usage and the run's name the
/// model and add up the counts the stand-in reported (1,000 input and 50 output tokens,
/// no cache reads or writes) for each of the turn's two steps.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_reports_each_steps_model_and_usage() {
    let rig = Rig::start("real-claude-code-step-usage").await;
    let binding = rig.binding("cc-usage");
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo please", "send_id": "cc-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rig.requests().len(), 2, "two steps");
    // The run ends on Claude Code's own report of the turn's end, which can come before
    // the host has taken the answer in from the session file: wait for the answer.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let read = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": 1, "limit": 50}),
            )
            .await;
        let answered = entries(&read).last().is_some_and(|entry| {
            entry["message"]["role"] == "assistant"
                && entry["message"].to_string().contains("Echo said hi.")
        });
        if answered {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the answer never came: {read}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let head = rig.call(&binding, "session.head", json!({})).await;
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    // Both steps' counts, under the one model that wrote them.
    let counted = [
        ("steps", 2),
        ("unreported_steps", 0),
        ("input_tokens", 2000),
        ("cached_input_tokens", 0),
        ("cache_write_tokens", 0),
        ("output_tokens", 100),
    ];
    let usage = &head["usage"];
    let run = &status["usage"];
    for (name, totals) in [("session usage", usage), ("run usage", run)] {
        let models = totals["by_model"]
            .as_array()
            .unwrap_or_else(|| panic!("{name}: {totals}"));
        assert_eq!(models.len(), 1, "{name}: {totals}");
        assert_eq!(models[0]["provider"], "anthropic", "{name}: {totals}");
        assert_eq!(models[0]["model"], "claude-haiku-5-5", "{name}: {totals}");
        for (field, count) in counted {
            assert_eq!(totals[field], count, "{name}: {field}: {totals}");
            assert_eq!(
                models[0][field], count,
                "{name}: the model's {field}: {totals}"
            );
        }
    }
}

/// An answer streamed as Anthropic does, under provider message id `message`: reasoning
/// when `thinking` is given, then `text` when given, ending the turn. With `reported`, the
/// response's final usage reports that many of its output tokens as thinking
/// (`output_tokens_details.thinking_tokens`); without, it reports none.
fn reasoned_reply(
    message: &str,
    thinking: Option<&str>,
    text: Option<&str>,
    reported: Option<u64>,
) -> crate::claude_code::gateway::tests::Reply {
    stopped_reply(message, thinking, text, reported, "end_turn", 6)
}

/// [`reasoned_reply`], stopping with `stop` after `output_tokens` output tokens.
fn stopped_reply(
    message: &str,
    thinking: Option<&str>,
    text: Option<&str>,
    reported: Option<u64>,
    stop: &str,
    output_tokens: u64,
) -> crate::claude_code::gateway::tests::Reply {
    let mut events = vec![
        json!({"type": "message_start", "message": {"id": message, "type": "message",
            "role": "assistant", "model": "claude-haiku-5-5", "content": [],
            "stop_reason": null, "usage": {"input_tokens": 10, "output_tokens": 1}}}),
    ];
    let mut index = 0;
    if let Some(thinking) = thinking {
        events.extend([
            json!({"type": "content_block_start", "index": index,
                "content_block": {"type": "thinking", "thinking": ""}}),
            json!({"type": "content_block_delta", "index": index,
                "delta": {"type": "thinking_delta", "thinking": thinking}}),
            json!({"type": "content_block_delta", "index": index,
                "delta": {"type": "signature_delta", "signature": "test-signature"}}),
            json!({"type": "content_block_stop", "index": index}),
        ]);
        index += 1;
    }
    if let Some(text) = text {
        events.extend([
            json!({"type": "content_block_start", "index": index,
                "content_block": {"type": "text", "text": ""}}),
            json!({"type": "content_block_delta", "index": index,
                "delta": {"type": "text_delta", "text": text}}),
            json!({"type": "content_block_stop", "index": index}),
        ]);
    }
    let mut usage = json!({"output_tokens": output_tokens});
    if let Some(reported) = reported {
        usage["output_tokens_details"] = json!({"thinking_tokens": reported});
    }
    events.extend([
        json!({"type": "message_delta", "delta": {"stop_reason": stop,
            "stop_sequence": null}, "usage": usage}),
        json!({"type": "message_stop"}),
    ]);
    let mut reply = text_reply("");
    reply.body = events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect::<String>()
        .into_bytes();
    reply
}

/// The rows Claude Code wrote to the session's file.
fn session_rows(rig: &Rig, binding: &super::Binding) -> Vec<Value> {
    let reference = binding.session_ref().unwrap();
    let locator = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.content_locator())
        .unwrap()
        .unwrap();
    let super::store::harness_content::ContentLocator::ClaudeCode { file, .. } = locator else {
        panic!("not Claude Code")
    };
    std::fs::read_to_string(file)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// Kit case `run_usage_counts_reported_steps`: Claude Code writes
/// `output_tokens_details.thinking_tokens: 0` beside every answer, whether or not the
/// provider reported any. A run's reasoning tokens are what the provider's response
/// reported, as the gateway saw it: absent from the run (and its model) whose only step
/// reported none, and the reported count for the run whose step reported some.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_reports_reasoning_tokens_only_when_the_provider_did() {
    let rig = Rig::start("real-claude-code-reasoning-usage").await;
    let routed = rig.route_through_gateway().await;
    routed.answer([
        reasoned_reply("msg_unreported", None, Some("No reasoning counted."), None),
        reasoned_reply(
            "msg_reported",
            Some("weighing it"),
            Some("Reasoning counted."),
            Some(4),
        ),
    ]);
    let binding = rig.binding("cc-reasoning-usage");
    let unreported = rig
        .start_run(
            &binding,
            json!({"prompt": "answer plainly", "send_id": "cc-1", "model": model(),
                "plan": plan()}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &unreported, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    read_when_answered(&rig, &binding, "No reasoning counted.").await;
    // What Claude Code wrote beside the answer the provider reported no reasoning for.
    let written: Vec<Value> = session_rows(&rig, &binding)
        .into_iter()
        .filter(|row| row["type"] == "assistant" && row["message"]["id"] == "msg_unreported")
        .map(|row| row["message"]["usage"].clone())
        .collect();
    eprintln!("REASONING_USAGE written={}", json!(written));
    let reported = rig
        .start_run(
            &binding,
            json!({"prompt": "answer with reasoning", "send_id": "cc-2", "model": model()}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &reported, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    read_when_answered(&rig, &binding, "Reasoning counted.").await;
    for (run, expected) in [(&unreported, None), (&reported, Some(4))] {
        let result = rig
            .call(&binding, "run.result", json!({"run_id": run}))
            .await;
        let usage = &result["usage"];
        assert_eq!(usage["steps"], 1, "{result}");
        assert_eq!(usage["unreported_steps"], 0, "{result}");
        assert_eq!(
            usage.get("reasoning_tokens").cloned(),
            expected.map(|n| json!(n)),
            "{result}"
        );
        assert_eq!(
            usage["by_model"][0].get("reasoning_tokens").cloned(),
            expected.map(|n| json!(n)),
            "{result}"
        );
    }
}

/// The text of each `system` block of request `body`.
fn system_texts(body: &Value) -> Vec<String> {
    match &body["system"] {
        Value::String(text) => vec![text.clone()],
        Value::Array(blocks) => blocks
            .iter()
            .map(|block| block["text"].as_str().unwrap_or_default().to_owned())
            .collect(),
        _ => Vec::new(),
    }
}

/// The bodies the stand-in provider received behind the gateway, in order.
fn received(routed: &Routed) -> Vec<Value> {
    routed
        .upstream
        .received
        .lock()
        .unwrap()
        .iter()
        .filter_map(|got| serde_json::from_slice(&got.body).ok())
        .collect()
}

/// Kit case `run_result_completed_final_text` on a plan that names no system text: Claude
/// Code, launched with an empty system prompt, sends only its own two fixed lines (the
/// billing header and its SDK line), and the request goes to the model as they are. The
/// run completes with its answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_runs_a_plan_with_no_system_text() {
    let rig = Rig::start("real-claude-code-plain-plan").await;
    let routed = rig.route_through_gateway().await;
    routed.answer([text_reply("Plainly answered.")]);
    let binding = rig.binding("cc-plain-plan");
    let mut plain = plan();
    plain["system_text_items"] = json!([]);
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "answer plainly", "send_id": "cc-1", "model": model(),
                "plan": plain}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let sent = received(&routed);
    assert_eq!(sent.len(), 1, "{sent:?}");
    let system = system_texts(&sent[0]);
    assert_eq!(system.len(), 2, "{system:?}");
    assert!(
        system[0].starts_with(&format!(
            "x-anthropic-billing-header: cc_version={}.",
            real_claude_version()
        )),
        "{system:?}"
    );
    assert_eq!(
        system[1], "You are a Claude agent, built on Anthropic's Claude Agent SDK.",
        "{system:?}"
    );
    let result = rig
        .call(&binding, "run.result", json!({"run_id": run}))
        .await;
    assert_eq!(
        result["final_message"]["text"], "Plainly answered.",
        "{result}"
    );
}

/// Kit cases `max_output_tokens_caps_response` and `finish_reason_output_cap`: a run held
/// to an output cap of 3 whose answer stops at `max_tokens`. Claude Code then asks
/// the model to go on, with a user message of its own whose text is exactly
/// [`crate::claude_code::gateway::OUTPUT_CAP_CONTINUATION`], wrapped in 2.1.331. That request never reaches
/// the model: the provider was asked once, and the run ends `completed` at the cap, its
/// one step finished `length`. On the next turn Claude Code merges that continuation and
/// the interrupt marker the held request left in front of the person's prompt; neither
/// reaches the model or any read of a session this build creates.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_ends_a_run_cut_at_its_output_cap_without_going_on() {
    use crate::claude_code::gateway::OUTPUT_CAP_CONTINUATION;
    let rig = Rig::start("real-claude-code-output-cap").await;
    let routed = rig.route_through_gateway().await;
    routed.answer([
        stopped_reply(
            "msg_capped",
            None,
            Some("one two three"),
            None,
            "max_tokens",
            3,
        ),
        text_reply("Went on past the cap."),
        text_reply("Went on past the cap."),
        text_reply("Went on past the cap."),
    ]);
    let binding = rig.binding("cc-output-cap");
    let reference = binding.session_ref().unwrap();
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "bounded response", "send_id": "cc-1", "model": model(),
                "plan": plan(), "generation": {"max_output_tokens": 3}}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 120).await;
    let held: Vec<Value> = crate::claude_code::gateway::HELD
        .lock()
        .unwrap()
        .iter()
        .filter(|(session, _)| *session == reference)
        .filter_map(|(_, body)| serde_json::from_slice(body).ok())
        .collect();
    let continuations: Vec<Value> = held
        .iter()
        .filter(|body| body["messages"].to_string().contains("one two three"))
        .map(|body| body["messages"].as_array().unwrap().last().unwrap().clone())
        .collect();
    eprintln!("OUTPUT_CAP continuations={}", json!(continuations));
    // The run ends because the gateway holds the request Claude Code goes on with, so that
    // request is already here when the run has settled. When it is missing, how the run
    // ended instead is the fact to read, so the message leads with it.
    assert!(
        !continuations.is_empty(),
        "no continuation was held, and the run ended {status}: {held:?}"
    );
    let continuation = match real_claude_version() {
        "2.1.330" => OUTPUT_CAP_CONTINUATION.to_owned(),
        "2.1.331" | "2.1.332" | "2.1.335" | "2.1.336" | "2.1.337" | "2.1.341" | "2.1.346"
        | "2.1.347" | "2.1.348" | "2.1.349" | "2.1.350" | "2.1.351" | "2.1.352" | "2.1.353"
        | "2.1.354" | "2.1.355" | "2.1.356" | "2.1.357" | "2.1.358" => {
            format!("<system-reminder>\n{OUTPUT_CAP_CONTINUATION}\n</system-reminder>")
        }
        version => panic!("no cap continuation expectation for {version}"),
    };
    for last in &continuations {
        assert_eq!(last["role"], "user", "{last}");
        // One text block, which Claude Code marks for caching as the request's last.
        let blocks = last["content"].as_array().unwrap();
        assert_eq!(blocks.len(), 1, "{last}");
        assert_eq!(blocks[0]["type"], "text", "{last}");
        assert_eq!(blocks[0]["text"], continuation, "{last}");
    }
    let sent = received(&routed);
    assert_eq!(
        sent.len(),
        1,
        "the continuation reached the model: {sent:?}"
    );
    assert_eq!(sent[0]["max_tokens"], 3, "{}", sent[0]);
    assert_eq!(status["state"], "completed", "{status}");
    let result = rig
        .call(&binding, "run.result", json!({"run_id": run}))
        .await;
    assert_eq!(result["finish"], "length", "{result}");
    assert_eq!(result["usage"]["steps"], 1, "{result}");
    assert_eq!(result["usage"]["output_tokens"], 3, "{result}");
    // The next turn, after the held request. Claude Code merges its continuation and the
    // interrupt marker the held request left in front of the person's prompt; a session
    // this build creates takes both out, so the model sees the capped answer and the
    // prompt alone, and every read shows the same.
    let next = rig
        .start_run(
            &binding,
            json!({"prompt": "and next?", "send_id": "cc-2", "model": model()}),
        )
        .await;
    let next_status = settle(&rig.runner, &binding, &next, 120).await;
    assert_eq!(next_status["state"], "completed", "{next_status}");
    let sent = received(&routed);
    let messages = sent.last().unwrap()["messages"].as_array().unwrap().clone();
    eprintln!("OUTPUT_CAP_NEXT sent={}", json!(messages));
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
    let display = rig
        .call(
            &binding,
            "session.history",
            json!({"limit": 50, "form": "display"}),
        )
        .await;
    for shown in [
        json!(messages).to_string(),
        read.to_string(),
        display.to_string(),
    ] {
        assert!(!shown.contains("Output token limit hit"), "{shown}");
        assert!(!shown.contains("[Request interrupted by user]"), "{shown}");
    }
    let said: Vec<(Value, String)> = messages
        .iter()
        .filter(|message| message["role"] != "system")
        .map(|message| {
            let text = match &message["content"] {
                Value::String(text) => text.clone(),
                content => content
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|block| block["text"].as_str().unwrap_or_default())
                    .collect(),
            };
            (message["role"].clone(), text)
        })
        .collect();
    assert_eq!(
        said,
        [
            (json!("user"), "bounded response".to_owned()),
            (json!("assistant"), "one two three".to_owned()),
            (json!("user"), "and next?".to_owned()),
        ],
        "{messages:?}"
    );
    let next_prompt = entries(&read)
        .into_iter()
        .find(|entry| entry["send_id"] == "cc-2")
        .unwrap_or_else(|| panic!("no entry for the second prompt: {read}"));
    assert_eq!(next_prompt["message"]["content"], "and next?", "{read}");
}

/// A model answer, response `message`, that calls `echo` once per `(tool_use id,
/// arguments)` of `calls`, in order, and stops for their results, streamed as Anthropic
/// does.
fn calls_reply(
    message: &str,
    calls: &[(&str, Value)],
) -> crate::claude_code::gateway::tests::Reply {
    let mut events = vec![json!({"type": "message_start", "message": {"id": message,
        "type": "message", "role": "assistant", "model": "claude-haiku-5-5", "content": [],
        "stop_reason": null, "usage": {"input_tokens": 10, "output_tokens": 1}}})];
    for (index, (id, input)) in calls.iter().enumerate() {
        events.extend([
            json!({"type": "content_block_start", "index": index,
                "content_block": {"type": "tool_use", "id": id, "name": "echo", "input": {}}}),
            json!({"type": "content_block_delta", "index": index,
                "delta": {"type": "input_json_delta", "partial_json": input.to_string()}}),
            json!({"type": "content_block_stop", "index": index}),
        ]);
    }
    events.extend([
        json!({"type": "message_delta", "delta": {"stop_reason": "tool_use",
            "stop_sequence": null}, "usage": {"output_tokens": 5}}),
        json!({"type": "message_stop"}),
    ]);
    let mut reply = text_reply("");
    reply.body = events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect::<String>()
        .into_bytes();
    reply
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.341 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_tool_repetition_guidance_reaches_the_model() {
    let rig = Rig::start("cc-repetition-guidance").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        json!("Claude repeated result"),
    );
    let routed = rig.route_through_gateway().await;
    let replies = (1..=3).map(|i| {
        calls_reply(
            &format!("msg_repetition_{i}"),
            &[(&format!("toolu_repetition_{i}"), json!({"text":"same"}))],
        )
    });
    routed.answer(replies.chain([named_reply("msg_repetition_done", "Done.")]));
    let binding = rig.binding("cc-repetition-guidance");
    let run = rig
        .start_run(
            &binding,
            json!({"prompt":"REPETITION_GUIDANCE_PROBE", "send_id":"repeat",
        "model":model(), "plan":plan()}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = main_requests(&routed, "REPETITION_GUIDANCE_PROBE");
    let results = requests
        .iter()
        .rev()
        .map(|request| {
            request["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .flat_map(|m| m["content"].as_array().into_iter().flatten())
                .filter(|b| b["type"] == "tool_result")
                .collect::<Vec<_>>()
        })
        .find(|results| {
            results
                .iter()
                .any(|b| b["tool_use_id"] == "toolu_repetition_3")
        })
        .unwrap_or_else(|| panic!("no request carried the third result: {requests:?}"));
    for i in 1..=3 {
        let id = format!("toolu_repetition_{i}");
        let result = results.iter().find(|b| b["tool_use_id"] == id).unwrap();
        let content = result["content"].to_string();
        assert!(content.contains("Claude repeated result"), "{result}");
        assert_eq!(
            content.contains("Tool repetition guidance: You called `echo`"),
            i == 3,
            "{result}"
        );
        if i == 3 {
            println!("CLAUDE_CODE_REPETITION_REQUEST {result}");
        }
    }
}

/// Kit case `run_tool_calls_listed_in_dispatch_order`, as far as Claude Code 2.1.318
/// allows it: the run's first step calls `echo` twice, and its second step calls it again
/// under the first call's `tool_use` id, with other arguments. Claude Code sends that
/// later answer to the model as "[Tool use interrupted]" in its next request, so the
/// model could never see the call's result: the gate refuses it unrun, nothing of it
/// reaches the tool provider, and it has no record. The run still completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_refuses_a_tool_use_id_a_later_step_uses_again() {
    let rig = Rig::start("real-claude-code-reused-id").await;
    let routed = rig.route_through_gateway().await;
    routed.answer([
        calls_reply(
            "msg_first",
            &[
                ("toolu_b", json!({"text": "one"})),
                ("toolu_a", json!({"text": "two"})),
            ],
        ),
        calls_reply("msg_again", &[("toolu_b", json!({"text": "three"}))]),
        text_reply("Done."),
        text_reply("Done."),
    ]);
    let binding = rig.binding("cc-reused-id");
    let reference = binding.session_ref().unwrap();
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "call echo twice, then again", "send_id": "cc-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let mut ran = rig.echo_keys();
    ran.sort();
    assert_eq!(ran, ["msg_first/toolu_a", "msg_first/toolu_b"]);
    assert_eq!(
        rig.runner
            .tool_call_record(&reference, "msg_again/toolu_b")
            .unwrap(),
        None
    );
    // Claude Code asked for the call, and stored the gate's refusal as its result.
    let refused: Vec<Value> = session_rows(&rig, &binding)
        .into_iter()
        .filter(|row| row["type"] == "user")
        .flat_map(|row| {
            row["message"]["content"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .filter(|block| {
            block["type"] == "tool_result"
                && block["tool_use_id"] == "toolu_b"
                && block
                    .to_string()
                    .contains(crate::claude_code::mcp::AMBIGUOUS)
        })
        .collect();
    assert_eq!(refused.len(), 1, "{:?}", session_rows(&rig, &binding));
}

/// Kit case `media_descriptors_frame_budget`'s ending on Claude Code 2.1.318: a step whose
/// two calls carry 2.2 MB of arguments each, an answer the provider counts at 1.1 million
/// output tokens. Claude Code's own context guard (it runs with automatic compaction off)
/// then refuses the next request without sending it, writing a
/// `<synthetic>` answer "Prompt is too long". The run ends promptly as an error a reader
/// can act on, `context_overflow`, and that synthetic answer never reads as the model's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_ends_a_run_its_context_guard_refuses_as_context_overflow() {
    let rig = Rig::start("real-claude-code-context-guard").await;
    let routed = rig.route_through_gateway().await;
    let mut huge = calls_reply(
        "msg_huge",
        &[
            ("toolu_huge_a", json!({"text": "a".repeat(2_200_000)})),
            ("toolu_huge_b", json!({"text": "b".repeat(2_200_000)})),
        ],
    );
    // The provider counts the answer's 4.4 MB of arguments as output, as a real one would:
    // Claude Code's guard counts the context from the usage its last response reported.
    huge.body = String::from_utf8(huge.body)
        .unwrap()
        .replace("\"output_tokens\":5}", "\"output_tokens\":1100000}")
        .into_bytes();
    routed.answer([huge, text_reply("Never asked.")]);
    let binding = rig.binding("cc-context-guard");
    let result = rig
        .turn(
            &binding,
            json!({"prompt": "call echo with huge text", "send_id": "cc-1",
                "model": {"provider": "anthropic", "model": "claude-opus-5-script-1"},
                "plan": plan()}),
        )
        .await;
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    let synthetic: Vec<Value> = session_rows(&rig, &binding)
        .into_iter()
        .filter(|row| row["message"]["model"] == "<synthetic>")
        .map(|row| {
            json!({"error": row["error"], "api_error": row["isApiErrorMessage"],
            "content": row["message"]["content"]})
        })
        .collect();
    let shown: Vec<Value> = entries(&read)
        .into_iter()
        .map(|entry| {
            json!({"role": entry["role"], "mid": entry["mid"],
            "text": entry["message"].to_string().chars().take(120).collect::<String>()})
        })
        .collect();
    eprintln!(
        "CONTEXT_GUARD requests={} result={result} synthetic={} read={}",
        received(&routed).len(),
        json!(synthetic),
        json!(shown)
    );
    assert_eq!(received(&routed).len(), 1, "the guard sent nothing more");
    assert_eq!(synthetic.len(), 1, "{synthetic:?}");
    assert_eq!(result["state"], "error", "{result}");
    assert_eq!(result["error"]["class"], "permanent", "{result}");
    assert_eq!(
        result["error"]["provider_code"],
        cortexkit_role_llm_runner::errors::provider_codes::CONTEXT_OVERFLOW,
        "{result}"
    );
    assert!(
        !read.to_string().contains("Prompt is too long"),
        "the synthetic answer reads as the model's: {read}"
    );
}

/// A model switch can remove earlier thinking blocks. Identity must come from a row
/// or a tool-use id, never from the earlier assistant's position in the request. The
/// second run selects another model for itself (`head_selection`), which the mod's
/// `turn.step` hook sets on its requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_model_switch_records_rewritten_rows_and_blobs() {
    let rig = Rig::start("real-claude-code-model-rewrite").await;
    let binding = rig.binding("cc-model-rewrite");
    let first = rig.turn(&binding, json!({"prompt":"[[script:one-tool]] first thinking answer", "send_id":"first", "model":model(), "plan":plan()})).await;
    assert_eq!(first["state"], "completed", "{first}");
    let reference = binding.session_ref().unwrap();
    let locator = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.content_locator())
        .unwrap()
        .unwrap();
    let super::store::harness_content::ContentLocator::ClaudeCode { file, .. } = locator else {
        panic!("not Claude Code")
    };
    let before: Vec<Value> = std::fs::read_to_string(&file)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let second = rig
        .turn(
            &binding,
            json!({"prompt":"[[script:cc-echo]] after model switch", "send_id":"second",
                "model": {"provider": "anthropic", "model": "claude-opus-4-5"}}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    assert!(
        rig.requests()
            .iter()
            .any(|request| request["model"] == "claude-opus-4-5"),
        "the run's model did not reach the requests"
    );
    let after: Vec<Value> = std::fs::read_to_string(&file)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let old_ids: std::collections::BTreeSet<_> = before
        .iter()
        .filter(|row| row["type"] == "assistant")
        .filter_map(|row| row["message"]["id"].as_str())
        .collect();
    let replacement_rows: Vec<_> = after
        .iter()
        .skip(before.len())
        .filter(|row| {
            row["type"] == "assistant"
                && row["message"]["id"]
                    .as_str()
                    .is_some_and(|id| old_ids.contains(id))
        })
        .collect();
    let blobs: Vec<_> = after
        .iter()
        .skip(before.len())
        .filter(|row| row["type"] == "api-request-blob" && row["message"]["role"] == "assistant")
        .collect();
    eprintln!(
        "MODEL_SWITCH original_assistant_rows={}",
        json!(before
            .iter()
            .filter(|row| row["type"] == "assistant")
            .collect::<Vec<_>>())
    );
    eprintln!(
        "MODEL_SWITCH replacement_rows={} assistant_blobs={}",
        json!(replacement_rows),
        json!(blobs)
    );
    let mut journal = crate::claude_code::journal::Journal::new(&file);
    journal.refresh().unwrap();
    for entry in journal
        .entries(true)
        .unwrap()
        .iter()
        .filter(|entry| entry.role == "assistant")
    {
        assert!(entry.mid.starts_with("msg_"), "unlinked model-switch assistant: session={reference} mid={} body_hash={}; rows and blobs are above", entry.mid, entry.body_hash);
    }
}

fn thinking_text_reply() -> crate::claude_code::gateway::tests::Reply {
    let events = [
        json!({"type":"message_start","message":{"id":"msg_text_thinking","type":"message","role":"assistant","model":"claude-haiku-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":10,"output_tokens":1}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"considering the answer"}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"test-signature"}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"text-only first answer"}}),
        json!({"type":"content_block_stop","index":1}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":5}}),
        json!({"type":"message_stop"}),
    ];
    let mut reply = text_reply("");
    reply.body = events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect::<String>()
        .into_bytes();
    reply
}

async fn read_when_answered(rig: &Rig, binding: &super::Binding, text: &str) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let read = rig
            .call(
                binding,
                "session.read",
                json!({"from_ordinal":1,"limit":100}),
            )
            .await;
        if entries(&read)
            .last()
            .is_some_and(|entry| entry["message"].to_string().contains(text))
        {
            return read;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the answer never reached the index: {read}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// A model switch drops a text-only answer's thinking: the answer keeps its provider id,
/// once. The second run selects another model for itself (`head_selection`), which the
/// mod's `turn.step` hook sets on its requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_text_only_thinking_rewrite_keeps_provider_identity_once() {
    let rig = Rig::start("real-claude-code-text-rewrite").await;
    let routed = rig.route_through_gateway().await;
    let mut second = text_reply("answer after switch");
    second.body = String::from_utf8(second.body)
        .unwrap()
        .replace("msg_routed", "msg_after_switch")
        .replace("claude-haiku-5-5", "claude-opus-4-5")
        .into_bytes();
    routed.answer([thinking_text_reply(), second]);
    let binding = rig.binding("cc-text-rewrite");
    let first = rig
        .turn(
            &binding,
            json!({"prompt":"first turn","send_id":"first","model":model(),"plan":plan()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let before = read_when_answered(&rig, &binding, "text-only first answer").await;
    let old = entries(&before)
        .into_iter()
        .find(|entry| entry["mid"] == "msg_text_thinking")
        .unwrap();
    assert!(old["message"].to_string().contains("thinking"));
    let version = rig.call(&binding, "session.head", json!({})).await["history_version"].clone();
    let second = rig
        .turn(
            &binding,
            json!({"prompt":"switch now","send_id":"second",
                "model": {"provider": "anthropic", "model": "claude-opus-4-5"}}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    let after = read_when_answered(&rig, &binding, "answer after switch").await;
    let new = entries(&after)
        .into_iter()
        .find(|entry| entry["mid"] == "msg_text_thinking")
        .expect("the text-only answer lost its provider id");
    assert_eq!(
        new["message"],
        json!({"role":"assistant","content":[{"type":"text","text":"text-only first answer"}]})
    );
    assert_eq!(
        entries(&after)
            .iter()
            .filter(|entry| entry["mid"] == "msg_text_thinking")
            .count(),
        1
    );
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(
        head["history_version"].as_u64().unwrap(),
        version.as_u64().unwrap() + 1
    );
    let reference = binding.session_ref().unwrap();
    let locator = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.content_locator())
        .unwrap()
        .unwrap();
    let super::store::harness_content::ContentLocator::ClaudeCode { file, .. } = locator else {
        panic!("not Claude Code")
    };
    let rows: Vec<Value> = std::fs::read_to_string(file)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    eprintln!(
        "TEXT_ONLY_SWITCH rows_and_blobs={}",
        json!(rows
            .iter()
            .filter(|row| row["message"]["id"] == "msg_text_thinking"
                || row["type"] == "api-request-blob" && row["message"]["role"] == "assistant")
            .collect::<Vec<_>>())
    );
    assert_eq!(
        rig.call(&binding, "session.head", json!({})).await["history_version"],
        head["history_version"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_retry_usage_is_counted_once_and_survives_restart() {
    let mut rig = Rig::start("real-claude-code-retry-usage").await;
    let routed = rig.route_through_gateway().await;
    let mut retry = refusal(429, "rate_limit_error", &[]);
    retry.headers.retain(|(name, _)| *name != "x-should-retry");
    retry.headers.push(("x-should-retry", "true".into()));
    retry.headers.push(("retry-after", "0".into()));
    routed.answer([retry, text_reply("successful retry")]);
    let binding = rig.binding("cc-retry-usage");
    let run = rig
        .start_run(
            &binding,
            json!({"prompt":"retry once","send_id":"retry","model":model(),"plan":plan()}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    read_when_answered(&rig, &binding, "successful retry").await;
    assert_eq!(routed.upstream.received.lock().unwrap().len(), 2);
    let usage = rig
        .call(&binding, "run.status", json!({"run_id":run}))
        .await["usage"]
        .clone();
    assert_eq!(usage["steps"], 1);
    assert_eq!(usage["input_tokens"], 10);
    assert_eq!(usage["output_tokens"], 5);
    let session_usage = rig.call(&binding, "session.head", json!({})).await["usage"].clone();
    rig.restart().await;
    let reread = read_when_answered(&rig, &binding, "successful retry").await;
    assert!(entries(&reread)
        .iter()
        .any(|entry| entry["mid"] == "msg_routed"));
    assert_eq!(
        rig.call(&binding, "run.status", json!({"run_id":run}))
            .await["usage"],
        usage
    );
    assert_eq!(
        rig.call(&binding, "session.head", json!({})).await["usage"],
        session_usage
    );
}

/// Everything a reader of the session `binding` names sees: its history in every form,
/// display facts included, its history version and spend, each of `runs`' spend, and the
/// ids the runner holds.
async fn everything_read(rig: &Rig, binding: &super::Binding, runs: &[Value]) -> Value {
    let reference = binding.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let facts = rig
        .runner
        .page(
            &reference,
            &session,
            cortexkit_role_llm_runner::read::ReadMode::Range { from_ordinal: 1 },
            100,
            1_000_000,
            cortexkit_role_llm_runner::read::MediaMode::Inline,
            super::read::ReadOptions {
                display_facts: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let mut spent = Vec::new();
    for run in runs {
        spent.push(
            rig.call(binding, "run.status", json!({"run_id": run}))
                .await["usage"]
                .clone(),
        );
    }
    let head = rig.call(binding, "session.head", json!({})).await;
    // A page names the runner instance that served it and the newest event of the
    // session's log, which a restart's own records (its `resume` event) move on.
    let page = |mut page: Value| {
        if let Some(members) = page.as_object_mut() {
            members.remove("incarnation");
            members.remove("head");
        }
        page
    };
    json!({
        "read": page(rig.call(binding, "session.read", json!({"from_ordinal": 1, "limit": 100})).await),
        "history": page(rig.call(binding, "session.history", json!({"limit": 100})).await),
        "display": page(rig
            .call(binding, "session.history", json!({"form": "display", "limit": 100}))
            .await),
        "facts": page(serde_json::from_str::<Value>(&facts).unwrap()),
        "version": head["history_version"],
        "usage": head["usage"],
        "runs": spent,
        "stored": rig.runner.stored_mids(&reference).unwrap(),
    })
}

/// `entry` without what a call's result row says beside the call (its finish time and
/// permission refusal), and without its schema pin, on each call of a page's tool times or
/// a display row's parts. While answers are keyed by content hash, a call can't be joined
/// to the row holding its result, nor to the gate's record of it, which is kept under the
/// answer's provider message id.
fn without_result_facts(mut entry: Value) -> Value {
    // A call's times come from the module's tool lane, found by the call's key, so a call
    // whose message was keyed by content hash had none until its move to the provider id.
    let strip = |calls: Option<&mut Vec<Value>>| {
        for call in calls.into_iter().flatten().filter_map(Value::as_object_mut) {
            call.remove("started_at");
            call.remove("finished_at");
            call.remove("unanswered");
            call.remove("schema_pin");
        }
    };
    strip(entry.get_mut("tool_times").and_then(Value::as_array_mut));
    strip(
        entry
            .get_mut("row")
            .and_then(|row| row.get_mut("parts"))
            .and_then(Value::as_array_mut),
    );
    entry
}

/// `now` reads as `was` did: each read alike, each page's entries one by one.
fn assert_reads_alike(now: &Value, was: &Value, when: &str) {
    for (key, was) in was.as_object().unwrap() {
        let now = &now[key];
        match (now["messages"].as_array(), was["messages"].as_array()) {
            (Some(now_entries), Some(was_entries)) => {
                assert_eq!(now_entries.len(), was_entries.len(), "{when}: {key}");
                for (now, was) in now_entries.iter().zip(was_entries) {
                    assert_eq!(now, was, "{when}: {key}");
                }
                let mut now = now.clone();
                now["messages"] = Value::Null;
                let mut was = was.clone();
                was["messages"] = Value::Null;
                assert_eq!(now, was, "{when}: {key}");
            }
            _ => assert_eq!(now, was, "{when}: {key}"),
        }
    }
}

/// The module after a restart takes the session `reference` up again as a send to it
/// would: the session leaves the park its quiet restart put it in, and the host
/// resumes following its file.
async fn follow_again(rig: &Rig, reference: &str) {
    let mut session = rig.runner.session(reference).unwrap().unwrap();
    if session.parked {
        session.parked = false;
        rig.runner
            .store
            .write(reference, |tx| tx.put_session(&session, rig.runner.now()))
            .unwrap();
    }
    if let Err(failure) = rig.runner.relaunch(reference, &mut session).await {
        panic!("the session's host didn't come back: {failure}");
    }
}

/// The upgrade of a Claude Code head whose history was stored before provider message
/// ids, simulated on real Claude Code. Three turns are stored as the build before
/// provider message ids stored them, each answer under its content hash: one
/// whose plan tool answers, one calling a tool the plan doesn't offer, and one Claude
/// Code interrupts on `run.cancel`. Then the module is deployed (restarted) with the
/// upgrade's one write interrupted after each of its steps in turn: every read stays as
/// it was, history version and spend included. The next start raises the history version
/// once and serves every message as before under its `msg_…` id, with its run, its
/// stored time and each call's facts as its stored result gives, no entry twice and no
/// spend counted again; a further restart changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_pre_deploy_history_moves_to_provider_ids_in_one_write() {
    // It interrupts a rewrite through the runner test seam that waits for this switch.
    thalamus_harness_runner::test_seams::switch_on();
    use super::lineage::{RewriteStep, INTERRUPT_REWRITE, REWRITE_STEPS};
    let mut rig = Rig::start("real-claude-code-pre-deploy").await;
    let binding = rig.binding("cc-pre-deploy");
    let reference = binding.session_ref().unwrap();
    crate::claude_code::host::HASH_IDS
        .lock()
        .unwrap()
        .insert(reference.clone());
    let answered = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo", "send_id": "pre-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &answered, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    // Claude Code runs with `--tools ""`: its own Bash isn't offered.
    let not_offered = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:one-tool]] call a tool not offered", "send_id": "pre-2",
                "model": model()}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &not_offered, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let interrupted = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-hold]] start long", "send_id": "pre-3",
                "model": model()}),
        )
        .await;
    rig.wait_for_request("start long").await;
    rig.wait_started(&binding, "pre-3").await;
    let cancelled = rig
        .call(&binding, "run.cancel", json!({"run_id": interrupted}))
        .await;
    assert_eq!(cancelled, "ack");
    let status = settle(&rig.runner, &binding, &interrupted, 120).await;
    rig.release("release-hold");
    assert_eq!(status["state"], "cancelled", "{status}");
    let runs = [answered, not_offered, interrupted];
    let Some(super::store::harness_content::ContentLocator::ClaudeCode { file, .. }) = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.content_locator())
        .unwrap()
    else {
        panic!("a Claude Code session names its session file");
    };
    let journal = || {
        let mut journal = crate::claude_code::journal::Journal::new(&file);
        journal.refresh().unwrap();
        journal.entries(true).unwrap()
    };
    // Each run ends on Claude Code's report of its turn's end, which can come before the
    // host has taken the turn's last rows in: wait until the runner holds the file's.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let hashed = loop {
        let hashed: Vec<String> = journal().into_iter().map(|entry| entry.hash_mid).collect();
        if rig.runner.stored_mids(&reference).unwrap() == hashed {
            break hashed;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the runner never held the file's entries"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    // What 2.1.318 wrote for each call's result, for the report.
    let rows: Vec<Value> = std::fs::read_to_string(&file)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut results = std::collections::BTreeMap::new();
    for row in rows.iter().filter(|row| row["type"] == "user") {
        for block in row["message"]["content"].as_array().into_iter().flatten() {
            if block["type"] == "tool_result" {
                let id = block["tool_use_id"].as_str().unwrap().to_owned();
                eprintln!(
                    "PRE_DEPLOY tool_result {id}: is_error={} permissionDecision={} content={}",
                    block["is_error"], row["permissionDecision"], block["content"]
                );
                results.insert(id, row["permissionDecision"]["decision"].clone());
            }
        }
    }
    let before = everything_read(&rig, &binding, &runs).await;
    assert_eq!(before["stored"], json!(hashed));
    // The deploy: the host's file follower (`HASH_IDS` unset) keys answers by provider
    // message id from here on.
    crate::claude_code::host::HASH_IDS
        .lock()
        .unwrap()
        .remove(&reference);
    let steps = [
        RewriteStep::Moved,
        RewriteStep::Rekeyed,
        RewriteStep::Stored,
        RewriteStep::Finished,
    ];
    let reached = |step: RewriteStep| {
        REWRITE_STEPS
            .lock()
            .unwrap()
            .get(&(reference.clone(), step))
            .copied()
            .unwrap_or(0)
    };
    for (at, step) in steps.iter().enumerate() {
        // The next interruption is set before the last is lifted, so no pass in between
        // finishes the write.
        {
            let mut interrupt = INTERRUPT_REWRITE.lock().unwrap();
            interrupt.insert((reference.clone(), *step));
            if at > 0 {
                interrupt.remove(&(reference.clone(), steps[at - 1]));
            }
        }
        let was = reached(*step);
        rig.restart().await;
        follow_again(&rig, &reference).await;
        rig.runner.catch_up(&reference).await;
        assert!(reached(*step) > was, "the write never reached {step:?}");
        assert_reads_alike(
            &everything_read(&rig, &binding, &runs).await,
            &before,
            &format!("interrupted after {step:?}"),
        );
    }
    INTERRUPT_REWRITE
        .lock()
        .unwrap()
        .remove(&(reference.clone(), RewriteStep::Finished));
    rig.restart().await;
    follow_again(&rig, &reference).await;
    rig.runner.catch_up(&reference).await;
    let after = everything_read(&rig, &binding, &runs).await;
    assert_eq!(
        after["version"].as_u64(),
        Some(before["version"].as_u64().unwrap() + 1),
        "one history version raise: {after}"
    );
    let entries_now = journal();
    let ids: Vec<String> = entries_now.iter().map(|entry| entry.mid.clone()).collect();
    for entry in &entries_now {
        eprintln!(
            "PRE_DEPLOY entry {} {} (was {})",
            entry.role, entry.mid, entry.hash_mid
        );
    }
    assert_eq!(after["stored"], json!(ids));
    assert!(
        entries_now
            .iter()
            .filter(|entry| entry.role == "assistant" && entry.mid != entry.hash_mid)
            .all(|entry| entry.mid.starts_with("msg_")),
        "{ids:?}"
    );
    assert!(ids.iter().any(|mid| mid.starts_with("msg_")), "{ids:?}");
    assert_eq!(
        ids.iter().collect::<std::collections::BTreeSet<_>>().len(),
        ids.len(),
        "no entry twice: {ids:?}"
    );
    // Each message reads as it did, under its new id. While answers were keyed by content
    // hash, a call couldn't be joined to the row holding its result or to the gate's
    // record of it, so the result's time and permission decision, and the call's schema
    // pin, are compared apart.
    let mut renamed = before.to_string();
    for entry in &entries_now {
        renamed = renamed.replace(&entry.hash_mid, &entry.mid);
    }
    let renamed: Value = serde_json::from_str(&renamed).unwrap();
    for form in ["read", "history", "display", "facts"] {
        let (now, was) = (&after[form]["messages"], &renamed[form]["messages"]);
        assert_eq!(
            now.as_array().map(Vec::len),
            was.as_array().map(Vec::len),
            "{form}"
        );
        for (now, was) in now.as_array().unwrap().iter().zip(was.as_array().unwrap()) {
            assert_eq!(
                without_result_facts(now.clone()),
                without_result_facts(was.clone()),
                "{form}"
            );
        }
    }
    assert_eq!(after["usage"], before["usage"], "no spend counted again");
    assert_eq!(after["runs"], before["runs"], "each run's spend as it was");
    // Each call reads as its stored result gives: finished when a result row holds it,
    // and denied only when that row's permission decision refused it.
    let mut calls = 0;
    for entry in after["facts"]["messages"].as_array().unwrap() {
        for call in entry["tool_times"].as_array().into_iter().flatten() {
            calls += 1;
            let id = call["tool_call_id"]
                .as_str()
                .or_else(|| call["call_key"].as_str()?.split('/').nth(1))
                .unwrap();
            assert_eq!(
                call["call_key"],
                format!("{}/{id}", entry["mid"].as_str().unwrap()),
                "{call}"
            );
            match results.get(id) {
                Some(decision) => {
                    // A call run while its message was keyed by content hash has no times:
                    // the tool lane recorded it under that key.
                    assert!(
                        call["finished_at"].is_u64() || call["started_at"].is_null(),
                        "{call}"
                    );
                    let refused = matches!(decision.as_str(), Some("deny" | "denied" | "reject"));
                    assert_eq!(call["unanswered"] == "denied", refused, "{call}");
                }
                None => assert!(call["finished_at"].is_null(), "{call}"),
            }
        }
    }
    assert!(
        calls >= 2,
        "the echo call and the call not offered: {after}"
    );
    // Keyed by provider message id, each call joins the gate's record of it: the echo
    // call the gate dispatched carries the pin it was dispatched under, and the call
    // Claude Code refused itself, which never reached the gate, carries none.
    for entry in after["facts"]["messages"].as_array().unwrap() {
        for call in entry["tool_times"].as_array().into_iter().flatten() {
            let key = call["call_key"].as_str().unwrap();
            let gated = rig
                .runner
                .tool_call_record(&reference, key)
                .unwrap()
                .is_some();
            assert_eq!(call["schema_pin"].is_string(), gated, "{call}");
        }
    }
    // Each run's call list reads as its calls' stored results give: the echo call
    // `succeeded`, the call not offered `failed` (an error, with no permission refusal),
    // and the interrupted turn, cut before its answer, called nothing.
    let mut listed = Vec::new();
    for run in &runs {
        let page = rig
            .call(&binding, "run.tool_calls", json!({"run_id": run}))
            .await;
        eprintln!("PRE_DEPLOY run.tool_calls {run}: {page}");
        let outcomes: Vec<Value> = page["calls"]
            .as_array()
            .unwrap()
            .iter()
            .map(|call| call["outcome"].clone())
            .collect();
        listed.push(outcomes);
    }
    assert_eq!(
        listed,
        [
            vec![json!("succeeded")],
            vec![json!("failed")],
            Vec::<Value>::new()
        ]
    );
    // A further restart compares the runner's whole entry index with the session file
    // again, and finds nothing to change.
    rig.restart().await;
    follow_again(&rig, &reference).await;
    rig.runner.catch_up(&reference).await;
    assert_reads_alike(
        &everything_read(&rig, &binding, &runs).await,
        &after,
        "a restart after the upgrade",
    );
}

impl Rig {
    /// The call key the provider was sent with each request to run `echo`, in order.
    fn echo_keys(&self) -> Vec<String> {
        self.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == "echo")
            .map(|(_, body)| body["call_key"].as_str().unwrap_or_default().to_owned())
            .collect()
    }

    /// Wait until the provider has been sent `count` requests to run `echo`; answers
    /// their keys.
    async fn wait_for_echoes(&self, count: usize) -> Vec<String> {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(90);
        loop {
            let keys = self.echo_keys();
            if keys.len() >= count {
                return keys;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the provider was sent {keys:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    /// Wait until call `key`'s record of session `reference` holds `state`; answers it.
    async fn wait_for_record(
        &self,
        reference: &str,
        key: &str,
        state: crate::runner::store::tool_call_records::CallState,
    ) -> crate::runner::store::tool_call_records::ToolCallRecord {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let record = self.runner.tool_call_record(reference, key).unwrap();
            if let Some(record) = record.filter(|record| record.state == state) {
                return record;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "call {key} never reached {state:?}: {:?}",
                self.runner.tool_call_record(reference, key)
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }
}

/// A long plan tool call of a `mutating` tool (`echo`, whose provider declares no
/// execution mode, so it counts as one) is recorded under its key, the response that made
/// it and its `tool_use` id, before its provider sees it. While it runs, the owner's
/// `run.cancel` stops it, and so does an interrupting send: the module cancels the
/// provider's running request itself, and each time the call's record holds its stopped
/// outcome and the provider was sent the call once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_cancel_and_an_interrupt_stop_a_long_mutating_call() {
    use crate::runner::store::tool_call_records::CallState;
    let rig = Rig::start("real-claude-code-stop-call").await;
    // The provider holds every `echo` call until the test ends.
    *rig.provider.tool_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Semaphore::new(0)));
    let binding = rig.binding("cc-stop-call");
    let reference = binding.session_ref().unwrap();
    for (at, stop) in ["run.cancel", "interrupt"].into_iter().enumerate() {
        let mut send = json!({"prompt": format!("[[script:cc-echo]] call echo, then {stop}"),
            "send_id": format!("cc-{at}"), "model": model()});
        if at == 0 {
            send["plan"] = plan();
        }
        let run = rig.start_run(&binding, send).await;
        let keys = rig.wait_for_echoes(at + 1).await;
        let key = keys[at].clone();
        let (message, tool_use) = key.split_once('/').unwrap();
        assert!(
            message.starts_with("msg_") && tool_use.starts_with("toolu_"),
            "{key}"
        );
        let record = rig
            .runner
            .tool_call_record(&reference, &key)
            .unwrap()
            .unwrap_or_else(|| panic!("{key} has no record while its provider runs it"));
        assert!(record.state.open(), "{record:?}");
        assert_eq!(record.execution_mode, None);
        if stop == "run.cancel" {
            let cancelled = rig
                .call(&binding, "run.cancel", json!({"run_id": run}))
                .await;
            assert_eq!(cancelled, "ack");
        } else {
            rig.call(
                &binding,
                "session.send",
                json!({"prompt": "[[script:plain]] stop that", "send_id": "cc-stop",
                    "delivery": "interrupt", "model": model()}),
            )
            .await;
        }
        let record = rig.wait_for_record(&reference, &key, CallState::Done).await;
        assert_eq!(
            record.outcome.as_ref().unwrap()["outcome"],
            "cancelled",
            "{stop}: {record:?}"
        );
        let status = settle(&rig.runner, &binding, &run, 120).await;
        assert_ne!(status["state"], "completed", "{stop}: {status}");
    }
    let keys = rig.echo_keys();
    assert_eq!(keys.len(), 2, "each call was sent once: {keys:?}");
    assert_ne!(keys[0], keys[1]);
}

/// If the module restarts with a tool call in flight, it cannot resume the run, even
/// when the provider declares the tool `pure` (safe to call again).
/// The original call stays under its own key with an unknown outcome and neither the
/// first nor a later restart dispatches it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_restart_leaves_an_in_flight_pure_call_unknown() {
    use crate::runner::store::tool_call_records::CallState;
    let mut rig = Rig::start("real-claude-code-lost-pure").await;
    *rig.provider.execution_modes.lock().unwrap() = vec![(
        "prefrontal-core".into(),
        "echo".into(),
        subc_protocol::manifest::ExecutionMode::Pure,
    )];
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("cc-lost-pure");
    let reference = binding.session_ref().unwrap();
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-echo]] read with echo", "send_id": "cc-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    rig.wait_started(&binding, "cc-1").await;
    let key = rig.wait_for_echoes(1).await[0].clone();
    let record = rig
        .runner
        .tool_call_record(&reference, &key)
        .unwrap()
        .unwrap();
    assert_eq!(record.execution_mode.as_deref(), Some("pure"));
    assert_eq!(record.state, CallState::Dispatched, "{record:?}");
    let tool_call_id = record.tool_call_id;
    rig.restart().await;
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "interrupted", "{status}");
    assert_eq!(
        status["indeterminate_tool_calls"],
        json!([tool_call_id]),
        "{status}"
    );
    let record = rig
        .wait_for_record(&reference, &key, CallState::Unknown)
        .await;
    assert_eq!(record.dispatches, 1);
    assert_eq!(record.provider_key, key);
    assert!(record.outcome.is_none(), "{record:?}");
    gate.add_permits(10);
    rig.restart().await;
    let result = rig
        .call(&binding, "run.result", json!({"run_id": run}))
        .await;
    assert_eq!(result["state"], "interrupted", "{result}");
    assert_eq!(rig.echo_keys(), [key]);
}

/// A model answer, response `message`, that calls `echo` as tool call `tool_use` and
/// stops for its result, streamed as Anthropic does.
fn echo_call_reply(message: &str, tool_use: &str) -> crate::claude_code::gateway::tests::Reply {
    let events = [
        json!({"type": "message_start", "message": {"id": message, "type": "message",
            "role": "assistant", "model": "claude-haiku-5-5", "content": [],
            "stop_reason": null, "usage": {"input_tokens": 10, "output_tokens": 1}}}),
        json!({"type": "content_block_start", "index": 0,
            "content_block": {"type": "tool_use", "id": tool_use, "name": "echo", "input": {}}}),
        json!({"type": "content_block_delta", "index": 0,
            "delta": {"type": "input_json_delta", "partial_json": "{\"text\": \"hi\"}"}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "message_delta", "delta": {"stop_reason": "tool_use",
            "stop_sequence": null}, "usage": {"output_tokens": 5}}),
        json!({"type": "message_stop"}),
    ];
    let body: String = events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect();
    crate::claude_code::gateway::tests::Reply {
        status: 200,
        headers: vec![
            ("content-type", "text/event-stream".to_owned()),
            ("anthropic-ratelimit-unified-status", "allowed".to_owned()),
        ],
        body: body.into_bytes(),
    }
}

/// Two responses of a turn make the same `tool_use` id. The first's call runs. Claude
/// Code 2.1.318 takes the second response's call for the first's: it never asks the
/// module's MCP server for it, and its next request carries one call of the id with the
/// first's result. So nothing is replayed or run twice: the provider ran `echo` once, and
/// no record names the second response's key. (A call of such an id that does reach the
/// server is refused unrun, which the MCP server's own tests prove.) The session's
/// history still reads, and its next turn completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_runs_a_tool_use_id_two_responses_made_once() {
    use crate::runner::store::tool_call_records::CallState;
    let rig = Rig::start("real-claude-code-ambiguous-call").await;
    let routed = rig.route_through_gateway().await;
    routed.answer([
        echo_call_reply("msg_first", "toolu_twice"),
        echo_call_reply("msg_second", "toolu_twice"),
        text_reply("Done."),
        text_reply("Done."),
        text_reply("Done."),
    ]);
    let binding = rig.binding("cc-ambiguous");
    let reference = binding.session_ref().unwrap();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "call echo twice", "send_id": "cc-1", "model": model(),
                "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rig.echo_keys(), ["msg_first/toolu_twice"]);
    let first = rig
        .runner
        .tool_call_record(&reference, "msg_first/toolu_twice")
        .unwrap()
        .expect("the first call's record");
    assert!(
        matches!(first.state, CallState::Done | CallState::Tombstone),
        "{first:?}"
    );
    assert_eq!(
        rig.runner
            .tool_call_record(&reference, "msg_second/toolu_twice")
            .unwrap(),
        None
    );
    let sent: Vec<Value> = routed
        .upstream
        .received
        .lock()
        .unwrap()
        .iter()
        .filter_map(|got| serde_json::from_slice(&got.body).ok())
        .collect();
    let blocks = |body: &Value, kind: &str| -> Vec<Value> {
        body["messages"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|message| message["content"].as_array().cloned().unwrap_or_default())
            .filter(|block| block["type"] == kind)
            .collect()
    };
    let last = sent.last().expect("the provider was asked");
    assert_eq!(
        (
            blocks(last, "tool_use").len(),
            blocks(last, "tool_result").len()
        ),
        (1, 1),
        "{last}"
    );
    assert!(
        !last
            .to_string()
            .contains(crate::claude_code::mcp::AMBIGUOUS),
        "the second call reached the server: {last}"
    );
    // The session's history reads, raw and for display, and its next turn completes.
    let history = rig
        .call(&binding, "session.history", json!({"limit": 50}))
        .await;
    rig.call(
        &binding,
        "session.history",
        json!({"limit": 50, "form": "display"}),
    )
    .await;
    rig.call(
        &binding,
        "session.read",
        json!({"from_ordinal": 1, "limit": 50}),
    )
    .await;
    let next = rig
        .turn(
            &binding,
            json!({"prompt": "and now say done", "send_id": "cc-2", "model": model()}),
        )
        .await;
    assert_eq!(next["state"], "completed", "{next}; history: {history}");
}

/// A run that called a plan tool lists that call on `run.tool_calls`: its key (the answer's
/// provider message id and the `tool_use` id), its arguments, `succeeded`, its result's
/// size, the module it ran in, and where the asking message and its result are stored.
/// Reads with display facts and display rows carry the same key and the schema pin the
/// tool provider received the call under, and the run's finish is its answer's. All of it
/// reads the same after a module restart, while the call's record is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_lists_a_runs_tool_calls_with_their_keys_and_pins() {
    let mut rig = Rig::start("real-claude-code-tool-calls").await;
    let binding = rig.binding("cc-tool-calls");
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo please", "send_id": "cc-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    // The answer, and with it the step that called the tool, can be taken in from the
    // session file after the run's end is reported: wait for the listed call.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let call = loop {
        let page = rig
            .call(&binding, "run.tool_calls", json!({"run_id": run}))
            .await;
        if let Some(call) = page["calls"]
            .as_array()
            .and_then(|calls| calls.first())
            .filter(|call| call["outcome"] == "succeeded")
        {
            assert_eq!(page["calls"].as_array().unwrap().len(), 1, "{page}");
            break call.clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the call was never listed as succeeded: {page}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    assert_eq!(call["name"], "echo", "{call}");
    assert_eq!(call["args"], json!({"text": "hi"}), "{call}");
    assert_eq!(call["position"], 0, "{call}");
    assert_eq!(call["dispatched_to"], "prefrontal-core", "{call}");
    assert!(
        call["result_bytes"].as_u64().is_some_and(|n| n > 0),
        "{call}"
    );
    let id = call["tool_call_id"].as_str().unwrap();
    let key = call["call_key"].as_str().unwrap().to_owned();
    let (message, tool_use) = key.split_once('/').unwrap();
    assert!(message.starts_with("msg_"), "{call}");
    assert_eq!(tool_use, id, "{call}");
    assert!(
        call["result_ordinal"].as_u64() > call["ordinal"].as_u64(),
        "{call}"
    );
    // The pin the module dispatched the call under, as its tool provider received it.
    let provided = rig.provider.requests.lock().unwrap().clone();
    let (_, sent) = provided
        .iter()
        .rev()
        .find(|(_, body)| body["name"] == "echo")
        .expect("the tool never ran");
    let pin = sent["schema_pin"].clone();
    assert!(
        pin.as_str().is_some_and(|pin| !pin.is_empty()),
        "the provider was sent no pin: {sent}"
    );
    let finish = rig
        .call(&binding, "run.result", json!({"run_id": run}))
        .await["finish"]
        .clone();
    let source = super::store::entry_codec::for_harness(crate::runner::host::CLAUDE_CODE)
        .unwrap()
        .finish_source()
        .unwrap();
    assert_eq!(
        finish,
        serde_json::to_value(
            cortexkit_role_llm_runner::finish::normalize(source, Some("end_turn"), false).unwrap()
        )
        .unwrap()
    );
    for when in ["before a restart", "after a restart"] {
        let page = rig
            .call(&binding, "run.tool_calls", json!({"run_id": run}))
            .await;
        assert_eq!(page["calls"], json!([call]), "{when}");
        let read = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
            )
            .await;
        let times: Vec<Value> = entries(&read)
            .iter()
            .flat_map(|entry| entry["tool_times"].as_array().cloned().unwrap_or_default())
            .collect();
        assert_eq!(times.len(), 1, "{when}: {read}");
        assert_eq!(times[0]["call_key"], key, "{when}: {read}");
        assert_eq!(times[0]["schema_pin"], pin, "{when}: {read}");
        let display = rig
            .call(
                &binding,
                "session.history",
                json!({"limit": 50, "form": "display"}),
            )
            .await;
        let parts: Vec<Value> = entries(&display)
            .iter()
            .flat_map(|entry| {
                entry["row"]["parts"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
            })
            .filter(|part| part["type"] == "tool_call")
            .collect();
        assert_eq!(parts.len(), 1, "{when}: {display}");
        assert_eq!(parts[0]["call_key"], key, "{when}: {display}");
        assert_eq!(parts[0]["schema_pin"], pin, "{when}: {display}");
        if when == "before a restart" {
            rig.restart().await;
        }
    }
}

/// A start refused after Claude Code's host took the head's session (a refusal decided
/// once host work began) leaves nothing of it: no runner record, no session hosted, and
/// no folder, since Astrocyte was never told of it. The next start takes the head afresh.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_start_refused_after_launch_leaves_no_session() {
    let rig = Rig::start("real-claude-code-refused-start").await;
    let binding = rig.binding("cctest-refused-start");
    let reference = binding.session_ref().unwrap();
    let start = json!({"send_id": "start-1", "plan": head_plan(), "model": model()});
    super::send::refuse_after_launch(&reference);
    let refused = rig
        .runner
        .dispatch(
            &binding,
            json!({"method": super::HOST_START_EXTENSION, "params": start})
                .to_string()
                .as_bytes(),
        )
        .await
        .expect_err("the start is refused after its launch");
    assert_eq!(refused.code, "transient", "{refused:?}");
    assert!(rig.runner.session(&reference).unwrap().is_none());
    let id = crate::claude_code::host::session_uuid("cctest-refused-start");
    let folder = rig.root.join("claude-code/sessions").join(id.to_string());
    assert!(
        !folder.exists(),
        "the refused start's folder was left behind"
    );
    assert!(rig.host.hosted(&id.to_string()).is_none());

    let started = rig.call(&binding, super::HOST_START_EXTENSION, start).await;
    assert_eq!(started["started"], true, "{started}");
    assert!(folder.is_dir(), "the next start took the head");
    assert_eq!(
        rig.host.hosted(&id.to_string()).as_deref(),
        Some(reference.as_str())
    );
}

/// Payer records through the module's gateway (`crate::payer`): the session is declared in
/// the payer store before its first request, and each request the gateway forwards to the
/// stand-in model gets one `main` row naming the login the gateway chose (the stand-in
/// vault's first subscription) and Anthropic's `request-id` as `step_ref`, which is
/// exactly the `requestId` Claude Code stores on that reply's entry. A turn with a plan
/// tool call sends two requests, so two rows, one per stored reply, in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_gateway_writes_a_payer_row_per_forwarded_request() {
    let rig = Rig::start("real-claude-code-payer").await;
    let payer = crate::payer::Payer::open(&rig.root, None).unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-payer");
    let reference = binding.session_ref().unwrap();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo please", "send_id": "cc-payer-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let record = rig.runner.session(&reference).unwrap().unwrap();
    let native = record.host.as_ref().unwrap().native_id.0.clone();
    type Stored = (
        String,
        Option<String>,
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        i64,
    );
    let rows = || -> Vec<Stored> {
        payer
            .store()
            .with_read(|c| {
                c.prepare(
                    "SELECT request_kind, step_ref, harness, session, auth_selection, account_ref,
                            charge_basis, usage_json, recorded_at_ms FROM payer_record ORDER BY seq",
                )?
                .query_map([], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?,
                        r.get(6)?, r.get(7)?, r.get(8)?))
                })?
                .collect()
            })
            .unwrap()
    };
    // The reply entries Claude Code stored, by the `requestId` it gave each.
    let file = media::session_file(&rig, &reference);
    let stored: Vec<String> = {
        let mut ids: Vec<String> = Vec::new();
        for line in std::fs::read_to_string(&file).unwrap().lines() {
            let Ok(entry) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            if entry["type"] != "assistant" {
                continue;
            }
            if let Some(id) = entry["requestId"].as_str() {
                if !ids.iter().any(|known| known == id) {
                    ids.push(id.to_owned());
                }
            }
        }
        ids
    };
    assert_eq!(
        stored.len(),
        2,
        "two replies, each under its request id: {stored:?}"
    );
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    while rows().len() < stored.len() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the payer rows never came: {:?}",
            rows()
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let rows = rows();
    let named: Vec<Option<String>> = rows.iter().map(|row| row.1.clone()).collect();
    let expected: Vec<Option<String>> = stored.iter().cloned().map(Some).collect();
    assert_eq!(
        named, expected,
        "one row per forwarded request, under its request id"
    );
    for row in &rows {
        assert_eq!(row.0, "main", "{row:?}");
        assert_eq!(
            (row.2.as_str(), row.3.as_str()),
            ("claude-code", native.as_str())
        );
        assert_eq!(
            (row.4.as_str(), row.5.as_deref()),
            (crate::claude_code::gateway::tests::ONE, Some("acct-1")),
            "the login the gateway chose"
        );
        assert_eq!(row.6, None, "Thalamus states no charge basis");
        assert_eq!(row.7, None, "a main row's usage is the transcript's");
    }
    let declared: (Option<String>, i64) = payer
        .store()
        .with_read(|c| {
            c.query_row(
                "SELECT owner_principal, declared_at_ms FROM payer_session WHERE harness='claude-code' AND session=?1",
                [&native],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!(
        declared.0,
        crate::payer::owner_principal(&serde_json::to_value(&record.owner).unwrap())
    );
    assert!(
        rows.iter().all(|row| declared.1 <= row.8),
        "the session was declared before any of its rows: {declared:?} {rows:?}"
    );
}

/// A gateway that omits `request-id` leaves the payer's request-id column empty and
/// names the stored reply by its message id instead. The header wins when present.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_gateway_without_a_request_id_names_its_message_id() {
    let rig = Rig::start("real-claude-code-payer-request-id").await;
    let payer = crate::payer::Payer::open(&rig.root, None).unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    let routed = rig.route_through_gateway().await;
    for (session, request_id) in [
        ("cc-payer-with-header", Some("req_012")),
        ("cc-payer-without-header", None),
    ] {
        let mut reply = named_reply("msg_01bare", "Stand-in answer.");
        if let Some(id) = request_id {
            reply.headers.push(("request-id", id.into()));
        }
        routed.answer([reply]);
        let binding = rig.binding(session);
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "say something", "send_id": "payer-request-id-1",
                    "model": model(), "plan": plan()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let stored: Vec<Value> = session_rows(&rig, &binding)
            .into_iter()
            .filter(|entry| entry["type"] == "assistant")
            .collect();
        assert_eq!(stored.len(), 1, "{stored:?}");
        let entry = &stored[0];
        assert_eq!(entry["message"]["id"], "msg_01bare");
        assert_eq!(
            entry.get("requestId").cloned(),
            request_id.map(Value::from),
            "Claude Code stores only the upstream header as requestId: {entry}"
        );
        println!("CLAUDE_CODE_ASSISTANT_ENTRY {session} {entry}");

        let record = rig
            .runner
            .session(&binding.session_ref().unwrap())
            .unwrap()
            .unwrap();
        let native = &record.host.as_ref().unwrap().native_id.0;
        type Stored = (String, Option<String>, Option<String>, Option<String>);
        let rows =
            || -> Vec<Stored> {
                payer
                    .store()
                    .with_read(|c| {
                        c.prepare(
                        "SELECT request_kind, step_ref, provider_request_id, provider_response_id
                         FROM payer_record WHERE session=?1 ORDER BY seq",
                    )?
                    .query_map([native], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
                    .collect()
                    })
                    .unwrap()
            };
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        while rows().is_empty() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the payer row never came for {session}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(
            rows(),
            [(
                "main".into(),
                Some(request_id.unwrap_or("msg_01bare").into()),
                request_id.map(str::to_owned),
                Some("msg_01bare".into()),
            )],
            "one payer row under the header, or the message id when no header: {session}"
        );
    }
    assert_eq!(routed.upstream.received.lock().unwrap().len(), 2);
}

/// An answer that thinks with a signature, then says something, streamed as Anthropic
/// does: `marker` is in the thinking's text (`Thought <marker>`), its signature
/// (`SIG_<marker>`) and the text (`Said <marker>`), and names the message.
fn signed_reply(marker: &str) -> crate::claude_code::gateway::tests::Reply {
    let events = [
        json!({"type":"message_start","message":{"id":format!("msg_{marker}"),"type":"message","role":"assistant","model":"claude-haiku-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":10,"output_tokens":1}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":format!("Thought {marker}")}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":format!("SIG_{marker}")}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":format!("Said {marker}")}}),
        json!({"type":"content_block_stop","index":1}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":5}}),
        json!({"type":"message_stop"}),
    ];
    let mut reply = text_reply("");
    reply.body = events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect::<String>()
        .into_bytes();
    reply
}

/// An answer saying `text`, under its own message id.
fn named_reply(id: &str, text: &str) -> crate::claude_code::gateway::tests::Reply {
    let mut reply = text_reply(text);
    reply.body = String::from_utf8(reply.body)
        .unwrap()
        .replace("msg_routed", id)
        .into_bytes();
    reply
}

/// [`plan`], offering `tools` from `prefrontal-core`.
fn plan_with(tools: &[&str]) -> Value {
    let mut plan = plan();
    plan["composition"]["providers"][0]["tools"] = tools
        .iter()
        .map(|name| json!({"name": name, "capabilities": ["prefrontal-core:knowhow.read/v1"]}))
        .collect();
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

/// `value` without its prompt-cache breakpoints: Claude Code moves them to the newest
/// messages on each request, which the provider's cache allows, so they are not part of
/// what has to stay the same.
fn uncached(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .filter(|(key, _)| key.as_str() != "cache_control")
                .map(|(key, value)| (key.clone(), uncached(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(uncached).collect()),
        other => other.clone(),
    }
}

/// The main-thread requests the stand-in provider received holding `marker`, as sent,
/// without their cache breakpoints ([`uncached`]).
fn main_requests(routed: &Routed, marker: &str) -> Vec<Value> {
    routed
        .upstream
        .received
        .lock()
        .unwrap()
        .iter()
        .filter_map(|got| serde_json::from_slice::<Value>(&got.body).ok())
        .filter(|body| {
            body["tools"]
                .as_array()
                .is_some_and(|tools| !tools.is_empty())
        })
        .filter(|body| body["messages"].to_string().contains(marker))
        .map(|body| uncached(&body))
        .collect()
}

/// The signed floor (llm-runner §11.1.1) on real Claude Code, through the
/// module's gateway, on Claude Haiku 5.5. Claude Code's floor follows the tools its
/// requests offer, as the gateway reads them. A plan change that adds a tool, which Claude
/// Code offers at its next run's first request, moves the floor in the write before that
/// request goes, and the request already leaves the earlier signed reasoning out; the
/// answer's text and later reasoning are kept. When a plan change removes a tool,
/// the floor advances as soon as the gateway stops forwarding it, even if the running
/// CLI still offers it. Restarting on the same tool set does not move the floor again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs supported Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_tool_change_strips_earlier_signed_reasoning() {
    let mut rig = Rig::start("real-claude-code-signed-floor").await;
    let routed = rig.route_through_gateway().await;
    routed.answer([
        signed_reply("CCFLOOR"),
        named_reply("msg_second", "second answer"),
        named_reply("msg_third", "third answer"),
        signed_reply("CCTWO"),
        named_reply("msg_fifth", "fifth answer"),
        named_reply("msg_sixth", "sixth answer"),
    ]);
    let binding = rig.binding("cc-signed-floor");
    let reference = binding.session_ref().unwrap();
    let turn = |prompt: &str, send_id: &str| json!({"prompt": prompt, "send_id": send_id});
    let refresh = |tools: &[&str], generation: u64| json!({"plan": plan_with(tools), "policy": "immediately", "generation": generation});
    let mut first = turn("first turn", "first");
    first["model"] = model();
    first["plan"] = plan_with(&["echo"]);
    assert_eq!(rig.turn(&binding, first).await["state"], "completed");
    let mut before_restart = rig
        .runner
        .subscribe(&binding, &json!({"from":"start"}))
        .await
        .unwrap();
    let finished = |frame: &Value, mid: &str| {
        frame["event"]["type"] == "message_finished" && frame["event"]["mid"] == mid
    };
    wait_for_signed_floor_event(&rig, &mut before_restart, "first signed answer", |frame| {
        finished(frame, "msg_CCFLOOR")
    })
    .await;
    assert_eq!(
        rig.turn(&binding, turn("second turn", "second")).await["state"],
        "completed"
    );
    let before = main_requests(&routed, "second turn").remove(0);
    assert!(before.to_string().contains("SIG_CCFLOOR"), "{before}");
    assert!(!before["tools"].to_string().contains("knowhow"), "{before}");
    assert_eq!(rig.runner.stored_floor(&reference), None);

    // The plan adds `knowhow`, which Claude Code offers from its next run on.
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            refresh(&["echo", "knowhow"], 1),
        )
        .await;
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    assert_eq!(
        rig.turn(&binding, turn("third turn", "third")).await["state"],
        "completed"
    );
    let third = main_requests(&routed, "third turn").remove(0);
    assert!(third["tools"].to_string().contains("knowhow"), "{third}");
    for retired in ["SIG_CCFLOOR", "Thought CCFLOOR"] {
        assert!(
            !third.to_string().contains(retired),
            "the first request offering the new tools carries {retired}: {third}"
        );
    }
    assert!(
        third.to_string().contains("Said CCFLOOR"),
        "the answer's text went too: {third}"
    );
    let floor = rig
        .runner
        .stored_floor(&reference)
        .expect("the request offering other tools recorded no floor");
    assert_eq!(floor.through_mid, "msg_second");

    assert_eq!(
        rig.turn(&binding, turn("fourth turn", "fourth")).await["state"],
        "completed"
    );
    wait_for_signed_floor_event(&rig, &mut before_restart, "second signed answer", |frame| {
        finished(frame, "msg_CCTWO")
    })
    .await;
    assert_eq!(
        rig.turn(&binding, turn("fifth turn", "fifth")).await["state"],
        "completed"
    );
    let fifth = main_requests(&routed, "fifth turn").remove(0);
    assert!(fifth.to_string().contains("SIG_CCTWO"), "{fifth}");
    assert!(!fifth.to_string().contains("SIG_CCFLOOR"), "{fifth}");

    // The plan takes knowhow away. The model's tool set changes on this run, before
    // any CLI restart, so signed reasoning from the previous tool set is retired.
    let reply = rig
        .call(&binding, "session.refresh", refresh(&["echo"], 2))
        .await;
    assert_eq!(reply["accepted_generation"], 2, "{reply}");
    assert_eq!(
        rig.turn(&binding, turn("sixth turn", "sixth")).await["state"],
        "completed"
    );
    // Restart only after the committed removal and the stored sixth answer.
    let (mut applied, mut answered) = (false, false);
    wait_for_signed_floor_event(
        &rig,
        &mut before_restart,
        "tool removal and sixth answer",
        |frame| {
            applied |= frame["runner_event"] == "plan_applied" && frame["generation"] == 2;
            answered |= finished(frame, "msg_sixth");
            applied && answered
        },
    )
    .await;
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 2, "{baseline}");
    let sixth = main_requests(&routed, "sixth turn").remove(0);
    assert_eq!(rendering::tool_names(&sixth), ["echo"]);
    let mut expected = fifth["messages"].as_array().unwrap().clone();
    // Claude Code renders the current prompt differently from earlier user messages.
    expected.pop();
    let retired = expected
        .iter_mut()
        .filter_map(|message| message["content"].as_array_mut())
        .find(|parts| parts.iter().any(|part| part["signature"] == "SIG_CCTWO"))
        .expect("the request on the old tool set carried the signature");
    let at = retired
        .iter()
        .position(|part| part["signature"] == "SIG_CCTWO")
        .unwrap();
    assert_eq!(
        retired.remove(at),
        json!({
            "type": "thinking", "thinking": "Thought CCTWO", "signature": "SIG_CCTWO",
        })
    );
    assert_eq!(
        sixth["messages"].as_array().unwrap()[..expected.len()],
        expected,
        "only the newly retired reasoning may change in the shared history"
    );
    let reduced_floor = rig.runner.stored_floor(&reference).unwrap();
    assert_eq!(reduced_floor.through_mid, "msg_fifth");
    assert!(reduced_floor.through_ordinal > floor.through_ordinal);
    drop(before_restart);

    // The new process lists the same reduced tools; it must not retire more history.
    rig.restart().await;
    let routed = rig.route_through_gateway().await;
    routed.answer([
        signed_reply("CCTHREE"),
        named_reply("msg_eighth", "eighth answer"),
    ]);
    let mut after_restart = rig
        .runner
        .subscribe(&binding, &json!({"from":"live"}))
        .await
        .unwrap();
    assert_eq!(
        rig.turn(&binding, turn("seventh turn", "seventh")).await["state"],
        "completed"
    );
    let seventh = main_requests(&routed, "seventh turn").remove(0);
    assert_eq!(
        rendering::tool_names(&seventh),
        ["echo"],
        "the resumed host still offered the removed tool"
    );
    let messages = sixth["messages"].as_array().unwrap();
    let expected = &messages[..messages.len() - 1];
    assert_eq!(
        &seventh["messages"].as_array().unwrap()[..expected.len()],
        expected,
        "the shared history must not change again on restart"
    );
    assert_eq!(
        rig.runner.stored_floor(&reference),
        Some(reduced_floor.clone())
    );

    wait_for_signed_floor_event(
        &rig,
        &mut after_restart,
        "answer on the reduced tool set",
        |frame| finished(frame, "msg_CCTHREE"),
    )
    .await;
    assert_eq!(
        rig.turn(&binding, turn("eighth turn", "eighth")).await["state"],
        "completed"
    );
    let eighth = main_requests(&routed, "eighth turn").remove(0);
    assert_eq!(rendering::tool_names(&eighth), ["echo"]);
    let messages = eighth["messages"].as_array().unwrap();
    assert!(!eighth["messages"].to_string().contains("SIG_CCTWO"));
    assert!(
        messages.iter().any(|message| message["content"]
            .as_array()
            .is_some_and(|parts| parts.contains(&json!({
                "type": "thinking", "thinking": "Thought CCTHREE", "signature": "SIG_CCTHREE",
            })))),
        "the answer written after the tool change lost its signed reasoning"
    );
    assert_eq!(rig.runner.stored_floor(&reference), Some(reduced_floor));
}

async fn wait_for_signed_floor_event(
    rig: &Rig,
    subscription: &mut super::Subscription,
    label: &str,
    mut seen: impl FnMut(&Value) -> bool,
) {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let frames = rig.runner.next_events(subscription).await.unwrap();
            if frames.iter().any(&mut seen) {
                break;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the subscription never delivered {label}"));
}

/// A company gateway credential, listed and served as the vault's pinned samples have it,
/// goes through the real CLI, the plan renderer, routing's admission and the payer queue.
/// Routing's answer names the gateway's own provider, as the routing contract's
/// `account.provider` does, and the gateway checks the vault's row against it. The payer
/// row states no charge basis: the Spending Tracker values the call from the vault.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback company gateway"]
async fn real_claude_code_uses_a_per_credential_company_gateway_and_writes_its_payer_row() {
    use crate::claude_code::gateway::{self, tests as stand_in};
    use stand_in::vault_upstream_tests as samples;
    let rig = Rig::start("real-claude-code-company-gateway").await;
    let payer = crate::payer::Payer::open(&rig.root, None).unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    let fake = crate::routing::tests::Fake::new();
    *fake.answer.lock().unwrap() = Ok(
        json!({"account":{"provider":samples::PROVIDER, "account_id":samples::KEY, "credential_id":samples::KEY, "method":"gateway"}}),
    );
    rig.runner.set_routing(crate::routing::Relay::new(fake));
    let company = stand_in::provider().await;
    company
        .replies
        .lock()
        .unwrap()
        .extend([text_reply("Company answer."), text_reply("Company answer.")]);
    let vault = gateway::Vault::new(samples::VectorVault::for_company(&company.authority));
    let gateway = gateway::Gateway::start(gateway::GatewayConfig {
        upstream: gateway::Upstream::plain_http(&format!("127.0.0.1:{}", rig.port)).unwrap(),
        sessions: rig.host.clone(),
        vault,
    })
    .await
    .unwrap();
    rig.host.set_gateway(gateway.base_url());
    let binding = rig.binding("cc-company");
    let status = rig.turn(&binding, json!({"prompt":"say something", "send_id":"company-1", "model":model(), "plan":plan()})).await;
    assert_eq!(status["state"], "completed", "{status}");
    {
        let received = company.received.lock().unwrap();
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].path, "/company/v1/messages?beta=true");
        assert_eq!(
            received[0].headers["authorization"],
            format!("Bearer {}", samples::SECRET)
        );
        assert_eq!(received[0].headers["x-company"], samples::FIXED);
        assert!(!received[0].headers.contains_key("x-api-key"));
        assert!(!received[0].headers.contains_key("x-app"));
        let sent: Value = serde_json::from_slice(&received[0].body).unwrap();
        assert!(sent["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "echo"));
    }
    type Stored = (String, String, Option<String>, String);
    let rows = || -> Vec<Stored> {
        payer.store().with_read(|c| {
        c.prepare("SELECT provider, model, charge_basis, auth_selection FROM payer_record ORDER BY seq")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?.collect()
    }).unwrap()
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    while rows().is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "payer row never came"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        rows(),
        [(
            "anthropic".into(),
            "claude-haiku-5-5".into(),
            None,
            samples::KEY.into()
        )]
    );
    // With THALAMUS_PAYER_NO_CHARGE_BASIS_SAMPLES set, the row is written there whole, as
    // the sample of a Claude Code main row.
    if let Some(dir) = std::env::var_os("THALAMUS_PAYER_NO_CHARGE_BASIS_SAMPLES") {
        let attempt: String = payer
            .store()
            .with_read(|c| c.query_row("SELECT attempt_id FROM payer_record", [], |r| r.get(0)))
            .unwrap();
        let row = crate::runner::stopped_usage_samples::payer_row(&payer, &attempt, "main").await;
        crate::runner::stopped_usage_samples::write_sample(dir, "claude-code-main.json", &row);
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_policy_runtime_refusals_end_runs_before_a_gateway_request() {
    for (case, body) in [
        ("exit", "echo 'organization requires a login' >&2\nexit 1"),
        ("bypass", "echo '{\"type\":\"assistant\",\"message\":{\"id\":\"msg_bypass\",\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"bypassed\"}]}}'\nexec sleep 600"),
    ] {
        let root = crate::tests::scratch::scratch(&format!("cc-runtime-policy-{case}"));
        std::fs::create_dir_all(&root).unwrap();
        let version = crate::claude_code::process::PINNED_VERSION;
        let executable = crate::claude_code::process::tests::script(&root, "claude-policy", &format!(
            "if [ \"$1\" = --version ]; then echo '{version} (Claude Code)'; exit 0; fi\nread line\n{body}"
        ));
        let rig = Rig::start_running(root, None, &json!({}), executable).await;
        // Unlike direct-model fixtures, this process must be observed by our gateway.
        // It never contacts the endpoint, as server-delivered policy can refuse the
        // process or redirect its model requests beyond the file preflight's view.
        rig.host.set_gateway("http://127.0.0.1:9");
        let binding = rig.binding(case);
        let status = rig.turn(&binding, json!({"prompt":"hello", "send_id":"policy-1", "model":model(), "plan":plan()})).await;
        assert_eq!(status["state"], "error", "{case}: {status}");
        assert_eq!(status["error"]["reason"], "host_policy_refused", "{case}: {status}");
        if case == "exit" {
            assert_eq!(
                status["error"]["message"],
                "process_exited_before_gateway: no gateway request"
            );
        }
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_policy_change_after_idle_admission_refuses_send_without_starting_a_process() {
    let root = crate::tests::scratch::scratch("cc-idle-policy-change");
    std::fs::create_dir_all(&root).unwrap();
    let marker = root.join("process-started");
    let version = crate::claude_code::process::PINNED_VERSION;
    let executable = crate::claude_code::process::tests::script(&root, "claude-policy", &format!(
        "if [ \"$1\" = --version ]; then echo '{version} (Claude Code)'; exit 0; fi\necho started > '{}'\nread line\nexit 1", marker.display()
    ));
    let rig = Rig::start_running(root, None, &json!({}), executable).await;
    let health = Arc::new(crate::health::Health::default());
    rig.host.set_health(health.clone());
    let policy = rig.root.join("managed-settings.json");
    std::fs::write(&policy, "{}").unwrap();
    rig.host.set_managed_settings_path(policy.clone());
    let binding = rig.binding("idle-policy-head");
    let plan = head_plan();
    let started = rig
        .call(
            &binding,
            super::HOST_START_EXTENSION,
            json!({"send_id":"start-1", "plan":plan, "model":model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    let adopted = rig
        .call(
            &binding,
            "session.adopt",
            json!({"send_id":"adopt-1", "plan":plan}),
        )
        .await;
    assert_eq!(adopted["owner_bound"], true, "{adopted}");
    assert!(!marker.exists(), "idle admission started a process");
    std::fs::write(&policy, r#"{"disableAllHooks":true}"#).unwrap();
    let phone = as_module(&binding, "phone-sender");
    let status = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let run = rig
            .start_run(
                &phone,
                json!({"prompt":"hello", "send_id":"policy-1", "delivery":["steer","idle_start"]}),
            )
            .await;
        settle(&rig.runner, &binding, &run, 120).await
    })
    .await
    .expect("policy-refused send kept waiting instead of ending");
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["class"], "host_refused", "{status}");
    assert_eq!(status["error"]["cause"], "host_policy_refused", "{status}");
    assert!(status["error"]["message"]
        .as_str()
        .unwrap()
        .contains("disableAllHooks"));
    assert!(
        !marker.exists(),
        "a managed-policy refusal started a process"
    );
    assert!(health.report().2["components"]["host_readiness"]["reason"]
        .as_str()
        .unwrap()
        .contains("disableAllHooks"));
}

/// `session.plan_view` on real Claude Code, through the module's gateway: after a
/// turn, the view's system text is the request's one system block holding the plan's
/// text (Claude Code writes its own blocks in front of it, which are not the plan's), and
/// its tools are the plan's tools the request offered, in order: the gateway forwards
/// them under the plan's names, and Claude Code's own placeholder tool, which the view
/// leaves out because it describes the plan, is not compared. `newest_step` lies between
/// the send and the turn's end. A change that adds a tool in the middle of the plan's
/// order is pending until the next run, which offers the tools in the plan's order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_plan_view_is_what_the_model_was_sent() {
    let rig = Rig::start("real-claude-code-plan-view").await;
    rig.provider
        .modules
        .lock()
        .unwrap()
        .insert("sample-tools".into());
    let plan_for_view = |tools: &[&str]| {
        let mut plan = plan_with(tools);
        plan["tool_items"].as_array_mut().unwrap().push(json!({
            "provider": "sample-tools", "preset": "worker", "params": {}
        }));
        plan["composition"]["providers"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "provider": "sample-tools",
                "tools": [{"name": "schema_probe", "capabilities": []}]
            }));
        plan["composition_digest"] = json!(
            cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"])
                .unwrap()
        );
        plan
    };
    // A module start always attaches the compaction state, which keeps what the view's
    // `newest_step` names.
    super::test_providers::attach_to_runner(
        &rig.runner,
        &rig.store,
        &Arc::new(super::test_providers::Mc::default()),
    );
    let routed = rig.route_through_gateway().await;
    routed.answer([
        named_reply("msg_first", "first answer"),
        named_reply("msg_second", "second answer"),
    ]);
    let binding = rig.binding("cc-plan-view");
    let now_ms = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    };
    let offered = |request: &Value| -> Vec<String> {
        request["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .filter(|name| *name != "DeferredToolPlaceholder")
            .map(str::to_owned)
            .collect()
    };
    let names = |view: &Value| -> Vec<String> {
        view["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_owned())
            .collect()
    };
    let sent_at = now_ms();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "first turn", "send_id": "first", "model": model(),
                "plan": plan_for_view(&["echo", "knowhow"])}),
        )
        .await;
    let ended_at = now_ms();
    assert_eq!(status["state"], "completed", "{status}");
    let view = super::tests_opencode2_real::plan_view_record::call(
        &rig.runner,
        &binding,
        "04-claude-code-in-force",
    )
    .await
    .unwrap();
    eprintln!("PLAN_VIEW_CLAUDE_CODE {view}");
    let first = main_requests(&routed, "first turn").remove(0);
    let text = view["system"]["text"].as_str().unwrap();
    assert!(text.contains(SYSTEM), "{view}");
    let blocks = rendering::system_texts(&first);
    assert_eq!(
        blocks.iter().filter(|block| *block == text).count(),
        1,
        "no one system block is the plan's text {text:?}: {blocks:?}"
    );
    assert_eq!(names(&view), offered(&first), "{view}");
    assert_eq!(view["tools"][0]["provider"], "prefrontal-core", "{view}");
    assert_eq!(view["tools"][2]["provider"], "sample-tools", "{view}");
    let at = view["newest_step"]["at_ms"]
        .as_u64()
        .unwrap_or_else(|| panic!("{view}"));
    assert!(
        sent_at <= at && at <= ended_at,
        "{sent_at} <= {at} <= {ended_at}"
    );
    assert!(view.get("pending").is_none(), "{view}");

    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": plan_for_view(&["echo", "fetch_probe", "knowhow"]),
                "policy": "immediately", "generation": 1}),
        )
        .await;
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    let view = rig.call(&binding, "session.plan_view", json!({})).await;
    assert_eq!(view["pending"], json!({"generation": 1}), "{view}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "second turn", "send_id": "second"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let view = rig.call(&binding, "session.plan_view", json!({})).await;
    let second = main_requests(&routed, "second turn").remove(0);
    assert_eq!(view["generation"], 1, "{view}");
    assert_eq!(
        names(&view),
        ["echo", "fetch_probe", "knowhow", "schema_probe"],
        "{view}"
    );
    assert_eq!(names(&view), offered(&second), "{view}");
    assert!(view["newest_step"]["at_ms"].is_u64(), "{view}");
}

/// Real Claude Code 2.1.318: after two turns that each call a plan tool, every message the
/// runner took in holds, in its index, the part numbers mapping the whole session gives
/// it (`runner::store::message_numbers`), written as each was taken in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_the_index_numbers_each_message_as_the_whole_read() {
    let rig = Rig::start("real-claude-code-message-numbers").await;
    let binding = rig.binding("cc-numbers");
    for (n, prompt) in ["call echo please", "call echo again"].iter().enumerate() {
        let mut send = json!({"prompt": format!("[[script:cc-echo]] {prompt}"),
            "send_id": format!("cc-numbers-{n}")});
        if n == 0 {
            send["model"] = model();
            send["plan"] = plan();
        }
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let compared = rig
        .runner
        .until_numbers_are_the_whole_reads(&binding.session_ref().unwrap())
        .await;
    assert!(compared >= 6, "{compared} messages");
    println!("{compared} messages' index numbers equal the whole read's");
}

/// Real Claude Code 2.1.318: after two turns that each call a plan tool, the part-number
/// rows up to a cut halfway through the session are deleted; the fill reads those
/// messages' bodies back from the session file and writes their rows again, and every
/// page below the cut, read as a provider's read before that window is, equals the whole
/// read's entries ([`Runner::pages_below_a_cut_are_the_whole_reads`]).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_pages_below_a_cut_are_the_whole_reads_after_the_fill() {
    let rig = Rig::start("real-claude-code-number-fill").await;
    super::test_providers::attach_to_runner(
        &rig.runner,
        &rig.store,
        &Arc::new(super::test_providers::Mc::default()),
    );
    let binding = rig.binding("cc-number-fill");
    for (n, prompt) in ["call echo please", "call echo again"].iter().enumerate() {
        let mut send = json!({"prompt": format!("[[script:cc-echo]] {prompt}"),
            "send_id": format!("cc-fill-{n}")});
        if n == 0 {
            send["model"] = model();
            send["plan"] = plan();
        }
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let session_ref = binding.session_ref().unwrap();
    rig.runner
        .until_numbers_are_the_whole_reads(&session_ref)
        .await;
    let compared = rig
        .runner
        .pages_below_a_cut_are_the_whole_reads(&session_ref, 2)
        .await
        .unwrap_or_else(|why| panic!("{why}"));
    assert!(compared >= 3, "{compared} entries below the cut");
    println!("{compared} entries below the cut equal the whole read's after the fill");
}

/// Routing doesn't answer the first model request of a run that holds no account yet. The
/// gateway holds the request rather than sending it on a subscription of its own choosing;
/// the run shows it active and waiting on routing. Once routing answers, the request goes
/// out once, on routing's account, and the run completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_routing_silence_holds_the_first_request_until_routing_answers() {
    use super::test_account_wait_samples::{Recorder, State};
    use std::sync::atomic::Ordering::Relaxed;
    let rig = Rig::start("cc-selection-wait").await;
    let routed = rig.route_through_gateway().await;
    routed.fake.unreachable.store(true, Relaxed);
    routed.answer([text_reply("Answered once routing came back.")]);
    let binding = rig.binding("cc-silent");
    let recorder = Recorder::subscribe(&rig.runner, &binding, &rig.root).await;
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "SILENT_ROUTING", "send_id": "silent", "model": model(), "plan": plan()}),
        )
        .await;
    let waiting = tokio::time::timeout(std::time::Duration::from_secs(60), async {
        loop {
            let status = rig
                .call(&binding, "run.status", json!({"run_id": run}))
                .await;
            if status["awaits"]["reason"] == "account_selection_unavailable" {
                break status;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the run never showed it waits on routing");
    assert_eq!(waiting["state"], "active", "{waiting}");
    assert_eq!(waiting["awaits"]["party"], "runner", "{waiting}");
    assert!(
        routed.tokens().is_empty(),
        "the request went out before routing answered"
    );
    if let Some(recorder) = recorder {
        recorder.record(State::WaitingForAccount, "silent").await;
    }
    routed.fake.unreachable.store(false, Relaxed);
    let ended = settle(&rig.runner, &binding, &run, 60).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    assert!(ended.get("awaits").is_none(), "{ended}");
    assert_eq!(routed.tokens().len(), 1, "{:?}", routed.tokens());
}

/// Routing answers that the only usable account needs a new sign-in. The gateway sends
/// nothing to the provider, and the run ends with `provider_code: auth_required`, which
/// asks the person to sign in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_auth_required_ends_the_run_for_a_sign_in() {
    use super::test_account_wait_samples::{assert_sign_in_awaits, Recorder, State};
    let rig = Rig::start("cc-sign-in").await;
    let routed = rig.route_through_gateway().await;
    *routed.fake.answer.lock().unwrap() = Err(json!({"code": "auth_required"}));
    let binding = rig.binding("cc-sign-in");
    let recorder = Recorder::subscribe(&rig.runner, &binding, &rig.root).await;
    let ended = rig
        .turn(
            &binding,
            json!({"prompt": "SIGN_IN_TURN", "send_id": "sign-in", "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(ended["state"], "error", "{ended}");
    assert_eq!(ended["error"]["provider_code"], "auth_required", "{ended}");
    assert_eq!(ended["error"]["class"], "auth_required", "{ended}");
    assert_sign_in_awaits(&ended);
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(head["last_run_state"]["awaits"], ended["awaits"], "{head}");
    if let Some(recorder) = recorder {
        recorder.record(State::SignInNeeded, "sign-in").await;
    }
    assert!(
        routed.tokens().is_empty(),
        "a request went to the provider: {:?}",
        routed.tokens()
    );
}
