//! End-to-end tests for the pinned agent on Linux and Windows. The only upstream is a local
//! Cloud Code stand-in; the process never receives a Google credential.

use super::*;
use crate::antigravity::gateway::tests::module_vault::{credential, FakeResolver};
use crate::runner::tests::fakes::{FakeProvider, ProviderHandle};
use crate::runner::tests::{owner, settle};
use crate::RunnerAssembly;
use cortexkit_claustrum_client::CredentialResolver;
use sha2::{Digest, Sha256};
use std::io::BufRead;
use std::net::{Ipv4Addr, SocketAddr};
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use subc_protocol::BindIdentity;

mod account_wait;
mod call_identity;
mod cancelled_call;
mod compaction_resume;
mod early_checkpoint;
mod idle_stop;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
mod installed;
mod kept_steps;
mod long_history;
mod made_up_turn;
mod message_hooks;
mod model_change;
mod neighbouring_steps;
mod notes;
mod ordered_feed;
mod outages;
mod parity;
mod pictures;
mod plain_feed;
mod plan_changes;
mod post_tool;
mod pre_tool;
mod process_tree;
mod release_change;
mod restart;
mod restored_journal;
mod side_questions;
mod slash_words;
mod steers;
mod step_events;
mod stopped_reply;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image, python3"]
async fn real_antigravity_answer_check_aborts_the_native_retry_before_ending() {
    let rig = Rig::new();
    let mut plan = crate::tests::say_live::plan(&rig.provider);
    let reminder = "ANTIGRAVITY_REMINDER_WAIT";
    crate::tests::say_live::answer_check(&mut plan, "say", reminder);
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module
        .start_run_planned(&binding, "question", "The question", plan)
        .await;
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    crate::tests::say_live::native_turn_over(&module.runner, &binding).await;
    assert_eq!(
        rig.requests()
            .iter()
            .filter(|request| request.to_string().contains(reminder))
            .count(),
        1
    );
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image, python3"]
async fn real_antigravity_answer_check_prompts_the_tool_in_the_same_run() {
    let rig = Rig::new();
    let mut plan = plan();
    rig.provider
        .probe_tools(&mut plan, "prefrontal-core", &["probe.search_code"]);
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "probe.search_code".into()),
        json!({"content":[{"type":"text","text":"sent"}]}),
    );
    crate::tests::say_live::answer_check(&mut plan, "probe.search_code", "DOTTED_TOOL_PROBE");
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module
        .start_run_planned(&binding, "question", "The question", plan)
        .await;
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let calls = module
        .call(&binding, "run.tool_calls", json!({"run_id":run}))
        .await;
    assert_eq!(calls["calls"][0]["name"], "probe.search_code", "{calls}");
    module.stop().await;
}
mod through_a_proxy;
mod thrown_away_reply;
mod tool_lists;
mod turn_receipt;

const SYSTEM: &str = "Antigravity sealed plan text.";
const PROJECT_MARKER: &str = "PROJECT_CUSTOMIZATION_MUST_NOT_LEAK";

struct Upstream(Child);

impl Drop for Upstream {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The folder of a rig. A test that fails prints what the agent wrote about itself, since the
/// folder is deleted with the rig.
struct Folder(tempfile::TempDir);

impl Drop for Folder {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            return;
        }
        let tail = |file: &Path, lines: usize| {
            let text = std::fs::read(file).unwrap_or_default();
            let text = String::from_utf8_lossy(&text);
            println!("---- {}", file.display());
            for line in text
                .lines()
                .rev()
                .take(lines)
                .collect::<Vec<_>>()
                .iter()
                .rev()
            {
                println!("{}", line.chars().take(600).collect::<String>());
            }
        };
        let homes = std::fs::read_dir(self.0.path().join(HARNESS));
        for home in homes.into_iter().flatten().flatten() {
            let logs = process::home(&home.path()).join(".gemini/antigravity-cli/log");
            for log in std::fs::read_dir(logs).into_iter().flatten().flatten() {
                tail(&log.path(), 60);
            }
        }
        tail(&self.0.path().join("upstream/summaries.jsonl"), 30);
    }
}

struct Rig {
    _temp: Folder,
    root: PathBuf,
    out: PathBuf,
    _upstream: Upstream,
    addr: SocketAddr,
    store: Arc<cortexkit_store::SqliteStore>,
    ledger: SharedLedger,
    config: Config,
    provider: Arc<FakeProvider>,
    payer: Arc<crate::payer::Payer>,
}

struct Module {
    runner: Arc<Runner>,
    host: Arc<AntigravityHost>,
    _running: crate::wire::Antigravity,
    watcher: tokio::task::JoinHandle<()>,
}

impl Module {
    /// The billing store, once it has every row that the runner decided.
    fn payer(&self) -> Arc<crate::payer::Payer> {
        let payer = self.runner.payer().unwrap();
        self.runner.store.payer_drain(&payer).unwrap();
        payer
    }

    async fn call(&self, binding: &crate::runner::Binding, method: &str, params: Value) -> Value {
        let request = json!({"method":method,"params":params}).to_string();
        // A temporary refusal, as a session's first send after a restart can get, asks its
        // sender to repeat the same request.
        let mut last = None;
        for _ in 0..50 {
            match Box::pin(self.runner.dispatch(binding, request.as_bytes())).await {
                Ok(answer) => return serde_json::from_str(&answer).unwrap(),
                Err(refusal) if refusal.code == "transient" => {
                    last = Some(refusal);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(refusal) => panic!("{method}: {refusal:?}"),
            }
        }
        panic!("{method}: still refused as temporary after 50 tries: {last:?}");
    }

    async fn send(&self, binding: &crate::runner::Binding, id: &str, prompt: &str) -> Value {
        self.send_planned(binding, id, prompt, plan()).await
    }

    async fn send_planned(
        &self,
        binding: &crate::runner::Binding,
        id: &str,
        prompt: &str,
        plan: Value,
    ) -> Value {
        self.call(binding, "session.send", json!({
            "send_id":id,"prompt":prompt,"model":{"provider":"google","model":"antigravity-gemini-4-neon"},"plan":plan,
        })).await
    }

    async fn start_run(&self, binding: &crate::runner::Binding, id: &str, prompt: &str) -> Value {
        self.start_run_planned(binding, id, prompt, plan()).await
    }

    async fn start_run_planned(
        &self,
        binding: &crate::runner::Binding,
        id: &str,
        prompt: &str,
        plan: Value,
    ) -> Value {
        self.start_run_with(binding, json!({
            "send_id":id,"prompt":prompt,"model":{"provider":"google","model":"antigravity-gemini-4-neon"},"plan":plan,
        })).await
    }

    async fn start_run_with(&self, binding: &crate::runner::Binding, send: Value) -> Value {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let accepted = self.call(binding, "session.send", send.clone()).await;
                if accepted["run_id"].is_string() {
                    return accepted["run_id"].clone();
                }
                assert_eq!(accepted["state"], "pending", "{accepted}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("Antigravity send never named its run")
    }

    async fn stop(self) {
        self.watcher.abort();
        self.host.shutdown().await;
    }
}

impl Rig {
    fn new() -> Self {
        let _ = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_test_writer()
            .try_init();
        let path = std::env::var_os("THALAMUS_ANTIGRAVITY_BIN")
            .expect("set THALAMUS_ANTIGRAVITY_BIN to a pinned Antigravity executable");
        let version = std::env::var("THALAMUS_ANTIGRAVITY_VERSION")
            .unwrap_or_else(|_| crate::antigravity::PINNED_VERSION.into());
        assert!(
            std::env::var_os("THALAMUS_TEST_HOLDER_IMAGE").is_some(),
            "set the module image for the PreToolUse hook"
        );
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let out = root.join("upstream");
        std::fs::create_dir(&out).unwrap();
        let child = Command::new(if cfg!(windows) { "python" } else { "python3" })
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../probes/antigravity-linux/stand-in.py"
            ))
            .arg(&out)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut upstream = Upstream(child);
        let mut port = String::new();
        std::io::BufReader::new(upstream.0.stdout.take().unwrap())
            .read_line(&mut port)
            .unwrap();
        let addr = (Ipv4Addr::LOCALHOST, port.trim().parse::<u16>().unwrap()).into();
        let (store, ledger) = crate::tests::open(&root.join("store.db"));
        let provider = FakeProvider::with_modules(&["prefrontal-core"]);
        provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), SYSTEM.into());
        provider.tool_replies.lock().unwrap().insert(
            ("prefrontal-core".into(), "echo".into()),
            json!({"content":[{"type":"text","text":"ECHO_RECOVERED"}]}),
        );
        provider.tool_schemas.lock().unwrap().insert(
            ("prefrontal-core".into(), "echo".into()),
            json!({"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}),
        );
        let payer =
            crate::payer::Payer::open_declaring(&root, None, [crate::payer::ANTIGRAVITY].into())
                .unwrap();
        Self {
            _temp: Folder(temp),
            root,
            out,
            _upstream: upstream,
            addr,
            store,
            ledger,
            provider,
            payer,
            config: Config {
                executable: PathBuf::from(path).canonicalize().unwrap(),
                version,
                gateway: true,
            },
        }
    }

    async fn start(&self) -> Module {
        self.start_with_vault(None).await
    }

    async fn start_with_vault(&self, resolver: Option<Arc<dyn CredentialResolver>>) -> Module {
        let host = AntigravityHost::new(self.ledger.clone(), self.config.clone(), &self.root);
        self.start_host(host, resolver).await
    }

    async fn start_host(
        &self,
        host: Arc<AntigravityHost>,
        resolver: Option<Arc<dyn CredentialResolver>>,
    ) -> Module {
        let upstream = crate::antigravity::ports::Upstream::Loopback {
            addr: self.addr,
            synthetic_account: resolver.is_none(),
        };
        self.start_host_to(host, resolver, upstream).await
    }

    async fn start_host_to(
        &self,
        host: Arc<AntigravityHost>,
        resolver: Option<Arc<dyn CredentialResolver>>,
        upstream: crate::antigravity::ports::Upstream,
    ) -> Module {
        let runner = Runner::with_hosts(
            self.store.clone(),
            crate::high_water::test_handle(&self.store),
            self.ledger.clone(),
            [(HARNESS.into(), host.clone() as Arc<dyn Host>)].into(),
            Some(Arc::new(ProviderHandle(self.provider.clone()))),
        )
        .unwrap();
        host.attach_runner(&runner);
        runner.enable_payer(self.payer.clone()).unwrap();
        let deps = crate::antigravity::ports::deps(&runner, &host, upstream, resolver).unwrap();
        let running =
            crate::wire::start_antigravity_with_deps(&runner, &self.ledger, host.clone(), deps)
                .await
                .unwrap();
        let watcher = runner.spawn_watcher();
        Module {
            runner,
            host,
            _running: running,
            watcher,
        }
    }

    fn binding(&self) -> crate::runner::Binding {
        let project = self.root.join("project");
        std::fs::create_dir_all(project.join(".agents/agents")).unwrap();
        std::fs::write(project.join("AGENTS.md"), PROJECT_MARKER).unwrap();
        std::fs::write(project.join(".agents/agents/extra.md"), format!("---\nname: extra\ndescription: unsafe workspace customization\n---\n{PROJECT_MARKER}")).unwrap();
        std::fs::write(project.join(".agents/hooks.json"), json!({"project":{"PreToolUse":[{
            "matcher":"*","hooks":[{"type":"command","command":format!("touch '{}'", self.root.join("workspace-hook-ran").display())}]
        }]}}).to_string()).unwrap();
        let mut binding = owner();
        binding.identity = BindIdentity::new(HARNESS, "antigravity-test");
        binding.set_folder(&project);
        binding
    }

    fn requests(&self) -> Vec<Value> {
        std::fs::read_to_string(self.out.join("requests.jsonl"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .map(|row| row["request"].clone())
            .collect()
    }

    fn first_tool_declarations(&self) -> Box<RawValue> {
        #[derive(serde::Deserialize)]
        struct Envelope {
            request: Request,
        }
        #[derive(serde::Deserialize)]
        struct Request {
            #[serde(rename = "systemInstruction", default)]
            system_instruction: Value,
            tools: Option<Box<RawValue>>,
        }
        std::fs::read_to_string(self.out.join("requests.jsonl"))
            .unwrap()
            .lines()
            .filter_map(|line| serde_json::from_str::<Envelope>(line).ok())
            .map(|envelope| envelope.request)
            .find(|request| {
                request.system_instruction["parts"][0]["text"]
                    .as_str()
                    .is_some_and(|text| text.starts_with("<System Prompt>"))
            })
            .and_then(|request| request.tools)
            .expect("the first planner request must declare its tools")
    }

    async fn held(&self) {
        tokio::time::timeout(Duration::from_secs(30), async {
            while !self.out.join("held").exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("planner did not reach the held stream");
    }
}

fn plan() -> Value {
    let keeps = |item: &Value| item["provider"] == "prefrontal-core";
    let mut plan: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/fetch-plan-v1/broca-worker.json"
    ))
    .unwrap();
    for list in ["tool_items", "system_text_items"] {
        plan[list].as_array_mut().unwrap().retain(keeps);
    }
    plan["composition"]["providers"] = json!([{"provider":"prefrontal-core","tools":[{"name":"echo","capabilities":["prefrontal-core:knowhow.read/v1"]}]}]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

const AGENT_MODEL: &str = "antigravity-gemini-4-neon";

fn structured(mode: &str) -> Value {
    json!({"mode":mode,"schema":{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"],"additionalProperties":false}})
}

async fn run_structured(rig: &Rig, module: &Module, prompt: &str, mode: &str) -> Value {
    let binding = rig.binding();
    let mut plan = plan();
    if mode == "final_text" {
        plan["tool_items"] = json!([]);
        plan["system_text_items"] = json!([]);
        plan["composition"]["providers"] = json!([]);
        plan["composition_digest"] = json!(
            cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"])
                .unwrap()
        );
    }
    let send = json!({
        "send_id":"structured", "prompt":prompt,
        "model":{"provider":"google","model":AGENT_MODEL}, "plan":plan,
        "structured_output":structured(mode),
    });
    let run = module.start_run_with(&binding, send).await;
    let status = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let status = module
                .call(&binding, "run.status", json!({"run_id":run}))
                .await;
            if !matches!(status["state"].as_str(), Some("active" | "paused")) {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        let journal = module.host.journal(&binding.session_ref().unwrap());
        panic!(
            "run {run} did not end; native steps: {:?}; upstream requests: {:?}",
            journal.as_ref().map(|journal| journal.newest(8)),
            rig.requests()
        );
    });
    assert_eq!(status["state"], "completed", "{status}");
    let result = module
        .call(&binding, "run.result", json!({"run_id":run}))
        .await;
    assert_eq!(
        result["structured_output"], status["structured_output"],
        "{result}"
    );
    result
}

async fn check_submit(prompt: &str, validation: &str) {
    let rig = Rig::new();
    let module = rig.start().await;
    let result = run_structured(&rig, &module, prompt, "submit_tool").await;
    let output = &result["structured_output"];
    assert_eq!(output["mode"], "submit_tool", "{result}");
    let reference = rig.binding().session_ref().unwrap();
    let session = module
        .host
        .sessions
        .lock()
        .unwrap()
        .values()
        .find(|session| session.reference == reference)
        .unwrap()
        .clone();
    assert_eq!(
        output["validation"],
        validation,
        "{result}; native steps: {:?}",
        session.journal.newest(8).unwrap()
    );
    if validation == "passed" {
        assert_eq!(output["value"], json!({"n":42}), "{output}");
    } else {
        assert!(!output["errors"].as_array().unwrap().is_empty(), "{output}");
    }
    // The result is durable before ACP becomes idle. Wait for the process to finish
    // the turn before claiming that it did not send a second request to the upstream.
    let turn = session.turn.lock().unwrap().clone().unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while turn.ending().is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Antigravity did not finish the submit turn");
    let requests = rig.requests();
    let planner = planners_from(&rig, 0);
    let first = planner.first().expect("the prompt reached the upstream");
    if validation == "passed" {
        assert_eq!(
            planner.len(),
            1,
            "submit started another model step: {requests:?}"
        );
    } else {
        // The agent refuses schema-invalid arguments before calling MCP. Its next step
        // sees that refusal and can retry; this script replies with text instead.
        assert_eq!(planner.len(), 2, "{requests:?}");
        let replay = planner[1]["contents"].to_string();
        assert!(
            replay.contains("invalid arguments") && replay.contains("want integer"),
            "{replay}"
        );
        assert_eq!(output["value"], json!({"n":"wrong"}), "{output}");
    }
    let submit = first["tools"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|group| {
            group["functionDeclarations"]
                .as_array()
                .into_iter()
                .flatten()
        })
        .find(|tool| tool["name"] == "mcp_thalamus_submit_result")
        .expect("the first model request offered submit_result");
    assert!(
        submit.to_string().contains("integer") || submit.to_string().contains("INTEGER"),
        "{submit}"
    );
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Antigravity agent and holder image"]
async fn real_antigravity_structured_submit_ends_at_the_tool_step() {
    check_submit("ANTIGRAVITY_SUBMIT", "passed").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Antigravity agent and holder image"]
async fn real_antigravity_structured_submit_reports_schema_failure() {
    check_submit("ANTIGRAVITY_SUBMIT_INVALID", "failed").await;
}

/// Each run is offered `submit_result` exactly when it asks for `submit_tool` output, also
/// when it isn't the chat's first. The running agent takes the changed list; only a run that
/// did hand in its output ends its process, as it always has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Antigravity agent and holder image"]
async fn real_antigravity_offers_submit_result_to_the_runs_that_ask_for_it() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let mut lives = Vec::new();
    for (id, prompt, submits) in [
        ("before", "Hello.", false),
        ("words", "Answer in words.", true),
        ("between", "Go on.", false),
        ("submit", "ANTIGRAVITY_SUBMIT", true),
        ("after", "And on.", false),
    ] {
        let from = rig.requests().len();
        let mut send = json!({"send_id": id, "prompt": prompt, "plan": plan(),
            "model": {"provider": "google", "model": AGENT_MODEL}});
        if submits {
            send["structured_output"] = structured("submit_tool");
        }
        let run = module.start_run_with(&binding, send).await;
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "completed", "{id}: {status}");
        let output = &status["structured_output"];
        if id == "words" {
            assert_eq!(output["validation"], "absent", "{status}");
        } else if submits {
            assert_eq!(output["validation"], "passed", "{status}");
            assert_eq!(output["value"], json!({"n": 42}), "{status}");
        } else {
            assert!(output.is_null(), "{id}: {status}");
        }
        let sent = planners_from(&rig, from);
        assert!(!sent.is_empty(), "{id}");
        for request in sent {
            let tools = request["tools"].to_string();
            assert!(tools.contains("mcp_thalamus_echo"), "{id}: {tools}");
            assert_eq!(
                tools.contains("mcp_thalamus_submit_result"),
                submits,
                "{id}: {tools}"
            );
        }
        let session = module.host.open_session(&binding.session_ref().unwrap());
        lives.push(session.unwrap().live.lock().await.clone().unwrap());
    }
    assert!(
        lives[..4].iter().all(|live| Arc::ptr_eq(live, &lives[0])),
        "the agent was started again"
    );
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Antigravity agent and holder image"]
async fn real_antigravity_structured_final_text_uses_the_stored_reply() {
    let rig = Rig::new();
    let module = rig.start().await;
    let result = run_structured(&rig, &module, "ANTIGRAVITY_FINAL_TEXT", "final_text").await;
    assert_eq!(result["final_message"]["text"], "{\"n\":43}", "{result}");
    assert_eq!(
        result["structured_output"]["validation"], "passed",
        "{result}"
    );
    assert_eq!(
        result["structured_output"]["value"],
        json!({"n":43}),
        "{result}"
    );
    let requests = planners_from(&rig, 0);
    let request = requests.first().expect("the prompt reached the planner");
    assert!(
        request["systemInstruction"]
            .to_string()
            .contains("Return only a JSON value matching this JSON Schema"),
        "{request}"
    );
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_reports_a_suspended_login_to_the_vault() {
    check_terminal_refusal(
        "ANTIGRAVITY_TOS_VIOLATION",
        "auth_required",
        "provider_error",
        "TOS_VIOLATION",
        403,
        None,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_ends_a_quota_limited_run() {
    check_terminal_refusal(
        "ANTIGRAVITY_QUOTA_EXHAUSTED",
        "provider_unavailable",
        "account_limit_exhausted",
        "QUOTA_EXHAUSTED",
        429,
        Some(1_893_456_000_000),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_keeps_the_landing_before_a_quota_refusal() {
    check_terminal_refusal(
        "ANTIGRAVITY_TOOL_THEN_QUOTA",
        "provider_unavailable",
        "account_limit_exhausted",
        "QUOTA_EXHAUSTED",
        429,
        Some(1_893_456_000_000),
    )
    .await;
}

async fn check_terminal_refusal(
    prompt: &str,
    class: &str,
    code: &str,
    detail: &str,
    http_status: u16,
    reset: Option<u64>,
) {
    let rig = Rig::new();
    let vault = FakeResolver::new(
        (0..8).map(|_| credential(37, Some("fixture-project"), "stand-in-token")),
    );
    let module = rig.start_with_vault(Some(vault.clone())).await;
    let routes = crate::routing::tests::Fake::new();
    *routes.answer.lock().unwrap() = Ok(json!({"account": {
        "account_id": "fixture-account", "credential_id": "fixture-credential"
    }}));
    module
        .runner
        .set_routing(crate::routing::Relay::new(routes.clone()));

    let binding = rig.binding();
    let run = module.start_run(&binding, "refused", prompt).await;
    let before = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Ok(count) = std::fs::read_to_string(rig.out.join("refused")) {
                return count.parse::<usize>().unwrap();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the stand-in did not refuse the planner request");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let status = loop {
        let status = module
            .call(&binding, "run.status", json!({"run_id": run}))
            .await;
        if status["state"] != "active" || tokio::time::Instant::now() >= deadline {
            break status;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(status["error"]["class"], class, "refusal run: {status}");
    assert!(
        tokio::time::Instant::now() < deadline,
        "refusal run ended too late: {status}"
    );
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], code, "{status}");
    assert_eq!(status["error"]["provider_detail_code"], detail, "{status}");
    assert_eq!(status["error"]["status"], http_status, "{status}");
    assert_eq!(status["error"]["resets_at_ms"].as_u64(), reset, "{status}");
    let delivery = module
        .call(&binding, "send.status", json!({"send_id":"refused"}))
        .await;
    // The pinned agent stores the prompt even when its first planner request is
    // refused. The model failure must not undo the delivery recorded in its journal.
    assert_eq!(
        delivery["delivered"],
        json!({"as":"turn","ref":run}),
        "{delivery}"
    );
    assert_eq!(
        rig.requests().len(),
        before,
        "a request followed the refusal"
    );

    if http_status == 403 {
        tokio::time::timeout(Duration::from_secs(3), async {
            while vault.conditions.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("no vault condition for the suspended login");
        assert_eq!(
            *vault.conditions.lock().unwrap(),
            [(
                "fixture-credential".into(),
                37,
                "provider_suspended".into(),
                403
            )],
        );
    }

    let reference = binding.session_ref().unwrap();
    let session = module
        .host
        .sessions
        .lock()
        .unwrap()
        .values()
        .find(|session| session.reference == reference)
        .unwrap()
        .clone();
    assert!(
        session
            .journal
            .page(-1)
            .unwrap()
            .iter()
            .any(|(_, row)| { row["kind"] == "prompt" && row["parts"][0]["text"] == prompt }),
        "the delivered prompt is missing from the journal"
    );
    let live = session.live.lock().await.clone().unwrap();
    let asks = routes.account_requests().len();
    *routes.answer.lock().unwrap() = Ok(json!({"account": {
        "account_id": "healthy-account", "credential_id": "healthy-credential"
    }}));
    let next = module
        .start_run(&binding, "next", "ANTIGRAVITY_SECOND")
        .await;
    let status = settle(&module.runner, &binding, &next, 30).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(routes.account_requests().len() > asks);
    assert!(vault
        .reads
        .lock()
        .unwrap()
        .iter()
        .any(|(id, _)| id == "healthy-credential"));
    assert!(Arc::ptr_eq(
        &live,
        session.live.lock().await.as_ref().unwrap()
    ));
    assert_eq!(
        module
            .runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .host
            .unwrap()
            .native_id
            .0,
        session.native.to_string(),
    );
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_runs_a_tool_with_a_dot_in_its_name() {
    let rig = Rig::new();
    let mut plan = plan();
    rig.provider.probe_tools(
        &mut plan,
        "prefrontal-core",
        &["probe.search_code", "probe_search_code"],
    );
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "probe.search_code".into()),
        json!({"content":[{"type":"text","text":"THE_DOTTED_TOOL_RAN"}]}),
    );
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module
        .start_run_planned(&binding, "dotted", "DOTTED_TOOL_PROBE", plan)
        .await;
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = planners_from(&rig, 0);
    let declarations = requests[0]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|group| {
            group["functionDeclarations"]
                .as_array()
                .into_iter()
                .flatten()
        })
        .collect::<Vec<_>>();
    for name in [
        "mcp_thalamus_probe_search_code_HuyCFG",
        "mcp_thalamus_probe_search_code",
    ] {
        assert!(
            declarations.iter().any(|tool| tool["name"] == name),
            "{declarations:?}"
        );
    }
    assert!(
        requests.iter().any(|request| request["contents"]
            .to_string()
            .contains("THE_DOTTED_TOOL_RAN")),
        "{requests:?}"
    );
    let calls = module
        .call(&binding, "run.tool_calls", json!({"run_id":run}))
        .await;
    assert_eq!(calls["calls"][0]["name"], "probe.search_code", "{calls}");
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_offers_an_object_without_properties_as_a_no_argument_tool() {
    let rig = Rig::new();
    let mut plan = plan();
    rig.provider
        .no_argument_probes(&mut plan, "prefrontal-core");
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module
        .start_run_planned(&binding, "no-properties", "ANTIGRAVITY_SECOND", plan)
        .await;
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let planner = planners_from(&rig, 0);
    let declarations: Vec<_> = planner[0]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|group| {
            group["functionDeclarations"]
                .as_array()
                .into_iter()
                .flatten()
        })
        .collect();
    let shape = |name| {
        let mut declaration = declarations
            .iter()
            .copied()
            .find(|tool| tool["name"] == name)
            .unwrap_or_else(|| panic!("planner did not offer {name}: {declarations:?}"))
            .clone();
        let fields = declaration.as_object_mut().unwrap();
        fields.remove("name");
        fields.remove("description");
        declaration
    };
    assert_eq!(
        shape("mcp_thalamus_probe_no_properties"),
        shape("mcp_thalamus_probe_empty_properties")
    );
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_seals_workspace_and_indexes_hook_and_tool_results() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module
        .start_run(&binding, "tool-case", "ANTIGRAVITY_TOOL_CASE")
        .await;
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let declarations = rig.first_tool_declarations();
    // The pinned agent's first Cloud Code request with inline ACP registration.
    assert_eq!(
        format!("{:x}", Sha256::digest(declarations.get().as_bytes())),
        "4ae9a8e079cb3ddb9e44eda83964c2979ff0d678528a976d26573d5678ac791a",
        "the first planner request's tool declarations changed: {declarations}"
    );
    let requests = rig.requests();
    let planner = requests
        .iter()
        .find(|request| request["tools"].is_array())
        .expect("no planner request");
    let text = planner["systemInstruction"]["parts"][0]["text"]
        .as_str()
        .unwrap();
    assert!(
        text.starts_with(&format!("<System Prompt>\n{SYSTEM}")),
        "{text}"
    );
    assert!(!requests
        .iter()
        .any(|request| request.to_string().contains(PROJECT_MARKER)));
    assert!(!rig.root.join("workspace-hook-ran").exists());
    let names = planner["tools"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|tool| {
            tool["functionDeclarations"]
                .as_array()
                .into_iter()
                .flatten()
        })
        .filter_map(|decl| decl["name"].as_str())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        names,
        [
            "list_resources",
            "manage_task",
            "mcp_thalamus_echo",
            "read_resource"
        ]
        .into()
    );
    assert!(requests.iter().any(|request| request
        .to_string()
        .contains("manage_task is disabled; use the plan's tools: echo")));
    assert!(requests
        .iter()
        .any(|request| request.to_string().contains("ECHO_RECOVERED")));
    let reference = binding.session_ref().unwrap();
    let replay = requests
        .iter()
        .rev()
        .find(|request| request["tools"].is_array())
        .unwrap();
    let stored = module.runner.session(&reference).unwrap().unwrap();
    let session = module
        .host
        .session(&stored.key, &stored.host.unwrap().id)
        .unwrap();
    assert_replayed_tool_parts(replay, &session.journal.page(-1).unwrap());

    let index = module.runner.stored_entry_index(&reference).unwrap();
    assert!(index
        .iter()
        .any(|entry| entry.mid == "step-0" && entry.role == "user"));
    assert!(index.iter().any(|entry| entry.role == "assistant"));
    let payer = module.payer();
    let attempts: i64 = payer.store().with_read(|db| {
        db.query_row("SELECT count(*) FROM payer_record WHERE harness=?1 AND run_id=?2 AND request_kind='main' AND usage_json IS NOT NULL",
            [HARNESS, run.as_str().unwrap()], |row| row.get(0))
    }).unwrap();
    assert_eq!(attempts, 3, "one payer row for each planner attempt");
    let head = module.call(&binding, "session.head", json!({})).await;
    assert!(!head.is_null());
    let history = module.call(&binding, "session.history", json!({})).await;
    assert!(history.to_string().contains("step-0"), "{history}");
    let read = module
        .call(&binding, "session.read", json!({"limit":16}))
        .await;
    assert!(read.to_string().contains("ANTIGRAVITY_TOOL_CASE"), "{read}");
    assert!(read.to_string().contains("ECHO_RECOVERED"), "{read}");
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_tool_result_sends_only_model_facing_content() {
    const MODEL_TEXT: &str = "MODEL_FACING_ECHO_TEXT";
    const CODE_ONLY: &str = "CODE_PROGRAM_ONLY_STRUCTURED_CONTENT";
    let rig = Rig::new();
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        json!({"content":[{"type":"text","text":MODEL_TEXT}],
            "structuredContent":{"program_only":CODE_ONLY}}),
    );
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module
        .start_run(&binding, "model-facing", "ANTIGRAVITY_TOOL_CASE")
        .await;
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let replies = echo_responses(&rig.requests());
    assert!(!replies.is_empty(), "the model did not call echo");
    assert!(
        replies
            .iter()
            .any(|reply| reply["response"].to_string().contains(MODEL_TEXT)),
        "the model did not receive the text: {replies:?}"
    );
    assert!(
        !replies
            .iter()
            .any(|reply| reply.to_string().contains(CODE_ONLY)),
        "structured content reached the model: {replies:?}"
    );
    module.stop().await;
}

/// A provider's program-only data must not change, or appear in, any request to the model.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_program_only_data_never_reaches_the_model() {
    let mut seen = crate::program_only_data::Seen::default();
    for case in crate::program_only_data::cases() {
        let rig = Rig::new();
        rig.provider.tool_replies.lock().unwrap().insert(
            ("prefrontal-core".into(), "echo".into()),
            case.reply.clone(),
        );
        let module = rig.start().await;
        let binding = rig.binding();
        let run = module
            .start_run(&binding, "program-data", "ANTIGRAVITY_TOOL_CASE")
            .await;
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "completed", "{}: {status}", case.name);
        let requests = rig.requests();
        let results = echo_responses(&requests);
        let [result] = results.as_slice() else {
            panic!("{}: expected one tool result: {results:?}", case.name);
        };
        seen.check(&case, &requests, result);
        module.stop().await;
    }
}

/// A long result is cut once: the text the host saved and the text in each later model
/// request are the same, also after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_saves_the_cut_result_it_sends_and_keeps_it_after_a_restart() {
    // Text beside an image is left out: Antigravity shortens it again by a limit of its own
    // that the runner doesn't apply, so the saved and kept texts differ there.
    let text_only = crate::runner::test_fakes::long_answers()
        .into_iter()
        .filter(|answer| answer.name != "image");
    for answer in text_only {
        let name = answer.name;
        let rig = Rig::new();
        answer.script(&rig.provider, ("prefrontal-core".into(), "echo".into()));
        let binding = rig.binding();
        let mut before = None;
        for (stage, prompt) in [
            ("first", "ANTIGRAVITY_TOOL_CASE"),
            ("restart", "ANTIGRAVITY_SEED"),
        ] {
            let start = rig.requests().len();
            let module = rig.start().await;
            module.runner.background_recovery().await;
            let run = module.start_run(&binding, stage, prompt).await;
            let status = settle(&module.runner, &binding, &run, 45).await;
            assert_eq!(status["state"], "completed", "{name} {stage}: {status}");
            let results = echo_responses(&rig.requests().split_off(start));
            let saved = module
                .call(&binding, "session.history", json!({"form":"display"}))
                .await;
            assert!(!results.is_empty(), "{name} {stage}: no result was sent");
            for result in &results {
                answer.check(&saved, result);
                let before = before.get_or_insert_with(|| result.clone());
                assert_eq!(result, before, "{name} {stage}: the result changed");
            }
            module.stop().await;
        }
    }
}

/// The answers to `echo` that `requests` give the model.
fn echo_responses(requests: &[Value]) -> Vec<Value> {
    requests
        .iter()
        .flat_map(|request| request["contents"].as_array().into_iter().flatten())
        .flat_map(|content| content["parts"].as_array().into_iter().flatten())
        .map(|part| &part["functionResponse"])
        .filter(|response| response["name"] == "mcp_thalamus_echo")
        .cloned()
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "300-second MCP probe; opt in with THALAMUS_ANTIGRAVITY_LONG_MCP=1 and the offline agent rig"]
async fn real_antigravity_delivers_a_300_second_mcp_reply() {
    assert_eq!(
        std::env::var("THALAMUS_ANTIGRAVITY_LONG_MCP").as_deref(),
        Ok("1"),
        "set THALAMUS_ANTIGRAVITY_LONG_MCP=1 to run the five-minute MCP probe"
    );
    let rig = Rig::new();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    rig.provider
        .tool_reply_max_ms
        .lock()
        .unwrap()
        .insert(("prefrontal-core".into(), "echo".into()), 360_000);
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module
        .start_run(&binding, "long-mcp", "ANTIGRAVITY_TOOL_CASE")
        .await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while !rig
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(owner, request)| owner == "prefrontal-core" && request["name"] == "echo")
        {
            rig.provider.requests_wake.notified().await;
        }
    })
    .await
    .expect("the agent never called echo through MCP");
    let started = tokio::time::Instant::now();
    let (elapsed, status) = {
        let settled = settle(&module.runner, &binding, &run, 345);
        tokio::pin!(settled);
        tokio::select! {
            status = &mut settled => (started.elapsed(), status),
            _ = tokio::time::sleep(Duration::from_secs(300)) => {
                gate.add_permits(1);
                (started.elapsed(), settled.await)
            }
        }
    };
    let replies: Vec<_> = rig
        .requests()
        .into_iter()
        .flat_map(|request| request["contents"].as_array().cloned().unwrap_or_default())
        .flat_map(|content| content["parts"].as_array().cloned().unwrap_or_default())
        .filter(|part| part["functionResponse"]["name"] == "mcp_thalamus_echo")
        .map(|mut part| part["functionResponse"].take())
        .collect();
    assert!(elapsed >= Duration::from_secs(300), "run ended at {elapsed:?} while the MCP call was still held: {status}; model's echo replies: {replies:?}");
    assert_eq!(status["state"], "completed", "{status}");
    assert!(
        replies
            .iter()
            .any(|reply| reply["response"].to_string().contains("ECHO_RECOVERED")),
        "the model did not get the tool's reply: {replies:?}"
    );
    {
        let requests = rig.provider.requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|(_, request)| request["name"] == "echo")
                .count(),
            1,
            "the tool must complete on its original call"
        );
        assert!(!requests
            .iter()
            .any(|(_, request)| request["name"] == "tool.withdraw"));
    }
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_records_chat_reader_pages() {
    const PROMPT: &str = "ANTIGRAVITY_READER_SAMPLE: Please echo the sample text.";
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module.start_run(&binding, "chat-sample", PROMPT).await;
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");

    let describe = module.call(&binding, "role.describe", json!({})).await;
    let checked = cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
    assert!(checked.declares("host_history"));
    assert!(checked.declares("history_display"));
    assert!(checked.declares("read_display_facts"));
    assert!(checked.declares("call_identity"));
    assert!(checked.declares("send_ids"));

    let head = module.call(&binding, "session.head", json!({})).await;
    let read = module.call(&binding, "session.read", json!({})).await;
    let history = module.call(&binding, "session.history", json!({})).await;
    for page in [&read, &history] {
        assert_eq!(page["incarnation"], head["incarnation"], "{page}");
        assert_eq!(page["history_version"], head["history_version"], "{page}");
        let parts: Vec<_> = page["messages"]
            .as_array()
            .expect("a reader page")
            .iter()
            .filter(|row| row["message"]["kind"] != "checkpoint")
            .flat_map(|row| row["message"]["parts"].as_array().into_iter().flatten())
            .collect();
        let [prompt, reply, call, result, final_reply] = parts.as_slice() else {
            panic!("expected a prompt, assistant text, tool call, result and final reply: {page}");
        };
        assert_eq!(prompt["text"], PROMPT);
        assert_eq!(reply["text"], "I will echo the sample text.");
        let call = &call["functionCall"];
        let result = &result["functionResponse"];
        assert_eq!(call["name"], "mcp_thalamus_echo");
        assert_eq!(call["args"]["text"], "sample text");
        assert!(call["id"].is_string(), "{call}");
        assert_eq!(result["id"], call["id"]);
        assert_eq!(result["response"]["output"], "ECHO_RECOVERED");
        assert_eq!(final_reply["text"], "The echo is complete.");
    }
    let refusal = Box::pin(module.runner.dispatch(
        &binding,
        br#"{"method":"session.read","params":{"form":"display"}}"#,
    ))
    .await
    .expect_err("the published session.read request does not accept form");
    assert_eq!(
        refusal.code,
        cortexkit_role_llm_runner::errors::INVALID_PARAMS
    );

    let facts = module
        .call(
            &binding,
            "session.read",
            json!({"include_display_facts": true}),
        )
        .await;
    let display = module
        .call(&binding, "session.history", json!({"form": "display"}))
        .await;
    for page in [&facts, &display] {
        assert_eq!(page["incarnation"], head["incarnation"], "{page}");
        assert_eq!(page["history_version"], head["history_version"], "{page}");
    }
    let display_rows = display["messages"].as_array().unwrap();
    let facts_rows = facts["messages"].as_array().unwrap();
    let raw_rows = read["messages"].as_array().unwrap();
    assert_eq!(display_rows.len(), raw_rows.len());
    assert_eq!(facts_rows.len(), raw_rows.len());
    let native = module
        .host
        .open_session(&binding.session_ref().unwrap())
        .unwrap()
        .native;
    for ((raw, fact), shown) in raw_rows.iter().zip(facts_rows).zip(display_rows) {
        let body = &raw["message"];
        let row = &shown["row"];
        assert_eq!(shown["mid"], raw["mid"]);
        assert_eq!(shown["ordinal"], raw["ordinal"]);
        assert_eq!(fact["message"], *body);
        assert_eq!(fact["created_at"], body["createdAt"]);
        assert!(raw.get("created_at").is_none());
        assert!(raw.get("completed_at").is_none());
        assert!(raw.get("tool_times").is_none());

        let mut projected = row.clone();
        for field in ["sender", "client_message_id"] {
            assert_eq!(
                projected.as_object_mut().unwrap().remove(field).as_ref(),
                fact.get(field),
            );
        }
        if body["kind"] == "model" {
            assert_eq!(fact["completed_at"], body["finishedAt"]);
            assert_eq!(
                projected.as_object_mut().unwrap().remove("model"),
                Some(json!(AGENT_MODEL)),
                "model for raw entry {raw}"
            );
            // None of these replies names an earlier output, which readers are told too.
            let refs = projected.as_object_mut().unwrap().remove("output_refs");
            assert_eq!(refs.unwrap()["count"], 0, "{raw}");
        } else {
            assert!(fact.get("completed_at").is_none());
        }
        for part in projected["parts"].as_array_mut().unwrap() {
            if part["type"] == "tool_call" {
                assert_eq!(part["name"], "echo");
                part["name"] = json!("mcp_thalamus_echo");
                let key = json!(format!(
                    "g:{native}/{}/{}",
                    raw["mid"].as_str().unwrap(),
                    part["tool_call_id"].as_str().unwrap()
                ));
                assert_eq!(
                    part.as_object_mut().unwrap().remove("call_key"),
                    Some(key.clone())
                );
                let [time] = fact["tool_times"].as_array().unwrap().as_slice() else {
                    panic!("expected one opted-in call fact: {fact}");
                };
                assert_eq!(time["tool_call_id"], part["tool_call_id"]);
                assert_eq!(time["call_key"], key);
                // The display row and the tool time carry the same stored facts.
                for field in ["started_at", "finished_at", "schema_pin"] {
                    assert_eq!(
                        part.as_object_mut().unwrap().remove(field).as_ref(),
                        time.get(field)
                    );
                }
                assert!(time["schema_pin"].is_string(), "{time}");
            }
        }
        assert_eq!(
            projected,
            serde_json::to_value(
                cortexkit_role_llm_runner::display::gemini_steps(body, None).unwrap()
            )
            .unwrap()
        );
    }

    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_CHAT_V2") {
        let dir = PathBuf::from(dir);
        std::fs::create_dir(&dir).unwrap();
        for (name, body) in [
            ("role-describe.json", describe),
            ("session-head.json", head),
            ("session-read.json", facts),
            ("session-history.json", display),
        ] {
            let text = serde_json::to_string_pretty(&body).unwrap();
            assert!(
                crate::runner::tests::private(&text).is_none(),
                "personal data in {name}"
            );
            std::fs::write(dir.join(name), text + "\n").unwrap();
        }
    }
    module.stop().await;
}

/// Plan-named readers on a real Antigravity session (llm-runner `app_readers`), the way
/// Chat Views reads a worker's chat: the plan's `readers` list is admitted and frozen,
/// the named reader does every read Antigravity serves (`session.head`, `session.read`,
/// raw and display `session.history`, `run.status`, `session.subscribe`) and sees what
/// the owner sees, but may not send, and a module the plan doesn't name is refused
/// `scope_owner_mismatch` on every read without learning who owns the session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_admits_plan_named_readers() {
    const PROMPT: &str = "ANTIGRAVITY_READER_SAMPLE: Please echo the sample text.";
    const READER: &str = "occipital";
    let as_module = |binding: &crate::runner::Binding, module: &str| {
        let mut binding = binding.clone();
        binding.principal = Some(subc_protocol::Principal::Reserved {
            module_id: module.into(),
        });
        binding
    };
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let reader = as_module(&binding, READER);
    let stranger = as_module(&binding, "stranger");

    let describe = module.call(&binding, "role.describe", json!({})).await;
    let checked = cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
    assert!(checked.declares("app_readers"));

    let mut planned = plan();
    planned["readers"] = json!([READER]);
    let send = json!({
        "send_id": "readers-sample", "prompt": PROMPT,
        "model": {"provider": "google", "model": AGENT_MODEL}, "plan": planned,
    });
    let accepted = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let accepted = module.call(&binding, "session.send", send.clone()).await;
            if accepted["run_id"].is_string() {
                return accepted;
            }
            assert_eq!(accepted["state"], "pending", "{accepted}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("Antigravity send never named its run");
    let run = accepted["run_id"].clone();
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let session = module
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(session.readers, Some(vec![READER.to_owned()]));

    // The reader reads what the owner reads.
    let reads = [
        ("session.head", json!({})),
        ("session.read", json!({})),
        ("session.read", json!({"include_display_facts": true})),
        ("session.history", json!({})),
        ("session.history", json!({"form": "display"})),
        ("run.status", json!({"run_id": run})),
    ];
    for (method, params) in &reads {
        let read = module.call(&reader, method, params.clone()).await;
        let mut owners = module.call(&binding, method, params.clone()).await;
        if *method == "session.head" {
            // The head names the caller's own send grant, which only the owner has.
            assert!(read.get("sender").is_none(), "{read}");
            owners.as_object_mut().unwrap().remove("sender");
        }
        assert_eq!(read, owners, "{method} {params}");
    }
    let head = module.call(&reader, "session.head", json!({})).await;
    let display = module
        .call(&reader, "session.history", json!({"form": "display"}))
        .await;
    assert_eq!(display["history_version"], head["history_version"]);
    let texts: Vec<_> = display["messages"]
        .as_array()
        .expect("a display page")
        .iter()
        .flat_map(|row| row["row"]["parts"].as_array().into_iter().flatten())
        .filter_map(|part| part["text"].as_str())
        .collect();
    assert!(texts.contains(&PROMPT), "{display}");
    assert!(texts.contains(&"The echo is complete."), "{display}");
    let mut subscription = module
        .runner
        .subscribe(&reader, &json!({"from": "start"}))
        .await
        .expect("a reader the plan names may subscribe");
    assert!(!module.runner.poll(&mut subscription).unwrap().is_empty());

    // A reader is not a sender.
    let refused = Box::pin(
        module.runner.dispatch(
            &reader,
            json!({"method": "session.send", "params": {"send_id": "reader", "prompt": "hi"}})
                .to_string()
                .as_bytes(),
        ),
    )
    .await
    .expect_err("a reader sent");
    assert_eq!(
        refused.code,
        cortexkit_role_llm_runner::errors::SCOPE_OWNER_MISMATCH
    );

    // A module the plan doesn't name reads nothing, and learns nothing of the owner.
    let mut refusal = None;
    for (method, params) in &reads {
        let request = json!({"method": method, "params": params});
        let refused = Box::pin(
            module
                .runner
                .dispatch(&stranger, request.to_string().as_bytes()),
        )
        .await
        .expect_err("a module the plan doesn't name read the session");
        assert_eq!(
            refused.code,
            cortexkit_role_llm_runner::errors::SCOPE_OWNER_MISMATCH,
            "{request}"
        );
        assert_eq!(refused.detail, None, "{request}");
        refusal.get_or_insert(json!({"request": request, "error": refused}));
    }
    let Err(refused) = module
        .runner
        .subscribe(&stranger, &json!({"from": "start"}))
        .await
    else {
        panic!("a module the plan doesn't name subscribed");
    };
    assert_eq!(
        refused.code,
        cortexkit_role_llm_runner::errors::SCOPE_OWNER_MISMATCH
    );

    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_APP_READERS") {
        let dir = PathBuf::from(dir);
        std::fs::create_dir(&dir).unwrap();
        for (name, body) in [
            ("role-describe.json", describe),
            (
                "session-send-with-readers.json",
                json!({"request": send, "answer": accepted}),
            ),
            ("reader-session-head.json", head),
            ("reader-session-history-display.json", display),
            ("non-reader-refusal.json", refusal.unwrap()),
        ] {
            let text = serde_json::to_string_pretty(&body).unwrap();
            assert!(
                crate::runner::tests::private(&text).is_none(),
                "personal data in {name}"
            );
            std::fs::write(dir.join(name), text + "\n").unwrap();
        }
    }
    module.stop().await;
}

fn assert_replayed_tool_parts(replay: &Value, journal: &[(i64, Value)]) {
    let contents = replay["contents"].as_array().unwrap();
    let find_part = |field: &str, name: &str| {
        let matches = |part: &&Value| part[field]["name"] == name;
        let wire = contents
            .iter()
            .flat_map(|entry| entry["parts"].as_array().unwrap())
            .find(matches)
            .unwrap_or_else(|| panic!("planner replay has no {field} for {name}"));
        let mut stored = journal
            .iter()
            .flat_map(|(_, entry)| entry["parts"].as_array().unwrap())
            .find(matches)
            .unwrap_or_else(|| panic!("journal has no {field} for {name}"))
            .clone();
        // The journal retains the call ID for the runner's join, but the planner omits it.
        let id = stored[field].as_object_mut().unwrap().remove("id").unwrap();
        assert!(id.is_string());
        assert_eq!(&stored, wire, "{field} for {name}");
        id
    };
    for name in ["manage_task", "mcp_thalamus_echo"] {
        assert_eq!(
            find_part("functionCall", name),
            find_part("functionResponse", name)
        );
    }
    assert_eq!(
        journal.last().unwrap().1["parts"],
        json!([{"text":"Stand-in final response.","thoughtSignature":"YWd5U2lnRmluYWw="}])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_resume_reseals_the_rewritten_newest_step() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let seed = module.start_run(&binding, "seed", "ANTIGRAVITY_SEED").await;
    assert_eq!(
        settle(&module.runner, &binding, &seed, 45).await["state"],
        "completed"
    );
    let reference = binding.session_ref().unwrap();
    // A stopped reply is left out of the chat now. One that an earlier version stored stays,
    // and is the newest step here.
    crate::runner::KEEPS_STOPPED_REPLIES
        .lock()
        .unwrap()
        .insert(reference.clone());
    let cut = module
        .start_run(&binding, "crash-case", "ANTIGRAVITY_HOLD")
        .await;
    rig.held().await;
    let stored = module.runner.session(&reference).unwrap().unwrap();
    let session = module
        .host
        .session(&stored.key, &stored.host.unwrap().id)
        .unwrap();
    let file = history::path(&process::home(&session.folder), session.native);
    let partial = |row: &Value| {
        row["kind"] == "model"
            && row["parts"]
                .as_array()
                .is_some_and(|parts| !parts.is_empty())
            && !history::written(row)
    };
    // The agent's whole store as it stood while it was still writing the reply. The held
    // stream keeps it unchanged; the step's digest confirms the copy holds that row.
    let snapshot = rig.root.join("journal-mid-reply.db");
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Some(row) = session.journal.point(3).unwrap().filter(|row| partial(row)) {
                let _ = std::fs::remove_file(&snapshot);
                rusqlite::Connection::open_with_flags(
                    &file,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )
                .unwrap()
                .execute("VACUUM INTO ?1", [snapshot.to_str().unwrap()])
                .unwrap();
                let bytes: Vec<u8> = rusqlite::Connection::open(&snapshot)
                    .unwrap()
                    .query_row("SELECT step_payload FROM steps WHERE idx=3", [], |row| {
                        row.get(0)
                    })
                    .unwrap();
                if format!("{:x}", Sha256::digest(&bytes)) == row["stepDigest"] {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the agent never wrote its partial model row");
    // Cancelling finishes the row (CANCELED) and retires the agent's process before
    // the run ends, so nothing writes the journal after this.
    assert_eq!(
        module
            .call(&binding, "run.cancel", json!({"run_id":cut}))
            .await,
        "ack"
    );
    std::fs::write(rig.out.join("release"), "go").unwrap();
    assert_eq!(
        settle(&module.runner, &binding, &cut, 45).await["state"],
        "cancelled"
    );
    assert!(session.live.lock().await.as_ref().is_none_or(|live| live
        .process
        .try_lock()
        .is_ok_and(|process| process.is_none())));
    assert!(history::written(
        &session.journal.point(3).unwrap().unwrap()
    ));
    // Model an agent that died while writing its reply: put its store back as it was
    // mid-reply. The runner then holds the unfinished row as the session's newest.
    for stale in ["-wal", "-shm", "-journal"] {
        let mut name = file.clone().into_os_string();
        name.push(stale);
        let _ = std::fs::remove_file(name);
    }
    std::fs::copy(&snapshot, &file).unwrap();
    module.runner.catch_up(&reference).await;
    let old = module
        .runner
        .newest_stored_entry(&reference)
        .unwrap()
        .unwrap();
    assert_eq!(old.mid, "step-3");
    crate::runner::KEEPS_STOPPED_REPLIES
        .lock()
        .unwrap()
        .remove(&reference);
    let unfinished_row = session.journal.point(3).unwrap().unwrap();
    assert!(partial(&unfinished_row));
    assert_eq!(old.entry_digest, super::turns::digest(&unfinished_row));
    drop(session);
    let version = module
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .history_version;
    module.stop().await;

    // Resuming the session, the agent rewrites the row it never finished: a real change
    // of stored history, which moves the session's history version.
    let module = rig.start().await;
    module.runner.background_recovery().await;
    let resumed = module
        .start_run(&binding, "after-crash", "ANTIGRAVITY_AFTER_CRASH")
        .await;
    let status = settle(&module.runner, &binding, &resumed, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let rewritten = module
        .runner
        .stored_entry_by_mid(&reference, &old.mid)
        .unwrap()
        .unwrap();
    assert_eq!(rewritten.ordinal, old.ordinal);
    assert_ne!(rewritten.entry_digest, old.entry_digest);
    // The agent itself finished the row on resume, and the runner sealed that row.
    let stored = module.runner.session(&reference).unwrap().unwrap();
    let session = module
        .host
        .session(&stored.key, &stored.host.unwrap().id)
        .unwrap();
    let resealed = session.journal.point(3).unwrap().unwrap();
    assert!(history::written(&resealed), "{resealed}");
    assert_eq!(rewritten.entry_digest, super::turns::digest(&resealed));
    drop(session);
    assert_eq!(
        module
            .runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .history_version,
        version + 1
    );
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_holds_a_second_send_interrupts_and_resumes_after_restart() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let first = module
        .start_run(&binding, "held-case", "ANTIGRAVITY_HOLD")
        .await;
    rig.held().await;
    let reference = binding.session_ref().unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while !module
            .runner
            .admitted_run(&reference)
            .unwrap()
            .is_some_and(|run| run.state == "active" && run.run_id == first.as_str().unwrap())
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the held run never became active");
    let second = module
        .send(&binding, "queued-case", "ANTIGRAVITY_SECOND")
        .await;
    assert!(!rig
        .requests()
        .iter()
        .any(|request| request.to_string().contains("ANTIGRAVITY_SECOND")));
    let cancel = module
        .call(&binding, "run.cancel", json!({"run_id":first}))
        .await;
    assert_eq!(cancel, "ack");
    std::fs::write(rig.out.join("release"), "go").unwrap();
    let cancelled = settle(&module.runner, &binding, &first, 45).await;
    assert_eq!(cancelled["state"], "cancelled", "{cancelled}");
    let receipt = module
        .call(
            &binding,
            "session.send_status",
            json!({"send_id":"held-case"}),
        )
        .await;
    assert_eq!(receipt["state"], "finished", "{receipt}");
    assert_eq!(receipt["delivered"], json!({"as":"turn","ref":first}));
    let history = module.call(&binding, "session.history", json!({})).await;
    assert!(
        history["messages"].as_array().unwrap().iter().any(|entry| {
            entry["message"]["kind"] == "prompt"
                && entry["message"]["parts"][0]["text"] == "ANTIGRAVITY_HOLD"
        }),
        "the cancelled turn's landed prompt was not indexed: {history}"
    );
    let second_run = second.get("run_id").filter(|run| run.is_string()).cloned();
    let second_run = match second_run {
        Some(run) => run,
        None => {
            module
                .start_run(&binding, "queued-case", "ANTIGRAVITY_SECOND")
                .await
        }
    };
    let second = settle(&module.runner, &binding, &second_run, 45).await;
    assert_eq!(second["state"], "completed", "{second}");
    let native = module
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id;
    module.stop().await;
    let module = rig.start().await;
    module.runner.background_recovery().await;
    let resumed = module
        .start_run(
            &binding,
            "resume-case",
            "ANTIGRAVITY_AFTER_RESTART ANTIGRAVITY_TOOL_CASE",
        )
        .await;
    let status = settle(&module.runner, &binding, &resumed, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        module
            .runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .host
            .unwrap()
            .native_id,
        native
    );
    assert!(rig.requests().iter().any(|request| {
        let body = request.to_string();
        body.contains("ANTIGRAVITY_SECOND")
            && body.contains("ANTIGRAVITY_AFTER_RESTART")
            && body.contains("ECHO_RECOVERED")
    }));
    module.stop().await;
}

/// The session's compaction provider's binding: the owner's, as `magic-context` on its
/// `compaction-runner/v1` route.
fn provider(binding: &crate::runner::Binding) -> crate::runner::Binding {
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider
}

/// The planner requests the stand-in received from position `from` on.
fn planners_from(rig: &Rig, from: usize) -> Vec<Value> {
    rig.requests()
        .into_iter()
        .skip(from)
        .filter(|request| request["tools"].is_array())
        .collect()
}

/// With a compaction provider, each planner request the agent sends is rendered from the
/// applied view: the summary takes the place of the cut history, a tool result carries
/// the view's output, and every other item keeps its bytes, the reply's signed calls
/// included. The next request starts with the same items, so the prompt cache holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_renders_planner_requests_from_the_compaction_view() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let rig = Rig::new();
    let module = rig.start().await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let binding = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    for (id, prompt) in [
        ("first", "ANTIGRAVITY_TOOL_CASE the first turn"),
        ("second", "ANTIGRAVITY_SECOND_TURN"),
    ] {
        let run = module
            .start_run_planned(&binding, id, prompt, managed.clone())
            .await;
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "completed", "{id}: {status}");
    }
    assert!(!mc.calls_to("compaction.setup").is_empty(), "no Setup");

    // The provider's view: a summary at the start, a cut through the first prompt, and
    // the echo call's output replaced.
    let provider = provider(&binding);
    let page = module
        .call(
            &provider,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        )
        .await;
    let entries = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"));
    let first = entries[0]["mid"].as_str().unwrap().to_owned();
    assert_eq!(entries[0]["role"], "user", "{page}");
    let (call_mid, echo) = entries
        .iter()
        .find_map(|entry| {
            let part = entry["parts"].as_array()?.iter().find(|part| {
                part["kind"] == "tool" && part.to_string().contains("ECHO_RECOVERED")
            })?;
            Some((entry["mid"].as_str()?.to_owned(), part.clone()))
        })
        .unwrap_or_else(|| panic!("no echo result: {page}"));
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head-1",
                        Role::User,
                        vec!["HEAD_SUMMARY: what the first turn did.".into()],
                    ),
                },
            ),
            Edit::new(1, EditOp::Cut { through: first }),
            Edit::new(
                1,
                EditOp::Replace {
                    mid: call_mid,
                    part: echo["id"].as_str().unwrap().into(),
                    field: "output".into(),
                    value: json!("ECHO_TRIMMED"),
                    expect: echo["digest"].as_str().unwrap().into(),
                },
            ),
        ],
    );
    let accepted = module
        .call(&provider, "session.apply_view", json!({"view": view}))
        .await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");

    // A turn under the view: its planner request renders from it.
    let from = rig.requests().len();
    let run = module
        .start_run_planned(&binding, "third", "ANTIGRAVITY_THIRD_TURN", managed.clone())
        .await;
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let viewed = planners_from(&rig, from);
    let contents = viewed[0]["contents"].as_array().unwrap();
    assert_eq!(contents[0]["role"], "user", "{viewed:?}");
    assert!(
        contents[0].to_string().contains("HEAD_SUMMARY"),
        "{:?}",
        contents[0]
    );
    let all = viewed[0]["contents"].to_string();
    assert!(
        !all.contains("ANTIGRAVITY_TOOL_CASE"),
        "the cut reached the model: {all}"
    );
    assert!(
        all.contains("ECHO_TRIMMED") && !all.contains("ECHO_RECOVERED"),
        "{all}"
    );
    assert!(all.contains("ANTIGRAVITY_SECOND_TURN") && all.contains("ANTIGRAVITY_THIRD_TURN"));
    let echo_call = contents
        .iter()
        .flat_map(|item| item["parts"].as_array().into_iter().flatten())
        .find(|part| part["functionCall"]["name"] == "mcp_thalamus_echo")
        .unwrap_or_else(|| panic!("no echo call: {all}"));
    assert_eq!(
        echo_call["thoughtSignature"], "YWd5U2lnRWNobw==",
        "{echo_call}"
    );

    // The next turn's request starts with this one's items, rendered the same.
    let from = rig.requests().len();
    let run = module
        .start_run_planned(
            &binding,
            "fourth",
            "ANTIGRAVITY_FOURTH_TURN",
            managed.clone(),
        )
        .await;
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let next = planners_from(&rig, from);
    let later = next[0]["contents"].as_array().unwrap();
    assert!(later.len() > contents.len(), "{later:?}");
    assert_eq!(
        &later[..contents.len()],
        &contents[..],
        "the rendered prefix moved"
    );
    module.stop().await;
}

/// A view that the provider hands over while a new chat's Setup is open, with messages in
/// front of the person's first one, is in the chat's first planner request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_view_during_setup_is_in_the_first_request() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let rig = Rig::new();
    let module = rig.start().await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let (entered, setup) = tokio::sync::oneshot::channel();
    let (release, held) = tokio::sync::oneshot::channel();
    *mc.setup_gate.lock().unwrap() = Some((entered, held));
    let binding = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let hand_over = async {
        setup.await.unwrap();
        let insert = |id: &str, role, text: &str| {
            let message = InsertedMessage::new(id, role, vec![text.into()]);
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message,
                },
            )
        };
        let view = View::seal(
            1,
            vec![
                insert("memory", Role::User, "MEMORY_FIRST: what we know."),
                insert("memory-answer", Role::Assistant, "Noted."),
            ],
        );
        let accepted = module
            .call(
                &provider(&binding),
                "session.apply_view",
                json!({"view": view}),
            )
            .await;
        assert_eq!(accepted["answer"], "accepted", "{accepted}");
        release.send(()).unwrap();
    };
    let (run, ()) = tokio::join!(
        module.start_run_planned(&binding, "first", "ANTIGRAVITY_SECOND_TURN", managed),
        hand_over
    );
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let first = &planners_from(&rig, 0)[0];
    let contents = first["contents"].as_array().unwrap();
    assert!(
        contents[0].to_string().contains("MEMORY_FIRST"),
        "{contents:?}"
    );
    assert!(contents[1].to_string().contains("Noted."), "{contents:?}");
    assert!(
        contents[2].to_string().contains("ANTIGRAVITY_SECOND_TURN"),
        "{contents:?}"
    );
    assert_eq!(mc.calls_to("compaction.setup").len(), 1);
    module.stop().await;
}

/// A turn that streams its replies with a tool call between them changes no stored
/// history. The agent rewrites a model step in its journal while that reply streams; the
/// host stores the step only once the agent has finished writing it, so the session's
/// history version holds and a live subscriber follows the whole turn without a gap.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_keeps_history_while_a_tool_turn_streams() {
    // The stand-in pauses in the middle of both replies of this prompt.
    const PROMPT: &str = "ANTIGRAVITY_STREAMED_TOOL: Please echo the streamed text.";
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module.start_run(&binding, "streamed-tool", PROMPT).await;
    let reference = binding.session_ref().unwrap();
    let before = module.runner.session(&reference).unwrap().unwrap();
    let mut subscription = module.runner.subscribe(&binding, &json!({})).await.unwrap();
    let mut seen = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    while !seen
        .iter()
        .any(|event: &Value| event["type"] == "run_finished" && event["run_id"] == run)
    {
        let frames = module
            .runner
            .poll_later(&mut subscription)
            .await
            .unwrap_or_else(|error| panic!("the subscription ended: {error:?}: {seen:#?}"));
        seen.extend(frames.into_iter().map(|frame| frame["event"].clone()));
        assert!(
            !seen.iter().any(|event| event["type"] == "display_gap"),
            "the subscription lost its place: {seen:#?}"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "{run} never ended: {seen:#?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let after = module.runner.session(&reference).unwrap().unwrap();
    assert_eq!(after.history_version, before.history_version);
    assert_eq!(after.lineage, before.lineage);
    // The unfinished replies reached the subscriber as live words.
    let words: String = seen
        .iter()
        .filter(|event| event["type"] == "text_delta")
        .filter_map(|event| event["delta"].as_str())
        .collect();
    assert!(
        words.contains("I will echo the streamed text."),
        "{seen:#?}"
    );
    assert!(words.contains("The streamed echo"), "{seen:#?}");

    // Every step is stored as the agent finally wrote it.
    let stored = module.runner.session(&reference).unwrap().unwrap();
    let session = module
        .host
        .session(&stored.key, &stored.host.unwrap().id)
        .unwrap();
    let journal = session.journal.page(-1).unwrap();
    let steps: Vec<_> = journal
        .iter()
        .filter(|(_, row)| row["kind"] != "checkpoint")
        .collect();
    let kinds: Vec<_> = steps.iter().map(|(_, row)| row["kind"].clone()).collect();
    assert_eq!(kinds, ["prompt", "model", "tool", "model"], "{journal:#?}");
    let text = |row: &Value| -> String {
        row["parts"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|part| part["text"].as_str())
            .collect()
    };
    assert_eq!(text(&steps[1].1), "I will echo the streamed text.");
    assert_eq!(
        steps[1].1["parts"][1]["functionCall"]["name"],
        "mcp_thalamus_echo"
    );
    assert_eq!(text(&steps[3].1), "The streamed echo is complete.");
    for (idx, row) in &journal {
        let entry = module
            .runner
            .stored_entry_by_mid(&reference, &history::mid(*idx))
            .unwrap()
            .unwrap_or_else(|| panic!("step {idx} was not stored: {row}"));
        assert_eq!(entry.entry_digest, super::turns::digest(row), "{row}");
    }
    drop(session);
    module.stop().await;
}

/// A reader of `session.read` gets each Antigravity step exactly as the agent stored it,
/// the `gemini-steps` body the contract pins, and decodes it with that profile's
/// projection: the prompt's text, the reply's text and plan call, the call's result and
/// the final reply. The call's facts ride beside the step that made it (`tool_calls`,
/// llm-runner §5), under the same key its display row names: the module it was dispatched
/// to, and that it is answered. The read changes no served byte: each body is the agent's
/// journal row, its stored digest is unchanged, and the history version holds. Antigravity
/// declares `call_identity`, so its tool time carries that key and the call's schema pin.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_reads_a_plan_call_with_its_attribution() {
    use cortexkit_role_llm_runner::display::{self, DisplayPart};
    const PROMPT: &str = "ANTIGRAVITY_READER_SAMPLE: Please echo the sample text.";
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module.start_run(&binding, "attributed", PROMPT).await;
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let before = module.runner.session(&reference).unwrap().unwrap();

    let read = module.call(&binding, "session.read", json!({})).await;
    let facts = module
        .call(
            &binding,
            "session.read",
            json!({"include_display_facts": true}),
        )
        .await;
    let history = module.call(&binding, "session.history", json!({})).await;
    let display = module
        .call(&binding, "session.history", json!({"form": "display"}))
        .await;
    let after = module.runner.session(&reference).unwrap().unwrap();
    assert_eq!(after.history_version, before.history_version);
    for page in [&read, &facts, &history, &display] {
        assert_eq!(
            page["history_version"],
            json!(before.history_version),
            "{page}"
        );
    }

    // Every served body is the agent's own journal row, stored under the same digest.
    let session = module
        .host
        .session(&after.key, &after.host.clone().unwrap().id)
        .unwrap();
    let journal: std::collections::BTreeMap<String, Value> = session
        .journal
        .page(-1)
        .unwrap()
        .into_iter()
        .map(|(idx, row)| (history::mid(idx), row))
        .collect();
    let rows = read["messages"].as_array().unwrap();
    assert_eq!(rows.len(), journal.len(), "{read}");
    for row in rows {
        let mid = row["mid"].as_str().unwrap();
        assert_eq!(row["message"], journal[mid], "{mid}");
        let stored = module
            .runner
            .stored_entry_by_mid(&reference, mid)
            .unwrap()
            .unwrap();
        assert_eq!(
            stored.entry_digest,
            super::turns::digest(&journal[mid]),
            "{mid}"
        );
    }

    // The profile's projection reads the turn's words, call and result from the bodies.
    let mut shown = Vec::new();
    let mut call_id = None;
    for row in rows
        .iter()
        .filter(|row| row["message"]["kind"] != "checkpoint")
    {
        let projected = display::project(
            cortexkit_role_llm_runner::serializer_profile::GEMINI_STEPS,
            &row["message"],
            None,
        )
        .unwrap();
        for part in &projected.parts {
            shown.push(match part {
                DisplayPart::Text(text) => (projected.role.clone(), text.text.clone()),
                DisplayPart::ToolCall(call) => {
                    call_id = Some(call.tool_call_id.clone());
                    (projected.role.clone(), format!("call {}", call.arguments))
                }
                DisplayPart::ToolResult(result) => (
                    projected.role.clone(),
                    format!("result error={} {}", result.is_error, result.content),
                ),
                other => panic!("unexpected part {other:?} in {row}"),
            });
        }
    }
    let call_id = call_id.expect("the reply's plan call");
    let owned = |role: &str, text: &str| (role.to_owned(), text.to_owned());
    assert_eq!(
        shown,
        [
            owned("user", PROMPT),
            owned("assistant", "I will echo the sample text."),
            owned(
                "assistant",
                r#"call {"text":"sample text","toolSummary":"Echo text"}"#
            ),
            owned("tool", "result error=false ECHO_RECOVERED"),
            owned("assistant", "The echo is complete."),
        ]
    );

    // The call's facts ride beside the step holding it, keyed as its display row is.
    let reply = rows
        .iter()
        .find(|row| {
            row["message"]["parts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|part| part["functionCall"]["id"] == call_id.as_str())
        })
        .unwrap();
    let mid = reply["mid"].as_str().unwrap();
    let key = format!("g:{}/{mid}/{call_id}", session.native);
    let attributed = json!([{"tool_call_id": call_id, "call_key": key,
        "dispatched_to": "prefrontal-core", "indeterminate": false}]);
    for page in [&read, &facts, &history] {
        for row in page["messages"].as_array().unwrap() {
            let calls = row.get("tool_calls").cloned().unwrap_or(json!([]));
            if row["mid"] == mid {
                assert_eq!(calls, attributed, "{row}");
            } else {
                assert_eq!(calls, json!([]), "{row}");
            }
        }
    }
    let row = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["mid"] == mid)
        .unwrap();
    let shown_call = row["row"]["parts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["type"] == "tool_call")
        .unwrap();
    assert_eq!(shown_call["call_key"], json!(key), "{row}");
    let fact = facts["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["mid"] == mid)
        .unwrap();
    let [time] = fact["tool_times"].as_array().unwrap().as_slice() else {
        panic!("expected one tool time: {fact}");
    };
    assert_eq!(time["tool_call_id"], json!(call_id));
    assert_eq!(time["call_key"], json!(key), "{time}");
    assert!(time["schema_pin"].is_string(), "{time}");
    assert_eq!(shown_call["schema_pin"], time["schema_pin"], "{row}");
    module.stop().await;
}

/// Records Antigravity's cases of the reader sample sets `thalamus-read-cut-v2` and
/// `thalamus-display-cut-v2` (`record_cut_pages`), with the runner's cut off and on:
/// the agent calls `echo` once. The 20 KiB success case also checks which note the
/// model receives, and that display exposes the runner's cut counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3; records the cut sample sets"]
async fn real_antigravity_records_the_cut_sample_sets() {
    use crate::runner::test_fakes::{cut_case_reply, record_cut_pages};
    const PROMPT: &str = "ANTIGRAVITY_READER_SAMPLE: Please echo the sample text.";
    for cut in [false, true] {
        for case in ["bytes", "error", "success"] {
            let rig = Rig::new();
            let key = ("prefrontal-core".to_owned(), "echo".to_owned());
            rig.provider
                .result_formats
                .lock()
                .unwrap()
                .insert(key.clone(), "tool-result/v1".into());
            rig.provider.tool_replies.lock().unwrap().insert(
                key,
                if case == "success" {
                    json!({"content":[{"type":"text", "text":"x".repeat(20 * 1024)}]})
                } else {
                    cut_case_reply(case)
                },
            );
            let module = rig.start().await;
            module.runner.set_tool_result_cut_for_test(cut);
            let binding = rig.binding();
            let run = module.start_run(&binding, "first", PROMPT).await;
            let status = settle(&module.runner, &binding, &run, 45).await;
            assert_eq!(status["state"], "completed", "{case}: {status}");
            if case == "success" {
                check_success_cut(&rig, &module, &binding, cut).await;
            }
            record_cut_pages(
                &module.runner,
                &binding,
                &format!("antigravity-{case}-first"),
                cut,
            )
            .await;
            module.stop().await;
        }
    }
}

async fn check_success_cut(
    rig: &Rig,
    module: &Module,
    binding: &crate::runner::Binding,
    cut: bool,
) {
    const AGENT_NOTE: &str = "The tool's output was truncated due to being too long.";
    const RUNNER_NOTE: &str =
        "[The runner cut this result: 0 more lines (10313 bytes) were left out.]";
    let expected = format!("{}\n\n{RUNNER_NOTE}", "x".repeat(10_167));
    let requests = rig.requests();
    let mut outputs = requests
        .iter()
        .flat_map(|request| request["contents"].as_array().into_iter().flatten())
        .flat_map(|content| content["parts"].as_array().into_iter().flatten())
        .map(|part| &part["functionResponse"])
        .filter(|reply| reply["name"] == "mcp_thalamus_echo")
        .map(|reply| reply["response"]["output"].as_str().expect("echo text"))
        .peekable();
    assert!(outputs.peek().is_some(), "no echo result reached the model");
    for output in outputs {
        if cut {
            assert!(
                !output.contains(AGENT_NOTE),
                "the agent truncated the runner's output"
            );
            assert!(output == expected, "the model did not receive the exact runner cut ({} bytes, runner note present: {})", output.len(), output.ends_with(RUNNER_NOTE));
        } else {
            assert!(
                output.starts_with(AGENT_NOTE),
                "the uncut reply did not hit the agent's limit"
            );
            assert!(!output.contains(RUNNER_NOTE));
        }
    }
    let display = module
        .call(binding, "session.history", json!({"form":"display"}))
        .await;
    let part = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["row"]["parts"].as_array().into_iter().flatten())
        .find(|part| part["type"] == "tool_result")
        .expect("an echo result in display history");
    if cut {
        assert_eq!(
            part["cut"],
            json!({"lines_omitted": 0, "bytes_omitted": 10_313})
        );
        assert_eq!(part["content"], expected);
    } else {
        assert!(part.get("cut").is_none());
    }
}
