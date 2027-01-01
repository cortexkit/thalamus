//! The real OpenCode and the four published sign-in plugins on a computer without a
//! deployment file: a chat is refused until they are installed, goes on through a restart and
//! an update, and stays when they are removed.
//!
//! The version is placed as an install leaves it. Every provider and the vault are loopback
//! stand-ins: the first sign-in plugin also brings a `fetch` that reaches only them, and the
//! last one moves OpenCode's own requests to them, after the plugins checked where they go.

use super::catalog_withdrawn_sends::{server_logs, Upstream};
use super::*;
use crate::catalog_trust::tests::{verified, write_trust};
use crate::config::{Deployment, LaunchConfig};
use crate::harness_discovery::SearchPlatform;
use crate::harness_install::by_hand;
use crate::harness_ops::StatusReader;
use crate::harness_programs::Programs;
use crate::runner::Refusal;
use crate::vault_relay::{stand_in::StandIn, vault::Service};
use std::path::{Path, PathBuf};
use std::time::Duration;

const CLAUDE: (&str, &str) = ("anthropic", "claude-sonnet-5-5");
const GPT: (&str, &str) = ("openai", "gpt-example");
const CLAUDE_TOKEN: &str = "anthropic-vault-fixture-token";

const SEND: &str = r#"
import { appendFileSync } from "node:fs";
const moveSends = (ctx) => ctx.session.hook("http.request", async (event) => {
  const url = new URL(event.request.url);
  if (url.hostname === "127.0.0.1") return;
  appendFileSync(process.env.PI_TEST_FETCH_LOG, `sent ${url.origin}${url.pathname}\n`);
  event.request = new Request(new URL(url.pathname + url.search, process.env.PI_TEST_UPSTREAM), {
    method: event.request.method, headers: event.request.headers,
    body: await event.request.arrayBuffer(),
  });
});
"#;

/// Put `before` in front of the plugin's server entry, and call `after(ctx)` once it is set up.
fn wrap(plugin: &Path, before: &str, after: &str) {
    let manifest = plugin.join("package.json");
    let mut package: Value = serde_json::from_slice(&std::fs::read(&manifest).unwrap()).unwrap();
    let entry = package["exports"]["./server"]["import"]
        .as_str()
        .unwrap()
        .to_owned();
    package["exports"]["./server"] = json!({"import": "./loopback-entry.mjs"});
    std::fs::write(&manifest, package.to_string()).unwrap();
    std::fs::write(plugin.join("loopback-before.mjs"), before).unwrap();
    std::fs::write(
        plugin.join("loopback-entry.mjs"),
        format!(
            "import \"./loopback-before.mjs\";\nimport plugin from {};\n{after}\nexport default {{...plugin, setup: async (ctx) => {{\n  const stop = await plugin.setup(ctx);\n  await after(ctx);\n  return stop;\n}}}};\n",
            json!(entry)
        ),
    )
    .unwrap();
}

/// The real program and plugins as version `2.6.7+<revision>`, kept on loopback.
pub(crate) fn install(programs: &Programs, revision: u32) -> PathBuf {
    let version = format!("2.6.7+{revision}");
    let installed = by_hand::opencode(programs.store(), &version, |folder| {
        by_hand::copy_real(folder);
        keep_on_loopback(folder);
        std::fs::write(folder.join("revision"), version.as_bytes()).unwrap();
    });
    installed.executable
}

/// Have the sign-in plugins in a version's `folder` reach only the stand-ins.
fn keep_on_loopback(folder: &Path) {
    let plugin = |name: &str| folder.join(by_hand::plugin_folder(name));
    wrap(
        &plugin("anthropic-auth"),
        include_str!("../../pi_hosted/tests/real/sign_in_plugins/loopback-fetch.mjs"),
        "const after = async () => {};",
    );
    wrap(
        &plugin("antigravity-auth"),
        "",
        &format!("{SEND}const after = moveSends;"),
    );
}

fn listed_models() -> Value {
    let row = |model: &str| {
        json!({
            "id": model, "name": model, "release_date": "2026-07-09",
            "attachment": false, "reasoning": false, "tool_call": true, "temperature": false,
            "cost": {"input": 3, "output": 3},
            "limit": {"context": 200_000, "output": 32_000},
            "modalities": {"input": ["text"], "output": ["text"]}
        })
    };
    let provider = |id: &str, npm: &str, models: Value| json!({"id": id, "name": id, "env": [], "npm": npm, "models": models});
    json!({
        CLAUDE.0: provider(CLAUDE.0, "@ai-sdk/anthropic", json!({CLAUDE.1: row(CLAUDE.1)})),
        GPT.0: provider(GPT.0, "@ai-sdk/openai", json!({GPT.1: row(GPT.1)})),
    })
}

/// A vault that holds the sign-ins with these credential ids and nothing else.
fn holds(vault: &StandIn, credentials: &[&str]) {
    let rows: Vec<Value> = crate::vault_relay::stand_in::ROWS
        .iter()
        .map(|row| serde_json::from_str::<Value>(row).unwrap())
        .filter(|row| credentials.iter().any(|id| row["id"] == *id))
        .collect();
    assert_eq!(rows.len(), credentials.len());
    {
        let mut listing = vault.listing.lock().unwrap();
        let mut body: Value = serde_json::from_str(&listing).unwrap();
        body["result"]["credentials"] = json!(rows);
        body["result"]["view"] = json!(format!("fixture-view-{}", credentials.join("+")));
        *listing = body.to_string();
    }
    vault.receipts.lock().unwrap().clear();
    for credential in credentials {
        let token = match *credential {
            "oauth:anthropic" => CLAUDE_TOKEN.to_owned(),
            "chatgpt:openai" => StandIn::chatgpt_token(),
            other => panic!("no fixture for {other}"),
        };
        vault.serve_account(credential, &token);
    }
    vault.refresh_usage();
}

/// Add sign-ins while the server runs, as the vault tells its watchers.
fn signs_in(vault: &StandIn, credentials: &[&str]) {
    holds(vault, credentials);
    let view = format!("fixture-view-{}", credentials.join("+"));
    let notice = json!({"epoch": "0".repeat(32), "keys": format!("keys-{view}"),
        "kind": "changed", "seq": credentials.len(), "view": view});
    assert!(vault.open_watches(Service::Claustrum) > 0);
    vault.notify(Service::Claustrum, &notice.to_string());
}

struct Live {
    runner: Arc<Runner>,
    running: crate::opencode2::Running,
    reader: Arc<StatusReader>,
    programs: Arc<Programs>,
    watcher: tokio::task::JoinHandle<()>,
}

/// A computer without a deployment file, with the module running on it.
struct Computer {
    root: PathBuf,
    store: Arc<cortexkit_store::SqliteStore>,
    ledger: crate::management::SharedLedger,
    config: Arc<LaunchConfig>,
    vault: Arc<StandIn>,
    relay: crate::vault_relay::Relay,
    secrets: crate::module_secrets::Secrets,
    upstream: Upstream,
    trace: PathBuf,
    generation: u64,
    /// The folder in PATH with the person's own programs.
    path: Option<PathBuf>,
    live: Live,
}

impl Computer {
    async fn new(label: &str, credentials: &[&str]) -> Self {
        Self::with_path(label, credentials, None).await
    }

    async fn with_path(label: &str, credentials: &[&str], path: Option<PathBuf>) -> Self {
        let level = std::env::var("THALAMUS_TEST_LOG_LEVEL")
            .ok()
            .and_then(|level| level.parse().ok())
            .unwrap_or(tracing::Level::WARN);
        let _ = tracing_subscriber::fmt()
            .with_max_level(level)
            .with_ansi(false)
            .with_test_writer()
            .try_init();
        let root = crate::tests::scratch::scratch(label)
            .canonicalize()
            .unwrap();
        let upstream = Upstream::start(&root);
        let origin = format!("http://127.0.0.1:{}", upstream.1);
        let trace = root.join("fetch.log");
        let settings = json!({"opencode2": {"env": {
            "PI_TEST_UPSTREAM": origin,
            "PI_TEST_FETCH_LOG": trace,
            "CORTEXKIT_OPENAI_AUTH_CODEX_ENDPOINT": format!("{origin}/codex/responses"),
        }}});
        let settings = crate::settings::parse(&settings.to_string()).unwrap();
        let config = LaunchConfig::resolve(Path::new(""), Deployment::default(), settings)
            .beside(&root.join("config/thalamus-harness.jsonc"));
        assert!(config.warnings.is_empty());
        let trust = "2a".repeat(16);
        crate::model_facts::publish_trusted_models(&root, 42, Some(&listed_models()), Some(&trust));
        write_trust(&root, &verified(&trust));
        let vault = StandIn::new();
        holds(&vault, credentials);
        let relay = crate::vault_relay::Relay::start(&root, vault.clone()).unwrap();
        let (store, ledger) = crate::tests::open(&root.join("store.db"));
        let secrets = crate::module_secrets::Secrets::stand_in();
        secrets.set_relay(relay.hosted());
        let generation = store.epoch().max(1);
        let config = Arc::new(config);
        let live = Self::open(
            &root,
            &store,
            &ledger,
            &config,
            &relay,
            &secrets,
            generation,
            path.as_deref(),
        )
        .await;
        Self {
            root,
            store,
            ledger,
            config,
            vault,
            relay,
            secrets,
            upstream,
            trace,
            generation,
            path,
            live,
        }
    }

    #[allow(clippy::too_many_arguments)] // what one start of the module gets
    async fn open(
        root: &Path,
        store: &Arc<cortexkit_store::SqliteStore>,
        ledger: &crate::management::SharedLedger,
        config: &Arc<LaunchConfig>,
        relay: &crate::vault_relay::Relay,
        secrets: &crate::module_secrets::Secrets,
        generation: u64,
        path: Option<&Path>,
    ) -> Live {
        let root_folder = root.to_owned();
        let reader = Arc::new(match path {
            Some(path) => StatusReader::stored_with_path(
                root_folder,
                vec![path.to_owned()],
                SearchPlatform::Unix,
            ),
            None => StatusReader::stored(root_folder),
        });
        let programs = Programs::new(reader.clone());
        assert!(programs.hold_carried());
        programs.store().recover_at_start(true);
        programs.own_opencode().all_held();
        let host = Arc::new(crate::opencode2::Opencode2Host::installed(
            ledger.clone(),
            config.found_opencode2(root).unwrap(),
            programs.clone(),
            root,
        ));
        host.set_generation(generation);
        host.set_secrets(secrets.clone());
        host.set_compat(crate::wire::start_compat(root, config.clone()));
        host.set_health(Arc::new(crate::health::Health::default()));
        host.set_vault_relay(crate::vault_relay::HostVault::Relay(relay.hosted()));
        let provider = FakeProvider::with_modules(&["prefrontal-core"]);
        provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), "Frozen OpenCode 2 system".into());
        let runner = Runner::with_hosts(
            store.clone(),
            crate::high_water::test_handle(store),
            ledger.clone(),
            std::collections::BTreeMap::from([(
                crate::runner::host::OPENCODE2.to_owned(),
                host.clone() as Arc<dyn crate::runner::host::Host>,
            )]),
            Some(Arc::new(ProviderHandle(provider))),
        )
        .unwrap();
        // Work on the workers server is billed, so the runner has to list its sessions first.
        runner.enable_billing(root, None).unwrap();
        let running = crate::opencode2::start(&runner, host).await.unwrap();
        runner.background_recovery().await;
        let watcher = runner.spawn_watcher();
        Live {
            runner,
            running,
            reader,
            programs,
            watcher,
        }
    }

    /// The module restarts, and its server runs on.
    async fn restart(&mut self) {
        self.live.running.host().release().await;
        self.live.watcher.abort();
        self.generation += 1;
        self.live = Self::open(
            &self.root,
            &self.store,
            &self.ledger,
            &self.config,
            &self.relay,
            &self.secrets,
            self.generation,
            self.path.as_deref(),
        )
        .await;
    }

    /// An agent's chat, which runs on the heads server.
    fn head(&self, session: &str) -> crate::runner::Binding {
        let mut binding = self.worker(session);
        binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
        binding
    }

    /// Other work, which runs on the workers server.
    fn worker(&self, session: &str) -> crate::runner::Binding {
        let project = self.root.join(format!("project-{session}"));
        std::fs::create_dir_all(&project).unwrap();
        let mut binding = owner();
        binding.identity = BindIdentity::new(crate::runner::host::OPENCODE2, session);
        binding.set_folder(&project);
        binding
    }

    async fn call(
        &self,
        binding: &crate::runner::Binding,
        method: &str,
        params: Value,
    ) -> Result<Value, Refusal> {
        let body = json!({"method": method, "params": params}).to_string();
        Box::pin(self.live.runner.dispatch(binding, body.as_bytes()))
            .await
            .map(|reply| serde_json::from_str(&reply).unwrap())
    }

    /// The run that `send` starts, once the server's plugins offer its model.
    async fn started(&self, binding: &crate::runner::Binding, send: &Value) -> Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        loop {
            let reply = self.call(binding, "session.send", send.clone()).await;
            match &reply {
                Ok(reply) if !reply["run_id"].is_null() => return reply["run_id"].clone(),
                Err(refusal) if refusal.code != "transient" => {
                    panic!("{send}: {refusal:?}{}", self.seen())
                }
                _ => assert!(
                    tokio::time::Instant::now() < deadline,
                    "{send} never started: {reply:?}{}",
                    self.seen()
                ),
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn turn(&self, binding: &crate::runner::Binding, send: Value) -> Value {
        let run = self.started(binding, &send).await;
        self.ended(binding, &run).await
    }

    async fn ended(&self, binding: &crate::runner::Binding, run: &Value) -> Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        loop {
            let status = self
                .call(binding, "run.status", json!({"run_id": run}))
                .await
                .unwrap();
            let state = status["state"].as_str().unwrap();
            if !matches!(state, "active" | "pending" | "paused") {
                return status;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the run didn't end: {status}{}",
                self.seen()
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    async fn completes(&self, binding: &crate::runner::Binding, send: Value) {
        let ended = self.turn(binding, send).await;
        assert_eq!(ended["state"], "completed", "{ended}{}", self.seen());
    }

    fn seen(&self) -> String {
        format!(
            "\nrequests: {:?}\nfetches: {}\nserver: {}",
            self.upstream.captures(),
            std::fs::read_to_string(&self.trace).unwrap_or_default(),
            server_logs(&self.root)
        )
    }

    /// Routing gives every turn from here on the account behind `credential`.
    fn routes_to(&self, credential: &str) {
        let routing = crate::routing::tests::Fake::new();
        *routing.answer.lock().unwrap() = Ok(json!({"account": {
            "account_id": crate::vault_relay::stand_in::ACCOUNT, "credential_id": credential,
        }}));
        self.live
            .runner
            .set_routing(crate::routing::Relay::new(routing));
    }

    /// What routing is told OpenCode serves: each provider with its models.
    async fn serves(&self) -> Value {
        let mut unbound = owner();
        unbound.identity.harness.clear();
        unbound.identity.session.clear();
        self.call(&unbound, "role.describe", json!({"serves": true}))
            .await
            .unwrap()["serves"]["harnesses"]["opencode2"]
            .clone()
    }

    async fn until(&self, what: &str, mut done: impl AsyncFnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        while !done().await {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{what}{}",
                self.seen()
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    async fn pid(&self) -> Option<u32> {
        self.live.running.server_pid().await
    }

    async fn remove(&self) -> Result<(), Refusal> {
        let request = br#"{"harness":"opencode"}"#;
        self.live.reader.remove(request).await.map(drop)
    }
}

fn send(id: &str, prompt: &str, (provider, model): (&str, &str)) -> Value {
    json!({"send_id": id, "prompt": prompt, "plan": plan(&["prefrontal-core"]),
        "model": {"provider": provider, "model": model}})
}

fn not_installed(refusal: Refusal) {
    assert_eq!(refusal.code, "harness_not_installed", "{refusal:?}");
    assert_eq!(
        refusal.detail,
        Some(json!({"subject": {"harness": "opencode2"}}))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.6.7 in THALAMUS_OPENCODE2_BIN, THALAMUS_TEST_HOLDER_IMAGE, python3 and the four sign-in packages in THALAMUS_TEST_OPENCODE_AUTH_PACKAGES"]
async fn real_opencode2_chat_goes_on_once_it_is_installed_updated_and_removed() {
    let mut computer = Computer::new("ocinst", &["oauth:anthropic"]).await;
    computer.routes_to("oauth:anthropic");
    let binding = computer.head("ses_claude");
    let reference = binding.session_ref().unwrap();
    let first = send("first", "Say hello.", CLAUDE);
    not_installed(
        computer
            .call(&binding, "session.send", first.clone())
            .await
            .unwrap_err(),
    );
    assert!(computer.live.runner.session(&reference).unwrap().is_none());
    assert!(!computer.root.join("opencode2-server").exists());
    computer
        .until("a harness without a program serves nothing", async || {
            computer.serves().await == json!([])
        })
        .await;

    // The module isn't restarted, and nobody asks for the server: the install starts it.
    let installed = install(&computer.live.programs, 1);
    let from = std::time::Instant::now();
    computer
        .until("the models of the one sign-in are listed", async || {
            let served = computer.serves().await;
            served
                .as_array()
                .is_some_and(|rows| rows.iter().any(|row| row["provider"] == CLAUDE.0))
        })
        .await;
    eprintln!("ready with one sign-in after {:?}", from.elapsed());
    // The list would wait a minute for the other providers, which never answer without theirs.
    assert!(from.elapsed() < Duration::from_secs(60));
    let served = computer.serves().await;
    let own: Vec<&Value> = served
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["provider"] == CLAUDE.0)
        .collect();
    let models = own[0]["models"].as_array().unwrap();
    assert!(models.contains(&json!(CLAUDE.1)), "{served}");
    // The list can be there a moment before the server.
    computer
        .until("the install starts the server", async || {
            computer.pid().await.is_some()
        })
        .await;
    let pid = computer.pid().await.unwrap();
    let program = |pid: u32| std::fs::read_link(format!("/proc/{pid}/exe")).unwrap();
    assert_eq!(program(pid), installed);
    // The very message that was refused.
    computer.completes(&binding, first).await;
    let worker = computer.worker("ses_worker");
    computer
        .completes(&worker, send("worker-1", "Say hello.", CLAUDE))
        .await;
    // One server runs every chat, unless the settings ask for a second one.
    assert!(!computer.root.join("opencode2-worker-server").exists());

    computer.restart().await;
    computer.routes_to("oauth:anthropic");
    computer
        .until("the restarted module has its server", async || {
            computer.pid().await.is_some()
        })
        .await;
    assert_eq!(computer.pid().await, Some(pid), "another server started");
    computer
        .completes(&binding, send("second", "Say hello again.", CLAUDE))
        .await;
    assert_eq!(computer.pid().await, Some(pid));

    // A newer set arrives while a turn runs.
    let before = computer.upstream.captures().len();
    let run = computer
        .started(&binding, &send("held", "HOLD this reply.", CLAUDE))
        .await;
    computer
        .until("the held request arrived", async || {
            computer.upstream.captures().len() > before
        })
        .await;
    let updated = install(&computer.live.programs, 2);
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(computer.pid().await, Some(pid), "the turn's server went");
    assert_eq!(computer.remove().await.unwrap_err().code, "busy");
    computer.upstream.release();
    let ended = computer.ended(&binding, &run).await;
    assert_eq!(ended["state"], "completed", "{ended}{}", computer.seen());
    computer
        .until("a server runs the newer set", async || {
            let now = computer.pid().await;
            now.is_some_and(|now| now != pid)
        })
        .await;
    assert_eq!(program(computer.pid().await.unwrap()), updated);
    computer
        .completes(&binding, send("third", "And now?", CLAUDE))
        .await;

    computer
        .completes(&worker, send("worker-2", "And now?", CLAUDE))
        .await;

    // It goes, and the chat stays.
    computer
        .until(
            "the removal waits only for reads of the last turn",
            async || match computer.remove().await {
                Ok(()) => true,
                Err(refusal) => {
                    assert_eq!(refusal.code, "busy", "{refusal:?}");
                    let kept = computer.pid().await.is_some();
                    assert!(kept, "refused after the server was stopped");
                    false
                }
            },
        )
        .await;
    assert!(!computer.root.join("harnesses/opencode/2.6.7+2").exists());
    assert_eq!(computer.pid().await, None);
    let fourth = send("fourth", "Still there?", CLAUDE);
    not_installed(
        computer
            .call(&binding, "session.send", fourth.clone())
            .await
            .unwrap_err(),
    );
    // What was said can still be read.
    let left = computer.call(&binding, "session.history", json!({}));
    assert!(left.await.unwrap().to_string().contains("And now?"));
    computer
        .until("nothing is served any more", async || {
            computer.serves().await == json!([])
        })
        .await;
    install(&computer.live.programs, 3);
    computer.completes(&binding, fourth).await;
    let history = computer
        .call(&binding, "session.history", json!({}))
        .await
        .unwrap()
        .to_string();
    for prompt in ["Say hello.", "Say hello again.", "And now?", "Still there?"] {
        assert!(history.contains(prompt), "{prompt}: {history}");
    }
    computer.live.running.shutdown().await;
}

/// The logins are listed whichever sign-ins the vault holds, so none may stop or delay a
/// start, and a sign-in that is added later needs no other server.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.6.7 in THALAMUS_OPENCODE2_BIN, THALAMUS_TEST_HOLDER_IMAGE, python3 and the four sign-in packages in THALAMUS_TEST_OPENCODE_AUTH_PACKAGES"]
async fn real_opencode2_runs_on_the_sign_ins_the_vault_holds_now() {
    let computer = Computer::new("ocsign", &["oauth:anthropic"]).await;
    let from = std::time::Instant::now();
    install(&computer.live.programs, 1);
    let claude = computer.head("ses_claude");
    computer.routes_to("oauth:anthropic");
    computer
        .completes(&claude, send("claude", "Say hello.", CLAUDE))
        .await;
    eprintln!("a Claude turn ended after {:?}", from.elapsed());
    let requests = computer.upstream.captures();
    assert!(!requests.is_empty());
    for request in &requests {
        assert_eq!(request["path"], "/v1/messages", "{requests:?}");
        assert_eq!(
            request["authorization"],
            format!("Bearer {CLAUDE_TOKEN}"),
            "{requests:?}"
        );
    }
    let pid = computer.pid().await.unwrap();

    signs_in(&computer.vault, &["oauth:anthropic", "chatgpt:openai"]);
    let added = std::time::Instant::now();
    let gpt = computer.head("ses_gpt");
    computer.routes_to("chatgpt:openai");
    computer
        .completes(&gpt, send("gpt", "Say hello.", GPT))
        .await;
    eprintln!(
        "a turn on the added sign-in ended after {:?}",
        added.elapsed()
    );
    assert_eq!(computer.pid().await, Some(pid), "another server started");
    let requests = computer.upstream.captures();
    let last = requests.last().unwrap();
    assert!(
        last["path"].as_str().unwrap().ends_with("/responses"),
        "{last}"
    );
    assert_eq!(
        last["authorization"],
        format!("Bearer {}", StandIn::chatgpt_token())
    );
    computer.live.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.6.7 in THALAMUS_OPENCODE2_BIN, THALAMUS_TEST_HOLDER_IMAGE, python3 and the four sign-in packages in THALAMUS_TEST_OPENCODE_AUTH_PACKAGES"]
async fn real_opencode2_sends_no_claude_turn_without_a_claude_sign_in() {
    let computer = Computer::new("ocnone", &[]).await;
    install(&computer.live.programs, 1);
    let binding = computer.head("ses_claude");
    let from = std::time::Instant::now();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    let answer = loop {
        let body = send("claude", "Say hello.", CLAUDE);
        match computer.call(&binding, "session.send", body).await {
            Ok(reply) if !reply["run_id"].is_null() => {
                break computer.ended(&binding, &reply["run_id"]).await.to_string()
            }
            Err(refusal) if refusal.code != "transient" => break format!("{refusal:?}"),
            reply => assert!(
                tokio::time::Instant::now() < deadline,
                "no clear answer: {reply:?}{}",
                computer.seen()
            ),
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    eprintln!(
        "without a sign-in, after {:?}: {answer}{}",
        from.elapsed(),
        computer.seen()
    );
    assert!(!answer.contains(r#""state":"completed""#), "{answer}");
    assert_eq!(computer.upstream.captures(), Vec::<Value>::new());
    let pid = computer.pid().await.unwrap();

    signs_in(&computer.vault, &["oauth:anthropic"]);
    let again = computer.head("ses_claude_later");
    computer.routes_to("oauth:anthropic");
    computer
        .completes(&again, send("later", "Say hello.", CLAUDE))
        .await;
    assert_eq!(computer.pid().await, Some(pid), "another server started");
    computer.live.running.shutdown().await;
}

const PERSONS_KEY: &str = "the-persons-own-key";

/// Everything in `folder`: what the files hold, and where the links lead.
fn contents(folder: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    let mut found = std::collections::BTreeMap::new();
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        let kind = std::fs::symlink_metadata(&path).unwrap().file_type();
        if kind.is_dir() {
            found.extend(contents(&path));
        } else if kind.is_symlink() {
            let target = std::fs::read_link(&path).unwrap();
            found.insert(path, target.into_os_string().into_encoded_bytes());
        } else {
            found.insert(path.clone(), std::fs::read(&path).unwrap());
        }
    }
    found
}

/// The person installed OpenCode with npm, and has a configuration, a plugin and a login.
/// CortexKit runs a copy of their program and nothing else of theirs.
#[test]
#[ignore = "needs an npm install of @opencode/cli 2.6.6 in THALAMUS_TEST_OPENCODE_NPM_PREFIX, OpenCode 2.6.7 in THALAMUS_OPENCODE2_BIN, THALAMUS_TEST_HOLDER_IMAGE, python3 and the four sign-in packages in THALAMUS_TEST_OPENCODE_AUTH_PACKAGES; run it in a process of its own"]
fn real_opencode2_that_the_person_installed_is_copied_and_left_alone() {
    let prefix = PathBuf::from(
        std::env::var_os("THALAMUS_TEST_OPENCODE_NPM_PREFIX")
            .expect("THALAMUS_TEST_OPENCODE_NPM_PREFIX holds a global npm install"),
    );
    let person = crate::tests::scratch::scratch("ochome")
        .canonicalize()
        .unwrap();
    let ran = person.join("plugin-ran");
    let write = |path: &str, text: String| {
        let path = person.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    };
    write(
        ".config/opencode/plugins/own.js",
        format!(
            "import {{ writeFileSync }} from \"node:fs\";\nwriteFileSync({}, \"yes\");\nexport default {{ id: \"own\", setup: async () => {{}} }};\n",
            json!(ran)
        ),
    );
    write(
        ".config/opencode/opencode.json",
        json!({"plugin": [person.join(".config/opencode/plugins/own.js")],
            "model": "opencode/another-model"})
        .to_string(),
    );
    write(
        ".local/share/opencode/auth.json",
        json!({"opencode": {"type": "api", "key": PERSONS_KEY}}).to_string(),
    );
    // Asked here, because OpenCode writes a log into the folders that are set next.
    let update = PathBuf::from(std::env::var_os("THALAMUS_OPENCODE2_BIN").unwrap());
    let newer = super::binary_versions::executable_version(&update);
    // Before any thread of this test's runtime is there.
    std::env::set_var("HOME", &person);
    for (name, folder) in [
        ("XDG_CONFIG_HOME", ".config"),
        ("XDG_DATA_HOME", ".local/share"),
        ("XDG_STATE_HOME", ".local/state"),
        ("XDG_CACHE_HOME", ".cache"),
    ] {
        std::env::set_var(name, person.join(folder));
    }
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap()
        .block_on(own_program(&prefix, &person, (&update, &newer)));
    assert!(!ran.exists(), "the person's plugin was loaded");
}

async fn own_program(prefix: &Path, person: &Path, (update, newer): (&Path, &str)) {
    let theirs = contents(person);
    // What npm put there, in a folder that this test may change.
    let place = crate::tests::scratch::scratch("ocnpm")
        .canonicalize()
        .unwrap();
    let copied = std::process::Command::new("cp")
        .args([
            "-R".as_ref(),
            prefix.join(".").as_os_str(),
            place.as_os_str(),
        ])
        .status()
        .unwrap();
    assert!(copied.success());
    let mut computer =
        Computer::with_path("ocown", &["oauth:anthropic"], Some(place.join("bin"))).await;
    computer.routes_to("oauth:anthropic");
    let row = async |computer: &Computer| {
        let rows = computer.live.reader.read().await.unwrap();
        serde_json::to_value(rows).unwrap()["harnesses"][2].clone()
    };
    let found = row(&computer).await;
    assert_eq!(
        (&found["source"], &found["version"], &found["state"]),
        (&json!("person"), &json!("2.6.6"), &json!("not_installed")),
        "{found}"
    );
    by_hand::real_sign_ins(computer.live.programs.store(), "2.6.7+1", keep_on_loopback);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(computer.pid().await, None, "nobody needed it");
    assert_eq!(computer.serves().await, json!([]));
    assert!(!computer.root.join("hosts/opencode/own.json").exists());

    let binding = computer.head("ses_own");
    let from = std::time::Instant::now();
    computer
        .completes(&binding, send("first", "Say hello.", CLAUDE))
        .await;
    eprintln!("the first turn ended after {:?}", from.elapsed());
    let program = |pid: u32| std::fs::read_link(format!("/proc/{pid}/exe")).unwrap();
    let copies = computer.root.join("hosts/opencode");
    let pid = computer.pid().await.unwrap();
    let first = program(pid);
    assert!(
        first.starts_with(&copies) && first.to_string_lossy().contains("own-2.6.6-"),
        "{first:?}"
    );
    assert_eq!(row(&computer).await["state"], "ready");
    computer.restart().await;
    computer
        .until("the restarted module has its server", async || {
            computer.pid().await == Some(pid)
        })
        .await;

    // An update of theirs while a turn runs: the file goes, and a newer one comes.
    let before = computer.upstream.captures().len();
    let run = computer
        .started(&binding, &send("held", "HOLD this reply.", CLAUDE))
        .await;
    computer
        .until("the held request arrived", async || {
            computer.upstream.captures().len() > before
        })
        .await;
    let entry = place.join("bin/opencode").canonicalize().unwrap();
    std::fs::remove_file(&entry).unwrap();
    row(&computer).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    std::fs::copy(update, &entry).unwrap();
    assert_eq!(row(&computer).await["version"], newer);
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(computer.pid().await, Some(pid), "the turn's server went");
    computer.upstream.release();
    let ended = computer.ended(&binding, &run).await;
    assert_eq!(ended["state"], "completed", "{ended}{}", computer.seen());
    computer
        .until("a server runs the updated program", async || {
            let now = computer.pid().await;
            now.is_some_and(|now| now != pid)
        })
        .await;
    let second = program(computer.pid().await.unwrap());
    assert!(
        second.to_string_lossy().contains(&format!("own-{newer}-")),
        "{second:?}"
    );
    computer
        .completes(&binding, send("second", "And now?", CLAUDE))
        .await;
    computer
        .until("the copy that nothing runs is deleted", async || {
            !first.exists()
        })
        .await;
    for request in computer.upstream.captures() {
        assert!(!request.to_string().contains(PERSONS_KEY), "{request}");
    }

    computer
        .until("the removal waits only for reads", async || {
            computer.remove().await.is_ok()
        })
        .await;
    assert_eq!(computer.pid().await, None);
    assert!(!second.exists() && entry.exists());
    let again = row(&computer).await;
    assert_eq!(
        (&again["source"], &again["state"]),
        (&json!("person"), &json!("not_installed")),
        "{again}"
    );
    let left = computer.call(&binding, "session.history", json!({}));
    assert!(left.await.unwrap().to_string().contains("And now?"));
    computer
        .until("nothing is served any more", async || {
            computer.serves().await == json!([])
        })
        .await;
    // The next message needs it again. This computer has no version list to fetch the
    // plugins by, so the first try only says so.
    let third = send("third", "Still there?", CLAUDE);
    let refused = computer
        .call(&binding, "session.send", third.clone())
        .await
        .unwrap_err();
    eprintln!("without the plugins: {refused:?}");
    assert_eq!(refused.code, "transient", "{refused:?}");
    let why = "sign-in plugins couldn't be downloaded";
    assert!(refused.message.contains(why), "{refused:?}");
    let new = computer.head("ses_new");
    let refused = computer.call(&new, "session.send", send("new", "Hello?", CLAUDE));
    let refused = refused.await.unwrap_err();
    assert!(refused.message.contains(why), "{refused:?}");
    by_hand::real_sign_ins(computer.live.programs.store(), "2.6.7+2", keep_on_loopback);
    computer.completes(&binding, third).await;

    // The same when the module was restarted since the removal.
    computer
        .until("the second removal waits only for reads", async || {
            computer.remove().await.is_ok()
        })
        .await;
    computer.restart().await;
    row(&computer).await;
    by_hand::real_sign_ins(computer.live.programs.store(), "2.6.7+3", keep_on_loopback);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(computer.pid().await, None, "nobody needed it");
    computer
        .completes(&binding, send("fourth", "Once more.", CLAUDE))
        .await;
    assert_eq!(contents(person), theirs, "something of theirs was changed");
    computer.live.running.shutdown().await;
}
