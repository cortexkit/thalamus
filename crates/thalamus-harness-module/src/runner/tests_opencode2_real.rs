//! The runner driving a real OpenCode 2 server: the module starts the shared server,
//! creates each session, posts its prompts under its own message ids, and stores the
//! finished messages the server holds, numbered from 1. Each session's model requests
//! carry only its own plan's system text and tools, and plan tools run in the module.
use super::tests::fakes::{FakeProvider, ProviderHandle};
use super::tests::{owner, settle};
use super::Runner;
use crate::RunnerAssembly;
use serde_json::{json, Value};
use std::sync::Arc;
use subc_protocol::BindIdentity;

mod abandoned_reply;
mod account_wait;
mod aft_notices;
mod agent_streams;
mod attest;
mod auth_plugins;
mod binary_versions;
mod catalog_withdrawn_sends;
pub(crate) mod claude_limit_evidence;
mod dispatched_at_restart;
mod first_send_hooks;
mod fork_effort;
mod google_platform;
mod harness_move;
mod harness_move_agy;
mod harness_move_border;
#[cfg(unix)]
mod harness_move_pi;
mod head_effort;
#[cfg(unix)]
mod host_unavailable;
mod host_update_calls;
mod host_update_drain;
#[cfg(target_os = "linux")]
pub(crate) mod installed;
mod length_refusal;
pub(crate) mod live_join;
mod live_models;
mod load;
mod long_session_cost;
mod marker_after_cut_reply;
mod marker_interrupted;
mod marker_unseen;
mod message_hooks;
mod moved_rows;
mod moved_script_marker;
mod neighbouring_prompts;
mod not_delivered;
mod number_fill;
pub(crate) mod ordered_pace;
mod oversized_event;
mod parked_at_stop;
mod payer_refusal_fallback;
mod persistent;
mod photo_below_fresh_marker;
mod plan_mid_run;
mod plan_note_undo;
pub(crate) mod plan_view_record;
mod plugin_loader;
mod plugin_loader_versions;
mod post_tool;
mod pre_tool;
mod promote;
mod provider;
mod quick_session_direct;
mod read_tool;
mod saved_reset;
mod say_live;
mod sealed_launch;
mod send_answers_early;
mod senders_refresh;
mod serves;
mod steer_before_start;
mod stopped_reply;
mod stopped_usage;
mod structured_output;
mod subscribe_replay_reach;
mod through_a_proxy;
mod tool_result_views;
mod tool_routes;
mod tool_versions;
#[path = "fork/opencode2/tools_tests.rs"]
mod tools_tests;
#[path = "../opencode2/worker_server_tests.rs"]
mod worker_server;

struct Kill(std::process::Child);
impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A runner hosting OpenCode 2 sessions on real servers, against a stand-in model.
pub(crate) struct Rig {
    pub(crate) runner: Arc<Runner>,
    running: crate::opencode2::Running,
    pub(crate) provider: Arc<FakeProvider>,
    root: std::path::PathBuf,
    port: u16,
    store: Arc<cortexkit_store::SqliteStore>,
    ledger: crate::management::SharedLedger,
    config: crate::opencode2::Config,
    // The scripted compaction provider, attached again after a restart as a module start
    // would find the real one.
    mc: Option<Arc<super::test_providers::Mc>>,
    vault: Option<RigVault>,
    secrets: crate::module_secrets::Secrets,
    _model: Kill,
    _watcher: tokio::task::JoinHandle<()>,
    /// The generation the current start attaches to the server's holder at. A real start
    /// raises the store lease's epoch; these in-process starts share one store, so each
    /// start that keeps the server takes the next number.
    generation: u64,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN and python3; loopback stand-in model"]
async fn real_opencode2_reports_host_retry_wait() {
    let rig = Rig::start("oc2-host-retry-wait").await;
    let binding = rig.binding("oc2-retry");
    let run = rig
        .start_run_within(
            &binding,
            json!({"prompt": "RETRY_ONCE_TURN", "send_id": "retry", "model": model(), "plan": plan(&[])}),
            30,
        )
        .await;
    super::host_retry::tests::check_real_wait(
        &rig.runner,
        &binding,
        &run,
        "opencode2",
        "server_busy",
        2,
    )
    .await;
    let ended = settle(&rig.runner, &binding, &run, 30).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    assert!(ended.get("awaits").is_none(), "{ended}");
    let requests = rig.captures();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request["body"]["messages"]
                .to_string()
                .contains("RETRY_ONCE_TURN"))
            .count(),
        2,
        "one refused request and one retry: {requests:?}"
    );
    rig.running.shutdown().await;
}

/// The module's vault relay a rig's server reaches the vault through, with a stand-in vault
/// behind it.
struct RigVault {
    relay: crate::vault_relay::Relay,
    /// The stand-in vault behind the relay, which a relay started again serves from too.
    vault: Arc<crate::vault_relay::stand_in::StandIn>,
    /// Whether the server loads the vault accessor plugin, as the module's servers do while
    /// the relay is on. Without it the server lists its plugins as before there was one.
    accessor: bool,
}

/// With `THALAMUS_STEP_RECORDS_DIR` set, have the rig's plugin record every model
/// request's render under `<that folder>/<label>/`: the request as the plugin was handed
/// it, what it rendered it from and the request as it left (the plugin's `record.ts`).
/// The plugin's tests replay those records. The switch is the file the plugin reads in
/// its server's state folder.
fn record_steps(root: &std::path::Path, label: &str) {
    let Some(out) = std::env::var_os("THALAMUS_STEP_RECORDS_DIR") else {
        return;
    };
    let state = root.join("opencode2-server/state");
    std::fs::create_dir_all(&state).unwrap();
    let switch = json!({"until_ms": u64::MAX / 2, "dir": std::path::Path::new(&out).join(label)});
    std::fs::write(state.join("thalamus-step-records.json"), switch.to_string()).unwrap();
}

/// Whether this run records its steps (`THALAMUS_STEP_RECORDS_DIR` is set). The plugin
/// renders a recorded request in full, so it can join nothing to the session's last one
/// and always asks: a request that would go out without asking asks with `must`
/// `nothing_to_join` instead.
fn steps_recorded() -> bool {
    std::env::var_os("THALAMUS_STEP_RECORDS_DIR").is_some()
}

/// The stand-in model: an OpenAI-compatible server on loopback that answers each turn
/// (`TOOL_TURN` asks for one `bash` call first) and records every request it receives.
fn stand_in_model(repo: &std::path::Path, capture_raw: bool) -> (Kill, u16) {
    use std::io::BufRead;
    let mut model = std::process::Command::new("python3")
        .arg(repo.join("probes/opencode/mock_provider.py"))
        .current_dir(repo.join("probes/opencode"))
        .env(
            "THALAMUS_PROBE_RAW_MODEL_REQUESTS",
            if capture_raw { "1" } else { "0" },
        )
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
    async fn assert_private_secrets(&self) {
        assert!(self
            .secrets
            .get("holder.opencode2")
            .await
            .unwrap()
            .is_some());
        assert!(!self.root.join("pi-heads.json").exists());
        assert!(!self.root.join("vault-relay/token").exists());
        for entry in std::fs::read_dir(thalamus_holder::holders_dir(&self.root)).unwrap() {
            assert!(entry
                .unwrap()
                .path()
                .extension()
                .is_none_or(|extension| extension != "secret"));
        }
    }

    pub(crate) async fn start(label: &str) -> Self {
        Self::start_with(label, None).await
    }

    pub(crate) async fn shutdown(&self) {
        self.running.shutdown().await;
    }

    /// A rig whose sessions' compaction provider is the scripted `mc`.
    pub(crate) async fn start_with(
        label: &str,
        mc: Option<Arc<super::test_providers::Mc>>,
    ) -> Self {
        Self::start_hosting(label, mc, Default::default()).await
    }

    /// A rig whose server also loads `hosts`' plugins, with their variables.
    async fn start_hosting(
        label: &str,
        mc: Option<Arc<super::test_providers::Mc>>,
        hosts: crate::opencode2::Hosts,
    ) -> Self {
        Self::start_full(label, mc, hosts, false, None).await
    }

    /// A rig whose server also offers the stand-in as an Anthropic Messages provider,
    /// `claude`, under Claude model ids: `claude-opus-5-5`, which OpenCode 2.2.3 sends
    /// system messages to inside the conversation, and `claude-sonnet-4-5`, whose system
    /// messages it folds into the user turn before them. It also lists `gpt-5.5`, a GPT
    /// model id served over the same Anthropic Messages stand-in, which can call any tool
    /// by name: OpenCode 2.2.3 decides from a model's id alone whether it is a GPT model.
    async fn start_claude(label: &str) -> Self {
        Self::start_full(label, None, Default::default(), true, None).await
    }

    /// A rig whose server reaches the vault through the module's vault relay, with a
    /// stand-in vault behind it, and loads the vault accessor plugin only when `accessor`
    /// says.
    async fn start_relayed(label: &str, accessor: bool) -> Self {
        Self::start_full(label, None, Default::default(), false, Some(accessor)).await
    }

    /// `vault`: whether the server reaches the vault through the relay, and if so whether
    /// it loads the vault accessor plugin.
    async fn start_full(
        label: &str,
        mc: Option<Arc<super::test_providers::Mc>>,
        hosts: crate::opencode2::Hosts,
        claude: bool,
        vault: Option<bool>,
    ) -> Self {
        Self::start_full_loader(label, mc, hosts, claude, vault, None).await
    }

    async fn start_full_loader(
        label: &str,
        mc: Option<Arc<super::test_providers::Mc>>,
        hosts: crate::opencode2::Hosts,
        claude: bool,
        vault: Option<bool>,
        loader: Option<std::path::PathBuf>,
    ) -> Self {
        Self::start_full_loader_version(label, mc, hosts, claude, vault, loader, None).await
    }

    async fn start_full_loader_version(
        label: &str,
        mc: Option<Arc<super::test_providers::Mc>>,
        hosts: crate::opencode2::Hosts,
        claude: bool,
        vault: Option<bool>,
        loader: Option<std::path::PathBuf>,
        version: Option<std::path::PathBuf>,
    ) -> Self {
        Self::start_configured(
            label,
            mc,
            hosts,
            claude,
            vault,
            (loader, version),
            |_, _| {},
        )
        .await
    }

    async fn start_configured(
        label: &str,
        mc: Option<Arc<super::test_providers::Mc>>,
        hosts: crate::opencode2::Hosts,
        claude: bool,
        vault: Option<bool>,
        plugin: (Option<std::path::PathBuf>, Option<std::path::PathBuf>),
        configure: impl FnOnce(&std::path::Path, &mut Value),
    ) -> Self {
        Self::start_configured_host(label, mc, hosts, claude, vault, plugin, |root, cfg| {
            configure(root, &mut cfg.providers);
        })
        .await
    }

    /// [`Self::start`], keeping the module's folders in `root`, which may have a store already.
    async fn start_at(root: std::path::PathBuf) -> Self {
        let hosts = Default::default();
        Self::start_rooted(root, "", None, hosts, false, None, (None, None), |_, _| {}).await
    }

    async fn start_configured_host(
        label: &str,
        mc: Option<Arc<super::test_providers::Mc>>,
        hosts: crate::opencode2::Hosts,
        claude: bool,
        vault: Option<bool>,
        plugin: (Option<std::path::PathBuf>, Option<std::path::PathBuf>),
        configure: impl FnOnce(&std::path::Path, &mut crate::opencode2::Config),
    ) -> Self {
        let root = crate::tests::scratch::scratch(label);
        Self::start_rooted(root, label, mc, hosts, claude, vault, plugin, configure).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_rooted(
        root: std::path::PathBuf,
        label: &str,
        mc: Option<Arc<super::test_providers::Mc>>,
        hosts: crate::opencode2::Hosts,
        claude: bool,
        vault: Option<bool>,
        (loader, version): (Option<std::path::PathBuf>, Option<std::path::PathBuf>),
        configure: impl FnOnce(&std::path::Path, &mut crate::opencode2::Config),
    ) -> Self {
        // The module's warnings, such as a failed read of the session, print with the
        // test output; `THALAMUS_TEST_LOG_LEVEL` (for example `info`) prints more.
        let level = std::env::var("THALAMUS_TEST_LOG_LEVEL")
            .ok()
            .and_then(|level| level.parse().ok())
            .unwrap_or(tracing::Level::WARN);
        let _ = tracing_subscriber::fmt()
            .with_max_level(level)
            .with_ansi(false)
            .with_test_writer()
            .try_init();
        let executable = std::path::PathBuf::from(
            std::env::var_os("THALAMUS_OPENCODE2_BIN")
                .expect("set THALAMUS_OPENCODE2_BIN to the verified executable staged by probes/opencode-linux/fetch.sh"),
        );
        let repo = std::path::PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module"
        ))
        .join("../..");
        let (model, port) = stand_in_model(
            &repo,
            matches!(
                label,
                plan_mid_run::LABEL
                    | plan_note_undo::LABEL
                    | senders_refresh::LABEL
                    | binary_versions::LABEL
                    | "opencode2-resume-cut"
            ),
        );
        std::fs::create_dir_all(&root).unwrap();
        let (store, ledger) = crate::tests::open(&root.join("store.db"));
        let mut providers = json!({
            "model": "probe/probe",
            "enabled_providers": ["probe"],
            "provider": {"probe": {
                "npm": "@ai-sdk/openai-compatible",
                "name": "Loopback probe",
                "options": {"baseURL": format!("http://127.0.0.1:{port}/v1"), "apiKey": "fake"},
                // `probe` takes OpenCode 2's default inputs, text and images; `blind`
                // takes text alone. The launcher writes OpenCode 1's config keys, which
                // OpenCode 2 migrates: a model's input kinds are its `modalities`.
                "models": {
                    "probe": {"name": "Probe", "limit": {"context": 32768, "output": 1024}},
                    "blind": {"name": "Blind", "limit": {"context": 32768, "output": 1024},
                        "modalities": {"input": ["text"], "output": ["text"]}},
                    // `wide` holds a long window ([`wide_model`]).
                    "wide": {"name": "Wide", "limit": {"context": 1_000_000, "output": 32_000}},
                },
            }},
        });
        if claude {
            providers["enabled_providers"] = json!(["probe", "claude"]);
            providers["provider"]["claude"] = json!({
                "npm": "@ai-sdk/anthropic",
                "name": "Loopback Claude",
                "options": {"baseURL": format!("http://127.0.0.1:{port}/v1"), "apiKey": "fake"},
                "models": {
                    "claude-opus-5-5": {"name": "Opus 5.5", "limit": {"context": 32768, "output": 1024}},
                    "claude-sonnet-4-5": {"name": "Sonnet 4.5", "limit": {"context": 32768, "output": 1024}},
                    "claude-sonnet-4-6": {"name": "Sonnet 4.6", "limit": {"context": 32768, "output": 1024}},
                    "gpt-5.5": {"name": "GPT 5.5", "limit": {"context": 32768, "output": 1024}},
                },
            });
        }
        let mut config = crate::opencode2::Config {
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable,
            plugin: version.unwrap_or_else(|| repo.join("opencode2-plugin/thalamus")),
            loader,
            providers,
            hosts,
        };
        configure(&root, &mut config);
        let provider = FakeProvider::with_modules(&["aft", "prefrontal-core"]);
        provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), "Frozen OpenCode 2 system".into());
        let generation = store.epoch().max(1);
        let secrets = crate::module_secrets::Secrets::stand_in();
        let vault = vault.map(|accessor| {
            let vault = crate::vault_relay::stand_in::StandIn::new();
            RigVault {
                relay: crate::vault_relay::Relay::start(&root, vault.clone())
                    .expect("the vault relay started"),
                vault,
                accessor,
            }
        });
        let (runner, running, watcher) = Self::open(
            &store,
            &ledger,
            &config,
            &root,
            &provider,
            mc.as_ref(),
            generation,
            None,
            vault.as_ref(),
            &secrets,
        )
        .await;
        running
            .host()
            .start_server()
            .await
            .unwrap_or_else(|error| panic!("the OpenCode 2 server did not start: {error}"));
        record_steps(&root, label);
        Self {
            runner,
            running,
            provider,
            root,
            port,
            store,
            ledger,
            config,
            mc,
            vault,
            secrets,
            _model: model,
            _watcher: watcher,
            generation,
        }
    }

    /// A runner, its OpenCode 2 host and the shared server over `store`, as a module
    /// start brings them up, attaching to the shared server's holder at `generation`.
    #[allow(clippy::too_many_arguments)]
    async fn open(
        store: &Arc<cortexkit_store::SqliteStore>,
        ledger: &crate::management::SharedLedger,
        config: &crate::opencode2::Config,
        root: &std::path::Path,
        provider: &Arc<FakeProvider>,
        mc: Option<&Arc<super::test_providers::Mc>>,
        generation: u64,
        waits: Option<(std::time::Duration, std::time::Duration)>,
        vault: Option<&RigVault>,
        secrets: &crate::module_secrets::Secrets,
    ) -> (
        Arc<Runner>,
        crate::opencode2::Running,
        tokio::task::JoinHandle<()>,
    ) {
        let (runner, running, watcher) = Self::open_with_watcher(
            store, ledger, config, root, provider, mc, generation, waits, vault, secrets, true,
            false,
        )
        .await;
        (runner, running, watcher.unwrap())
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_with_watcher(
        store: &Arc<cortexkit_store::SqliteStore>,
        ledger: &crate::management::SharedLedger,
        config: &crate::opencode2::Config,
        root: &std::path::Path,
        provider: &Arc<FakeProvider>,
        mc: Option<&Arc<super::test_providers::Mc>>,
        generation: u64,
        waits: Option<(std::time::Duration, std::time::Duration)>,
        vault: Option<&RigVault>,
        secrets: &crate::module_secrets::Secrets,
        watch: bool,
        hold_run_starts: bool,
    ) -> (
        Arc<Runner>,
        crate::opencode2::Running,
        Option<tokio::task::JoinHandle<()>>,
    ) {
        let host = Arc::new(crate::opencode2::Opencode2Host::new(
            ledger.clone(),
            config.clone(),
            root,
        ));
        // As a module start does: the server's holder takes this start at the store's
        // lease epoch, and an Unknown or silent server is named on health.
        host.set_generation(generation);
        host.set_secrets(secrets.clone());
        if crate::model_facts::cached(root, &crate::catalog_trust::Checker::open(root)).is_some() {
            let config = Arc::new(crate::config::LaunchConfig {
                model_facts_enabled: true,
                opencode2: Some(config.clone()),
                ..Default::default()
            });
            host.set_compat(crate::wire::start_compat(root, config));
        } else if config.loader.is_some() || vault.is_some() {
            let mut compat = crate::holder_launch::compat::Compat::this_build();
            let mut expected: crate::holder_launch::compat::Expectation =
                crate::opencode2::launch_digests(config, vault.is_some())
                    .unwrap()
                    .into();
            expected.replace_changed_launch = config.loader.is_some();
            compat.opencode2_launch = Some((
                root.to_owned(),
                crate::opencode2::launch_facts(config, vault.is_some()).unwrap(),
            ));
            compat
                .digests
                .insert(crate::opencode2::held::HOST_ID.into(), expected);
            if vault.is_some() {
                compat.source = Some(crate::holder_launch::digest::source(
                    root,
                    Arc::new(crate::config::LaunchConfig {
                        opencode2: Some(config.clone()),
                        ..Default::default()
                    }),
                ));
            }
            host.set_compat(compat);
        }
        if let Some((hello, reask)) = waits {
            host.set_waits(hello, reask);
        }
        host.set_health(Arc::new(crate::health::Health::default()));
        if let Some(vault) = vault {
            let relay = vault.relay.hosted();
            secrets.set_relay(relay.clone());
            host.set_vault_relay(crate::vault_relay::HostVault::Relay(relay));
            if !vault.accessor {
                host.leave_out_vault_accessor();
            }
        }
        let runner = Runner::with_hosts(
            store.clone(),
            crate::high_water::test_handle(store),
            ledger.clone(),
            std::collections::BTreeMap::from([(
                crate::runner::host::OPENCODE2.to_owned(),
                host.clone() as Arc<dyn super::host::Host>,
            )]),
            Some(Arc::new(provider::Pushing {
                inner: ProviderHandle(provider.clone()),
            })),
        )
        .unwrap();
        runner
            .hold_run_starts
            .store(hold_run_starts, std::sync::atomic::Ordering::SeqCst);
        if let Some(mc) = mc {
            super::test_providers::attach_to_runner(&runner, store, mc);
        }
        if config.worker_server {
            // Before delivering a worker prompt, even during recovery, the runner must
            // list the session and its OpenCode database in the billing roots file.
            runner.enable_billing(root, None).unwrap();
        }
        let running = crate::opencode2::start(&runner, host.clone())
            .await
            .unwrap();
        // Match module startup: register both plugin endpoints before the watcher can
        // recover a session and attach to its holder.
        let watcher = watch.then(|| runner.spawn_watcher());
        (runner, running, watcher)
    }

    /// Stop the module and start it again over the same store, as a deploy does: the old
    /// server stops, a new runner and server come up, and restart recovery runs.
    async fn restart(&mut self) {
        self.restart_with_catch_up_first(false).await;
    }

    /// If `catch_up_first`, keep recovery (including the runner watcher) from attaching
    /// sessions until the driver's first catch-up, then withhold events that would
    /// otherwise schedule another driver pass.
    async fn restart_with_catch_up_first(&mut self, catch_up_first: bool) {
        self.running.shutdown().await;
        self._watcher.abort();
        let (runner, running, watcher) = Self::open_with_watcher(
            &self.store,
            &self.ledger,
            &self.config,
            &self.root,
            &self.provider,
            self.mc.as_ref(),
            self.generation,
            None,
            self.vault.as_ref(),
            &self.secrets,
            !catch_up_first,
            false,
        )
        .await;
        running
            .host()
            .start_server()
            .await
            .unwrap_or_else(|error| panic!("the OpenCode 2 server did not start: {error}"));
        if catch_up_first {
            let driver = running.driver();
            tokio::time::timeout(std::time::Duration::from_secs(30), async {
                while driver.stream_connections() == 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                }
            })
            .await
            .expect("the driver's first catch-up never ran");
            let hosted = running.host().hosted_sessions();
            assert!(
                hosted.is_empty(),
                "a binding recovered before catch-up: {hosted:?}"
            );
            tracing::info!(target: "opencode2_test", "the holder's first catch-up ran before any session reattached");
            driver.keep_stream_down(true);
        }
        runner.background_recovery().await;
        self._watcher = watcher.unwrap_or_else(|| runner.spawn_watcher());
        self.runner = runner;
        self.running = running;
    }

    /// Start the module again over the same store as a stop that keeps the hosts leaves it:
    /// the server runs on under its holder, and the new start attaches at the next
    /// generation, waiting `waits` (hello, re-ask) when given. Answers what reaching the
    /// server answered at the start.
    async fn restart_keeping_hosts(
        &mut self,
        waits: Option<(std::time::Duration, std::time::Duration)>,
    ) -> Result<(), Value> {
        self.running.host().release().await;
        self._watcher.abort();
        self.generation += 1;
        let (runner, running, watcher) = Self::open(
            &self.store,
            &self.ledger,
            &self.config,
            &self.root,
            &self.provider,
            self.mc.as_ref(),
            self.generation,
            waits,
            self.vault.as_ref(),
            &self.secrets,
        )
        .await;
        let reached = running.host().start_server().await;
        runner.background_recovery().await;
        self.runner = runner;
        self.running = running;
        self._watcher = watcher;
        reached
    }

    /// The module stops keeping its hosts and starts again as a new process would: this
    /// instance lets the server go, everything it holds is dropped, including the store and
    /// its lease and the vault relay if the rig has one, and a new runner and host come up
    /// over the store opened again from its file and the same data folder, with a relay
    /// started again there, attaching to the server's holder at the new lease's epoch.
    /// Nothing of the old instance's memory carries over. Answers the new rig and what
    /// reaching the server answered at the start.
    async fn reopened(
        self,
        waits: Option<(std::time::Duration, std::time::Duration)>,
    ) -> (Self, Result<(), Value>) {
        self.reopened_after(waits, std::time::Duration::ZERO, |_| {})
            .await
    }

    /// [`Self::reopened`], with the module away for `gap` first: the server's holder has
    /// no instance attached meanwhile and answers the plugin `503 recovering`. At the end of
    /// the gap, before the new instance starts, `while_away` is given the stand-in model's
    /// port.
    async fn reopened_after(
        self,
        waits: Option<(std::time::Duration, std::time::Duration)>,
        gap: std::time::Duration,
        while_away: impl FnOnce(u16),
    ) -> (Self, Result<(), Value>) {
        self.reopened_with(waits, gap, while_away, false).await
    }

    async fn reopened_with(
        self,
        waits: Option<(std::time::Duration, std::time::Duration)>,
        gap: std::time::Duration,
        while_away: impl FnOnce(u16),
        hold_run_starts: bool,
    ) -> (Self, Result<(), Value>) {
        let Rig {
            runner,
            running,
            provider,
            root,
            port,
            store,
            ledger,
            config,
            mc,
            vault,
            secrets,
            _model,
            _watcher,
            generation,
        } = self;
        running.host().release().await;
        _watcher.abort();
        let _ = _watcher.await;
        let (old_runner, old_host, old_ledger) = (
            Arc::downgrade(&runner),
            Arc::downgrade(running.host()),
            Arc::downgrade(&ledger),
        );
        // The daemon closes the routes the old instance opened when it goes; the push side
        // of each kept here would keep its route's forwarder, and its lane, alive. Its
        // late-results feeds end with its process.
        crate::native_tools::end_late_feeds(&ledger);
        drop((runner, running, ledger));
        // The vault relay goes with the old instance, and its plugins lose their connections.
        let vault = vault.map(
            |RigVault {
                 relay,
                 vault,
                 accessor,
             }| {
                drop(relay);
                (vault, accessor)
            },
        );
        // The store's lease is the old instance's until the last of its handles is gone.
        let old = Arc::downgrade(&store);
        drop(store);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while old.strong_count() > 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "the old instance still holds the store: {} handles, its runner {}, its host {}, its ledger {}",
                old.strong_count(),
                old_runner.strong_count(),
                old_host.strong_count(),
                old_ledger.strong_count()
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        tokio::time::sleep(gap).await;
        while_away(port);
        // The old instance's store may still be closing; its lease goes last.
        let path = root.join("store.db");
        let (store, ledger) = tokio::task::spawn_blocking(move || {
            crate::tests::open_once_let_go(&path, std::time::Duration::from_secs(30))
        })
        .await
        .unwrap();
        // A new relay starts empty; attaching the held server restores its own grant.
        let secrets = secrets.new_instance();
        secrets.prune_gone(&root).await;
        let vault = vault.map(|(vault, accessor)| RigVault {
            relay: crate::vault_relay::Relay::start(&root, vault.clone())
                .expect("the vault relay started again"),
            vault,
            accessor,
        });
        let generation = store.epoch().max(generation + 1);
        let (runner, running, watcher) = Self::open_with_watcher(
            &store,
            &ledger,
            &config,
            &root,
            &provider,
            mc.as_ref(),
            generation,
            waits,
            vault.as_ref(),
            &secrets,
            true,
            hold_run_starts,
        )
        .await;
        let reached = running.host().start_server().await;
        runner.background_recovery().await;
        let rig = Rig {
            runner,
            running,
            provider,
            root,
            port,
            store,
            ledger,
            config,
            mc,
            vault,
            secrets,
            _model,
            _watcher: watcher.unwrap(),
            generation,
        };
        (rig, reached)
    }

    /// The owner's binding for OpenCode 2 session `session` in its own project folder.
    pub(crate) fn binding(&self, session: &str) -> super::Binding {
        let project = self.root.join(format!("project-{session}"));
        std::fs::create_dir_all(&project).unwrap();
        let mut binding = owner();
        binding.identity = BindIdentity::new(crate::runner::host::OPENCODE2, session);
        binding.set_folder(&project);
        binding
    }

    pub(crate) async fn call(
        &self,
        binding: &super::Binding,
        method: &str,
        params: Value,
    ) -> Value {
        let body = json!({"method": method, "params": params}).to_string();
        // Boxed: a send's dispatch is a deep future, and a test that waits on it beside
        // other work (`sampling`) would otherwise hold it on the test thread's stack.
        let text = Box::pin(self.runner.dispatch(binding, body.as_bytes()))
            .await
            .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
        serde_json::from_str(&text).unwrap()
    }

    /// Send, replaying the send until it names its run (it answers `pending` until the
    /// run starts), then wait for that run to end and return its status.
    async fn turn(&self, binding: &super::Binding, send: Value) -> Value {
        self.turn_within(binding, send, 120).await
    }

    /// [`Self::turn`], waiting up to `seconds` for the run to start and to end.
    async fn turn_within(&self, binding: &super::Binding, send: Value, seconds: u64) -> Value {
        let run_id = self.start_run_within(binding, send, seconds).await;
        settle(&self.runner, binding, &run_id, seconds).await
    }

    async fn start_run_within(&self, binding: &super::Binding, send: Value, seconds: u64) -> Value {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(seconds);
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

    /// Every request the stand-in model received.
    pub(crate) fn captures(&self) -> Vec<Value> {
        captures_at(self.port)
    }

    /// Pause the next model response before it sends its first byte, or release it.
    pub(crate) fn model_hold(&self, hold: bool) {
        let endpoint = if hold { "hold-next" } else { "release" };
        let output = std::process::Command::new("curl")
            .args([
                "-fsS",
                &format!("http://127.0.0.1:{}/{endpoint}", self.port),
            ])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    }

    /// Every request the stand-in model received, each as its messages' JSON texts with
    /// every object's keys in the order the request carried them. [`Self::captures`]
    /// decodes the requests, which sorts every object's keys, so it can't show a change in
    /// their order.
    fn captured_messages(&self) -> Vec<Vec<String>> {
        #[derive(serde::Deserialize)]
        struct Captured {
            captures: Vec<Capture>,
        }
        #[derive(serde::Deserialize)]
        struct Capture {
            body: Body,
        }
        #[derive(serde::Deserialize)]
        struct Body {
            #[serde(default)]
            messages: Vec<Box<serde_json::value::RawValue>>,
        }
        let body = std::process::Command::new("curl")
            .args(["-s", &format!("http://127.0.0.1:{}/", self.port)])
            .output()
            .unwrap()
            .stdout;
        serde_json::from_slice::<Captured>(&body)
            .unwrap()
            .captures
            .into_iter()
            .map(|capture| {
                capture
                    .body
                    .messages
                    .iter()
                    .map(|message| message.get().to_owned())
                    .collect()
            })
            .collect()
    }

    /// Every request the stand-in model received, as it arrived: its path, its headers, and
    /// its body as JSON text with every object's keys in the order the request carried them.
    fn raw_captures(&self) -> Vec<(String, std::collections::BTreeMap<String, String>, String)> {
        #[derive(serde::Deserialize)]
        struct Captured {
            captures: Vec<Capture>,
        }
        #[derive(serde::Deserialize)]
        struct Capture {
            path: String,
            headers: std::collections::BTreeMap<String, String>,
            body: Box<serde_json::value::RawValue>,
        }
        let body = std::process::Command::new("curl")
            .args(["-s", &format!("http://127.0.0.1:{}/", self.port)])
            .output()
            .unwrap()
            .stdout;
        serde_json::from_slice::<Captured>(&body)
            .unwrap()
            .captures
            .into_iter()
            .map(|capture| (capture.path, capture.headers, capture.body.get().to_owned()))
            .collect()
    }
}

pub(crate) fn model() -> Value {
    json!({"provider": "probe", "model": "probe"})
}

/// A stand-in model with a window of 1,000,000 tokens, for a head whose compaction
/// provider's view keeps more history than `probe`'s 32,768 tokens hold. The runner never
/// sends a request over the model's usable window that the provider brought no view for,
/// so a view that is to go out as it is must fit the model, as Magic Context's views do.
fn wide_model() -> Value {
    json!({"provider": "probe", "model": "wide"})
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
pub(crate) fn plan(providers: &[&str]) -> Value {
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

async fn observe_transport_backoff(addr: std::net::SocketAddr, status: Option<u64>) {
    let label = if status.is_some() {
        "real-opencode2-cut-backoff"
    } else {
        "real-opencode2-connect-backoff"
    };
    let plugin = crate::tests::scratch::scratch(label).join("auth");
    std::fs::create_dir_all(&plugin).unwrap();
    std::fs::write(
        plugin.join("package.json"),
        r#"{"name":"backoff-auth-stand-in","private":true,"type":"module","main":"./index.mjs"}"#,
    )
    .unwrap();
    // Every retry uses the same test account, so one admission covers the run.
    std::fs::write(
        plugin.join("index.mjs"),
        r#"
export default {
  id: "backoff-auth-stand-in",
  async setup(ctx) {
    let admitted = false;
    await ctx.session.hook("http.request", async (draft) => {
      if (draft.kind !== "primary" || admitted) return;
      const handle = globalThis[Symbol.for("cortexkit.routing")]?.(draft.sessionID);
      admitted = Boolean(await handle?.accountFor({ provider: "probe", modelId: "probe" }));
    }, { providerID: "probe" });
  },
};
"#,
    )
    .unwrap();
    let rig = Rig::start_configured(
        label,
        None,
        crate::opencode2::Hosts {
            plugins: vec![plugin],
            ..Default::default()
        },
        false,
        None,
        (None, None),
        |_, config| {
            config["provider"]["probe"]["options"]["baseURL"] = json!(format!("http://{addr}/v1"));
        },
    )
    .await;
    let fake = crate::routing::tests::Fake::new();
    rig.runner
        .set_routing(crate::routing::Relay::new(fake.clone()));
    let binding = rig.binding("ses_transport_backoff");
    let run = rig
        .turn(
            &binding,
            json!({"prompt":"Say hello.", "send_id":"test", "model":model()}),
        )
        .await;
    assert_eq!(run["state"], "error", "{run}");
    assert_eq!(run["error"]["provider_code"], "provider.transport", "{run}");
    assert_eq!(run["error"]["status"].as_u64(), status, "{run}");
    let expected: &[_] = if status.is_some() {
        &["admission_started", "transient_backoff", "run_finished"]
    } else {
        &["admission_started", "run_finished"]
    };
    let observations = fake.observations(expected.len()).await;
    let kinds: Vec<_> = observations
        .iter()
        .map(|o| o["kind"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, expected, "{observations:?}");
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_refused_connect_ends_without_backoff() {
    let socket = crate::tests::model_failure::refused_socket().await;
    observe_transport_backoff(socket.local_addr().unwrap(), None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_cut_after_http_200_ends_with_backoff() {
    let endpoint = crate::tests::model_failure::CutStream::start().await;
    observe_transport_backoff(endpoint.addr, Some(200)).await;
    assert!(
        endpoint.requests() > 0,
        "no model request reached the endpoint"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_turn_ended_run_references_match_session_read() {
    use super::turn_reference_samples as samples;

    let rig = Rig::start("real-opencode2-run-references").await;
    let publisher = crate::session_events::Publisher::open(
        rig.store.clone(),
        &crate::health::Health::default(),
    )
    .unwrap();
    rig.runner.set_step_publisher(publisher.clone());
    let binding = rig.binding("ses_runreferences");
    for (number, prompt) in [(1, "Say hello."), (2, "Say goodbye.")] {
        let run = rig
            .start_run_within(
                &binding,
                json!({"prompt":prompt,"send_id":format!("turn-{number}"),"model":model()}),
                120,
            )
            .await;
        let status = settle(&rig.runner, &binding, &run, 120).await;
        assert_eq!(status["state"], "completed", "{status}");
        let page = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal":1,"limit":20}),
            )
            .await;
        let (notice, queued) = samples::turn_end(&publisher, &binding, &run).await;
        samples::assert_references(&notice, &queued, &binding, &run, &page);
        if number == 2 {
            samples::record("opencode2-turn-ended.json", &notice);
        }
    }

    let failed = rig.binding("ses_runreferencesfailed");
    let run = rig
        .start_run_within(
            &failed,
            json!({"prompt":"FAIL_TURN now.","send_id":"failed","model":model()}),
            120,
        )
        .await;
    let status = settle(&rig.runner, &failed, &run, 120).await;
    assert_eq!(status["state"], "error", "{status}");
    let (notice, _) = samples::turn_end(&publisher, &failed, &run).await;
    let body: Value = serde_json::from_str(&notice.body).unwrap();
    assert_eq!(body["outcome"], "failed", "{body}");
    assert_eq!(body["session"], failed.identity.session);
    assert!(body["start_message"].is_string(), "{body}");
    assert!(body.get("first_reply").is_none(), "{body}");
    samples::record("opencode2-turn-ended-no-reply.json", &notice);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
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
    // A session whose plan renders no tag numbers serves a reply exactly as stored, even
    // one that looks like tag notation.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "TAG_ECHO", "send_id": "probe-tag"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let read = rig
        .call(&binding, "session.read", json!({"from_ordinal": 1}))
        .await;
    assert!(
        read.to_string().contains("\u{a7}35\u{a7} ok"),
        "a reply was cleaned in a session that renders no numbers: {read}"
    );
    rig.running.shutdown().await;
}

/// Two sessions on the one server, each on its own plan: every model request carries
/// only that session's plan system text and tools (OpenCode's own built-ins never), and
/// a plan tool the model calls runs in the module through the provider that serves it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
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
        // Check the entire instruction list, including any host instructions
        // appended after the plan text on a tool continuation.
        let instructions: Vec<_> = request["body"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| matches!(m["role"].as_str(), Some("system" | "developer")))
            .map(|m| &m["content"])
            .collect();
        assert_eq!(json!(instructions), json!(["Frozen OpenCode 2 system"]));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_stores_argument_errors_with_the_plan_tool_name() {
    let loader = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../opencode2-plugin/thalamus/loader");
    for (mode, loader) in [("direct", None), ("loader", Some(loader))] {
        let rig = Rig::start_full_loader(
            &format!("oc2-invalid-{mode}"),
            None,
            Default::default(),
            false,
            None,
            loader,
        )
        .await;
        rig.provider.tool_schemas.lock().unwrap().insert(
            ("prefrontal-core".into(), "ctx_note".into()),
            json!({"type": "object", "properties": {"content": {"type": "string"}},
                "required": ["content"]}),
        );
        let mut plan = plan(&["prefrontal-core"]);
        plan["composition"]["providers"][0]["tools"] =
            json!([{"name": "ctx_note", "capabilities": []}]);
        plan["composition_digest"] = json!(
            cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"])
                .unwrap()
        );
        let binding = rig.binding("ses_invalidnote");
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "MISSING_NOTE_CONTENT", "send_id": "invalid-note",
                    "model": model(), "plan": plan}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{mode}: {status}");

        let native = native_of(&rig, &binding);
        let rows = server_api(
            &rig,
            "GET",
            &format!("/api/session/{native}/message?limit=50&order=asc"),
            None,
        );
        let tool = rows["data"]
            .as_array()
            .unwrap_or_else(|| panic!("{mode}: no stored rows: {rows}"))
            .iter()
            .filter_map(|row| row["content"].as_array())
            .flatten()
            .find(|part| part["type"] == "tool" && part["name"] == "ctx_note")
            .unwrap_or_else(|| panic!("{mode}: no stored ctx_note call: {rows}"));
        assert_eq!(tool["state"]["status"], "error", "{mode}: {tool}");
        let state = &tool["state"];
        let expected = "Invalid arguments for tool \"ctx_note\":\n- content: Missing key\n\nArguments provided:\n{}\n\nUpdate the arguments and call the tool again.";
        assert_eq!(state["error"]["message"], expected, "{mode}: {state}");
        assert!(!rig
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, body)| body["name"] == "ctx_note"));
        rig.running.shutdown().await;
    }
}

/// A plan that offers `apply_patch` and `write` but no `edit` is admitted, and the model's
/// `apply_patch` call runs in the module. The session runs on a GPT model id: OpenCode
/// 2.2.3's patch plugin
/// (`opencode.tool.patch`, removed with the other built-ins) drops a GPT session's `edit`
/// and `write`, so the plan's `write` staying on offer shows that plugin is gone.
/// OpenCode asks no permission for the call: the Thalamus plugin answers any permission
/// prompt no, and the call would then fail with that answer instead of the tool's result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_plan_without_edit_runs_its_apply_patch() {
    let rig = Rig::start_claude("real-opencode2-apply-patch").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "apply_patch".into()),
        json!({"content": [{"type": "text", "text": "PATCH_APPLIED"}]}),
    );
    let mut plan = plan(&["aft", "prefrontal-core"]);
    assert_eq!(plan["composition"]["providers"][0]["provider"], "aft");
    plan["composition"]["providers"][0]["tools"] = json!([
        {"name": "apply_patch", "capabilities": ["code.edit/v1"]},
        {"name": "bash", "capabilities": ["shell.exec/v1"]},
        {"name": "read", "capabilities": ["code.read/v1"]},
        {"name": "write", "capabilities": ["code.edit/v1"]},
    ]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    let binding = rig.binding("ses_patch");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Patch the file. CALL_TOOL:apply_patch", "send_id": "patch-1",
                "model": {"provider": "claude", "model": "gpt-5.5"}, "plan": plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");

    let requests: Vec<Value> = claude_requests(&rig)
        .into_iter()
        .filter(|request| request.to_string().contains("Patch the file."))
        .collect();
    let offering: Vec<&Value> = requests
        .iter()
        .filter(|request| !claude_tools(request).is_empty())
        .collect();
    assert!(
        !offering.is_empty(),
        "no request offered tools: {requests:?}"
    );
    for request in &offering {
        assert_eq!(request["model"], "gpt-5.5", "{request}");
        let tools = claude_tools(request);
        for name in ["apply_patch", "write"] {
            assert!(
                tools.iter().any(|tool| tool == name),
                "the plan's {name} was not offered: {tools:?}"
            );
        }
        for name in ["edit", "patch"] {
            assert!(
                !tools.iter().any(|tool| tool == name),
                "{name}, which the plan doesn't name, was offered: {tools:?}"
            );
        }
    }
    let ran = rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(module, body)| module == "aft" && body["name"] == "apply_patch")
        .count();
    assert_eq!(ran, 1, "apply_patch didn't run once in the module");
    let last = requests.last().unwrap();
    let results: Vec<String> = last["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|block| block["type"] == "tool_result")
        .map(|block| block["content"].to_string())
        .collect();
    assert_eq!(results.len(), 1, "{last}");
    assert!(
        results[0].contains("PATCH_APPLIED"),
        "the module's apply_patch result never reached the model: {}",
        results[0]
    );
    assert!(
        !last
            .to_string()
            .contains("Thalamus answers permission prompts"),
        "OpenCode asked a permission for the call: {last}"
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
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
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
    // OpenCode 2 creates the provider's child sessions itself: Setup names no other harness.
    let setup = &mc.calls_to("compaction.setup")[0];
    assert!(setup["params"].get("child_harness").is_none(), "{setup}");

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
    let accepted = call(
        provider.clone(),
        "session.apply_view",
        json!({"view": view}),
    )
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
    // The view applied at that request is read back as handed over by the provider.
    let applied = call(provider.clone(), "session.applied_view", json!({}))
        .await
        .unwrap_or_else(|refusal| panic!("session.applied_view refused: {refusal:?}"));
    assert_eq!(
        applied,
        json!({"view": view, "applied_by": "magic-context"}),
        "{applied}"
    );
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
    // A notice tells the provider how full the window is (the newest reported prompt)
    // and what the request was handed besides its messages, counted by the runner and
    // marked inexact, because OpenCode renders them into the provider's request.
    let notices = mc.calls_to("compaction.notice");
    let conditions = &notices.last().unwrap()["params"]["conditions"];
    assert!(
        conditions["last_prompt_tokens"].as_u64().unwrap_or(0) > 0,
        "{conditions}"
    );
    for counted in ["system_tokens", "tools_tokens"] {
        assert!(
            conditions[counted]["count"].as_u64().unwrap_or(0) > 0
                && conditions[counted]["exact"] == false,
            "{conditions}"
        );
    }
    // Each reply names the view it was produced under, which the view library
    // (`cortexkit-compaction-view`) needs to keep a provider's signed reasoning valid:
    // the second turn's reply was produced under view 1, the first turn's under none.
    let page = call(
        provider,
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.entries refused: {refusal:?}"));
    let replies: Vec<&Value> = page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["role"] == "assistant")
        .collect();
    assert!(replies.len() >= 2, "{page}");
    assert!(replies[0].get("generated_under").is_none(), "{page}");
    assert_eq!(
        replies.last().unwrap()["generated_under"]["version"],
        1,
        "{page}"
    );

    // A reply echoing the tag notation its request showed: OpenCode keeps it as the
    // model wrote it, and every read serves it cleaned.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "TAG_ECHO", "send_id": "compacted-3"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let host = rig.runner.host_for(&session).unwrap().clone();
    let handle = session.host.clone().unwrap();
    let rows = host.transcript(&session.key, &handle.id).await.unwrap();
    let echoed = rows
        .iter()
        .rev()
        .find(|row| row["type"] == "assistant")
        .unwrap()
        .clone();
    assert_eq!(
        echoed["content"][0]["text"], "\u{a7}35\u{a7} ok",
        "{echoed}"
    );
    let mid = echoed["id"].as_str().unwrap().to_owned();
    let reply_text = |page: &Value| -> Value {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == mid.as_str())
            .map(|entry| entry["message"]["content"][0]["text"].clone())
            .unwrap_or_else(|| panic!("{page}"))
    };
    let read = rig
        .call(&binding, "session.read", json!({"from_ordinal": 1}))
        .await;
    assert_eq!(reply_text(&read), "ok", "{read}");
    let history = rig
        .call(&binding, "session.history", json!({"limit": 50}))
        .await;
    assert_eq!(reply_text(&history), "ok", "{history}");

    // A reply stored before replies were served cleaned carries the digest of the strip
    // list's form alone: reads still accept and clean it, and the session's reseal pass
    // moves it to the cleaned form's digest.
    let legacy = super::store::transcript::digest(
        &super::store::harness_content::served_message(
            "opencode-v2",
            crate::neutral::reply_text::Cleaning::AsWritten,
            &echoed,
        )
        .unwrap(),
    );
    let cleaned = super::store::transcript::digest(
        &super::store::harness_content::served_message(
            "opencode-v2",
            crate::neutral::reply_text::Cleaning::EverySign,
            &echoed,
        )
        .unwrap(),
    );
    assert_ne!(legacy, cleaned);
    let digest_of = || -> String {
        rig.store
            .with_conn(|c| {
                c.query_row(
                    "SELECT entry_digest FROM harness_runner_entry WHERE session_ref=?1 AND mid=?2",
                    [reference.as_str(), mid.as_str()],
                    |r| r.get(0),
                )
            })
            .unwrap()
    };
    assert_eq!(
        digest_of(),
        cleaned,
        "a new reply is digested in its cleaned form"
    );
    rig.store
        .with_conn(|c| {
            c.execute(
                "UPDATE harness_runner_entry SET entry_digest=?3 WHERE session_ref=?1 AND mid=?2",
                [reference.as_str(), mid.as_str(), legacy.as_str()],
            )
            .map(drop)
        })
        .unwrap();
    let read = rig
        .call(&binding, "session.read", json!({"from_ordinal": 1}))
        .await;
    assert_eq!(reply_text(&read), "ok", "{read}");
    // The background sweep may already have checked this session; a store from before
    // this build hasn't.
    rig.store
        .with_conn(|c| {
            c.execute(
                "DELETE FROM harness_runner_resealed_replies WHERE session_ref=?1",
                [reference.as_str()],
            )
            .map(drop)
        })
        .unwrap();
    // Until the pass moves it, the reply's descriptor record is the uncleaned one, here
    // stood in for by a digest no read may serve: a blocks read describes the cleaned
    // body it serves, with the digests it keeps once the pass has moved the reply.
    rig.store
        .with_conn(|c| {
            c.execute(
                "UPDATE harness_runner_entry_media SET digest='uncleaned' WHERE session_ref=?1
                 AND ordinal=(SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND mid=?2)",
                [reference.as_str(), mid.as_str()],
            )
            .map(drop)
        })
        .unwrap();
    let blocks_digest = || {
        let rig = &rig;
        let binding = &binding;
        let mid = mid.clone();
        async move {
            let page = rig
                .call(
                    binding,
                    "session.read",
                    json!({"from_ordinal": 1, "media": "blocks"}),
                )
                .await;
            page["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["mid"] == mid.as_str())
                .map(|entry| (entry["digest"].clone(), entry["part_digests"].clone()))
                .unwrap_or_else(|| panic!("{page}"))
        }
    };
    let before = blocks_digest().await;
    assert_ne!(before.0, "uncleaned", "a read served the uncleaned record");
    rig.runner.reseal_replies(&reference, &session).await;
    assert_eq!(digest_of(), cleaned, "the reseal pass moved the reply");
    assert_eq!(
        blocks_digest().await,
        before,
        "the reply's digests changed when the pass moved it"
    );
    rig.running.shutdown().await;
}

/// On a real OpenCode 2.2.3 server, the prompt-size reading a notice carries names the
/// view its model request was rendered with: 0 for a request rendered with none, else the
/// view applied at it. A newer view, applied at a request whose reply isn't in yet,
/// doesn't change that: a notice built while that request is in flight still reports the
/// previous reply's reading and names the older view it was measured under. A provider
/// that took the reading as measured under the newer view would build another one for
/// nothing, and the next request would rewrite the prompt cache a second time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_reading_names_the_view_its_request_rendered_with() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-prompt-view", Some(mc.clone())).await;
    let binding = rig.binding("ses_promptview");
    let reference = binding.session_ref().unwrap();
    let mut managed = plan(&["prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    // The provider's own route, which reads the session and hands views over.
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let call = |method: &'static str, params: Value| {
        let runner = rig.runner.clone();
        let provider = provider.clone();
        async move {
            let body = json!({"method": method, "params": params}).to_string();
            let answer = runner
                .dispatch(&provider, body.as_bytes())
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
            serde_json::from_str::<Value>(&answer).unwrap()
        }
    };
    // A view that only puts a summary first, so it cuts nothing and asks for no marker.
    let hand_over = |version: u64| {
        let view = View::seal(
            version,
            vec![Edit::new(
                version,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec![format!("SUMMARY_{version} of what came before.")],
                    ),
                },
            )],
        );
        let accepted = call("session.apply_view", json!({"view": view}));
        async move {
            let accepted = accepted.await;
            assert_eq!(accepted["answer"], "accepted", "{accepted}");
        }
    };
    // The session's newest entry as the provider reads it.
    let newest_entry = || {
        let page = call(
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        );
        async move {
            let page = page.await;
            page["entries"]
                .as_array()
                .and_then(|entries| entries.last())
                .cloned()
                .unwrap_or_else(|| panic!("{page}"))
        }
    };

    // A request rendered with no view applied.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "prompt-view-1",
                "model": model(), "plan": managed}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let first = newest_entry().await;
    assert_eq!(first["role"], "assistant", "{first}");
    let notice = notice_where(&rig.runner, &mc, &reference, &|params| {
        params["newest"]["ordinal"] == first["ordinal"]
    })
    .await;
    assert!(
        notice["conditions"]["last_prompt_tokens"].as_u64() > Some(0),
        "{notice}"
    );
    assert_eq!(notice["conditions"]["last_prompt_view"], 0, "{notice}");

    // A request rendered with view 1.
    hand_over(1).await;
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Second turn.", "send_id": "prompt-view-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let second = newest_entry().await;
    assert_eq!(second["role"], "assistant", "{second}");
    let measured = notice_where(&rig.runner, &mc, &reference, &|params| {
        params["newest"]["ordinal"] == second["ordinal"]
    })
    .await;
    assert_eq!(measured["applied_view"]["version"], 1, "{measured}");
    assert_eq!(measured["conditions"]["last_prompt_view"], 1, "{measured}");

    // View 2 applies at the next request, which the stand-in model holds for half a
    // minute: its reply isn't in while the notice below is built.
    hand_over(2).await;
    let send = json!({"prompt": "STALL_TURN third turn.", "send_id": "prompt-view-3"});
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let run_id = loop {
        let reply = rig.call(&binding, "session.send", send.clone()).await;
        if !reply["run_id"].is_null() {
            break reply["run_id"].clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no run started: {reply}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    while !rig
        .captures()
        .iter()
        .any(|request| request["body"].to_string().contains("STALL_TURN"))
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the third request never reached the model"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    let applied = call("session.applied_view", json!({})).await;
    assert_eq!(applied["view"]["version"], 2, "{applied}");
    let stale = notice_where(&rig.runner, &mc, &reference, &|params| {
        params["applied_view"]["version"] == 2
    })
    .await;
    let prompt = newest_entry().await;
    assert_eq!(
        (prompt["role"].as_str(), &stale["newest"]["ordinal"]),
        (Some("user"), &prompt["ordinal"]),
        "the held request's reply is in: {prompt} {stale}"
    );
    assert_eq!(
        stale["conditions"]["last_prompt_tokens"], measured["conditions"]["last_prompt_tokens"],
        "{stale}"
    );
    assert_eq!(
        stale["conditions"]["last_prompt_view"], 1,
        "the reading was taken on the request rendered with view 1: {stale}"
    );

    // Once the held request's reply is in, its reading names view 2.
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let third = newest_entry().await;
    assert_eq!(third["role"], "assistant", "{third}");
    let current = notice_where(&rig.runner, &mc, &reference, &|params| {
        params["newest"]["ordinal"] == third["ordinal"]
    })
    .await;
    assert_eq!(current["conditions"]["last_prompt_view"], 2, "{current}");
    rig.running.shutdown().await;
}

/// Ask the runner for a notice of session `reference` until one that `mc`, the session's
/// compaction provider, received passes `wanted`; answers its params. A notice the
/// session's own writes started may be in flight meanwhile.
async fn notice_where(
    runner: &Runner,
    mc: &super::test_providers::Mc,
    reference: &str,
    wanted: &dyn Fn(&Value) -> bool,
) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        runner.compaction_notify(reference).await.unwrap();
        if let Some(notice) = mc
            .calls_to("compaction.notice")
            .into_iter()
            .rev()
            .map(|call| call["params"].clone())
            .find(|params| wanted(params))
        {
            return notice;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no such notice: {:?}",
            mc.calls_to("compaction.notice")
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// A step that thinks before it answers, its thinking billed only inside its output
/// tokens as Anthropic reports it (`THINK_USAGE`), so OpenCode 2 stores `reasoning: 0`.
/// The provider's page carries the step's reasoning estimate, the output less its counted
/// reply, under the family the page names: the provider weighs the kept thinking by what
/// it costs, not by its short visible text. Every notice carrying a count names the
/// family too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_pages_carry_a_steps_reasoning_estimate() {
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-reasoning-counts", Some(mc.clone())).await;
    let binding = rig.binding("ses_reasoning_counts");
    let mut managed = plan(&["prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "THINK_USAGE, then answer.", "send_id": "thinks-1",
                "model": model(), "plan": managed}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");

    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let body = json!({"method": "session.entries",
        "params": {"select": {"by": "after"}, "detail": "full"}})
    .to_string();
    let page: Value = serde_json::from_str(
        &rig.runner
            .dispatch(&provider, body.as_bytes())
            .await
            .unwrap_or_else(|refusal| panic!("session.entries refused: {refusal:?}")),
    )
    .unwrap();
    // The stand-in model's name is no line the counting rules know: o200k stands in.
    assert_eq!(page["token_family"], "o200k/1", "{page}");
    assert_eq!(page["token_family_exact"], false, "{page}");
    let step = page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry.to_string().contains("Thought it through."))
        .unwrap_or_else(|| panic!("no reply: {page}"));
    let parts = step["parts"].as_array().unwrap();
    assert!(
        parts.iter().any(|part| part["kind"] == "reasoning"
            && part["text"] == "Weigh the request before answering it."
            && part.get("tokens").is_none()),
        "the step kept its thinking, which has no count of its own: {step}"
    );
    assert_eq!(step["usage"]["output_tokens"], 400, "{step}");
    assert!(step["usage"].get("reasoning_tokens").is_none(), "{step}");
    let text: u64 = parts
        .iter()
        .filter(|part| part["kind"] == "text")
        .map(|part| {
            part["tokens"]["count"]
                .as_u64()
                .unwrap_or_else(|| panic!("an uncounted reply: {step}"))
        })
        .sum();
    assert!(text > 0, "{step}");
    assert_eq!(
        step["reasoning_tokens"],
        json!({"count": 400 - text, "measured": false}),
        "{step}"
    );

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while mc.calls_to("compaction.notice").is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no notice: {:?}",
            mc.calls.lock().unwrap()
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    let notices = mc.calls_to("compaction.notice");
    let mut counted_notices = 0;
    for notice in &notices {
        let params = &notice["params"];
        let counted = params["conditions"].get("system_tokens").is_some()
            || params["entries"].to_string().contains("\"tokens\"")
            || params["entries"].to_string().contains("reasoning_tokens");
        if counted {
            counted_notices += 1;
            assert_eq!(params["token_family"], "o200k/1", "{params}");
            assert_eq!(params["token_family_exact"], false, "{params}");
        }
    }
    assert!(
        counted_notices > 0,
        "no notice carried a count: {notices:?}"
    );
    rig.running.shutdown().await;
}

/// A provider's read naming entries from before its view's window is answered from just
/// those messages, each read from the server on its own, with the bytes reading the
/// whole transcript gives: the server serves one message as its listing does, the
/// runner's index numbers the session's messages as the mapping does, and the part
/// numbers the turns' requests recorded are the ones the whole transcript gives. On a
/// session moved in from another host, the move's cut keeps the positional numbers its
/// first request here recorded, below its provider's checkpoint.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_reads_before_the_window_answer_as_the_whole_transcript() {
    use cortexkit_role_compaction::view::{Edit, EditOp, View};
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-before-window", Some(mc.clone())).await;
    let binding = rig.binding("ses_beforewindow0001");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let prompts = [
        "First turn.",
        "TOOL_TURN, then answer.",
        "Third turn.",
        "TOOL_TURN, then answer again.",
        "Fifth turn.",
    ];
    for (n, prompt) in prompts.iter().enumerate() {
        let mut send = json!({"prompt": prompt, "send_id": format!("before-window-{n}")});
        if n == 0 {
            send["model"] = model();
            send["plan"] = managed.clone();
        }
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let page = rig
        .call(
            &provider,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        )
        .await;
    let all = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"))
        .clone();
    // A view whose cut keeps the newest two entries; the next turn applies it.
    let through = all[all.len() - 3]["mid"].as_str().unwrap().to_owned();
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: through.clone(),
            },
        )],
    );
    let accepted = rig
        .call(&provider, "session.apply_view", json!({"view": view}))
        .await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "After the cut.", "send_id": "before-window-cut"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let compaction = rig.runner.compaction().unwrap();
    let base = compaction
        .sessions
        .window_base(&reference)
        .unwrap()
        .expect("the view's cut starts a window");
    assert_eq!(base.through, through, "{base:?}");

    // A step that called a tool, before the window, and the numbers of its parts.
    let before: Vec<&Value> = all
        .iter()
        .filter(|entry| entry["ordinal"].as_u64().unwrap() <= base.ordinal)
        .collect();
    let tool_step = before
        .iter()
        .find(|entry| entry["role"] == "assistant" && entry.to_string().contains("call_probe"))
        .unwrap_or_else(|| panic!("no tool step before the window: {page}"));
    let step_mid = tool_step["mid"].as_str().unwrap();
    let tags: Vec<u64> = tool_step["parts"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|part| part["tag"].as_u64())
        .collect();
    assert!(!tags.is_empty(), "{tool_step}");
    let read = |select: Value| json!({"select": select, "detail": "full"});
    let calls = [
        (
            "the cut message, as a provider's setup reads it",
            json!({"select": {"by": "mids", "mids": [through]}, "detail": "compact"}),
        ),
        (
            "a page from the cut on, as a provider's setup reads it",
            json!({"select": {"by": "after", "after_ordinal": base.ordinal - 1},
                "detail": "compact", "max_bytes": 512 << 10}),
        ),
        (
            "one message",
            read(json!({"by": "mids", "mids": [step_mid]})),
        ),
        (
            "several messages",
            read(json!({"by": "mids", "mids": [before[0]["mid"], step_mid, through]})),
        ),
        ("part numbers", read(json!({"by": "tags", "tags": tags}))),
        (
            "a page from the first entry",
            read(json!({"by": "after", "limit": 3})),
        ),
        (
            "a page across the cut",
            read(json!({"by": "after", "after_ordinal": base.ordinal - 2, "limit": 4})),
        ),
    ];
    for (label, params) in calls {
        read_as_the_whole_transcript(&rig, &provider, label, params).await;
    }

    // A session moved in from another host: this session's messages, imported as a new
    // session whose first turn here renders its whole history numbered by position, and
    // records those numbers. Then its provider's first view arrives, cutting through the
    // moved history's newest reply with a numbering checkpoint far above its positional
    // numbers, as on production. The provider's setup reads at that cut answer as the
    // whole transcript does, beside the window's own read.
    let native = rig
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    let listed = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=100"),
        None,
    );
    // The server's own compaction marker stays behind, so the moved session's first turn
    // renders its whole history.
    let rows: Vec<Value> = listed["data"]
        .as_array()
        .unwrap_or_else(|| panic!("{listed}"))
        .iter()
        .filter(|row| row["type"] != "compaction")
        .cloned()
        .collect();
    let moved_id = "ses_beforewindowmoved";
    let mut copied = Value::Array(rows.clone());
    replace_strings(&mut copied, &native, moved_id);
    // Message ids are unique across the server: the copies get their own, of the same
    // length.
    for row in &rows {
        let old = row["id"].as_str().unwrap();
        replace_strings(&mut copied, old, &format!("{}MV", &old[..old.len() - 2]));
    }
    let mut info = server_api(
        &rig,
        "POST",
        "/api/session",
        Some(&json!({"location": {"directory": rig.root.join(format!("project-{moved_id}"))}})),
    )["data"]
        .clone();
    info["id"] = json!(moved_id);
    let imported = server_api(
        &rig,
        "POST",
        "/api/experimental/session/import",
        Some(&json!({"info": info, "messages": copied})),
    );
    assert_eq!(imported["data"]["id"], json!(moved_id), "{imported}");
    let moved = rig.binding(moved_id);
    let started = rig
        .call(
            &moved,
            "harness.host_start",
            json!({"send_id": "moved-start", "plan": managed, "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        &moved,
        "session.adopt",
        json!({"send_id": "moved-adopt", "plan": managed}),
    )
    .await;
    let status = rig
        .turn(
            &moved,
            json!({"prompt": "First turn here.", "send_id": "moved-1"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let mut moved_provider = moved.clone();
    moved_provider.role_versions = provider.role_versions.clone();
    moved_provider.principal = provider.principal.clone();
    let page = rig
        .call(
            &moved_provider,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        )
        .await;
    let newest_moved = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"))
        .iter()
        .rfind(|entry| {
            entry["role"] == "assistant" && entry["mid"].as_str().unwrap().ends_with("MV")
        })
        .unwrap_or_else(|| panic!("no moved reply: {page}"))
        .clone();
    let moved_through = newest_moved["mid"].as_str().unwrap().to_owned();
    let positional = highest_tag(&newest_moved);
    let checkpoint = positional + 10_000;
    let moved_view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: moved_through.clone(),
            },
        )],
    );
    let folder = rig.root.join("moved-views");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(
        folder.join(format!("{moved_id}.json")),
        serde_json::to_vec(&json!({"view": moved_view, "tag_checkpoint": checkpoint})).unwrap(),
    )
    .unwrap();
    super::test_providers::attach_with_moved_views(&rig.runner, &rig.store, &mc, Some(folder));
    let status = rig
        .turn(
            &moved,
            json!({"prompt": "Second turn here.", "send_id": "moved-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let base = rig
        .runner
        .compaction()
        .unwrap()
        .sessions
        .window_base(&moved.session_ref().unwrap())
        .unwrap()
        .expect("the moved view's cut starts a window");
    assert_eq!(base.through, moved_through, "{base:?}");
    assert_eq!(base.checkpoint, checkpoint, "{base:?}");
    let calls = [
        (
            "the move's cut, as a provider's setup reads it",
            json!({"select": {"by": "mids", "mids": [moved_through]}, "detail": "compact"}),
        ),
        (
            "a page from the move's cut on, as a provider's setup reads it",
            json!({"select": {"by": "after", "after_ordinal": base.ordinal - 1},
                "detail": "compact", "max_bytes": 512 << 10}),
        ),
    ];
    for (label, params) in calls {
        let answer = read_as_the_whole_transcript(&rig, &moved_provider, label, params).await;
        let cut = answer["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == moved_through.as_str())
            .unwrap_or_else(|| panic!("{label}: {answer}"));
        assert_eq!(
            highest_tag(cut),
            positional,
            "{label}: the move's cut keeps its positional numbers"
        );
    }
    rig.running.shutdown().await;
}

/// The highest part number entry `entry` carries, as a read serves it.
fn highest_tag(entry: &Value) -> u64 {
    entry["parts"]
        .as_array()
        .unwrap_or_else(|| panic!("{entry}"))
        .iter()
        .filter_map(|part| part["tag"].as_u64())
        .max()
        .unwrap_or_else(|| panic!("no numbered part: {entry}"))
}

/// Native scenario forks preserve frozen numbering and exclude copied usage before
/// the operator receives their ids; adopting and sending to one leaves its siblings alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_scenario_copies_keep_numbering_and_isolate_turns() {
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-scenario-copies", Some(mc)).await;
    rig.runner.enable_billing(&rig.root, None).unwrap();
    let original = rig.binding("ses_scenario_original");
    let mut managed = plan(&["prefrontal-core"]);
    managed["compaction_item"] = json!({"provider":"magic-context", "preset":"head"});
    for (send_id, prompt) in [
        ("frozen-1", "TOOL_TURN then reply."),
        ("frozen-2", "Another frozen turn."),
    ] {
        let status = rig
            .turn(
                &original,
                json!({"send_id": send_id, "prompt": prompt,
            "model": model(), "plan": managed}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let native = rig
        .runner
        .session(&original.session_ref().unwrap())
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    let rows = |id: &str| {
        server_api(
            &rig,
            "GET",
            &format!("/api/session/{id}/message?order=asc&limit=100"),
            None,
        )["data"]
            .clone()
    };
    let frozen = rows(&native);
    assert!(
        frozen.as_array().unwrap().iter().any(|row| row["content"]
            .as_array()
            .is_some_and(|content| content.iter().any(|part| part["type"] == "tool"))),
        "no tool call: {frozen}"
    );
    let roots = || -> Value {
        serde_json::from_slice(
            &std::fs::read(rig.root.join("opencode-sessions/roots.json")).unwrap(),
        )
        .unwrap()
    };
    let item = |id: &str| -> Value {
        roots()["roots"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|root| root["sessions"].as_array().into_iter().flatten())
            .find(|item| item["session"] == id)
            .unwrap_or_else(|| panic!("no billing item for {id}"))
            .clone()
    };
    let mut copies = Vec::new();
    let mut boundaries = Vec::new();
    for _ in 0..2 {
        let body = json!({"method":"scenario.copy", "params":{"session": native}}).to_string();
        let reply = crate::scenario_copy::serve(
            Some(&rig.runner),
            Some(&subc_protocol::Principal::Direct),
            false,
            body.as_bytes(),
        )
        .await
        .unwrap();
        let id = reply["session_id"].as_str().unwrap().to_owned();
        assert_ne!(id, native);
        assert!(!copies.contains(&id));
        let database = rig.root.join("opencode2-server/data/opencode/opencode.db");
        let (count, through) = crate::scenario_copy::copied_rows(&database, &id).unwrap();
        assert_eq!(reply["messages"], json!(count));
        assert_eq!(count as usize, frozen.as_array().unwrap().len());
        let published = item(&id);
        assert_eq!(
            published["imported_through_seq"],
            json!(through),
            "reply preceded billing: {published}"
        );
        assert_eq!(published["owner_principal"], crate::MODULE_ID);
        boundaries.push(through);
        copies.push(id);
    }
    rig.runner.publish_billing(None).unwrap();
    let signature = |rows: &Value| {
        rows.as_array()
            .unwrap()
            .iter()
            .map(|row| json!([row["type"], row["text"], row["content"]]))
            .collect::<Vec<_>>()
    };
    let mut bindings = Vec::new();
    let mut numbered = Vec::new();
    for (index, id) in copies.iter().enumerate() {
        assert_eq!(signature(&rows(id)), signature(&frozen));
        assert_eq!(item(id)["imported_through_seq"], json!(boundaries[index]));
        let binding = rig.binding(id);
        let started = rig
            .call(
                &binding,
                "harness.host_start",
                json!({"send_id":"copy-start", "plan":managed, "model":model()}),
            )
            .await;
        assert_eq!(started["started"], true, "{started}");
        rig.call(
            &binding,
            "session.adopt",
            json!({"send_id":"copy-adopt", "plan":managed}),
        )
        .await;
        assert_eq!(item(id)["owner_principal"], "prefrontal-core");
        assert_eq!(item(id)["imported_through_seq"], json!(boundaries[index]));
        let mut provider = binding.clone();
        provider.principal = Some(subc_protocol::Principal::Reserved {
            module_id: "magic-context".into(),
        });
        provider.role_versions = Some(std::collections::BTreeMap::from([(
            "compaction-runner".into(),
            "v1".into(),
        )]));
        let mut after = 0;
        let mut parts = Vec::new();
        loop {
            let page = rig.call(&provider, "session.entries", json!({"select":{"by":"after", "after_ordinal":after,"limit":2}, "detail":"full"})).await;
            let entries = page["entries"]
                .as_array()
                .unwrap_or_else(|| panic!("{page}"));
            if entries.is_empty() {
                break;
            }
            for entry in entries {
                after = entry["ordinal"].as_u64().unwrap();
                for part in entry["parts"].as_array().into_iter().flatten() {
                    if part["tag"].is_number() {
                        parts.push(json!([part["tag"], part["kind"], part["text"]]));
                    }
                }
            }
        }
        assert!(!parts.is_empty(), "no numbered history");
        numbered.push(parts);
        bindings.push(binding);
    }
    assert_eq!(numbered[0], numbered[1]);
    let untouched = rows(&copies[1]);
    let status = rig
        .turn(
            &bindings[0],
            json!({"send_id":"copy-next", "prompt":"Only this copy advances."}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rows(&native), frozen, "the source changed");
    assert_eq!(rows(&copies[1]), untouched, "the sibling changed");
    let (count, through) = crate::scenario_copy::copied_rows(
        &rig.root.join("opencode2-server/data/opencode/opencode.db"),
        &copies[0],
    )
    .unwrap();
    assert!(count as usize > frozen.as_array().unwrap().len());
    assert!(through > boundaries[0]);
    assert_eq!(
        item(&copies[0])["imported_through_seq"],
        json!(boundaries[0])
    );
    rig.running.shutdown().await;
}

/// The answer `provider`'s read `params` gets: from one read of its session's window
/// transcript and nothing more of the transcript, with the bytes reading the whole
/// transcript gives.
async fn read_as_the_whole_transcript(
    rig: &Rig,
    provider: &super::Binding,
    label: &str,
    params: Value,
) -> Value {
    use std::sync::atomic::Ordering;
    let reference = provider.session_ref().unwrap();
    // The counter is the runner's, not this call's: a turn that just ended still sends
    // its compaction notice in the background, and that notice reads the transcript too.
    // Wait until no read has started for a second, so the count below is this call's.
    let mut reads = rig.runner.transcript_reads.load(Ordering::Relaxed);
    let settled_by = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let now = rig.runner.transcript_reads.load(Ordering::Relaxed);
        if now == reads {
            break;
        }
        assert!(
            std::time::Instant::now() < settled_by,
            "{label}: the session's background transcript reads never stopped"
        );
        reads = now;
    }
    let answer = rig.call(provider, "session.entries", params.clone()).await;
    assert_eq!(
        rig.runner.transcript_reads.load(Ordering::Relaxed) - reads,
        1,
        "{label}: read more than the window's transcript"
    );
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let facts = rig
        .runner
        .compaction_facts(&session)
        .await
        .unwrap()
        .unwrap();
    let (_, entries, _) = rig
        .runner
        .whole_transcript(&reference, &session)
        .await
        .unwrap();
    let whole = rig
        .runner
        .compaction()
        .unwrap()
        .sessions
        .serve(
            &reference,
            &facts,
            &facts.provider,
            "session.entries",
            params,
            &entries,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        answer["entries"].as_array().is_some_and(|e| !e.is_empty()),
        "{label}: {answer}"
    );
    assert_eq!(
        serde_json::to_string(&answer).unwrap(),
        serde_json::to_string(&whole).unwrap(),
        "{label}: the answer isn't the whole transcript's"
    );
    answer
}

mod view_window;

/// How core starts a fresh head: `harness.host_start` applies the plan under the session
/// id core chose, creating that session on the shared server with no message and no run;
/// `session.adopt` confirms the plan; the first turn is a later plain send.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_head_starts_without_a_turn_and_takes_its_first_send() {
    let rig = Rig::start("real-opencode2-host-start").await;
    let binding = rig.binding("ses_corechosenhead0001");
    // The module serving OpenCode 2 describes what OpenCode 2 sessions get.
    let described = rig.call(&binding, "role.describe", json!({})).await;
    let mut expected = super::describe_opencode2();
    let version = binary_versions::executable_version(&rig.config.executable);
    if thalamus_harness_opencode::host::sends_persistent_reasoning(&version) {
        expected = super::with_persistent_reasoning(expected);
    }
    assert_eq!(described, expected);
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_start_requires_an_existing_project_root() {
    let rig = Rig::start("real-opencode2-missing-project").await;
    let id = "ses_missingproject001";
    let binding = rig.binding(id);
    let project = binding.project_root().unwrap();
    std::fs::remove_dir(project).unwrap();
    let start = json!({"send_id":"start-1", "plan":plan(&["prefrontal-core"]), "model":model()});
    let body = json!({"method":"harness.host_start", "params":start}).to_string();
    let refusal = Box::pin(rig.runner.dispatch(&binding, body.as_bytes()))
        .await
        .expect_err("a start in a missing project folder must be refused");
    assert_eq!(refusal.code, "invalid_params");
    assert_eq!(
        refusal.message,
        "the folder the route's scope names doesn't exist"
    );
    assert_eq!(
        refusal.detail,
        Some(json!({"field":"scope", "problem":"workdir_missing", "path":project}))
    );
    assert!(rig
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .is_none());
    let on_server = || server_api(&rig, "GET", &format!("/api/session/{id}"), None)["data"].clone();
    assert!(
        on_server().is_null(),
        "the refused session exists on the server"
    );

    std::fs::create_dir(project).unwrap();
    let started = rig
        .call(&binding, "harness.host_start", start.clone())
        .await;
    assert_eq!(started["started"], true, "{started}");
    assert_eq!(on_server()["id"], id);

    // Use the same project so its model catalog was read before the folder was removed.
    let existing_id = "ses_existingproject001";
    let mut existing = binding.clone();
    existing.identity = BindIdentity::new(crate::runner::host::OPENCODE2, existing_id);
    let seeded = server_api(
        &rig,
        "POST",
        "/api/session",
        Some(&json!({"id":existing_id, "location":{"directory":project},
            "model":{"providerID":"probe", "id":"probe"}})),
    );
    assert_eq!(seeded["data"]["id"], existing_id, "{seeded}");
    let reference = existing.session_ref().unwrap();
    assert!(rig.runner.session(&reference).unwrap().is_none());
    std::fs::remove_dir_all(project).unwrap();
    let attached = rig.call(&existing, "harness.host_start", start).await;
    assert_eq!(attached["started"], true, "{attached}");
    let adoption = rig
        .call(
            &existing,
            "session.adopt",
            json!({"send_id":"adopt-1", "plan":plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(
        adoption["applied_plan_digest"],
        attached["applied_plan_digest"]
    );
    assert_eq!(native_of(&rig, &existing), existing_id);
    rig.running.shutdown().await;
}

/// A start refused after the shared server created the head's session (a refusal decided
/// once host work began) deletes that session: neither the runner nor the server holds
/// it, and the next start of the same session creates it afresh. A session the server
/// already held when the start came (a head moved in with its history) is left as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_start_refused_after_launch_leaves_no_session_it_created() {
    let rig = Rig::start("real-opencode2-refused-start").await;
    let start = json!({"send_id": "start-1", "plan": plan(&["prefrontal-core"]), "model": model()});
    let refused_start = |binding: &super::Binding| {
        let body = json!({"method": "harness.host_start", "params": start}).to_string();
        let runner = rig.runner.clone();
        let binding = binding.clone();
        async move {
            super::send::refuse_after_launch(&binding.session_ref().unwrap());
            runner
                .dispatch(&binding, body.as_bytes())
                .await
                .expect_err("the start is refused after its launch")
        }
    };
    let on_server =
        |id: &str| server_api(&rig, "GET", &format!("/api/session/{id}"), None)["data"].clone();

    let fresh = rig.binding("ses_refusedstartfresh1");
    let refused = refused_start(&fresh).await;
    assert_eq!(refused.code, "transient", "{refused:?}");
    assert!(rig
        .runner
        .session(&fresh.session_ref().unwrap())
        .unwrap()
        .is_none());
    let left = on_server("ses_refusedstartfresh1");
    assert!(
        left.is_null(),
        "the refused start's session is still on the server: {left}"
    );
    let started = rig.call(&fresh, "harness.host_start", start.clone()).await;
    assert_eq!(started["started"], true, "{started}");
    assert_eq!(
        on_server("ses_refusedstartfresh1")["id"],
        "ses_refusedstartfresh1"
    );

    let moved = rig.binding("ses_refusedstartmoved1");
    let directory = moved.project_root().unwrap().to_string_lossy().into_owned();
    server_api(
        &rig,
        "POST",
        "/api/session",
        Some(&json!({"id": "ses_refusedstartmoved1", "location": {"directory": directory}})),
    );
    assert_eq!(
        on_server("ses_refusedstartmoved1")["id"],
        "ses_refusedstartmoved1"
    );
    let refused = refused_start(&moved).await;
    assert_eq!(refused.code, "transient", "{refused:?}");
    assert_eq!(
        on_server("ses_refusedstartmoved1")["id"],
        "ses_refusedstartmoved1",
        "a session the server held before the start was deleted"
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
    for declared in [
        "retract_own_send",
        "live_events",
        "max_steps",
        "max_output_tokens",
        "no_tools",
        "message_senders",
        "call_identity",
        "attachments",
        "media_only_send",
        "media_refs",
        "output_refs",
        "notices",
        "message_marks",
        "history_intake",
        "call_yield",
        "notice_yield",
        "stop_all",
        // Each finished step's live hint (`runner::step_events`).
        "step_events",
        // The runner holds every routing admission of its runs and reports what blocks
        // them itself (`crate::routing::Relay`).
        "admission_reports",
        // A run's calls listed with their keys, outcomes and stored result sizes.
        "run_tool_calls",
        // A send's per-run result schema, submitted through `submit_result` or read from
        // the final text, with calls emitted after the submit answered skipped.
        "structured_output",
        "submit_streamed_siblings",
        // What a run waits for, a call its provider holds included, and that call giving
        // way to a message.
        "held_calls",
        "run_awaits",
        "held_release",
        "scope_end_wait",
    ] {
        assert!(
            capabilities.iter().any(|c| c == declared),
            "lacks {declared}"
        );
    }
    assert_eq!(
        value["step_events"],
        json!({"granularity": "per_completed_step", "history_key": "harness"})
    );
    assert_eq!(
        value["delivery_order_modes"],
        json!(["tool_result", "turn_system_cleared", "steer", "idle_start"])
    );
    assert_eq!(value["extensions"], json!([super::HOST_START_EXTENSION]));
}

/// A plan change on a running OpenCode 2 session: the owner narrows its tools with an
/// `immediately` refresh, the change is put in effect at the next run's first model
/// request once the plugin confirms it, and that request offers only the new plan's
/// tools, with no server restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_no_surface_refresh_changes_no_request_bytes() {
    let mut requests = Vec::new();
    for refresh in [false, true] {
        let rig = Rig::start(if refresh {
            "no-surface-refresh"
        } else {
            "no-surface-control"
        })
        .await;
        let binding = rig.binding("ses_no_surface");
        let plan = plan(&["aft", "prefrontal-core"]);
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "FIRST_NO_SURFACE", "send_id": "first",
            "model": model(), "plan": plan.clone()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        if refresh {
            let reply = rig
                .call(
                    &binding,
                    "session.refresh",
                    json!({
                        "plan": plan, "policy": "on_prefix_rebuild", "generation": 1
                    }),
                )
                .await;
            assert_eq!(reply["accepted_generation"], 1, "{reply}");
            assert_eq!(reply["applies_from_next_run"], true, "{reply}");
            let baseline = rig.call(&binding, "session.baseline", json!({})).await;
            assert_eq!(baseline["baseline"]["applied_generation"], 0, "{baseline}");
        }
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "SECOND_NO_SURFACE", "send_id": "second"}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let baseline = rig.call(&binding, "session.baseline", json!({})).await;
        assert_eq!(
            baseline["baseline"]["applied_generation"],
            u64::from(refresh),
            "{baseline}"
        );
        let reference = binding.session_ref().unwrap();
        let session = rig.runner.session(&reference).unwrap().unwrap();
        assert!(session.change.notes.is_empty());
        assert!(!session.change.ride_due);
        assert!(rig.runner.stored_floor(&reference).is_none());
        requests.push(
            rig.raw_captures()
                .into_iter()
                .map(|(path, _, body)| (path, body))
                .collect::<Vec<_>>(),
        );
        rig.running.shutdown().await;
    }
    assert_eq!(requests[0].len(), 2, "one request per turn");
    assert_eq!(
        requests[1], requests[0],
        "a no-surface refresh changed the provider's request bytes"
    );
}

/// Published hints distinguish a tools-only refresh from a system-only refresh.
/// A new generation carrying identical content must not invent either rewrite cause.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_step_cause_digests_follow_plan_content() {
    use cortexkit_role_llm_runner::step_events::decode_step_finished;
    let rig = Rig::start("real-opencode2-step-causes").await;
    let publisher = crate::session_events::Publisher::open(
        rig.store.clone(),
        &crate::health::Health::default(),
    )
    .unwrap();
    rig.runner.set_step_publisher(publisher.clone());
    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Frozen cause system".into());
    let binding = rig.binding("ses_causes");
    let full = plan(&["aft", "prefrontal-core"]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Cause before.", "send_id": "before", "model": model(), "plan": full}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let changed_tools = without_tool(full, "bash");
    for generation in 1..=3 {
        if generation == 2 {
            rig.provider
                .texts
                .lock()
                .unwrap()
                .insert("prefrontal-core".into(), "Changed cause system".into());
        }
        let refresh =
            json!({"plan": changed_tools, "policy": "immediately", "generation": generation});
        let reply = rig.call(&binding, "session.refresh", refresh).await;
        assert_eq!(reply["accepted_generation"], generation, "{reply}");
        let status = rig.turn(&binding, json!({"prompt": format!("Cause generation {generation}."), "send_id": format!("after-{generation}")})).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let queued = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        publisher.pending_for_test(12),
    )
    .await
    .expect("four turns' published notices");
    let hints: Vec<_> = queued
        .iter()
        .filter(|notice| notice.event_name == crate::session_events::STEP_FINISHED)
        .map(|notice| {
            let subject = notice.subject_for("synthetic", crate::MODULE_ID).unwrap();
            decode_step_finished(&subject, notice.body.as_bytes()).unwrap()
        })
        .collect();
    assert_eq!(hints.len(), 4, "{hints:?}");
    assert!(
        hints.iter().all(|hint| hint.tools_digest.is_some()
            && hint.system_digest.is_some()
            && hint.view_version == Some(0)),
        "{hints:?}"
    );
    assert_ne!(
        hints[0].tools_digest, hints[1].tools_digest,
        "tools-only change"
    );
    assert_eq!(
        hints[0].system_digest, hints[1].system_digest,
        "tools-only change"
    );
    assert_eq!(
        hints[1].tools_digest, hints[2].tools_digest,
        "system-only change"
    );
    assert_ne!(
        hints[1].system_digest, hints[2].system_digest,
        "system-only change"
    );
    assert_eq!(
        hints[2].tools_digest, hints[3].tools_digest,
        "identical content in a new generation"
    );
    assert_eq!(
        hints[2].system_digest, hints[3].system_digest,
        "identical content in a new generation"
    );
    let requests = rig.captures();
    let last_with = |marker: &str| {
        requests
            .iter()
            .rev()
            .find(|request| request["body"]["messages"].to_string().contains(marker))
            .unwrap()
    };
    assert!(offered(&requests[0]).iter().any(|name| name == "bash"));
    assert!(!offered(last_with("Cause generation 1."))
        .iter()
        .any(|name| name == "bash"));
    assert!(requests[0]["body"]
        .to_string()
        .contains("Frozen cause system"));
    assert!(last_with("Cause generation 3.")["body"]
        .to_string()
        .contains("Changed cause system"));
    rig.running.shutdown().await;
}

/// A session admitted without a compaction provider gains one by `session.refresh`
/// (compaction contract W2.5). The provider may not call the runner while the change
/// waits. The change applies at the next run's start, whose first model request sends
/// Setup to the provider for the history already there and goes out with that history
/// unreduced; a view the provider then hands over renders on a later step.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_refresh_adds_a_compaction_provider() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-compaction-added", Some(mc.clone())).await;
    let binding = rig.binding("ses_compactionadded");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "UNCOMPACTED_TURN before the provider.", "send_id": "added-1",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(
        mc.calls_to("compaction.setup").is_empty() && mc.calls_to("compaction.notice").is_empty(),
        "a session without a compaction provider called one: {:?}",
        mc.calls.lock().unwrap()
    );

    let mut managed = plan(&["prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": managed, "policy": "immediately", "generation": 1}),
        )
        .await;
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let call = |method: &'static str, params: Value| {
        let runner = rig.runner.clone();
        let provider = provider.clone();
        async move {
            let body = json!({"method": method, "params": params}).to_string();
            runner
                .dispatch(&provider, body.as_bytes())
                .await
                .map(|text| serde_json::from_str::<Value>(&text).unwrap())
        }
    };
    let entries = json!({"select": {"by": "after"}, "detail": "full"});
    // The applied plan still names no provider.
    let refused = call("session.entries", entries.clone()).await.unwrap_err();
    assert_eq!(refused.code, "compaction_not_permitted", "{refused:?}");
    assert_eq!(
        refused.detail,
        Some(json!({"reason": "no_compaction_item"}))
    );

    let status = rig
        .turn(
            &binding,
            json!({"prompt": "COMPACTED_TURN under the provider.", "send_id": "added-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    let setups = mc.calls_to("compaction.setup");
    assert_eq!(setups.len(), 1, "{:?}", mc.calls.lock().unwrap());
    assert_eq!(setups[0]["params"]["preset"], "head", "{setups:?}");
    assert!(
        setups[0]["params"]["newest"].is_object(),
        "Setup didn't name the history already there: {setups:?}"
    );
    // With no view yet, the request carries the history from before the provider whole.
    let requests = rig.captures();
    let second = requests
        .iter()
        .find(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("COMPACTED_TURN under the provider.")
        })
        .expect("the model got the second turn");
    assert!(
        second["body"]["messages"]
            .to_string()
            .contains("UNCOMPACTED_TURN before the provider."),
        "the history from before the provider is missing: {second}"
    );

    // The provider reads the history from before it and hands a view over.
    let page = call("session.entries", entries)
        .await
        .unwrap_or_else(|refusal| panic!("session.entries refused: {refusal:?}"));
    let listed = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"));
    assert_eq!(listed[0]["ordinal"], 1, "{page}");
    assert!(listed[0].to_string().contains("UNCOMPACTED_TURN"), "{page}");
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
    let accepted = call("session.apply_view", json!({"view": view}))
        .await
        .unwrap_or_else(|refusal| panic!("session.apply_view refused: {refusal:?}"));
    assert_eq!(accepted["answer"], "accepted", "{accepted}");

    let status = rig
        .turn(
            &binding,
            json!({"prompt": "THIRD_TURN after the summary.", "send_id": "added-3"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let third = rig
        .captures()
        .into_iter()
        .find(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("THIRD_TURN after the summary.")
        })
        .expect("the model got the third turn");
    let messages = third["body"]["messages"].as_array().unwrap();
    let first_turn = messages
        .iter()
        .position(|message| message["role"] != "system")
        .unwrap();
    assert!(
        messages[first_turn].to_string().contains("SUMMARY_MARKER"),
        "the view's summary isn't the first message: {messages:?}"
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
/// answers every other tool as before, and the system text stays as it was.
fn without_tool(mut plan: Value, name: &str) -> Value {
    for provider in plan["composition"]["providers"].as_array_mut().unwrap() {
        if let Some(tools) = provider["tools"].as_array_mut() {
            tools.retain(|tool| tool["name"] != name);
        }
    }
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

/// A captured Anthropic Messages request with the prompt-cache breakpoints taken out:
/// OpenCode moves them to the newest messages on each request, which the provider's
/// cache allows, so they are not part of what has to stay the same.
fn without_breakpoints(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .filter(|(key, _)| key.as_str() != "cache_control")
                .map(|(key, value)| (key.clone(), without_breakpoints(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(without_breakpoints).collect()),
        other => other.clone(),
    }
}

/// The Anthropic Messages requests the stand-in received.
fn claude_requests(rig: &Rig) -> Vec<Value> {
    rig.captures()
        .into_iter()
        .filter(|capture| {
            capture["path"]
                .as_str()
                .is_some_and(|p| p.ends_with("/messages"))
        })
        .map(|capture| without_breakpoints(&capture["body"]))
        .collect()
}

fn assert_photo_replay_completed(rig: &Rig, status: &Value, prompt: &str) {
    assert_eq!(
        status["state"],
        "completed",
        "{status}; provider request: {}",
        rig.captures()
            .into_iter()
            .rev()
            .find(|capture| capture["body"]["messages"].to_string().contains(prompt))
            .map_or(Value::Null, |capture| capture["body"].clone())
    );
}

/// The tool names an Anthropic Messages request offered, sorted.
fn claude_tools(request: &Value) -> Vec<String> {
    let mut names: Vec<String> = request["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
        .collect();
    names.sort();
    names
}

/// The indexes of a request's messages holding `text`.
fn holding(request: &Value, text: &str) -> Vec<usize> {
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .filter(|(_, message)| message.to_string().contains(text))
        .map(|(index, _)| index)
        .collect()
}

const SYSTEM_NOTE: &str = "From now on you review changes; you no longer build them.";

/// Whether a request carries the gate's refusal of a `bash` call as that call's tool
/// result: the contract's removal sentence, as OpenCode words a failed tool's result.
fn bash_refused(request: &Value) -> bool {
    request["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|block| block["type"] == "tool_result")
        .any(|block| {
            let text = block["content"].to_string();
            text.contains("bash") && text.contains("is no longer available. Do not call it.")
        })
}

/// A plan change under `notes_until_rebuild` on real OpenCode 2.2.3, to Claude Opus 5.5
/// over Anthropic Messages (llm-runner `plan_notes`). The next run's requests keep the
/// old system text and tools byte for byte, and carry the owner's note as a system
/// message right after the run's prompt; the removed tool is refused with the contract's
/// sentence. Later runs, and a module restart, keep the note where it was with the same
/// bytes. A flush is the reconcile point: the run after it carries the new plan and no
/// note, and the session reports the change applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_plan_change_waits_as_a_note_until_its_reconcile_point() {
    let mut rig = Rig::start_claude("real-opencode2-plan-notes").await;
    let binding = rig.binding("ses_plannotes");
    let claude = json!({"provider": "claude", "model": "claude-opus-5-5"});
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first", "model": claude,
                "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let first = claude_requests(&rig)
        .last()
        .cloned()
        .expect("no Claude request");
    assert!(
        first.to_string().contains("Frozen OpenCode 2 system"),
        "{first}"
    );
    assert!(claude_tools(&first).contains(&"bash".to_owned()));

    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Changed OpenCode 2 system".into());
    let changed = without_tool(plan(&["aft", "prefrontal-core"]), "bash");
    // A refresh's `system_note` (the text the model reads about a new system text) is
    // required exactly when the system text changes.
    let refused = rig
        .runner
        .dispatch(
            &binding,
            json!({"method": "session.refresh", "params": {"plan": changed,
                "policy": "notes_until_rebuild", "generation": 1}})
            .to_string()
            .as_bytes(),
        )
        .await
        .expect_err("a system-text change without a note was accepted");
    assert_eq!(refused.code, "invalid_params");
    // The refusal says the note is missing, not that a bad one was sent.
    assert_eq!(
        refused.message,
        "system_note is required: the system text changed since the last accepted plan"
    );
    assert_eq!(refused.detail.unwrap()["field"], "system_note");
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": changed, "policy": "notes_until_rebuild", "generation": 1,
                "system_note": SYSTEM_NOTE}),
        )
        .await;
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");

    // The next run asks for the removed tool; the gate refuses it, and the run's second
    // request carries that refusal.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Second turn. CALL_TOOL:bash", "send_id": "second"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = claude_requests(&rig);
    let second: Vec<&Value> = requests
        .iter()
        .filter(|request| request.to_string().contains("Second turn."))
        .collect();
    assert_eq!(second.len(), 2, "the second run's requests: {second:?}");
    for request in &second {
        assert_eq!(
            request["system"], first["system"],
            "the system text changed"
        );
        assert_eq!(request["tools"], first["tools"], "the tool list changed");
        let messages = request["messages"].as_array().unwrap();
        // The first run's request is the start of this one, byte for byte.
        assert_eq!(
            messages[..1],
            first["messages"].as_array().unwrap()[..1],
            "the history before the note changed"
        );
        let prompt = holding(request, "Second turn.");
        let note = holding(request, SYSTEM_NOTE);
        assert_eq!(
            note,
            [prompt[0] + 1],
            "the note doesn't follow the prompt: {request}"
        );
        assert_eq!(messages[note[0]]["role"], "system", "{request}");
        assert!(
            !request.to_string().contains("Changed OpenCode 2 system"),
            "the full new system text went out: {request}"
        );
    }
    // The tool-result request extends the first request of its run, byte for byte.
    let opening = second[0]["messages"].as_array().unwrap();
    assert_eq!(
        second[1]["messages"].as_array().unwrap()[..opening.len()],
        opening[..],
        "the run's later request rewrote its earlier one"
    );
    assert!(
        bash_refused(second[1]),
        "the removed tool's refusal is missing: {}",
        second[1]
    );
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 0, "{baseline}");
    assert_eq!(
        baseline["baseline"]["pending"]["policy"], "notes_until_rebuild",
        "{baseline}"
    );
    let read = rig
        .call(&binding, "session.read", json!({"from_ordinal": 1}))
        .await;
    assert!(
        !read.to_string().contains(SYSTEM_NOTE),
        "a read shows the note as a stored entry: {read}"
    );

    // A later run, and a later run after the module restarts, list the same note at the
    // same place with the same bytes, and no second one.
    let note_request = second[1].clone();
    for (label, prompt) in [("third", "Third turn."), ("fourth", "Fourth turn.")] {
        if label == "fourth" {
            rig.restart().await;
        }
        let status = rig
            .turn(&binding, json!({"prompt": prompt, "send_id": label}))
            .await;
        assert_eq!(status["state"], "completed", "{label}: {status}");
        let request = claude_requests(&rig)
            .into_iter()
            .rfind(|request| request.to_string().contains(prompt))
            .expect(label);
        assert_eq!(request["system"], first["system"], "{label}: system text");
        assert_eq!(request["tools"], first["tools"], "{label}: tools");
        let before = note_request["messages"].as_array().unwrap();
        assert_eq!(
            request["messages"].as_array().unwrap()[..before.len()],
            before[..],
            "{label}: the earlier request isn't the start of this one"
        );
        assert_eq!(
            holding(&request, SYSTEM_NOTE).len(),
            1,
            "{label}: {request}"
        );
    }

    // A flush is the reconcile point: the next run carries the new plan, without notes.
    rig.call(
        &binding,
        "session.flush_prefix",
        json!({"send_id": "flush"}),
    )
    .await;
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Fifth turn.", "send_id": "fifth"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let fifth = claude_requests(&rig)
        .into_iter()
        .rfind(|request| request.to_string().contains("Fifth turn."))
        .unwrap();
    assert!(
        fifth.to_string().contains("Changed OpenCode 2 system"),
        "{fifth}"
    );
    assert!(
        !claude_tools(&fifth).contains(&"bash".to_owned()),
        "{fifth}"
    );
    assert!(
        holding(&fifth, SYSTEM_NOTE).is_empty(),
        "a note outlived the apply: {fifth}"
    );
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    assert!(baseline["baseline"].get("pending").is_none(), "{baseline}");
    // Nor does a later run list the note again.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Sixth turn.", "send_id": "sixth"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let sixth = claude_requests(&rig)
        .into_iter()
        .rfind(|request| request.to_string().contains("Sixth turn."))
        .unwrap();
    assert!(
        holding(&sixth, SYSTEM_NOTE).is_empty(),
        "a note outlived the apply: {sixth}"
    );
    assert_eq!(sixth["system"], fifth["system"], "{sixth}");
    rig.running.shutdown().await;
}

/// On Claude Sonnet 4.5, OpenCode 2.2.3 folds a system message into the user turn before
/// it, so a note there would carry the plan owner's words as the person's. A change on
/// that route keeps waiting without a note, a change to the system text as well as one to
/// tools: no age or missing note form makes it apply. The removal is refused at the gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_route_without_a_note_form_holds_system_and_tool_changes() {
    let rig = Rig::start_claude("real-opencode2-plan-notes-no-form").await;
    let binding = rig.binding("ses_noform");
    let sonnet = json!({"provider": "claude", "model": "claude-sonnet-4-5"});
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first", "model": sonnet,
                "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let first = claude_requests(&rig)
        .last()
        .cloned()
        .expect("no Claude request");

    // Tools only: bash goes and the system text stays. A `system_note` sent with it is
    // accepted and ignored (llm-runner 0.9.6 §10.2): no note reaches the model.
    let tools_only = without_tool(plan(&["aft", "prefrontal-core"]), "bash");
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": tools_only, "policy": "notes_until_rebuild", "generation": 1,
                "system_note": SYSTEM_NOTE}),
        )
        .await;
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Second turn. CALL_TOOL:bash", "send_id": "second"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let second: Vec<Value> = claude_requests(&rig)
        .into_iter()
        .filter(|request| request.to_string().contains("Second turn."))
        .collect();
    assert_eq!(second.len(), 2, "{second:?}");
    for request in &second {
        assert_eq!(request["system"], first["system"]);
        assert_eq!(request["tools"], first["tools"]);
    }
    // No note went out, in any form: the only removal sentence is the gate's refusal in
    // the tool result.
    assert_eq!(
        second[0].to_string().matches("no longer available").count(),
        0,
        "{}",
        second[0]
    );
    assert_eq!(
        second[1].to_string().matches("no longer available").count(),
        1,
        "{}",
        second[1]
    );
    assert!(bash_refused(&second[1]), "{}", second[1]);
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 0, "{baseline}");

    // The system text too: it waits as well, and the model sees neither it nor a note.
    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Changed OpenCode 2 system".into());
    let both = without_tool(plan(&["aft", "prefrontal-core"]), "bash");
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": both, "policy": "notes_until_rebuild", "generation": 2,
                "system_note": SYSTEM_NOTE}),
        )
        .await;
    assert_eq!(reply["accepted_generation"], 2, "{reply}");
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Third turn.", "send_id": "third"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let third = claude_requests(&rig)
        .into_iter()
        .rfind(|request| request.to_string().contains("Third turn."))
        .unwrap();
    assert_eq!(third["system"], first["system"], "{third}");
    assert_eq!(third["tools"], first["tools"], "{third}");
    assert!(!third.to_string().contains(SYSTEM_NOTE), "{third}");
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 0, "{baseline}");
    rig.running.shutdown().await;
}

/// A run that starts on another model is a reconcile point: the provider's cache for the
/// old model is no use to it, so a change waiting under notes applies with that run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_model_change_applies_a_waiting_plan_change() {
    use cortexkit_role_tool_provider::catalog::ToolVersion;

    let rig = Rig::start_claude("real-opencode2-plan-notes-route").await;
    let edit = ("aft".into(), "edit".into());
    rig.provider
        .tool_versions
        .lock()
        .unwrap()
        .insert(edit.clone(), ToolVersion::new(2, 1, 0));
    let binding = rig.binding("ses_noteroute");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first",
                "model": {"provider": "claude", "model": "claude-opus-5-5"},
                "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": without_tool(plan(&["aft", "prefrontal-core"]), "bash"),
                "policy": "notes_until_rebuild", "generation": 1}),
        )
        .await;
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
    rig.provider
        .tool_versions
        .lock()
        .unwrap()
        .insert(edit.clone(), ToolVersion::new(2, 2, 0));
    rig.provider
        .tool_descriptions
        .lock()
        .unwrap()
        .insert(edit, "Compatible OpenCode tool".into());
    rig.provider
        .catalog_salt
        .lock()
        .unwrap()
        .insert("aft".into(), "-minor".into());
    rig.runner
        .warm_tool_catalogs_after_probe_interval_for_test(&binding.session_ref().unwrap())
        .await;
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Second turn.", "send_id": "second",
                "model": {"provider": "claude", "model": "claude-sonnet-4-6"}}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let second = claude_requests(&rig)
        .into_iter()
        .rfind(|request| request.to_string().contains("Second turn."))
        .unwrap();
    assert_eq!(second["model"], "claude-sonnet-4-6", "{second}");
    assert!(
        second["tools"]
            .to_string()
            .contains("Compatible OpenCode tool"),
        "{second}"
    );
    assert!(
        !claude_tools(&second).contains(&"bash".to_owned()),
        "{second}"
    );
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    rig.running.shutdown().await;
}

/// A waiting change that adds a tool the server has never registered, applied at a run
/// whose first request reaches its reconcile point (here a model change): the prompt's
/// admission registers the added tool, so that request installs the change and goes out
/// with it instead of being refused for a tool the server doesn't have.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_waiting_change_that_adds_a_tool_installs_at_a_runs_first_request() {
    let rig = Rig::start_claude("real-opencode2-plan-adds-tool").await;
    let binding = rig.binding("ses_noteadds");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first",
                "model": {"provider": "claude", "model": "claude-opus-5-5"},
                "plan": without_tool(plan(&["aft", "prefrontal-core"]), "bash")}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let first = claude_requests(&rig)
        .last()
        .cloned()
        .expect("no Claude request");
    assert!(
        !claude_tools(&first).contains(&"bash".to_owned()),
        "{first}"
    );
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": plan(&["aft", "prefrontal-core"]),
                "policy": "notes_until_rebuild", "generation": 1}),
        )
        .await;
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Second turn.", "send_id": "second",
                "model": {"provider": "claude", "model": "claude-sonnet-4-6"}}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let second = claude_requests(&rig)
        .into_iter()
        .rfind(|request| request.to_string().contains("Second turn."))
        .unwrap();
    assert!(
        claude_tools(&second).contains(&"bash".to_owned()),
        "{second}"
    );
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    rig.running.shutdown().await;
}
/// from it: the module answers without system text, tools or plan (or isn't asked at
/// all), and the plugin sends what it sent before plus the new messages, numbered by its
/// own count. Three turns run, the first with a tool call. The session's first request
/// has nothing to join from; each later turn's request goes out joined, as its render
/// reports, and the tool's result shows in the request after it. That a joined request is
/// the same bytes as a full render is `test/same-bytes.test.ts`, over the step records
/// these real-host tests write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_later_turns_request_goes_out_joined() {
    let recording = crate::opencode2::retry_observation::start().await;
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-joined-turns", Some(mc.clone())).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "SHORT_ANSWER_OUTPUT"}]}),
    );
    let binding = rig.binding("ses_shortanswers001");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    for (n, prompt) in [
        "TOOL_TURN, then answer.",
        "A second turn, with no tool.",
        "A third turn, with no tool.",
    ]
    .into_iter()
    .enumerate()
    {
        let mut send = json!({"prompt": prompt, "send_id": format!("short-{n}")});
        if n == 0 {
            send["model"] = model();
            send["plan"] = managed.clone();
        }
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let requests: Vec<Vec<String>> = rig
        .captured_messages()
        .into_iter()
        .map(|messages| {
            messages
                .into_iter()
                .filter(|message| {
                    serde_json::from_str::<Value>(message).unwrap()["role"] != "system"
                })
                .collect()
        })
        .collect();
    assert_eq!(
        requests.len(),
        4,
        "a tool call and its answer, then one request a turn: {requests:?}"
    );
    // A render's report is sent after its request has gone out.
    let native = native_of(&rig, &binding);
    let reported = |member: &str| -> Vec<Value> {
        recording
            .rows(&native)
            .into_iter()
            .filter(|row| row["kind"] == "step_report")
            .map(|row| row[member].clone())
            .collect()
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while reported("joined").len() < requests.len() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a render went unreported: {:?}",
            reported("joined")
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let joined = reported("joined");
    let asked = reported("asked");
    // The numbers are in the requests: the tool's result shows its call's number.
    assert!(
        requests[3]
            .iter()
            .any(|message| message.contains("SHORT_ANSWER_OUTPUT")),
        "{:?}",
        requests[3]
    );
    // The first request has nothing to join from, and each later turn's request goes out
    // joined. (The request after the tool call does too, unless it came before the first
    // one's render had been kept.)
    assert!(joined[0]["short"] != true, "{joined:?}");
    for n in [2, 3] {
        assert_eq!(
            joined[n],
            json!({"tail": 2, "short": true}),
            "request {} didn't go out joined: {joined:?}",
            n + 1
        );
    }
    // Each request says whether it had anything to ask the module for. A session's first
    // request knows nothing yet. The request that follows the tool's result has nothing
    // to ask for, and neither has a later turn's first request: its prompt's admission
    // said nothing waits at the run's start.
    let must: Vec<&Value> = asked.iter().map(|asked| &asked["must"]).collect();
    assert_eq!(
        must,
        [&json!("no_facts"), &Value::Null, &Value::Null, &Value::Null],
        "{asked:?}"
    );
    assert!(
        asked[1]["bytes"].as_u64().is_some_and(|bytes| bytes > 0),
        "{asked:?}"
    );
    rig.running.shutdown().await;
}

/// A model request goes out without asking the module when the module said ahead that
/// nothing waits for it: one that follows a tool result (the tool call's answer says so),
/// and a run's first (the prompt's admission says so). Three turns run, the second and
/// third each with a tool call. Every request after the session's first must report that
/// it went out unasked, and the module must have been asked for a surface by that first
/// request only. The session's compaction provider still hears each reply's prompt size,
/// under the view its request went out with.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_request_after_a_tool_result_goes_out_without_asking() {
    let recording = crate::opencode2::retry_observation::start().await;
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-unasked-steps", Some(mc.clone())).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "UNASKED_STEP_OUTPUT"}]}),
    );
    let binding = rig.binding("ses_unaskedsteps001");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    for (n, prompt) in [
        "A first turn, with no tool.",
        "EACH_TOOL, then answer.",
        "EACH_TOOL once more, then answer.",
    ]
    .into_iter()
    .enumerate()
    {
        let mut send = json!({"prompt": prompt, "send_id": format!("unasked-{n}")});
        if n == 0 {
            send["model"] = model();
            send["plan"] = managed.clone();
        }
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let requests: Vec<Vec<String>> = rig
        .captured_messages()
        .into_iter()
        .map(|messages| {
            messages
                .into_iter()
                .filter(|message| {
                    serde_json::from_str::<Value>(message).unwrap()["role"] != "system"
                })
                .collect()
        })
        .collect();
    assert_eq!(
        requests.len(),
        5,
        "one request, then a tool call and its answer in each of two turns: {requests:?}"
    );
    // A render's report is sent after its request has gone out.
    let native = native_of(&rig, &binding);
    let rows = |kind: &str| -> Vec<Value> {
        recording
            .rows(&native)
            .into_iter()
            .filter(|row| row["kind"] == kind)
            .collect()
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while rows("step_report").len() < requests.len() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a render went unreported: {:?}",
            rows("step_report")
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let asked: Vec<Value> = rows("step_report")
        .into_iter()
        .map(|row| row["asked"].clone())
        .collect();
    // A request asked again while the module is busy counts once.
    let surfaces: std::collections::BTreeSet<String> = rows("step_surface")
        .into_iter()
        .map(|row| row["newest"].to_string())
        .collect();
    // What the session's compaction provider is told of the last reply, whose request
    // went out without asking: the newest notice's prompt size and the view it names.
    let reference = binding.session_ref().unwrap();
    rig.runner.compaction_notify(&reference).await.unwrap();
    let newest = mc
        .calls_to("compaction.notice")
        .iter()
        .filter_map(|call| call["params"]["newest"]["ordinal"].as_u64())
        .max()
        .expect("the provider heard of the session");
    let notice = notice_where(&rig.runner, &mc, &reference, &|params| {
        params["newest"]["ordinal"].as_u64() == Some(newest)
    })
    .await;
    let conditions = &notice["conditions"];
    assert!(
        conditions["last_prompt_tokens"].as_u64() > Some(0),
        "{conditions}"
    );
    assert_eq!(conditions["last_prompt_view"], 0, "{conditions}");
    assert!(
        requests[4]
            .iter()
            .any(|message| message.contains("UNASKED_STEP_OUTPUT")),
        "{:?}",
        requests[4]
    );
    let went_unasked: Vec<bool> = asked
        .iter()
        .map(|asked| asked["unasked_at_ms"].is_u64())
        .collect();
    assert_eq!(went_unasked, [false, true, true, true, true], "{asked:?}");
    assert_eq!(asked[0]["must"], "no_facts", "{asked:?}");
    assert_eq!(
        surfaces.len(),
        1,
        "only the session's first request asked the module for a surface: {surfaces:?}"
    );
    rig.running.shutdown().await;
}

/// A session whose plan names no compaction provider has no view and no numbers, and its
/// requests after a tool result go out without asking all the same: the plugin holds its
/// last request and joins the appended messages to it, as for a session with a view.
/// Three turns run, the second and third each with a tool call. Only the session's first
/// request asks the module for a surface, and each request still carries what the plan's
/// tool returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_session_without_a_view_goes_out_without_asking_after_a_tool_result() {
    let recording = crate::opencode2::retry_observation::start().await;
    let rig = Rig::start_with("real-opencode2-unasked-unplanned", None).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "UNPLANNED_STEP_OUTPUT"}]}),
    );
    let binding = rig.binding("ses_unaskedplain001");
    for (n, prompt) in [
        "A first turn, with no tool.",
        "EACH_TOOL, then answer.",
        "EACH_TOOL once more, then answer.",
    ]
    .into_iter()
    .enumerate()
    {
        let mut send = json!({"prompt": prompt, "send_id": format!("unplanned-{n}")});
        if n == 0 {
            send["model"] = model();
            send["plan"] = plan(&["aft", "prefrontal-core"]);
        }
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let requests = rig.captured_messages();
    assert_eq!(requests.len(), 5, "{requests:?}");
    for request in &requests[3..] {
        assert!(
            request
                .iter()
                .any(|message| message.contains("UNPLANNED_STEP_OUTPUT")),
            "{request:?}"
        );
    }
    let native = native_of(&rig, &binding);
    let rows = |kind: &str| -> Vec<Value> {
        recording
            .rows(&native)
            .into_iter()
            .filter(|row| row["kind"] == kind)
            .collect()
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while rows("step_report").len() < requests.len() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a render went unreported: {:?}",
            rows("step_report")
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let asked: Vec<Value> = rows("step_report")
        .into_iter()
        .map(|row| row["asked"].clone())
        .collect();
    let went_unasked: Vec<bool> = asked
        .iter()
        .map(|asked| asked["unasked_at_ms"].is_u64())
        .collect();
    assert_eq!(went_unasked, [false, true, true, true, true], "{asked:?}");
    assert_eq!(asked[0]["must"], "no_facts", "{asked:?}");
    let surfaces: std::collections::BTreeSet<String> = rows("step_surface")
        .into_iter()
        .map(|row| row["newest"].to_string())
        .collect();
    assert_eq!(surfaces.len(), 1, "{surfaces:?}");
    rig.running.shutdown().await;
}

/// A reply's output reference resolves to the tool output its own request showed the
/// model under that number (llm-runner `output_refs`). The session's compaction provider
/// manages it, so its requests show part numbers; the provider reads the tool result's
/// number from `session.entries`, the next reply names it, and the recorded set holds
/// the call's key and the output's bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_reply_references_resolve_to_shown_outputs() {
    use base64::Engine;
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-output-refs", Some(mc.clone())).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "REFERENCED_OUTPUT"}]}),
    );
    let binding = rig.binding("ses_outputrefs00001");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "TOOL_TURN, then answer.", "send_id": "refs-1",
                "model": model(), "plan": managed}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");

    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let page = rig
        .call(
            &provider,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        )
        .await;
    let output = page["entries"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|entry| entry["parts"].as_array().cloned().unwrap_or_default())
        .find(|part| part.to_string().contains("REFERENCED_OUTPUT"))
        .unwrap_or_else(|| panic!("no tool output part: {page}"));
    let number = output["tag"]
        .as_u64()
        .unwrap_or_else(|| panic!("the tool output has no number: {output}"));

    let second = rig
        .turn(
            &binding,
            json!({"prompt": format!("REF_REPLY:{number}"), "send_id": "refs-2"}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    let display = rig
        .call(
            &binding,
            "session.history",
            json!({"limit": 50, "form": "display"}),
        )
        .await;
    let reply = display["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|entry| entry["row"].to_string().contains("$$tc("))
        .unwrap_or_else(|| panic!("no referencing reply: {display}"))
        .clone();
    let set = reply["row"]["output_refs"]["set_id"]
        .as_str()
        .unwrap_or_else(|| panic!("the reply has no reference set: {reply}"))
        .to_owned();
    let records = rig
        .call(&binding, "session.output_refs", json!({"set_id": set}))
        .await;
    let record = records["records"][0].clone();
    assert_eq!(record["state"], "resolved", "{records}");
    let key = record["call_key"]
        .as_str()
        .unwrap_or_else(|| panic!("no call key: {records}"));
    assert!(key.ends_with("/call_probe"), "{records}");
    let read = rig
        .call(
            &binding,
            "session.output_ref_read",
            json!({"ref_id": record["ref_id"], "offset": 0, "length": 1000}),
        )
        .await;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(read["data"].as_str().unwrap_or_default())
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&bytes),
        "REFERENCED_OUTPUT",
        "{read}"
    );
    // Every other reply names no reference. Its display row carries its empty set,
    // served under an id derived from the reply, and nothing is stored for it: the one
    // stored set is the referencing reply's. The per-message tables nothing reads gain
    // no row either.
    let empty: Vec<Value> = display["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|entry| {
            entry["row"]["role"] == "assistant" && !entry["row"].to_string().contains("$$tc(")
        })
        .map(|entry| entry["row"]["output_refs"].clone())
        .collect();
    assert!(!empty.is_empty(), "no reply names nothing: {display}");
    for descriptor in &empty {
        let set = descriptor["set_id"]
            .as_str()
            .unwrap_or_else(|| panic!("a reply has no reference set: {display}"));
        assert!(set.starts_with("empty-reply:"), "{descriptor}");
        assert_eq!(descriptor["count"], 0, "{descriptor}");
        let records = rig
            .call(&binding, "session.output_refs", json!({"set_id": set}))
            .await;
        assert_eq!(records, json!({"records": []}), "{set}");
    }
    let rows = |table: &str| -> i64 {
        rig.store
            .with_read(|c| c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0)))
            .unwrap()
    };
    assert_eq!(
        [
            rows("harness_runner_output_ref_set WHERE call_key=''"),
            rows("harness_runner_entry_fact"),
            rows("harness_runner_model_digest"),
        ],
        [1, 0, 0]
    );
    rig.running.shutdown().await;
}

/// A 1x1 PNG.
const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

/// Upload `bytes` on `binding`'s session, as a phone sender does before a send.
async fn upload(rig: &Rig, binding: &super::Binding, bytes: &[u8]) -> String {
    upload_typed(rig, binding, "image/png", bytes).await
}

/// Upload `bytes` of type `mime` as `binding`, returning the committed upload's id.
async fn upload_typed(rig: &Rig, binding: &super::Binding, mime: &str, bytes: &[u8]) -> String {
    use base64::Engine;
    let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(bytes);
    let begun = rig
        .call(
            binding,
            "session.upload_begin",
            json!({"mime": mime, "bytes": bytes.len(), "sha256": sha256}),
        )
        .await;
    let id = begun["upload_id"]
        .as_str()
        .expect("an upload id")
        .to_owned();
    let data = base64::engine::general_purpose::STANDARD.encode(bytes);
    rig.call(
        binding,
        "session.upload_append",
        json!({"upload_id": id, "offset": 0, "data": data}),
    )
    .await;
    rig.call(binding, "session.upload_commit", json!({"upload_id": id}))
        .await;
    id
}

/// A send's uploaded image reaches the model in its prompt, and its bytes read back from
/// the session (runner contract `attachments`); a photo sent with no prompt is stored as
/// the file alone (`media_only_send`). A session whose model takes no images refuses the
/// same send as `media_unsupported`, and the session head says why.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_sends_an_upload_in_the_prompt_and_reads_it_back() {
    use base64::Engine;
    let rig = Rig::start("real-opencode2-uploads").await;
    let png = base64::engine::general_purpose::STANDARD
        .decode(PNG)
        .unwrap();
    let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(&png);
    let binding = rig.binding("ses_uploadsprompt01");
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "First.", "send_id": "uploads-1",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(head["input"]["attachments"], "yes", "{head}");
    assert!(
        head["input"]["mime_types"]
            .as_array()
            .is_some_and(|types| types.contains(&json!("image/png"))),
        "{head}"
    );
    let id = upload(&rig, &binding, &png).await;
    let text_override = json!({"method": "session.send", "params": {
        "prompt": "Look at this.", "send_id": "uploads-blind-override",
        "model": {"provider": "probe", "model": "blind"},
        "content": [{"type": "upload", "upload_id": id}]
    }})
    .to_string();
    let refused = rig
        .runner
        .dispatch(&binding, text_override.as_bytes())
        .await
        .unwrap_err();
    assert_eq!(refused.code, "media_unsupported", "{refused:?}");
    let second = rig
        .turn(
            &binding,
            json!({"prompt": "Look at this.", "send_id": "uploads-2",
                "content": [{"type": "upload", "upload_id": id}]}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    // From here on only OpenCode has the photo. A message that names the upload again gets
    // its bytes from there.
    let reference = binding.session_ref().unwrap();
    rig.runner.uploads_left_for_test(&reference).await;
    let before = rig.captures().len();
    let again = rig
        .turn(
            &binding,
            json!({"prompt": "Once more.", "send_id": "uploads-again",
                "content": [{"type": "upload", "upload_id": id}]}),
        )
        .await;
    assert_eq!(again["state"], "completed", "{again}");
    let sent = rig.captures().split_off(before);
    assert!(sent
        .iter()
        .any(|request| request.to_string().matches(PNG).count() == 2));
    rig.runner.uploads_left_for_test(&reference).await;
    let looked: Vec<String> = rig
        .captures()
        .into_iter()
        .map(|request| request.to_string())
        .filter(|request| request.contains("Look at this."))
        .collect();
    assert!(!looked.is_empty(), "the turn never reached the model");
    assert!(
        looked.iter().all(|request| request.contains(PNG)),
        "the model's request didn't carry the image: {looked:?}"
    );
    let read = rig
        .call(
            &binding,
            "session.media_read",
            json!({"sha256": sha256, "offset": 0, "length": png.len()}),
        )
        .await;
    assert_eq!(
        read,
        json!({"size": png.len(), "mime": "image/png", "data": PNG}),
        "{read}"
    );

    // A photo with no prompt (llm-runner `media_only_send`): its message holds the
    // file and no text part, and the image still reaches the model.
    let requests_before = rig.captures().len();
    let id = upload(&rig, &binding, &png).await;
    let photo = rig
        .turn(
            &binding,
            json!({"send_id": "uploads-3", "content": [{"type": "upload", "upload_id": id}]}),
        )
        .await;
    assert_eq!(photo["state"], "completed", "{photo}");
    let photo_requests = rig.captures().split_off(requests_before);
    assert!(
        photo_requests
            .iter()
            .any(|request| request.to_string().contains(PNG)),
        "the photo never reached the model: {photo_requests:?}"
    );
    let display = rig
        .call(
            &binding,
            "session.history",
            json!({"limit": 20, "form": "display"}),
        )
        .await;
    let sent = display["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .rfind(|entry| entry["row"]["role"] == "user")
        .unwrap_or_else(|| panic!("no user row: {display}"));
    let kinds: Vec<&Value> = sent["row"]["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|part| &part["type"])
        .collect();
    assert_eq!(kinds, [&json!("file")], "{sent}");

    let blind = rig.binding("ses_uploadsblind001");
    let first = rig
        .turn(
            &blind,
            json!({"prompt": "First.", "send_id": "blind-1",
                "model": {"provider": "probe", "model": "blind"},
                "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let head = rig.call(&blind, "session.head", json!({})).await;
    assert_eq!(head["input"]["attachments"], "no", "{head}");
    let id = upload(&rig, &blind, &png).await;
    let body = json!({"method": "session.send", "params": {"prompt": "Look.",
        "send_id": "blind-2", "content": [{"type": "upload", "upload_id": id}]}})
    .to_string();
    let refused = rig
        .runner
        .dispatch(&blind, body.as_bytes())
        .await
        .expect_err("a model that takes no images was sent one");
    assert_eq!(refused.code, "media_unsupported", "{refused:?}");
    let vision = rig
        .turn(
            &blind,
            json!({"prompt": "Look at this after switching models.",
            "send_id": "blind-vision-override", "model": model(),
            "content": [{"type": "upload", "upload_id": id}]}),
        )
        .await;
    assert_eq!(vision["state"], "completed", "{vision}");
    assert!(
        rig.captures().iter().any(|request| {
            let body = request.to_string();
            body.contains("Look at this after switching models.") && body.contains(PNG)
        }),
        "the image never reached the model selected by the send"
    );
    rig.running.shutdown().await;
}

/// A photo stored by a real OpenCode 2.2.3 server reads back with `media: "media_refs"`
/// as the `media_ref` a descriptors read serves for it, in place of the base64 the
/// server keeps in the message's `files`, on `session.read` and raw `session.history`
/// alike; the message's text is served as stored. Its bytes then come back through
/// `session.media_read` under the digest the ref names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_stored_photo_reads_as_a_media_ref_whose_bytes_media_read_serves() {
    use base64::Engine;
    let rig = Rig::start("real-opencode2-media-refs").await;
    let png = base64::engine::general_purpose::STANDARD
        .decode(PNG)
        .unwrap();
    let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(&png);
    let binding = rig.binding("ses_mediarefsphoto1");
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "First.", "send_id": "media-refs-1",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let id = upload(&rig, &binding, &png).await;
    let photo = rig
        .turn(
            &binding,
            json!({"prompt": "Look at this photo.", "send_id": "media-refs-2",
                "content": [{"type": "upload", "upload_id": id}]}),
        )
        .await;
    assert_eq!(photo["state"], "completed", "{photo}");

    // The stored photo message, as each read mode serves it.
    let photo_entry = |page: &Value| -> Value {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["message"]["text"] == "Look at this photo.")
            .cloned()
            .unwrap_or_else(|| panic!("no photo message: {page}"))
    };
    let read = |media: &'static str| {
        let rig = &rig;
        let binding = &binding;
        async move {
            photo_entry(
                &rig.call(
                    binding,
                    "session.read",
                    json!({"from_ordinal": 1, "media": media}),
                )
                .await,
            )
        }
    };
    let referenced = read("media_refs").await;
    let described = read("descriptors").await;
    let stored = read("blocks").await;
    let inline = read("inline").await;
    let files = referenced["message"]["files"].as_array().unwrap();
    assert_eq!(files.len(), 1, "{referenced}");
    let reference = &files[0]["data"];
    assert_eq!(
        *reference,
        json!({"type": "media_ref", "kind": "image", "mime": "image/png",
            "byte_size": png.len(), "sha256": sha256, "width": 1, "height": 1}),
        "{referenced}"
    );
    assert_eq!(
        *reference, described["message"]["files"][0]["data"],
        "the ref differs from the one descriptors serve"
    );
    // Put the stored base64 back where the ref stands: the rest is the stored message.
    let mut restored = referenced["message"].clone();
    restored["files"][0]["data"] = json!(PNG);
    assert_eq!(restored, stored["message"]);
    assert!(referenced.get("digest").is_none(), "{referenced}");
    assert!(
        inline["message"]["files"][0]["text"]
            .as_str()
            .is_some_and(|text| text.starts_with("[media not shown: kind=image mime=image/png")),
        "{inline}"
    );

    let history = rig
        .call(
            &binding,
            "session.history",
            json!({"from_ordinal": referenced["ordinal"], "limit": 1, "media": "media_refs"}),
        )
        .await;
    assert_eq!(
        history["messages"][0]["message"], referenced["message"],
        "{history}"
    );

    let bytes = rig
        .call(
            &binding,
            "session.media_read",
            json!({"sha256": reference["sha256"], "offset": 0, "length": reference["byte_size"]}),
        )
        .await;
    assert_eq!(
        bytes,
        json!({"size": png.len(), "mime": "image/png", "data": PNG}),
        "{bytes}"
    );
    rig.running.shutdown().await;
}

/// A person's message carrying a text file reaches the model as text. OpenCode 2.2.3 sends
/// a `text/plain` file as text of its own (a line naming the file, then the file's text),
/// on the OpenAI-compatible route and on Anthropic Messages alike, and under a compaction
/// provider the plugin shows it under the number the runner gave the file's part, as it
/// shows any text. So the runner takes a `text/plain` upload whatever other input kinds
/// the session's model lists. Reads serve the file as they serve any upload: a
/// `media_ref` on a media-refs read, the same one a descriptors read serves, whose bytes
/// `session.media_read` serves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_persons_text_file_reaches_the_model_as_numbered_text() {
    use base64::Engine;
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_full(
        "real-opencode2-text-file",
        Some(mc),
        Default::default(),
        true,
        None,
    )
    .await;
    for (session, model) in [
        ("ses_textfileprobe01", model()),
        (
            "ses_textfileclaude1",
            json!({"provider": "claude", "model": "claude-sonnet-4-5"}),
        ),
        // A model that lists text as its only input kind still reads a text file.
        (
            "ses_textfileblind01",
            json!({"provider": "probe", "model": "blind"}),
        ),
    ] {
        let binding = rig.binding(session);
        let mut managed = plan(&["prefrontal-core"]);
        managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
        managed["senders"] =
            json!([{"module": "phone-sender", "idle_start": true, "person": true}]);
        let first = rig
            .turn(
                &binding,
                json!({"prompt": "First turn.", "send_id": format!("{session}-1"),
                    "model": model, "plan": managed}),
            )
            .await;
        assert_eq!(first["state"], "completed", "{session}: {first}");
        // The person's words and note arrive from their app through its module.
        let mut phone = binding.clone();
        phone.principal = Some(subc_protocol::Principal::Reserved {
            module_id: "phone-sender".into(),
        });
        let note = format!("TEXT_NOTE kept for {session}");
        let upload = upload_typed(&rig, &phone, "text/plain", note.as_bytes()).await;
        let run_id = loop {
            let reply = rig
                .call(
                    &phone,
                    "session.send",
                    json!({"prompt": "PERSON_WORDS with a note.",
                        "send_id": format!("{session}-person"),
                        "client_message_id": format!("{session}-app"),
                        "delivery": ["idle_start"],
                        "content": [{"type": "upload", "upload_id": upload}]}),
                )
                .await;
            if !reply["run_id"].is_null() {
                break reply["run_id"].clone();
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        };
        let person_turn = settle(&rig.runner, &binding, &run_id, 120).await;
        assert_eq!(
            person_turn["state"], "completed",
            "{session}: {person_turn}"
        );
        let next = rig
            .turn(
                &binding,
                json!({"prompt": "Next turn.", "send_id": format!("{session}-3")}),
            )
            .await;
        assert_eq!(next["state"], "completed", "{session}: {next}");

        let entry = |media: &'static str| {
            let (rig, binding) = (&rig, &binding);
            async move {
                let page = rig
                    .call(
                        binding,
                        "session.read",
                        json!({"from_ordinal": 1, "limit": 50, "media": media}),
                    )
                    .await;
                page["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|entry| entry["message"]["text"] == "PERSON_WORDS with a note.")
                    .cloned()
                    .unwrap_or_else(|| panic!("no person message: {page}"))
            }
        };
        let referenced = entry("media_refs").await;
        let mid = referenced["mid"].as_str().unwrap().to_owned();
        // The number the runner gives the file's part, as the session's compaction
        // provider reads it. (The record of shown numbers is written only by a request
        // that asks the module, so it may not hold this one yet.)
        let mut provider = binding.clone();
        provider.role_versions = Some(std::collections::BTreeMap::from([(
            "compaction-runner".to_owned(),
            "v1".to_owned(),
        )]));
        provider.principal = Some(subc_protocol::Principal::Reserved {
            module_id: "magic-context".into(),
        });
        let page = rig
            .call(
                &provider,
                "session.entries",
                json!({"select": {"by": "after"}, "detail": "full"}),
            )
            .await;
        let tag = page["entries"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|entry| entry["mid"] == mid.as_str())
            .and_then(|entry| {
                entry["parts"]
                    .as_array()?
                    .iter()
                    .find(|part| part["id"] == "file:0")?["tag"]
                    .as_u64()
            })
            .unwrap_or_else(|| panic!("{session}: the file was never numbered: {page}"));
        // The next turn's request shows the file as text under that number.
        let request = rig
            .captures()
            .into_iter()
            .rfind(|request| request["body"].to_string().contains("Next turn."))
            .unwrap_or_else(|| panic!("{session}: the next turn never reached the model"));
        fn strings<'a>(value: &'a Value, out: &mut Vec<&'a str>) {
            match value {
                Value::String(text) => out.push(text),
                Value::Array(items) => items.iter().for_each(|item| strings(item, out)),
                Value::Object(fields) => fields.values().for_each(|field| strings(field, out)),
                _ => {}
            }
        }
        let mut texts = Vec::new();
        strings(&request["body"], &mut texts);
        let shown = texts
            .iter()
            .find(|text| text.contains(&note))
            .unwrap_or_else(|| {
                panic!("{session}: the file's text never reached the model: {request}")
            });
        // The OpenAI-compatible route joins a user message's texts into one string, the
        // number prefix of each text where that text starts; Anthropic Messages sends each
        // as a block of its own.
        println!("REAL_OPENCODE2_TEXT_FILE {session} {}", json!(shown));
        assert!(
            shown.contains(&format!("\u{a7}{tag}\u{a7} \n\nAttached file: "))
                && shown.ends_with(&note),
            "{session}: the file's text isn't shown as numbered text {tag}: {shown:?}"
        );

        let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(note.as_bytes());
        let file_ref = &referenced["message"]["files"][0]["data"];
        assert_eq!(file_ref["type"], "media_ref", "{session}: {referenced}");
        assert_eq!(file_ref["mime"], "text/plain", "{session}: {referenced}");
        assert_eq!(file_ref["byte_size"], note.len(), "{session}: {referenced}");
        assert_eq!(file_ref["sha256"], sha256, "{session}: {referenced}");
        let described = entry("descriptors").await;
        assert_eq!(
            *file_ref, described["message"]["files"][0]["data"],
            "{session}: the ref differs from the one descriptors serve"
        );
        let bytes = rig
            .call(
                &binding,
                "session.media_read",
                json!({"sha256": sha256, "offset": 0, "length": note.len()}),
            )
            .await;
        assert_eq!(
            bytes,
            json!({"size": note.len(), "mime": "text/plain",
                "data": base64::engine::general_purpose::STANDARD.encode(note.as_bytes())}),
            "{session}: {bytes}"
        );
    }
    rig.running.shutdown().await;
}

/// Each user message a module sent names that module as its sender on its display row,
/// and its start goes out only once that row is readable (runner contract
/// `message_senders`): the owner's own prompt names the owner, and a plan-named sender's
/// names that sender, with the client id it sent. An assistant row names no sender.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_display_rows_name_each_messages_sender() {
    let rig = Rig::start("real-opencode2-senders").await;
    let binding = rig.binding("ses_sendersnamed001");
    let mut named = plan(&["prefrontal-core"]);
    // The phone sender may start a run on an idle session.
    named["senders"] = json!([{"module": "phone-sender", "idle_start": true}]);
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "From core.", "send_id": "senders-1",
                "model": model(), "plan": named}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let mut phone = binding.clone();
    phone.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "phone-sender".into(),
    });
    // A plan-named sender names how its message is delivered; the session is idle, so
    // the phone's message starts a run.
    let send = json!({"prompt": "From the phone.", "send_id": "phone-1",
        "client_message_id": "app-message-1", "delivery": ["idle_start"]});
    let run_id = loop {
        let reply = rig.call(&phone, "session.send", send.clone()).await;
        if !reply["run_id"].is_null() {
            break reply["run_id"].clone();
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    let second = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(second["state"], "completed", "{second}");

    let display = rig
        .call(
            &binding,
            "session.history",
            json!({"limit": 50, "form": "display"}),
        )
        .await;
    let rows = display["messages"].as_array().expect("display rows");
    let row = |text: &str| {
        rows.iter()
            .find(|entry| entry["row"].to_string().contains(text))
            .unwrap_or_else(|| panic!("no row holds {text}: {display}"))
            .clone()
    };
    assert_eq!(
        row("From core.")["row"]["sender"],
        "prefrontal-core",
        "{display}"
    );
    let phoned = row("From the phone.");
    assert_eq!(phoned["row"]["sender"], "phone-sender", "{display}");
    assert_eq!(
        phoned["row"]["client_message_id"], "app-message-1",
        "{display}"
    );
    assert!(
        rows.iter()
            .filter(|entry| entry["row"]["role"] == "assistant")
            .all(|entry| entry["row"].get("sender").is_none()),
        "{display}"
    );
    // The phone's message started on the stream once it was stored.
    let mut live = rig
        .runner
        .subscribe(&binding, &json!({"from": "start"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let mut events = Vec::new();
    typed_events(&rig.runner, &mut live, &mut events);
    assert!(
        events
            .iter()
            .any(|event| event["type"] == "message_started" && event["mid"] == phoned["mid"]),
        "{events:?}"
    );
    rig.running.shutdown().await;
}

/// Each user message a module's send wrote names, beside its sender, the `send_id` that
/// send carried (llm-runner `send_ids`), on reads with display facts and on raw history:
/// the owner's key on the owner's prompt, the plan-named sender's own key on its message.
/// Exactly the entries naming a sender carry one, so a model reply carries none, and a
/// default read serves neither fact over the same message bytes. This runner admits no
/// unkeyed send, so no `submission_id` ever stands in for a key: the plan-named sender's
/// unkeyed send is refused `scope_owner_mismatch` and leaves no message behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_module_messages_name_their_send_ids() {
    let rig = Rig::start("real-opencode2-send-ids").await;
    let binding = rig.binding("ses_sendidsnamed001");
    let mut named = plan(&["prefrontal-core"]);
    named["senders"] = json!([{"module": "phone-sender", "idle_start": true}]);
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "From core.", "send_id": "core-wake-1",
                "model": model(), "plan": named}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let mut phone = binding.clone();
    phone.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "phone-sender".into(),
    });
    let unkeyed = json!({"method": "session.send", "params":
        {"prompt": "Unkeyed from the phone.", "delivery": ["idle_start"]}})
    .to_string();
    let refused = rig
        .runner
        .dispatch(&phone, unkeyed.as_bytes())
        .await
        .expect_err("an unkeyed send from a plan-named sender was taken");
    assert_eq!(refused.code, "scope_owner_mismatch", "{refused:?}");
    let run_id = loop {
        let reply = rig
            .call(
                &phone,
                "session.send",
                json!({"prompt": "From the phone.", "send_id": "phone-wake-7",
                    "delivery": ["idle_start"]}),
            )
            .await;
        if !reply["run_id"].is_null() {
            break reply["run_id"].clone();
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    let second = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(second["state"], "completed", "{second}");

    let facts = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
    let history = rig
        .call(&binding, "session.history", json!({"limit": 50}))
        .await;
    let plain = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    let user = |page: &Value, text: &str| -> Value {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["role"] == "user" && entry["message"].to_string().contains(text))
            .cloned()
            .unwrap_or_else(|| panic!("no user entry holds {text}: {page}"))
    };
    for (text, sender, key) in [
        ("From core.", "prefrontal-core", "core-wake-1"),
        ("From the phone.", "phone-sender", "phone-wake-7"),
    ] {
        let default = user(&plain, text);
        assert!(
            default.get("send_id").is_none() && default.get("sender").is_none(),
            "{default}"
        );
        for surface in [user(&facts, text), user(&history, text)] {
            assert_eq!(surface["sender"], sender, "{surface}");
            assert_eq!(surface["send_id"], key, "{surface}");
            assert_eq!(surface["message"], default["message"], "{surface}");
        }
    }
    for page in [&facts, &history] {
        let entries = page["messages"].as_array().unwrap();
        assert!(
            entries.iter().any(|entry| entry["role"] == "assistant"),
            "{page}"
        );
        for entry in entries {
            assert_eq!(
                entry.get("send_id").is_some(),
                entry.get("sender").is_some(),
                "{entry}"
            );
            assert!(
                !entry["message"]
                    .to_string()
                    .contains("Unkeyed from the phone."),
                "the refused send left a message: {entry}"
            );
        }
    }
    assert_eq!(facts["history_version"], plain["history_version"]);
    rig.running.shutdown().await;
}

/// A plan-named sender's `tool_result` send, accepted while a tool call runs, rides that
/// call's result (llm-runner `delivery_order`): the next model request carries its text
/// right after the result, every later request carries the same bytes, and no request
/// carries it as a message of its own. The session holds no message of its own for the
/// send either: it reads back delivered with that call, and no entry carries its text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_tool_result_send_rides_the_next_tool_result() {
    let recording = crate::opencode2::retry_observation::start().await;
    let rig = Rig::start("real-opencode2-tool-result").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_toolresultride1");
    let mut named = plan(&["aft", "prefrontal-core"]);
    named["senders"] = json!([{"module": "magic-context"}]);
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN with a reminder.", "send_id": "ride-1",
                "model": model(), "plan": named}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    // The model asked for `bash`, and the call is held in the tool provider.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == "bash")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the tool call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let mut provider = binding.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let reminder = json!({"prompt": "REMINDER_TEXT", "send_id": "reminder-1",
        "delivery": ["tool_result"]});
    let accepted = rig.call(&provider, "session.send", reminder.clone()).await;
    assert!(accepted.get("code").is_none(), "{accepted}");
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");

    let requests: Vec<String> = rig
        .captures()
        .iter()
        .map(|request| request["body"]["messages"].to_string())
        .filter(|messages| messages.contains("TOOL_TURN with a reminder."))
        .collect();
    let with_result: Vec<&String> = requests
        .iter()
        .filter(|messages| messages.contains("PROBE_TOOL"))
        .collect();
    assert!(!with_result.is_empty(), "{requests:?}");
    for messages in &with_result {
        assert!(
            messages.contains("PROBE_TOOL\\n\\nREMINDER_TEXT"),
            "a request sent the tool result without the reminder after it: {messages}"
        );
        assert_eq!(
            messages.matches("REMINDER_TEXT").count(),
            1,
            "the reminder went out apart from the tool result: {messages}"
        );
    }
    // The send lands when the call is answered, so nothing waits. The request carrying
    // the result goes out without asking: the plugin holds the session's last request,
    // and the reminder came with the call's answer, so nothing is left to ask for. While
    // steps are recorded, the plugin asks for that request anyway, only because it can't
    // join a recorded request to the last one.
    let native = native_of(&rig, &binding);
    let asked = || -> Vec<Value> {
        recording
            .rows(&native)
            .into_iter()
            .filter(|row| row["kind"] == "step_report")
            .map(|row| row["asked"]["must"].clone())
            .collect()
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while asked().len() < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a render went unreported: {:?}",
            asked()
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let unasked = if steps_recorded() {
        json!("nothing_to_join")
    } else {
        Value::Null
    };
    assert_eq!(asked()[1], unasked, "{:?}", asked());
    // The send reads back delivered, and the session holds it as an entry of its own,
    // delivered with the call it rode.
    let again = rig.call(&provider, "session.send", reminder).await;
    assert_eq!(again["delivered"]["as"], "step", "{again}");
    assert!(again["delivered"]["call_key"].is_string(), "{again}");
    let page = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    assert!(
        page["messages"].as_array().is_some_and(|m| !m.is_empty()),
        "{page}"
    );
    let own = page["messages"].as_array().unwrap().iter().find(|entry| {
        entry["message"].to_string().contains("REMINDER_TEXT")
            || entry["delivered_as"]["mode"] == "tool_result"
    });
    assert!(
        own.is_none(),
        "the reminder became a message of its own: {own:?}"
    );
    rig.running.shutdown().await;
}

/// OpenCode 2 keeps a call's result in the reply that made the call, and the receipt of a
/// send that went out with the result names that reply.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_rides_receipt_names_the_message_that_holds_the_result() {
    let rig = Rig::start("real-opencode2-ride-receipt").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_ridereceipt00001");
    let mut named = plan(&["aft", "prefrontal-core"]);
    named["senders"] = json!([{"module": "magic-context"}]);
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN with a reminder.", "send_id": "turn-1",
                "model": model(), "plan": named}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let called = || {
        let requests = rig.provider.requests.lock().unwrap();
        let mut calls = requests.iter();
        calls.any(|(module, body)| module == "aft" && body["name"] == "bash")
    };
    while !called() {
        assert!(
            std::time::Instant::now() < deadline,
            "the tool call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let mut sender = binding.clone();
    sender.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let ride = json!({"prompt": "REMINDER_TEXT", "send_id": "ride-1",
        "delivery": ["tool_result"]});
    let accepted = rig.call(&sender, "session.send", ride).await;
    assert!(accepted.get("code").is_none(), "{accepted}");
    gate.add_permits(1);
    let ended = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let status = rig
        .call(&sender, "session.send_status", json!({"send_id": "ride-1"}))
        .await;
    let page = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
    let message = super::tests_ride_receipt::named_message(&status, &page, "ride-1", "PROBE_TOOL");
    assert_eq!(message["type"], "assistant", "{message}");
    rig.running.shutdown().await;
}

/// A `tool_result` send accepted while a tool call runs lands on that call when the
/// module answers it, and the call's answer carries its text: the request that follows
/// goes out without asking the module, with the text right after the result, and the
/// send reads back delivered with the call it rode.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_send_rides_the_result_of_a_request_that_goes_out_without_asking() {
    let recording = crate::opencode2::retry_observation::start().await;
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-answered-ride", Some(mc.clone())).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "ANSWERED_RIDE_OUTPUT"}]}),
    );
    let binding = rig.binding("ses_answeredride0001");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    managed["senders"] = json!([{"module": "magic-context"}]);
    // A first turn, so the plugin holds a request to append to.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "A first turn, with no tool.", "send_id": "ride-turn-0",
                "model": model(), "plan": managed}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    // The second turn's tool call is held in the tool provider while the send arrives.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "EACH_TOOL, then answer.", "send_id": "ride-turn-1"}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == "bash")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the tool call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let mut provider = binding.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let reminder = json!({"prompt": "ANSWERED_RIDE_TEXT", "send_id": "answered-ride-1",
        "delivery": ["tool_result"]});
    let accepted = rig.call(&provider, "session.send", reminder.clone()).await;
    assert!(accepted.get("code").is_none(), "{accepted}");
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");

    let requests: Vec<Vec<String>> = rig
        .captured_messages()
        .into_iter()
        .map(|messages| {
            messages
                .into_iter()
                .filter(|message| {
                    serde_json::from_str::<Value>(message).unwrap()["role"] != "system"
                })
                .collect()
        })
        .collect();
    assert_eq!(
        requests.len(),
        3,
        "one request, then a tool call and its answer: {requests:?}"
    );
    let native = native_of(&rig, &binding);
    let reports = || -> Vec<Value> {
        recording
            .rows(&native)
            .into_iter()
            .filter(|row| row["kind"] == "step_report")
            .map(|row| row["asked"].clone())
            .collect()
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while reports().len() < requests.len() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a render went unreported: {:?}",
            reports()
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    // The send reads back delivered with the call it rode.
    let again = rig.call(&provider, "session.send", reminder).await;
    assert_eq!(again["delivered"]["as"], "step", "{again}");
    assert!(again["delivered"]["call_key"].is_string(), "{again}");
    let asked = reports();
    let carrying = requests[2].join("\n");
    assert!(
        carrying.contains("ANSWERED_RIDE_OUTPUT\\n\\nANSWERED_RIDE_TEXT"),
        "the request sent the tool result without the send after it: {carrying}"
    );
    assert_eq!(
        carrying.matches("ANSWERED_RIDE_TEXT").count(),
        1,
        "the send went out apart from the tool result: {carrying}"
    );
    // The request that carries the result has nothing to ask for: the tool call's
    // answer brought the send.
    assert!(
        asked[2]["must"].is_null() && asked[2]["unasked_at_ms"].is_u64(),
        "the request that carried the send asked the module: {asked:?}"
    );
    rig.running.shutdown().await;
}

/// A send whose list names `tool_result` first and then `steer` and `idle_start`,
/// accepted while a plan tool call is held, rides that call's result (llm-runner
/// `delivery_order`: the first possible mode wins, and a tool result is about to be sent
/// for the first time). Steer is possible all along too, and OpenCode 2 stores no row
/// for the call while it runs, yet the send is never steered in as a message of its
/// own: no transcript entry holds its text, and its receipt names the carrying call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_send_listing_tool_result_first_rides_the_held_calls_result() {
    let rig = Rig::start("real-opencode2-first-possible").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_firstpossible01");
    let mut named = plan(&["aft", "prefrontal-core"]);
    // The sender may list `idle_start`, and so start a run.
    named["senders"] = json!([{"module": "magic-context", "idle_start": true}]);
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN with a listed reminder.", "send_id": "first-1",
                "model": model(), "plan": named}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == "bash")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the tool call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let mut provider = binding.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let reminder = json!({"prompt": "LISTED_REMINDER", "send_id": "listed-1",
        "delivery": ["tool_result", "steer", "idle_start"]});
    let accepted = rig.call(&provider, "session.send", reminder.clone()).await;
    assert!(accepted.get("code").is_none(), "{accepted}");
    // Hold the call for a while. About twice a second, the runner asks the OpenCode 2
    // server whether the session is still running and decides again how the waiting
    // send goes out; a steer would be chosen at the first of those checks.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");

    let receipt = rig.call(&provider, "session.send", reminder).await;
    assert_eq!(receipt["delivered"]["as"], "step", "{receipt}");
    assert!(
        receipt["delivered"]["call_key"].is_string(),
        "the receipt names no carrying call: {receipt}"
    );
    let page = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    let own: Vec<&Value> = page["messages"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"))
        .iter()
        .filter(|entry| entry["message"].to_string().contains("LISTED_REMINDER"))
        .collect();
    assert!(own.is_empty(), "the send was an entry, not a ride: {own:?}");
    let with_result: Vec<String> = rig
        .captures()
        .iter()
        .map(|request| request["body"]["messages"].to_string())
        .filter(|messages| messages.contains("PROBE_TOOL"))
        .collect();
    assert!(
        !with_result.is_empty(),
        "no request carried the tool result"
    );
    for messages in &with_result {
        assert!(
            messages.contains("PROBE_TOOL\\n\\nLISTED_REMINDER"),
            "a request sent the tool result without the send after it: {messages}"
        );
        assert_eq!(
            messages.matches("LISTED_REMINDER").count(),
            1,
            "the send went out apart from the tool result: {messages}"
        );
    }
    rig.running.shutdown().await;
}

/// Wait up to a minute for `done`, failing with `what` after that.
async fn wait_until(what: &str, done: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !done() {
        assert!(std::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// A real OpenCode 2.2.3 turn of two model steps (a `bash` call, then the answer)
/// publishes one step hint per step (`step.finished.v1`, `runner::step_events`), each a
/// body a reader decodes from the live subject, naming the step's stored message and
/// the nonzero token counts OpenCode stored for it, all ahead of the turn's end. Their
/// counts add up to the run's own usage.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_two_step_turn_publishes_a_step_hint_per_step() {
    use crate::session_events::STEP_FINISHED;
    let rig = Rig::start("real-opencode2-step-hints").await;
    rig.runner.set_step_message_id(true);
    let publisher = crate::session_events::Publisher::open(
        rig.store.clone(),
        &crate::health::Health::default(),
    )
    .unwrap();
    rig.runner.set_step_publisher(publisher.clone());
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let binding = rig.binding("ses_stephints01");
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN, then answer.", "send_id": "steps-1",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let ended = |queued: &[crate::session_events::Notice]| {
        queued.iter().position(|n| n.event_name == "turn_ended")
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let queued = loop {
        let queued = publisher.pending_for_test(0).await;
        if ended(&queued).is_some() {
            break queued;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the turn's end never reached the publisher: {queued:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    let end = ended(&queued).unwrap();
    let steps: Vec<(usize, &crate::session_events::Notice)> = queued
        .iter()
        .enumerate()
        .filter(|(_, n)| n.event_name == STEP_FINISHED)
        .collect();
    assert_eq!(steps.len(), 2, "{queued:?}");
    println!("REAL_OPENCODE2_STEP_FINISHED_BODY {}", steps[1].1.body);
    let hints: Vec<cortexkit_role_llm_runner::step_events::StepFinished> = steps
        .iter()
        .map(|(position, notice)| {
            assert!(
                *position < end,
                "a step hint after the turn's end: {queued:?}"
            );
            let subject = notice.subject_for("acme", crate::MODULE_ID).unwrap();
            cortexkit_role_llm_runner::step_events::decode_step_finished(
                &subject,
                notice.body.as_bytes(),
            )
            .unwrap()
        })
        .collect();
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    for hint in &hints {
        let reply = read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == hint.step_id)
            .unwrap();
        assert_eq!(hint.message_id.as_deref(), reply["mid"].as_str());
        assert_eq!(hint.run_id, run_id.as_str().unwrap(), "{hint:?}");
        assert_eq!(hint.session_ref, binding.session_ref().unwrap(), "{hint:?}");
        assert_eq!(hint.harness, "opencode2", "{hint:?}");
        assert_eq!(hint.terminal_status, "completed", "{hint:?}");
        assert_eq!(
            hint.harness_step_ref.as_ref(),
            Some(&hint.step_id),
            "{hint:?}"
        );
        assert!(
            !hint.provider.is_empty() && !hint.model.is_empty(),
            "{hint:?}"
        );
        assert!(hint.input_tokens.is_some_and(|n| n > 0), "{hint:?}");
        assert!(hint.output_tokens.is_some_and(|n| n > 0), "{hint:?}");
        assert!(
            0 < hint.started_at_ms && hint.started_at_ms <= hint.finished_at_ms,
            "{hint:?}"
        );
    }
    assert!(hints[0].seq < hints[1].seq, "{hints:?}");
    assert_ne!(hints[0].step_id, hints[1].step_id);
    assert_eq!(hints[0].finish_reason.as_deref(), Some("tool_calls"));
    assert_eq!(hints[1].finish_reason.as_deref(), Some("stop"));
    // The hints carry the counts the run's own usage sums.
    assert_eq!(status["usage"]["steps"], 2, "{status}");
    let total =
        |field: &str,
         hint: fn(&cortexkit_role_llm_runner::step_events::StepFinished) -> Option<u64>| {
            assert_eq!(
                status["usage"][field].as_u64(),
                hints.iter().filter_map(hint).reduce(|a, b| a + b),
                "{field}: {status}"
            );
        };
    total("input_tokens", |h| h.input_tokens);
    total("output_tokens", |h| h.output_tokens);
    rig.running.shutdown().await;
}

/// An OpenCode 2 run's tool calls are its call records (`run.tool_calls`): OpenCode 2
/// keeps a call in its reply's `content` items, and once the reply is stored the run
/// lists the plan tool call with its outcome, its stored result's size, the module it
/// went to and the key the plugin ran it by, the same key `session.read` serves for it.
/// The list reads the same after a module restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_runs_tool_calls_are_listed() {
    let mut rig = Rig::start("real-opencode2-run-tool-calls").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let binding = rig.binding("ses_runtoolcalls01");
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN, then answer.", "send_id": "calls-1",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let calls = rig
        .call(&binding, "run.tool_calls", json!({"run_id": run_id}))
        .await;
    let listed = calls["calls"]
        .as_array()
        .unwrap_or_else(|| panic!("{calls}"));
    assert_eq!(listed.len(), 1, "{calls}");
    let call = &listed[0];
    assert_eq!(call["name"], "bash", "{call}");
    assert_eq!(call["outcome"], "succeeded", "{call}");
    assert!(
        call["result_bytes"].as_u64().is_some_and(|n| n > 0),
        "{call}"
    );
    let key = call["call_key"].as_str().unwrap_or_default();
    let tool_call_id = call["tool_call_id"].as_str().unwrap_or_default();
    assert!(
        !tool_call_id.is_empty() && key.ends_with(&format!("/{tool_call_id}")),
        "a call's key names its message and its call: {call}"
    );
    assert_eq!(call["dispatched_to"], "aft", "{call}");
    assert_eq!(call["position"], 0, "{call}");
    assert_eq!(call["result_ordinal"], call["ordinal"], "{call}");
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": call["ordinal"], "limit": 1}),
        )
        .await;
    assert_eq!(
        read["messages"][0]["tool_calls"][0]["call_key"], key,
        "{read}"
    );
    assert_eq!(
        read["messages"][0]["tool_calls"][0]["dispatched_to"], "aft",
        "{read}"
    );

    rig.restart().await;
    let after = rig
        .call(&binding, "run.tool_calls", json!({"run_id": run_id}))
        .await;
    assert_eq!(after, calls, "the list changed across a module restart");
    rig.running.shutdown().await;
}

/// Sends that rode a tool result are served as notices (llm-runner `notices`) on the
/// message holding the carrying tool item, at that item's index, under the call's key,
/// with who sent them and, for the owner's, the agent whose words they carry. A
/// `notice_delivered` event says so when each lands, and neither the landing nor the
/// facts move the history version. The ride receipt names the same call key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_ride_is_a_notice_on_its_carrying_message() {
    let rig = Rig::start("real-opencode2-notices").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_noticesridden01");
    let mut named = plan(&["aft", "prefrontal-core"]);
    named["senders"] = json!([{"module": "magic-context"}]);
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN with notices.", "send_id": "notices-1",
                "model": model(), "plan": named}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == "bash")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the tool call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let before = rig.call(&binding, "session.head", json!({})).await;
    let mut provider = binding.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let reminder = json!({"prompt": "REMINDER_TEXT", "send_id": "reminder-1",
        "delivery": ["tool_result"]});
    let accepted = rig.call(&provider, "session.send", reminder.clone()).await;
    assert!(accepted.get("code").is_none(), "{accepted}");
    // The owner relays an agent's words the same way.
    let relayed = json!({"prompt": "RELAYED_TEXT", "send_id": "relayed-1",
        "delivery": ["tool_result"], "speaks_for": {"agent_id": "agent-a"}});
    let accepted = rig.call(&binding, "session.send", relayed.clone()).await;
    assert!(accepted.get("code").is_none(), "{accepted}");
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");

    let receipt = rig.call(&provider, "session.send", reminder).await;
    let call_key = receipt["delivered"]["call_key"]
        .as_str()
        .unwrap_or_else(|| panic!("the ride receipt names no call key: {receipt}"))
        .to_owned();
    let facts = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
    let entries = facts["messages"].as_array().unwrap();
    let carrying: Vec<&Value> = entries
        .iter()
        .filter(|entry| entry.get("notices").is_some())
        .collect();
    assert_eq!(carrying.len(), 1, "{facts}");
    let carrying = carrying[0];
    let mid = carrying["mid"].as_str().unwrap().to_owned();
    // The fact sits at the stored index of the tool item that made the call.
    let part = carrying["message"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .position(|item| {
            item["type"] == "tool" && format!("{mid}/{}", item["id"].as_str().unwrap()) == call_key
        })
        .unwrap_or_else(|| panic!("no tool item is keyed {call_key}: {carrying}"));
    let expected = json!([
        {"part": part, "call_key": call_key, "send_id": "reminder-1", "sender": "magic-context",
            "text": "REMINDER_TEXT", "delivered_as": "tool_result"},
        {"part": part, "call_key": call_key, "send_id": "relayed-1", "sender": "prefrontal-core",
            "text": "RELAYED_TEXT", "delivered_as": "tool_result", "speaks_for": {"agent_id": "agent-a"}},
    ]);
    assert_eq!(carrying["notices"], expected, "{carrying}");
    // The stored message is untouched: neither ride is inside it.
    assert!(!carrying["message"].to_string().contains("REMINDER_TEXT"));
    let plain = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    assert!(
        plain["messages"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry.get("notices").is_none()),
        "{plain}"
    );
    let display = rig
        .call(
            &binding,
            "session.history",
            json!({"limit": 50, "form": "display"}),
        )
        .await;
    let row = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == mid)
        .unwrap();
    assert_eq!(row["row"]["notices"], expected, "{row}");
    let after = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(after["history_version"], before["history_version"]);
    assert_eq!(facts["history_version"], before["history_version"]);
    // Each landing was announced on the stream.
    let mut live = rig
        .runner
        .subscribe(&binding, &json!({"from": "start"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let mut events = Vec::new();
    typed_events(&rig.runner, &mut live, &mut events);
    let delivered: Vec<&Value> = events
        .iter()
        .filter(|event| event["type"] == "notice_delivered")
        .collect();
    assert_eq!(
        delivered,
        [
            &json!({"type": "notice_delivered", "mid": mid, "part": part, "call_key": call_key,
                "send_id": "reminder-1", "sender": "magic-context", "text": "REMINDER_TEXT"}),
            &json!({"type": "notice_delivered", "mid": mid, "part": part, "call_key": call_key,
                "send_id": "relayed-1", "sender": "prefrontal-core", "text": "RELAYED_TEXT",
                "speaks_for": {"agent_id": "agent-a"}}),
        ],
        "{events:?}"
    );
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_sends_a_datetime_notice() {
    use super::test_datetime as datetime;

    let rig = Rig::start("real-opencode2-datetime").await;
    let binding = rig.binding("ses_datetimeopencode2");
    let describe = rig.call(&binding, "role.describe", json!({})).await;
    let plan = datetime::plan_with_sender(plan(&["prefrontal-core"]), "prefrontal-core");
    let opening = rig
        .turn(
            &binding,
            json!({"prompt": "Open the session.", "send_id": "open", "model": model(), "plan": plan}),
        )
        .await;
    assert_eq!(opening["state"], "completed", "{opening}");
    let status = rig.turn(&binding, datetime::notice()).await;
    assert_eq!(status["state"], "completed", "{status}");

    let page = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 10, "include_display_facts": true}),
        )
        .await;
    let entry = datetime::assert_notice(&page);
    let notice = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": entry["ordinal"], "limit": 1, "include_display_facts": true}),
        )
        .await;
    assert_eq!(datetime::assert_notice(&notice)["mid"], entry["mid"]);
    datetime::record("session-read-opencode2.json", &notice);
    datetime::check_and_record_describe("opencode2", &describe);
    rig.running.shutdown().await;
}

/// A send's display marks (llm-runner `message_marks`) are kept with the send and
/// served beside its sender on opted-in reads, raw history and display rows, never in
/// the stored message or a default read. An agent name the contract's grammar refuses,
/// or `speaks_for` from a sender that doesn't own the session's scope, is refused naming
/// the member, before anything is written. (Both marks at once are accepted here, since
/// OpenCode 2 declares `notice_with_speaks_for`.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_marks_are_served_and_refused_before_any_write() {
    let rig = Rig::start("real-opencode2-marks").await;
    let binding = rig.binding("ses_marksservedone1");
    let mut named = plan(&["prefrontal-core"]);
    named["senders"] = json!([{"module": "phone-sender", "idle_start": true}]);
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "Relayed words.", "send_id": "marks-1", "model": model(),
                "plan": named, "speaks_for": {"agent_id": "agent-a"}}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let second = rig
        .turn(
            &binding,
            json!({"prompt": "Automatic words.", "send_id": "marks-2", "notice": true}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    let user = |page: &Value, text: &str| -> Value {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| {
                let shown = if entry["row"].is_object() {
                    &entry["row"]
                } else {
                    &entry["message"]
                };
                shown.to_string().contains(text)
                    && entry["row"]["role"] != "assistant"
                    && entry["role"] != "assistant"
            })
            .cloned()
            .unwrap_or_else(|| panic!("no entry for {text}: {page}"))
    };
    let facts = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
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
    let plain = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    for (text, speaks_for, notice) in [
        (
            "Relayed words.",
            json!({"agent_id": "agent-a"}),
            Value::Null,
        ),
        ("Automatic words.", Value::Null, json!(true)),
    ] {
        for surface in [
            user(&facts, text),
            user(&history, text),
            user(&display, text)["row"].clone(),
        ] {
            assert_eq!(surface["sender"], "prefrontal-core", "{surface}");
            assert_eq!(surface["speaks_for"], speaks_for, "{surface}");
            assert_eq!(surface["notice"], notice, "{surface}");
        }
        let default = user(&plain, text);
        assert!(default.get("speaks_for").is_none() && default.get("notice").is_none());
        assert!(!default["message"].to_string().contains("agent-a"));
    }
    // Refusals write nothing: the session's pages, head and baseline stay as they were.
    let before = written(&rig, &binding).await;
    let refusal = |send: Value, as_binding: &super::Binding| {
        let body = json!({"method": "session.send", "params": send}).to_string();
        let runner = rig.runner.clone();
        let as_binding = as_binding.clone();
        async move {
            runner
                .dispatch(&as_binding, body.as_bytes())
                .await
                .unwrap_err()
        }
    };
    let misnamed = refusal(
        json!({"prompt": "Misnamed.", "send_id": "marks-3",
            "speaks_for": {"agent_id": "agent-a", "name": "x".repeat(65)}, "notice": true}),
        &binding,
    )
    .await;
    assert_eq!(misnamed.code, "invalid_params");
    assert_eq!(misnamed.detail.unwrap()["field"], "speaks_for.name");
    let mut phone = binding.clone();
    phone.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "phone-sender".into(),
    });
    let carried = refusal(
        json!({"prompt": "Not mine to carry.", "send_id": "phone-1",
            "delivery": ["idle_start"], "speaks_for": {"agent_id": "agent-a"}}),
        &phone,
    )
    .await;
    assert_eq!(carried.code, "invalid_params");
    assert_eq!(carried.detail.unwrap()["field"], "speaks_for");
    assert_eq!(
        written(&rig, &binding).await,
        before,
        "a refused send wrote something"
    );
    rig.running.shutdown().await;
}

/// What a send could have written to a session: its pages, its head and its baseline.
async fn written(rig: &Rig, binding: &super::Binding) -> (Value, Value, Value) {
    (
        rig.call(
            binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await,
        rig.call(binding, "session.head", json!({})).await,
        rig.call(binding, "session.baseline", json!({})).await,
    )
}

mod mid_run_rich_ui;
mod model_change;

/// A compaction view decides which sends still ride a tool result: once the session's
/// provider applies a view that drops the reminder from the carrying tool part's
/// `delivered` list, the next request carries the tool result alone, with no reminder
/// text anywhere, where the requests before it carried the reminder right after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_view_dropping_a_ride_sends_its_result_without_it() {
    use cortexkit_role_compaction::view::{Edit, EditOp, View};
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-ride-dropped", Some(mc.clone())).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_ridedropped1");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["senders"] = json!([{"module": "magic-context"}]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN with a reminder.", "send_id": "ride-dropped-1",
                "model": model(), "plan": managed}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == "bash")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the tool call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let mut provider = binding.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let accepted = rig
        .call(
            &provider,
            "session.send",
            json!({"prompt": "REMINDER_TEXT", "send_id": "reminder-dropped-1",
                "delivery": ["tool_result"]}),
        )
        .await;
    assert!(accepted.get("code").is_none(), "{accepted}");
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let carried: Vec<String> = rig
        .captures()
        .iter()
        .map(|request| request["body"]["messages"].to_string())
        .filter(|messages| messages.contains("PROBE_TOOL"))
        .collect();
    assert!(!carried.is_empty(), "no request carried the tool result");
    for messages in &carried {
        assert!(
            messages.contains("PROBE_TOOL\\n\\nREMINDER_TEXT"),
            "before the view, a request sent the tool result without the reminder: {messages}"
        );
    }

    // The provider drops the reminder from the carrying part's `delivered` list.
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    let page = rig
        .call(
            &provider,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        )
        .await;
    let (mid, part) = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"))
        .iter()
        .find_map(|entry| {
            let part = entry["parts"].as_array()?.iter().find(|part| {
                part["delivered"]
                    .as_array()
                    .is_some_and(|delivered| !delivered.is_empty())
            })?;
            Some((entry["mid"].clone(), part.clone()))
        })
        .unwrap_or_else(|| panic!("no tool part carries the reminder: {page}"));
    assert_eq!(part["delivered"][0]["text"], "REMINDER_TEXT", "{part}");
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Replace {
                mid: mid.as_str().unwrap().into(),
                part: part["id"].as_str().unwrap().into(),
                field: "delivered".into(),
                value: json!([]),
                expect: part["digest"].as_str().unwrap().into(),
            },
        )],
    );
    let applied = rig
        .call(&provider, "session.apply_view", json!({"view": view}))
        .await;
    assert_eq!(applied["answer"], "accepted", "{applied}");

    let status = rig
        .turn(
            &binding,
            json!({"prompt": "AFTER_TURN without the reminder.", "send_id": "ride-dropped-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let after = rig
        .captures()
        .into_iter()
        .rfind(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("AFTER_TURN without the reminder.")
        })
        .expect("the model got the turn after the view");
    let messages = after["body"]["messages"].to_string();
    assert!(
        messages.contains("PROBE_TOOL"),
        "the view kept the tool result, yet it is gone: {messages}"
    );
    assert!(
        !messages.contains("REMINDER_TEXT"),
        "the view dropped the reminder, yet the request carries it: {messages}"
    );
    rig.running.shutdown().await;
}

/// Core's inbox bundles are the session owner's own sends marked `notice: true`
/// (llm-runner `message_marks`). The compaction provider's `session.entries` serves each
/// as a notice naming the owner, however it went out: steered into the running turn or
/// started on the idle session, as a user entry whose notice origin names the owner;
/// ridden on a tool result, as the carrying tool part's `delivered` item naming the
/// owner, with no entry of its own. The owner's unmarked prompt stays a turn, with no
/// origin.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_the_owners_notices_reach_compaction_as_notices() {
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-owner-notices", Some(mc.clone())).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_ownernotices1");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN before the inbox.", "send_id": "owner-turn",
                "model": model(), "plan": managed}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == "bash")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the tool call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    // While the call is held, one bundle rides its result and one is steered into the
    // running turn.
    for (prompt, send_id, delivery) in [
        ("INBOX_RIDE", "inbox-ride", json!(["tool_result"])),
        ("INBOX_STEER", "inbox-steer", json!(["steer"])),
    ] {
        let accepted = rig
            .call(
                &binding,
                "session.send",
                json!({"prompt": prompt, "send_id": send_id, "delivery": delivery,
                    "notice": true}),
            )
            .await;
        assert!(accepted.get("code").is_none(), "{accepted}");
    }
    // About twice a second, the runner decides again how a waiting send goes out: the
    // steer goes in at the first of those checks, while the call is still held.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    // Idle now: the next bundle starts a run of its own.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "INBOX_IDLE", "send_id": "inbox-idle",
                "delivery": ["idle_start"], "notice": true}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");

    let mut provider = binding.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    let page = rig
        .call(
            &provider,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        )
        .await;
    let entries = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"));
    let user = |text: &str| -> Vec<&Value> {
        entries
            .iter()
            .filter(|entry| entry["role"] == "user" && entry["parts"].to_string().contains(text))
            .collect()
    };
    for text in ["INBOX_STEER", "INBOX_IDLE"] {
        let found = user(text);
        assert_eq!(found.len(), 1, "{text}: {page}");
        assert_eq!(
            found[0]["notice"],
            json!({"sender": "prefrontal-core"}),
            "{text}: {page}"
        );
    }
    let turn = user("TOOL_TURN before the inbox.");
    assert_eq!(turn.len(), 1, "{page}");
    assert!(turn[0].get("notice").is_none(), "{page}");
    // The ride is an item of the carrying tool part, and no entry of its own.
    assert!(user("INBOX_RIDE").is_empty(), "{page}");
    let ridden: Vec<&Value> = entries
        .iter()
        .flat_map(|entry| entry["parts"].as_array().into_iter().flatten())
        .flat_map(|part| part["delivered"].as_array().into_iter().flatten())
        .collect();
    assert_eq!(ridden.len(), 1, "{page}");
    assert_eq!(ridden[0]["sender"], "prefrontal-core", "{page}");
    assert_eq!(ridden[0]["text"], "INBOX_RIDE", "{page}");
    rig.running.shutdown().await;
}

/// Another agent's words relayed into a head as a notice (llm-runner
/// `notice_with_speaks_for`) reach a compaction provider that declares
/// `compaction-entry-speaks-for/v1` as that agent's words, on real OpenCode 2. The user
/// entry the relayed send wrote carries `speaks_for` with the agent's name beside its
/// notice origin, in full and compact `session.entries` pages and in the notices the
/// provider is sent. The owner's own prompt carries no agent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_relayed_agent_notice_reaches_compaction_as_the_agents_words() {
    let mc = Arc::new(super::test_providers::Mc::default());
    mc.provides
        .lock()
        .unwrap()
        .push(cortexkit_role_compaction::COMPACTION_ENTRY_SPEAKS_FOR_PROVIDES.into());
    let rig = Rig::start_with("real-opencode2-relayed-agent", Some(mc.clone())).await;
    let binding = rig.binding("ses_relayedagent1");
    let mut managed = plan(&["prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "OWNER_TURN first.", "send_id": "owner-turn",
                "model": model(), "plan": managed}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let speaker = json!({"agent_id": "agent-a", "name": "Ada"});
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "RELAYED_WORDS from agent a.", "send_id": "relayed",
                "delivery": ["idle_start"], "notice": true, "speaks_for": speaker}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(
        !mc.calls_to("compaction.setup").is_empty(),
        "{:?}",
        mc.calls.lock().unwrap()
    );

    let mut provider = binding.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    let mut relayed_mid = None;
    for detail in ["full", "compact"] {
        let page = rig
            .call(
                &provider,
                "session.entries",
                json!({"select": {"by": "after"}, "detail": detail}),
            )
            .await;
        let entries = page["entries"]
            .as_array()
            .unwrap_or_else(|| panic!("{page}"));
        let user = |text: &str| -> Vec<&Value> {
            entries
                .iter()
                .filter(|entry| {
                    entry["role"] == "user" && entry["parts"].to_string().contains(text)
                })
                .collect()
        };
        let relayed = user("RELAYED_WORDS");
        assert_eq!(relayed.len(), 1, "{detail}: {page}");
        assert_eq!(relayed[0]["speaks_for"], speaker, "{detail}: {page}");
        assert_eq!(
            relayed[0]["notice"],
            json!({"sender": "prefrontal-core"}),
            "{detail}: {page}"
        );
        relayed_mid = relayed[0]["mid"].as_str().map(str::to_owned);
        let turn = user("OWNER_TURN first.");
        assert_eq!(turn.len(), 1, "{detail}: {page}");
        assert!(turn[0].get("speaks_for").is_none(), "{detail}: {page}");
        let named: Vec<&Value> = entries
            .iter()
            .filter(|entry| entry.get("speaks_for").is_some())
            .collect();
        assert_eq!(named.len(), 1, "{detail}: {page}");
    }
    // A notice carries the relayed entry with its agent too; notices go out in the
    // background after each write, so wait for one that carries it.
    let relayed_mid = relayed_mid.unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let noticed: Vec<Value> = mc
            .calls_to("compaction.notice")
            .iter()
            .flat_map(|notice| {
                notice["params"]["entries"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
            })
            .filter(|entry| entry["mid"] == relayed_mid.as_str())
            .collect();
        if let Some(entry) = noticed.first() {
            assert!(
                noticed.iter().all(|entry| entry["speaks_for"] == speaker),
                "{noticed:?}"
            );
            assert_eq!(
                entry["notice"],
                json!({"sender": "prefrontal-core"}),
                "{entry}"
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no notice carried the relayed entry: {:?}",
            mc.calls_to("compaction.notice")
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    rig.running.shutdown().await;
}
/// A tool call its provider holds (for example, while waiting for approval) completes on
/// OpenCode 2 once the provider settles it: the module keeps the
/// call open, collects the provider's late result, and the model's next request carries
/// that result as the call's output.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_held_tool_call_completes_with_its_late_result() {
    // A short slice, so the plugin asks again several times while the call is held.
    crate::head_tools::set_wait_slice_for_test(std::time::Duration::from_millis(500));
    held_call_completes("real-opencode2-held-call", "ses_heldcall1", 2).await;
}

/// The same, with the call held for over six and a half minutes before its late result,
/// as a person may take to consent, under the module's own 50 s slice: no request
/// between the plugin and the module stays open long enough for OpenCode 2's runtime to
/// give up on it (Bun cuts a fetch at 360 s). Runs only when asked by name; it takes
/// seven minutes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model; seven minutes"]
async fn real_opencode2_held_tool_call_outlives_five_minutes() {
    crate::head_tools::set_wait_slice_for_test(std::time::Duration::from_secs(50));
    held_call_completes("real-opencode2-held-long", "ses_heldcall2", 400).await;
}

/// Hold a `bash` call in the provider for `hold_secs`, then settle it through the
/// provider's late results, and check the run waits for it and completes with it.
async fn held_call_completes(rig_name: &str, session: &str, hold_secs: u64) {
    let rig = Rig::start(rig_name).await;
    // Only a tool answering in `tool-result/v1` can hold a call, as Basal's codemode does.
    rig.provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "awaiting_consent"}}),
    );
    let binding = rig.binding(session);
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN held for consent.", "send_id": "held-1",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    // The model asked for `bash`, and the provider holds the call.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let call_key = loop {
        let found = rig
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .find(|(module, body)| module == "aft" && body["name"] == "bash")
            .map(|(_, body)| body.clone());
        if let Some(body) = found {
            break body["call_key"]
                .as_str()
                .or_else(|| body["arguments"]["call_key"].as_str())
                .unwrap_or_else(|| panic!("the call carries no key: {body}"))
                .to_owned();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the tool call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    // Held, the run waits: no request after the call goes out yet.
    let writes = rig.runner.store.write_sites();
    tokio::time::sleep(std::time::Duration::from_secs(hold_secs)).await;
    let wrote: Vec<_> = rig
        .runner
        .store
        .write_sites()
        .into_iter()
        .filter(|(site, n)| writes.get(site) != Some(n))
        .map(|(site, n)| (site.clone(), n - writes.get(&site).copied().unwrap_or(0)))
        .collect();
    eprintln!("writes while the call was held for {hold_secs} s: {wrote:?}");
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run_id}))
        .await;
    assert_eq!(status["state"], "active", "{status}");
    assert!(
        !rig.captures()
            .iter()
            .any(|request| request["body"]["messages"]
                .to_string()
                .contains("CONSENTED")),
        "a result went out before the provider settled the call"
    );

    // The provider settles the call for the session's scope, as Basal does once the
    // person consents.
    let scope = rig
        .provider
        .opened
        .lock()
        .unwrap()
        .iter()
        .find(|(module, _, _)| module == "aft")
        .map(|(_, _, scope)| scope.clone())
        .expect("a route to aft was opened");
    let owner = match &scope.owner {
        subc_protocol::Principal::Reserved { module_id } => format!("reserved:{module_id}"),
        other => panic!("{other:?}"),
    };
    let entry = cortexkit_role_tool_provider::late_results::LateEntry::new(
        "result",
        &owner,
        &scope.scope_ref,
        scope.epoch,
        format!("reserved:{}", crate::MODULE_ID),
        &call_key,
        "consented",
        1_780_000_000_000,
    )
    .with_result(json!({"content": [{"type": "text", "text": "CONSENTED"}]}));
    rig.provider
        .late
        .lock()
        .unwrap()
        .push(serde_json::to_value(entry).unwrap());
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(
        rig.captures()
            .iter()
            .any(|request| request["body"]["messages"]
                .to_string()
                .contains("CONSENTED")),
        "no request carried the late result"
    );
    rig.running.shutdown().await;
}

/// A call the provider holds when the module crashes and its server stops with it. The
/// plugin's `execute` records the held call under OpenCode 2's own key
/// (`<message id>/<call id>`); the module stops serving the plugin, as a crash does, and
/// starts again over the same store. The server stopped with a tool call in flight, so the
/// run ends `interrupted`, the call is answered an interim unknown, and the provider's late
/// result, which comes after the restart, reaches the session once as the call's notice at
/// its next turn. The provider was asked to run the call once.
///
/// The rig restarts in-process: the first start's tasks can still run in the test
/// process.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_held_tool_call_survives_a_module_restart() {
    use crate::runner::store::tool_call_records::CallState;
    crate::head_tools::set_wait_slice_for_test(std::time::Duration::from_millis(500));
    let mut rig = Rig::start("real-opencode2-held-restart").await;
    rig.provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "awaiting_consent"}}),
    );
    let session = "ses_heldrestart01";
    let binding = rig.binding(session);
    let reference = binding.session_ref().unwrap();
    // The provider's notices reach the session only under a sender grant of its own.
    let mut held_plan = plan(&["aft", "prefrontal-core"]);
    match held_plan["senders"].as_array_mut() {
        Some(senders) => senders.push(json!({"module": "aft"})),
        None => held_plan["senders"] = json!([{"module": "aft"}]),
    }
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN held across a restart.", "send_id": "held-restart-1",
                "model": model(), "plan": held_plan}),
        )
        .await;
    assert!(!started["run_id"].is_null(), "{started}");
    let bash_requests = |provider: &FakeProvider| -> Vec<Value> {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, body)| module == "aft" && body["name"] == "bash")
            .map(|(_, body)| body.clone())
            .collect()
    };
    // The plugin sent the call, and the provider holds it: its record says so.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let sent = loop {
        let sent = bash_requests(&rig.provider).first().cloned();
        if let Some(sent) = sent.filter(|sent| {
            let key = sent["call_key"].as_str().unwrap_or_default();
            rig.runner
                .tool_call_record(&reference, key)
                .unwrap()
                .is_some_and(|record| record.state == CallState::Held)
        }) {
            break sent;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the call was never held"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    let call_key = sent["call_key"].as_str().unwrap().to_owned();
    assert!(
        call_key.starts_with("msg_") && call_key.contains('/'),
        "not OpenCode 2's own key: {call_key}"
    );
    let scope = rig
        .provider
        .opened
        .lock()
        .unwrap()
        .iter()
        .find(|(module, _, _)| module == "aft")
        .map(|(_, _, scope)| scope.clone())
        .expect("a route to aft was opened");

    // A crash: the module is gone before the server stops, so the plugin's cancel of the
    // call, as its tool is aborted, reaches no module. (An orderly stop serves that cancel,
    // and the call's record ends `cancelled`.)
    rig.running.stop_serving();
    rig.restart().await;

    // The stop ended the server while the provider held the call, so the run was cut with a
    // tool call in flight: it ends `interrupted` with the stop's reason instead of resuming
    // (ARCHITECTURE.md, Lifecycle, Stop). Its call is answered an interim unknown, which
    // keeps the transcript valid, and the result the provider reports late is owed to the
    // session as a notice keyed by the call (llm-runner `call_yield`), never as a rewrite
    // of a result the model may already have seen.
    let run = started["run_id"].clone();
    let status = settle(&rig.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "interrupted", "{status}");
    assert_eq!(status["reason"], "runner_shutdown", "{status}");
    let owed = |rig: &Rig| {
        rig.runner
            .waiting_notices()
            .unwrap()
            .into_iter()
            .any(|waiting| waiting.session_ref == reference && waiting.call_key == call_key)
    };
    assert!(
        owed(&rig),
        "the call's late result isn't owed to the session"
    );
    // The interim unknown is the call's answer until the host's own stored result for the
    // call is taken in, which leaves only a tombstone of the record.
    let record = rig
        .runner
        .tool_call_record(&reference, &call_key)
        .unwrap()
        .expect("the call's record outlived the restart");
    match record.state {
        CallState::Done => assert_eq!(
            record.outcome.as_ref().unwrap()["outcome"],
            "outcome_unknown",
            "{record:?}"
        ),
        CallState::Tombstone => {}
        _ => panic!("the cut call wasn't answered: {record:?}"),
    }
    // The provider settles the call after the restart, for the scope it was sent under.
    let owner = match &scope.owner {
        subc_protocol::Principal::Reserved { module_id } => format!("reserved:{module_id}"),
        other => panic!("{other:?}"),
    };
    let entry = cortexkit_role_tool_provider::late_results::LateEntry::new(
        "result",
        &owner,
        &scope.scope_ref,
        scope.epoch,
        // The custodian is the module this process runs as, which carried the call.
        format!("reserved:{}", crate::MODULE_ID),
        &call_key,
        "consented-after-restart",
        1_780_000_000_000,
    )
    .with_result(json!({"content": [{"type": "text", "text": "CONSENTED_AFTER_RESTART"}]}));
    let acks = |provider: &FakeProvider| {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, body)| module == "aft" && body["name"] == "late_results.ack")
            .count()
    };
    let acked_before = acks(&rig.provider);
    rig.provider
        .late
        .lock()
        .unwrap()
        .push(serde_json::to_value(entry).unwrap());
    // Taken up with no request in flight: the notice is stored and no longer owed. Owed
    // notices are looked at again every minute (`head_tools::LET_GO_EVERY`) when the
    // module's start didn't take them up, so this can take that long.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(150);
    while owed(&rig) {
        assert!(
            std::time::Instant::now() < deadline,
            "the late result never became the call's notice"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(
        acks(&rig.provider) > acked_before,
        "the feed's page was never acknowledged"
    );
    assert!(
        rig.ledger
            .lock()
            .unwrap()
            .late_entries("aft", &call_key)
            .unwrap()
            .is_empty(),
        "the late result is still stored after its notice was"
    );
    // The session's next turn carries the notice once.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "After the restart.", "send_id": "held-restart-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let sends: Vec<Value> = rig.runner.store.read(&reference, |tx| tx.sends()).unwrap();
    let notice_id = json!(["aft", format!("call_yield:{call_key}")]).to_string();
    assert_eq!(
        sends
            .iter()
            .filter(|send| send["send_id"] == notice_id.as_str())
            .count(),
        1,
        "the late result wasn't sent once as the call's notice: {sends:?}"
    );
    let next = rig
        .captures()
        .into_iter()
        .rev()
        .find(|request| request["body"].to_string().contains("After the restart."))
        .expect("the next turn's request");
    assert_eq!(
        next["body"]
            .to_string()
            .matches("CONSENTED_AFTER_RESTART")
            .count(),
        1,
        "{next}"
    );
    let calls: Vec<_> = bash_requests(&rig.provider)
        .into_iter()
        .filter(|body| body["call_key"] == call_key.as_str())
        .collect();
    assert_eq!(
        calls.len(),
        1,
        "the provider was asked to run the call again"
    );
    rig.running.shutdown().await;
}

/// A call the provider holds across a restart that keeps the server: the server runs on
/// under its holder, so the turn isn't cut (ARCHITECTURE.md, Lifecycle, Stop). The call
/// stays held, the late result the provider reports after the restart lands as the call's
/// own result, no notice is owed for it, and the turn goes on with that result. The
/// provider was asked to run the call once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN and a holder image; loopback stand-in model"]
async fn real_opencode2_held_tool_call_survives_a_restart_keeping_its_server() {
    use crate::runner::store::tool_call_records::CallState;
    crate::head_tools::set_wait_slice_for_test(std::time::Duration::from_millis(500));
    let mut rig = Rig::start("real-opencode2-held-kept").await;
    rig.provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "awaiting_consent"}}),
    );
    let binding = rig.binding("ses_heldkept01");
    let reference = binding.session_ref().unwrap();
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN held across a kept server.", "send_id": "held-kept-1",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    let run = started["run_id"].clone();
    assert!(!run.is_null(), "{started}");
    let bash_requests = |provider: &FakeProvider| -> Vec<Value> {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, body)| module == "aft" && body["name"] == "bash")
            .map(|(_, body)| body.clone())
            .collect()
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let call_key = loop {
        let sent = bash_requests(&rig.provider).first().cloned();
        if let Some(key) = sent.and_then(|sent| sent["call_key"].as_str().map(str::to_owned)) {
            if rig
                .runner
                .tool_call_record(&reference, &key)
                .unwrap()
                .is_some_and(|record| record.state == CallState::Held)
            {
                break key;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the call was never held"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    let scope = rig
        .provider
        .opened
        .lock()
        .unwrap()
        .iter()
        .find(|(module, _, _)| module == "aft")
        .map(|(_, _, scope)| scope.clone())
        .expect("a route to aft was opened");
    let pid = rig.running.server_pid().await.expect("a running server");

    rig.running.stop_serving();
    rig.restart_keeping_hosts(None).await.unwrap();
    assert_eq!(
        rig.running.server_pid().await,
        Some(pid),
        "a second server started"
    );
    let record = rig
        .runner
        .tool_call_record(&reference, &call_key)
        .unwrap()
        .expect("the call's record outlived the restart");
    assert_eq!(record.state, CallState::Held, "{record:?}");
    assert!(
        !rig.runner
            .waiting_notices()
            .unwrap()
            .iter()
            .any(|waiting| waiting.call_key == call_key),
        "a call on a kept server was handed back"
    );

    let owner = match &scope.owner {
        subc_protocol::Principal::Reserved { module_id } => format!("reserved:{module_id}"),
        other => panic!("{other:?}"),
    };
    let entry = cortexkit_role_tool_provider::late_results::LateEntry::new(
        "result",
        &owner,
        &scope.scope_ref,
        scope.epoch,
        format!("reserved:{}", crate::MODULE_ID),
        &call_key,
        "consented-after-restart",
        1_780_000_000_000,
    )
    .with_result(json!({"content": [{"type": "text", "text": "CONSENTED_ON_A_KEPT_SERVER"}]}));
    rig.provider
        .late
        .lock()
        .unwrap()
        .push(serde_json::to_value(entry).unwrap());
    let status = settle(&rig.runner, &binding, &run, 90).await;
    assert_eq!(status["state"], "completed", "{status}");
    let record = rig
        .runner
        .tool_call_record(&reference, &call_key)
        .unwrap()
        .expect("the call's record");
    // Once the turn stored the call's result, the record may keep only that it ran.
    if record.state == CallState::Done {
        assert_eq!(
            record.outcome.as_ref().unwrap()["result"]["content"][0]["text"],
            "CONSENTED_ON_A_KEPT_SERVER",
            "{record:?}"
        );
    } else {
        assert_eq!(record.state, CallState::Tombstone, "{record:?}");
    }
    assert!(
        rig.captures().iter().any(|request| request["body"]
            .to_string()
            .contains("CONSENTED_ON_A_KEPT_SERVER")),
        "the turn didn't go on with the call's late result"
    );
    let sends: Vec<Value> = rig.runner.store.read(&reference, |tx| tx.sends()).unwrap();
    assert!(
        !sends.iter().any(|send| send["send_id"]
            .as_str()
            .is_some_and(|id| id.contains("call_yield:"))),
        "the late result was sent as a notice: {sends:?}"
    );
    assert_eq!(
        bash_requests(&rig.provider)
            .iter()
            .filter(|body| body["call_key"] == call_key.as_str())
            .count(),
        1,
        "the provider was asked to run the call again"
    );
    rig.running.shutdown().await;
}

/// The run limits Magic Context's summarizer sends (runner contract `no_tools`,
/// `max_output_tokens`, `max_steps`). A session admitted with `tools: []`, an output cap
/// and one step is offered no tool, its request carries at most the cap, and the run
/// completes on its one answer. A session with its plan's tools and one step whose only
/// step asks for a tool call ends `max_steps`: the call is not run, and no second
/// request is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_honours_run_limits() {
    let rig = Rig::start("real-opencode2-run-limits").await;
    let summarizer = rig.binding("ses_summarizer00001");
    let status = rig
        .turn(
            &summarizer,
            json!({"prompt": "Summarize without tools.", "send_id": "limits-1",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"]),
                "tools": [], "generation": {"max_output_tokens": 300},
                "stop_when": {"max_steps": 1}}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let summarized: Vec<Value> = rig
        .captures()
        .into_iter()
        .filter(|request| request.to_string().contains("Summarize without tools."))
        .collect();
    assert_eq!(summarized.len(), 1, "{summarized:?}");
    let body = &summarized[0]["body"];
    assert_eq!(offered(&summarized[0]), Vec::<String>::new(), "{body}");
    let cap = body["max_tokens"]
        .as_u64()
        .or_else(|| body["max_completion_tokens"].as_u64())
        .unwrap_or_else(|| panic!("the request carried no output cap: {body}"));
    assert!(cap <= 300, "output cap {cap} is above the send's 300");

    // An answer the cap cuts ends its run: OpenCode asks again to continue it, and that
    // request must not reach the model.
    let capped = rig.binding("ses_cutatthecap0001");
    let status = rig
        .turn(
            &capped,
            json!({"prompt": "CUT_TURN at the cap.", "send_id": "limits-cut",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"]),
                "generation": {"max_output_tokens": 3}}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let cut = rig
        .captures()
        .into_iter()
        .filter(|request| request.to_string().contains("CUT_TURN at the cap."))
        .count();
    assert_eq!(
        cut, 1,
        "OpenCode's continuation of the cut answer reached the model"
    );

    let limited = rig.binding("ses_onesteplimit001");
    let status = rig
        .turn(
            &limited,
            json!({"prompt": "TOOL_TURN in one step.", "send_id": "limits-2",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"]),
                "stop_when": {"max_steps": 1}}),
        )
        .await;
    assert_eq!(status["state"], "max_steps", "{status}");
    let stepped: Vec<Value> = rig
        .captures()
        .into_iter()
        .filter(|request| request.to_string().contains("TOOL_TURN in one step."))
        .collect();
    assert_eq!(
        stepped.len(),
        1,
        "a request went out past the step limit: {:?}",
        stepped
            .iter()
            .map(|request| (offered(request), request["body"]["messages"].clone()))
            .collect::<Vec<_>>()
    );
    let ran = rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(module, body)| module == "aft" && body["name"] == "bash")
        .count();
    assert_eq!(ran, 0, "the last allowed step's tool call ran");
    rig.running.shutdown().await;
}

/// A module restart after a session has run a turn on the shared server, as in a deploy:
/// restart recovery brings the session back on its frozen plan, and its next turn runs
/// with the same tools. The OpenCode 2 host installs a plan's tools per request rather
/// than at launch, so its relaunch reports none; the session must not be ended for that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_session_survives_a_module_restart() {
    let mut rig = Rig::start("real-opencode2-restart").await;
    let binding = rig.binding("ses_restartedhead001");
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "Before the restart.", "send_id": "restart-1",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    rig.restart().await;
    // An ended session refuses this send (`session_ended`), which fails the test here.
    let second = rig
        .turn(
            &binding,
            json!({"prompt": "TOOL_TURN after the restart.", "send_id": "restart-2"}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    let offered = rig
        .captures()
        .iter()
        .filter(|request| request.to_string().contains("TOOL_TURN after the restart."))
        .flat_map(offered)
        .collect::<Vec<_>>();
    assert!(offered.iter().any(|name| name == "bash"), "{offered:?}");
    rig.running.shutdown().await;
}

/// Every operation on a session first reads the server's newest messages, so it never
/// serves one a person already undid. On an idle session whose newest message is
/// already stored, that read is a few messages and nothing more: no report to the
/// runner, and no page of a hundred messages.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_reads_on_an_idle_session_cost_a_few_messages() {
    let rig = Rig::start("real-opencode2-idle-reads").await;
    let binding = rig.binding("ses_idlereads000001");
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "TOOL_TURN, then answer.", "send_id": "idle-1",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    // The driver's own passes settle once the server reports the session idle.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    // The driver counts by OpenCode's own session id, which the runner chose at launch.
    let native = rig
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    let counts = || {
        crate::opencode2::driver::PASS_COUNTS
            .lock()
            .unwrap()
            .get(&native)
            .copied()
            .unwrap_or_default()
    };
    let before = counts();
    assert!(
        before.0 > 0 && before.1 > 0,
        "the turn's own passes were counted: {before:?}"
    );
    let writes = rig.runner.store.write_sites();
    for _ in 0..20 {
        let head = rig.call(&binding, "session.head", json!({})).await;
        assert!(head.get("code").is_none(), "{head}");
    }
    let after = counts();
    let wrote: Vec<_> = rig
        .runner
        .store
        .write_sites()
        .into_iter()
        .filter(|(site, n)| writes.get(site) != Some(n))
        .map(|(site, n)| (site.clone(), n - writes.get(&site).copied().unwrap_or(0)))
        .collect();
    assert!(
        wrote.is_empty(),
        "reads of an idle session wrote: {wrote:?}"
    );
    assert_eq!(
        after.0, before.0,
        "an unchanged session's reads reported to the runner"
    );
    assert!(
        after.1 - before.1 <= 20 * 8,
        "20 reads took {} messages from the server",
        after.1 - before.1
    );
    rig.running.shutdown().await;
}

/// A model request whose newest message the runner already stores asks the server
/// nothing before its step is answered, though its run has a step limit. A request whose
/// newest message the runner doesn't store yet brings the session's messages in first, as
/// before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_step_with_nothing_new_asks_the_server_nothing() {
    use crate::opencode2::endpoint::{Endpoint, STEP_PASSES, SURFACE};
    let rig = Rig::start("real-opencode2-step-reads").await;
    let binding = rig.binding("ses_stepreads000001");
    // A run with a step limit whose first step stays in flight: the stand-in model holds
    // its answer for half a minute.
    let send = json!({"prompt": "STALL_TURN with a step limit.", "send_id": "step-reads-1",
        "model": model(), "plan": plan(&["prefrontal-core"]), "stop_when": {"max_steps": 3}});
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let run_id = loop {
        let reply = rig.call(&binding, "session.send", send.clone()).await;
        if !reply["run_id"].is_null() {
            break reply["run_id"].clone();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no run started: {reply}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    while !rig
        .captures()
        .iter()
        .any(|request| request["body"].to_string().contains("STALL_TURN"))
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the step never reached the model"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    // The driver's own passes settle.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    let reference = binding.session_ref().unwrap();
    let native = native_of(&rig, &binding);
    assert!(
        rig.runner.step_limits(&reference).unwrap()["max_steps"].is_u64(),
        "the run has no step limit"
    );
    let newest = rig
        .runner
        .newest_stored_mid(&reference)
        .unwrap()
        .expect("the turn's prompt is stored");
    // What the session's steps asked the server: the passes they started, the messages
    // passes read and the requests reads of its window made.
    let asked = || {
        let passes = STEP_PASSES.lock().unwrap().get(&native).copied();
        let read = crate::opencode2::driver::PASS_COUNTS
            .lock()
            .unwrap()
            .get(&native)
            .map(|counts| counts.1);
        (
            passes.unwrap_or(0),
            read.unwrap_or(0),
            window_requests(&native),
        )
    };
    // The step answer for one model request, as the plugin asks for it.
    let endpoint = Endpoint::new(rig.runner.clone(), rig.running.host().clone());
    let step = |newest: String| {
        let endpoint = endpoint.clone();
        let body = json!({"session_id": native, "step": true, "newest": newest,
            "provider": "probe", "model": "probe"});
        async move { endpoint.exchange(endpoint.token(), SURFACE, body).await }
    };
    let before = asked();
    let (status, answer) = step(newest.clone()).await;
    assert_eq!(status, hyper::StatusCode::OK, "{answer}");
    assert_eq!(answer["managed"], true, "{answer}");
    assert!(answer.get("refused").is_none(), "{answer}");
    assert_eq!(
        asked(),
        before,
        "a step whose newest message is stored asked the server (passes, messages read, window requests)"
    );
    // A newest message the runner doesn't store: the step brings the session in first.
    let (_, answer) = step("msg_notstoredyet00000000000".into()).await;
    assert_eq!(answer["managed"], true, "{answer}");
    let after = asked();
    assert!(
        after.0 > before.0 && after.1 > before.1,
        "a step whose newest message isn't stored didn't bring the session in: {before:?} -> {after:?}"
    );
    // OpenCode announced an in-place rewrite of a stored message that no pass has read
    // yet: a step whose newest message is stored still brings the session in, or the
    // step would read the message as it was before the rewrite.
    rig.running.host().test_rewrote(&native, &newest);
    let before_rewrite = asked();
    let (_, answer) = step(newest.clone()).await;
    assert_eq!(answer["managed"], true, "{answer}");
    assert!(
        asked().0 > before_rewrite.0,
        "a step skipped its pass while a rewrite of a stored message waited for one"
    );
    rig.call(&binding, "run.cancel", json!({"run_id": run_id}))
        .await;
    rig.running.shutdown().await;
}

/// A subscriber that follows a session from the start replays every tool call the
/// session made. Its pages read the calls' messages from OpenCode in one call per page
/// and never decode the whole session record, which holds the session's whole plan (its
/// tool definitions and system text, hundreds of kilobytes for a head): replaying a session
/// imported with a long history can involve tens of thousands of calls.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_replay_reads_tool_calls_by_page() {
    let rig = Rig::start("real-opencode2-replay-reads").await;
    let binding = rig.binding("ses_replayreads00001");
    for turn in 0..4 {
        let mut send = json!({"prompt": format!("EACH_TOOL {turn}, then answer."),
            "send_id": format!("replay-{turn}")});
        if turn == 0 {
            send["model"] = model();
            send["plan"] = plan(&["aft", "prefrontal-core"]);
        }
        let done = rig.turn(&binding, send).await;
        assert_eq!(done["state"], "completed", "{done}");
    }
    let reference = binding.session_ref().unwrap();
    let counts = || {
        let decodes = super::store::RECORD_DECODES
            .lock()
            .unwrap()
            .get(&reference)
            .copied()
            .unwrap_or_default();
        let reads = super::store::HOST_BODY_READS
            .lock()
            .unwrap()
            .get(&reference)
            .copied()
            .unwrap_or_default();
        (decodes.0, reads)
    };
    let mut replay = rig
        .runner
        .subscribe(&binding, &json!({"from": "start"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    // The counters are every reader's, not the replay's: the watcher's sweep decodes each
    // session's whole record every second, and a turn that just ended can still have
    // reads going in the background. With the watcher stopped, wait until neither
    // counter has moved for a second, so the counts below are the replay's own.
    rig._watcher.abort();
    let mut settled = counts();
    let settled_by = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let now = counts();
        if now == settled {
            break;
        }
        assert!(
            std::time::Instant::now() < settled_by,
            "the session's background reads never stopped"
        );
        settled = now;
    }
    let before = counts();
    let mut started = Vec::new();
    let mut kinds = Vec::new();
    let mut pages = 0;
    loop {
        let frames = rig.runner.poll(&mut replay).unwrap();
        if frames.is_empty() {
            break;
        }
        pages += 1;
        kinds.extend(
            frames
                .iter()
                .map(|frame| frame["event"]["type"].as_str().unwrap_or("?").to_owned()),
        );
        started.extend(
            frames
                .into_iter()
                .filter(|frame| frame["event"]["type"] == "tool_started"),
        );
    }
    let after = counts();
    assert_eq!(started.len(), 4, "{kinds:?}");
    for frame in &started {
        assert_eq!(frame["event"]["name"], "bash", "{frame}");
        assert!(
            frame["event"]["arguments"]
                .as_str()
                .is_some_and(|a| !a.is_empty()),
            "{frame}"
        );
    }
    assert_eq!(
        after.0, before.0,
        "the replay decoded the whole session record"
    );
    assert!(
        after.1 - before.1 <= pages,
        "{pages} pages read message bodies {} times",
        after.1 - before.1
    );
    // An ordinary read of the session's messages reads their bodies from OpenCode in one
    // batch for the page, not once per message: one read for the batch, one for the entry
    // past it, and the observation every operation runs first may read the newest reply.
    let reads = counts().1;
    let page = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    let served = page["messages"].as_array().map_or(0, Vec::len);
    assert!(served >= 12, "{page}");
    assert!(
        counts().1 - reads <= 4,
        "a {served}-message page read bodies {} times",
        counts().1 - reads
    );
    rig.running.shutdown().await;
}

/// Every tool call on an OpenCode 2 display row carries the same times as the call's tool
/// time on a `session.read` with display facts, to the millisecond: when OpenCode started
/// running it and when it ended, as OpenCode stored them on the call. A session with two
/// calls, one in each turn, shows both, each with both times.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_display_rows_and_reads_agree_on_each_calls_times() {
    let rig = Rig::start("real-opencode2-call-times").await;
    let binding = rig.binding("ses_calltimes0000001");
    for turn in 0..2 {
        let mut send = json!({"prompt": format!("EACH_TOOL {turn}, then answer."),
            "send_id": format!("times-{turn}")});
        if turn == 0 {
            send["model"] = model();
            send["plan"] = plan(&["aft", "prefrontal-core"]);
        }
        let done = rig.turn(&binding, send).await;
        assert_eq!(done["state"], "completed", "{done}");
    }
    let facts = rig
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
    // Each call as `[message id, call id, started_at, finished_at]`, sorted, so the two
    // pages' orders don't matter.
    let mut read: Vec<Value> = facts["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| {
            entry["tool_times"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|time| {
                    json!([
                        entry["mid"],
                        time["tool_call_id"],
                        time["started_at"],
                        time["finished_at"]
                    ])
                })
        })
        .collect();
    let mut shown: Vec<Value> = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| {
            entry["row"]["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|part| part["type"] == "tool_call")
                .map(|part| {
                    json!([
                        entry["mid"],
                        part["tool_call_id"],
                        part["started_at"],
                        part["finished_at"]
                    ])
                })
        })
        .collect();
    read.sort_by_key(Value::to_string);
    shown.sort_by_key(Value::to_string);
    assert_eq!(read.len(), 2, "one call in each turn: {facts}");
    for call in &read {
        assert!(
            call[2].is_u64() && call[3].is_u64(),
            "OpenCode stored both times of a finished call: {call}"
        );
    }
    assert_eq!(shown, read, "{display}");
    rig.running.shutdown().await;
}

/// What a subscriber such as core follows a session's turns by (runner contract
/// `live_events`): typed run events, and for every stored message its start and finish,
/// with its tool calls' start and finish between them. A subscription from the start
/// replays the first turn's events; the second turn's arrive live.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_subscription_carries_typed_run_message_and_tool_events() {
    let rig = Rig::start("real-opencode2-live-events").await;
    let binding = rig.binding("ses_liveevents00001");
    let send = json!({"prompt": "TOOL_TURN, then answer.", "send_id": "events-1",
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

    let mut live = rig
        .runner
        .subscribe(&binding, &json!({"from": "start"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    // Every frame in the order the subscriber gets it: typed events and display deltas.
    let mut frames: Vec<Value> = Vec::new();
    let mut collect = |frames: &mut Vec<Value>| {
        for frame in rig.runner.poll(&mut live).unwrap() {
            if frame["event"]["type"].is_string() {
                frames.push(frame["event"].clone());
            } else if frame["type"].is_string() {
                frames.push(frame);
            }
        }
    };
    collect(&mut frames);
    // `LIVE_EVENTS` makes the stand-in model stream reasoning, then text, with pauses, so
    // the reply's words reach the subscriber before OpenCode stores the reply.
    let second = rig
        .turn(
            &binding,
            json!({"prompt": "LIVE_EVENTS Say hello.", "send_id": "events-2"}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    for _ in 0..40 {
        collect(&mut frames);
        if frames
            .iter()
            .filter(|e| e["type"] == "run_finished")
            .count()
            >= 2
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    let events: Vec<Value> = frames
        .iter()
        .filter(|frame| {
            !matches!(
                frame["type"].as_str(),
                Some("text_delta" | "reasoning_delta")
            )
        })
        .cloned()
        .collect();
    // The reply's text streamed live under its message id, at its content position after
    // the reasoning, between its start and its finish.
    let deltas: Vec<&Value> = frames
        .iter()
        .filter(|frame| frame["type"] == "text_delta")
        .collect();
    assert!(!deltas.is_empty(), "no live text: {frames:?}");
    let reply = deltas[0]["mid"].clone();
    assert!(
        deltas
            .iter()
            .all(|delta| delta["mid"] == reply && delta["part"] == "1"),
        "{deltas:?}"
    );
    assert!(
        frames.iter().any(|frame| frame["type"] == "reasoning_delta"
            && frame["mid"] == reply
            && frame["part"] == "0"),
        "no live reasoning: {frames:?}"
    );
    let position = |kind: &str| {
        frames
            .iter()
            .position(|frame| frame["type"] == kind && frame["mid"] == reply)
            .unwrap_or_else(|| panic!("no {kind} for {reply}: {frames:?}"))
    };
    assert!(
        position("message_started") < position("text_delta"),
        "{frames:?}"
    );
    assert!(
        position("text_delta") < position("message_finished"),
        "{frames:?}"
    );
    assert_eq!(
        frames
            .iter()
            .filter(|frame| frame["type"] == "message_started" && frame["mid"] == reply)
            .count(),
        1,
        "the reply started twice: {frames:?}"
    );
    let streamed: String = deltas
        .iter()
        .filter_map(|delta| delta["delta"].as_str())
        .collect();
    let kinds: Vec<&str> = events.iter().filter_map(|e| e["type"].as_str()).collect();
    let count = |kind: &str| kinds.iter().filter(|k| **k == kind).count();
    assert_eq!(count("run_started"), 2, "{kinds:?}");
    assert_eq!(count("run_finished"), 2, "{kinds:?}");
    assert!(count("message_started") >= 4, "{kinds:?}");
    assert_eq!(
        count("message_started"),
        count("message_finished"),
        "{kinds:?}"
    );
    let started = events
        .iter()
        .find(|e| e["type"] == "tool_started")
        .expect("a tool start");
    let finished = events
        .iter()
        .find(|e| e["type"] == "tool_finished")
        .expect("a tool finish");
    assert_eq!(started["tool_call_id"], finished["tool_call_id"]);
    assert_eq!(finished["outcome"], "ok", "{finished}");
    assert!(
        started["started_at"].is_u64() && finished["finished_at"].is_u64(),
        "{events:?}"
    );
    // Every message starts before its tools, and its tools finish before it does.
    let at = |kind: &str, mid: &Value| {
        events
            .iter()
            .position(|e| e["type"] == kind && e["mid"] == *mid)
            .unwrap_or_else(|| panic!("no {kind} for {mid}: {kinds:?}"))
    };
    let holder = &started["mid"];
    assert!(at("message_started", holder) < at("tool_started", holder));
    assert!(at("tool_finished", holder) < at("message_finished", holder));

    // The call's identity (runner contract `call_identity`): its key names the message
    // and the model's call id, and it carries the schema pin the module recorded when it
    // ran the call, the same on live events, display rows, read display facts and read
    // attributions.
    let key = format!(
        "{}/{}",
        holder.as_str().unwrap(),
        started["tool_call_id"].as_str().unwrap()
    );
    assert_eq!(started["call_key"], json!(key), "{started}");
    assert_eq!(finished["call_key"], json!(key), "{finished}");
    let pin = started["schema_pin"].clone();
    assert!(
        pin.as_str().is_some_and(|pin| pin.starts_with("tp1:bash:")),
        "no schema pin on the live start: {started}"
    );
    let display = rig
        .call(
            &binding,
            "session.history",
            json!({"limit": 50, "form": "display"}),
        )
        .await;
    let shown: Vec<&Value> = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| entry["row"]["parts"].as_array().into_iter().flatten())
        .filter(|part| part["call_key"].is_string())
        .collect();
    assert_eq!(shown.len(), 1, "{display}");
    assert_eq!(shown[0]["call_key"], json!(key), "{display}");
    assert_eq!(shown[0]["schema_pin"], pin, "{display}");
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "include_display_facts": true}),
        )
        .await;
    let entry = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == *holder)
        .unwrap_or_else(|| panic!("no entry for {holder}: {read}"));
    assert_eq!(entry["tool_times"][0]["call_key"], json!(key), "{entry}");
    assert_eq!(entry["tool_times"][0]["schema_pin"], pin, "{entry}");
    assert_eq!(entry["tool_calls"][0]["call_key"], json!(key), "{entry}");
    assert_eq!(entry["tool_calls"][0]["dispatched_to"], "aft", "{entry}");
    // A finished assistant message carries when OpenCode recorded its finish (llm-runner
    // 0.8.3 `completed_at`); a user message never does.
    assert_eq!(
        entry["completed_at"], entry["message"]["time"]["completed"],
        "{entry}"
    );
    assert!(entry["completed_at"].is_u64(), "{entry}");
    // The streamed words are the stored reply's text.
    let stored = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == reply)
        .unwrap_or_else(|| panic!("no entry for {reply}: {read}"));
    assert_eq!(
        stored["message"]["content"][1]["text"].as_str(),
        Some(streamed.as_str()),
        "{stored}"
    );
    let prompt = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["role"] == "user")
        .unwrap_or_else(|| panic!("no user entry: {read}"));
    assert!(prompt.get("completed_at").is_none(), "{prompt}");
    // Every message carries when OpenCode recorded its creation (llm-runner 0.8.5
    // `created_at`), with display facts only.
    for entry in read["messages"].as_array().unwrap() {
        assert_eq!(
            entry["created_at"], entry["message"]["time"]["created"],
            "{entry}"
        );
        assert!(entry["created_at"].is_u64(), "{entry}");
    }
    let plain = rig
        .call(&binding, "session.read", json!({"from_ordinal": 1}))
        .await;
    assert!(
        plain["messages"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry.get("created_at").is_none()),
        "{plain}"
    );
    rig.running.shutdown().await;
}

/// The typed events among the frames the subscription has ready, appended to `events`.
fn typed_events(
    runner: &Runner,
    live: &mut super::subscribe::Subscription,
    events: &mut Vec<Value>,
) {
    for frame in runner.poll(live).unwrap() {
        if frame["event"]["type"].is_string() {
            events.push(frame["event"].clone());
        }
    }
}

/// A subscriber that sees a call before its plugin can dispatch it needs the same input
/// and identifier for the tool's schema as a subscriber that replays the start later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_live_call_starts_with_the_same_schema_pin_as_replay() {
    use crate::opencode2::endpoint::{ExecuteGate, EXECUTE_GATES};
    use std::time::Duration;
    use tokio::sync::{watch, Notify, Semaphore};

    fn available_start(
        runner: &Runner,
        subscription: &mut super::subscribe::Subscription,
        call_key: &str,
    ) -> Option<Value> {
        loop {
            let frames = runner.poll(subscription).unwrap();
            if frames.is_empty() {
                return None;
            }
            if let Some(frame) = frames.into_iter().find(|frame| {
                frame["event"]["type"] == "tool_started" && frame["event"]["call_key"] == call_key
            }) {
                return Some(frame);
            }
        }
    }

    async fn start_frame(
        runner: &Runner,
        subscription: &mut super::subscribe::Subscription,
        call_key: &str,
    ) -> Value {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Some(frame) = available_start(runner, subscription, call_key) {
                    break frame;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("no bash start reached the subscriber while the call ran")
    }

    let rig = Rig::start("real-opencode2-live-schema-pin").await;
    let binding = rig.binding("ses_liveschemapin");
    let reference = binding.session_ref().unwrap();
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let tool_gate = Arc::new(Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(tool_gate.clone());

    let mut live = rig
        .runner
        .subscribe(&binding, &json!({"from": "live"}))
        .await
        .unwrap();
    let (release, fate) = watch::channel(None);
    let arrived = Arc::new(Notify::new());
    EXECUTE_GATES.lock().unwrap().insert(
        reference.clone(),
        ExecuteGate {
            arrived: arrived.clone(),
            release: fate,
            answered: Arc::new(Notify::new()),
        },
    );
    let run_id = rig
        .start_run_within(
            &binding,
            json!({"prompt": "TOOL_TURN, then answer.",
        "send_id": "live-schema-pin", "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
            60,
        )
        .await;
    tokio::time::timeout(Duration::from_secs(60), arrived.notified())
        .await
        .expect("the plugin's execute never reached the module");
    EXECUTE_GATES.lock().unwrap().remove(&reference);
    // The unfinished-call row proves the runner took the host event. Consume any live
    // start now, before execute can write the pin that polling looks up. A start held
    // until dispatch will not be available yet.
    let (mid, call_id) = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let calls = rig
                .runner
                .store
                .snapshot(&reference, |tx| tx.live_tool_ids(run_id.as_str().unwrap()))
                .unwrap();
            if let Some(call) = calls.into_iter().next() {
                break call;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the runner did not take OpenCode's event for the held call");
    let call_key = format!("{mid}/{call_id}");
    let early_start = available_start(&rig.runner, &mut live, &call_key);
    assert!(rig
        .runner
        .open_tool_calls_of(&reference)
        .unwrap()
        .is_empty());

    // The provider now holds the dispatched call open while a second subscriber replays it.
    release.send_replace(Some(true));
    wait_until("the call never reached its provider", || {
        rig.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(module, body)| {
                module == "aft" && body["name"] == "bash" && body["call_key"] == call_key
            })
    })
    .await;
    let live_frame = match early_start {
        Some(frame) => frame,
        None => start_frame(&rig.runner, &mut live, &call_key).await,
    };
    println!("OPENCODE2_LIVE_START {live_frame}");
    let mut replay = rig
        .runner
        .subscribe(&binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let replay_frame = start_frame(&rig.runner, &mut replay, &call_key).await;
    println!("OPENCODE2_REPLAY_START {replay_frame}");
    assert_eq!(live_frame["cursor"], replay_frame["cursor"]);
    let live_event = &live_frame["event"];
    let replay_event = &replay_frame["event"];
    assert_eq!(live_event["call_key"], replay_event["call_key"]);
    assert!(!rig.runner.message_stored(&reference, &mid).unwrap());
    let since_dispatch = rig.runner.poll(&mut live).unwrap();
    assert!(
        since_dispatch.iter().all(|frame| !matches!(
            frame["event"]["type"].as_str(),
            Some("tool_started" | "tool_finished")
        )),
        "{since_dispatch:?}"
    );

    tool_gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    rig.running.shutdown().await;

    for event in [live_event, replay_event] {
        assert_eq!(event["name"], "bash", "{event}");
        let arguments: Value = serde_json::from_str(event["arguments"].as_str().unwrap()).unwrap();
        assert_eq!(
            arguments,
            json!({"command": "printf PROBE_TOOL", "description": "Print a probe marker"}),
            "{event}"
        );
        assert_eq!(event["arguments_truncated"], false, "{event}");
    }
    let replay_pin = replay_event["schema_pin"]
        .as_str()
        .filter(|pin| pin.starts_with("tp1:bash:"))
        .expect("the replay start must carry the dispatched bash schema pin");
    assert_eq!(
        live_event["schema_pin"].as_str(),
        Some(replay_pin),
        "live start must carry the replay's schema pin: {live_frame}"
    );
}

/// A tool call's start reaches subscribers while the call runs. OpenCode 2 stores a reply
/// only once its step ends, after its calls return, so a start taken from the stored
/// reply would reach a reader only together with the call's finish, and a long call
/// would look like a stalled agent. The start carries what a start from the stored reply
/// carries: the call's name and arguments, its key, and the time OpenCode recorded the
/// call as run, which the stored call keeps. A subscriber that replays from the start
/// while the call runs gets it too. Each call starts once, and its finish and its reply's
/// finish follow once it returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_running_calls_start_reaches_subscribers_while_it_runs() {
    let rig = Rig::start("real-opencode2-live-tool-start").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    // The call runs until the test lets it return.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_livetoolstart01");
    // A reader following the session from before its turn, as an app showing it does.
    let mut live = rig
        .runner
        .subscribe(&binding, &json!({"from": "live"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let send = json!({"prompt": "TOOL_TURN, then answer.", "send_id": "live-tool-1",
        "model": model(), "plan": plan(&["aft", "prefrontal-core"])});
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let run_id = loop {
        let reply = rig.call(&binding, "session.send", send.clone()).await;
        if !reply["run_id"].is_null() {
            break reply["run_id"].clone();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no run started: {reply}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    wait_until("the tool call never started", || {
        rig.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(module, body)| module == "aft" && body["name"] == "bash")
    })
    .await;
    let mut events = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while !events.iter().any(|e: &Value| e["type"] == "tool_started") {
        assert!(
            std::time::Instant::now() < deadline,
            "no tool start reached the subscriber while the call ran: {events:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        typed_events(&rig.runner, &mut live, &mut events);
    }
    let live_start = events
        .iter()
        .find(|e| e["type"] == "tool_started")
        .unwrap()
        .clone();
    let holder = live_start["mid"].as_str().unwrap().to_owned();
    let call = live_start["tool_call_id"].as_str().unwrap().to_owned();
    assert!(
        !events.iter().any(|e| e["type"] == "tool_finished"
            || (e["type"] == "message_finished" && e["mid"] == holder.as_str())),
        "the call or its reply finished while the call still ran: {events:?}"
    );
    let reference = binding.session_ref().unwrap();
    assert!(
        !rig.runner.message_stored(&reference, &holder).unwrap(),
        "the reply was stored while its call ran"
    );
    assert_eq!(live_start["name"], "bash", "{live_start}");
    assert_eq!(
        live_start["call_key"],
        json!(format!("{holder}/{call}")),
        "{live_start}"
    );
    assert!(live_start["started_at"].is_u64(), "{live_start}");
    let arguments = |start: &Value| -> Value {
        serde_json::from_str(start["arguments"].as_str().unwrap_or_default())
            .unwrap_or_else(|_| panic!("no arguments: {start}"))
    };
    assert!(arguments(&live_start).is_object(), "{live_start}");
    // The reply started before its call.
    let at = |events: &[Value], kind: &str| {
        events
            .iter()
            .position(|e| e["type"] == kind && e["mid"] == holder.as_str())
            .unwrap_or_else(|| panic!("no {kind} for {holder}: {events:?}"))
    };
    assert!(at(&events, "message_started") < at(&events, "tool_started"));

    // A subscriber that replays from the start while the call runs reads the running
    // call's name and arguments from its unfinished-call record.
    let mut replay = rig
        .runner
        .subscribe(&binding, &json!({"from": "start"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let mut replayed = Vec::new();
    for _ in 0..20 {
        typed_events(&rig.runner, &mut replay, &mut replayed);
    }
    let replayed_starts: Vec<&Value> = replayed
        .iter()
        .filter(|e| e["type"] == "tool_started")
        .collect();
    assert_eq!(replayed_starts.len(), 1, "{replayed:?}");
    assert_eq!(
        replayed_starts[0]["tool_call_id"],
        json!(call),
        "{replayed:?}"
    );
    assert_eq!(replayed_starts[0]["name"], "bash", "{replayed:?}");
    assert_eq!(
        arguments(replayed_starts[0]),
        arguments(&live_start),
        "{replayed:?}"
    );
    assert!(
        !replayed.iter().any(|e| e["type"] == "display_gap"),
        "{replayed:?}"
    );

    // The call returns: its finish and its reply's finish follow, and nothing starts it
    // again.
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let done = |events: &[Value]| events.iter().any(|e| e["type"] == "run_finished");
    for _ in 0..80 {
        typed_events(&rig.runner, &mut live, &mut events);
        typed_events(&rig.runner, &mut replay, &mut replayed);
        if done(&events) && done(&replayed) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    for events in [&events, &replayed] {
        let kinds: Vec<&str> = events.iter().filter_map(|e| e["type"].as_str()).collect();
        let of_call = |kind: &str| {
            events
                .iter()
                .filter(|e| e["type"] == kind && e["tool_call_id"] == call.as_str())
                .count()
        };
        assert_eq!(of_call("tool_started"), 1, "{kinds:?}");
        assert_eq!(of_call("tool_finished"), 1, "{kinds:?}");
        assert_eq!(
            events
                .iter()
                .filter(|e| e["type"] == "message_started" && e["mid"] == holder.as_str())
                .count(),
            1,
            "{kinds:?}"
        );
        assert!(at(events, "tool_started") < at(events, "tool_finished"));
        assert!(at(events, "tool_finished") < at(events, "message_finished"));
        let finished = &events[at(events, "tool_finished")];
        assert_eq!(finished["outcome"], "ok", "{finished}");
        assert_eq!(finished["call_key"], live_start["call_key"], "{finished}");
        assert!(finished["finished_at"].is_u64(), "{finished}");
    }
    // The live start carried the time OpenCode kept on the stored call as when it ran,
    // and the arguments the stored call holds.
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    let entry = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == holder.as_str())
        .unwrap_or_else(|| panic!("no entry for {holder}: {read}"));
    let item = entry["message"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "tool" && item["id"] == call.as_str())
        .unwrap_or_else(|| panic!("no call {call} in {entry}"));
    assert_eq!(live_start["started_at"], item["time"]["ran"], "{item}");
    assert_eq!(arguments(&live_start), item["state"]["input"], "{item}");

    // A run stopped while its call runs: whether the run's end or the stored reply
    // finishes the call first, the call still starts once and finishes once. A permit
    // goes back to the gate when a call returns, so this call needs a gate of its own.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_livetoolcancel1");
    let mut live = rig
        .runner
        .subscribe(&binding, &json!({"from": "live"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let mut send = send.clone();
    send["send_id"] = json!("live-tool-cancel-1");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let run_id = loop {
        let reply = rig.call(&binding, "session.send", send.clone()).await;
        if !reply["run_id"].is_null() {
            break reply["run_id"].clone();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no run started: {reply}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    let mut events = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !events.iter().any(|e: &Value| e["type"] == "tool_started") {
        assert!(
            std::time::Instant::now() < deadline,
            "no tool start reached the subscriber while the call ran: {events:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        typed_events(&rig.runner, &mut live, &mut events);
    }
    let cancelled = rig
        .call(&binding, "run.cancel", json!({"run_id": run_id}))
        .await;
    assert!(cancelled.get("error").is_none(), "{cancelled}");
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    // Release the stand-in tool still holding the stopped call, so it returns as a tool
    // that heard of the stop would.
    gate.add_permits(1);
    let reference = binding.session_ref().unwrap();
    let started = events
        .iter()
        .find(|e| e["type"] == "tool_started")
        .unwrap()
        .clone();
    let holder = started["mid"].as_str().unwrap().to_owned();
    // The stopped reply is stored once OpenCode ends its step.
    wait_until("the stopped reply was never stored", || {
        rig.runner.message_stored(&reference, &holder).unwrap()
    })
    .await;
    for _ in 0..40 {
        typed_events(&rig.runner, &mut live, &mut events);
        if events
            .iter()
            .any(|e| e["type"] == "message_finished" && e["mid"] == holder.as_str())
            && done(&events)
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    let kinds: Vec<&str> = events.iter().filter_map(|e| e["type"].as_str()).collect();
    let of_call = |kind: &str| {
        events
            .iter()
            .filter(|e| e["type"] == kind && e["tool_call_id"] == started["tool_call_id"])
            .count()
    };
    assert_eq!(of_call("tool_started"), 1, "{kinds:?}");
    assert_eq!(of_call("tool_finished"), 1, "{kinds:?}");
    assert_eq!(
        events
            .iter()
            .filter(|e| e["type"] == "message_started" && e["mid"] == holder.as_str())
            .count(),
        1,
        "{kinds:?}"
    );
    check_one_calls_finish_precedes_the_other_calls_answer(&rig).await;
    rig.running.shutdown().await;
}

async fn check_one_calls_finish_precedes_the_other_calls_answer(rig: &Rig) {
    use std::time::Duration;

    *rig.provider.tool_gate.lock().unwrap() = None;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    rig.provider
        .tool_gates_by_call
        .lock()
        .unwrap()
        .insert("call_two_1".into(), gate.clone());
    let binding = rig.binding("ses_early_tool_finish");
    let mut live = rig
        .runner
        .subscribe(&binding, &json!({"from":"live"}))
        .await
        .unwrap();
    let run = started(
        rig,
        &binding,
        json!({"prompt":"TWO_TOOLS, then answer.",
        "send_id":"early-tool-finish", "model":model(), "plan":plan(&["aft", "prefrontal-core"])}),
    )
    .await;
    wait_until("the second call did not reach its provider", || {
        rig.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, body)| body["tool_call_id"] == "call_two_1")
    })
    .await;

    let mut frames = Vec::new();
    let early = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            frames.extend(rig.runner.poll(&mut live).unwrap());
            if let Some(frame) = frames
                .iter()
                .find(|f| f["event"]["type"] == "tool_finished")
            {
                break frame["event"].clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the fast call did not finish before the slow answer: {frames:?}"));
    let mid = early["mid"].as_str().unwrap();
    assert_eq!(early["tool_call_id"], "call_two_0", "{early}");
    assert_eq!(early["call_key"], format!("{mid}/call_two_0"), "{early}");
    assert_eq!(early["outcome"], "ok", "{early}");
    assert_eq!(early["output_bytes"], "PROBE_TOOL".len(), "{early}");
    assert!(early["finished_at"].is_u64(), "{early}");
    assert!(!rig
        .runner
        .message_stored(&binding.session_ref().unwrap(), mid)
        .unwrap());
    assert!(!frames
        .iter()
        .any(|f| f["event"]["type"] == "message_finished" && f["event"]["mid"] == mid));
    let before_release = frames.len();

    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run, 30).await;
    assert_eq!(status["state"], "completed", "{status}");
    frames.extend(rig.runner.poll(&mut live).unwrap());
    let finished: Vec<_> = frames
        .iter()
        .map(|f| &f["event"])
        .filter(|e| {
            e["mid"] == mid
                && matches!(
                    e["type"].as_str(),
                    Some("tool_finished" | "message_finished")
                )
        })
        .map(|e| (e["type"].as_str().unwrap(), e["tool_call_id"].as_str()))
        .collect();
    assert_eq!(
        finished,
        [
            ("tool_finished", Some("call_two_0")),
            ("tool_finished", Some("call_two_1")),
            ("message_finished", None)
        ]
    );
    if let Some(path) = std::env::var_os("THALAMUS_OC2_EARLY_TOOL_FINISH_SAMPLE") {
        std::fs::write(
            path,
            serde_json::to_string_pretty(&json!({
                "before_slow_release": &frames[..before_release],
                "after_slow_release": &frames[before_release..],
            }))
            .unwrap()
                + "\n",
        )
        .unwrap();
    }
}

/// A call its run's owner stopped while its provider still ran it (`run.cancel`) finishes
/// `cancelled` on the live stream, as the contract names a call stopped because a caller
/// asked, whichever comes first of the run's end and the reply OpenCode stores with the
/// call aborted. `run.tool_calls` still lists it `failed`: it was dispatched, and its stored
/// result is an error. Its provider never answered it, so its tool time on a display-facts
/// read and its display row say `unanswered: cancelled`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_call_a_caller_stopped_finishes_cancelled() {
    let rig = Rig::start("real-opencode2-stopped-call").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    // The provider holds the call until the test ends: it never answers it.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_stoppedcall01");
    let reference = binding.session_ref().unwrap();
    let mut live = rig
        .runner
        .subscribe(&binding, &json!({"from": "live"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let send = json!({"prompt": "TOOL_TURN, then answer.", "send_id": "stopped-call-1",
        "model": model(), "plan": plan(&["aft", "prefrontal-core"])});
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let run_id = loop {
        let reply = rig.call(&binding, "session.send", send.clone()).await;
        if !reply["run_id"].is_null() {
            break reply["run_id"].clone();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no run started: {reply}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    let mut events = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !events.iter().any(|e: &Value| e["type"] == "tool_started") {
        assert!(
            std::time::Instant::now() < deadline,
            "no tool start while the call ran: {events:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        typed_events(&rig.runner, &mut live, &mut events);
    }
    let started = events
        .iter()
        .find(|e| e["type"] == "tool_started")
        .unwrap()
        .clone();
    let holder = started["mid"].as_str().unwrap().to_owned();
    let call = started["tool_call_id"].clone();
    rig.call(&binding, "run.cancel", json!({"run_id": run_id}))
        .await;
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    wait_until("the stopped reply was never stored", || {
        rig.runner.message_stored(&reference, &holder).unwrap()
    })
    .await;
    let finished = |events: &[Value]| -> Vec<Value> {
        events
            .iter()
            .filter(|e| e["type"] == "tool_finished" && e["tool_call_id"] == call)
            .cloned()
            .collect()
    };
    for _ in 0..40 {
        typed_events(&rig.runner, &mut live, &mut events);
        if !finished(&events).is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    typed_events(&rig.runner, &mut live, &mut events);
    let finished = finished(&events);
    assert_eq!(finished.len(), 1, "{events:?}");
    assert_eq!(finished[0]["outcome"], "cancelled", "{}", finished[0]);
    let calls = rig
        .call(&binding, "run.tool_calls", json!({"run_id": run_id}))
        .await;
    assert_eq!(calls["calls"][0]["outcome"], "failed", "{calls}");
    let facts = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
    let times: Vec<Value> = facts["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| entry["tool_times"].as_array().cloned().unwrap_or_default())
        .filter(|time| time["tool_call_id"] == call)
        .collect();
    assert_eq!(times.len(), 1, "{facts}");
    assert_eq!(times[0]["unanswered"], "cancelled", "{}", times[0]);
    let display = rig
        .call(
            &binding,
            "session.history",
            json!({"limit": 50, "form": "display"}),
        )
        .await;
    let parts: Vec<Value> = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| {
            entry["row"]["parts"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .filter(|part| part["type"] == "tool_call" && part["tool_call_id"] == call)
        .collect();
    assert_eq!(parts.len(), 1, "{display}");
    assert_eq!(parts[0]["unanswered"], "cancelled", "{}", parts[0]);
    rig.running.shutdown().await;
}

/// The control frames among `frames`, each as its cursor and its event.
fn control_frames(frames: &[Value]) -> Vec<(Value, Value)> {
    frames
        .iter()
        .filter(|frame| frame["kind"] == "control")
        .map(|frame| (frame["cursor"].clone(), frame["event"].clone()))
        .collect()
}

/// A reader that opens a session while one of its calls runs attaches `"live"`, as an
/// app does, and first gets the running step's controls: its reply's start and the
/// call's start, with the call's name, arguments and key, under the cursors they were
/// stored with, then the display snapshot. Without them the reader would show nothing
/// running until the call returned. The live events follow, the call's finish among
/// them, and nothing starts twice. With the run over, a live attach replays nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_live_attach_mid_call_replays_the_steps_controls() {
    let rig = Rig::start("real-opencode2-live-attach-mid-call").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    // The call runs until the test lets it return.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_liveattachmid01");
    let send = json!({"prompt": "TOOL_TURN, then answer.", "send_id": "live-attach-1",
        "model": model(), "plan": plan(&["aft", "prefrontal-core"])});
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let run_id = loop {
        let reply = rig.call(&binding, "session.send", send.clone()).await;
        if !reply["run_id"].is_null() {
            break reply["run_id"].clone();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no run started: {reply}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    wait_until("the tool call never started", || {
        rig.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(module, body)| module == "aft" && body["name"] == "bash")
    })
    .await;
    // The session's history so far, once it holds the running call's start.
    let mut from_start = rig
        .runner
        .subscribe(&binding, &json!({"from": "start"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let mut history: Vec<Value> = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while !control_frames(&history)
        .iter()
        .any(|(_, event)| event["type"] == "tool_started")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the running call's start was never stored: {history:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        history.extend(rig.runner.poll(&mut from_start).unwrap());
    }
    let history = control_frames(&history);
    let start = history
        .iter()
        .find(|(_, event)| event["type"] == "tool_started")
        .unwrap()
        .1
        .clone();
    let holder = start["mid"].as_str().unwrap().to_owned();
    let call = start["tool_call_id"].as_str().unwrap().to_owned();
    let reply_start = history
        .iter()
        .position(|(_, event)| {
            event["type"] == "message_started" && event["mid"] == holder.as_str()
        })
        .unwrap_or_else(|| panic!("no message_started for {holder}: {history:?}"));
    // The step's controls as stored: from its reply's start to now.
    let step = &history[reply_start..];

    let mut live = rig
        .runner
        .subscribe(&binding, &json!({"from": "live"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let attached = rig.runner.poll(&mut live).unwrap();
    let snapshot = attached
        .iter()
        .position(|frame| frame["kind"] == "display")
        .unwrap_or_else(|| panic!("no display snapshot while the call runs: {attached:?}"));
    assert_eq!(
        attached[snapshot]["event"]["type"], "display_reset",
        "{attached:?}"
    );
    let replayed = control_frames(&attached[..snapshot]);
    // Anything stored since the history was read follows the step's controls read there.
    assert!(
        replayed.starts_with(step),
        "a live attach mid-call replays the step's stored controls, with their cursors, \
         before the display snapshot; expected {step:?}: {attached:?}"
    );
    assert!(
        control_frames(&attached[snapshot..]).is_empty(),
        "{attached:?}"
    );
    let replayed_start = replayed
        .iter()
        .find(|(_, event)| {
            event["type"] == "tool_started" && event["tool_call_id"] == call.as_str()
        })
        .unwrap_or_else(|| panic!("the running call's start wasn't replayed: {attached:?}"))
        .1
        .clone();
    assert_eq!(replayed_start["name"], "bash", "{replayed_start}");
    assert_eq!(
        replayed_start["call_key"],
        json!(format!("{holder}/{call}")),
        "{replayed_start}"
    );
    assert_eq!(
        replayed_start["arguments"], start["arguments"],
        "{replayed_start}"
    );
    assert!(
        serde_json::from_str::<Value>(replayed_start["arguments"].as_str().unwrap_or_default())
            .is_ok_and(|arguments| arguments.is_object()),
        "{replayed_start}"
    );

    // The call returns: the live events follow the replay, the call's finish among them.
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let mut events: Vec<Value> = replayed.iter().map(|(_, event)| event.clone()).collect();
    for _ in 0..80 {
        typed_events(&rig.runner, &mut live, &mut events);
        if events.iter().any(|e| e["type"] == "run_finished") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    let kinds: Vec<&str> = events.iter().filter_map(|e| e["type"].as_str()).collect();
    let of_call = |kind: &str| {
        events
            .iter()
            .filter(|e| e["type"] == kind && e["tool_call_id"] == call.as_str())
            .count()
    };
    assert_eq!(of_call("tool_started"), 1, "{kinds:?}");
    assert_eq!(of_call("tool_finished"), 1, "{kinds:?}");
    let of_reply = |kind: &str| {
        events
            .iter()
            .filter(|e| e["type"] == kind && e["mid"] == holder.as_str())
            .count()
    };
    assert_eq!(of_reply("message_started"), 1, "{kinds:?}");
    assert_eq!(of_reply("message_finished"), 1, "{kinds:?}");
    let finished = events
        .iter()
        .find(|e| e["type"] == "tool_finished" && e["tool_call_id"] == call.as_str())
        .unwrap();
    assert_eq!(finished["outcome"], "ok", "{finished}");
    assert_eq!(
        finished["call_key"], replayed_start["call_key"],
        "{finished}"
    );

    // With the run over, nothing is in flight: a live attach replays no control.
    let mut idle = rig
        .runner
        .subscribe(&binding, &json!({"from": "live"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let frames = rig.runner.poll(&mut idle).unwrap();
    assert!(control_frames(&frames).is_empty(), "{frames:?}");
    rig.running.shutdown().await;
}

/// The replies apps read from an OpenCode 2 session, recorded from a real 2.2.3 server:
/// a turn with one plan tool call and a plain turn, then the reads a history client makes. With
/// `THALAMUS_RECORD_DIR` set (a folder relative to the repository root), each reply is
/// written there as one file, with the test's scratch folder replaced by `/scratch`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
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
        json!(["tool_result", "turn_system_cleared", "steer", "idle_start"]),
        "{head}"
    );

    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_DIR") {
        let repo = std::path::PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module"
        ))
        .join("../..");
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

/// How each kind of run ending reads to apps, recorded from a real 2.2.3 server: one
/// session per ending this runner produces on OpenCode 2, each read once its run has
/// ended. `session.head` carries the ending (`last_run_state`, and `last_run_error` when
/// it ended in error), `run.status` the run itself, `session.read` the transcript both
/// plain and with display facts, as apps read it. Endings
/// that need a provider's own failure, or states this runner doesn't enter on OpenCode 2,
/// are built from a recorded head instead with only the ending changed, and written with
/// `.synthetic` in their name. With
/// `THALAMUS_RECORD_DIR` set (a folder relative to the repository root), each reply is
/// written there, with the test's scratch folder replaced by `/scratch`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_records_run_endings() {
    use cortexkit_role_llm_runner::read::HeadMeta;
    let mc = Arc::new(super::test_providers::Mc::default());
    let mut rig = Rig::start_with("real-opencode2-endings", Some(mc.clone())).await;
    let mut recorded: Vec<(String, Value)> = Vec::new();
    // Read a session's head, transcript and run once its run `run_id` has ended.
    async fn record(
        rig: &Rig,
        binding: &super::Binding,
        run_id: &Value,
        name: &str,
        recorded: &mut Vec<(String, Value)>,
    ) -> Value {
        let status = settle(&rig.runner, binding, run_id, 120).await;
        let head = rig.call(binding, "session.head", json!({})).await;
        let read = rig
            .call(
                binding,
                "session.read",
                json!({"from_ordinal": 1, "limit": 50}),
            )
            .await;
        let facts = rig
            .call(
                binding,
                "session.read",
                json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
            )
            .await;
        serde_json::from_value::<HeadMeta>(head.clone())
            .unwrap_or_else(|error| panic!("{name}: the head doesn't decode: {error}: {head}"));
        assert_eq!(head["last_run_state"]["run_id"], *run_id, "{name}: {head}");
        recorded.push((format!("{name}-session-head.json"), head.clone()));
        recorded.push((format!("{name}-run-status.json"), status.clone()));
        recorded.push((format!("{name}-session-read.json"), read));
        recorded.push((format!("{name}-session-read-display-facts.json"), facts));
        eprintln!(
            "run endings: {name}: head {} / {}; run {} {}",
            head["last_run_state"], head["last_run_error"], status["state"], status["error"]
        );
        head
    }
    // Send `prompt` to a new session and return its binding and run.
    async fn start(rig: &Rig, id: &str, send: Value) -> (super::Binding, Value) {
        let binding = rig.binding(id);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let reply = rig.call(&binding, "session.send", send.clone()).await;
            if !reply["run_id"].is_null() {
                return (binding, reply["run_id"].clone());
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no run started: {reply}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
    }
    // Wait until run `run_id` is active, its step in flight.
    async fn active(rig: &Rig, binding: &super::Binding, run_id: &Value) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let status = rig
                .call(binding, "run.status", json!({"run_id": run_id}))
                .await;
            if status["state"] == "active"
                && !rig.captures().is_empty()
                && rig
                    .captures()
                    .iter()
                    .any(|request| request["body"].to_string().contains("STALL_TURN"))
            {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the run never became active: {status}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }
    let plain = |prompt: &str, send_id: &str| {
        json!({"prompt": prompt, "send_id": send_id, "model": model(),
            "plan": plan(&["prefrontal-core"])})
    };

    // 01: a turn the model answers.
    let (binding, run) = start(&rig, "ses_endcompleted", plain("Say hello.", "end-1")).await;
    let completed = record(&rig, &binding, &run, "01-completed", &mut recorded).await;
    assert_eq!(
        completed["last_run_state"]["state"], "completed",
        "{completed}"
    );

    // 02: a run that reaches its step limit with a tool call still to run. The plan
    // offers the tool, so the call is left unrun by the limit, not refused.
    let mut limited = plain("TOOL_TURN at the step limit.", "end-2");
    limited["plan"] = plan(&["aft", "prefrontal-core"]);
    limited["stop_when"] = json!({"max_steps": 1});
    let (binding, run) = start(&rig, "ses_endmaxsteps", limited).await;
    let head = record(&rig, &binding, &run, "02-max-steps", &mut recorded).await;
    assert_eq!(head["last_run_state"]["state"], "max_steps", "{head}");

    // 03: the provider refuses the request.
    let (binding, run) = start(&rig, "ses_endprovider", plain("FAIL_TURN now.", "end-3")).await;
    let failed = record(&rig, &binding, &run, "03-error-provider", &mut recorded).await;
    assert_eq!(failed["last_run_state"]["state"], "error", "{failed}");
    // A request the provider refused as invalid fails the same way again.
    assert_eq!(failed["last_run_error"]["class"], "permanent", "{failed}");

    // 04: no compaction view can be had, so the turn never reaches the model.
    mc.down.store(true, std::sync::atomic::Ordering::SeqCst);
    let mut managed = plain("Unmanaged turn.", "end-4");
    managed["plan"]["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let (binding, run) = start(&rig, "ses_endcompaction", managed).await;
    let head = record(
        &rig,
        &binding,
        &run,
        "04-error-compaction-unavailable",
        &mut recorded,
    )
    .await;
    mc.down.store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(head["last_run_state"]["state"], "error", "{head}");
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(
        status["error"]["provider_code"], "compaction_unavailable",
        "{status}"
    );

    // 05: a tool the plan doesn't offer is called; it fails, and the run goes on.
    let (binding, run) = start(
        &rig,
        "ses_endabsenttool",
        plain("ABSENT_TOOL_PROBE please.", "end-5"),
    )
    .await;
    record(
        &rig,
        &binding,
        &run,
        "05-completed-tool-not-offered",
        &mut recorded,
    )
    .await;

    // 06: the owner stops the run while its step is in flight.
    let (binding, run) = start(
        &rig,
        "ses_endcancelled",
        plain("STALL_TURN then stop.", "end-6"),
    )
    .await;
    active(&rig, &binding, &run).await;
    let cancelled = rig
        .call(&binding, "run.cancel", json!({"run_id": run}))
        .await;
    assert!(cancelled.get("error").is_none(), "{cancelled}");
    let head = record(&rig, &binding, &run, "06-cancelled", &mut recorded).await;
    assert_eq!(head["last_run_state"]["state"], "cancelled", "{head}");

    // 07: the module restarts while a tool call is in flight. The call's outcome is
    // unknown, so the run ends `interrupted` with the stop's reason instead of resuming
    // (ARCHITECTURE.md, Lifecycle, Stop). The tool provider holds the call's answer; only
    // a call with a scripted reply waits on the gate.
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let bash_calls = |rig: &Rig| {
        rig.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, body)| module == "aft" && body["name"] == "bash")
            .count()
    };
    let calls_before = bash_calls(&rig);
    let mut in_flight = plain("TOOL_TURN then restart.", "end-7");
    in_flight["plan"] = plan(&["aft", "prefrontal-core"]);
    let (binding, run) = start(&rig, "ses_endinterrupted", in_flight).await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while bash_calls(&rig) == calls_before {
        assert!(
            std::time::Instant::now() < deadline,
            "the tool call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    // A crash: the module stops serving the plugin before it stops, so the plugin's cancel
    // of the call reaches no module and the call's outcome stays unknown. (An orderly stop
    // serves that cancel, and the run then takes its step again.)
    rig.running.stop_serving();
    rig.restart().await;
    super::test_providers::attach_to_runner(&rig.runner, &rig.store, &mc);
    let head = record(&rig, &binding, &run, "07-interrupted", &mut recorded).await;
    *rig.provider.tool_gate.lock().unwrap() = None;
    assert_eq!(head["last_run_state"]["state"], "interrupted", "{head}");
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(status["reason"], "runner_shutdown", "{status}");

    // 07b: the module restarts while a model step is in flight with no tool call. The run
    // keeps its run id, its cut step is asked for again after the start, and it completes.
    let stall = "STALL_TURN then restart.";
    let (binding, run) = start(&rig, "ses_endresumed", plain(stall, "end-7b")).await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !rig
        .captures()
        .iter()
        .any(|request| request["body"].to_string().contains(stall))
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the model was never asked for the stalled step"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    rig.restart().await;
    super::test_providers::attach_to_runner(&rig.runner, &rig.store, &mc);
    let head = record(
        &rig,
        &binding,
        &run,
        "07b-resumed-after-restart",
        &mut recorded,
    )
    .await;
    assert_eq!(head["last_run_state"]["state"], "completed", "{head}");
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_resumed(&rig, &binding, &run, &status, stall);

    // Endings this runner can't reach on OpenCode 2, or that need a provider's own
    // failure, built from the recorded heads above with only the ending changed.
    let mut synthetic = |name: &str, from: &Value, state: Value, error: Option<Value>| {
        let mut head = from.clone();
        for (key, value) in state.as_object().unwrap() {
            head["last_run_state"][key] = value.clone();
        }
        match error {
            Some(error) => head["last_run_error"] = error,
            None => {
                head.as_object_mut().unwrap().remove("last_run_error");
            }
        }
        serde_json::from_value::<HeadMeta>(head.clone())
            .unwrap_or_else(|e| panic!("{name}: the synthetic head doesn't decode: {e}: {head}"));
        recorded.push((format!("{name}-session-head.synthetic.json"), head));
    };
    // A run held for a view, or at the context ceiling, stays `active` with a reason; a
    // `paused` run waits for a caller, for a sign-in or after a restart (llm-runner §9.10).
    synthetic(
        "S1-active-compaction-wait",
        &completed,
        json!({"state": "active", "reason": "compaction_wait"}),
        None,
    );
    synthetic(
        "S2-active-context-ceiling-wait",
        &completed,
        json!({"state": "active", "reason": "context_ceiling_wait"}),
        None,
    );
    synthetic(
        "S3-paused-auth-required",
        &completed,
        json!({"state": "paused", "reason": "auth_required"}),
        None,
    );
    synthetic(
        "S4-paused-restart",
        &completed,
        json!({"state": "paused", "reason": "restart"}),
        None,
    );
    synthetic(
        "S5-context-ceiling",
        &completed,
        json!({"state": "context_ceiling"}),
        None,
    );
    // The provider failures this runner's OpenCode 2 classes cover, besides the refused
    // request recorded above: each class with the timing a provider gives it.
    for (index, (class, extra)) in [
        ("transient", json!({"retry_after_secs": 2.5})),
        ("auth_required", json!({})),
        (
            "provider_unavailable",
            json!({"resets_at_ms": 1_793_750_400_000u64}),
        ),
        ("context_overflow", json!({})),
    ]
    .into_iter()
    .enumerate()
    {
        let mut error = json!({"class": class});
        for (key, value) in extra.as_object().unwrap() {
            error[key] = value.clone();
        }
        synthetic(
            &format!("S{}-error-{}", index + 6, class.replace('_', "-")),
            &failed,
            json!({"state": "error"}),
            Some(error),
        );
    }

    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_DIR") {
        let repo = std::path::PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module"
        ))
        .join("../..");
        let dir = repo.join(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let scratch = rig.root.to_string_lossy().into_owned();
        for (name, reply) in &recorded {
            let text = serde_json::to_string_pretty(reply)
                .unwrap()
                .replace(&scratch, "/scratch");
            std::fs::write(dir.join(name), text + "\n").unwrap();
        }
    }
    rig.running.shutdown().await;
}

/// A photo kept below a compaction marker still reaches the model after the server
/// restarts. OpenCode builds requests only from the marker on, so the plugin rebuilds the
/// kept rows below it, and a rebuilt image must be an instance of OpenCode's own media
/// class. A freshly started server hasn't shown the plugin one yet; the photo must still
/// go out exactly as it did before the restart, never as a stand-in note.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.3.2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_photo_below_a_marker_survives_a_server_restart() {
    use base64::Engine;
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let mc = Arc::new(super::test_providers::Mc::default());
    let mut rig = Rig::start_full(
        "real-opencode2-marker-photo",
        Some(mc),
        Default::default(),
        true,
        None,
    )
    .await;
    let binding = rig.binding("ses_markerphoto");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "photo-0",
                "model": {"provider": "claude", "model": "claude-opus-5-5", "variant": "high"},
                "plan": managed}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let png = base64::engine::general_purpose::STANDARD
        .decode(PNG)
        .unwrap();
    let id = upload(&rig, &binding, &png).await;
    let photo = rig
        .turn(
            &binding,
            json!({"prompt": "Look at this.", "send_id": "photo-1",
                "content": [{"type": "upload", "upload_id": id}]}),
        )
        .await;
    assert_eq!(photo["state"], "completed", "{photo}");

    // The provider cuts the first turn, so the photo's turn is kept below the marker.
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let provider_call = |method: &'static str, params: Value| {
        let runner = rig.runner.clone();
        let provider = provider.clone();
        async move {
            let body = json!({"method": method, "params": params}).to_string();
            let text = runner
                .dispatch(&provider, body.as_bytes())
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
            serde_json::from_str::<Value>(&text).unwrap()
        }
    };
    let page = provider_call(
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await;
    let through = page["entries"]
        .as_array()
        .and_then(|entries| entries.iter().find(|entry| entry["ordinal"] == 2))
        .and_then(|entry| entry["mid"].as_str())
        .unwrap_or_else(|| panic!("no second entry: {page}"))
        .to_owned();
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["SUMMARY_MARKER of the first turn.".into()],
                    ),
                },
            ),
            Edit::new(1, EditOp::Cut { through }),
        ],
    );
    let accepted = provider_call("session.apply_view", json!({"view": view})).await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");

    // This turn renders from the view, and the marker is written after it.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Third turn.", "send_id": "photo-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let host = rig.runner.host_for(&session).unwrap().clone();
    let handle = session.host.clone().unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    while !host
        .transcript(&session.key, &handle.id)
        .await
        .unwrap()
        .iter()
        .any(|row| row["type"] == "compaction" && row["status"] == "completed")
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no compaction marker was written"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    drop(host);

    // OpenCode hands the plugin the checkpoint as a plain object with metadata. Put an
    // effort change right after it so the first class instance is a SystemMessage, whose
    // schema cannot decode media. The later assistant reply supplies a class that can.
    let switched = server_api(
        &rig,
        "POST",
        &format!("/api/session/{}/model", handle.id.0),
        Some(
            &json!({"model": {"providerID": "claude", "id": "claude-opus-5-5", "variant": "low"}}),
        ),
    );
    assert!(switched.is_null(), "{switched}");

    // Below the marker now: rebuilt by a plugin that has seen the photo go out live.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Fourth turn.", "send_id": "photo-3"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let messages_with = |rig: &Rig, marker: &str| -> Vec<Value> {
        claude_requests(rig)
            .iter()
            .rfind(|body| body["messages"].to_string().contains(marker))
            .unwrap_or_else(|| panic!("no request carried {marker}"))["messages"]
            .as_array()
            .unwrap()
            .clone()
    };
    let assert_image = |messages: &[Value]| {
        assert!(
            messages
                .iter()
                .filter(|message| message["role"] == "user")
                .filter_map(|message| message["content"].as_array())
                .flatten()
                .any(|part| part["type"] == "image"
                    && part["source"]["type"] == "base64"
                    && part["source"]["media_type"] == "image/png"
                    && part["source"]["data"] == PNG),
            "the user's PNG didn't reach the model as an image block: {messages:?}"
        );
    };
    let before = messages_with(&rig, "Fourth turn.");
    assert_image(&before);

    // A fresh server, whose plugin has seen no request with an image yet.
    let original_pid = rig.running.server_pid().await.expect("the original server");
    rig.restart().await;
    let fresh_pid = rig
        .running
        .server_pid()
        .await
        .expect("the restarted server");
    assert_ne!(original_pid, fresh_pid, "OpenCode reused the old process");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Fifth turn.", "send_id": "photo-4"}),
        )
        .await;
    assert_photo_replay_completed(&rig, &status, "Fifth turn.");
    let after = messages_with(&rig, "Fifth turn.");
    assert_image(&after);
    assert!(after.len() > before.len(), "{after:?}");
    if let Some(at) = (0..before.len()).find(|&at| after[at] != before[at]) {
        panic!(
            "the request after the restart changed message {at} of {}:\n after: {}\nbefore: {}",
            before.len(),
            after[at],
            before[at]
        );
    }
    rig.running.shutdown().await;
}

/// A view with a cut: the runner asks OpenCode for its own compaction marker at the cut
/// (M1), OpenCode writes it with no model call, carrying the numbering checkpoint (T2,
/// T3), and the next notice reports it. From then on OpenCode builds requests only from
/// the marker on, and the plugin rebuilds the kept messages below it from their stored
/// rows: the next request starts with exactly the messages the last one before the
/// marker had, byte for byte, tool calls and results included, a failed call's too. The
/// request after that asks the server nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_writes_a_marker_at_a_cut_and_requests_keep_their_messages() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-marker", Some(mc.clone())).await;
    let binding = rig.binding("ses_markercut");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    for (index, (prompt, send)) in [
        ("First turn.", json!({"model": model(), "plan": managed})),
        ("TOOL_TURN in the second turn.", json!({})),
        // The model calls a tool the session doesn't offer, so OpenCode stores the call as
        // failed. The plugin rebuilds that row below the marker too, and OpenCode refuses a
        // whole request whose failed result isn't `{type: "error", value}`, the form its
        // own conversion gives a failed call.
        ("ABSENT_TOOL_PROBE in a turn of its own.", json!({})),
        ("Third turn.", json!({})),
    ]
    .into_iter()
    .enumerate()
    {
        let mut send = send;
        send["prompt"] = json!(prompt);
        send["send_id"] = json!(format!("marker-{index}"));
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{prompt}: {status}");
    }

    // The provider cuts the first turn and puts a summary at the start.
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let provider_call = |method: &'static str, params: Value| {
        let runner = rig.runner.clone();
        let provider = provider.clone();
        async move {
            let body = json!({"method": method, "params": params}).to_string();
            let text = runner
                .dispatch(&provider, body.as_bytes())
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
            serde_json::from_str::<Value>(&text).unwrap()
        }
    };
    let page = provider_call(
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await;
    let entries = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"));
    let first_reply = entries
        .iter()
        .find(|entry| entry["ordinal"] == 2)
        .unwrap_or_else(|| panic!("no second entry: {page}"));
    let through = first_reply["mid"].as_str().unwrap().to_owned();
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["SUMMARY_MARKER of the first turn.".into()],
                    ),
                },
            ),
            Edit::new(
                1,
                EditOp::Cut {
                    through: through.clone(),
                },
            ),
        ],
    );
    let accepted = provider_call("session.apply_view", json!({"view": view})).await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");

    // The fourth turn renders from the view; the marker is asked for once it's written.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Fourth turn.", "send_id": "marker-4"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let host = rig.runner.host_for(&session).unwrap().clone();
    let handle = session.host.clone().unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    let marker = loop {
        let rows = host.transcript(&session.key, &handle.id).await.unwrap();
        // OpenCode stores the marker as `running` first, and completes it once the
        // runner's compaction hook has supplied its text.
        if let Some(row) = rows
            .iter()
            .find(|row| row["type"] == "compaction" && row["status"] == "completed")
        {
            break row.clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no compaction marker was written: {rows:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    // The first turn's prompt and reply hold numbers 1 and 2.
    assert_eq!(
        marker["metadata"]["cortexkit_checkpoint"],
        json!({"checkpoint": 2, "through": through, "session": "ses_markercut"}),
        "{marker}"
    );
    // Every model request is a turn's, under the plan's system text: a summary run of
    // OpenCode's own would carry its compaction prompt instead.
    for request in rig.captures() {
        let system = request["body"]["messages"][0].to_string();
        assert!(
            system.contains("Frozen OpenCode 2 system"),
            "a model request outside the plan (the marker cost a model call?): {system}"
        );
    }

    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Fifth turn.", "send_id": "marker-5"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = rig.captures();
    // The same requests with each message as the JSON text the request carried: decoding
    // sorts every object's keys, which would hide a change in their order.
    let texts = rig.captured_messages();
    let carries =
        |request: &Value, text: &str| request["body"]["messages"].to_string().contains(text);
    let before_at = requests
        .iter()
        .position(|request| carries(request, "Fourth turn.") && !carries(request, "Fifth turn."))
        .expect("the fourth turn's request");
    let after_at = requests
        .iter()
        .rposition(|request| carries(request, "Fifth turn."))
        .expect("the fifth turn's request");
    let messages_of = |at: usize| requests[at]["body"]["messages"].as_array().unwrap().clone();
    let (before, after) = (messages_of(before_at), messages_of(after_at));
    assert!(
        before
            .iter()
            .any(|message| message.to_string().contains("SUMMARY_MARKER")),
        "{before:?}"
    );
    assert!(
        !before
            .iter()
            .any(|message| message.to_string().contains("First turn.")),
        "the cut turn reached the model: {before:?}"
    );
    assert!(
        after.len() > before.len(),
        "the request after the marker is shorter: {after:?}"
    );
    // This build applied the view, so its requests render OpenCode's own failed result
    // like any other result: numbered, in front of the text the provider is sent.
    assert!(
        before.iter().any(|message| message["role"] == "tool"
            && message["content"]
                .as_str()
                .is_some_and(|text| text.starts_with('\u{a7}') && text.contains("\"error\""))),
        "the failed call's result isn't numbered: {before:?}"
    );
    // Every message the request before the marker carried goes out again with the same
    // bytes, the keys of every object in the same order, the failed call's included.
    let (before_texts, after_texts) = (&texts[before_at], &texts[after_at]);
    assert_eq!(before_texts.len(), before.len());
    // Name the first message that changed: the requests are long.
    if let Some(at) = (0..before_texts.len()).find(|&at| after_texts[at] != before_texts[at]) {
        panic!(
            "the request after the marker changed message {at} of {}:\n after: {}\nbefore: {}",
            before_texts.len(),
            after_texts[at],
            before_texts[at]
        );
    }
    // The request after that asks the server nothing: the plugin keeps the rows below the
    // marker, and the module keeps OpenCode's text of each. A session started by a send
    // has an OpenCode id derived from its launch.
    let native = handle.native_id.0.clone();
    let row_reads = || {
        crate::opencode2::endpoint::ROW_TEXT_READS
            .lock()
            .unwrap()
            .get(&native)
            .copied()
            .unwrap_or(0)
    };
    assert_eq!(
        row_reads(),
        0,
        "the rows below the marker were asked of the server, one by one"
    );
    // OpenCode's database holds each message as the server writes it, byte for byte.
    let server = rig.running.host().server_key();
    let client = rig.running.host().client().await.unwrap();
    let rows = host.transcript(&session.key, &handle.id).await.unwrap();
    let mids: Vec<&str> = rows.iter().filter_map(|row| row["id"].as_str()).collect();
    let stored = crate::opencode2::content::texts_on_disk(&server, &native, &mids);
    assert_eq!(stored.len(), rows.len());
    for mid in mids {
        let served = client.message_text(&native, mid).await.unwrap();
        assert_eq!(stored.get(mid), served.as_ref());
    }
    let reads = (window_requests(&native), row_reads());
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Sixth turn.", "send_id": "marker-6"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        (window_requests(&native), row_reads()),
        reads,
        "the second request after the marker read the server (window requests, row texts)"
    );
    // Asked again, as another copy of the plugin would, the module answers the rows from
    // the texts it kept.
    let answer = rig
        .running
        .plugin_request(
            &session.key,
            &reference,
            &native,
            crate::opencode2::endpoint::ROWS,
            json!({"session_id": native, "marker": marker["id"]}),
        )
        .await
        .unwrap();
    assert!(
        answer["row_texts"]
            .as_array()
            .is_some_and(|texts| !texts.is_empty()),
        "{answer}"
    );
    assert_eq!(row_reads(), reads.1, "the kept row texts were read again");
    // Request a suffix of the page as a continuation. A small fixture need not
    // fill four MiB to exercise the exact same request from the plugin.
    let passes = || {
        crate::opencode2::endpoint::MARKER_WINDOW_PASSES
            .lock()
            .unwrap()[&native]
    };
    let before = passes();
    let mut set = Value::Null;
    for from in [0, 1] {
        let page = rig
            .running
            .plugin_request(
                &session.key,
                &reference,
                &native,
                crate::opencode2::endpoint::ROWS,
                json!({"session_id":native,"marker":marker["id"],"page":{"from":from,"set":set}}),
            )
            .await
            .unwrap();
        let original = answer["row_texts"].as_array().unwrap();
        assert!(original.len() > 1);
        assert_eq!(page["row_texts"], json!(&original[from..]));
        assert!(page["set"].is_string());
        set = page["set"].clone();
    }
    assert_eq!(passes() - before, 1, "a continuation rebuilt the window");
    assert_eq!(row_reads(), reads.1);
    // The next notice reports the marker.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while !mc
        .calls_to("compaction.notice")
        .iter()
        .any(|call| call.to_string().contains("marker_written"))
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no notice reported the marker: {:?}",
            mc.calls_to("compaction.notice")
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }

    // A head moved in from another OpenCode brings that OpenCode's compaction marker with
    // it, older than its first view's cut. Here this session's rows, marker included, are
    // imported as a new session, which then gets a moved first view cutting through its
    // newest message. OpenCode starts its requests at the imported marker, which is older
    // than the window after that cut: no rows below it need restoring, and the turn
    // renders from the moved view.
    let listed = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=100"),
        None,
    );
    let rows = listed["data"]
        .as_array()
        .cloned()
        .unwrap_or_else(|| panic!("{listed}"));
    assert!(
        rows.iter().any(|row| row["type"] == "compaction"),
        "{rows:?}"
    );
    // The failed call the requests above carried, rebuilt below the marker.
    let marker_at = rows
        .iter()
        .rposition(|row| row["type"] == "compaction")
        .unwrap();
    assert!(
        rows[..marker_at]
            .iter()
            .any(|row| row["content"].as_array().is_some_and(|items| items
                .iter()
                .any(|item| item["type"] == "tool" && item["state"]["status"] == "error"))),
        "no failed tool call below the marker: {:?}",
        rows.iter()
            .map(|row| json!({"type": row["type"], "text": row["text"],
                "items": row["content"].as_array().map(|items| items.iter()
                    .map(|item| json!([item["type"], item["name"], item["state"]["status"],
                        item["state"]["error"]]))
                    .collect::<Vec<_>>())}))
            .collect::<Vec<_>>()
    );
    let moved_id = "ses_markermoved";
    let mut copied = Value::Array(rows.clone());
    replace_strings(&mut copied, &native, moved_id);
    // Message ids are unique across the server: the copies get their own, of the same
    // length.
    for row in &rows {
        let old = row["id"].as_str().unwrap();
        replace_strings(&mut copied, old, &format!("{}MV", &old[..old.len() - 2]));
    }
    let mut info = server_api(
        &rig,
        "POST",
        "/api/session",
        Some(&json!({"location": {"directory": rig.root.join(format!("project-{moved_id}"))}})),
    )["data"]
        .clone();
    info["id"] = json!(moved_id);
    let imported = server_api(
        &rig,
        "POST",
        "/api/experimental/session/import",
        Some(&json!({"info": info, "messages": copied})),
    );
    assert_eq!(imported["data"]["id"], json!(moved_id), "{imported}");
    let moved_binding = rig.binding(moved_id);
    let started = rig
        .call(
            &moved_binding,
            "harness.host_start",
            json!({"send_id": "moved-start", "plan": managed, "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        &moved_binding,
        "session.adopt",
        json!({"send_id": "moved-adopt", "plan": managed}),
    )
    .await;
    let newest = copied
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|row| row["type"] == "assistant")
        .and_then(|row| row["id"].as_str())
        .unwrap()
        .to_owned();
    let moved_view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["MOVED_SUMMARY of the moved history.".into()],
                    ),
                },
            ),
            Edit::new(1, EditOp::Cut { through: newest }),
        ],
    );
    let folder = rig.root.join("moved-views");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(
        folder.join(format!("{moved_id}.json")),
        serde_json::to_vec(&json!({"view": moved_view, "tag_checkpoint": 100})).unwrap(),
    )
    .unwrap();
    super::test_providers::attach_with_moved_views(&rig.runner, &rig.store, &mc, Some(folder));
    let status = rig
        .turn(
            &moved_binding,
            json!({"prompt": "First moved turn.", "send_id": "moved-1"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let request = rig
        .captures()
        .into_iter()
        .rfind(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("First moved turn.")
        })
        .expect("the moved session's request");
    let request = request["body"]["messages"].to_string();
    assert!(request.contains("MOVED_SUMMARY"), "{request}");
    assert!(
        !request.contains("Fourth turn."),
        "moved history reached the model past the cut: {request}"
    );
    rig.running.shutdown().await;
}

/// A session whose messages are large (long tool outputs) is read whole even when a page
/// of them is larger than one reply may be: the client asks for that page again with
/// fewer messages, and the paging carries on from where the shorter page ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_reads_pages_larger_than_one_reply() {
    let rig = Rig::start("real-opencode2-big-pages").await;
    let binding = rig.binding("ses_bigseed");
    let managed = plan(&["prefrontal-core"]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "big-0", "model": model(), "plan": managed}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let seed = rig.runner.session(&reference).unwrap().unwrap();
    let native = seed.host.clone().unwrap().native_id.0;
    let listed = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=100"),
        None,
    );
    let rows = listed["data"]
        .as_array()
        .cloned()
        .unwrap_or_else(|| panic!("{listed}"));
    let prompt = rows
        .iter()
        .find(|row| row["type"] == "user")
        .unwrap_or_else(|| panic!("{rows:?}"))
        .clone();
    let reply = rows
        .iter()
        .rfind(|row| row["type"] == "assistant")
        .unwrap_or_else(|| panic!("{rows:?}"))
        .clone();

    // Ten turns whose replies are 3 MiB each: 30 MiB of history, more than one reply
    // takes, in fewer messages than one page asks for.
    let id = "ses_bigpages";
    let big = "x".repeat(3 * 1024 * 1024);
    let start_ms = 1_780_000_000_000u64;
    let mut messages = Vec::new();
    for n in 0..20u64 {
        let mut message = if n % 2 == 0 {
            prompt.clone()
        } else {
            reply.clone()
        };
        if let Some(fields) = message.as_object_mut() {
            fields.remove("metadata");
        }
        replace_strings(&mut message, &native, id);
        message["id"] = json!(format!(
            "msg_{:012x}bigpBIGPAGExxxx",
            (start_ms + n) * 0x1000
        ));
        message["time"]["created"] = json!(start_ms + n);
        if n % 2 == 1 {
            message["time"]["completed"] = json!(start_ms + n);
            message["content"] = json!([{"type": "text", "text": big}]);
        }
        messages.push(message);
    }
    let mut info = server_api(
        &rig,
        "POST",
        "/api/session",
        Some(&json!({"location": {"directory": rig.root.join(format!("project-{id}"))}})),
    )["data"]
        .clone();
    info["id"] = json!(id);
    let imported = server_api(
        &rig,
        "POST",
        "/api/experimental/session/import",
        Some(&json!({"info": info, "messages": messages})),
    );
    assert_eq!(imported["data"]["id"], json!(id), "{imported}");
    let moved = rig.binding(id);
    let started = rig
        .call(
            &moved,
            "harness.host_start",
            json!({"send_id": "big-start", "plan": managed, "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");

    let reference = moved.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let host = rig.runner.host_for(&session).unwrap().clone();
    let handle = session.host.clone().unwrap();
    let transcript = host
        .transcript(&session.key, &handle.id)
        .await
        .unwrap_or_else(|error| panic!("the large history couldn't be read: {error:?}"));
    let read: Vec<&str> = transcript
        .iter()
        .filter_map(|row| row["id"].as_str())
        .filter(|id| id.contains("BIGPAGE"))
        .collect();
    assert_eq!(read.len(), 20, "{read:?}");
    rig.running.shutdown().await;
}

/// A session whose plan names a compaction provider that doesn't answer: no view is in
/// place, so its turn must not reach the model (compaction contract W1.3a). The module
/// refuses the step, the plugin refuses OpenCode's model request, and the run ends
/// `error` with `compaction_unavailable` as soon as OpenCode reports the session idle,
/// not at the idle backstop minutes later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_refused_step_ends_its_run_without_a_model_call() {
    let mc = Arc::new(super::test_providers::Mc::default());
    mc.down.store(true, std::sync::atomic::Ordering::SeqCst);
    let rig = Rig::start_with("real-opencode2-refused", Some(mc.clone())).await;
    let binding = rig.binding("ses_refused");
    let mut managed = plan(&["prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let reply = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "UNMANAGED_TURN", "send_id": "refused-1",
                "model": model(), "plan": managed}),
        )
        .await;
    let run_id = reply["run_id"].clone();
    assert!(!run_id.is_null(), "{reply}");
    let status = settle(&rig.runner, &binding, &run_id, 20).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"]["provider_code"], "compaction_unavailable",
        "{status}"
    );
    assert!(
        !rig.captures()
            .iter()
            .any(|request| request["body"].to_string().contains("UNMANAGED_TURN")),
        "the turn reached the model without a view"
    );
    rig.running.shutdown().await;
}

/// A turn OpenCode 2 fails itself after a model step: a plugin refuses the turn's second
/// model request, as the Anthropic auth plugin refuses a history it can't send, so
/// OpenCode writes no reply for that step and records the error only on the session's
/// failed `idle` row. A send queued behind the turn waits in the session's inbox, and
/// OpenCode starts it at once, so the host is already busy again when the runner looks.
/// The failed run still ends `error` with OpenCode's message within seconds, not
/// `interrupted` as if its host had exited, nor at the idle backstop minutes later; the
/// queued run then completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_turn_opencode_failed_ends_its_run_with_the_error() {
    let repo = std::path::PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ));
    let hosts = crate::opencode2::Hosts {
        plugins: vec![repo.join("tests/fixtures/trailing-history-opencode2")],
        ..Default::default()
    };
    let rig = Rig::start_hosting("real-opencode2-failed-turn", None, hosts).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_failedturn00001");
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN then REFUSE_AFTER_TOOL.", "send_id": "failing",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    let failing = started["run_id"].clone();
    assert!(!failing.is_null(), "{started}");
    // The model's one step asked for `bash`, and the call is held in the tool provider.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == "bash")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the tool call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    // The next send is queued behind the running turn.
    let queued = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "The question after the failure.", "send_id": "next"}),
        )
        .await;
    assert!(queued.get("code").is_none(), "{queued}");
    let released = std::time::Instant::now();
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &failing, 120).await;
    let ended_after = released.elapsed();
    let native = native_of(&rig, &binding);
    let rows = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message?limit=50&order=asc"),
        None,
    );
    let kinds: Vec<Value> = rows["data"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|row| {
            json!({"id": row["id"], "type": row["type"], "created": row["time"]["created"],
                "completed": row["time"]["completed"], "finish": row["finish"],
                "outcome": row["outcome"], "error": row["error"]})
        })
        .collect();
    eprintln!("failed turn: run {status}\nserver rows: {kinds:#?}");
    // OpenCode recorded the failure on a failed `idle` row and wrote no reply carrying it.
    let failed_idle = kinds
        .iter()
        .find(|row| row["type"] == "idle" && row["outcome"] == "failed")
        .unwrap_or_else(|| panic!("OpenCode wrote no failed idle row: {kinds:#?}"));
    assert!(
        !kinds
            .iter()
            .any(|row| row["type"] == "assistant" && !row["error"].is_null()),
        "a reply carries the error, so the run's own rows tell its end: {kinds:#?}"
    );
    assert_eq!(status["state"], "error", "{status}");
    assert!(
        status["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("the history ends on an assistant turn")),
        "{status}"
    );
    assert_eq!(
        status["error"]["message"], failed_idle["error"]["message"],
        "{status}"
    );
    assert!(
        ended_after < std::time::Duration::from_secs(30),
        "the failed run took {ended_after:?} to end"
    );
    // The queued send's run started right behind the failure, and completes.
    let next = loop {
        let status = rig
            .call(&binding, "send.status", json!({"send_id": "next"}))
            .await;
        if !status["run_id"].is_null() {
            break status["run_id"].clone();
        }
        assert!(
            std::time::Instant::now() < deadline + std::time::Duration::from_secs(60),
            "the queued send's run never started: {status}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    let status = settle(&rig.runner, &binding, &next, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    rig.running.shutdown().await;
}

/// A steer that joins a running turn leads OpenCode 2 to one more model request, and the
/// provider refuses that request outright, before any stream event, so OpenCode may write
/// no reply for the attempt and records the failure only on the `idle` row that ends the
/// turn. The run (its prompt and the steer that joined it) ends `error` with the
/// provider's error within seconds, not left open behind the steer, and the steer is
/// delivered once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_steered_turn_whose_extra_request_fails_ends_with_the_error() {
    let rig = Rig::start("real-opencode2-steer-fails").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_steerfails00001");
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN before the steer.", "send_id": "owner-turn",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    // The model's one step asked for `bash`, and the call is held in the tool provider.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == "bash")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the tool call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    // An ordered send that may not start a run of its own steers into the running turn.
    // The stand-in model refuses the request it leads to (`FAIL_TURN` in the newest
    // prompt) with a 400 and no stream.
    let steer = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "FAIL_TURN after the steer.", "send_id": "steer",
                "delivery": ["steer"]}),
        )
        .await;
    assert!(steer.get("code").is_none(), "{steer}");
    // About twice a second the runner decides again how a waiting send goes out: the
    // steer goes in while the call is still held.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    let released = std::time::Instant::now();
    gate.add_permits(1);
    let native = native_of(&rig, &binding);
    let rows = |rig: &Rig| -> Vec<Value> {
        server_api(
            rig,
            "GET",
            &format!("/api/session/{native}/message?limit=50&order=asc"),
            None,
        )["data"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|row| {
                json!({"id": row["id"], "type": row["type"], "created": row["time"]["created"],
                    "completed": row["time"]["completed"], "finish": row["finish"],
                    "outcome": row["outcome"], "error": row["error"], "retry": row["retry"]})
            })
            .collect()
    };
    // The run's end is waited on here rather than by `settle`, so a run left open prints
    // what OpenCode wrote and what the runner stored before the test fails.
    let status = loop {
        let status = rig
            .call(&binding, "run.status", json!({"run_id": run_id}))
            .await;
        if !matches!(status["state"].as_str(), Some("active" | "paused")) {
            break status;
        }
        if released.elapsed() > std::time::Duration::from_secs(60) {
            let stored = rig.call(&binding, "session.read", json!({})).await;
            panic!(
                "the steered run never ended: {status}\nserver rows: {:#?}\nstored: {stored}",
                rows(&rig)
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    let ended_after = released.elapsed();
    let kinds = rows(&rig);
    eprintln!("steered failed turn: run {status} after {ended_after:?}\nserver rows: {kinds:#?}");
    let failed_idle = kinds
        .iter()
        .find(|row| row["type"] == "idle" && row["outcome"] == "failed")
        .unwrap_or_else(|| panic!("OpenCode wrote no failed idle row: {kinds:#?}"));
    assert_eq!(status["state"], "error", "{status}");
    assert!(
        status["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("PROBE_PROVIDER_REFUSED")),
        "{status}"
    );
    assert_eq!(
        status["error"]["message"], failed_idle["error"]["message"],
        "{status}"
    );
    assert!(
        ended_after < std::time::Duration::from_secs(30),
        "the failed run took {ended_after:?} to end"
    );
    // The steer joined this run's turn, once.
    let receipt = rig
        .call(&binding, "session.send_status", json!({"send_id": "steer"}))
        .await;
    assert_eq!(receipt["run_id"], run_id, "{receipt}");
    assert!(receipt["delivered"].is_object(), "{receipt}");
    let stored = rig.call(&binding, "session.read", json!({})).await;
    assert_eq!(
        stored
            .to_string()
            .matches("FAIL_TURN after the steer.")
            .count(),
        1,
        "{stored}"
    );
    rig.running.shutdown().await;
}

/// The same failure in a turn a person started on a head, by a prompt typed in an attached
/// terminal: the run the head gives that turn has no send behind it, and it still ends
/// `error` with OpenCode's message within seconds, not at the idle backstop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_persons_turn_opencode_failed_ends_its_run_with_the_error() {
    let repo = std::path::PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ));
    let hosts = crate::opencode2::Hosts {
        plugins: vec![repo.join("tests/fixtures/trailing-history-opencode2")],
        ..Default::default()
    };
    let rig = Rig::start_hosting("real-opencode2-failed-person-turn", None, hosts).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    // Started as a head, which keeps the session id its owner chose, so OpenCode's API
    // finds it under that id: only a head's rows can start a person's run.
    let id = "ses_failed_person_turn";
    let binding = rig.binding(id);
    let head_plan = plan(&["aft", "prefrontal-core"]);
    let started = rig
        .call(
            &binding,
            "harness.host_start",
            json!({"send_id": "start", "plan": head_plan, "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        &binding,
        "session.adopt",
        json!({"send_id": "adopt", "plan": head_plan}),
    )
    .await;
    // As a terminal does: the person's prompt goes in through OpenCode's own route.
    let posted = std::time::Instant::now();
    server_api(
        &rig,
        "POST",
        &format!("/api/session/{id}/prompt"),
        Some(&json!({"id": crate::opencode2::message_id(),
            "text": "TOOL_TURN then REFUSE_AFTER_TOOL, typed by the person.",
            "delivery": "queue"})),
    );
    let deadline = posted + std::time::Duration::from_secs(60);
    let head = loop {
        let head = rig.call(&binding, "session.head", json!({})).await;
        let state = &head["last_run_state"]["state"];
        if state.is_string() && state != "active" && state != "pending" {
            break head;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the person's run never ended: {head}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    let ended_after = posted.elapsed();
    eprintln!(
        "failed person turn: {} / {} after {ended_after:?}",
        head["last_run_state"], head["last_run_error"]
    );
    assert_eq!(head["last_run_state"]["state"], "error", "{head}");
    assert_eq!(head["last_run_error"]["class"], "permanent", "{head}");
    // The head names only the error's class; the run carries OpenCode's message.
    let status = rig
        .call(
            &binding,
            "run.status",
            json!({"run_id": head["last_run_state"]["run_id"]}),
        )
        .await;
    assert_eq!(status["state"], "error", "{status}");
    assert!(
        status["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("the history ends on an assistant turn")),
        "{status}"
    );
    // The tool call ran before the refused step: the turn failed after a model step.
    assert!(
        rig.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(module, body)| module == "aft" && body["name"] == "bash"),
        "the person's turn never called its tool"
    );
    assert!(
        ended_after < std::time::Duration::from_secs(30),
        "the failed run took {ended_after:?} to end"
    );
    rig.running.shutdown().await;
}

/// The test process's CPU time, in microseconds: the module's work, since OpenCode and
/// the stand-in model run in their own processes.
fn process_cpu_us() -> u64 {
    crate::tests::process_cpu_us()
}

/// One call to the rig's OpenCode 2 server API, through the server's holder as the module
/// makes every call (a change carrying an op id of its own). A large body goes through a
/// file. A chat can still be busy with the marker of an applied view when its turn is over, so
/// a call that is refused for that is made again.
fn server_api(rig: &Rig, method: &str, path: &str, body: Option<&Value>) -> Value {
    let waits_until = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let answer = server_api_once(rig, method, path, body);
        if answer["_tag"] != "SessionBusyError" || std::time::Instant::now() > waits_until {
            return answer;
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
}

fn server_api_once(rig: &Rig, method: &str, path: &str, body: Option<&Value>) -> Value {
    let Some(crate::opencode2::Reach::Held(endpoint)) =
        crate::opencode2::server_endpoint(&rig.root.join("opencode2-server").to_string_lossy())
    else {
        panic!("the server isn't reached through its holder");
    };
    let url = format!("{}{path}", endpoint.base_url.trim_end_matches('/'));
    let authorization = format!("authorization: Bearer {}", endpoint.token);
    let generation = format!("x-thalamus-generation: {}", endpoint.generation.unwrap());
    let op = format!("x-thalamus-op: test-{}", uuid::Uuid::new_v4());
    let mut command = std::process::Command::new("curl");
    command.args([
        "-sS",
        "-X",
        method,
        "-H",
        &authorization,
        "-H",
        &generation,
        "-H",
        &op,
        "-H",
        "content-type: application/json",
    ]);
    let mut sent = 0;
    if let Some(body) = body {
        let file = rig.root.join("api-body.json");
        let bytes = serde_json::to_vec(body).unwrap();
        sent = bytes.len();
        std::fs::write(&file, bytes).unwrap();
        command
            .arg("--data-binary")
            .arg(format!("@{}", file.display()));
    }
    let output = command
        .args(["-w", "\n%{http_code}"])
        .arg(&url)
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stdout).into_owned();
    let (body, status) = text.rsplit_once('\n').unwrap_or((text.as_str(), ""));
    // A route that answers with no content (`204`) answers `null`.
    if body.trim().is_empty() && status.starts_with('2') {
        return Value::Null;
    }
    serde_json::from_str(body).unwrap_or_else(|_| {
        // The server's own log says why it failed.
        let logs = std::process::Command::new("sh")
            .arg("-c")
            .arg(format!(
                "find {} -name '*.log' -exec tail -n 40 {{}} + 2>/dev/null | grep -iE 'error|fail|exception|limit' | tail -n 20",
                rig.root.display(),
            ))
            .output()
            .map(|output| String::from_utf8_lossy(&output.stdout).into_owned())
            .unwrap_or_default();
        panic!(
            "{method} {path} with {sent} bytes: status {status}, {} {}\nserver log:\n{logs}",
            &body[..body.len().min(500)],
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

/// Replace every string equal to `from` inside `value` with `to`.
fn replace_strings(value: &mut Value, from: &str, to: &str) {
    match value {
        Value::String(text) if text == from => *text = to.to_owned(),
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| replace_strings(item, from, to)),
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|field| replace_strings(field, from, to)),
        _ => {}
    }
}

/// The messages the provider's view keeps after its cut, in the cost measurements: every
/// size renders the same window, so only the history before the cut differs.
const COST_KEPT: usize = 500;
/// How many turns go between two of the provider's views in the cost measurements, each
/// cutting back to the newest `COST_KEPT` messages, as a provider folding a growing
/// session does.
const COST_EVERY: usize = 50;

/// The prompt and reply one real turn stores: what a cost measurement's long history is
/// copied from. The seed session is started as a head, which keeps the session id its
/// owner chose, so the server's API finds it under that id.
async fn cost_shapes(rig: &Rig) -> (Value, Value) {
    let seed = rig.binding("ses_costseed");
    let seed_plan = plan(&["prefrontal-core"]);
    let started = rig
        .call(
            &seed,
            "harness.host_start",
            json!({"send_id": "seed-start", "plan": seed_plan, "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        &seed,
        "session.adopt",
        json!({"send_id": "seed-adopt", "plan": seed_plan}),
    )
    .await;
    let status = rig
        .turn(
            &seed,
            json!({"prompt": "SEED_PROMPT_TEXT", "send_id": "seed"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let stored = server_api(
        rig,
        "GET",
        "/api/session/ses_costseed/message?order=asc",
        None,
    );
    let stored = stored["data"]
        .as_array()
        .unwrap_or_else(|| panic!("{stored}"));
    let prompt = stored.iter().find(|m| m["type"] == "user").unwrap().clone();
    let reply = stored
        .iter()
        .find(|m| m["type"] == "assistant")
        .unwrap()
        .clone();
    (prompt, reply)
}

/// Lay down `size` messages of history for session `id` on the rig's server. The server
/// must restart afterwards to read the copied rows.
fn seed_cost_history(rig: &Rig, id: &str, prompt: &Value, reply: &Value, size: usize) {
    let folder = rig.root.join(format!("project-{id}"));
    // The history: a short imported head, then the rest as synthetic messages, which
    // OpenCode stores in order without a model call. OpenCode's import route alone
    // can't take a long history: decoding 150,000 messages in one body overflows its
    // stack.
    let mut info = server_api(
        rig,
        "POST",
        "/api/session",
        Some(&json!({"location": {"directory": folder}})),
    )["data"]
        .clone();
    info["id"] = json!(id);
    let start_ms = 1_780_000_000_000u64;
    // Message ids are unique across the server, so each seeded session's carry a tag
    // from its own id, keeping OpenCode's 14-character suffix.
    let tag = &id[id.len() - 4..];
    let head = 2usize.min(size);
    let mut messages = Vec::with_capacity(head);
    for n in 0..head {
        let mut message = if n % 2 == 0 {
            prompt.clone()
        } else {
            reply.clone()
        };
        // The seed prompt's delivery belongs to the seed session, not to the copies.
        if let Some(fields) = message.as_object_mut() {
            fields.remove("metadata");
        }
        replace_strings(&mut message, "ses_costseed", id);
        message["id"] = json!(format!(
            "msg_{:012x}{tag}BENCHxxxxx",
            (start_ms + n as u64) * 0x1000
        ));
        message["time"]["created"] = json!(start_ms + n as u64);
        if n % 2 == 0 {
            replace_strings(&mut message, "SEED_PROMPT_TEXT", &format!("prompt {n}"));
        } else {
            message["time"]["completed"] = json!(start_ms + n as u64);
        }
        messages.push(message);
    }
    let imported = server_api(
        rig,
        "POST",
        "/api/experimental/session/import",
        Some(&json!({"info": info, "messages": messages})),
    );
    assert_eq!(imported["data"]["id"], json!(id), "{imported}");
    // The rest of the history is copied in OpenCode's own store, as further prompt and
    // reply pairs after the imported pair: neither OpenCode's import route (decoding
    // 150,000 messages in one body overflows its stack) nor posted messages (they
    // wait in the session's inbox for a turn) can lay down a long history. Then the
    // server restarts, so it reads the copied history from its store. This writes
    // only this test's private server, before the runner holds the session.
    let database = rig.root.join("opencode2-server/data/opencode/opencode.db");
    assert!(
        database.exists(),
        "no OpenCode 2 store at {}",
        database.display()
    );
    {
        let mut db = rusqlite::Connection::open(&database).unwrap();
        db.busy_timeout(std::time::Duration::from_secs(30)).unwrap();
        let tx = db.transaction().unwrap();
        let rows: Vec<(String, String, i64, i64, String)> = tx
            .prepare("SELECT id, type, seq, time_created, data FROM session_message WHERE session_id=?1 ORDER BY seq")
            .unwrap()
            .query_map([&id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(rows.len(), head, "the imported pair: {rows:?}");
        let parts: Vec<(i64, String, Option<String>, String)> = tx
            .prepare("SELECT ordinal, type, call_id, data FROM session_part WHERE session_id=?1 AND message_id=?2 ORDER BY ordinal")
            .unwrap()
            .query_map([id, rows[1].0.as_str()], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        let mut seq = rows.iter().map(|row| row.2).max().unwrap();
        let mut at = rows.iter().map(|row| row.3).max().unwrap();
        for n in head..size {
            let (_, kind, _, _, data) = &rows[n % 2];
            seq += 1;
            at += 1;
            let mid = format!("msg_{:012x}{tag}SD{:08}", (at as u64) * 0x1000, n);
            tx.execute(
                "INSERT INTO session_message(id, session_id, type, seq, time_created, time_updated, data) VALUES(?1,?2,?3,?4,?5,?5,?6)",
                rusqlite::params![mid, id, kind, seq, at, data],
            )
            .unwrap();
            if n % 2 == 1 {
                for (ordinal, kind, call, data) in &parts {
                    tx.execute(
                        "INSERT INTO session_part(message_id, session_id, ordinal, type, call_id, time_created, time_updated, data) VALUES(?1,?2,?3,?4,?5,?6,?6,?7)",
                        rusqlite::params![mid, id, ordinal, kind, call, at, data],
                    )
                    .unwrap();
                }
            }
        }
        tx.execute(
            "INSERT INTO event_sequence(aggregate_id, seq) VALUES(?1, ?2) ON CONFLICT(aggregate_id) DO UPDATE SET seq=max(seq, excluded.seq)",
            rusqlite::params![id, seq],
        )
        .unwrap();
        tx.commit().unwrap();
    }
}

/// An OpenCode 2 head under a compaction provider, in a cost measurement: its binding, the
/// provider's route, how many messages it holds, the version of the provider's newest view
/// and how many turns it has taken.
struct CostHead {
    binding: super::Binding,
    provider: super::Binding,
    total: usize,
    version: u64,
    turns: usize,
}

impl CostHead {
    /// Start and adopt a head on seeded session `id` with a compaction plan, and wait until
    /// the runner holds its newest message. Also returns the module's CPU for that intake.
    async fn start(rig: &Rig, id: &str, size: usize) -> (Self, u64) {
        Self::start_on(rig, id, size, model()).await
    }

    /// [`Self::start`], with the head running on `model`.
    async fn start_on(rig: &Rig, id: &str, size: usize, model: Value) -> (Self, u64) {
        Self::start_planned(rig, id, size, model, plan(&["prefrontal-core"])).await
    }

    /// [`Self::start_on`], with the head on `managed` and the provider's compaction item.
    async fn start_planned(
        rig: &Rig,
        id: &str,
        size: usize,
        model: Value,
        mut managed: Value,
    ) -> (Self, u64) {
        let binding = rig.binding(id);
        managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
        let started = rig
            .call(
                &binding,
                "harness.host_start",
                json!({"send_id": "start", "plan": managed, "model": model}),
            )
            .await;
        assert_eq!(started["started"], true, "{started}");
        rig.call(
            &binding,
            "session.adopt",
            json!({"send_id": "adopt", "plan": managed}),
        )
        .await;
        let mut provider = binding.clone();
        provider.role_versions = Some(std::collections::BTreeMap::from([(
            "compaction-runner".to_owned(),
            "v1".to_owned(),
        )]));
        provider.principal = Some(subc_protocol::Principal::Reserved {
            module_id: "magic-context".into(),
        });
        // The runner takes the history in as the server reports it: wait until it holds
        // the newest message, timing the whole intake.
        let cpu = process_cpu_us();
        let deadline =
            std::time::Instant::now() + std::time::Duration::from_secs(900.max(size as u64 / 20));
        loop {
            let read = rig
                .call(
                    &binding,
                    "session.read",
                    json!({"from_ordinal": size, "limit": 1}),
                )
                .await;
            if read["messages"][0]["ordinal"] == json!(size) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "history not taken in: {read}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
        let head = Self {
            binding,
            provider,
            total: size,
            version: 0,
            turns: 0,
        };
        (head, process_cpu_us() - cpu)
    }

    /// Hand over the provider's next view, a summary at the start and a cut that keeps
    /// the newest `COST_KEPT` messages. Every turn adds a prompt and a reply, so the cut
    /// always falls on a reply. Returns the module's CPU for `session.apply_view`.
    async fn hand_over(&mut self, rig: &Rig) -> u64 {
        self.hand_over_keeping(rig, COST_KEPT).await
    }

    /// [`Self::hand_over`], with a cut that keeps the newest `kept` messages.
    async fn hand_over_keeping(&mut self, rig: &Rig, kept: usize) -> u64 {
        use cortexkit_role_compaction::read::Role;
        use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
        self.version += 1;
        let read = rig
            .call(
                &self.binding,
                "session.read",
                json!({"from_ordinal": self.total - kept, "limit": 1}),
            )
            .await;
        let through = read["messages"][0]["mid"]
            .as_str()
            .unwrap_or_else(|| panic!("{read}"))
            .to_owned();
        let view = View::seal(
            self.version,
            vec![
                Edit::new(
                    1,
                    EditOp::Insert {
                        at: InsertAt::Start,
                        message: InsertedMessage::new("head", Role::User, vec!["summary".into()]),
                    },
                ),
                Edit::new(self.version, EditOp::Cut { through }),
            ],
        );
        let body = json!({"method": "session.apply_view", "params": {"view": view}}).to_string();
        let cpu = process_cpu_us();
        let answer: Value = serde_json::from_str(
            &rig.runner
                .dispatch(&self.provider, body.as_bytes())
                .await
                .unwrap_or_else(|refusal| panic!("apply_view refused: {refusal:?}")),
        )
        .unwrap();
        assert_eq!(answer["answer"], "accepted", "{answer}");
        process_cpu_us() - cpu
    }

    /// One whole turn as the runner serves it: the send, the plugin's step (compaction
    /// included), the intake of the stored prompt and reply, the provider's notice and the
    /// run's end. Returns the module's CPU and the wall time. A long session's first turn,
    /// before any OpenCode compaction marker, has OpenCode load and hand the plugin the
    /// whole history, so it may take minutes; once the view's cut gets its marker, later
    /// turns load from there.
    async fn turn(&mut self, rig: &Rig) -> (u64, u64) {
        let n = self.turns;
        self.turns += 1;
        let cpu = process_cpu_us();
        let started = std::time::Instant::now();
        let status = rig
            .turn_within(
                &self.binding,
                json!({"prompt": format!("turn {n}"), "send_id": format!("t{n}")}),
                if n == 0 { 900 } else { 120 },
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        self.total += 2;
        (process_cpu_us() - cpu, started.elapsed().as_micros() as u64)
    }
}

/// The module's (this process's) resident memory now, and its peak so far, as the system
/// reports them; empty where it doesn't. OpenCode runs in its own process.
fn module_memory() -> String {
    std::fs::read_to_string("/proc/self/status")
        .map(|status| {
            status
                .lines()
                .filter(|line| line.starts_with("VmRSS") || line.starts_with("VmHWM"))
                .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
                .collect::<Vec<_>>()
                .join(", ")
        })
        .unwrap_or_default()
}

/// The 50th and 95th percentiles of `values`.
fn median_p95(values: &[u64]) -> (u64, u64) {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let at = |q: f64| sorted[((sorted.len() as f64 - 1.0) * q).round() as usize];
    (at(0.5), at(0.95))
}

/// The module's process CPU per turn of an OpenCode 2 head under a compaction provider,
/// at 1,000 and 150,000 messages. The history is laid down as copies of one real turn's
/// prompt and reply ([`seed_cost_history`]); the head is started on it and adopted with a
/// compaction plan, and the provider's views keep its newest `COST_KEPT` messages.
/// `THALAMUS_COST_TURNS` turns per size (200 by default) after 3 warm-up turns; the first
/// turn and each view handover are reported apart. Prints the median, the 95th
/// percentile and every turn's CPU.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement: OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN, release mode, --nocapture"]
async fn opencode2_turn_cost_at_1k_and_150k_messages() {
    const WARM_UP: usize = 3;
    let turns: usize = std::env::var("THALAMUS_COST_TURNS")
        .ok()
        .and_then(|turns| turns.parse().ok())
        .unwrap_or(200);
    // `THALAMUS_COST_SIZES` (comma-separated) measures only those sizes.
    let sizes: Vec<usize> = std::env::var("THALAMUS_COST_SIZES")
        .map(|sizes| {
            sizes
                .split(',')
                .map(|size| size.trim().parse().unwrap())
                .collect()
        })
        .unwrap_or_else(|_| vec![1_000, 150_000]);
    for size in sizes {
        let mc = Arc::new(super::test_providers::Mc::default());
        let rig = Rig::start_with(&format!("opencode2-cost-{size}"), Some(mc.clone())).await;
        let (prompt, reply) = cost_shapes(&rig).await;
        let id = format!("ses_costhead{size}");
        let seeding = std::time::Instant::now();
        seed_cost_history(&rig, &id, &prompt, &reply, size);
        let mut rig = rig;
        rig.restart().await;
        // A restart opens a new runner, which takes the scripted provider again.
        super::test_providers::attach_to_runner(&rig.runner, &rig.store, &mc);
        eprintln!(
            "opencode2 turn cost: messages={size} seeded in {:?}",
            seeding.elapsed()
        );
        let (mut head, first_read_cpu) = CostHead::start(&rig, &id, size).await;
        let first_handover = head.hand_over(&rig).await;
        let (first_turn, first_turn_wall) = head.turn(&rig).await;
        eprintln!("opencode2 turn cost: messages={size} first_turn_wall_us={first_turn_wall}");
        for _ in 0..WARM_UP {
            head.turn(&rig).await;
        }
        let mut cpus = Vec::with_capacity(turns);
        let mut walls = Vec::with_capacity(turns);
        let mut handovers = Vec::new();
        for n in 0..turns {
            if n > 0 && n % COST_EVERY == 0 {
                handovers.push(head.hand_over(&rig).await);
            }
            let (cpu, wall) = head.turn(&rig).await;
            cpus.push(cpu);
            walls.push(wall);
        }
        let request = rig.captures().last().cloned().unwrap();
        let sent = request["body"]["messages"].as_array().map_or(0, Vec::len);
        let mut sorted = cpus.clone();
        sorted.sort_unstable();
        let (median, p95) = median_p95(&cpus);
        eprintln!("opencode2 turn cost: messages={size} first_read_cpu_us={first_read_cpu} first_view_handover_cpu_us={first_handover} first_turn_cpu_us={first_turn} last_request_messages={sent}");
        eprintln!("opencode2 turn cost: messages={size} later_view_handovers_cpu_us={handovers:?}");
        // The module's (this process's) peak resident memory so far, where the system
        // reports it; OpenCode runs in its own process.
        let peak = std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| {
                status
                    .lines()
                    .find(|line| line.starts_with("VmHWM"))
                    .map(str::to_owned)
            })
            .unwrap_or_default();
        eprintln!("opencode2 turn cost: messages={size} peak_memory {peak}");
        eprintln!("opencode2 turn cost: messages={size} turns={turns} cpu_us median={median} p95={p95} min={} max={}",
            sorted[0], sorted[sorted.len() - 1]);
        eprintln!("opencode2 turn cost: messages={size} raw_cpu_us={cpus:?}");
        eprintln!("opencode2 turn cost: messages={size} raw_wall_us={walls:?}");
        rig.running.shutdown().await;
    }
}

/// The ids of session `id`'s messages in the rig's OpenCode 2 store, in the order the
/// server keeps them: the history a runner that took it all in holds, entry for entry.
fn server_message_ids(rig: &Rig, id: &str) -> Vec<String> {
    let database = rig.root.join("opencode2-server/data/opencode/opencode.db");
    let db = rusqlite::Connection::open_with_flags(
        &database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap();
    db.busy_timeout(std::time::Duration::from_secs(30)).unwrap();
    let mut query = db
        .prepare("SELECT id FROM session_message WHERE session_id=?1 ORDER BY seq")
        .unwrap();
    let ids = query
        .query_map([id], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<String>>>()
        .unwrap();
    ids
}

/// Run `call`, checking every 100 ms meanwhile whether `whole` holds, and note in
/// `whole_at` how long after `since` it first did.
async fn sampling<T>(
    call: impl std::future::Future<Output = T>,
    whole: impl Fn() -> bool,
    since: std::time::Instant,
    whole_at: &mut Option<std::time::Duration>,
) -> T {
    tokio::pin!(call);
    loop {
        tokio::select! {
            reply = &mut call => return reply,
            () = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
                if whole_at.is_none() && whole() {
                    *whole_at = Some(since.elapsed());
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_adoption_starts_a_dormant_server_and_reads_imported_history() {
    const SIZE: usize = 2_000;
    let mc = Arc::new(super::test_providers::Mc::default());
    let mut rig = Rig::start_with("opencode2-adopt-dormant-import", Some(mc.clone())).await;
    let (prompt, reply) = cost_shapes(&rig).await;
    let id = "ses_adoptdormant2000";
    seed_cost_history(&rig, id, &prompt, &reply, SIZE);
    let expected = server_message_ids(&rig, id);
    assert_eq!(expected.len(), SIZE);
    rig.restart().await;

    let binding = rig.binding(id);
    let reference = binding.session_ref().unwrap();
    let mut head_plan = plan(&["prefrontal-core"]);
    head_plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let driver = rig.running.driver();
    // The host-start call attaches the binding. Keep its scheduled pass from
    // reading the history before we have stopped the server.
    let pass = driver.hold_pass_for_test(id).await;
    let started = rig
        .call(
            &binding,
            "harness.host_start",
            json!({"send_id": "start", "plan": head_plan, "model": wide_model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    let host = rig.running.host();
    host.stop_until_requested_for_test().await;
    assert!(host.running_client().await.is_none());
    assert!(rig.runner.stored_mids(&reference).unwrap().is_empty());
    drop(pass);

    rig.call(
        &binding,
        "session.adopt",
        json!({"send_id": "adopt", "plan": head_plan}),
    )
    .await;
    tokio::time::timeout(std::time::Duration::from_secs(90), async {
        loop {
            let head = rig.call(&binding, "session.head", json!({})).await;
            // OpenCode closes the imported turn with a row of its own from 2.6 on.
            if head.get("history_intake").is_none()
                && rig.runner.stored_mids(&reference).unwrap().len() >= SIZE
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("adopt did not start the server and finish storing the imported history");
    let stored = rig.runner.stored_mids(&reference).unwrap();
    assert_eq!(stored[..SIZE], expected);
    assert_eq!(stored, server_message_ids(&rig, id));

    let setups_before = mc.calls_to("compaction.setup").len();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        rig.call(
            &binding,
            "session.send",
            json!({"send_id": "first", "prompt": "After importing."}),
        )
        .await;
        while mc.calls_to("compaction.setup").len() == setups_before {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("compaction Setup took more than two seconds after the first send");
    rig.running.shutdown().await;
}

/// A head moved in with a long history (as a move from OpenCode 1 leaves it): core starts
/// it with `harness.host_start` and adopts it at once. Adopt answers within a few seconds
/// while the runner is still taking the history in, instead of after the whole intake,
/// and the history then arrives whole and in the server's order, numbered from 1. The
/// calls core makes next answer within a few seconds too: `session.head`, which says the
/// intake is still running while it is, and a `session.send`, accepted at once, whose run
/// starts once the whole history is in, so its prompt is stored after it, and completes.
/// Each size prints how long host start, adopt, the head, the send and the whole intake
/// took, and how much of the history the runner held when adopt answered.
/// `THALAMUS_ADOPT_SIZES` (comma-separated) picks the sizes, 1,000 and 60,000 messages by
/// default.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_adopt_answers_while_a_long_history_is_taken_in() {
    // Core waits 120 s for a head call; a few seconds leaves it a wide margin.
    const ADOPT_BOUND: std::time::Duration = std::time::Duration::from_secs(5);
    let sizes: Vec<usize> = std::env::var("THALAMUS_ADOPT_SIZES")
        .map(|sizes| {
            sizes
                .split(',')
                .map(|size| size.trim().parse().unwrap())
                .collect()
        })
        .unwrap_or_else(|_| vec![1_000, 60_000]);
    for size in sizes {
        let rig = Rig::start(&format!("opencode2-adopt-{size}")).await;
        let (prompt, reply) = cost_shapes(&rig).await;
        let id = format!("ses_adopthead{size}");
        seed_cost_history(&rig, &id, &prompt, &reply, size);
        let mut rig = rig;
        rig.restart().await;
        let binding = rig.binding(&id);
        let reference = binding.session_ref().unwrap();
        let head_plan = plan(&["prefrontal-core"]);
        let started_at = std::time::Instant::now();
        let started = rig
            .call(
                &binding,
                "harness.host_start",
                json!({"send_id": "start", "plan": head_plan, "model": model()}),
            )
            .await;
        let host_start = started_at.elapsed();
        assert_eq!(started["started"], true, "{started}");
        // How much of the history the runner holds, read from the store, not through
        // `session.read`: an operation first brings the host's changes in, so a read would
        // wait for the intake it measures.
        let holding = || rig.runner.stored_mids(&reference).unwrap();
        // The model requests made before adopt: laying down the seed, not this head's.
        let model_calls_before = rig.captures().len();
        let adopt_at = std::time::Instant::now();
        // When the runner first held the whole history, sampled while the calls run too.
        let mut whole_at = None;
        let adopted = sampling(
            rig.call(
                &binding,
                "session.adopt",
                json!({"send_id": "adopt", "plan": head_plan}),
            ),
            || holding().len() >= size,
            adopt_at,
            &mut whole_at,
        )
        .await;
        let adopt = adopt_at.elapsed();
        let held_at_adopt = holding().len();
        // The calls core makes after adopt answer while the intake still runs: the head,
        // which says so, and a send, accepted at once.
        let head_at = std::time::Instant::now();
        let head = sampling(
            rig.call(&binding, "session.head", json!({})),
            || holding().len() >= size,
            adopt_at,
            &mut whole_at,
        )
        .await;
        let head_wait = head_at.elapsed();
        let held_at_head = holding().len();
        let head_intake =
            serde_json::from_value::<cortexkit_role_llm_runner::read::HeadMeta>(head.clone())
                .unwrap_or_else(|error| panic!("not a head ({error}): {head}"))
                .history_intake;
        let send_at = std::time::Instant::now();
        let sent = sampling(
            rig.call(
                &binding,
                "session.send",
                json!({"send_id": "after-move", "prompt": "After the move."}),
            ),
            || holding().len() >= size,
            adopt_at,
            &mut whole_at,
        )
        .await;
        let send_wait = send_at.elapsed();
        let held_at_send = holding().len();
        let model_calls_at_send = rig.captures().len();
        eprintln!(
            "opencode2 adopt: messages={size} adopt_ms={} held_at_adopt={held_at_adopt} head_ms={} held_at_head={held_at_head} send_ms={} held_at_send={held_at_send}; the intake goes on",
            adopt.as_millis(),
            head_wait.as_millis(),
            send_wait.as_millis()
        );
        let deadline = adopt_at + std::time::Duration::from_secs(1_800);
        let held = loop {
            let held = holding();
            if held.len() >= size {
                break held;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "history not taken in: {} of {size}",
                held.len()
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        };
        let intake = whole_at.unwrap_or_else(|| adopt_at.elapsed());
        // The send's run starts once the intake has ended, and completes.
        let run_id = loop {
            let status = rig
                .call(&binding, "send.status", json!({"send_id": "after-move"}))
                .await;
            if !status["run_id"].is_null() {
                break status["run_id"].clone();
            }
            assert_eq!(status["state"], "pending", "{status}");
            assert!(
                std::time::Instant::now() < deadline,
                "the send's run never started: {status}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        };
        let run = settle(&rig.runner, &binding, &run_id, 300).await;
        let turn = adopt_at.elapsed();
        eprintln!(
            "opencode2 adopt: messages={size} host_start_ms={} adopt_ms={} held_at_adopt={held_at_adopt} adopt_last_ordinal={} head_ms={head_ms} head_intake={} head_last_ordinal={} send_ms={send_ms} send_state={} intake_ms={} turn_done_ms={}",
            host_start.as_millis(),
            adopt.as_millis(),
            adopted.get("last_ordinal").unwrap_or(&Value::Null),
            head_intake.as_deref().unwrap_or("absent"),
            head.get("last_ordinal").unwrap_or(&Value::Null),
            sent["state"],
            intake.as_millis(),
            turn.as_millis(),
            head_ms = head_wait.as_millis(),
            send_ms = send_wait.as_millis(),
        );
        assert_eq!(run["state"], "completed", "{run}");
        assert_eq!(
            adopted["applied_plan_digest"], started["applied_plan_digest"],
            "{adopted}"
        );
        assert!(
            host_start < ADOPT_BOUND,
            "host start took {host_start:?} at {size} messages"
        );
        assert!(
            adopt < ADOPT_BOUND,
            "adopt took {adopt:?} at {size} messages"
        );
        assert!(
            head_wait < ADOPT_BOUND,
            "the head after adopt took {head_wait:?} at {size} messages"
        );
        assert!(
            send_wait < ADOPT_BOUND,
            "the send after adopt took {send_wait:?} at {size} messages"
        );
        // Adopt names the newest entry committed when it answered, never one beyond.
        let named = adopted["last_ordinal"].as_u64().unwrap_or(0) as usize;
        assert!(
            named <= held_at_adopt,
            "{adopted} with {held_at_adopt} held"
        );
        // A head that says the intake runs names part of the history; one that doesn't
        // names all of it.
        let head_names = head["last_ordinal"].as_u64().unwrap_or(0) as usize;
        if head_intake.is_some() {
            assert_eq!(head_intake.as_deref(), Some("running"), "{head}");
            assert!(
                head_names <= held_at_head,
                "{head} with {held_at_head} held"
            );
        } else {
            assert!(
                head_names >= size,
                "the head named part of the history: {head}"
            );
        }
        if size >= 10_000 {
            assert!(
                held_at_adopt < size,
                "the whole history was in when adopt answered: the intake didn't outlast it"
            );
            assert!(
                head_intake.is_some(),
                "the head after adopt doesn't say the intake runs: {head}"
            );
            assert!(
                held_at_send < size,
                "the intake ended before the send answered"
            );
            // Accepted, its run waiting for the intake's end: no model call yet.
            assert_eq!(sent["state"], "pending", "{sent}");
            assert_eq!(
                model_calls_at_send, model_calls_before,
                "the model was called during the intake"
            );
        }
        // The history arrives whole, in the server's order, numbered from 1: what a
        // runner that held adopt until the end of the intake stores. Host start adds
        // rows of its own after it, which the server lists and the runner stores only
        // when they are model messages.
        let listed = server_message_ids(&rig, &id);
        let first_difference = held.iter().zip(&listed).position(|(a, b)| a != b);
        assert!(
            held[..size] == listed[..size],
            "the runner holds {} entries, the server lists {}; first difference at {first_difference:?}",
            held.len(),
            listed.len(),
        );
        let mut rest = listed[size..].iter();
        assert!(
            held[size..]
                .iter()
                .all(|mid| rest.any(|listed| listed == mid)),
            "the runner's newest entries {:?} are not the server's {:?}, in order",
            &held[size..],
            &listed[size..]
        );
        let newest = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": size, "limit": 2}),
            )
            .await;
        let rows = newest["messages"].as_array().unwrap();
        assert_eq!(rows[0]["ordinal"], json!(size), "{newest}");
        assert_eq!(rows[0]["mid"], json!(held[size - 1]), "{newest}");
        // The send's prompt is stored after the whole history.
        let after = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": size + 1, "limit": 20}),
            )
            .await;
        let prompt = after["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["message"].to_string().contains("After the move."))
            .unwrap_or_else(|| panic!("the send's prompt isn't after the history: {after}"));
        assert!(prompt["ordinal"].as_u64() > Some(size as u64), "{prompt}");
        // A repeat replays the first answer; a new adoption names the whole transcript.
        let replay = rig
            .call(
                &binding,
                "session.adopt",
                json!({"send_id": "adopt", "plan": head_plan}),
            )
            .await;
        assert_eq!(replay, adopted);
        let again = rig
            .call(
                &binding,
                "session.adopt",
                json!({"send_id": "adopt-again", "plan": head_plan}),
            )
            .await;
        assert_eq!(again["last_ordinal"], json!(holding().len()), "{again}");
        rig.running.shutdown().await;
    }
}

/// Whether an OpenCode 2 turn costs more on a head that has already taken many turns. Two
/// heads hold the same 1,000-message history; one is first aged by `THALAMUS_COST_AGE`
/// turns (1,000 by default). Then turns alternate between the two, 200 each, with which
/// one goes first alternating too, so the host's load at any moment falls on both alike
/// and drops out of the comparison. Both get a fresh view every `COST_EVERY` rounds,
/// starting with the first, so their windows match throughout. Every turn, aging and
/// measured alike, goes through the runner's `session.send` and is followed through
/// `run.status` to its end, so the plugin's step, the provider's notice and the view
/// fetch all run as in production. Prints the module's memory before and after aging,
/// each head's median and 95th percentile, their ratio, and every turn's CPU in round
/// order (each round's aged and fresh turn at the same index).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement: OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN, release mode, --nocapture"]
async fn opencode2_turn_cost_by_turns_taken() {
    const SIZE: usize = 1_000;
    const ROUNDS: usize = 200;
    let age: usize = std::env::var("THALAMUS_COST_AGE")
        .ok()
        .and_then(|age| age.parse().ok())
        .unwrap_or(1_000);
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("opencode2-cost-turns", Some(mc.clone())).await;
    let (prompt, reply) = cost_shapes(&rig).await;
    for id in ["ses_costaged", "ses_costfresh"] {
        seed_cost_history(&rig, id, &prompt, &reply, SIZE);
    }
    let mut rig = rig;
    rig.restart().await;
    // A restart opens a new runner, which takes the scripted provider again.
    super::test_providers::attach_to_runner(&rig.runner, &rig.store, &mc);
    let (mut aged, _) = CostHead::start(&rig, "ses_costaged", SIZE).await;
    let (mut fresh, _) = CostHead::start(&rig, "ses_costfresh", SIZE).await;
    for head in [&mut aged, &mut fresh] {
        head.hand_over(&rig).await;
        head.turn(&rig).await;
    }
    // With `THALAMUS_COST_RECORDERS=off` the stand-in providers keep no log of the calls
    // they answer, so memory read during aging is the runner's own.
    if std::env::var("THALAMUS_COST_RECORDERS").as_deref() == Ok("off") {
        mc.unrecorded
            .store(true, std::sync::atomic::Ordering::Relaxed);
        rig.provider
            .unrecorded
            .store(true, std::sync::atomic::Ordering::Relaxed);
        eprintln!("opencode2 turns taken: stand-in providers keep no call log");
    }
    eprintln!(
        "opencode2 turns taken: before aging, module memory {}",
        module_memory()
    );
    for n in 0..age {
        if n > 0 && n % COST_EVERY == 0 {
            aged.hand_over(&rig).await;
        }
        aged.turn(&rig).await;
        if (n + 1) % 100 == 0 {
            eprintln!(
                "opencode2 turns taken: aging turn {}, module memory {}",
                n + 1,
                module_memory()
            );
        }
    }
    eprintln!(
        "opencode2 turns taken: aged by {age} turns, now {} taken; module memory {}",
        aged.turns,
        module_memory()
    );
    let (mut aged_cpus, mut fresh_cpus) = (Vec::new(), Vec::new());
    for n in 0..ROUNDS {
        if n % COST_EVERY == 0 {
            aged.hand_over(&rig).await;
            fresh.hand_over(&rig).await;
        }
        if n % 2 == 0 {
            aged_cpus.push(aged.turn(&rig).await.0);
            fresh_cpus.push(fresh.turn(&rig).await.0);
        } else {
            fresh_cpus.push(fresh.turn(&rig).await.0);
            aged_cpus.push(aged.turn(&rig).await.0);
        }
    }
    let (aged_median, aged_p95) = median_p95(&aged_cpus);
    let (fresh_median, fresh_p95) = median_p95(&fresh_cpus);
    eprintln!(
        "opencode2 turns taken: aged ({} turns) cpu_us median={aged_median} p95={aged_p95}",
        aged.turns
    );
    eprintln!(
        "opencode2 turns taken: fresh ({} turns) cpu_us median={fresh_median} p95={fresh_p95}",
        fresh.turns
    );
    eprintln!(
        "opencode2 turns taken: ratio aged/fresh median={:.3} p95={:.3}",
        aged_median as f64 / fresh_median as f64,
        aged_p95 as f64 / fresh_p95 as f64
    );
    eprintln!(
        "opencode2 turns taken: after measuring, module memory {}",
        module_memory()
    );
    eprintln!("opencode2 turns taken: aged raw_cpu_us={aged_cpus:?}");
    eprintln!("opencode2 turns taken: fresh raw_cpu_us={fresh_cpus:?}");
    rig.running.shutdown().await;
}

/// Where two transcripts differ, briefly: their lengths and the first message that differs.
fn first_difference(
    a: &[crate::runner::store::harness_content::Row],
    b: &[crate::runner::store::harness_content::Row],
) -> String {
    let at = a.iter().zip(b).position(|(a, b)| a != b);
    format!(
        "{} vs {} messages, first differing at {at:?}: {} vs {}",
        a.len(),
        b.len(),
        at.map_or(Value::Null, |at| Value::clone(&a[at])),
        at.map_or(Value::Null, |at| Value::clone(&b[at]))
    )
}

/// How many requests to the server reads of `native`'s window made so far.
fn window_requests(native: &str) -> usize {
    crate::opencode2::WINDOW_READS
        .lock()
        .unwrap()
        .get(native)
        .map_or(0, |reads| reads.0)
}

/// Check that the window of the session `reference` (OpenCode's `native`), as the host's
/// kept transcript answers it, is the window as the server lists it now, read afresh. The
/// server may still write after a turn ends (the marker a view's cut asks for), so the
/// listing is read until two reads a second apart agree; then the driver passes over the
/// session, as each model request's step starts with. Answers how many requests to the
/// server the kept window's read made.
async fn kept_window_is_listed(rig: &Rig, reference: &str, native: &str, label: &str) -> usize {
    let host = rig.running.host();
    let sessions = &rig.runner.compaction().unwrap().sessions;
    let cut = match sessions.window_base(reference).unwrap() {
        Some(base) => base.through,
        None => sessions
            .applied_cut(reference)
            .unwrap()
            .unwrap_or_else(|| panic!("{label}: the session has no cut")),
    };
    let listing = || host.server_messages_after(native, Some(&cut));
    let mut listed = listing().await.unwrap().expect("the cut is on the path");
    for _ in 0..30 {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let again = listing().await.unwrap().unwrap();
        if again == listed {
            break;
        }
        listed = again;
    }
    host.bring_in(native).await.unwrap();
    let before = window_requests(native);
    let kept = host
        .finished_messages_after(native, Some(&cut))
        .await
        .unwrap()
        .unwrap();
    let made = window_requests(native) - before;
    assert!(
        kept == listed,
        "{label}: {}",
        first_difference(&kept, &listed)
    );
    made
}

/// A session's window as the host keeps it is the window the server lists, read afresh,
/// through a long run of turns with new views, an undo, the driver's event stream
/// connecting again and the memory budget dropping the kept transcript. Once kept, a read
/// of the window asks the server nothing: the driver's passes keep it current. After the
/// stream connects again or the transcript is dropped, one read reads the window from the
/// server, and the reads after it ask nothing again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_kept_windows_are_the_windows_the_server_lists() {
    const SIZE: usize = 400;
    const KEPT: usize = 300;
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-kept-windows", Some(mc.clone())).await;
    let (prompt, reply) = cost_shapes(&rig).await;
    let id = "ses_keptwindows01";
    seed_cost_history(&rig, id, &prompt, &reply, SIZE);
    let mut rig = rig;
    rig.restart().await;
    super::test_providers::attach_to_runner(&rig.runner, &rig.store, &mc);
    let (mut head, _) = CostHead::start(&rig, id, SIZE).await;
    head.hand_over_keeping(&rig, KEPT).await;
    // The view applies at this turn's step, and the window is kept from then on.
    head.turn(&rig).await;
    let reference = head.binding.session_ref().unwrap();
    let native = native_of(&rig, &head.binding);
    kept_window_is_listed(&rig, &reference, &native, "the first view").await;
    // A message OpenCode rewrites is read again by id: the server serves it by id as it
    // lists it.
    let client = rig.running.host().running_client().await.unwrap();
    let listed = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message?order=desc&limit=40"),
        None,
    );
    for row in listed["data"].as_array().unwrap() {
        let mid = row["id"].as_str().unwrap();
        let by_id = client.message(&native, mid).await.unwrap();
        assert_eq!(by_id.as_ref(), Some(row), "message {mid} by id");
    }
    let mut quiet = Vec::new();
    for n in 0..9 {
        if n % 3 == 2 {
            head.hand_over_keeping(&rig, KEPT).await;
        }
        head.turn(&rig).await;
        quiet.push(kept_window_is_listed(&rig, &reference, &native, &format!("turn {n}")).await);
    }

    // A person undoes the last turn: the server removes its prompt and its reply.
    let before = rig.runner.session(&reference).unwrap().unwrap();
    let rows = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message?order=desc&limit=20"),
        None,
    );
    let undone = rows["data"]
        .as_array()
        .unwrap_or_else(|| panic!("{rows}"))
        .iter()
        .find(|row| row["type"] == "user")
        .and_then(|row| row["id"].as_str())
        .unwrap()
        .to_owned();
    server_api(
        &rig,
        "POST",
        &format!("/api/session/{native}/revert/stage"),
        Some(&json!({"messageID": undone})),
    );
    server_api(
        &rig,
        "POST",
        &format!("/api/session/{native}/revert/commit"),
        None,
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while rig
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .history_version
        == before.history_version
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the undo never reached the runner"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    quiet.push(kept_window_is_listed(&rig, &reference, &native, "after the undo").await);
    head.turn(&rig).await;
    quiet.push(kept_window_is_listed(&rig, &reference, &native, "the turn after the undo").await);

    // The driver's event stream connects again without reading what the session missed:
    // one read reads the window again.
    rig.running.host().events_connected(&[]).await;
    let reread = kept_window_is_listed(&rig, &reference, &native, "after reconnecting").await;
    assert!(
        reread > 0,
        "the window wasn't read again after the stream connected"
    );
    head.turn(&rig).await;
    quiet.push(
        kept_window_is_listed(&rig, &reference, &native, "the turn after reconnecting").await,
    );

    // The memory budget drops the kept transcript: one read reads the window again.
    rig.running.host().evict_transcript(&native).await;
    let reread = kept_window_is_listed(&rig, &reference, &native, "after the eviction").await;
    assert!(
        reread > 0,
        "the window wasn't read again after it was dropped"
    );
    head.turn(&rig).await;
    quiet.push(
        kept_window_is_listed(&rig, &reference, &native, "the turn after the eviction").await,
    );
    assert!(
        quiet.iter().all(|requests| *requests == 0),
        "reads of a kept window asked the server: {quiet:?}"
    );
    rig.running.shutdown().await;
}

/// A read of a session's messages after one the session no longer holds (an undo removed
/// it) learns that from the server at once, by asking for that message, instead of paging
/// through the whole session to find it isn't in it. A read after one it holds deeper than
/// a page still answers what the server lists.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_read_after_a_message_gone_from_a_long_session_stops_at_once() {
    const SIZE: usize = 1000;
    let rig = Rig::start("real-opencode2-gone-anchor").await;
    let (prompt, reply) = cost_shapes(&rig).await;
    let id = "ses_goneanchor01";
    seed_cost_history(&rig, id, &prompt, &reply, SIZE);
    let mut rig = rig;
    rig.restart().await;
    let host = rig.running.host();
    let before = window_requests(id);
    let read = host
        .finished_messages_after(id, Some("msg_000000000000goneBENCHxxxxx"))
        .await
        .unwrap();
    assert!(
        read.is_none(),
        "a read after a message the session doesn't hold"
    );
    let made = window_requests(id) - before;
    assert!(
        made <= 2,
        "{made} requests to learn a message is gone from a session of {SIZE}"
    );
    // An anchor deeper than a page is found by paging, as before.
    let whole = host.server_messages_after(id, None).await.unwrap().unwrap();
    let anchor = whole[whole.len() - 451]["id"].as_str().unwrap().to_owned();
    let kept = host
        .finished_messages_after(id, Some(&anchor))
        .await
        .unwrap()
        .expect("the anchor is in the session");
    let fresh = host
        .server_messages_after(id, Some(&anchor))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(kept.len(), 450);
    assert!(kept == fresh, "{}", first_difference(&kept, &fresh));
    rig.running.shutdown().await;
}

/// Rewrite stored assistant message `mid` of `session` behind the server's back, as
/// OpenCode does when it replaces a message's content: each of its text parts says `text`,
/// and the session's durable sequence moves on by one. With `listed`, the session's log
/// also lists the `session.message.content.updated` event at that sequence; OpenCode
/// 2.2.3 itself keeps a session's sequence but stores none of its events, so its log
/// lists nothing. Nothing goes out on the event stream, so while the driver's stream is
/// down this is a change the stream lost, as a dropped connection does.
fn rewrite_unannounced(rig: &Rig, session: &str, mid: &str, text: &str, listed: bool) {
    let mut db = server_store(rig);
    let tx = db.transaction().unwrap();
    let parts: Vec<(i64, String)> = tx
        .prepare("SELECT ordinal, data FROM session_part WHERE message_id=?1 ORDER BY ordinal")
        .unwrap()
        .query_map([mid], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let mut content = Vec::new();
    for (ordinal, data) in &parts {
        let mut part: Value = serde_json::from_str(data).unwrap();
        if part["type"] == "text" {
            part["text"] = json!(text);
            tx.execute(
                "UPDATE session_part SET data=?1 WHERE message_id=?2 AND ordinal=?3",
                rusqlite::params![part.to_string(), mid, ordinal],
            )
            .unwrap();
        }
        content.push(part);
    }
    // A message whose content has no rows of its own keeps it in the message's row.
    if parts.is_empty() {
        let data: String = tx
            .query_row(
                "SELECT data FROM session_message WHERE session_id=?1 AND id=?2",
                [session, mid],
                |row| row.get(0),
            )
            .unwrap();
        let mut data: Value = serde_json::from_str(&data).unwrap();
        for part in data["content"].as_array_mut().into_iter().flatten() {
            if part["type"] == "text" {
                part["text"] = json!(text);
            }
            content.push(part.clone());
        }
        tx.execute(
            "UPDATE session_message SET data=?1 WHERE session_id=?2 AND id=?3",
            rusqlite::params![data.to_string(), session, mid],
        )
        .unwrap();
    }
    assert!(
        content.iter().any(|part| part["type"] == "text"),
        "message {mid} has no text to rewrite: {content:?}"
    );
    let seq = next_sequence(&tx, session);
    if listed {
        list_event(
            &tx,
            session,
            seq,
            "session.message.content.updated",
            &json!({"sessionID": session, "messageID": mid, "content": content}),
        );
    }
    tx.commit().unwrap();
}

/// Move `session`'s durable sequence on by one in the server's store, as each of its
/// events does, and answer the new sequence.
fn next_sequence(tx: &rusqlite::Transaction, session: &str) -> i64 {
    let seq = tx
        .query_row(
            "SELECT seq FROM event_sequence WHERE aggregate_id=?1",
            [session],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
        + 1;
    tx.execute(
        "UPDATE event_sequence SET seq=?1 WHERE aggregate_id=?2",
        rusqlite::params![seq, session],
    )
    .unwrap();
    seq
}

/// List an event of `kind` (version 1) with `data` at sequence `seq` in `session`'s
/// durable log in the server's store, where its log route reads events from. The stored
/// type names the version after the type, as OpenCode 2.2.3 stores it.
fn list_event(tx: &rusqlite::Transaction, session: &str, seq: i64, kind: &str, data: &Value) {
    let created_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    tx.execute(
        "INSERT INTO event (id, aggregate_id, seq, created, type, data) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        rusqlite::params![
            format!("evt_unannounced{seq:011}"),
            session,
            seq,
            created_ms,
            format!("{kind}.1"),
            data.to_string()
        ],
    )
    .unwrap();
}

/// Take the driver's event stream down, make `change` while it is down, and let it
/// connect again; answers once the driver has dealt with what the stream missed.
async fn while_the_stream_is_down(rig: &Rig, change: impl FnOnce()) {
    let driver = rig.running.driver();
    let connections = driver.stream_connections();
    driver.keep_stream_down(true);
    // The driver leaves the stream as soon as it is told to; this is ample.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    change();
    driver.keep_stream_down(false);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while driver.stream_connections() == connections {
        assert!(
            std::time::Instant::now() < deadline,
            "the event stream never connected again"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// A session's kept transcript outlives the driver's event stream dropping when the
/// session's durable log accounts for everything the stream missed: nothing at all (what
/// OpenCode 2.2.3 says when nothing happened), or events it lists, whose rewritten
/// messages are then read again by id. The kept window stays the window the server
/// lists, read afresh, with no read of the window itself. A change the log doesn't list
/// (OpenCode 2.2.3 keeps a session's sequence, not its events) or a log that can't be
/// read through drops the kept transcript, and the window is read from the server again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.5 or later in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_kept_transcript_outlives_a_reconnect_its_log_accounts_for() {
    use super::test_providers::{transcript_changes, Mc};

    let mc = Arc::new(Mc::default());
    let rig = Rig::start_with("real-opencode2-reconnect-log", Some(mc.clone())).await;
    let binding = rig.binding("ses_reconnect_log");
    let mut managed = plan(&["prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    for (prompt, send) in [("First question.", "log-1"), ("Second question.", "log-2")] {
        let mut params = json!({"prompt": prompt, "send_id": send, "model": model()});
        if send == "log-1" {
            params["plan"] = managed.clone();
        }
        let status = rig.turn(&binding, params).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let native = native_of(&rig, &binding);
    let rows = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=50"),
        None,
    );
    let rows = rows["data"].as_array().unwrap().clone();
    let ids_of = |kind: &str| -> Vec<String> {
        rows.iter()
            .filter(|row| row["type"] == kind)
            .filter_map(|row| row["id"].as_str().map(str::to_owned))
            .collect()
    };
    let (first, replies) = (ids_of("user")[0].clone(), ids_of("assistant"));
    assert_eq!(replies.len(), 2, "{rows:?}");
    let host = rig.running.host();
    // The window from the first prompt on, as the host keeps it and as the server lists
    // it, and how many requests the kept read made.
    let window = || async {
        host.bring_in(&native).await.unwrap();
        let before = window_requests(&native);
        let kept = host
            .finished_messages_after(&native, Some(&first))
            .await
            .unwrap()
            .unwrap();
        let made = window_requests(&native) - before;
        let listed = host
            .server_messages_after(&native, Some(&first))
            .await
            .unwrap()
            .unwrap();
        assert!(kept == listed, "{}", first_difference(&kept, &listed));
        (kept, made)
    };
    let says = |kept: &[crate::runner::store::harness_content::Row], mid: &str, text: &str| {
        kept.iter()
            .find(|row| row["id"] == mid)
            .is_some_and(|row| row.to_string().contains(text))
    };
    window().await;
    assert!(
        !host.bring_in(&native).await.unwrap(),
        "a pass that found nothing new said it handed something over"
    );

    // Nothing happened while the stream was down.
    while_the_stream_is_down(&rig, || {}).await;
    let (_, made) = window().await;
    assert_eq!(
        made, 0,
        "the window was read again after a reconnect that missed nothing"
    );

    // A stored reply was rewritten meanwhile, and the log lists the event.
    while_the_stream_is_down(&rig, || {
        rewrite_unannounced(&rig, &native, &replies[0], "A rewritten answer.", true)
    })
    .await;
    let (kept, made) = window().await;
    assert_eq!(
        made, 0,
        "the window was read again after a reconnect its log accounts for"
    );
    assert!(says(&kept, &replies[0], "A rewritten answer."));
    let reference = binding.session_ref().unwrap();
    rig.runner.drain_compaction_notices(&reference).await;
    let read = rig.call(&binding, "session.read", json!({})).await;
    assert_eq!(
        transcript_changes(&mc),
        [json!({"event": "transcript_changed", "from_ordinal": 2})],
        "session.read after the rewrite: {read}"
    );
    assert_eq!(read["messages"][1]["mid"], replies[0]);
    assert_eq!(
        read["messages"][1]["message"]["content"][0]["text"],
        "A rewritten answer."
    );

    // Another was rewritten, and the log lists nothing, as OpenCode 2.2.3's does.
    while_the_stream_is_down(&rig, || {
        rewrite_unannounced(&rig, &native, &replies[1], "Rewritten unlisted.", false)
    })
    .await;
    let (kept, made) = window().await;
    assert!(
        made > 0,
        "a kept transcript outlived a change its log doesn't list"
    );
    assert!(says(&kept, &replies[1], "Rewritten unlisted."));

    // An event whose stored data isn't even JSON breaks the session's log from here on:
    // the server can't read it back.
    while_the_stream_is_down(&rig, || {
        let mut db = server_store(&rig);
        let tx = db.transaction().unwrap();
        let seq = next_sequence(&tx, &native);
        tx.execute(
            "INSERT INTO event (id, aggregate_id, seq, created, type, data) VALUES (?1, ?2, ?3, 0, ?4, ?5)",
            rusqlite::params![
                format!("evt_unreadable{seq:011}"),
                &native,
                seq,
                "session.message.content.updated.1",
                "{not json"
            ],
        )
        .unwrap();
        tx.commit().unwrap();
    })
    .await;
    let (_, made) = window().await;
    assert!(
        made > 0,
        "a kept transcript whose log couldn't be read outlived the reconnect"
    );
    rig.running.shutdown().await;
}

/// Append `extra` to every text part in `value`, so a copied message carries a coding
/// session's amount of text rather than a probe's few words.
fn lengthen_texts(value: &mut Value, extra: &str) {
    match value {
        Value::Object(fields) => {
            if fields.get("type").and_then(Value::as_str) == Some("text") {
                if let Some(Value::String(text)) = fields.get_mut("text") {
                    text.push_str(extra);
                }
            }
            fields
                .values_mut()
                .for_each(|field| lengthen_texts(field, extra));
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| lengthen_texts(item, extra)),
        _ => {}
    }
}

/// The fields of every `step answer` line the module logs, kept by [`StepAnswers`].
static STEP_ANSWERS: std::sync::Mutex<Vec<std::collections::BTreeMap<String, String>>> =
    std::sync::Mutex::new(Vec::new());

/// The fields of every `step render` and `step joined` line the module logs, which carry
/// what the plugin reported about each request's render, and of every `step exchange`
/// line, which says how the module spent the exchange around its answer, and `step asked`
/// lines, which say whether the request went out without asking the module. Kept by
/// [`StepAnswers`] with the line's message under `message`.
static STEP_RENDERS: std::sync::Mutex<Vec<std::collections::BTreeMap<String, String>>> =
    std::sync::Mutex::new(Vec::new());

/// A tracing subscriber that keeps the module's `step answer` fields in [`STEP_ANSWERS`]
/// and its render, asking and exchange reports in [`STEP_RENDERS`], whichever thread
/// serves the plugin's step. Other events are dropped.
struct StepAnswers;

impl tracing::Subscriber for StepAnswers {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "step_render"
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        struct Visit(std::collections::BTreeMap<String, String>);
        impl tracing::field::Visit for Visit {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name().into(), format!("{value:?}"));
            }
        }
        let mut fields = Visit(Default::default());
        event.record(&mut fields);
        match fields.0.get("message").map(String::as_str) {
            Some("step answer") => STEP_ANSWERS.lock().unwrap().push(fields.0),
            Some(
                "step render" | "step render parts" | "step joined" | "step exchange"
                | "step asked",
            ) => STEP_RENDERS.lock().unwrap().push(fields.0),
            _ => {}
        }
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

/// A head holding a thousand messages under a compaction view takes three turns, each
/// with one tool call. It is the long session among the plugin's step records
/// (`opencode2-plugin/thalamus/test/step-records`): the plugin's tests replay its
/// requests, and hold the ones that go out without asking the module to the hook's time
/// budget at this size. The messages are short, so the records stay small enough to
/// commit; the cost measurements below use long ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_thousand_message_head_takes_tool_turns() {
    const SIZE: usize = 1_020;
    const WINDOW: usize = 1_000;
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-thousand-messages", Some(mc.clone())).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "THOUSAND_TOOL_RESULT"}]}),
    );
    let (prompt, reply) = cost_shapes(&rig).await;
    let id = "ses_thousandmsgs0001";
    seed_cost_history(&rig, id, &prompt, &reply, SIZE);
    let mut rig = rig;
    rig.restart().await;
    super::test_providers::attach_to_runner(&rig.runner, &rig.store, &mc);
    let binding = rig.binding(id);
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let started = rig
        .call(
            &binding,
            "harness.host_start",
            json!({"send_id": "start", "plan": managed, "model": wide_model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        &binding,
        "session.adopt",
        json!({"send_id": "adopt", "plan": managed}),
    )
    .await;
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(300);
    loop {
        let read = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": SIZE, "limit": 1}),
            )
            .await;
        if read["messages"][0]["ordinal"] == json!(SIZE) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "history not taken in: {read}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    let mut head = CostHead {
        binding,
        provider,
        total: SIZE,
        version: 0,
        turns: 0,
    };
    head.hand_over_keeping(&rig, WINDOW).await;
    for n in 0..3 {
        let status = rig
            .turn_within(
                &head.binding,
                json!({"prompt": format!("TOOL_TURN EACH_TOOL thousand {n}"), "send_id": format!("thousand-{n}")}),
                if n == 0 { 300 } else { 120 },
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    // Two requests a turn, each carrying the whole window. (The stand-in model also
    // holds the one request that shaped the seeded history.)
    let requests: Vec<Vec<String>> = rig
        .captured_messages()
        .into_iter()
        .filter(|messages| {
            messages
                .iter()
                .any(|message| message.contains("thousand 0"))
        })
        .collect();
    assert_eq!(requests.len(), 6, "{}", requests.len());
    for (n, messages) in requests.iter().enumerate() {
        assert!(
            messages.len() >= WINDOW,
            "request {} carried {} messages",
            n + 1,
            messages.len()
        );
    }
    assert!(
        requests[5]
            .iter()
            .any(|message| message.contains("THOUSAND_TOOL_RESULT")),
        "the last request carries no tool result"
    );
    rig.running.shutdown().await;
}

/// The plugin's hook time for requests that ask the module and requests that go out
/// unasked (after a tool result, or at a run's start with nothing waiting). Three heads
/// hold the same 1,400-message history (about 3 KB per message) under a scripted
/// compaction provider whose view keeps the newest 100, 500 or 1,000 messages, on
/// [`wide_model`]. Each turn prompts, calls `bash` once, receives
/// its result and replies; a new view cuts back to the window every `COST_EVERY` measured
/// turns. After 3 warm-up tool turns, `THALAMUS_COST_TURNS` (100 by default) are measured
/// per size; `THALAMUS_COST_WINDOWS` (comma-separated) selects sizes. Prints request counts
/// and median/p95/p99 hook and module-wait times, plus unasked render-part sums.
/// Run alone in release mode: it owns the process's tracing subscriber. With OpenCode
/// 2.4.3 in `THALAMUS_OPENCODE2_BIN` and the release holder in `THALAMUS_TEST_HOLDER_IMAGE`:
/// `THALAMUS_COST_TURNS=60 cargo test --locked --release -p thalamus-harness-module
/// --features test-support --lib -- --ignored --exact
/// runner::tests_opencode2_real::opencode2_unasked_step_cost_by_window_size --nocapture`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement: OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN, release mode, --nocapture"]
async fn opencode2_unasked_step_cost_by_window_size() {
    const SIZE: usize = 1_400;
    const WARM_UP: usize = 3;
    tracing::subscriber::set_global_default(StepAnswers)
        .expect("another tracing subscriber is installed: run this measurement alone");
    let turns: usize = std::env::var("THALAMUS_COST_TURNS")
        .ok()
        .and_then(|turns| turns.parse().ok())
        .unwrap_or(100);
    assert!(turns > 0, "the measurement needs at least one turn");
    let windows: Vec<usize> = std::env::var("THALAMUS_COST_WINDOWS")
        .map(|sizes| {
            sizes
                .split(',')
                .map(|size| size.trim().parse().unwrap())
                .collect()
        })
        .unwrap_or_else(|_| vec![100, 500, 1_000]);
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("opencode2-unasked-step-cost", Some(mc.clone())).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "UNASKED_COST_TOOL_RESULT"}]}),
    );
    let (mut prompt, mut reply) = cost_shapes(&rig).await;
    let prose: String = (0..3_000)
        .map(|n| ["alpha ", "beta ", "gamma ", "delta "][n % 4])
        .collect::<String>()[..3_000]
        .to_owned();
    lengthen_texts(&mut prompt, &format!(" {prose}"));
    lengthen_texts(&mut reply, &format!(" {prose}"));
    let id = |window: usize| format!("ses_uncostwin{window:04}");
    for window in &windows {
        seed_cost_history(&rig, &id(*window), &prompt, &reply, SIZE);
    }
    let mut rig = rig;
    rig.restart().await;
    super::test_providers::attach_to_runner(&rig.runner, &rig.store, &mc);
    let percentiles = |values: &[u64]| {
        if values.is_empty() {
            return "n/a/n/a/n/a".to_owned();
        }
        let (median, p95) = median_p95(values);
        let mut sorted = values.to_vec();
        sorted.sort_unstable();
        let p99 = sorted[((sorted.len() as f64 - 1.0) * 0.99).round() as usize];
        format!("{median}/{p95}/{p99}")
    };
    eprintln!(
        "opencode2 unasked cost: window kind requests hook_ms(median/p95/p99) module_wait_ms(median/p95/p99) unasked_parts_us(median/p95/p99)"
    );
    for window in windows {
        // CostHead's usual plan has no bash tool. Adopt the same compaction provider
        // with aft in this head's plan so every measured turn can make its tool call.
        let binding = rig.binding(&id(window));
        let mut managed = plan(&["aft", "prefrontal-core"]);
        managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
        let started = rig
            .call(
                &binding,
                "harness.host_start",
                json!({"send_id": "start", "plan": managed, "model": wide_model()}),
            )
            .await;
        assert_eq!(started["started"], true, "{started}");
        rig.call(
            &binding,
            "session.adopt",
            json!({"send_id": "adopt", "plan": managed}),
        )
        .await;
        let mut provider = binding.clone();
        provider.role_versions = Some(std::collections::BTreeMap::from([(
            "compaction-runner".to_owned(),
            "v1".to_owned(),
        )]));
        provider.principal = Some(subc_protocol::Principal::Reserved {
            module_id: "magic-context".into(),
        });
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(900);
        loop {
            let read = rig
                .call(
                    &binding,
                    "session.read",
                    json!({"from_ordinal": SIZE, "limit": 1}),
                )
                .await;
            if read["messages"][0]["ordinal"] == json!(SIZE) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "history not taken in: {read}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
        let mut head = CostHead {
            binding,
            provider,
            total: SIZE,
            version: 0,
            turns: 0,
        };
        let native = native_of(&rig, &head.binding);
        head.hand_over_keeping(&rig, window).await;
        let mut measured: [Vec<(u64, u64, u64)>; 2] = Default::default();
        let mut post_tool_unasked = 0;
        for n in 0..WARM_UP + turns {
            if n > WARM_UP && (n - WARM_UP).is_multiple_of(COST_EVERY) {
                head.hand_over_keeping(&rig, window).await;
            }
            STEP_RENDERS.lock().unwrap().clear();
            // EACH_TOOL makes the stand-in call once in every turn; TOOL_TURN alone
            // would stop calling after the history contains its first tool result.
            let status = rig
                .turn_within(
                    &head.binding,
                    json!({"prompt": format!("TOOL_TURN EACH_TOOL unasked cost {n}"), "send_id": format!("uc{n}")}),
                    if n == 0 { 900 } else { 120 },
                )
                .await;
            assert_eq!(status["state"], "completed", "{status}");
            // Reports are asynchronous. Drain both complete reports before starting
            // another turn, so warm-up or late reports cannot enter another sample.
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
            loop {
                let reported = STEP_RENDERS
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|line| {
                        line["message"] == "step asked"
                            && line["session"].trim_matches('"') == native
                    })
                    .count();
                if reported == 2 {
                    break;
                }
                assert!(
                    reported < 2 && tokio::time::Instant::now() < deadline,
                    "window={window} turn={n}: expected two reports, got {reported}"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            let lines = std::mem::take(&mut *STEP_RENDERS.lock().unwrap());
            let rows = |message: &str| {
                lines
                    .iter()
                    .filter(|line| {
                        line["message"] == message && line["session"].trim_matches('"') == native
                    })
                    .collect::<Vec<_>>()
            };
            let renders = rows("step render");
            let parts = rows("step render parts");
            let asked = rows("step asked");
            assert_eq!(renders.len(), 2, "{lines:?}");
            assert_eq!(parts.len(), 2, "{lines:?}");
            assert_eq!(asked.len(), 2, "{lines:?}");
            let read = rig
                .call(
                    &head.binding,
                    "session.read",
                    json!({"from_ordinal": head.total, "limit": 100}),
                )
                .await;
            // Tool turns store more than a prompt/reply pair; use their actual newest
            // ordinal so the next view still keeps exactly the requested window.
            head.total = read["messages"].as_array().unwrap().last().unwrap()["ordinal"]
                .as_u64()
                .unwrap() as usize;
            if n < WARM_UP {
                continue;
            }
            for i in 0..2 {
                // A run's first request goes out unasked too when its prompt's admission
                // said nothing waits; one that follows a new view asks.
                let unasked = asked[i].get("unasked").map(String::as_str) == Some("true");
                if i == 1 {
                    post_tool_unasked += usize::from(unasked);
                    if !unasked {
                        eprintln!(
                            "opencode2 unasked fallback: window={window} turn={} must={} asked={:?}",
                            n - WARM_UP, asked[i]["must"], asked[i]
                        );
                    }
                }
                // elapsed_ms is the finest whole-hook figure the plugin reports;
                // wait_ms includes the module wait (left at zero on the unasked path).
                // The phase sum is NOT a finer whole-hook clock: it omits preparation.
                // Exclude nested holder timings and joined_us (done after hook return).
                let parts_us = parts[i]
                    .iter()
                    .filter(|(key, _)| {
                        key.ends_with("_us") && !key.starts_with("holder_") && *key != "joined_us"
                    })
                    .filter_map(|(_, value)| value.parse::<u64>().ok())
                    .sum();
                measured[usize::from(unasked)].push((
                    renders[i]["elapsed_ms"].parse().unwrap(),
                    renders[i]["wait_ms"].parse().unwrap(),
                    parts_us,
                ));
            }
        }
        for (kind, samples) in ["ASKED", "UNASKED"].into_iter().zip(&measured) {
            let hook: Vec<_> = samples.iter().map(|sample| sample.0).collect();
            let wait: Vec<_> = samples.iter().map(|sample| sample.1).collect();
            let parts: Vec<_> = samples.iter().map(|sample| sample.2).collect();
            eprintln!(
                "opencode2 unasked cost: {window} {kind} {} {} {} {}",
                samples.len(),
                percentiles(&hook),
                percentiles(&wait),
                if kind == "UNASKED" {
                    percentiles(&parts)
                } else {
                    "-".into()
                }
            );
        }
        eprintln!("opencode2 unasked coverage: window={window} post_tool_unasked={post_tool_unasked}/{turns}");
        assert!(
            post_tool_unasked * 10 >= turns * 9,
            "window={window}: only {post_tool_unasked}/{turns} post-tool requests went unasked; see fallback must= reasons"
        );
    }
    rig.running.shutdown().await;
}

/// A person switching the model in an attached terminal is no turn. OpenCode writes the
/// switch as its own `model-switched` row, which the model sees in the user role; it
/// starts no run on this runner, and the next turn runs under the model switched to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_model_switch_starts_no_run() {
    let rig = Rig::start("real-opencode2-model-switch").await;
    // Started as a head, which keeps the session id its owner chose, so OpenCode's API
    // finds it under that id: only a head's rows can start a person's run.
    let id = "ses_model_switch";
    let binding = rig.binding(id);
    let head_plan = plan(&["prefrontal-core"]);
    let started = rig
        .call(
            &binding,
            "harness.host_start",
            json!({"send_id": "start", "plan": head_plan, "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        &binding,
        "session.adopt",
        json!({"send_id": "adopt", "plan": head_plan}),
    )
    .await;
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let runs = || -> i64 {
        rig.store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM harness_runner_run WHERE session_ref=?1",
                    [&reference],
                    |row| row.get(0),
                )
            })
            .unwrap()
    };
    let entries = |binding: &super::Binding| {
        let rig = &rig;
        let binding = binding.clone();
        async move {
            let read = rig
                .call(
                    &binding,
                    "session.read",
                    json!({"from_ordinal": 1, "limit": 50}),
                )
                .await;
            read["messages"].as_array().map_or(0, Vec::len)
        }
    };
    let before = entries(&binding).await;
    assert_eq!(runs(), 1);

    // As a terminal does: OpenCode's own route, which records a `model-switched` row.
    let switched = server_api(
        &rig,
        "POST",
        &format!("/api/session/{id}/model"),
        Some(&json!({"model": {"providerID": "probe", "id": "blind"}})),
    );
    assert!(switched.is_null(), "{switched}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while entries(&binding).await == before {
        assert!(
            std::time::Instant::now() < deadline,
            "the switch row never reached the runner"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    // Long enough for an observation pass to have started a run from it.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert_eq!(runs(), 1, "the model switch started a run");

    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Second turn.", "send_id": "second"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(runs(), 2, "the next turn's run, and no other");
    let request = rig.captures().last().cloned().unwrap();
    assert_eq!(
        request["body"]["model"], "blind",
        "the next turn runs under the model switched to"
    );
    rig.running.shutdown().await;
}

/// A session whose agent the shared server doesn't have, as a head moved in from another
/// OpenCode carries its old agent. OpenCode 2 refuses its prompt before storing it and
/// leaves it parked in the session's inbox: the run ends `error` with OpenCode's message,
/// and the prompt is withdrawn so nothing runs it later. A relaunch puts the session back
/// on the server's own agent, and the next turn runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_foreign_agent_is_refused_then_replaced() {
    let mut rig = Rig::start("real-opencode2-foreign-agent").await;
    let id = "ses_foreign_agent";
    let binding = rig.binding(id);
    let head_plan = plan(&["prefrontal-core"]);
    let started = rig
        .call(
            &binding,
            "harness.host_start",
            json!({"send_id": "start", "plan": head_plan, "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        &binding,
        "session.adopt",
        json!({"send_id": "adopt", "plan": head_plan}),
    )
    .await;
    let status = rig
        .turn(&binding, json!({"prompt": "First.", "send_id": "first"}))
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = rig.captures().len();

    let switched = server_api(
        &rig,
        "POST",
        &format!("/api/session/{id}/agent"),
        Some(&json!({"agent": "example-agent"})),
    );
    assert!(switched.is_null(), "{switched}");
    let status = rig
        .turn_within(
            &binding,
            json!({"prompt": "Refused.", "send_id": "refused"}),
            60,
        )
        .await;
    assert_eq!(status["state"], "error", "{status}");
    assert!(
        status.to_string().contains("Agent not found"),
        "the run carries OpenCode's error: {status}"
    );
    let refused_send = rig
        .call(
            &binding,
            "session.send_status",
            json!({"send_id":"refused"}),
        )
        .await;
    assert_eq!(refused_send["state"], "finished", "{refused_send}");
    assert!(
        refused_send.get("reason").is_none(),
        "a permanent host refusal is not not_delivered: {refused_send}"
    );
    assert_ne!(
        status["error"]["class"], "handover_failed",
        "the host's own error is preserved: {status}"
    );
    assert_eq!(
        rig.call(
            &binding,
            "session.send",
            json!({"prompt":"Refused.", "send_id":"refused"})
        )
        .await["state"],
        "finished"
    );
    let inbox = server_api(&rig, "GET", &format!("/api/session/{id}/inbox"), None);
    assert_eq!(inbox["data"], json!([]), "the refused prompt was withdrawn");
    assert_eq!(rig.captures().len(), requests, "no model request was made");

    // Refused again, and the module restarts at once: the restart and the relaunch after
    // it must not bring a withdrawn prompt back. The send is answered before its
    // hand-over, so the restart can come before OpenCode refuses the prompt, or before
    // the runner sees the refusal, with the prompt still in the server's inbox. Refused
    // and withdrawn by the runner first, it never runs. Still waiting there as the server
    // stops, the next server withdraws it before anything reaches the session, and it is
    // handed over again: once the relaunch has put the session back on the server's own
    // agent, it runs once, before the next send's prompt, as its own send's run.
    let again = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "Refused again.", "send_id": "again"}),
        )
        .await;
    assert!(!again["run_id"].is_null(), "{again}");
    rig.restart().await;
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "After the relaunch.", "send_id": "after"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let inbox = server_api(&rig, "GET", &format!("/api/session/{id}/inbox"), None);
    assert_eq!(inbox["data"], json!([]), "{inbox}");
    let captures = rig.captures();
    assert!(
        captures
            .iter()
            .skip(requests)
            .all(|request| !request.to_string().contains("Refused.")),
        "the prompt the runner withdrew reached the model"
    );
    // Each request's newest user message: what that request asked.
    let asked = |text: &str| -> Vec<usize> {
        captures
            .iter()
            .enumerate()
            .skip(requests)
            .filter(|(_, request)| {
                request["body"]["messages"]
                    .as_array()
                    .and_then(|messages| messages.iter().rev().find(|m| m["role"] == "user"))
                    .is_some_and(|message| message["content"].to_string().contains(text))
            })
            .map(|(index, _)| index)
            .collect()
    };
    let again_asked = asked("Refused again.");
    let again_send = rig
        .call(&binding, "session.send_status", json!({"send_id": "again"}))
        .await;
    match again_asked.as_slice() {
        [] => assert_eq!(again_send["state"], "finished", "{again_send}"),
        [ran] => {
            assert_eq!(again_send["delivered"]["as"], "turn", "{again_send}");
            assert_eq!(again_send["run_id"], again["run_id"], "{again_send}");
            let run = settle(&rig.runner, &binding, &again["run_id"], 120).await;
            assert_eq!(run["state"], "completed", "{run}");
            assert!(
                *ran < asked("After the relaunch.")[0],
                "the withdrawn prompt ran after a later one"
            );
        }
        twice => panic!("the withdrawn prompt ran more than once: {twice:?}"),
    }
    rig.running.shutdown().await;
}

/// A module that has stopped its shared server starts no other, even for an operation still
/// in flight from before the stop, such as a delivery its runner hadn't sent yet. Such a
/// server held the record of the server's folder, and the module started next refused to
/// resume the folder ("resume host still inventoried"). The late operation here comes
/// between the old module's stop and the next start, where a restart's in-flight work can
/// land.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_stopped_module_starts_no_server_for_a_late_operation() {
    let rig = Rig::start("real-opencode2-late-operation").await;
    assert!(rig.running.server_pid().await.is_some());
    rig.running.shutdown().await;
    let late = rig.running.reach_server().await;
    let late_server = rig.running.server_pid().await;
    // The next module start over the same store and folder, as `Rig::restart` brings up
    // after its own stop.
    let (_runner, running, watcher) = Rig::open(
        &rig.store,
        &rig.ledger,
        &rig.config,
        &rig.root,
        &rig.provider,
        rig.mc.as_ref(),
        rig.generation,
        None,
        rig.vault.as_ref(),
        &rig.secrets,
    )
    .await;
    running.host().start_server().await.unwrap();
    assert!(!late, "the stopped module handed out a server");
    assert_eq!(late_server, None, "the stopped module started a server");
    assert!(running.server_pid().await.is_some());
    running.shutdown().await;
    watcher.abort();
    rig._watcher.abort();
}

/// Head selection (llm-runner `head_selection`) on a real OpenCode 2 server. The plan's
/// model is the model of runs whose send names none; a send's own model holds for its run
/// only; a refresh that changes the plan's model selects it at once, before any run; a
/// model the server doesn't list is refused with nothing changed; and a model a person
/// picks in an attached terminal becomes the selection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_head_selection() {
    let rig = Rig::start("real-opencode2-head-selection").await;
    let id = "ses_head_selection";
    let binding = rig.binding(id);
    let selecting = |model: &str| {
        let mut plan = plan(&["prefrontal-core"]);
        plan["model"] = json!({"provider": "probe", "model": model});
        plan
    };
    let started = rig
        .call(
            &binding,
            "harness.host_start",
            json!({"send_id": "start", "plan": selecting("blind"), "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        &binding,
        "session.adopt",
        json!({"send_id": "adopt", "plan": selecting("blind")}),
    )
    .await;
    let head_model =
        || async { rig.call(&binding, "session.head", json!({})).await["model"].clone() };
    let last_model = || rig.captures().last().cloned().unwrap()["body"]["model"].clone();
    let turn = |send: Value| async {
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{status}");
    };
    assert_eq!(
        head_model().await,
        json!({"provider": "probe", "model": "blind"})
    );

    // A send naming no model runs under the plan's, though the session started on another.
    turn(json!({"prompt": "First.", "send_id": "first"})).await;
    assert_eq!(last_model(), "blind", "the plan's model");
    // A send's own model holds for its run only.
    turn(json!({"prompt": "Second.", "send_id": "second", "model": model()})).await;
    assert_eq!(last_model(), "probe", "the send's own model");
    turn(json!({"prompt": "Third.", "send_id": "third"})).await;
    assert_eq!(last_model(), "blind", "back to the selection");

    // A changed plan model is the selection as soon as the refresh is accepted.
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": selecting("probe"), "policy": "immediately", "generation": 1}),
        )
        .await;
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    assert_eq!(
        head_model().await,
        json!({"provider": "probe", "model": "probe"})
    );
    turn(json!({"prompt": "Fourth.", "send_id": "fourth"})).await;
    assert_eq!(last_model(), "probe", "the refreshed plan's model");

    // A model the server doesn't list is refused, by plan and by send, changing nothing.
    let refused = |method: &str, params: Value| {
        let body = json!({"method": method, "params": params}).to_string();
        let runner = rig.runner.clone();
        let binding = binding.clone();
        async move {
            format!(
                "{:?}",
                runner
                    .dispatch(&binding, body.as_bytes())
                    .await
                    .expect_err("an unlisted model is refused")
            )
        }
    };
    let by_plan = refused(
        "session.refresh",
        json!({"plan": selecting("missing"), "policy": "immediately", "generation": 2}),
    )
    .await;
    assert!(
        by_plan.contains("unsupported_model") && by_plan.contains("plan.model"),
        "{by_plan}"
    );
    let by_send = refused(
        "session.send",
        json!({"prompt": "Never.", "send_id": "never",
            "model": {"provider": "probe", "model": "missing"}}),
    )
    .await;
    assert!(by_send.contains("model_unknown"), "{by_send}");
    assert_eq!(
        head_model().await,
        json!({"provider": "probe", "model": "probe"})
    );

    // A person picks a model in an attached terminal, through OpenCode's own route: the
    // next run without a model runs under it, and the head reports it.
    let switched = server_api(
        &rig,
        "POST",
        &format!("/api/session/{id}/model"),
        Some(&json!({"model": {"providerID": "probe", "id": "blind"}})),
    );
    assert!(switched.is_null(), "{switched}");
    // OpenCode records the switch on the session shortly after answering; a person's
    // next message comes later than that.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while server_api(&rig, "GET", &format!("/api/session/{id}"), None)["data"]["model"]["id"]
        != "blind"
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the session never recorded the switch"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    turn(json!({"prompt": "Fifth.", "send_id": "fifth"})).await;
    assert_eq!(last_model(), "blind", "the person's pick");
    assert_eq!(
        head_model().await,
        json!({"provider": "probe", "model": "blind"})
    );
    rig.running.shutdown().await;
}

/// A module restart leaves a session on the model it was selected to run under. The
/// session here started on one model and its plan selects another; after the restart the
/// module attaches it to the server again from its launch record, which names the model
/// it started on. The server must not be moved back to that model, and the runner must
/// not read such a move as a model a person picked in the host: the next run without a
/// model of its own still runs under the plan's, and the head still reports it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_restart_keeps_the_sessions_selected_model() {
    let mut rig = Rig::start("real-opencode2-selection-restart").await;
    let id = "ses_selection_restart";
    let binding = rig.binding(id);
    let mut selecting = plan(&["prefrontal-core"]);
    selecting["model"] = json!({"provider": "probe", "model": "blind"});
    let started = rig
        .call(
            &binding,
            "harness.host_start",
            json!({"send_id": "start", "plan": selecting, "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        &binding,
        "session.adopt",
        json!({"send_id": "adopt", "plan": selecting}),
    )
    .await;
    let status = rig
        .turn(&binding, json!({"prompt": "First.", "send_id": "first"}))
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let last_model = |rig: &Rig| rig.captures().last().cloned().unwrap()["body"]["model"].clone();
    assert_eq!(last_model(&rig), "blind", "the plan's model");

    rig.restart().await;
    let status = rig
        .turn(&binding, json!({"prompt": "Second.", "send_id": "second"}))
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        last_model(&rig),
        "blind",
        "the run after a restart left the selected model"
    );
    assert_eq!(
        rig.call(&binding, "session.head", json!({})).await["model"],
        json!({"provider": "probe", "model": "blind"})
    );
    // The server was never moved off the selected model: its session records no switch
    // back to the model the session started on.
    let stored = server_api(&rig, "GET", &format!("/api/session/{id}"), None);
    assert_eq!(stored["data"]["model"]["id"], "blind", "{stored}");
    rig.running.shutdown().await;
}

/// A shared server too busy to answer for a while is kept, not replaced: it holds every
/// head's turn in flight. Here the server is paused while the module asks for it, as every
/// host operation does first; once it runs again, the same process answers a turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
#[cfg(unix)]
async fn real_opencode2_slow_server_is_kept() {
    let rig = Rig::start("real-opencode2-slow-server").await;
    let binding = rig.binding("ses_slow_server");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let (paused, pid) = rig.running.pause_server().await.expect("a running server");
    // Asked for while it can't answer, for longer than any quick probe would wait.
    let asked = tokio::time::timeout(
        std::time::Duration::from_secs(4),
        rig.running.reach_server(),
    )
    .await;
    assert!(
        matches!(asked, Ok(true)),
        "the module didn't hand back the paused server: {asked:?}"
    );
    drop(paused);
    assert_eq!(
        rig.running.server_pid().await,
        Some(pid),
        "the paused server was replaced"
    );
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Second turn.", "send_id": "second"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rig.running.server_pid().await, Some(pid));
    rig.running.shutdown().await;
}

/// Wait up to `seconds` for the shared server to run under a process other than `old`,
/// asking nothing of it meanwhile, and answer the new process id.
async fn replaced_server(rig: &Rig, old: u32, seconds: u64) -> u32 {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(seconds);
    loop {
        match rig.running.server_pid().await {
            Some(pid) if pid != old => return pid,
            _ => {}
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the server wasn't replaced within {seconds} s"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// A shared server that exits is started again by the module itself, with no operation
/// asking for it: every head depends on it, and a head's terminal and the driver's
/// passes reach it only through it. The new server then carries the head's next turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_an_exited_server_is_started_again_unasked() {
    let mut rig = Rig::start("real-opencode2-exited-server").await;
    let binding = rig.binding("ses_exited_server");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let pid = rig.running.server_pid().await.expect("a running server");
    // The runner's watcher asks after the session's state now and then, which starts a
    // server too; it stops here, so nothing but the host's own watch starts one.
    rig._watcher.abort();
    #[cfg(unix)]
    {
        let killed = std::process::Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status()
            .unwrap();
        assert!(killed.success());
    }
    #[cfg(windows)]
    assert!(fixture_crash(&held_record(&rig).host.unwrap().identity).unwrap());
    let new = replaced_server(&rig, pid, 60).await;
    rig._watcher = rig.runner.spawn_watcher();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Second turn.", "send_id": "second"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rig.running.server_pid().await, Some(new));
    rig.running.shutdown().await;
}

/// A shared server that answers nothing at all for the whole liveness budget is kept: it
/// holds every head's turn in flight, so it is never stopped, replaced or signalled, and
/// health names it degraded instead (disable then enable is the operator's remedy). Once it
/// answers again, the next turn runs on the same process and health clears. The budget is
/// shortened here; the module's own is minutes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
#[cfg(unix)]
async fn real_opencode2_a_hung_server_is_kept_and_named_degraded() {
    use std::time::Duration;
    let rig = Rig::start("real-opencode2-hung-server").await;
    rig.running.host().set_watch(crate::opencode2::Watch {
        every: Duration::from_millis(200),
        probe_every: Duration::from_secs(1),
        probe_wait: Duration::from_secs(1),
        hung_after: Duration::from_secs(8),
        hung_probes: 4,
        ..Default::default()
    });
    let binding = rig.binding("ses_hung_server");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let holder = |rig: &Rig| {
        thalamus_holder::record::read_record(&thalamus_holder::record::record_path(
            &thalamus_holder::holders_dir(&rig.root),
            crate::opencode2::held::HOST_ID,
        ))
        .unwrap()
        .unwrap()
    };
    let before = holder(&rig);
    let (paused, pid) = rig.running.pause_server().await.expect("a running server");
    // Silent past the budget, probes and all. The watcher's first probe under the
    // shortened budget can come up to its default interval after the server started.
    let deadline = std::time::Instant::now() + Duration::from_secs(45);
    loop {
        let reason = rig.running.host().health_reason();
        if reason
            .as_deref()
            .is_some_and(|reason| reason.contains("answered no liveness probe"))
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "health doesn't name the silent server: {reason:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // Kept well past the budget.
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(
        rig.running.server_pid().await,
        Some(pid),
        "the silent server was replaced"
    );
    let during = holder(&rig);
    assert_eq!(during.holder, before.holder, "a second holder started");
    assert_eq!(
        during.host.as_ref().map(|host| &host.identity),
        before.host.as_ref().map(|host| &host.identity),
        "a second server started"
    );
    assert!(
        !thalamus_harness::process_identity::proven_gone(&before.host.unwrap().identity),
        "the silent server was stopped"
    );
    drop(paused);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Second turn.", "send_id": "second"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rig.running.server_pid().await, Some(pid));
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while rig.running.host().health_reason().is_some() {
        assert!(
            std::time::Instant::now() < deadline,
            "health still names the server once it answers"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
#[cfg(unix)]
async fn real_opencode2_replacing_a_hung_server_clears_its_liveness_complaint() {
    use std::time::Duration;
    use thalamus_harness::process_identity::signal_process;
    let rig = Rig::start("real-opencode2-replaced-hung-server").await;
    rig.running.host().set_watch(crate::opencode2::Watch {
        every: Duration::from_millis(200),
        probe_every: Duration::from_secs(1),
        probe_wait: Duration::from_secs(1),
        hung_after: Duration::from_secs(2),
        hung_probes: 2,
        ..Default::default()
    });
    let binding = rig.binding("ses_replaced_hung");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    rig._watcher.abort();
    let old = held_record(&rig).host.unwrap().identity;
    assert!(signal_process(&old, libc::SIGSTOP).unwrap());
    let named = tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            if rig
                .running
                .host()
                .health_reason()
                .is_some_and(|reason| reason.contains("answered no liveness probe"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(signal_process(&old, libc::SIGKILL).unwrap());
    named.expect("the hung server was not named on health");
    let _ = replaced_server(&rig, old.pid, 60).await;
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "New server.", "send_id": "next"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reason = rig.running.host().health_reason();
    rig.running.shutdown().await;
    assert_eq!(reason, None, "health still names the departed server");
}

/// A module start that finds the shared server running under its holder adopts it and
/// launches nothing: the same server process carries the next turn. A start whose holder
/// doesn't answer leaves the server Unknown: health names it, no second holder or server
/// starts, and nothing is signalled; once the holder answers again, a later ask adopts it.
/// A holder that answers for a server that doesn't is Unknown the same way: a server
/// counts as adopted only once it serves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
#[cfg(unix)]
async fn real_opencode2_a_start_adopts_the_held_server_and_starts_none_while_it_is_unknown() {
    use std::time::Duration;
    let mut rig = Rig::start("real-opencode2-adopt").await;
    let binding = rig.binding("ses_adopt");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let root = rig.root.clone();
    let record = move || {
        thalamus_holder::record::read_record(&thalamus_holder::record::record_path(
            &thalamus_holder::holders_dir(&root),
            crate::opencode2::held::HOST_ID,
        ))
        .unwrap()
        .unwrap()
    };
    let first = record();
    let pid = rig.running.server_pid().await.expect("a running server");

    // A start that keeps the hosts: the next instance adopts the same server.
    rig.restart_keeping_hosts(None)
        .await
        .unwrap_or_else(|error| panic!("the held server wasn't adopted: {error}"));
    assert_eq!(
        rig.running.server_pid().await,
        Some(pid),
        "a second server started"
    );
    let adopted = record();
    assert_eq!(adopted.holder, first.holder, "a second holder started");
    assert_eq!(adopted.highest_generation, rig.generation);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Second turn.", "send_id": "second"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rig.running.server_pid().await, Some(pid));

    // A holder that doesn't answer: Unknown, degraded, nothing started or signalled.
    let holder = first.holder.identity.clone();
    assert!(matches!(
        thalamus_harness::process_identity::signal_process(&holder, libc::SIGSTOP),
        Ok(true)
    ));
    let reached = rig
        .restart_keeping_hosts(Some((Duration::from_secs(1), Duration::from_secs(2))))
        .await;
    assert!(
        reached
            .as_ref()
            .is_err_and(|refusal| refusal["error"] == "host_unknown"),
        "a start reached a server whose holder doesn't answer: {reached:?}"
    );
    let reason = rig.running.host().health_reason();
    assert!(
        reason
            .as_deref()
            .is_some_and(|reason| reason.contains("unknown")),
        "health doesn't name the unknown server: {reason:?}"
    );
    tokio::time::sleep(Duration::from_secs(3)).await;
    let unknown = record();
    assert_eq!(unknown.holder, first.holder, "a second holder started");
    assert_eq!(
        unknown.host.as_ref().map(|host| &host.identity),
        first.host.as_ref().map(|host| &host.identity),
        "a second server started"
    );
    assert_eq!(rig.running.server_pid().await, None);
    assert!(!thalamus_harness::process_identity::proven_gone(
        &first.host.as_ref().unwrap().identity
    ));
    // The holder answers again: a later ask adopts the server.
    assert!(matches!(
        thalamus_harness::process_identity::signal_process(&holder, libc::SIGCONT),
        Ok(true)
    ));
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while rig.running.server_pid().await != Some(pid) {
        assert!(
            std::time::Instant::now() < deadline,
            "the held server wasn't adopted once its holder answered"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(rig.running.host().health_reason(), None);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Third turn.", "send_id": "third"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");

    // A holder that answers, keeping a server that doesn't: Unknown too, and adopted only
    // once the server answers.
    let (paused, _) = rig.running.pause_server().await.expect("a running server");
    let reached = rig
        .restart_keeping_hosts(Some((Duration::from_secs(2), Duration::from_secs(2))))
        .await;
    assert!(
        reached
            .as_ref()
            .is_err_and(|refusal| refusal["error"] == "host_unknown"),
        "a start adopted a server that doesn't answer: {reached:?}"
    );
    assert_eq!(rig.running.server_pid().await, None);
    drop(paused);
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while rig.running.server_pid().await != Some(pid) {
        assert!(
            std::time::Instant::now() < deadline,
            "the held server wasn't adopted once it answered"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(record().holder, first.holder, "a second holder started");
    rig.running.shutdown().await;
    assert!(
        thalamus_harness::process_identity::proven_gone(&first.host.unwrap().identity),
        "the stop left the server running"
    );
}

/// Send `send` and answer its run id once its run started, without waiting for it to end.
async fn started(rig: &Rig, binding: &super::Binding, send: Value) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let reply = rig.call(binding, "session.send", send.clone()).await;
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

/// Start a run whose model call answers only after 30 seconds (`STALL_TURN`), and wait until
/// the stand-in model has its request: the run's turn is in flight on the server.
async fn stalled(rig: &Rig, binding: &super::Binding, send_id: &str) -> Value {
    let text = format!("STALL_TURN {send_id}");
    let run_id = started(rig, binding, json!({"prompt": text, "send_id": send_id})).await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !rig
        .captures()
        .iter()
        .any(|capture| capture["body"].to_string().contains(&text))
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the model was never asked for {text}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    run_id
}

/// Hold the next model reply and wait for its prompt's durable receipt, without
/// letting runner observation fold that receipt into the run yet.
async fn landed_while_pending(rig: &Rig, binding: &super::Binding, send_id: &str) -> Value {
    rig.runner
        .hold_run_starts
        .store(true, std::sync::atomic::Ordering::SeqCst);
    model_control(rig, "hold-next");
    let run_id = started(rig, binding, json!({"prompt":send_id, "send_id":send_id})).await;
    let owner_send = stored_run(rig, binding, &run_id).send_id;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        if has_landed(rig, binding, &owner_send)
            && rig
                .captures()
                .iter()
                .any(|capture| capture["body"].to_string().contains(send_id))
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no landed model request for {send_id}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(stored_run(rig, binding, &run_id).state, "pending");
    run_id
}

fn has_landed(rig: &Rig, binding: &super::Binding, owner_send: &str) -> bool {
    use thalamus_harness::ledger::ReceiptState;
    rig.runner
        .store
        .snapshot(&binding.session_ref().unwrap(), |tx| {
            let send: super::SendRecord = tx.send(owner_send)?.unwrap();
            Ok(tx
                .delivery_receipt(&send.delivery_id)?
                .is_some_and(|receipt| matches!(receipt.state, ReceiptState::Landed { .. })))
        })
        .unwrap()
}

fn model_control(rig: &Rig, path: &str) {
    let status = std::process::Command::new("curl")
        .args([
            "-fsS",
            "-o",
            "/dev/null",
            &format!("http://127.0.0.1:{}/{path}", rig.port),
        ])
        .status()
        .unwrap();
    assert!(status.success(), "stand-in model did not accept {path}");
}

fn stored_run(rig: &Rig, binding: &super::Binding, run: &Value) -> super::RunRecord {
    rig.runner
        .store
        .snapshot(&binding.session_ref().unwrap(), |tx| {
            tx.run(run.as_str().unwrap())
        })
        .unwrap()
        .unwrap()
}

/// Assert that run `run`, whose settled `status` this is, was cut once and then resumed:
/// a run whose model step is cut by a module restart, a daemon cut or its host ending,
/// with no tool call in flight, keeps its run id and replays its cut step from the stored
/// history (ARCHITECTURE.md, Lifecycle, Stop; docs/harness-llm-runner.md, "Runs cut by a
/// restart"). So it completes with no reason, its record counts one cut and no longer
/// waits, and the stand-in model was asked for the step carrying `prompt` again.
fn assert_resumed(rig: &Rig, binding: &super::Binding, run: &Value, status: &Value, prompt: &str) {
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status["reason"].is_null(), "{status}");
    let stored = serde_json::to_value(stored_run(rig, binding, run)).unwrap();
    assert_eq!(
        stored["restart"]["cuts"], 1,
        "the run wasn't cut once: {stored}"
    );
    assert!(
        stored["restart"]["since_ms"].is_null(),
        "the run still waits on its restart: {stored}"
    );
    let asked = rig
        .captures()
        .iter()
        .filter(|capture| capture["body"].to_string().contains(prompt))
        .count();
    assert!(
        asked >= 2,
        "the cut step wasn't asked for again: {asked} requests"
    );
}

/// Every request the stand-in model on `port` received.
fn captures_at(port: u16) -> Vec<Value> {
    let body = std::process::Command::new("curl")
        .args(["-s", &format!("http://127.0.0.1:{port}/")])
        .output()
        .unwrap()
        .stdout;
    serde_json::from_slice::<Value>(&body).unwrap()["captures"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

/// While the module is away, the server's plugin waits for it on the same link: a run's
/// next model request reaches the model only once a module instance has adopted the
/// server again, and the run completes under its run id on the same server. The run's
/// first request answers after 30 seconds, while the module is away, with a call to a tool
/// the session doesn't offer, so OpenCode asks the model again at once; the plugin's step
/// for that request waits through the holder's `503 recovering`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_model_request_waits_for_its_module_across_its_absence() {
    let rig = Rig::start("real-opencode2-waits-for-module").await;
    let binding = rig.binding("ses_waits");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let marker = "STALL_TURN ABSENT_TOOL_PROBE waits";
    let asked = |captures: Vec<Value>| {
        captures
            .iter()
            .filter(|capture| capture["body"].to_string().contains(marker))
            .count()
    };
    let run_id = started(
        &rig,
        &binding,
        json!({"prompt": marker, "send_id": "waits"}),
    )
    .await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while asked(rig.captures()) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the model was never asked"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let pid = rig.running.server_pid().await.expect("a running server");
    let mut away = None;
    // Away for longer than the first request takes to answer.
    let (rig, reached) = rig
        .reopened_after(None, std::time::Duration::from_secs(45), |port| {
            away = Some(asked(captures_at(port)));
        })
        .await;
    reached.unwrap_or_else(|error| panic!("the held server wasn't adopted: {error}"));
    assert_eq!(
        away,
        Some(1),
        "a model request went out while the module was away"
    );
    let status = settle(&rig.runner, &binding, &run_id, 90).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(asked(rig.captures()), 2, "a model request went out twice");
    assert_eq!(
        rig.running.server_pid().await,
        Some(pid),
        "a second server started"
    );
    rig.running.shutdown().await;
}

/// The shared server's holder record now.
fn held_record(rig: &Rig) -> thalamus_holder::record::HolderRecord {
    thalamus_holder::record::read_record(&thalamus_holder::record::record_path(
        &thalamus_holder::holders_dir(&rig.root),
        crate::opencode2::held::HOST_ID,
    ))
    .unwrap()
    .expect("the server's holder record")
}

/// Ask for the server until one other than `old` runs, and answer its process id.
async fn new_server(rig: &Rig, old: u32) -> u32 {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        rig.running.reach_server().await;
        if let Some(pid) = rig.running.server_pid().await.filter(|pid| *pid != old) {
            return pid;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no new server started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

/// A turn in flight when the module stops keeping its hosts finishes after the next start
/// under its original run id, on the same server: the new instance, over the store opened
/// again from its file and with nothing of the old instance's memory, adopts the server its
/// holder kept and takes the turn's end from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_turn_in_flight_finishes_under_its_run_id_across_a_restart() {
    let rig = Rig::start("real-opencode2-turn-across-restart").await;
    rig.assert_private_secrets().await;
    let binding = rig.binding("ses_across");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let run_id = stalled(&rig, &binding, "across").await;
    let pid = rig.running.server_pid().await.expect("a running server");
    let holder = held_record(&rig).holder;
    let epoch = rig.store.epoch();

    let (rig, reached) = rig.reopened(None).await;
    reached.unwrap_or_else(|error| panic!("the held server wasn't adopted: {error}"));
    rig.assert_private_secrets().await;
    assert!(rig.store.epoch() > epoch, "the store wasn't opened again");
    assert_eq!(
        rig.running.server_pid().await,
        Some(pid),
        "a second server started"
    );
    assert_eq!(held_record(&rig).holder, holder, "a second holder started");
    // Read by the run id the send named before the restart.
    let status = settle(&rig.runner, &binding, &run_id, 90).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status["reason"].is_null(), "{status}");
    assert_eq!(rig.running.server_pid().await, Some(pid));
    rig.running.shutdown().await;
}

/// A run on the shared server is cut only by its holder's evidence, whatever that evidence
/// names: the holder killed mid-turn, after which its keeper stops the server (once the
/// server is proven gone); the keeper killed, after which the holder stops the server and
/// reports it; the server killed, which its holder reports; and a start finding every
/// process the holder recorded gone with no reason recorded, as the daemon's containment
/// kill leaves it. No tool call is in flight at any of those cuts, so each run keeps its
/// run id, a new server takes its cut step again, and the run completes (ARCHITECTURE.md,
/// Lifecycle, Stop). A new server takes the next turn after each.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_runs_end_by_their_holders_evidence_with_its_reason() {
    use std::time::Duration;
    use thalamus_harness::process_identity::proven_gone;
    use thalamus_holder::record::{absence, Absence};
    let rig = Rig::start("real-opencode2-run-endings").await;
    rig.running
        .host()
        .set_waits(Duration::from_secs(2), Duration::from_secs(1));
    let binding = rig.binding("ses_endings");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");

    // The holder is killed mid-turn.
    let run = stalled(&rig, &binding, "holder-killed").await;
    let record = held_record(&rig);
    let server = record.host.clone().unwrap().identity;
    assert!(matches!(fixture_crash(&record.holder.identity), Ok(true)));
    let status = settle(&rig.runner, &binding, &run, 60).await;
    assert_resumed(&rig, &binding, &run, &status, "STALL_TURN holder-killed");
    assert!(
        proven_gone(&server),
        "the run went on before its server was gone"
    );
    let pid = new_server(&rig, server.pid).await;

    // The keeper is killed mid-turn.
    let run = stalled(&rig, &binding, "keeper-killed").await;
    let record = held_record(&rig);
    assert_eq!(record.host.as_ref().unwrap().identity.pid, pid);
    let keeper = record.keeper.clone().unwrap().identity;
    assert!(matches!(fixture_crash(&keeper), Ok(true)));
    let status = settle(&rig.runner, &binding, &run, 60).await;
    assert_resumed(&rig, &binding, &run, &status, "STALL_TURN keeper-killed");
    let pid = new_server(&rig, pid).await;

    // The server is killed mid-turn.
    let run = stalled(&rig, &binding, "server-killed").await;
    let record = held_record(&rig);
    let server = record.host.clone().unwrap().identity;
    assert_eq!(server.pid, pid);
    assert!(matches!(fixture_crash(&server), Ok(true)));
    let status = settle(&rig.runner, &binding, &run, 60).await;
    assert_resumed(&rig, &binding, &run, &status, "STALL_TURN server-killed");
    let pid = new_server(&rig, pid).await;

    // The module goes, keeping its hosts, and every process the holder recorded is killed
    // before the next start: the run stays open until a start finds them gone.
    let run = stalled(&rig, &binding, "contained").await;
    let record = held_record(&rig);
    rig.running.host().release().await;
    for identity in [
        &record.holder.identity,
        &record.keeper.clone().unwrap().identity,
        &record.host.clone().unwrap().identity,
    ] {
        let _ = fixture_crash(identity);
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while absence(&record) != Absence::Gone {
        assert!(
            std::time::Instant::now() < deadline,
            "the killed holder's processes linger"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        held_record(&rig).exit_reason,
        None,
        "{:?}",
        held_record(&rig)
    );
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(
        status["state"], "active",
        "a run ended with no instance there: {status}"
    );
    let (rig, reached) = rig
        .reopened(Some((Duration::from_secs(2), Duration::from_secs(1))))
        .await;
    reached.unwrap_or_else(|error| panic!("no new server started: {error}"));
    let status = settle(&rig.runner, &binding, &run, 60).await;
    assert_resumed(&rig, &binding, &run, &status, "STALL_TURN contained");
    assert_ne!(rig.running.server_pid().await, Some(pid));

    let status = rig
        .turn(&binding, json!({"prompt": "Last turn.", "send_id": "last"}))
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    rig.running.shutdown().await;
}

/// The killed holder's processes, once proven gone, by `record`'s pid and start times.
async fn gone(record: &thalamus_holder::record::HolderRecord) {
    use thalamus_holder::record::{absence, Absence};
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while absence(record) != Absence::Gone {
        assert!(
            std::time::Instant::now() < deadline,
            "the holder's processes linger: {record:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// A daemon shutdown inside a declared shutdown window drains the module as `restart`,
/// so a module whose setting says the daemon carries its containment takes the stop that
/// keeps the hosts: it seals nothing and lets the server go to its holder. The daemon then
/// kills the whole containment, holder, keeper and server, with no stop. The next start
/// finds every process the holder recorded gone with no reason recorded. The run's prompt
/// had reached the server and the model, and no tool call was in flight, so the start
/// resumes the cut step under the same run id and the run completes; it never ends
/// `runner_shutdown` (ARCHITECTURE.md, Lifecycle, Stop).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_restart_drain_then_a_containment_kill_ends_the_run_host_gone_at_start() {
    use std::time::Duration;
    let rig = Rig::start("real-opencode2-shutdown-intent").await;
    rig.running
        .host()
        .set_waits(Duration::from_secs(2), Duration::from_secs(1));
    let binding = rig.binding("ses_shutdown_intent");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let run = stalled(&rig, &binding, "drained").await;
    let record = held_record(&rig);

    let row = crate::drain::row(Some(&subc_client_rs::RouteCloseReason::Restart), true);
    assert_eq!(row, crate::drain::Row::KeepHosts);
    crate::wire::stop_for(
        row,
        Some(&rig.runner),
        || {},
        rig.running.shutdown(),
        rig.running.release(),
        async {},
        async {},
    )
    .await;
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(
        status["state"], "active",
        "the drain sealed the run: {status}"
    );
    // The daemon's kill of the module's containment.
    for identity in [
        &record.holder.identity,
        &record.keeper.clone().unwrap().identity,
        &record.host.clone().unwrap().identity,
    ] {
        let _ = fixture_crash(identity);
    }
    gone(&record).await;

    let (rig, reached) = rig
        .reopened(Some((Duration::from_secs(2), Duration::from_secs(1))))
        .await;
    reached.unwrap_or_else(|error| panic!("no new server started: {error}"));
    let status = settle(&rig.runner, &binding, &run, 60).await;
    assert_resumed(&rig, &binding, &run, &status, "STALL_TURN drained");
    rig.running.shutdown().await;
}

/// A stop that ends the hosts, whose seal runs out of time before it reaches a run (an
/// operation holds that session's lock), still stops the server through its holder, which
/// records the stop (`stopped`) and exits with its keeper and server. The next start finds
/// that record with every process gone and treats the run as the seal would have: as cut
/// with no tool call in flight, so it keeps its run id, its cut step is asked for again,
/// and it completes (ARCHITECTURE.md, Lifecycle, Stop).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_run_the_stops_seal_missed_resumes_at_the_next_start() {
    use std::time::Duration;
    let rig = Rig::start("real-opencode2-seal-overrun").await;
    rig.running
        .host()
        .set_waits(Duration::from_secs(2), Duration::from_secs(1));
    let binding = rig.binding("ses_seal_overrun");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let run = landed_while_pending(&rig, &binding, "seal-missed-turn").await;
    let record = held_record(&rig);

    let stuck = rig.runner.lock(&binding.session_ref().unwrap()).await;
    tokio::time::timeout(
        crate::drain::STOP_BOUND,
        crate::wire::stop_for(
            crate::drain::Row::StopHosts,
            Some(&rig.runner),
            || {},
            rig.running.shutdown(),
            async {},
            async {},
            async {},
        ),
    )
    .await
    .expect("the stop didn't end within its bound");
    drop(stuck);
    gone(&record).await;
    assert_eq!(
        held_record(&rig).exit_reason,
        Some(thalamus_holder::record::ExitReason::Stopped),
        "{:?}",
        held_record(&rig)
    );
    assert_eq!(
        stored_run(&rig, &binding, &run).state,
        "pending",
        "the seal reached the run"
    );

    let (rig, reached) = rig
        .reopened(Some((Duration::from_secs(2), Duration::from_secs(1))))
        .await;
    reached.unwrap_or_else(|error| panic!("no new server started: {error}"));
    let status = settle(&rig.runner, &binding, &run, 60).await;
    assert_resumed(&rig, &binding, &run, &status, "seal-missed-turn");
    assert!(has_landed(
        &rig,
        &binding,
        &stored_run(&rig, &binding, &run).send_id
    ));
    rig.running.shutdown().await;
}

/// A stop that ends the hosts ends the shared server through its holder: the holder takes
/// the stop fenced at this instance's generation, the server exits normally during its
/// polite SIGTERM phase without a forced-ladder report, and the
/// holder and keeper exit on their own. No signal reaches the module, the holder or any
/// other process group: the holder exits normally, and the module (this test) runs on. The
/// server's inventory record names the holder as its owner while it runs, so a start that
/// finds this module gone never reports a held server as an orphan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_stop_ends_only_the_server_through_its_holder() {
    let rig = Rig::start("real-opencode2-held-stop").await;
    let binding = rig.binding("ses_held_stop");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let dir = thalamus_holder::holders_dir(&rig.root);
    let record = thalamus_holder::record::read_record(&thalamus_holder::record::record_path(
        &dir,
        crate::opencode2::held::HOST_ID,
    ))
    .unwrap()
    .unwrap();
    let host = record.host.clone().unwrap().identity;
    // The inventory record every build reads names the holder as the server's owner.
    let inventory = rig.root.join("hosts");
    let records: Vec<thalamus_harness_opencode::host::HostRecord> = std::fs::read_dir(&inventory)
        .unwrap()
        .flatten()
        .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "json"))
        .map(|entry| serde_json::from_slice(&std::fs::read(entry.path()).unwrap()).unwrap())
        .collect();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0].owner, record.holder.identity);
    assert_eq!(records[0].process, host);
    assert_eq!(
        records[0].arguments,
        thalamus_harness_opencode::host::served_arguments(records[0].port)
    );
    let sweep = thalamus_harness_opencode::host::sweep(inventory.clone())
        .await
        .unwrap();
    assert!(
        sweep.orphans.is_empty() && sweep.refused.is_empty(),
        "{sweep:?}"
    );

    let started = std::time::Instant::now();
    rig.running.shutdown().await;
    let shutdown_time = started.elapsed();
    for (role, identity) in [
        ("server", Some(&host)),
        ("holder", Some(&record.holder.identity)),
        (
            "keeper",
            record.keeper.as_ref().map(|keeper| &keeper.identity),
        ),
    ] {
        let identity = identity.unwrap();
        assert!(
            thalamus_harness::process_identity::proven_gone(identity),
            "the {role} outlived the stop"
        );
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let exit = loop {
        let found = crate::opencode2::HOLDER_EXITS
            .lock()
            .unwrap()
            .iter()
            .find(|(pid, _)| *pid == record.holder.identity.pid)
            .map(|(_, status)| *status);
        if let Some(found) = found {
            break found;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the holder wasn't reaped"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    assert!(exit.success(), "the holder was signalled: {exit:?}");
    let after = thalamus_holder::record::read_record(&thalamus_holder::record::record_path(
        &dir,
        crate::opencode2::held::HOST_ID,
    ))
    .unwrap()
    .unwrap();
    assert_eq!(
        after.exit_reason,
        Some(thalamus_holder::record::ExitReason::Stopped)
    );
    println!("OpenCode 2.2.3 stop: server_raw_status={:?}, request_through_holder_exit={shutdown_time:?}", after.exit_status);
    assert!(
        after.exit_status.is_some_and(|raw| raw & 255 == 0),
        "the server did not exit normally: {:?}",
        after.exit_status
    );
    assert!(
        shutdown_time < std::time::Duration::from_secs(5),
        "the server exceeded its polite phase: {shutdown_time:?}"
    );
    assert!(
        !thalamus_holder::record::stop_report_path(&dir, crate::opencode2::held::HOST_ID,).exists(),
        "the holder requested a forced ladder for the server"
    );
    assert!(
        std::fs::read_dir(&inventory)
            .unwrap()
            .flatten()
            .all(|entry| entry.path().extension().is_none_or(|ext| ext != "json")),
        "the server's inventory record outlived it"
    );
}

/// A launch on a state tree whose server still runs is refused, however the start got
/// there: here the server's holder record is lost while the server runs, so the next
/// start finds no holder to adopt, and only the inventory record the holder wrote stops
/// it from starting a second server on the same database.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_launch_on_a_held_state_tree_is_refused() {
    let mut rig = Rig::start("real-opencode2-held-tree").await;
    let pid = rig.running.server_pid().await.expect("a running server");
    let path = thalamus_holder::record::record_path(
        &thalamus_holder::holders_dir(&rig.root),
        crate::opencode2::held::HOST_ID,
    );
    let record = thalamus_holder::record::read_record(&path)
        .unwrap()
        .unwrap();
    std::fs::remove_file(&path).unwrap();
    let reached = rig.restart_keeping_hosts(None).await;
    assert!(
        reached.as_ref().is_err_and(|refusal| refusal["message"]
            .as_str()
            .is_some_and(|message| { message.contains("still inventoried") })),
        "a launch on the held state tree wasn't refused: {reached:?}"
    );
    assert_eq!(rig.running.server_pid().await, None);
    assert!(!thalamus_harness::process_identity::proven_gone(
        &record.host.as_ref().unwrap().identity
    ));
    // Nothing else runs on the tree: no second holder record, no second server.
    assert!(
        thalamus_holder::record::read_record(&path)
            .unwrap()
            .is_none(),
        "a second holder started"
    );
    // This rig's servers: the server's working folder is inside its state tree.
    let servers = std::fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .filter(|entry| {
            std::fs::read_link(entry.path().join("exe"))
                .is_ok_and(|exe| exe == rig.config.executable)
                && std::fs::read_link(entry.path().join("cwd"))
                    .is_ok_and(|cwd| cwd.starts_with(&rig.root))
        })
        .count();
    assert_eq!(servers, 1, "a second server runs");
    // Stop the first one through its holder, as the lost record's next start can't.
    let credentials = rig.secrets.credentials(&record).await.unwrap();
    let attached = thalamus_holder::client::hello(&credentials, "test-cleanup", rig.generation + 1)
        .await
        .unwrap();
    let mut attached = attached;
    attached.stop("test_cleanup").await.unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !thalamus_harness::process_identity::proven_gone(&record.host.as_ref().unwrap().identity)
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the server didn't stop"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let _ = pid;
}

/// A stand-in Astrocyte answering `watermark.get` with whatever `response` holds, wrapped
/// in `result` as Astrocyte's management surface sends it.
struct Astrocyte {
    response: std::sync::Mutex<Result<Value, crate::compaction::client::Error>>,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_session_retention_adopts_native_fixture_name() {
    let rig = Rig::start("real-opencode2-retention-adopt").await;
    let plan = plan(&["prefrontal-core"]);
    let start = json!({"send_id":"start","plan":plan,"model":model()});
    let start_body = json!({"method":"harness.host_start","params":start}).to_string();
    let raw = rig.binding("cf-session-retention-23");
    let refusal = rig
        .runner
        .dispatch(&raw, start_body.as_bytes())
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "transient");
    assert!(
        refusal.message.contains("OpenCode client: InvalidResponse"),
        "{refusal:?}"
    );
    assert_eq!(refusal.detail.unwrap()["host_error"], "host_unavailable");

    let binding = rig.binding("ses_cf-session-retention-23");
    assert_eq!(
        rig.call(&binding, "harness.host_start", start).await["started"],
        true
    );
    rig.call(
        &binding,
        "session.adopt",
        json!({"send_id":"first","plan":plan}),
    )
    .await;
    let frozen =
        json!({"keep":"forever","archive_after_days":0,"backup":false,"request_dumps":false});
    for id in ["set-policy", "repeat-policy"] {
        rig.call(
            &binding,
            "session.adopt",
            json!({"send_id":id,"plan":plan,"retention_policy":frozen}),
        )
        .await;
    }
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(head["retention_policy"], frozen);
    assert_eq!(head["retention_state"]["source"], "starter");
    let mut different = frozen.clone();
    different["keep"] = json!({"days":1});
    let conflict = json!({"method":"session.adopt","params":{"send_id":"conflict","plan":plan,"retention_policy":different}}).to_string();
    let refusal = rig
        .runner
        .dispatch(&binding, conflict.as_bytes())
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "retention_conflict");
    assert_eq!(refusal.detail.unwrap()["frozen"], frozen);
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_session_retention_released_head_rows_wait_for_strict_watermark() {
    let rig = Rig::start("real-opencode2-session-release").await;
    let astrocyte = Arc::new(Astrocyte {
        response: std::sync::Mutex::new(Ok(json!({"watermark_ms":null}))),
    });
    rig.runner
        .enable_billing(&rig.root, Some(astrocyte.clone()))
        .unwrap();
    let binding = rig.binding("ses_releasedhead0001");
    let head_plan = plan(&["prefrontal-core"]);
    rig.call(
        &binding,
        "harness.host_start",
        json!({"send_id":"start", "plan":head_plan, "model":model()}),
    )
    .await;
    rig.call(
        &binding,
        "session.adopt",
        json!({"send_id":"adopt", "plan":head_plan}),
    )
    .await;
    let status = rig
        .turn(
            &binding,
            json!({"prompt":"The released head had a turn.", "send_id":"first"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let native = native_of(&rig, &binding);
    let reference = binding.session_ref().unwrap();
    let server_session = || server_api(&rig, "GET", &format!("/api/session/{native}"), None);
    assert_eq!(server_session()["data"]["id"], native);
    let release = rig.call(&binding, "session.release", json!({})).await;
    assert_eq!(release, json!({"state":"pending"}));
    let roots: Value = serde_json::from_slice(
        &std::fs::read(rig.root.join("opencode-sessions/roots.json")).unwrap(),
    )
    .unwrap();
    let item = &roots["roots"][0]["sessions"][0];
    assert_eq!(item["state"], "done");
    let done = item["done_at_ms"]
        .as_u64()
        .expect("released head declared done");
    let transcript = rig
        .call(&binding, "session.read", json!({"from_ordinal":0}))
        .await;
    assert!(transcript
        .to_string()
        .contains("The released head had a turn."));

    // The watermark describes records strictly before it, so equality never deletes.
    for watermark in [
        json!({"code":"not_a_read_source"}),
        json!({"watermark_ms":done}),
    ] {
        *astrocyte.response.lock().unwrap() = Ok(watermark);
        rig.runner.billing_watermark_forget().await;
        rig.runner.sweep_visits_next(&reference);
        rig.runner.sweep().await;
        assert_eq!(server_session()["data"]["id"], native);
    }
    *astrocyte.response.lock().unwrap() = Ok(json!({"watermark_ms":done + 1}));
    rig.runner.billing_watermark_forget().await;
    rig.runner.sweep_visits_next(&reference);
    rig.runner.sweep().await;
    assert!(
        server_session()["data"].is_null(),
        "the released head remains in the server"
    );
    assert_eq!(
        rig.call(&binding, "session.release", json!({})).await,
        json!({"state":"absent"})
    );
    rig.running.shutdown().await;
}

#[async_trait::async_trait]
impl crate::compaction::client::Transport for Astrocyte {
    async fn request(
        &self,
        _body: Vec<u8>,
        _budget: std::time::Duration,
    ) -> Result<Vec<u8>, crate::compaction::client::Error> {
        self.response
            .lock()
            .unwrap()
            .clone()
            .map(|value| serde_json::to_vec(&json!({"result": value})).unwrap())
    }
}

/// An OpenCode 2 worker session is declared to Astrocyte before its first send, as an
/// item of the shared store's entry. Once it expires its item is marked done, and its
/// rows stay in the shared store until Astrocyte's read watermark is past that time
/// plus the grace period; then the session is deleted and its item removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_worker_rows_wait_for_astrocyte_then_go() {
    let rig = Rig::start("real-opencode2-retention").await;
    let astrocyte = Arc::new(Astrocyte {
        response: std::sync::Mutex::new(Ok(json!({"watermark_ms": null}))),
    });
    rig.runner
        .enable_billing(&rig.root, Some(astrocyte.clone()))
        .unwrap();
    let roots = || -> Value {
        serde_json::from_slice(
            &std::fs::read(rig.root.join("opencode-sessions/roots.json")).unwrap(),
        )
        .unwrap()
    };
    let binding = rig.binding("ses_retention_worker");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "A worker's turn.", "send_id": "worker-1",
                "model": model(), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let native = session.host.as_ref().unwrap().native_id.0.clone();
    let store = rig
        .root
        .join("opencode2-server/data/opencode")
        .canonicalize()
        .unwrap();
    assert_eq!(
        roots(),
        json!({"version": 1, "roots": [{"path": store, "kind": "shared", "sessions": [
            {"session": native, "session_ref": reference, "owner_principal": "prefrontal-core",
             "state": "active", "done_at_ms": null}]}]}),
        "the session is declared before Astrocyte could miss its calls"
    );
    let mut guard = Some(rig.runner.lock(&reference).await);
    rig.runner
        .expire(&reference, session, &mut guard)
        .await
        .unwrap();
    drop(guard);
    rig.runner.sweep().await;
    let item = &roots()["roots"][0]["sessions"][0];
    assert_eq!(item["state"], "done", "{item}");
    let done = item["done_at_ms"].as_u64().expect("done_at_ms");
    let held = server_api(&rig, "GET", &format!("/api/session/{native}"), None);
    assert_eq!(
        held["data"]["id"],
        json!(native),
        "deleted before Astrocyte read it: {held}"
    );

    // A watermark short of the grace period still keeps the rows. A cleanup waiting on
    // Astrocyte is tried again a minute after its last try; the test has the next sweep
    // try it at once instead of waiting that minute out.
    *astrocyte.response.lock().unwrap() = Ok(json!({"watermark_ms": done + 59_999}));
    rig.runner.billing_watermark_forget().await;
    rig.runner.sweep_visits_next(&reference);
    rig.runner.sweep().await;
    let held = server_api(&rig, "GET", &format!("/api/session/{native}"), None);
    assert_eq!(
        held["data"]["id"],
        json!(native),
        "deleted inside the grace period: {held}"
    );

    *astrocyte.response.lock().unwrap() = Ok(json!({"watermark_ms": done + 60_000}));
    rig.runner.billing_watermark_forget().await;
    rig.runner.sweep_visits_next(&reference);
    rig.runner.sweep().await;
    let gone = server_api(&rig, "GET", &format!("/api/session/{native}"), None);
    assert!(
        gone["data"].is_null(),
        "the session's rows outlived Astrocyte's read: {gone}"
    );
    assert_eq!(
        roots()["roots"],
        json!([]),
        "the finished session's item stays listed"
    );
    rig.running.shutdown().await;
}

/// The OpenCode 2 session id the runner chose for `binding`'s session.
fn native_of(rig: &Rig, binding: &super::Binding) -> String {
    rig.runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0
}

/// The rig's OpenCode 2 store, which a test may change behind the server's back.
fn server_store(rig: &Rig) -> rusqlite::Connection {
    let database = rig.root.join("opencode2-server/data/opencode/opencode.db");
    let db = rusqlite::Connection::open(&database).unwrap();
    db.busy_timeout(std::time::Duration::from_secs(30)).unwrap();
    db
}

/// Swap the places of messages `a` and `b` in the server's list of `session`'s messages.
fn swap_listed_order(rig: &Rig, session: &str, a: &str, b: &str) {
    let mut db = server_store(rig);
    let tx = db.transaction().unwrap();
    let seq = |id: &str| -> i64 {
        tx.query_row(
            "SELECT seq FROM session_message WHERE session_id=?1 AND id=?2",
            [session, id],
            |row| row.get(0),
        )
        .unwrap()
    };
    let (sa, sb) = (seq(a), seq(b));
    for (id, seq) in [(a, -1), (b, sa), (a, sb)] {
        tx.execute(
            "UPDATE session_message SET seq=?1 WHERE session_id=?2 AND id=?3",
            rusqlite::params![seq, session, id],
        )
        .unwrap();
    }
    tx.commit().unwrap();
}

/// The ids the server lists for `session`, newest first.
fn listed(rig: &Rig, session: &str) -> Vec<String> {
    let page = server_api(
        rig,
        "GET",
        &format!("/api/session/{session}/message?order=desc&limit=50"),
        None,
    );
    page["data"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"))
        .iter()
        .filter_map(|row| row["id"].as_str().map(str::to_owned))
        .collect()
}

/// A pass meets the stored messages in the server's list order. When the server lists
/// the runner's newest message behind another one it stored, nothing was undone, and the
/// runner's history stays as it is: the pass reads that message by id and finds it. A
/// person's real undo removes it, and that is what cuts the undone messages from the end
/// of the session's history line (raising its history version), without any operation
/// asking, once the server's revert events reach the driver.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_an_undo_is_confirmed_by_id_before_history_is_rewritten() {
    let rig = Rig::start("real-opencode2-undo").await;
    let binding = rig.binding("ses_undo");
    for (prompt, send) in [
        ("First question.", "undo-1"),
        ("Second question.", "undo-2"),
    ] {
        let status = rig
            .turn(
                &binding,
                json!({"prompt": prompt, "send_id": send, "model": model()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let reference = binding.session_ref().unwrap();
    let native = native_of(&rig, &binding);
    let version = || {
        rig.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .history_version
    };
    let newest = || rig.runner.newest_stored_mid(&reference).unwrap().unwrap();
    let before = version();
    let second_reply = newest();
    let rows = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=50"),
        None,
    );
    let rows = rows["data"].as_array().unwrap().clone();
    let users: Vec<&str> = rows
        .iter()
        .filter(|row| row["type"] == "user")
        .filter_map(|row| row["id"].as_str())
        .collect();
    let replies: Vec<&str> = rows
        .iter()
        .filter(|row| row["type"] == "assistant")
        .filter_map(|row| row["id"].as_str())
        .collect();
    assert_eq!((users.len(), replies.len()), (2, 2), "{rows:?}");
    assert_eq!(replies[1], second_reply);

    // The server lists the second prompt after its reply: the first stored message a
    // pass meets is the prompt, not the runner's newest.
    let host = rig.running.host();
    let kept_is_listed = |label: &'static str| {
        let native = native.clone();
        let anchor = users[0].to_owned();
        async move {
            host.bring_in(&native).await.unwrap();
            let kept = host
                .finished_messages_after(&native, Some(&anchor))
                .await
                .unwrap()
                .unwrap();
            let listed = host
                .server_messages_after(&native, Some(&anchor))
                .await
                .unwrap()
                .unwrap();
            assert!(
                kept == listed,
                "{label}: {}",
                first_difference(&kept, &listed)
            );
        }
    };
    // The host keeps the session's transcript from the first prompt on.
    kept_is_listed("before the order changed").await;
    swap_listed_order(&rig, &native, users[1], replies[1]);
    let order = listed(&rig, &native);
    let at = |id: &str| order.iter().position(|listed| listed == id).unwrap();
    assert!(at(users[1]) < at(replies[1]), "{order:?}");
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert!(head.get("code").is_none(), "{head}");
    assert_eq!(
        version(),
        before,
        "history was rewritten with nothing undone"
    );
    assert_eq!(newest(), second_reply);
    // What the host keeps is what the server lists, in its new order.
    kept_is_listed("in the server's new order").await;
    swap_listed_order(&rig, &native, users[1], replies[1]);
    kept_is_listed("in the server's order again").await;

    // A person undoes the second turn: the server removes its prompt and everything after.
    server_api(
        &rig,
        "POST",
        &format!("/api/session/{native}/revert/stage"),
        Some(&json!({"messageID": users[1]})),
    );
    server_api(
        &rig,
        "POST",
        &format!("/api/session/{native}/revert/commit"),
        None,
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while version() == before {
        assert!(
            std::time::Instant::now() < deadline,
            "the undo never reached the runner"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(newest(), replies[0]);
    rig.running.shutdown().await;
}

/// A person's undo of the last turn of a session holding a few hundred messages: the
/// runner cuts the undone messages from the end of the session's history line in place.
/// The line stays, the history version rises by one, the surviving messages read as they
/// did under their numbers, and the next turn goes on from there, its prompt taking the
/// first number the undo freed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_an_undo_on_a_long_session_is_cut_in_place_and_the_next_turn_follows() {
    const SIZE: usize = 300;
    let rig = Rig::start("real-opencode2-undo-long").await;
    let (prompt, reply) = cost_shapes(&rig).await;
    let id = "ses_undolong";
    seed_cost_history(&rig, id, &prompt, &reply, SIZE);
    let mut rig = rig;
    rig.restart().await;
    let binding = rig.binding(id);
    let head_plan = plan(&["prefrontal-core"]);
    let started = rig
        .call(
            &binding,
            "harness.host_start",
            json!({"send_id": "start", "plan": head_plan, "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        &binding,
        "session.adopt",
        json!({"send_id": "adopt", "plan": head_plan}),
    )
    .await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(300);
    loop {
        let read = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": SIZE, "limit": 1}),
            )
            .await;
        if read["messages"][0]["ordinal"] == json!(SIZE) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "history not taken in: {read}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    for n in 0..2 {
        let status = rig
            .turn(
                &binding,
                json!({"prompt": format!("Question {n}."), "send_id": format!("long-{n}")}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let reference = binding.session_ref().unwrap();
    let session = || rig.runner.session(&reference).unwrap().unwrap();
    let before = session();
    let held = rig.runner.stored_mids(&reference).unwrap();
    let native = native_of(&rig, &binding);
    let rows = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message?order=desc&limit=20"),
        None,
    );
    let undone = rows["data"]
        .as_array()
        .unwrap_or_else(|| panic!("{rows}"))
        .iter()
        .find(|row| row["type"] == "user")
        .and_then(|row| row["id"].as_str())
        .unwrap()
        .to_owned();
    let kept = held.iter().position(|mid| *mid == undone).unwrap();
    assert!(
        kept >= SIZE,
        "the undone prompt is the second turn's: {kept}"
    );
    let tail = json!({"from_ordinal": kept - 19, "limit": 20});
    let survivors = rig.call(&binding, "session.read", tail.clone()).await;

    server_api(
        &rig,
        "POST",
        &format!("/api/session/{native}/revert/stage"),
        Some(&json!({"messageID": undone})),
    );
    server_api(
        &rig,
        "POST",
        &format!("/api/session/{native}/revert/commit"),
        None,
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while session().history_version == before.history_version {
        assert!(
            std::time::Instant::now() < deadline,
            "the undo never reached the runner"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let after = session();
    assert_eq!(
        after.lineage, before.lineage,
        "the undo wasn't cut in place"
    );
    assert_eq!(after.history_version, before.history_version + 1);
    assert_eq!(rig.runner.stored_mids(&reference).unwrap(), held[..kept]);
    let read = rig.call(&binding, "session.read", tail.clone()).await;
    assert_eq!(read["messages"], survivors["messages"]);

    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Question after the undo.", "send_id": "long-after"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let next = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": kept + 1, "limit": 1}),
        )
        .await;
    let entry = &next["messages"][0];
    assert_eq!(entry["ordinal"], json!(kept + 1), "{next}");
    assert_eq!(entry["role"], "user", "{next}");
    assert_ne!(entry["mid"], json!(undone), "{next}");
    assert_eq!(session().lineage, before.lineage);
    rig.running.shutdown().await;
}

/// A reply's streamed text feeds only the live lane: the driver starts its own passes for
/// what can change the stored rows (a prompt delivered, a step ending, the session going
/// idle), not for each word. Every event type the server published for the turn is one
/// the driver lists, which pins its list to OpenCode 2.2.3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_streamed_text_starts_no_pass() {
    let rig = Rig::start("real-opencode2-event-types").await;
    let binding = rig.binding("ses_events");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "TOOL_TURN, then SLOW_STREAM the answer.", "send_id": "events-1",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    // The driver's last passes settle once the server reports the session idle.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    let native = native_of(&rig, &binding);
    let types = crate::opencode2::driver::EVENT_TYPES
        .lock()
        .unwrap()
        .get(&native)
        .cloned()
        .unwrap_or_default();
    let passes = crate::opencode2::driver::DRIVER_PASSES
        .lock()
        .unwrap()
        .get(&native)
        .copied()
        .unwrap_or_default();
    eprintln!("event types for the turn: {types:?}; the driver's own passes: {passes}");
    let unlisted: Vec<&String> = types
        .keys()
        .filter(|kind| !crate::opencode2::driver::effect::known(kind))
        .collect();
    assert!(
        unlisted.is_empty(),
        "event types the driver doesn't list: {unlisted:?}"
    );
    for kind in [
        "session.inbox.delivered",
        "session.step.started",
        "session.step.ended",
        "session.tool.success",
        "session.execution.succeeded",
    ] {
        assert!(types.contains_key(kind), "no {kind}: {types:?}");
    }
    // OpenCode folds words that arrive close together into one event, so the stand-in's
    // 40 words, sent 100 ms apart, arrive as fewer text events than words.
    let words = types.get("session.text.delta").copied().unwrap_or(0);
    assert!(
        words >= 15,
        "the answer didn't stream word by word: {types:?}"
    );
    assert!(
        passes * 2 < words,
        "{passes} passes for {words} streamed words: {types:?}"
    );
    rig.running.shutdown().await;
}

/// A session whose messages the driver can't take in is stuck: its running turn ends
/// `error`, class `runner`, with the reason the runner gives a transcript it can't read,
/// once the host stops without an answer, and `session.head` shows that ending. A
/// refusal recorded for another reason is kept, and a recovery lifts only the driver's.
#[tokio::test]
async fn a_stuck_session_ends_its_turn_as_a_runner_error() {
    use super::stand_in::owner;
    use crate::opencode2::driver::{hold_up_run, release_run, STUCK_REASON};
    let f = super::stand_in::fixture();
    let key = owner().session_ref().unwrap();
    let send = |text: &str, id: &str| json!({"prompt": text, "send_id": id, "model": {"provider": "anthropic", "model": "claude-opus-5"}});
    let reply = f
        .call(&owner(), "session.send", send("hello", "stuck-1"))
        .await
        .unwrap();
    let run_id = reply["run_id"].as_str().unwrap().to_owned();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    hold_up_run(&f.runner, &key);
    let refusal = f.runner.step_refusal(&key).unwrap();
    assert_eq!(
        (refusal.run_id.as_str(), refusal.reason.as_str()),
        (run_id.as_str(), STUCK_REASON)
    );
    // The host stops the turn without writing an answer.
    f.host.stop_turn(&f.host.only());
    let status = f
        .call(&owner(), "run.status", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["class"], "runner", "{status}");
    assert_eq!(status["error"]["reason"], STUCK_REASON, "{status}");
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(head["last_run_state"]["state"], "error", "{head}");
    assert_eq!(head["last_run_error"]["class"], "runner", "{head}");

    // The next turn is refused for another reason first: that refusal is kept, and a
    // recovery doesn't lift it.
    let reply = f
        .call(&owner(), "session.send", send("again", "stuck-2"))
        .await
        .unwrap();
    assert!(reply["run_id"].is_string(), "{reply}");
    f.runner.refuse_step(&key, "plan_stale");
    hold_up_run(&f.runner, &key);
    release_run(&f.runner, &key);
    assert_eq!(f.runner.step_refusal(&key).unwrap().reason, "plan_stale");
    f.runner.set_step_refusal(&key, None);
    hold_up_run(&f.runner, &key);
    release_run(&f.runner, &key);
    assert_eq!(f.runner.step_refusal(&key), None);
}

/// Another session's long hold on the store's single writer is no fault in this session's
/// messages. While it lasts, the driver's passes over this session are refused
/// `store_busy`, more times in a row than the identical ingest failures that make a
/// session stuck, and the running turn goes on: once the host answers, the run ends as
/// its own messages say, and the driver's next pass gets through.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn store_contention_never_ends_a_running_turn() {
    use super::stand_in::owner;
    use crate::bridge::shim_v4::{with_store_wait_for_test, Batch, WindowIngest, STORE_BUSY};
    use crate::opencode2::driver::TestDriver;
    let f = super::stand_in::fixture();
    let key = owner().session_ref().unwrap();
    let reply = f
        .call(
            &owner(),
            "session.send",
            json!({"prompt": "hello", "send_id": "busy-1",
                "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
        )
        .await
        .unwrap();
    let run_id = reply["run_id"].as_str().unwrap().to_owned();
    // An idle session's send is answered before its hand-over runs, and the hand-over
    // holds the session's lock. A batch taken while it runs is refused `session_busy`, not
    // the store's `store_busy` this test is about, so the hand-over finishes first.
    f.handover_finished(&key).await;
    let status = || async {
        f.call(&owner(), "run.status", json!({"run_id": run_id}))
            .await
            .unwrap()
    };
    assert_eq!(status().await["state"], "active");

    // Another writer holds the store's connection past the runner's wait, so a batch the
    // driver hands over is refused as it is in production.
    let (holding, held) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let store = f.store.clone();
    let holder = std::thread::spawn(move || {
        store
            .with_conn(|_| {
                holding.send(()).unwrap();
                released.recv().unwrap();
                Ok(())
            })
            .unwrap();
    });
    held.recv().unwrap();
    let batch = Batch {
        historical: false,
        lineage: f.runner.session(&key).unwrap().unwrap().lineage,
        base: None,
        messages: vec![],
        steps: vec![],
        refusal: None,
    };
    let refused = with_store_wait_for_test(
        std::time::Duration::from_millis(25),
        f.runner.batch(&key, batch),
    )
    .await;
    release.send(()).unwrap();
    holder.join().unwrap();
    let refusal = refused.expect_err("the held writer refuses the batch");
    assert_eq!(refusal, STORE_BUSY);

    let driver = TestDriver::hosting(&f.runner, &key);
    for _ in 0..10 {
        driver.batch_refused(refusal);
    }
    let held_up = f.runner.step_refusal(&key);
    assert_eq!(status().await["state"], "active");
    // The host answers the turn while the driver still can't hand anything over.
    f.host.answer(&f.host.only(), "the answer");
    let ended = status().await;
    assert_eq!(
        (held_up, ended["state"].clone()),
        (None, json!("completed")),
        "{ended}"
    );
    driver.pass_succeeded();
    assert_eq!(f.runner.step_refusal(&key), None);
    assert_eq!(status().await["state"], "completed");
}

/// A model request's step needs the driver's pass first unless the newest message it
/// renders is already stored and no rewrite of a stored message waits for a pass: then a
/// pass would bring nothing the step reads. A message the runner doesn't store yet, or a
/// rewrite OpenCode announced since the last pass, needs one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_needs_a_pass_unless_its_newest_message_is_stored_and_no_rewrite_waits() {
    use crate::opencode2::driver::TestDriver;
    let f = super::tests::fixture();
    let key = owner().session_ref().unwrap();
    let reply = f
        .call(
            &owner(),
            "session.send",
            json!({"prompt": "hello", "send_id": "needed-1",
                "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
        )
        .await
        .unwrap();
    assert!(reply["run_id"].is_string(), "{reply}");
    f.host.answer(&f.host.only(), "the answer");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let newest = loop {
        // The stand-in host stores what it answered only when the runner observes it.
        f.observe(&key).await;
        if let Some(newest) = f.runner.newest_stored_mid(&key).unwrap() {
            break newest;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the session never stored a message"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    let driver = TestDriver::hosting(&f.runner, &key);
    // A driver that just started hasn't yet checked the session's newest reply against its
    // server: a reply stored before it was final may have changed there since.
    assert!(
        driver.bring_in_needed(&newest),
        "the newest reply wasn't checked since the driver started"
    );
    driver.newest_reply_checked();
    assert!(
        !driver.bring_in_needed(&newest),
        "stored, with no rewrite waiting"
    );
    assert!(driver.bring_in_needed("msg_never_stored"), "not stored yet");
    driver.rewrote(&newest);
    assert!(
        driver.bring_in_needed(&newest),
        "stored, with a rewrite waiting for a pass"
    );
}

/// Turn notes reach the Anthropic auth plugin, played here by a stand-in loaded into the
/// shared server (`tests/fixtures/turn-notes-auth-opencode2`): it reports whether the
/// request's model takes notes and places each note `turn_notes()` lists as a system
/// message right after its call's result. While the stand-in reports the model
/// unsupported, a template reminder listing `turn_system_cleared` first rides its tool
/// result instead. Once it reports the model supported, the next one lands as a note on the
/// call whose result that request sends first, and every later request of the session
/// lists it with the same anchor and text and carries it at the same place, never
/// appended to the result. A plain-prompt reminder with the same list still rides, and the
/// note shows to readers as a notice on its call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_turn_notes_reach_the_auth_plugin_on_every_later_request() {
    let repo = std::path::PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ));
    let folder = crate::tests::scratch::scratch("real-opencode2-turn-notes-auth");
    let hosts = crate::opencode2::Hosts {
        plugins: vec![repo.join("tests/fixtures/turn-notes-auth-opencode2")],
        env: std::collections::BTreeMap::from([(
            "THALAMUS_TEST_TURN_NOTES".to_owned(),
            folder.to_string_lossy().into_owned(),
        )]),
        ..Default::default()
    };
    let rig = Rig::start_hosting("real-opencode2-turn-notes", None, hosts).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_turnnotesauth01");
    let reference = binding.session_ref().unwrap();
    let template: cortexkit_role_llm_runner::delivery_order::Template =
        serde_json::from_value(json!({"id": "note", "text": "NOTE {n}",
            "slots": {"n": {"type": "integer", "min": 1, "max": 9}}}))
        .unwrap();
    let digest = cortexkit_role_llm_runner::delivery_order::template_digest(&template);
    let mut named = plan(&["aft", "prefrontal-core"]);
    named["senders"] = json!([{"module": "magic-context", "templates": [template]}]);
    let mut mc = binding.clone();
    mc.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let note = |n: u64| {
        json!({"send_id": format!("note-{n}"), "delivery": ["turn_system_cleared", "tool_result"],
            "template": {"id": "note", "digest": digest, "slots": {"n": n}}})
    };
    let bash_calls = || {
        rig.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, body)| module == "aft" && body["name"] == "bash")
            .count()
    };
    let held = |count: usize| async move {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while bash_calls() < count {
            assert!(
                std::time::Instant::now() < deadline,
                "the tool call never started"
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    };
    let support = || {
        rig.runner
            .session(&reference)
            .unwrap()
            .and_then(|session| session.turn_notes.models.get("probe").copied())
    };
    let reported = |expected: bool| async move {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while support() != Some(expected) {
            assert!(
                std::time::Instant::now() < deadline,
                "the stand-in's report never arrived: {:?}",
                support()
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    };

    // The model is not known to take notes: the reminder rides its tool result.
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN with turn notes.", "send_id": "turn-1",
                "model": model(), "plan": named}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    held(1).await;
    reported(false).await;
    let accepted = rig.call(&mc, "session.send", note(1)).await;
    assert!(accepted.get("code").is_none(), "{accepted}");
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let messages = |capture: &Value| capture["body"]["messages"].clone();
    assert!(
        rig.captures().iter().any(|capture| messages(capture)
            .to_string()
            .contains("PROBE_TOOL\\n\\nNOTE 1")),
        "the reminder did not ride its tool result while the model took no notes"
    );

    // The stand-in now reports the model as taking notes, on the turn's first request.
    // The fake tool provider hands a gate's permit back once a call is through, so the
    // second call gets a gate of its own.
    std::fs::write(folder.join("supported.json"), r#"{"probe": true}"#).unwrap();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let second = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "EACH_TOOL with turn notes.", "send_id": "turn-2"}),
        )
        .await;
    held(2).await;
    reported(true).await;
    let accepted = rig.call(&mc, "session.send", note(2)).await;
    assert!(accepted.get("code").is_none(), "{accepted}");
    // Free text never takes system authority: the same list falls through to a ride.
    let plain = json!({"prompt": "PLAIN_REMINDER", "send_id": "plain-1",
        "delivery": ["turn_system_cleared", "tool_result"]});
    let accepted = rig.call(&mc, "session.send", plain).await;
    assert!(accepted.get("code").is_none(), "{accepted}");
    gate.add_permits(1);
    let second_run = match second["run_id"].clone() {
        Value::Null => panic!("the second turn started no run: {second}"),
        run => run,
    };
    let status = settle(&rig.runner, &binding, &second_run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    // A later turn sends the note's history again.
    let third = rig
        .turn(
            &binding,
            json!({"prompt": "A later question.", "send_id": "turn-3"}),
        )
        .await;
    assert_eq!(third["state"], "completed", "{third}");
    // The reminder rendered from a plan template went out as a turn note
    // (turn_system_cleared); the one sent as plain prompt text can't take system authority,
    // so it rode its tool result (tool_result).
    let sends: Vec<super::SendRecord> = rig.runner.store.read(&reference, |tx| tx.sends()).unwrap();
    let how: Vec<(String, String)> = sends
        .iter()
        .map(|send| (send.send_id.clone(), send.delivery.clone()))
        .collect();
    for (id, expected) in [
        ("note-1", "tool_result"),
        ("note-2", "turn_system_cleared"),
        ("plain-1", "tool_result"),
    ] {
        assert!(
            how.iter()
                .any(|(send, mode)| send.ends_with(&format!("\"{id}\"]")) && mode == expected),
            "{id} did not go out as {expected}: {how:?}"
        );
    }

    // What the stand-in was given: from the request that landed the note on, every
    // request lists exactly that note, with the same anchor and text.
    let seen: Vec<Value> = std::fs::read_to_string(folder.join("seen.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let first = seen
        .iter()
        .position(|line| {
            line["notes"]
                .as_array()
                .is_some_and(|notes| !notes.is_empty())
        })
        .unwrap_or_else(|| panic!("no request listed a note: {seen:?}"));
    let listed = json!([{"after_tool_use_id": "call_each", "text": "NOTE 2"}]);
    assert!(seen.len() >= first + 2, "no later request: {seen:?}");
    for line in &seen[first..] {
        assert_eq!(line["notes"], listed, "{seen:?}");
        assert_eq!(line["placed"], json!(["call_each"]), "{seen:?}");
    }
    // What the model received: each of those requests carries the note right after the
    // result of `call_each`, once, and never inside a tool result.
    let carrying: Vec<Vec<Value>> = rig
        .captures()
        .iter()
        .map(|capture| messages(capture).as_array().cloned().unwrap_or_default())
        .filter(|list| {
            list.iter()
                .any(|m| m["role"] == "system" && m["content"] == "NOTE 2")
        })
        .collect();
    assert_eq!(carrying.len(), seen.len() - first, "{carrying:?}");
    for list in &carrying {
        let at = list
            .iter()
            .position(|m| m["role"] == "tool" && m["tool_call_id"] == "call_each")
            .unwrap_or_else(|| panic!("no result of call_each: {list:?}"));
        assert_eq!(
            list[at + 1],
            json!({"role": "system", "content": "NOTE 2"}),
            "{list:?}"
        );
        let text = Value::Array(list.clone()).to_string();
        assert_eq!(text.matches("NOTE 2").count(), 1, "{text}");
        assert!(text.contains("PROBE_TOOL\\n\\nPLAIN_REMINDER"), "{text}");
    }
    // The note's receipt names its call, and readers see it as a notice there.
    let receipt = rig.call(&mc, "session.send", note(2)).await;
    assert_eq!(receipt["delivered"]["as"], "step", "{receipt}");
    let call_key = receipt["delivered"]["call_key"]
        .as_str()
        .unwrap_or_else(|| panic!("no call key: {receipt}"))
        .to_owned();
    assert!(call_key.ends_with("/call_each"), "{receipt}");
    let facts = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
    let notices: Vec<Value> = facts["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| entry["notices"].as_array().cloned().unwrap_or_default())
        .filter(|notice| notice["send_id"] == "note-2")
        .collect();
    assert_eq!(notices.len(), 1, "{facts}");
    assert_eq!(notices[0]["call_key"], call_key.as_str(), "{facts}");
    assert_eq!(notices[0]["delivered_as"], "turn_system_cleared", "{facts}");
    assert_eq!(notices[0]["text"], "NOTE 2", "{facts}");
    assert!(
        !facts
            .to_string()
            .contains("\"mode\":\"turn_system_cleared\""),
        "the note became a message of its own: {facts}"
    );
    rig.running.shutdown().await;
}

/// A turn note that lands on a tool result of a request the plugin joins from its last
/// one is placed by the auth plugin only, as on a fully rendered request: its text is
/// never also appended to the tool result. Two turns run on a session that renders from
/// a compaction plan (only such a session is answered short), with the stand-in auth
/// plugin of [`real_opencode2_turn_notes_reach_the_auth_plugin_on_every_later_request`]
/// reporting from the start that the model takes notes. A template reminder is sent
/// while the first turn's tool call is held, so it lands on that call's result, in the
/// request that follows it, and that request must have gone out joined.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_turn_note_on_a_joined_request_is_not_appended_to_its_tool_result() {
    let recording = crate::opencode2::retry_observation::start().await;
    let repo = std::path::PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ));
    let template: cortexkit_role_llm_runner::delivery_order::Template =
        serde_json::from_value(json!({"id": "note", "text": "NOTE {n}",
            "slots": {"n": {"type": "integer", "min": 1, "max": 9}}}))
        .unwrap();
    let digest = cortexkit_role_llm_runner::delivery_order::template_digest(&template);
    let label = "real-opencode2-joined-turn-note".to_owned();
    let folder = crate::tests::scratch::scratch(&label);
    std::fs::write(folder.join("supported.json"), r#"{"probe": true}"#).unwrap();
    let hosts = crate::opencode2::Hosts {
        plugins: vec![repo.join("tests/fixtures/turn-notes-auth-opencode2")],
        env: std::collections::BTreeMap::from([(
            "THALAMUS_TEST_TURN_NOTES".to_owned(),
            folder.to_string_lossy().into_owned(),
        )]),
        ..Default::default()
    };
    let provider = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_full(&label, Some(provider), hosts, false, None).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_joinedturnnote01");
    let reference = binding.session_ref().unwrap();
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    managed["senders"] = json!([{"module": "magic-context", "templates": [template.clone()]}]);
    let mut mc = binding.clone();
    mc.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN with a turn note.", "send_id": "turn-1",
                "model": model(), "plan": managed}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    // The tool call is held, and the stand-in has reported that the model takes notes.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let calls = rig
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, body)| module == "aft" && body["name"] == "bash")
            .count();
        let supported = rig
            .runner
            .session(&reference)
            .unwrap()
            .and_then(|session| session.turn_notes.models.get("probe").copied());
        if calls >= 1 && supported == Some(true) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the tool call never started, or the stand-in never reported: calls={calls} supported={supported:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let note = json!({"send_id": "note-1", "delivery": ["turn_system_cleared", "tool_result"],
        "template": {"id": "note", "digest": digest, "slots": {"n": 1}}});
    let accepted = rig.call(&mc, "session.send", note.clone()).await;
    assert!(accepted.get("code").is_none(), "{accepted}");
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    // A later turn sends the note's history again.
    let later = rig
        .turn(
            &binding,
            json!({"prompt": "A later question.", "send_id": "turn-2"}),
        )
        .await;
    assert_eq!(later["state"], "completed", "{later}");
    let receipt = rig.call(&mc, "session.send", note).await;
    assert_eq!(receipt["delivered"]["as"], "step", "{receipt}");
    let sends: Vec<super::SendRecord> = rig.runner.store.read(&reference, |tx| tx.sends()).unwrap();
    assert!(
        sends
            .iter()
            .any(|send| send.send_id.ends_with("\"note-1\"]")
                && send.delivery == "turn_system_cleared"),
        "the reminder did not go out as a turn note: {:?}",
        sends
            .iter()
            .map(|send| (&send.send_id, &send.delivery))
            .collect::<Vec<_>>()
    );
    let requests: Vec<Vec<String>> = rig
        .captured_messages()
        .into_iter()
        .map(|messages| messages.into_iter().skip(1).collect())
        .collect();
    assert_eq!(
        requests.len(),
        3,
        "a tool call, its answer, and the later turn: {requests:?}"
    );
    // From the request it landed in, the model receives the note once: as the system
    // message the auth plugin placed, never inside the tool result.
    for request in &requests[1..] {
        let text = request.join("\n");
        assert_eq!(text.matches("NOTE 1").count(), 1, "{text}");
        assert!(
            text.contains("PROBE_TOOL") && !text.contains("PROBE_TOOL\\n\\nNOTE 1"),
            "the note is in its tool result: {text}"
        );
    }
    // A render's report is sent after its request has gone out.
    let native = native_of(&rig, &binding);
    let reports = || -> Vec<Value> {
        recording
            .rows(&native)
            .into_iter()
            .filter(|row| row["kind"] == "step_report")
            .map(|row| row["joined"].clone())
            .collect()
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while reports().len() < requests.len() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a render went unreported: {:?}",
            reports()
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let joined = reports();
    assert_eq!(
        joined[1]["short"], true,
        "the request the note landed in didn't go out joined: {joined:?}"
    );
    rig.running.shutdown().await;
}

/// A stand-in for an auth plugin that applies the session cache policy, written into the
/// folder `THALAMUS_TEST_CACHE_POLICY` names and loaded into the shared server the way the
/// real auth plugins are (`opencode2.hosts.plugins`). On each primary model request it
/// reads the routing handle's `cache()` and `tool_wait()`, logs both to `seen.jsonl`, and
/// reports a `response` touch with a one-hour lifetime. While one of the session's plan tool
/// calls is held, it logs `tool_wait()` once per call, and once a `warm` file appears in
/// the folder it reports one `warm` touch for that call and logs the touch's `at`, as a
/// plugin keeping the cache warm through a long tool wait does.
const CACHE_POLICY_AUTH_STAND_IN: &str = r#"import { appendFileSync, existsSync } from "node:fs";
import { join } from "node:path";

const folder = process.env.THALAMUS_TEST_CACHE_POLICY;
const TTL_MS = 3_600_000;
const watched = new Set();
const waits = new Set();
const warmed = new Set();
const log = (line) => appendFileSync(join(folder, "seen.jsonl"), `${JSON.stringify(line)}\n`);
const handleFor = (session) => globalThis[Symbol.for("cortexkit.routing")]?.(session);

function watch(session) {
  if (watched.has(session)) return;
  watched.add(session);
  setInterval(() => {
    const handle = handleFor(session);
    const wait = handle?.tool_wait();
    if (!wait) return;
    const key = `${session}\n${wait.since}`;
    if (!waits.has(key)) {
      waits.add(key);
      log({ session, kind: "tool_wait", tool_wait: wait });
    }
    if (existsSync(join(folder, "warm")) && !warmed.has(key)) {
      warmed.add(key);
      const at = Date.now();
      handle.report({ kind: "cache_touch", at, ttl_ms: TTL_MS, source: "warm" });
      log({ session, kind: "warm", at });
    }
  }, 100).unref?.();
}

export default {
  id: "cache-policy-auth-stand-in",
  async setup(ctx) {
    if (!folder) return;
    await ctx.session.hook("http.request", async (draft) => {
      if (draft.kind !== "primary") return;
      const handle = handleFor(draft.sessionID);
      if (!handle) return;
      const at = Date.now();
      log({ session: draft.sessionID, kind: "request", cache: handle.cache(), tool_wait: handle.tool_wait(), at });
      handle.report({ kind: "cache_touch", at, ttl_ms: TTL_MS, source: "response" });
      watch(draft.sessionID);
    }, { providerID: "probe" });
  },
};
"#;

/// The session cache policy on a real OpenCode 2 server, with a stand-in auth plugin
/// ([`CACHE_POLICY_AUTH_STAND_IN`]) and a configuration listing the stand-in model's
/// provider, so the module declares `cache_policy`. A session whose plan carries `cache`
/// hands it to the plugin through `cache()` on every request of its run, exactly as the
/// plan carries it. While the run's plan tool call is held, `tool_wait()` names when the
/// call was handed to the module, and is `null` on every model request, when none runs.
/// The plugin's touches move the module's cache clock: a `response` touch at each request,
/// and a `warm` one during the tool wait, which counts as no step and no spend.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_cache_policy_reaches_the_auth_plugin_and_its_touches_move_the_clock() {
    let folder = crate::tests::scratch::scratch("real-opencode2-cache-policy-auth");
    let plugin = folder.join("plugin");
    std::fs::create_dir_all(&plugin).unwrap();
    std::fs::write(
        plugin.join("package.json"),
        r#"{"name": "cache-policy-auth-stand-in", "private": true, "type": "module", "main": "./index.mjs"}"#,
    )
    .unwrap();
    std::fs::write(plugin.join("index.mjs"), CACHE_POLICY_AUTH_STAND_IN).unwrap();
    let hosts = crate::opencode2::Hosts {
        plugins: vec![plugin],
        env: std::collections::BTreeMap::from([(
            "THALAMUS_TEST_CACHE_POLICY".to_owned(),
            folder.to_string_lossy().into_owned(),
        )]),
        cache_policy: vec!["probe".into()],
        ..Default::default()
    };
    let rig = Rig::start_hosting("real-opencode2-cache-policy", None, hosts).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("ses_cachepolicy01");
    let reference = binding.session_ref().unwrap();
    let describe = rig.call(&binding, "role.describe", json!({})).await;
    assert!(
        describe["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("cache_policy")),
        "{describe}"
    );
    let policy = json!({"ttl": "long", "keep_warm": "auto"});
    let mut named = plan(&["aft", "prefrontal-core"]);
    named["cache"] = policy.clone();
    let seen = || -> Vec<Value> {
        std::fs::read_to_string(folder.join("seen.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    };
    // Waits up to a minute for `done`, failing the test naming `what`.
    async fn wait_for(what: &str, done: impl Fn() -> bool) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        while !done() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{what} never happened"
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }
    let touch = || {
        rig.runner
            .cache_facts(&reference)
            .and_then(|facts| facts.touch)
    };

    let before = crate::now().0;
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN with a cache policy.", "send_id": "turn-1",
                "model": model(), "plan": named}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    // The tool call is held in the module: the plugin sees it as a tool wait.
    wait_for("the tool wait", || {
        seen().iter().any(|line| line["kind"] == "tool_wait")
    })
    .await;
    let wait = seen()
        .into_iter()
        .find(|line| line["kind"] == "tool_wait")
        .unwrap();
    let since = wait["tool_wait"]["since"].as_u64().unwrap();
    assert!(since >= before && since <= crate::now().0, "{wait}");
    // The request that asked for the call touched the cache.
    let response = touch().expect("no touch reached the module");
    assert_eq!(response.source, super::cache_policy::Source::Response);
    assert_eq!(
        response.expires_at(),
        Some(response.at + 3_600_000),
        "{response:?}"
    );
    // A warm during the wait moves the clock.
    std::fs::write(folder.join("warm"), "").unwrap();
    wait_for("the warm", || {
        touch().is_some_and(|touch| touch.source == super::cache_policy::Source::Warm)
    })
    .await;
    let warm_at = seen()
        .into_iter()
        .find(|line| line["kind"] == "warm")
        .unwrap()["at"]
        .as_u64()
        .unwrap();
    let warm = touch().unwrap();
    assert_eq!(warm.at, warm_at);
    assert!(warm.at >= response.at);
    assert_eq!(warm.expires_at(), Some(warm_at + 3_600_000));

    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    // Every request of the run read the plan's policy, and no tool wait: none ran then.
    let requests: Vec<Value> = seen()
        .into_iter()
        .filter(|line| line["kind"] == "request" && line["session"] == wait["session"])
        .collect();
    assert!(requests.len() >= 2, "{requests:?}");
    for request in &requests {
        assert_eq!(request["cache"], policy, "{requests:?}");
        assert_eq!(request["tool_wait"], Value::Null, "{requests:?}");
    }
    // The warm was no step and no spend: the session counted one step per model request,
    // and its run the same.
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(
        head["usage"]["steps"].as_u64(),
        Some(requests.len() as u64),
        "{head}"
    );
    let result = rig
        .call(&binding, "run.result", json!({"run_id": run_id}))
        .await;
    assert_eq!(
        result["usage"]["steps"].as_u64(),
        Some(requests.len() as u64),
        "{result}"
    );
    // The run's last request touched the cache after the warm.
    let last = touch().unwrap();
    assert_eq!(last.source, super::cache_policy::Source::Response);
    assert!(last.at >= warm_at, "{last:?}");
    rig.running.shutdown().await;
}

/// An image a tool answered with, stored while the OpenCode 2 codec didn't read a tool
/// result's `data:` URL as media, has no media record: a descriptors read serves the URL
/// itself and `session.media_read` knows no such image. At the next start the runner's
/// sweep finds the message in the server's own database, reads it back from the server
/// and puts in place the record and media index rows intake gives it now: the read then
/// serves its `media_ref` and its bytes. The session's history version rises exactly once;
/// a session whose tool answered with text alone keeps its version.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_tool_result_image_stored_without_a_media_record_gets_one() {
    use base64::Engine;
    let mut rig = Rig::start("real-opencode2-media-backfill").await;
    let png = base64::engine::general_purpose::STANDARD
        .decode(PNG)
        .unwrap();
    let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(&png);
    let reply = |content: Value| {
        rig.provider
            .tool_replies
            .lock()
            .unwrap()
            .insert(("aft".into(), "bash".into()), json!({"content": content}));
    };
    reply(json!([{"type": "text", "text": "PROBE_TOOL"}]));
    let plain = rig.binding("ses_mediabackfill02");
    let status = rig
        .turn(
            &plain,
            json!({"prompt": "TOOL_TURN, then answer.", "send_id": "plain-1",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    reply(json!([{"type": "text", "text": "PROBE_TOOL"},
        {"type": "image", "data": PNG, "mimeType": "image/png"}]));
    let binding = rig.binding("ses_mediabackfill01");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "TOOL_TURN, then answer.", "send_id": "image-1",
                "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let plain_reference = plain.session_ref().unwrap();
    let uri = |page: &Value| -> (String, Value) {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["message"]["content"][0]["type"] == "tool")
            .map(|entry| {
                (
                    entry["mid"].as_str().unwrap().to_owned(),
                    entry["message"]["content"][0]["state"]["content"][1]["uri"].clone(),
                )
            })
            .unwrap_or_else(|| panic!("no tool result read: {page}"))
    };
    let described = json!({"from_ordinal": 0, "limit": 50, "media": "descriptors"});
    let (mid, served) = uri(&rig.call(&binding, "session.read", described.clone()).await);
    assert_eq!(served["sha256"], sha256.as_str(), "{served}");

    // The record an earlier build wrote: no reference where the image is, and no media
    // index row.
    rig.store
        .with_conn(|c| {
            let (lineage, ordinal, payloads): (String, i64, String) = c.query_row(
                "SELECT m.lineage, m.ordinal, m.payloads FROM harness_runner_entry_media m
                 JOIN harness_runner_entry e USING(session_ref, lineage, ordinal)
                 WHERE e.session_ref=?1 AND e.mid=?2",
                [reference.as_str(), mid.as_str()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            let mut payloads: Vec<Value> = serde_json::from_str(&payloads).unwrap();
            payloads.retain(|payload| payload["reference"]["type"] != "media_ref");
            c.execute(
                "UPDATE harness_runner_entry_media SET payloads=?4
                 WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                rusqlite::params![
                    reference,
                    lineage,
                    ordinal,
                    Value::from(payloads).to_string()
                ],
            )?;
            c.execute(
                "DELETE FROM harness_runner_media WHERE session_ref=?1 AND mid=?2",
                [reference.as_str(), mid.as_str()],
            )?;
            // A store last served by a build before the backfill.
            c.execute_batch(
                "UPDATE harness_runner_display_rules SET applied=3;
                 UPDATE harness_runner_media_backfill_totals SET finished=0;",
            )
        })
        .unwrap();
    let (_, served) = uri(&rig.call(&binding, "session.read", described.clone()).await);
    assert!(
        served
            .as_str()
            .is_some_and(|url| url.starts_with("data:image/png")),
        "{served}"
    );
    let media_read = json!({"sha256": sha256, "offset": 0, "length": png.len()});
    let refused = rig
        .runner
        .dispatch(
            &binding,
            json!({"method": "session.media_read", "params": media_read})
                .to_string()
                .as_bytes(),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, super::errors::UNKNOWN_MEDIA, "{refused:?}");
    let version = |rig: &Rig, reference: &str| {
        rig.runner
            .session(reference)
            .unwrap()
            .unwrap()
            .history_version
    };
    let before = (version(&rig, &reference), version(&rig, &plain_reference));

    rig.restart().await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.media_backfill_step())
        .unwrap()
        .is_some()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the media backfill never finished"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    // A few more sweeps change nothing.
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    assert_eq!(
        version(&rig, &reference),
        before.0 + 1,
        "the fixed session's history version must rise exactly once"
    );
    assert_eq!(
        version(&rig, &plain_reference),
        before.1,
        "a session with no image was raised"
    );
    let (_, served) = uri(&rig.call(&binding, "session.read", described).await);
    assert_eq!(served["type"], "media_ref", "{served}");
    assert_eq!(served["sha256"], sha256.as_str(), "{served}");
    let read = rig.call(&binding, "session.media_read", media_read).await;
    assert_eq!(
        read,
        json!({"size": png.len(), "mime": "image/png", "data": PNG}),
        "{read}"
    );
    rig.running.shutdown().await;
}

/// A tool-result image from before the media boundary keeps its compaction
/// entry byte-for-byte; only the image stored after the boundary gets dimensions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_tool_result_media_sizes_respect_the_session_boundary() {
    use cortexkit_role_compaction::part::PartBody;

    async fn images(rig: &Rig, reference: &str, phase: &str) -> Vec<(String, Value)> {
        let session = rig.runner.session(reference).unwrap().unwrap();
        let rows = rig
            .runner
            .host_rows(reference, &session, None)
            .await
            .unwrap_or_else(|error| panic!("the {phase} images could not be read: {error:?}"))
            .unwrap();
        rig.runner.map_rows(reference, &session, &rows, None).await.unwrap()
            .into_iter().filter_map(|entry| {
                let part = entry.parts.iter().find_map(|part| {
                    let PartBody::Tool(tool) = &part.body else { return None; };
                    tool.attachments().iter().find(|attachment| {
                        matches!(&attachment.item, cortexkit_role_compaction::part::AttachmentItem::File(file) if file.mime == "image/png")
                    })
                })?;
                Some((serde_json::to_string(&entry).unwrap(), json!(part)))
            }).collect()
    }

    let mut rig = Rig::start("real-opencode2-media-boundary").await;
    rig.provider.tool_replies.lock().unwrap().insert(("aft".into(), "bash".into()), json!({
        "content":[{"type":"text","text":"PROBE_TOOL"}, {"type":"image","data":PNG,"mimeType":"image/png"}]
    }));
    let binding = rig.binding("ses_mediaboundary01");
    let reference = binding.session_ref().unwrap();
    let first = rig
        .turn(
            &binding,
            json!({"prompt":"TOOL_TURN, then answer.", "send_id":"image-old",
        "model":model(), "plan":plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    // Reproduce the store an older build wrote before any compaction reader
    // saw the historical entry. The next newly indexed message fixes its boundary.
    rig.store
        .with_conn(|db| {
            db.execute(
                "DELETE FROM harness_runner_media_boundary WHERE session_ref=?1",
                [&reference],
            )
        })
        .unwrap();
    let old = images(&rig, &reference, "pre-boundary").await;
    assert_eq!(old.len(), 1, "{old:?}");
    assert!(old[0].1.get("size").is_none());
    let second = rig
        .turn(
            &binding,
            json!({"prompt":"TOOL_TURN EACH_TOOL, then answer.", "send_id":"image-new"}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    let new = images(&rig, &reference, "post-boundary").await;
    assert_eq!(new.len(), 2, "{new:?}");
    assert_eq!(new[0], old[0]);
    if cfg!(feature = "test-support") {
        assert_eq!(new[1].1["size"], 70);
        assert_eq!(new[1].1["width"], 1);
        assert_eq!(new[1].1["height"], 1);
    } else {
        assert_eq!(new[1].1, old[0].1);
    }
    let boundary = |rig: &Rig| {
        rig.store
            .with_conn(|db| {
                db.query_row(
            "SELECT (SELECT ordinal FROM harness_runner_media_boundary WHERE session_ref=?1)",
            [&reference], |row| row.get::<_, Option<i64>>(0),
        )
            })
            .unwrap()
    };
    let stored = boundary(&rig);
    assert_eq!(stored.is_some(), cfg!(feature = "test-support"));
    rig.restart().await;
    // The restarted module can keep the worker parked until its next send.
    // The boundary remains readable while no host is serving the transcript.
    assert_eq!(boundary(&rig), stored);
    rig.running.shutdown().await;
}

/// One entry of a descriptors read page as [`descriptor_rows_checked`] reports it.
type CheckedEntry = (String, String, Vec<String>, Result<(), String>);

/// Each entry of a descriptors read page as a provider checks it under the OpenCode 2
/// profile: its message id, its row's type, the part keys it serves and the verdict of
/// `ReadMessage::check_descriptor_rows`.
fn descriptor_rows_checked(page: &Value) -> Vec<CheckedEntry> {
    page["messages"]
        .as_array()
        .unwrap_or_else(|| panic!("no entries read: {page}"))
        .iter()
        .map(|entry| {
            let keys = entry["part_digests"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|row| row["part"].as_str().unwrap_or_default().to_owned())
                .collect();
            let checked = serde_json::from_value::<cortexkit_role_llm_runner::read::ReadMessage>(
                entry.clone(),
            )
            .map_err(|error| format!("decode: {error}"))
            .and_then(|read| {
                read.check_descriptor_rows(crate::compaction::OPENCODE2_SERIALIZER_PROFILE)
            });
            (
                entry["mid"].as_str().unwrap_or_default().to_owned(),
                entry["message"]["type"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                keys,
                checked,
            )
        })
        .collect()
}

/// Every OpenCode 2 row kind the runner contract counts parts for, as OpenCode 2.2.3
/// stores it, imported through the server's own session import as OpenCode itself, a
/// person's attached client or another plugin writes them: a prompt, a synthetic notice,
/// an instructions notice, an activated skill, a folder switch and a foreground shell
/// run, beside a background shell run, which is no entry. Once the session is adopted, a
/// descriptors read serves every entry with a part digest for each part the contract
/// counts, keyed `text` as the runner keys the row's one text, and a provider's check
/// accepts each. Records an earlier build stored with too few (none for a notice, skill,
/// folder-switch or shell row, a prompt's files alone) fail that check; the next start
/// replaces them, raising the session's history version exactly once, while a session
/// with nothing to replace keeps its version, and the read passes again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_every_row_kind_reads_a_part_digest_per_part_and_old_records_are_replaced() {
    let mut rig = Rig::start("real-opencode2-part-digests").await;
    let start_ms = 1_790_000_000_000u64;
    let mid = |session: u64, k: u64| {
        format!(
            "msg_{:012x}PDGS{:010}",
            (start_ms + session * 100 + k) * 0x1000,
            session * 10 + k
        )
    };
    let import = |id: &str, rows: Vec<Value>| {
        let mut info = server_api(
            &rig,
            "POST",
            "/api/session",
            Some(&json!({"location": {"directory": rig.root.join(format!("project-{id}"))}})),
        )["data"]
            .clone();
        info["id"] = json!(id);
        let imported = server_api(
            &rig,
            "POST",
            "/api/experimental/session/import",
            Some(&json!({"info": info, "messages": rows})),
        );
        assert_eq!(imported["data"]["id"], json!(id), "{imported}");
    };
    let kinds_id = "ses_partdigests01";
    let kinds = rig.binding(kinds_id);
    let folder = rig.root.join(format!("project-{kinds_id}"));
    let at = |k: u64| start_ms + 100 + k;
    // The system and synthetic rows follow the OpenCode 2.2.3 rows recorded in the
    // cortexkit-role-llm-runner crate's display vectors (`display-opencode-v2.json`), the
    // skill, folder-switch and shell rows that file's hand-made ones.
    let rows = vec![
        json!({"id": mid(1, 0), "type": "user", "text": "PART_DIGESTS_PROMPT",
            "time": {"created": at(0)}}),
        json!({"id": mid(1, 1), "type": "synthetic", "text": "PART_DIGESTS synthetic notice",
            "time": {"created": at(1)}}),
        json!({"id": mid(1, 2), "type": "system",
            "text": "<context key=\"parts\">\nPART_DIGESTS_INSTRUCTION\n</context>",
            "description": "Instructions updated: api/parts",
            "metadata": {"notice": "instructions", "instructionSources": ["api/parts"]},
            "time": {"created": at(2)}}),
        json!({"id": mid(1, 3), "type": "skill", "skill": "fixture", "name": "fixture",
            "text": "PART_DIGESTS skill text", "time": {"created": at(3)}}),
        json!({"id": mid(1, 4), "type": "location-switched",
            "location": {"directory": folder}, "time": {"created": at(4)}}),
        json!({"id": mid(1, 5), "type": "shell", "shellID": "sh_partsfg",
            "command": "echo parts", "status": "exited", "exit": 0,
            "output": {"output": "parts\n", "cursor": 6, "size": 6, "truncated": false},
            "time": {"created": at(5), "completed": at(6)}}),
        json!({"id": mid(1, 6), "type": "shell", "shellID": "sh_partsbg",
            "command": "echo background", "status": "exited", "exit": 0,
            "metadata": {"background": true},
            "output": {"output": "background\n", "cursor": 11, "size": 11, "truncated": false},
            "time": {"created": at(7), "completed": at(8)}}),
        json!({"id": mid(1, 7), "type": "user", "text": "PART_DIGESTS_AFTER",
            "time": {"created": at(9)}}),
    ];
    import(kinds_id, rows);
    // A session whose every record is right.
    let plain_id = "ses_partdigests02";
    let plain = rig.binding(plain_id);
    import(
        plain_id,
        vec![
            json!({"id": mid(2, 0), "type": "user", "text": "PART_DIGESTS_PLAIN",
            "time": {"created": start_ms + 200}}),
        ],
    );
    for (n, binding) in [&kinds, &plain].into_iter().enumerate() {
        let started = rig
            .call(
                binding,
                "harness.host_start",
                json!({"send_id": format!("parts-start-{n}"), "plan": plan(&["prefrontal-core"]),
                    "model": model()}),
            )
            .await;
        assert_eq!(started["started"], true, "{started}");
        rig.call(
            binding,
            "session.adopt",
            json!({"send_id": format!("parts-adopt-{n}"), "plan": plan(&["prefrontal-core"])}),
        )
        .await;
    }
    let described = json!({"from_ordinal": 1, "limit": 50, "media": "descriptors"});
    let expected: Vec<(String, &str)> = [
        (0, "user"),
        (1, "synthetic"),
        (2, "system"),
        (3, "skill"),
        (4, "location-switched"),
        (5, "shell"),
        (7, "user"),
    ]
    .into_iter()
    .map(|(k, kind)| (mid(1, k), kind))
    .collect();
    // Every entry passes a provider's check, and each imported row serves its one part.
    let all_pass = |page: &Value| {
        let checked = descriptor_rows_checked(page);
        for (mid, kind, keys, verdict) in &checked {
            assert_eq!(verdict, &Ok(()), "{kind} {mid}: {page}");
            if let Some((_, expected)) = expected.iter().find(|(id, _)| id == mid) {
                assert_eq!(kind, expected, "{page}");
                assert_eq!(keys, &["text"], "{kind} {mid}: {page}");
            }
        }
        for (id, kind) in &expected {
            assert!(
                checked.iter().any(|(mid, ..)| mid == id),
                "the {kind} row {id} was not read: {page}"
            );
        }
        assert!(
            !checked.iter().any(|(id, ..)| *id == mid(1, 6)),
            "a background shell run was read as an entry: {page}"
        );
    };
    all_pass(&rig.call(&kinds, "session.read", described.clone()).await);
    for (_, _, _, verdict) in
        descriptor_rows_checked(&rig.call(&plain, "session.read", described.clone()).await)
    {
        assert_eq!(verdict, Ok(()));
    }

    // The records an earlier build stored: no part digest for the notice, skill,
    // folder-switch and shell rows, and a prompt's files alone (here none), as a build
    // that didn't yet list a part digest for every part these rows have stored them.
    let reference = kinds.session_ref().unwrap();
    let plain_reference = plain.session_ref().unwrap();
    rig.store
        .with_conn(|c| {
            c.execute(
                "UPDATE harness_runner_entry_media SET parts='[]'
                 WHERE (session_ref, lineage, ordinal) IN (
                     SELECT session_ref, lineage, ordinal FROM harness_runner_entry
                     WHERE session_ref=?1 AND role IN ('user','system'))",
                [reference.as_str()],
            )?;
            c.execute_batch(
                "UPDATE harness_runner_display_rules SET applied=4;
                 UPDATE harness_runner_media_backfill_totals SET finished=1;",
            )
        })
        .unwrap();
    let short = descriptor_rows_checked(&rig.call(&kinds, "session.read", described.clone()).await);
    for (id, kind) in &expected {
        let (_, _, keys, verdict) = short.iter().find(|(mid, ..)| mid == id).unwrap();
        assert!(keys.is_empty(), "{kind} {id} {keys:?}");
        assert_eq!(
            verdict.as_ref().unwrap_err(),
            "part_digests row count 0 does not match top-level part count 1",
            "{kind} {id}"
        );
    }
    let version = |rig: &Rig, reference: &str| {
        rig.runner
            .session(reference)
            .unwrap()
            .unwrap()
            .history_version
    };
    let before = (version(&rig, &reference), version(&rig, &plain_reference));

    rig.restart().await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    for reference in [&reference, &plain_reference] {
        while rig
            .runner
            .store
            .snapshot(reference, |tx| tx.media_backfill_step())
            .unwrap()
            .is_some()
        {
            assert!(
                std::time::Instant::now() < deadline,
                "the backfill never finished"
            );
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }
    // A few more sweeps change nothing.
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    assert_eq!(
        version(&rig, &reference),
        before.0 + 1,
        "the fixed session's history version must rise exactly once"
    );
    assert_eq!(
        version(&rig, &plain_reference),
        before.1,
        "a session with nothing to replace was raised"
    );
    all_pass(&rig.call(&kinds, "session.read", described.clone()).await);
    rig.running.shutdown().await;
}

/// One request the stand-in model received: its path, its body's JSON text exactly as the
/// stand-in recorded it (its members and every object's keys in the order the request
/// carried them), and its headers by lowercase name.
struct RawRequest {
    path: String,
    body: String,
    headers: Value,
}

/// Every request the stand-in model received.
fn raw_requests(rig: &Rig) -> Vec<RawRequest> {
    #[derive(serde::Deserialize)]
    struct Captured {
        captures: Vec<Capture>,
    }
    #[derive(serde::Deserialize)]
    struct Capture {
        path: String,
        body: Box<serde_json::value::RawValue>,
        #[serde(default)]
        headers: Value,
    }
    let body = std::process::Command::new("curl")
        .args(["-s", &format!("http://127.0.0.1:{}/", rig.port)])
        .output()
        .unwrap()
        .stdout;
    serde_json::from_slice::<Captured>(&body)
        .unwrap()
        .captures
        .into_iter()
        .map(|capture| RawRequest {
            path: capture.path,
            body: capture.body.get().to_owned(),
            headers: capture.headers,
        })
        .collect()
}

/// A JSON object's members in their own order, each as its JSON text.
struct Members(Vec<(String, Box<serde_json::value::RawValue>)>);

impl<'de> serde::Deserialize<'de> for Members {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visit;
        impl<'de> serde::de::Visitor<'de> for Visit {
            type Value = Members;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Members, A::Error> {
                let mut members = Vec::new();
                while let Some(member) = map.next_entry()? {
                    members.push(member);
                }
                Ok(Members(members))
            }
        }
        deserializer.deserialize_map(Visit)
    }
}

/// Whether request body `fork` is request body `head` with messages appended: every
/// member other than `messages` byte for byte the same, in the same order, and each of the
/// head's messages byte for byte the same, apart from at most one that differs only by a
/// prompt-cache breakpoint (`cache_control`), the one OpenCode moves to the newest
/// messages. Answers the fork's messages after the head's and the position of the head
/// message that lost its breakpoint, or why it isn't one.
fn appended_to(head: &str, fork: &str) -> Result<(Vec<Value>, Option<usize>), String> {
    appended_to_field(head, fork, "messages", None)
}

/// Compare all ordered members, including those after the conversation. The caller may
/// check a session-specific affinity member separately rather than require equal values.
fn appended_to_field(
    head: &str,
    fork: &str,
    field: &str,
    affinity: Option<&str>,
) -> Result<(Vec<Value>, Option<usize>), String> {
    let head: Members = serde_json::from_str(head).map_err(|e| e.to_string())?;
    let fork: Members = serde_json::from_str(fork).map_err(|e| e.to_string())?;
    let names = |members: &Members| {
        members
            .0
            .iter()
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>()
    };
    if names(&head) != names(&fork) {
        return Err(format!(
            "members differ: {:?} / {:?}",
            names(&head),
            names(&fork)
        ));
    }
    let mut extension = None;
    for ((name, head), (_, fork)) in head.0.iter().zip(&fork.0) {
        if name != field {
            if affinity != Some(name.as_str()) && head.get() != fork.get() {
                return Err(format!(
                    "member {name} differs:\n{}\n{}",
                    head.get(),
                    fork.get()
                ));
            }
            continue;
        }
        let head: Vec<Box<serde_json::value::RawValue>> =
            serde_json::from_str(head.get()).map_err(|e| e.to_string())?;
        let fork: Vec<Box<serde_json::value::RawValue>> =
            serde_json::from_str(fork.get()).map_err(|e| e.to_string())?;
        if fork.len() <= head.len() {
            return Err(format!(
                "{} messages after the head's {}",
                fork.len(),
                head.len()
            ));
        }
        let mut moved = Vec::new();
        for (at, (head, fork)) in head.iter().zip(&fork).enumerate() {
            if head.get() == fork.get() {
                continue;
            }
            let decoded = |raw: &serde_json::value::RawValue| {
                without_breakpoints(&serde_json::from_str::<Value>(raw.get()).unwrap())
            };
            if decoded(head) != decoded(fork) {
                return Err(format!(
                    "message {at} differs:\n{}\n{}",
                    head.get(),
                    fork.get()
                ));
            }
            moved.push(at);
        }
        if moved.len() > 1 {
            return Err(format!(
                "messages {moved:?} of the head's lost a breakpoint"
            ));
        }
        let appended = fork[head.len()..]
            .iter()
            .map(|raw| serde_json::from_str(raw.get()).unwrap())
            .collect();
        extension = Some((appended, moved.first().copied()));
    }
    extension.ok_or_else(|| format!("no {field}"))
}

/// The headers that carry a session's affinity identity on the provider request.
const AFFINITY_HEADERS: &[&str] = &["x-session-affinity", "x-session-id", "x-opencode-session"];

/// What a fork must never change about its head: its transcript and its head read, its
/// usage included.
async fn head_state(rig: &Rig, binding: &super::Binding) -> (Value, Value) {
    (
        rig.call(
            binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await,
        rig.call(binding, "session.head", json!({})).await,
    )
}

/// A fork's ask through the dispatch, refusals included.
async fn fork_ask(
    rig: &Rig,
    binding: &super::Binding,
    fork: &str,
    ask: &str,
    question: &str,
) -> Result<Value, super::Refusal> {
    let body = json!({"method": "session.fork_ask",
        "params": {"fork_id": fork, "ask_id": ask, "question": question}})
    .to_string();
    rig.runner
        .dispatch(binding, body.as_bytes())
        .await
        .map(|text| serde_json::from_str(&text).unwrap())
}

/// The fork proof on one provider route (llm-runner `fork_answer`): a head runs two
/// turns, a fork is prepared and asked twice, and each fork request is the head's last
/// request byte for byte with the fork's messages after it, apart from at most the one
/// prompt-cache breakpoint OpenCode moves to the newest message. The second ask carries
/// the first question and its answer. Nothing of the head changes: its transcript, its
/// head read (usage included) and its event log. After the head's turn is undone, the
/// next ask is refused `fork_base_unavailable` and reaches no model. `path` is the route
/// the stand-in records the provider's requests under. On a route that marks prompt-cache
/// breakpoints (`breakpoints`), the only byte that differs is the breakpoint OpenCode
/// moves from the head's last message to the fork's newest one, which the provider's
/// cache allows; on any other route nothing differs.
async fn fork_proof(
    rig: &Rig,
    binding: &super::Binding,
    model: Value,
    path: &str,
    breakpoints: bool,
) {
    let mut head_plan = plan(&["aft", "prefrontal-core"]);
    head_plan["fork_callers"] = json!(["prefrontal-core"]);
    let status = rig
        .turn(
            binding,
            json!({"prompt": "First head turn.", "send_id": "head-1", "model": model, "plan": head_plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let status = rig
        .turn(
            binding,
            json!({"prompt": "Second head turn.", "send_id": "head-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let before = head_state(rig, binding).await;
    let native = native_of(rig, binding);
    let history_path = format!("/api/session/{native}/message?order=asc&limit=100");
    let stored_before = server_api(rig, "GET", &history_path, None)["data"].clone();
    let events = rig.runner.store.last_cursor(&reference).unwrap();
    let requests = |rig: &Rig| -> Vec<RawRequest> {
        raw_requests(rig)
            .into_iter()
            .filter(|request| request.path.ends_with(path))
            .collect()
    };
    let head_request = requests(rig).pop().expect("the head's request");
    let head = head_request.body.clone();
    let head_messages = serde_json::from_str::<Value>(&head).unwrap()["messages"]
        .as_array()
        .unwrap()
        .len();
    // The breakpoint a route marks moves from the head's last message to the fork's
    // newest; nothing else moves.
    let moved = breakpoints.then_some(head_messages - 1);

    let fork = rig.call(binding, "session.fork_prepare", json!({})).await["fork_id"]
        .as_str()
        .expect("a fork id")
        .to_owned();
    let child = rig
        .runner
        .store
        .read(&reference, |tx| tx.fork::<super::fork::ForkRecord>(&fork))
        .unwrap()
        .unwrap()
        .child;
    let request_count = requests(rig).len();
    let first = fork_ask(rig, binding, &fork, "first", "FORK_FIRST private question")
        .await
        .unwrap();
    assert_eq!(first["finish"], "end_turn", "{first}");
    assert_eq!(first["answer"], "PROBE_DONE", "{first}");
    assert_eq!(first["usage"]["steps"], 1, "{first}");
    // A parented child on 2.3.0 reports into its parent and wakes it. Forks are root
    // sessions, so even after completion neither a stored head row nor a request appears.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert_eq!(requests(rig).len(), request_count + 1);
    assert_eq!(
        server_api(rig, "GET", &history_path, None)["data"],
        stored_before,
        "the fork wrote into the head's native history"
    );
    let sent = requests(rig);
    let fork_request = sent.last().unwrap();
    let (appended, lost) = appended_to(&head, &fork_request.body).unwrap_or_else(|why| {
        panic!("the fork's request isn't the head's last request with its question after it: {why}")
    });
    assert_eq!(lost, moved, "the one breakpoint OpenCode moves");
    // On 2.3.0 a parented child reports into its parent, so this fork is a root
    // session with its own identity and no parent header.
    let carried: Vec<&str> = AFFINITY_HEADERS
        .iter()
        .copied()
        .filter(|name| head_request.headers.get(*name).is_some())
        .collect();
    assert!(
        !carried.is_empty(),
        "no affinity header: {}",
        head_request.headers
    );
    for name in carried {
        assert_eq!(fork_request.headers[name], child.as_str(), "{name}");
    }
    assert_eq!(fork_request.headers["x-opencode-session-id"], child);
    assert!(
        fork_request
            .headers
            .get("x-opencode-parent-session-id")
            .is_none(),
        "{}",
        fork_request.headers
    );
    assert!(
        json!(appended)
            .to_string()
            .contains("FORK_FIRST private question"),
        "{appended:?}"
    );

    let second = fork_ask(rig, binding, &fork, "second", "FORK_SECOND question")
        .await
        .unwrap();
    assert_eq!(second["finish"], "end_turn", "{second}");
    let sent = requests(rig);
    let (appended, lost) = appended_to(&head, &sent.last().unwrap().body).unwrap_or_else(|why| {
        panic!("the second ask's request isn't based on the head's last request: {why}")
    });
    assert_eq!(lost, moved, "the one breakpoint OpenCode moves");
    let appended = json!(appended).to_string();
    for text in [
        "FORK_FIRST private question",
        "PROBE_DONE",
        "FORK_SECOND question",
    ] {
        assert!(appended.contains(text), "{text} missing from {appended}");
    }
    // A stored answer replays without a model call.
    assert_eq!(
        fork_ask(rig, binding, &fork, "first", "FORK_FIRST private question")
            .await
            .unwrap(),
        first
    );
    assert_eq!(requests(rig).len(), sent.len());

    // The head never saw the fork.
    assert_eq!(
        head_state(rig, binding).await,
        before,
        "the fork changed the head"
    );
    assert_eq!(rig.runner.store.last_cursor(&reference).unwrap(), events);

    // A person undoes the head's second turn: the fork's base is gone.
    let messages = before.0["messages"].as_array().unwrap().clone();
    let prompts: Vec<&str> = messages
        .iter()
        .filter(|entry| entry["message"]["type"] == "user")
        .filter_map(|entry| entry["message"]["id"].as_str())
        .collect();
    let native = native_of(rig, binding);
    let version = || {
        rig.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .history_version
    };
    let undone_from = version();
    server_api(
        rig,
        "POST",
        &format!("/api/session/{native}/revert/stage"),
        Some(&json!({"messageID": prompts[1]})),
    );
    server_api(
        rig,
        "POST",
        &format!("/api/session/{native}/revert/commit"),
        None,
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while version() == undone_from {
        assert!(
            std::time::Instant::now() < deadline,
            "the undo never reached the runner"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let count = requests(rig).len();
    let refused = fork_ask(
        rig,
        binding,
        &fork,
        "after-undo",
        "must not reach the model",
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "fork_base_unavailable", "{refused:?}");
    assert_eq!(
        requests(rig).len(),
        count,
        "a refused base reached the model"
    );
    assert_eq!(
        rig.call(binding, "session.fork_end", json!({"fork_id": fork}))
            .await,
        json!({"fork_id": fork, "ended": true})
    );
}

/// The messages of provider request body `body`, with any prompt-cache breakpoint taken
/// out, so two requests can be compared message by message.
fn request_messages(body: &str) -> Vec<Value> {
    serde_json::from_str::<Value>(body).unwrap()["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(without_breakpoints)
        .collect()
}

/// A fork's base is the head's newest request as the plugin kept it, whether or not the
/// module answered that request. A head that sent requests without asking the module, and
/// is given a fork caller only afterwards, is forked at once, with no further request of
/// its own; so is a head that named its caller from its first send, and such a head asks
/// the module no more than any other. The base carries the head's finished answer as the
/// head's own next request carries it: that request starts with the fork's base. A fork
/// keeps its base when the head runs on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_fork_is_based_on_the_request_the_plugin_kept() {
    let recording = crate::opencode2::retry_observation::start().await;
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-fork-kept-base", Some(mc)).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "FORK_TOOL_OUTPUT"}]}),
    );
    for from_start in [false, true] {
        let binding = rig.binding(if from_start {
            "ses_fork_named_at_start"
        } else {
            "ses_fork_named_later"
        });
        let mut head_plan = plan(&["aft", "prefrontal-core"]);
        head_plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
        if from_start {
            head_plan["fork_callers"] = json!(["prefrontal-core"]);
        }
        // The first request sets the session up; the requests after it can go out
        // without asking, as those of a head in use do.
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "Establish this head's plan.", "send_id": "warm-up",
                    "model": model(), "plan": head_plan}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let native = native_of(&rig, &binding);
        let reports = || -> Vec<Value> {
            recording
                .rows(&native)
                .into_iter()
                .filter(|row| row["kind"] == "step_report")
                .map(|row| row["asked"].clone())
                .collect()
        };
        wait_until("the first head request was not reported", || {
            reports().len() == 1
        })
        .await;
        let requests_before = raw_requests(&rig).len();
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "TWO_TOOLS in this head turn, then answer.", "send_id": "tools",
                    "model": model(), "plan": head_plan}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let requests = raw_requests(&rig).len() - requests_before;
        assert_eq!(requests, 2, "a tool-calling request and its final answer");
        wait_until("the head's renders were not all reported", || {
            reports().len() == requests + 1
        })
        .await;
        // Naming a fork caller gives a head's requests nothing more to ask for. While
        // steps are recorded every request asks, because a recorded request can't be
        // joined to the last one.
        if steps_recorded() {
            assert!(
                reports()
                    .iter()
                    .skip(1)
                    .all(|asked| asked["must"].is_string() && asked["unasked_at_ms"].is_null()),
                "a recorded request of the head went out without asking: {:?}",
                reports()
            );
        } else {
            assert!(
                reports()
                    .iter()
                    .skip(1)
                    .any(|asked| asked["unasked_at_ms"].is_u64()),
                "no request of the head went out without asking: {:?}",
                reports()
            );
        }
        if !from_start {
            head_plan["fork_callers"] = json!(["prefrontal-core"]);
            let reply = rig
                .call(
                    &binding,
                    "session.refresh",
                    json!({"plan": head_plan, "policy": "immediately", "generation": 1}),
                )
                .await;
            assert_eq!(reply["accepted_generation"], 1, "{reply}");
        }
        // The head is idle and sends nothing more before it is forked.
        let head = raw_requests(&rig).pop().unwrap().body;
        let head_len = request_messages(&head).len();
        let sent_before_fork = raw_requests(&rig).len();
        let fork = rig.call(&binding, "session.fork_prepare", json!({})).await["fork_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let answer = fork_ask(&rig, &binding, &fork, "first", "FORK_KEPT_FIRST question")
            .await
            .unwrap_or_else(|refusal| panic!("the fork's first question was refused: {refusal:?}"));
        assert_eq!(answer["finish"], "end_turn", "{answer}");
        assert_eq!(
            raw_requests(&rig).len(),
            sent_before_fork + 1,
            "only the fork's own request went out"
        );
        let fork_request = raw_requests(&rig).pop().unwrap().body;
        let (appended, lost) = appended_to(&head, &fork_request).unwrap_or_else(|why| {
            panic!("the fork's request doesn't start with the head's newest: {why}")
        });
        assert_eq!(lost, None);
        // After the head's request: the head's finished answer to it, then the question.
        assert_eq!(appended.len(), 2, "{appended:?}");
        assert_eq!(appended[0]["role"], "assistant", "{appended:?}");
        assert!(
            appended[0].to_string().contains("PROBE_DONE"),
            "{appended:?}"
        );
        assert!(
            appended[1].to_string().contains("FORK_KEPT_FIRST question"),
            "{appended:?}"
        );
        let base = request_messages(&fork_request)[..head_len + 1].to_vec();

        // The head's own next request starts with the fork's base, so the provider cache
        // the fork's request wrote is the one the head reads.
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "NEXT_HEAD_TURN after the fork.", "send_id": "next"}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let next = raw_requests(&rig).pop().unwrap().body;
        assert!(next.contains("NEXT_HEAD_TURN"), "{next}");
        assert_eq!(
            request_messages(&next)[..head_len + 1],
            base[..],
            "the head's next request doesn't start with the fork's base"
        );

        // The head ran on; the fork's second question keeps the base it took.
        let second = fork_ask(&rig, &binding, &fork, "second", "FORK_KEPT_SECOND question")
            .await
            .unwrap_or_else(|refusal| {
                panic!("the fork's second question was refused: {refusal:?}")
            });
        assert_eq!(second["finish"], "end_turn", "{second}");
        let second_request = raw_requests(&rig).pop().unwrap().body;
        assert_eq!(request_messages(&second_request)[..head_len + 1], base[..]);
        assert!(
            !second_request.contains("NEXT_HEAD_TURN"),
            "{second_request}"
        );
        for text in ["FORK_KEPT_FIRST question", "FORK_KEPT_SECOND question"] {
            assert!(
                second_request.contains(text),
                "{text} missing from {second_request}"
            );
        }
        rig.call(&binding, "session.fork_end", json!({"fork_id": fork}))
            .await;
    }
    rig.running.shutdown().await;
}

/// A fork is based on the request that was the head's newest when it was prepared, and
/// the head's later requests never move that base: a head that ran another turn before
/// the fork's first question is still answered from the request of the turn before, with
/// the head's answer to it and nothing of the later turn. A fork prepared afterwards is
/// based on the later request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_fork_keeps_the_base_it_was_prepared_on_when_the_head_runs_on() {
    let rig = Rig::start("real-opencode2-fork-ran-on").await;
    let binding = rig.binding("ses_fork_ran_on");
    let mut head_plan = plan(&["prefrontal-core"]);
    head_plan["fork_callers"] = json!(["prefrontal-core"]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "HEAD_FIRST turn.", "send_id": "head-1", "model": model(), "plan": head_plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let first = raw_requests(&rig).pop().unwrap().body;
    let fork = rig.call(&binding, "session.fork_prepare", json!({})).await["fork_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "HEAD_SECOND turn, after the fork was prepared.", "send_id": "head-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let second = raw_requests(&rig).pop().unwrap().body;
    assert!(second.contains("HEAD_SECOND"), "{second}");
    let answer = fork_ask(&rig, &binding, &fork, "late", "FORK_LATE question")
        .await
        .unwrap_or_else(|refusal| panic!("the fork's question was refused: {refusal:?}"));
    assert_eq!(answer["finish"], "end_turn", "{answer}");
    let request = raw_requests(&rig).pop().unwrap().body;
    assert!(request.contains("FORK_LATE question"), "{request}");
    assert!(request.contains("HEAD_FIRST"), "{request}");
    assert!(
        !request.contains("HEAD_SECOND"),
        "the head's later turn moved the fork's base: {request}"
    );
    // The fork's request starts with the messages of the head's first request, byte for
    // byte, and so does the head's own second request: the three share one cached prefix.
    let messages = |body: &str| -> Vec<Value> {
        let body: Value = serde_json::from_str(body).unwrap();
        body["messages"]
            .as_array()
            .or_else(|| body["input"].as_array())
            .cloned()
            .unwrap_or_else(|| panic!("a request without messages: {body}"))
    };
    let (base, forked, ran_on) = (messages(&first), messages(&request), messages(&second));
    assert!(forked.len() > base.len() && ran_on.len() > base.len());
    assert_eq!(&forked[..base.len()], &base[..], "the fork's base");
    // The head's answer to its first request follows it in both.
    assert_eq!(forked[base.len()], ran_on[base.len()], "the head's answer");
    // A fork prepared now is based on the head's second request.
    let again = rig.call(&binding, "session.fork_prepare", json!({})).await["fork_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let answer = fork_ask(&rig, &binding, &again, "now", "FORK_AGAIN question")
        .await
        .unwrap_or_else(|refusal| panic!("the new fork's question was refused: {refusal:?}"));
    assert_eq!(answer["finish"], "end_turn", "{answer}");
    let request = raw_requests(&rig).pop().unwrap().body;
    assert!(request.contains("HEAD_SECOND"), "{request}");
    rig.running.shutdown().await;
}

/// Every line holding `needle` in any file under `root`, for a failure message.
fn lines_under(root: &std::path::Path, needle: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut folders = vec![root.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(&folder).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                folders.push(path);
            } else if let Ok(text) = std::fs::read_to_string(&path) {
                found.extend(
                    text.lines()
                        .filter(|line| line.contains(needle))
                        .map(|line| line.chars().take(400).collect()),
                );
            }
        }
    }
    found
}

/// A fork that has asked keeps its base when the shared server is replaced: the plugin
/// wrote the base to the server's state folder when it took it, and the new server's
/// plugin, which starts with nothing in memory, reads it back. The fork's next request
/// starts with the same messages as its first and carries the fork's earlier question
/// and answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_fork_keeps_its_base_when_the_server_is_replaced() {
    let mut rig = Rig::start("real-opencode2-fork-server-replaced").await;
    let binding = rig.binding("ses_fork_server_replaced");
    let mut head_plan = plan(&["prefrontal-core"]);
    head_plan["fork_callers"] = json!(["prefrontal-core"]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "HEAD_KEPT turn.", "send_id": "head-1", "model": model(), "plan": head_plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let fork = rig.call(&binding, "session.fork_prepare", json!({})).await["fork_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let answer = fork_ask(&rig, &binding, &fork, "first", "FORK_FIRST question")
        .await
        .unwrap_or_else(|refusal| panic!("the fork's first question was refused: {refusal:?}"));
    assert_eq!(answer["finish"], "end_turn", "{answer}");
    let first = raw_requests(&rig).pop().unwrap().body;
    let bases = rig.root.join("opencode2-server/state/thalamus-fork-bases");
    let written = || -> Vec<String> {
        std::fs::read_dir(&bases)
            .map(|entries| {
                entries
                    .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
                    .collect()
            })
            .unwrap_or_default()
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !written().contains(&format!("{fork}.json")) {
        assert!(
            std::time::Instant::now() < deadline,
            "the fork's base was never written to {}: {:?}; the plugin said: {:?}",
            bases.display(),
            written(),
            lines_under(&rig.root, "base is not written")
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let pid = rig.running.server_pid().await.expect("a running server");
    rig._watcher.abort();
    let killed = std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    replaced_server(&rig, pid, 60).await;
    rig._watcher = rig.runner.spawn_watcher();
    let answer = fork_ask(&rig, &binding, &fork, "second", "FORK_SECOND question")
        .await
        .unwrap_or_else(|refusal| {
            panic!("the fork's question after the server was replaced was refused: {refusal:?}")
        });
    assert_eq!(answer["finish"], "end_turn", "{answer}");
    let second = raw_requests(&rig).pop().unwrap().body;
    assert!(second.contains("FORK_SECOND question"), "{second}");
    assert!(second.contains("FORK_FIRST question"), "{second}");
    let messages = |body: &str| -> Vec<Value> {
        let body: Value = serde_json::from_str(body).unwrap();
        body["messages"]
            .as_array()
            .or_else(|| body["input"].as_array())
            .cloned()
            .unwrap_or_else(|| panic!("a request without messages: {body}"))
    };
    // The first request ends with the fork's first question; everything before it is
    // the base, and the second request starts with the same messages.
    let (before, after) = (messages(&first), messages(&second));
    let base = &before[..before.len() - 1];
    assert!(after.len() > before.len());
    assert_eq!(
        &after[..base.len()],
        base,
        "the base after the server was replaced"
    );
    rig.running.shutdown().await;
}

/// A fork's base lives in the plugin, inside the OpenCode 2 server, so a module restart
/// that keeps the server keeps it: an idle head is forked by the new module instance
/// without sending a request of its own first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_an_idle_head_is_forked_after_a_module_restart() {
    let rig = Rig::start("real-opencode2-fork-after-restart").await;
    let binding = rig.binding("ses_fork_after_restart");
    let mut head_plan = plan(&["prefrontal-core"]);
    head_plan["fork_callers"] = json!(["prefrontal-core"]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "HEAD_BEFORE_RESTART turn.", "send_id": "head-1", "model": model(), "plan": head_plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let head = raw_requests(&rig).pop().unwrap().body;
    let (rig, reached) = rig.reopened(None).await;
    reached.unwrap_or_else(|error| panic!("the held server wasn't adopted: {error}"));
    let sent = raw_requests(&rig).len();
    let fork = rig.call(&binding, "session.fork_prepare", json!({})).await["fork_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let answer = fork_ask(
        &rig,
        &binding,
        &fork,
        "first",
        "FORK_AFTER_RESTART question",
    )
    .await
    .unwrap_or_else(|refusal| panic!("the ask was refused after the restart: {refusal:?}"));
    assert_eq!(answer["finish"], "end_turn", "{answer}");
    assert_eq!(
        raw_requests(&rig).len(),
        sent + 1,
        "the head sent a request of its own"
    );
    let request = raw_requests(&rig).pop().unwrap().body;
    appended_to(&head, &request)
        .unwrap_or_else(|why| panic!("the fork's request doesn't start with the head's: {why}"));
    assert!(request.contains("FORK_AFTER_RESTART question"), "{request}");
    rig.running.shutdown().await;
}

/// A head the server's plugin has sent no request of is forked all the same. That is
/// every head after the server was replaced, until it sends a request again, and every
/// head OpenCode unloaded after an idle hour. The plugin then rebuilds the head's last
/// request from its stored messages and what the module says that request was rendered
/// from. The fork's request starts with the head's last request and its finished answer,
/// the head sends nothing of its own, and the head's next request starts with the same
/// messages. Shown for a head under a compaction provider and for one without.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_an_idle_head_is_forked_after_the_server_is_replaced() {
    let mc = Arc::new(super::test_providers::Mc::default());
    let mut rig = Rig::start_with("real-opencode2-fork-rebuilt-base", Some(mc)).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "FORK_TOOL_OUTPUT"}]}),
    );
    // Each head runs a turn that sets it up and a turn with tool calls, and is idle then.
    let mut heads = Vec::new();
    for managed in [true, false] {
        let binding = rig.binding(if managed {
            "ses_fork_rebuilt_managed"
        } else {
            "ses_fork_rebuilt_plain"
        });
        let mut head_plan = plan(&["aft", "prefrontal-core"]);
        head_plan["fork_callers"] = json!(["prefrontal-core"]);
        if managed {
            head_plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
        }
        for (send, prompt) in [
            ("warm-up", "Establish this head's plan."),
            ("tools", "TWO_TOOLS in this head turn, then answer."),
        ] {
            let status = rig
                .turn(
                    &binding,
                    json!({"prompt": prompt, "send_id": send, "model": model(), "plan": head_plan}),
                )
                .await;
            assert_eq!(status["state"], "completed", "{status}");
        }
        let last = raw_requests(&rig).pop().unwrap().body;
        assert!(last.contains("FORK_TOOL_OUTPUT"), "{last}");
        heads.push((binding, last));
    }
    // The new server's plugin starts with no request of any session.
    let pid = rig.running.server_pid().await.expect("a running server");
    rig._watcher.abort();
    let killed = std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    replaced_server(&rig, pid, 60).await;
    rig._watcher = rig.runner.spawn_watcher();
    for (binding, head) in &heads {
        let head_len = request_messages(head).len();
        let sent = raw_requests(&rig).len();
        let fork = rig.call(binding, "session.fork_prepare", json!({})).await["fork_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let answer = fork_ask(&rig, binding, &fork, "first", "FORK_REBUILT question")
            .await
            .unwrap_or_else(|refusal| {
                panic!(
                    "the fork of a head the new server never ran was refused: {refusal:?}; the module said: {:?}",
                    lines_under(&rig.root, "could not be rebuilt")
                )
            });
        assert_eq!(answer["finish"], "end_turn", "{answer}");
        assert_eq!(
            raw_requests(&rig).len(),
            sent + 1,
            "the head sent a request of its own"
        );
        let fork_request = raw_requests(&rig).pop().unwrap().body;
        let (appended, lost) = appended_to(head, &fork_request).unwrap_or_else(|why| {
            panic!("the fork's request doesn't start with the head's last request: {why}")
        });
        assert_eq!(lost, None);
        // After the head's request: the head's finished answer to it, then the question.
        assert_eq!(appended.len(), 2, "{appended:?}");
        assert_eq!(appended[0]["role"], "assistant", "{appended:?}");
        assert!(
            appended[1].to_string().contains("FORK_REBUILT question"),
            "{appended:?}"
        );
        let base = request_messages(&fork_request)[..head_len + 1].to_vec();
        // The head's own next request, the first this server renders for it, starts with
        // the fork's base: the fork wrote the provider cache the head reads next.
        let status = rig
            .turn(
                binding,
                json!({"prompt": "NEXT_HEAD_TURN after the fork.", "send_id": "next"}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let next = raw_requests(&rig).pop().unwrap().body;
        assert!(next.contains("NEXT_HEAD_TURN"), "{next}");
        assert_eq!(
            request_messages(&next)[..head_len + 1],
            base[..],
            "the head's next request doesn't start with the fork's base"
        );
        // The fork keeps the base it took, now that the head ran on.
        let second = fork_ask(
            &rig,
            binding,
            &fork,
            "second",
            "FORK_REBUILT_SECOND question",
        )
        .await
        .unwrap_or_else(|refusal| panic!("the fork's second question was refused: {refusal:?}"));
        assert_eq!(second["finish"], "end_turn", "{second}");
        let second_request = raw_requests(&rig).pop().unwrap().body;
        assert_eq!(request_messages(&second_request)[..head_len + 1], base[..]);
        assert!(
            !second_request.contains("NEXT_HEAD_TURN"),
            "{second_request}"
        );
        rig.call(binding, "session.fork_end", json!({"fork_id": fork}))
            .await;
    }
    rig.running.shutdown().await;
}

/// The fork proof on the stand-in's OpenAI-compatible route, whose requests carry no
/// prompt-cache breakpoints: each fork request is the head's last request byte for byte,
/// its `prompt_cache_key` included when OpenCode sends one, with the fork's messages after
/// it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_fork_extends_the_heads_last_request_on_the_openai_route() {
    let rig = Rig::start("real-opencode2-fork-openai").await;
    let binding = rig.binding("ses_fork_openai");
    fork_proof(&rig, &binding, model(), "/chat/completions", false).await;
    rig.running.shutdown().await;
}

/// On Responses, the plan system text leads the input as a developer message. A fork
/// must preserve that input prefix and the other request fields byte for byte, except
/// for the cache key that names its own native session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.3.2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_fork_extends_the_heads_last_request_on_the_responses_route() {
    let rig = sealed_launch::with_responses("real-opencode2-fork-responses").await;
    let binding = rig.binding("ses_fork_responses");
    let mut head_plan = plan(&["prefrontal-core"]);
    head_plan["fork_callers"] = json!(["prefrontal-core"]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt":"First head turn.", "send_id":"head-1",
                "model":sealed_launch::responses_model(), "plan":head_plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt":"Second head turn.", "send_id":"head-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let before = raw_requests(&rig);
    assert_eq!(before.len(), 2);
    let head = &before[1];
    assert_eq!(head.path, "/v1/responses");
    let body: Value = serde_json::from_str(&head.body).unwrap();
    assert_eq!(body["prompt_cache_key"], native_of(&rig, &binding));
    assert!(body.get("instructions").is_none(), "{body}");
    assert_eq!(
        body["input"][0],
        json!({"type":"message", "role":"developer",
        "content":"Frozen OpenCode 2 system"})
    );
    assert!(
        body["input"].to_string().contains("Second head turn."),
        "{body}"
    );

    let fork = rig.call(&binding, "session.fork_prepare", json!({})).await["fork_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let reply = fork_ask(
        &rig,
        &binding,
        &fork,
        "first",
        "Private Responses fork question.",
    )
    .await
    .unwrap();
    assert_eq!(reply["finish"], "end_turn", "{reply}");
    assert_eq!(reply["answer"], "PROBE_DONE", "{reply}");
    let after = raw_requests(&rig);
    assert_eq!(after.len(), 3);
    assert_eq!(after[2].path, head.path);
    let fork_body: Value = serde_json::from_str(&after[2].body).unwrap();
    let child = rig
        .runner
        .store
        .read(&binding.session_ref().unwrap(), |tx| {
            tx.fork::<super::fork::ForkRecord>(&fork)
        })
        .unwrap()
        .unwrap()
        .child;
    assert_eq!(fork_body["prompt_cache_key"], child);
    let (appended, changed) = appended_to_field(
        &head.body,
        &after[2].body,
        "input",
        Some("prompt_cache_key"),
    )
    .unwrap();
    assert_eq!(changed, None, "a head input changed bytes");
    assert_eq!(
        appended,
        [
            json!({"type":"message", "role":"assistant", "status":"completed",
            "content":[{"type":"output_text", "text":"PROBE_DONE"}]}),
            json!({"type":"message", "role":"user",
            "content":[{"type":"input_text", "text":"Private Responses fork question."}]}),
        ]
    );
    rig.running.shutdown().await;
}

/// The fork proof on the stand-in's Anthropic Messages route, where OpenCode marks
/// prompt-cache breakpoints on the newest messages: a fork request differs from the head's
/// last request only by the breakpoint moved onto its own newest message.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_fork_extends_the_heads_last_request_on_the_anthropic_route() {
    let rig = Rig::start_claude("real-opencode2-fork-anthropic").await;
    let binding = rig.binding("ses_fork_anthropic");
    fork_proof(
        &rig,
        &binding,
        json!({"provider": "claude", "model": "claude-opus-5-5"}),
        "/messages",
        true,
    )
    .await;
    rig.running.shutdown().await;
}

/// A fork's model never runs a tool: a reply holding a call answers the text before it,
/// `tool_call_refused`, and ends the fork, with no call reaching the tool's provider. A
/// model failure answers `model_error`, and its question never joins the fork's branch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_fork_refuses_tool_calls_and_answers_model_failures() {
    let rig = Rig::start("real-opencode2-fork-tools").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let binding = rig.binding("ses_fork_tools");
    let mut head_plan = plan(&["aft", "prefrontal-core"]);
    head_plan["fork_callers"] = json!(["prefrontal-core"]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Head turn.", "send_id": "head-1", "model": model(), "plan": head_plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    // The `bash` calls that reached the tool's provider.
    let bash_calls = |rig: &Rig| {
        rig.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == "bash")
            .count()
    };
    let calls_before = bash_calls(&rig);

    let fork = rig.call(&binding, "session.fork_prepare", json!({})).await["fork_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let failed = fork_ask(&rig, &binding, &fork, "fail", "FAIL_TURN in the fork")
        .await
        .unwrap();
    assert_eq!(failed["finish"], "model_error", "{failed}");
    assert_eq!(failed["answer"], "", "{failed}");
    let next = fork_ask(&rig, &binding, &fork, "next", "A fresh question.")
        .await
        .unwrap();
    assert_eq!(next["finish"], "end_turn", "{next}");
    let last = rig.captures().last().unwrap()["body"].to_string();
    assert!(
        !last.contains("FAIL_TURN"),
        "a failed question joined the branch: {last}"
    );

    let tool = fork_ask(&rig, &binding, &fork, "tool", "EACH_TOOL please")
        .await
        .unwrap();
    assert_eq!(tool["finish"], "tool_call_refused", "{tool}");
    assert_eq!(tool["answer"], "", "{tool}");
    assert_eq!(bash_calls(&rig), calls_before, "a fork's tool call ran");
    let ended = fork_ask(&rig, &binding, &fork, "after", "Anything else?")
        .await
        .unwrap_err();
    assert_eq!(ended.code, "fork_ended", "{ended:?}");
    // Its stored answer still replays.
    assert_eq!(
        fork_ask(&rig, &binding, &fork, "tool", "EACH_TOOL please")
            .await
            .unwrap(),
        tool
    );
    rig.running.shutdown().await;
}

/// A fork's question in flight when the module stops keeping its hosts carries on after
/// the next start: its turn runs on the server its holder kept, and the same ask, asked
/// again of the new instance, answers what that turn came to. The turn is never stopped
/// and stored as `model_error`, and the fork's model is asked the question once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_forks_question_in_flight_carries_on_across_a_restart() {
    let rig = Rig::start("real-opencode2-fork-across-restart").await;
    let binding = rig.binding("ses_fork_restart");
    let mut head_plan = plan(&["prefrontal-core"]);
    head_plan["fork_callers"] = json!(["prefrontal-core"]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Head turn.", "send_id": "head-1", "model": model(), "plan": head_plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let fork = rig.call(&binding, "session.fork_prepare", json!({})).await["fork_id"]
        .as_str()
        .unwrap()
        .to_owned();
    // The question's answer takes 30 s (`STALL_TURN`); the module stops once the fork's
    // model has been asked, and the call in flight goes with it, as in a crash.
    let question = "STALL_TURN across a restart";
    let asking = {
        let (runner, binding, fork) = (rig.runner.clone(), binding.clone(), fork.clone());
        tokio::spawn(async move {
            let body = json!({"method": "session.fork_ask",
                "params": {"fork_id": fork, "ask_id": "across", "question": question}})
            .to_string();
            let _ = runner.dispatch(&binding, body.as_bytes()).await;
        })
    };
    let asked = |rig: &Rig| {
        rig.captures()
            .iter()
            .filter(|capture| capture["body"].to_string().contains(question))
            .count()
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while asked(&rig) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the fork's model was never asked"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    asking.abort();
    let _ = asking.await;

    let (rig, reached) = rig.reopened(None).await;
    reached.unwrap_or_else(|error| panic!("the held server wasn't adopted: {error}"));
    let answer = fork_ask(&rig, &binding, &fork, "across", question)
        .await
        .unwrap_or_else(|refusal| panic!("the ask was refused after the restart: {refusal:?}"));
    assert_eq!(answer["finish"], "end_turn", "{answer}");
    assert_ne!(answer["answer"], "", "{answer}");
    assert_eq!(
        asked(&rig),
        1,
        "the fork's model was asked the question again"
    );
    rig.running.shutdown().await;
}

/// A fork of a head past a compaction marker. OpenCode builds the head's requests only
/// from the marker on, and the plugin rebuilds the rows the view keeps below it in front
/// of them. A fork starts with the head's request as the plugin kept it, so its request
/// is still the head's last request byte for byte, with the fork's messages after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_fork_extends_a_request_built_past_a_marker() {
    fork_marker_proof(false, false, false).await;
}

/// A compaction marker is the row OpenCode writes where a compaction view cuts the
/// session's history: its requests start from that row, and the plugin puts back the
/// rows the view still keeps below it. A fork past a marker must reproduce both a kept
/// tool result below the marker and a new tool result above it, just as the head's
/// request carried each one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_fork_keeps_tool_results_on_both_sides_of_a_marker() {
    fork_marker_proof(true, false, false).await;
}

/// A head past a compaction marker that the server's plugin has sent no request of (the
/// server was replaced since the head last ran) is forked from its stored rows: the rows
/// the view keeps below the marker, a tool result among them, and the rows above it. The
/// fork's request is the head's last request with its answer and the question after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_head_past_a_marker_is_forked_after_the_server_is_replaced() {
    fork_marker_proof(true, true, false).await;
}

/// A kept PNG below the marker must reach the provider even when a fresh server
/// rebuilds the fork's base without having sent an image in that process.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_rebuilds_a_fork_base_with_an_image_after_server_replacement() {
    fork_marker_proof(true, true, true).await;
}

async fn fork_marker_proof(with_tools: bool, server_replaced: bool, with_image: bool) {
    use base64::Engine;
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let mc = Arc::new(super::test_providers::Mc::default());
    let mut rig = if server_replaced {
        Rig::start_with("real-opencode2-fork-marker-replaced", Some(mc.clone())).await
    } else if with_tools {
        Rig::start_with("real-opencode2-fork-marker-tools", Some(mc.clone())).await
    } else {
        Rig::start_with("real-opencode2-fork-marker", Some(mc.clone())).await
    };
    if with_tools {
        rig.provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "bash".into()),
            json!({"content": [{"type": "text", "text": "FORK_MARKER_TOOL_OUTPUT"}]}),
        );
    }
    let binding = rig.binding("ses_forkmarker");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    managed["fork_callers"] = json!(["prefrontal-core"]);
    for (index, (prompt, send)) in [
        ("First turn.", json!({"model": model(), "plan": managed})),
        (
            if with_tools {
                "EACH_TOOL below the marker."
            } else {
                "TOOL_TURN in the second turn."
            },
            json!({}),
        ),
        ("Third turn.", json!({})),
    ]
    .into_iter()
    .enumerate()
    {
        let mut send = send;
        send["prompt"] = json!(prompt);
        send["send_id"] = json!(format!("fork-marker-{index}"));
        if with_image && index == 1 {
            let png = base64::engine::general_purpose::STANDARD
                .decode(PNG)
                .unwrap();
            let id = upload(&rig, &binding, &png).await;
            send["content"] = json!([{"type": "upload", "upload_id": id}]);
        }
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{prompt}: {status}");
    }

    // The compaction provider cuts the first turn and puts a summary at the start.
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let provider_call = |method: &'static str, params: Value| {
        let runner = rig.runner.clone();
        let provider = provider.clone();
        async move {
            let body = json!({"method": method, "params": params}).to_string();
            let text = runner
                .dispatch(&provider, body.as_bytes())
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
            serde_json::from_str::<Value>(&text).unwrap()
        }
    };
    let page = provider_call(
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await;
    let through = page["entries"]
        .as_array()
        .and_then(|entries| entries.iter().find(|entry| entry["ordinal"] == 2))
        .and_then(|entry| entry["mid"].as_str())
        .unwrap_or_else(|| panic!("no second entry: {page}"))
        .to_owned();
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["SUMMARY_MARKER of the first turn.".into()],
                    ),
                },
            ),
            Edit::new(1, EditOp::Cut { through }),
        ],
    );
    let accepted = provider_call("session.apply_view", json!({"view": view})).await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");

    // The fourth turn renders from the view, and the marker is written after it.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Fourth turn.", "send_id": "fork-marker-4"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let host = rig.runner.host_for(&session).unwrap().clone();
    let handle = session.host.clone().unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    while !host
        .transcript(&session.key, &handle.id)
        .await
        .unwrap()
        .iter()
        .any(|row| row["type"] == "compaction" && row["status"] == "completed")
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no compaction marker was written"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    // The fifth turn's request is built from the marker on.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": if with_tools { "EACH_TOOL above the marker." } else { "Fifth turn." }, "send_id": "fork-marker-5"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = |rig: &Rig| {
        raw_requests(rig)
            .into_iter()
            .filter(|request| request.path.ends_with("/chat/completions"))
            .collect::<Vec<_>>()
    };
    let head = requests(&rig).pop().expect("the head's request").body;
    assert!(
        head.contains("SUMMARY_MARKER"),
        "the head's request isn't the view's: {head}"
    );
    if with_tools {
        let transcript = host.transcript(&session.key, &handle.id).await.unwrap();
        let marker = transcript
            .iter()
            .rposition(|row| row["type"] == "compaction" && row["status"] == "completed")
            .unwrap();
        let tool_results: Vec<_> = transcript
            .iter()
            .enumerate()
            .filter_map(|(at, row)| {
                row["content"]
                    .as_array()
                    .is_some_and(|parts| {
                        parts.iter().any(|part| {
                            part["type"] == "tool"
                                && part["name"] == "bash"
                                && part["state"]["status"] == "completed"
                        })
                    })
                    .then_some(at)
            })
            .collect();
        assert_eq!(tool_results.len(), 2, "{transcript:?}");
        assert!(
            tool_results[0] < marker && marker < tool_results[1],
            "{transcript:?}"
        );
        let messages: Value = serde_json::from_str(&head).unwrap();
        let results: Vec<_> = messages["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| message["role"] == "tool")
            .collect();
        assert_eq!(results.len(), 2, "{head}");
        assert!(
            results
                .iter()
                .all(|message| message.to_string().contains("FORK_MARKER_TOOL_OUTPUT")),
            "{head}"
        );
    }

    // A new server's plugin has sent no request of the head: the base is then rebuilt
    // from the head's stored rows, the ones kept below the marker included.
    if server_replaced {
        let pid = rig.running.server_pid().await.expect("a running server");
        rig._watcher.abort();
        let killed = std::process::Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status()
            .unwrap();
        assert!(killed.success());
        replaced_server(&rig, pid, 60).await;
        rig._watcher = rig.runner.spawn_watcher();
    }
    let fork = rig.call(&binding, "session.fork_prepare", json!({})).await["fork_id"]
        .as_str()
        .expect("a fork id")
        .to_owned();
    let answer = fork_ask(&rig, &binding, &fork, "first", "FORK_PAST_MARKER question")
        .await
        .unwrap_or_else(|refusal| panic!("the fork past a marker was refused: {refusal:?}"));
    assert_eq!(answer["finish"], "end_turn", "{answer}");
    let fork_request = requests(&rig).pop().unwrap().body;
    if with_image {
        let body: Value = serde_json::from_str(&fork_request).unwrap();
        let url = format!("data:image/png;base64,{PNG}");
        assert!(
            body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|message| message["role"] == "user")
                .filter_map(|message| message["content"].as_array())
                .flatten()
                .any(|part| part["type"] == "image_url" && part["image_url"]["url"] == url),
            "the fork did not replay the exact PNG: {fork_request}"
        );
    }
    let (appended, lost) = appended_to(&head, &fork_request).unwrap_or_else(|why| {
        panic!("the fork's request isn't the head's last request with its question after it: {why}")
    });
    assert_eq!(lost, None, "this route marks no breakpoints");
    assert!(
        json!(appended)
            .to_string()
            .contains("FORK_PAST_MARKER question"),
        "{appended:?}"
    );
    rig.running.shutdown().await;
}

/// A fork's child session is billed like any session on the shared server. It is declared
/// to Astrocyte, as its own item of the shared store's entry under the fork's id and the
/// head's owner, before its first model request. Once the fork has ended its item is
/// done, and the child stays on the server, an hour later on the forks' clock too, until
/// Astrocyte's read watermark is at least that time plus the grace period; then it is
/// deleted, its item leaves the file, and the fork's records go.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_fork_children_are_billed_before_they_go() {
    fork_child_cleanup(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_fork_children_are_deleted_without_a_spending_tracker() {
    fork_child_cleanup(true).await;
}

async fn fork_child_cleanup(without_tracker: bool) {
    use crate::runner::billing::TrackerInstallation::{Absent, Installed};
    let rig = Rig::start("real-opencode2-fork-billing").await;
    let catalog = rig.runner.watch_tracker_catalog_for_test();
    catalog.send_replace((0, Installed));
    let astrocyte = Arc::new(Astrocyte {
        response: std::sync::Mutex::new(Ok(json!({"watermark_ms": null}))),
    });
    rig.runner
        .enable_billing(&rig.root, Some(astrocyte.clone()))
        .unwrap();
    let binding = rig.binding("ses_fork_billing");
    let mut head_plan = plan(&["aft", "prefrontal-core"]);
    head_plan["fork_callers"] = json!(["prefrontal-core"]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Head turn.", "send_id": "head-1", "model": model(), "plan": head_plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");

    let fork = rig.call(&binding, "session.fork_prepare", json!({})).await["fork_id"]
        .as_str()
        .expect("a fork id")
        .to_owned();
    let child = format!("ses_fork{}", fork.trim_start_matches("fork_"));
    // The fork's item in the billing roots file, if it is listed.
    let item = || -> Option<Value> {
        let roots: Value = serde_json::from_slice(
            &std::fs::read(rig.root.join("opencode-sessions/roots.json")).unwrap(),
        )
        .unwrap();
        roots["roots"]
            .as_array()?
            .iter()
            .filter_map(|entry| entry["sessions"].as_array())
            .flatten()
            .find(|item| item["session_ref"] == fork.as_str())
            .cloned()
    };
    let child_requests = || {
        raw_requests(&rig)
            .iter()
            .filter(|request| request.headers["x-opencode-session-id"] == child.as_str())
            .count()
    };
    assert_eq!(child_requests(), 0, "prepare made a model request");
    assert_eq!(
        item(),
        Some(json!({"session": child, "session_ref": fork,
            "owner_principal": "prefrontal-core", "state": "active", "done_at_ms": null})),
        "the fork's child isn't declared before its first model request"
    );
    let answer = fork_ask(&rig, &binding, &fork, "first", "A billed question.")
        .await
        .unwrap();
    assert_eq!(answer["finish"], "end_turn", "{answer}");
    assert_eq!(child_requests(), 1);
    assert_eq!(
        rig.call(&binding, "session.fork_end", json!({"fork_id": fork}))
            .await,
        json!({"fork_id": fork, "ended": true})
    );

    let held = |rig: &Rig| {
        server_api(rig, "GET", &format!("/api/session/{child}"), None)["data"]["id"]
            == child.as_str()
    };
    rig.runner.sweep().await;
    let done = item().expect("the ended fork's child is still declared");
    assert_eq!(done["state"], "done", "{done}");
    let done_at = done["done_at_ms"].as_u64().expect("done_at_ms");
    assert!(held(&rig), "deleted before Astrocyte read it");

    // An hour on, when the fork's own records may go, its child still waits for Astrocyte.
    let forks = rig.running.host().forks().clone();
    forks.set_test_now_ms(forks.now_ms() + 3_600_000 + 1);
    rig.runner.sweep().await;
    assert!(
        held(&rig),
        "deleted on the fork's own timer, before Astrocyte read it"
    );
    assert!(item().is_some(), "an undeleted child left the roots file");

    // A watermark short of the grace period still keeps it.
    *astrocyte.response.lock().unwrap() = Ok(json!({"watermark_ms": done_at + 59_999}));
    rig.runner.billing_watermark_forget().await;
    rig.runner.sweep().await;
    assert!(held(&rig), "deleted inside the grace period");

    if without_tracker {
        catalog.send_replace((0, Absent));
    } else {
        *astrocyte.response.lock().unwrap() = Ok(json!({"watermark_ms": done_at + 60_000}));
        rig.runner.billing_watermark_forget().await;
    }
    rig.runner.sweep().await;
    assert!(!held(&rig), "the fork's child is still on the server");
    assert_eq!(item(), None, "a deleted child is still declared");
    let gone = fork_ask(&rig, &binding, &fork, "first", "A billed question.")
        .await
        .unwrap_err();
    assert_eq!(
        gone.code, "unknown_fork",
        "the fork's records outlived its child"
    );
    rig.running.shutdown().await;
}

/// A fork's billing reports join the assistant messages in the child's shared-server
/// transcript, using the fork parent's owner but never the parent's session or message ids.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_fork_payer_rows_join_the_childs_stored_answers() {
    let folder = crate::tests::scratch::scratch("real-opencode2-fork-payer-auth");
    let plugin = folder.join("plugin");
    std::fs::create_dir_all(&plugin).unwrap();
    std::fs::write(
        plugin.join("package.json"),
        r#"{"name":"payer-billing-stand-in","private":true,"type":"module","main":"./index.mjs"}"#,
    )
    .unwrap();
    std::fs::write(plugin.join("index.mjs"), PAYER_BILLING_STAND_IN).unwrap();
    let hosts = crate::opencode2::Hosts {
        plugins: vec![plugin],
        env: std::collections::BTreeMap::from([(
            "THALAMUS_TEST_PAYER".to_owned(),
            folder.to_string_lossy().into_owned(),
        )]),
        ..Default::default()
    };
    let rig = Rig::start_hosting("real-opencode2-fork-payer", None, hosts).await;
    let payer = crate::payer::Payer::open_declaring(&rig.root, None, ["opencode"].into()).unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    let binding = rig.binding("ses_fork_payer");
    let mut head_plan = plan(&["aft", "prefrontal-core"]);
    head_plan["fork_callers"] = json!(["prefrontal-core"]);
    let status = rig.turn(&binding, json!({"prompt": "Head turn.", "send_id": "head-1", "model": model(), "plan": head_plan})).await;
    assert_eq!(status["state"], "completed", "{status}");
    let fork = rig.call(&binding, "session.fork_prepare", json!({})).await["fork_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let child = format!("ses_fork{}", fork.trim_start_matches("fork_"));
    let declared: (Option<String>, i64) = payer.store().with_read(|c| c.query_row(
        "SELECT owner_principal, declared_at_ms FROM payer_session WHERE harness='opencode' AND session=?1",
        [&child], |r| Ok((r.get(0)?, r.get(1)?)))).unwrap();
    assert_eq!(declared.0.as_deref(), Some("prefrontal-core"));
    for (id, question) in [
        ("first", "First billed question."),
        ("second", "Second billed question."),
    ] {
        let answer = fork_ask(&rig, &binding, &fork, id, question).await.unwrap();
        assert_eq!(answer["finish"], "end_turn", "{answer}");
    }
    let rows = || -> Vec<(Option<String>, String, i64)> {
        payer.store().with_read(|c| c.prepare(
            "SELECT step_ref, auth_selection, recorded_at_ms FROM payer_record WHERE harness='opencode' AND session=?1 AND request_kind='main' ORDER BY seq"
        )?.query_map([&child], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?.collect()).unwrap()
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    while rows().len() < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "fork payer rows never came: {:?}; reported {:?}",
            rows(),
            std::fs::read_to_string(folder.join("reported.jsonl")).unwrap_or_default()
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let stored: Vec<String> = server_store(&rig)
        .prepare(
            "SELECT id FROM session_message WHERE session_id=?1 AND type='assistant' ORDER BY seq",
        )
        .unwrap()
        .query_map([&child], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(stored.len(), 2, "the child has two actual stored answers");
    let rows = rows();
    assert_eq!(
        rows.iter().map(|row| row.0.clone()).collect::<Vec<_>>(),
        stored.into_iter().map(Some).collect::<Vec<_>>()
    );
    for row in rows {
        assert_eq!(row.1, "vault:stand-in");
        assert!(
            declared.1 <= row.2,
            "child declared before its requests: {declared:?} {row:?}"
        );
    }
    rig.running.shutdown().await;
}

/// A finished fork's child that someone deleted behind the runner's back is gone, which
/// is all deleting it was for: its item leaves the billing roots file and the fork's
/// records go, with no attempt repeated. A child whose delete keeps failing is tried
/// again only after a growing wait, never on every pass of the watcher.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_gone_or_undeletable_fork_child_is_settled() {
    let rig = Rig::start("real-opencode2-fork-delete").await;
    let astrocyte = Arc::new(Astrocyte {
        response: std::sync::Mutex::new(Ok(json!({"watermark_ms": u64::MAX / 2}))),
    });
    rig.runner
        .enable_billing(&rig.root, Some(astrocyte.clone()))
        .unwrap();
    let binding = rig.binding("ses_fork_delete");
    let mut head_plan = plan(&["aft", "prefrontal-core"]);
    head_plan["fork_callers"] = json!(["prefrontal-core"]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Head turn.", "send_id": "head-1", "model": model(), "plan": head_plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    // Only this test's own sweeps run the fork retention pass, so it counts attempts.
    rig._watcher.abort();
    let forks = rig.running.host().forks().clone();
    let start = forks.now_ms();
    forks.set_test_now_ms(start);
    let declared = |fork: &str| -> bool {
        let roots: Value = serde_json::from_slice(
            &std::fs::read(rig.root.join("opencode-sessions/roots.json")).unwrap(),
        )
        .unwrap();
        roots["roots"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| entry["sessions"].as_array())
            .flatten()
            .any(|item| item["session_ref"] == fork)
    };
    let held = |child: &str| {
        server_api(&rig, "GET", &format!("/api/session/{child}"), None)["data"]["id"] == child
    };
    let ended_fork = || async {
        let fork = rig.call(&binding, "session.fork_prepare", json!({})).await["fork_id"]
            .as_str()
            .expect("a fork id")
            .to_owned();
        assert_eq!(
            rig.call(&binding, "session.fork_end", json!({"fork_id": fork}))
                .await["ended"],
            true
        );
        let child = format!("ses_fork{}", fork.trim_start_matches("fork_"));
        (fork, child)
    };

    // Deleted behind the runner's back: the next pass settles it, once.
    let (gone, gone_child) = ended_fork().await;
    assert!(held(&gone_child));
    server_api(&rig, "DELETE", &format!("/api/session/{gone_child}"), None);
    assert!(!held(&gone_child));
    rig.runner.sweep().await;
    assert!(!declared(&gone), "a gone child is still declared");
    let attempts = forks.test_delete_attempts();
    rig.runner.sweep().await;
    assert_eq!(
        forks.test_delete_attempts(),
        attempts,
        "a settled child was tried again"
    );
    // An hour after the fork finished, its records go.
    forks.set_test_now_ms(start + 3_600_001);
    rig.runner.sweep().await;
    let replay = fork_ask(&rig, &binding, &gone, "after", "Anything?")
        .await
        .unwrap_err();
    assert_eq!(
        replay.code, "unknown_fork",
        "the gone child's fork records stayed"
    );

    // A delete that keeps failing waits 2 s, then 4 s, between attempts.
    forks.set_test_delete_failure(Some("injected"));
    let (failing, failing_child) = ended_fork().await;
    let now = start + 3_600_010;
    forks.set_test_now_ms(now);
    rig.runner.sweep().await;
    let first = forks.test_delete_attempts();
    assert_eq!(first, attempts + 1, "the finished child wasn't tried");
    for (at, expected, why) in [
        (now, first, "tried again on the next pass"),
        (
            now + 1_999,
            first,
            "tried again before its first wait was over",
        ),
        (
            now + 2_000,
            first + 1,
            "not tried once its first wait was over",
        ),
        (
            now + 5_999,
            first + 1,
            "tried again before its doubled wait was over",
        ),
        (
            now + 6_000,
            first + 2,
            "not tried once its doubled wait was over",
        ),
    ] {
        forks.set_test_now_ms(at);
        rig.runner.sweep().await;
        rig.runner.sweep().await;
        assert_eq!(forks.test_delete_attempts(), expected, "{why}");
    }
    assert!(
        held(&failing_child) && declared(&failing),
        "a failed delete lost the child"
    );

    // Once deleting works again, the next attempt after the wait deletes it.
    forks.set_test_delete_failure(None);
    forks.set_test_now_ms(now + 6_000 + 8_000);
    rig.runner.sweep().await;
    assert!(!held(&failing_child), "the child outlived a working delete");
    assert!(!declared(&failing), "a deleted child is still declared");
    rig.running.shutdown().await;
}

/// llm-runner `tag_read` on a real OpenCode 2.2.3 server, under a compaction provider. A
/// person's message, sent by the plan's `person: true` sender with the app's
/// `client_message_id`, is shown to the model under a number; a later turn's plan tool
/// call cites it, and `session.read {tag, call_key}` answers that message exactly as an
/// opted-in read serves it, with that sender and the same `client_message_id`. After the
/// provider cuts the message out of later requests, the same citation still resolves,
/// and a call made after the cut, whose request no longer showed the number, is refused
/// `unknown_tag`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_tag_read_answers_a_person_message_through_a_cut() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-tag-read", Some(mc.clone())).await;
    let binding = rig.binding("ses_tagreadperson1");
    let reference = binding.session_ref().unwrap();
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    managed["senders"] = json!([{"module": "phone-sender", "idle_start": true, "person": true}]);
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "tag-1", "model": model(),
                "plan": managed}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    // The person's words arrive from their app through its module, as on a phone.
    let mut phone = binding.clone();
    phone.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "phone-sender".into(),
    });
    let run_id = loop {
        let reply = rig
            .call(
                &phone,
                "session.send",
                json!({"prompt": "PERSON_WORDS to cite.", "send_id": "person-1",
                    "client_message_id": "app-person-1", "delivery": ["idle_start"]}),
            )
            .await;
        if !reply["run_id"].is_null() {
            break reply["run_id"].clone();
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    let person_turn = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(person_turn["state"], "completed", "{person_turn}");
    let citing = rig
        .turn(
            &binding,
            json!({"prompt": "TOOL_TURN cite the person.", "send_id": "tag-3"}),
        )
        .await;
    assert_eq!(citing["state"], "completed", "{citing}");

    let facts = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
    let entries = facts["messages"].as_array().unwrap().clone();
    let person = entries
        .iter()
        .find(|entry| {
            entry["role"] == "user" && entry["message"].to_string().contains("PERSON_WORDS")
        })
        .cloned()
        .unwrap_or_else(|| panic!("no person entry: {facts}"));
    let person_mid = person["mid"].as_str().unwrap().to_owned();
    // The number the runner gives the person's words, as the session's compaction
    // provider reads it. (The record of shown numbers is written only by a request that
    // asks the module, so it may not hold this one yet.)
    let mut reader = binding.clone();
    reader.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    reader.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let numbered = rig
        .call(
            &reader,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        )
        .await;
    let tag = numbered["entries"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|entry| entry["mid"] == person_mid.as_str())
        .and_then(|entry| {
            entry["parts"]
                .as_array()?
                .iter()
                .find(|part| part["id"] == "text")?["tag"]
                .as_u64()
        })
        .unwrap_or_else(|| panic!("the person's words were never numbered: {numbered}"));
    // The citing turn's request showed the person's words under that number.
    let shown = rig
        .captures()
        .into_iter()
        .find(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("TOOL_TURN cite the person.")
        })
        .expect("the citing turn's request");
    assert!(
        shown["body"]["messages"]
            .to_string()
            .contains(&format!("\u{a7}{tag}\u{a7}")),
        "the request didn't show number {tag}: {shown}"
    );
    let keys = |rig: &Rig| -> Vec<String> {
        rig.store
            .with_read(|conn| {
                conn.prepare(
                    "SELECT call_key FROM harness_runner_tool_call WHERE session_ref=?1 ORDER BY changed_at",
                )?
                .query_map([&reference], |row| row.get(0))?
                .collect()
            })
            .unwrap()
    };
    let cited_by = keys(&rig);
    assert_eq!(cited_by.len(), 1, "{cited_by:?}");
    let answer = rig
        .call(
            &binding,
            "session.read",
            json!({"tag": tag, "call_key": cited_by[0]}),
        )
        .await;
    assert_eq!(answer["entry"], person, "{answer}");
    assert_eq!(answer["entry"]["client_message_id"], "app-person-1");
    assert_eq!(answer["entry"]["sender"], "phone-sender");
    assert_eq!(answer["part"], 0, "{answer}");

    // The provider cuts through the reply to the person's message, so later requests no
    // longer carry it. The stand-in model makes a call in a `TOOL_TURN` only in a
    // session's first turn with one; `EACH_TOOL` asks for one in any turn.
    let person_ordinal = person["ordinal"].as_u64().unwrap();
    let through = entries
        .iter()
        .find(|entry| entry["ordinal"].as_u64() == Some(person_ordinal + 1))
        .unwrap_or_else(|| panic!("no reply after the person's message: {facts}"))["mid"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["SUMMARY_MARKER of what came before.".into()],
                    ),
                },
            ),
            Edit::new(1, EditOp::Cut { through }),
        ],
    );
    let accepted = rig
        .call(&provider, "session.apply_view", json!({"view": view}))
        .await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    let after = rig
        .turn(
            &binding,
            json!({"prompt": "EACH_TOOL after the cut.", "send_id": "tag-4"}),
        )
        .await;
    assert_eq!(after["state"], "completed", "{after}");
    let cut_request = rig
        .captures()
        .into_iter()
        .find(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("EACH_TOOL after the cut.")
        })
        .expect("the turn after the cut");
    let carried = cut_request["body"]["messages"].to_string();
    assert!(
        carried.contains("SUMMARY_MARKER") && !carried.contains("PERSON_WORDS"),
        "the cut didn't take the person's message out: {carried}"
    );
    // The citation made before the cut resolves as it did.
    let again = rig
        .call(
            &binding,
            "session.read",
            json!({"tag": tag, "call_key": cited_by[0]}),
        )
        .await;
    assert_eq!(again, answer);
    // The call made after it never saw the number.
    let after_cut = keys(&rig)
        .into_iter()
        .find(|key| *key != cited_by[0])
        .expect("the call after the cut is recorded");
    let body = json!({"method": "session.read",
        "params": {"tag": tag, "call_key": after_cut}})
    .to_string();
    let refused = rig
        .runner
        .dispatch(&binding, body.as_bytes())
        .await
        .expect_err("a number the call's request never showed was answered");
    assert_eq!(refused.code, "unknown_tag", "{refused:?}");
    let history = rig
        .call(
            &binding,
            "session.read",
            json!({"tag":tag,"call_key":after_cut,"window":"history"}),
        )
        .await;
    assert_eq!(history, answer);
    let refused = rig.runner.dispatch(&binding, &serde_json::to_vec(&json!({"method":"session.read","params":{"tag":u64::MAX,"call_key":after_cut,"window":"history"}})).unwrap())
        .await.unwrap_err();
    assert_eq!(refused.code, "unknown_tag", "{refused:?}");
    if let Some(folder) = std::env::var_os("THALAMUS_TAG_READ_HISTORY_SAMPLES") {
        let folder = std::path::PathBuf::from(folder);
        for (name, body) in [
            (
                "role-describe-opencode2.json",
                rig.call(&binding, "role.describe", json!({})).await,
            ),
            ("history-answer.json", history),
            ("unknown-tag.json", serde_json::to_value(refused).unwrap()),
        ] {
            std::fs::write(
                folder.join(name),
                serde_json::to_string_pretty(&body).unwrap() + "\n",
            )
            .unwrap();
        }
    }
    rig.running.shutdown().await;
}

/// An attached client writes a native `synthetic` message through OpenCode's own route.
/// A later model request shows it under a number and makes a tool call. The read, display
/// row and citation all mark the text as host text without inventing a continuation code.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.3.2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_tag_read_of_a_native_synthetic_message_says_host_with_the_switch_on() {
    let mc = Arc::new(super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-synthetic-host", Some(mc.clone())).await;
    let binding = rig.binding("ses_synthhost1");
    let reference = binding.session_ref().unwrap();
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "synth-1", "model": model(),
                "plan": managed}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let native = rig
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    let notice = json!({"text": "SYNTHETIC_NOTE to cite.", "description": "A client's notice",
        "delivery": "steer", "resume": false});
    let written = server_api(
        &rig,
        "POST",
        &format!("/api/session/{native}/synthetic"),
        Some(&notice),
    );
    assert!(written.get("error").is_none(), "{written}");
    let citing = rig
        .turn(
            &binding,
            json!({"prompt": "TOOL_TURN cite the note.", "send_id": "synth-2"}),
        )
        .await;
    assert_eq!(citing["state"], "completed", "{citing}");

    let facts = json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true});
    let read = rig.call(&binding, "session.read", facts.clone()).await;
    let note = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| {
            entry["message"]["type"] == "synthetic"
                && entry["message"].to_string().contains("SYNTHETIC_NOTE")
        })
        .cloned()
        .unwrap_or_else(|| panic!("no synthetic entry: {read}"));
    let note_mid = note["mid"].as_str().unwrap().to_owned();
    assert_eq!(note["host_parts"], json!([{"part": "0"}]), "{note}");
    // The number the runner gives the note, as the session's compaction provider reads
    // it: the record of shown numbers is written only by a request that asks the module.
    let mut reader = binding.clone();
    reader.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    reader.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let numbered = rig
        .call(
            &reader,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        )
        .await;
    let numbered_note = numbered["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == note_mid.as_str())
        .unwrap_or_else(|| panic!("the note was never numbered: {numbered}"));
    assert!(numbered_note.get("host_parts").is_none(), "{numbered_note}");
    let tag = numbered_note["parts"][0]["tag"].as_u64().unwrap();
    assert_eq!(numbered_note["parts"][0]["id"], "text");
    let shown = rig
        .captures()
        .into_iter()
        .find(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("TOOL_TURN cite the note.")
        })
        .expect("the citing turn's request");
    assert!(
        shown["body"]["messages"]
            .to_string()
            .contains(&format!("\u{a7}{tag}\u{a7}")),
        "the request didn't show number {tag}: {shown}"
    );
    let key: String = rig
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT call_key FROM harness_runner_tool_call WHERE session_ref=?1 ORDER BY changed_at",
                [&reference],
                |row| row.get(0),
            )
        })
        .unwrap();
    let selector = json!({"tag": tag, "call_key": key});

    assert!(rig.runner.host_parts_on(), "on as shipped");
    rig.runner.set_host_parts(false);
    let off = rig.call(&binding, "session.read", selector.clone()).await;
    assert_eq!(off["entry"]["mid"], json!(note_mid), "{off}");
    assert!(
        off.get("host").is_none() && off.get("host_code").is_none(),
        "{off}"
    );

    rig.runner.set_host_parts(true);
    let on = rig.call(&binding, "session.read", selector.clone()).await;
    assert_eq!(on["host"], true, "{on}");
    assert!(on.get("host_code").is_none(), "{on}");
    assert_eq!(on["entry"], note);
    let mut unmarked = on.clone();
    unmarked.as_object_mut().unwrap().remove("host");
    unmarked["entry"]
        .as_object_mut()
        .unwrap()
        .remove("host_parts");
    assert_eq!(unmarked, off, "only the host fact is added");
    let decoded: cortexkit_role_llm_runner::read::TagReadAnswer =
        serde_json::from_value(on.clone()).unwrap();
    assert!(decoded.host && decoded.host_code.is_none());
    let display = rig
        .call(
            &binding,
            "session.history",
            json!({"limit": 50, "form": "display"}),
        )
        .await;
    let mut row = None;
    for entry in display["messages"].as_array().unwrap() {
        for part in entry["row"]["parts"].as_array().unwrap() {
            if entry["mid"] == note_mid && part["part"] == "0" {
                assert_eq!(part["host"], true, "{part}");
                assert!(part.get("host_code").is_none(), "{part}");
                assert_eq!(part["text"], note["message"]["text"]);
                row = Some(&entry["row"]);
            } else {
                assert!(part.get("host").is_none(), "{entry}");
            }
        }
    }
    super::host_parts::record_host_text_samples("opencode2", &note, row.unwrap(), &on);
    rig.runner.set_host_parts(false);
    let again = rig.call(&binding, "session.read", selector).await;
    assert_eq!(again, off, "off again");
    rig.running.shutdown().await;
}

/// A server reaching the vault through the module's relay loads the vault accessor plugin
/// first, before the auth plugins and the Thalamus plugin. That plugin registers no hook,
/// so it can't change a model request: the same turns, on a server with it and on one
/// listing its plugins as before, send the stand-in model the same requests, path, headers
/// and body (as JSON with its keys in order) alike. Only the headers no plugin sets and no
/// two servers share are left out: the stand-in's own address (`host`), the trace ids
/// OpenCode makes afresh for every request (`b3`, `traceparent`), and the project id
/// (`x-opencode-project`), which OpenCode derives from the server's own session folder, a
/// new folder for each server.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_the_vault_accessor_plugin_changes_no_model_request() {
    let mut sent = Vec::new();
    for accessor in [false, true] {
        let rig = Rig::start_relayed(if accessor { "vb-on" } else { "vb-off" }, accessor).await;
        rig.provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "bash".into()),
            json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
        );
        // OpenCode lists the plugins it loaded: the accessor plugin is there, active, only
        // on the server that should load it.
        let listed: Vec<Value> = server_api(&rig, "GET", "/api/plugin", None)["data"]
            .as_array()
            .cloned()
            .expect("OpenCode lists its plugins")
            .into_iter()
            .filter(|plugin| plugin["id"] == "thalamus-vault-accessor")
            .collect();
        if accessor {
            assert_eq!(listed.len(), 1, "{listed:?}");
            assert_eq!(listed[0]["state"]["status"], "active", "{listed:?}");
        } else {
            assert!(listed.is_empty(), "{listed:?}");
        }
        let binding = rig.binding("ses_vaultbytes");
        for (send_id, prompt) in [
            ("bytes-1", "Say hello."),
            ("bytes-2", "TOOL_TURN, then answer."),
        ] {
            let status = rig
                .turn(
                    &binding,
                    json!({"prompt": prompt, "send_id": send_id, "model": model(),
                        "plan": plan(&["aft", "prefrontal-core"])}),
                )
                .await;
            assert_eq!(status["state"], "completed", "{status}");
        }
        sent.push(
            rig.raw_captures()
                .into_iter()
                .map(|(path, mut headers, body)| {
                    for own in ["host", "b3", "traceparent", "x-opencode-project"] {
                        assert!(
                            headers.remove(own).is_some(),
                            "no {own} header: {headers:?}"
                        );
                    }
                    (path, headers, body)
                })
                .collect::<Vec<_>>(),
        );
        rig.running.shutdown().await;
    }
    assert!(
        sent[0].len() >= 3,
        "the turns made fewer model requests than they should: {:?}",
        sent[0]
    );
    assert_eq!(sent[0].len(), sent[1].len());
    for (at, (before, with)) in sent[0].iter().zip(&sent[1]).enumerate() {
        assert_eq!(
            before, with,
            "request {at} differs with the vault accessor plugin loaded"
        );
    }
}

// Sessions whose compaction provider has no view for the request a step would send.
#[path = "tests_compaction_moved.rs"]
mod compaction_moved;

#[path = "tests_opencode2_host_rows.rs"]
mod host_rows;

#[path = "tests_opencode2_retry_observations.rs"]
mod retry_observations;

/// An OpenCode 2 route whose effects each find themselves already committed on a repeat
/// of the identical request is answered the same when the module stopped after the
/// route's effects and before keeping its answer: the plugin's retry under the same
/// request id computes the same answer, commits nothing more than the answer and asks the
/// server nothing more. A step's answer carries the serve id this instance numbers it with,
/// which a retry is given afresh, as a restart would.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_routes_retry_after_a_stop_answers_the_same_and_commits_nothing_twice() {
    use crate::opencode2::endpoint::{Endpoint, MARKER, STEP_PASSES, SURFACE};
    let rig = Rig::start("real-opencode2-retry-after-stop").await;
    let binding = rig.binding("ses_retryafterstop01");
    let send = json!({"prompt": "STALL_TURN with a step limit.", "send_id": "retry-after-stop-1",
        "model": model(), "plan": plan(&["prefrontal-core"]), "stop_when": {"max_steps": 3}});
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let run_id = loop {
        let reply = rig.call(&binding, "session.send", send.clone()).await;
        if !reply["run_id"].is_null() {
            break reply["run_id"].clone();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no run started: {reply}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    while !rig
        .captures()
        .iter()
        .any(|request| request["body"].to_string().contains("STALL_TURN"))
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the step never reached the model"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    let reference = binding.session_ref().unwrap();
    let native = native_of(&rig, &binding);
    let newest = rig
        .runner
        .newest_stored_mid(&reference)
        .unwrap()
        .expect("the turn's prompt is stored");
    let passes = || {
        STEP_PASSES
            .lock()
            .unwrap()
            .get(&native)
            .copied()
            .unwrap_or(0)
    };
    let writes_outside_answers = || -> u64 {
        rig.runner
            .store
            .write_sites()
            .iter()
            .filter(|(site, _)| !site.contains("runner/answers.rs"))
            .map(|(_, count)| count)
            .sum()
    };
    let endpoint = Endpoint::new(rig.runner.clone(), rig.running.host().clone());
    let routes = [
        (
            SURFACE,
            json!({"step": true, "newest": newest, "provider": "probe", "model": "probe"}),
        ),
        (SURFACE, json!({"step": false})),
        (MARKER, json!({})),
    ];
    for (index, (path, fields)) in routes.into_iter().enumerate() {
        let mut body = json!({"session_id": native, "request_id": format!("retried-{index}")});
        for (key, value) in fields.as_object().unwrap() {
            body[key] = value.clone();
        }
        rig.runner.stop_before_keeping(&reference);
        let (status, first) = endpoint
            .exchange(endpoint.token(), path, body.clone())
            .await;
        assert_eq!(status, hyper::StatusCode::OK, "{path}: {first}");
        assert!(first.get("refused").is_none(), "{path}: {first}");
        let (asked, writes) = (passes(), writes_outside_answers());
        let (_, retried) = endpoint.exchange(endpoint.token(), path, body).await;
        assert_eq!(retried, first, "{path}: the retry answered differently");
        assert_eq!(passes(), asked, "{path}: the retry asked the server again");
        assert_eq!(
            writes_outside_answers(),
            writes,
            "{path}: the retry committed more than its answer: {:?}",
            rig.runner.store.write_sites()
        );
    }
    rig.call(&binding, "run.cancel", json!({"run_id": run_id}))
        .await;
    rig.running.shutdown().await;
}

/// An idle OpenCode 2 session whose plugin keeps a report queue takes a send at once
/// after a module restart: nothing waits for the queue. A report the plugin queued while
/// the module was away (here a step refusal, written to the queue as the plugin writes
/// it) names the run it was made in. It reaches the new instance before the next run's
/// first request, is applied once, and that run doesn't count it as its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_report_queued_while_the_module_was_away_is_applied_once() {
    let rig = Rig::start("real-opencode2-queued-report").await;
    let binding = rig.binding("ses_queuedreport0001");
    let send = json!({"prompt": "First turn.", "send_id": "first",
        "model": model(), "plan": plan(&["prefrontal-core"])});
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let run_id = loop {
        let reply = rig.call(&binding, "session.send", send.clone()).await;
        if !reply["run_id"].is_null() {
            break reply["run_id"].clone();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no run started: {reply}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    let status = settle(&rig.runner, &binding, &run_id, 90).await;
    assert_eq!(status["state"], "completed", "{status}");
    let first = run_id.as_str().expect("the first run's id").to_owned();
    let reference = binding.session_ref().unwrap();
    let native = native_of(&rig, &binding);
    let queue = rig
        .root
        .join("opencode2-server/state/thalamus-outbox")
        .join(format!("{native}.jsonl"));
    let token = rig.runner.store_epoch_token();
    let entry = json!({"kind": "refused", "key": {"run_id": first, "step": 1, "attempt": 0},
        "store_epoch": token, "made_at_ms": crate::now().0,
        "reason": "thalamus_unavailable"});
    let written = queue.clone();
    let (rig, reached) = rig
        .reopened_after(None, std::time::Duration::from_secs(1), move |_| {
            std::fs::create_dir_all(written.parent().unwrap()).unwrap();
            std::fs::write(&written, format!("{entry}\n")).unwrap();
        })
        .await;
    reached.unwrap_or_else(|error| panic!("the held server wasn't adopted: {error}"));
    assert_eq!(
        rig.runner.store_epoch_token(),
        token,
        "an ordinary restart changed the store's token"
    );
    let started = std::time::Instant::now();
    let status = rig
        .turn_within(
            &binding,
            json!({"prompt": "Second turn.", "send_id": "second", "model": model()}),
            90,
        )
        .await;
    assert_eq!(
        status["state"], "completed",
        "the next run counted the queued refusal as its own: {status}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(90),
        "the send waited for the queue"
    );
    assert!(!queue.exists(), "the queued report wasn't acknowledged");
    assert!(
        crate::opencode2::endpoint::OUTBOX_GATED
            .lock()
            .unwrap()
            .contains(&native),
        "the next run's first request went before the queue"
    );
    // Only the planted refusal: the first run's own reports of requests that went out
    // without asking can reach the new instance too, each applied once by its own key.
    let applied: Vec<_> = rig
        .runner
        .outbox_applied()
        .into_iter()
        .filter(|(session, key)| session == &reference && key == &format!("refused/{first}/1/0"))
        .collect();
    assert_eq!(
        applied.len(),
        1,
        "the queued report wasn't applied once: {applied:?}; the queues sent: {:?}",
        rig.runner.outbox_answered()
    );
    rig.running.shutdown().await;
}

/// A stand-in for common-auth's `billing` report on OpenCode 2 (`crate::payer`), loaded
/// into the shared server the way the real auth plugins are. On each model request of the
/// probe provider it reports one billing record through the routing accessor, with the
/// request's kind, as the real plugin does once the request ends. The stand-in model
/// reports one input and one output token for every answer (`probes/opencode/probe.py`),
/// which OpenCode stores on the reply, so the `primary` report gives those counts and is
/// matched by them. Every other kind (a title) reports counts of its own.
const PAYER_BILLING_STAND_IN: &str = r#"import { appendFileSync } from "node:fs";
import { join } from "node:path";

const folder = process.env.THALAMUS_TEST_PAYER;
let sent = 0;

export default {
  id: "payer-billing-stand-in",
  async setup(ctx) {
    if (!folder) return;
    await ctx.session.hook("http.request", async (draft) => {
      const handle = globalThis[Symbol.for("cortexkit.routing")]?.(draft.sessionID);
      if (!handle) return;
      sent += 1;
      const report = {
        kind: "billing", attempt_id: `stand-in-${draft.sessionID}-${sent}`,
        request_kind: draft.kind, credential_id: "vault:stand-in", account_id: "acct-stand-in",
        provider: "probe", model: "probe", provider_request_id: `req_stand_in_${sent}`,
        status: 200, outcome: "completed", attempt: 1,
        usage: draft.kind === "primary" ? { input: 1, output: 1 } : { input: 11, output: 2 },
        // Cache facts, which the module takes and ignores for now.
        cache_ttl_ms: 300000, warming: { on: false },
      };
      handle.report(report);
      appendFileSync(join(folder, "reported.jsonl"), `${JSON.stringify(report)}\n`);
    }, { providerID: "probe" });
  },
};
"#;

/// Payer records on a real OpenCode 2 server: the session is declared in the payer store
/// before its first request, and each stand-in `billing` report ([`PAYER_BILLING_STAND_IN`])
/// for a `primary` request comes out as a `main` row whose `step_ref` is the id of the
/// assistant message OpenCode stored for it, one per turn, in order. A report of any other
/// kind is recorded with its own usage and no `step_ref`, since it has no transcript row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_billing_reports_match_their_stored_rows_in_the_payer_store() {
    let folder = crate::tests::scratch::scratch("real-opencode2-payer-auth");
    let plugin = folder.join("plugin");
    std::fs::create_dir_all(&plugin).unwrap();
    std::fs::write(
        plugin.join("package.json"),
        r#"{"name": "payer-billing-stand-in", "private": true, "type": "module", "main": "./index.mjs"}"#,
    )
    .unwrap();
    std::fs::write(plugin.join("index.mjs"), PAYER_BILLING_STAND_IN).unwrap();
    let hosts = crate::opencode2::Hosts {
        plugins: vec![plugin],
        env: std::collections::BTreeMap::from([(
            "THALAMUS_TEST_PAYER".to_owned(),
            folder.to_string_lossy().into_owned(),
        )]),
        ..Default::default()
    };
    let rig = Rig::start_hosting("real-opencode2-payer", None, hosts).await;
    // As a configuration naming OpenCode in `payer.declare` does.
    let payer = crate::payer::Payer::open_declaring(&rig.root, None, ["opencode"].into()).unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    let binding = rig.binding("ses_payer000001");
    let reference = binding.session_ref().unwrap();
    for (n, prompt) in ["Say hello.", "Say hello again."].iter().enumerate() {
        let status = rig
            .turn(
                &binding,
                json!({"prompt": prompt, "send_id": format!("payer-{n}"), "model": model(),
                    "plan": plan(&["aft", "prefrontal-core"])}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let native = native_of(&rig, &binding);
    type Stored = (
        String,
        String,
        Option<String>,
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        i64,
    );
    let rows =
        || -> Vec<Stored> {
            payer
                .store()
                .with_read(|c| {
                    c.prepare(
                    "SELECT attempt_id, request_kind, step_ref, harness, session, auth_selection,
                            account_ref, usage_json, recorded_at_ms FROM payer_record ORDER BY seq",
                )?
                .query_map([], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?,
                        r.get(6)?, r.get(7)?, r.get(8)?))
                })?
                .collect()
                })
                .unwrap()
        };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    while rows().iter().filter(|row| row.1 == "main").count() < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the payer rows never came: {:?}; reported {:?}",
            rows(),
            std::fs::read_to_string(folder.join("reported.jsonl")).unwrap_or_default()
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let stored: Vec<(String, String)> = server_store(&rig)
        .prepare(
            "SELECT id, data FROM session_message WHERE session_id=?1 AND type='assistant' ORDER BY seq",
        )
        .unwrap()
        .query_map([&native], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let assistants: Vec<String> = stored.iter().map(|(id, _)| id.clone()).collect();
    // What OpenCode stored on each reply, for a failure to show beside the reports.
    let tokens: Vec<Value> = stored
        .iter()
        .map(|(_, data)| serde_json::from_str::<Value>(data).unwrap_or_default()["tokens"].clone())
        .collect();
    let rows = rows();
    let main: Vec<Option<String>> = rows
        .iter()
        .filter(|row| row.1 == "main")
        .map(|row| row.2.clone())
        .collect();
    let expected: Vec<Option<String>> = assistants.iter().cloned().map(Some).collect();
    assert_eq!(
        main, expected,
        "each primary report names its stored row: {rows:?}; the replies' tokens {tokens:?}"
    );
    for row in &rows {
        assert_eq!(
            (row.3.as_str(), row.4.as_str()),
            ("opencode", native.as_str()),
            "{row:?}"
        );
        assert_eq!(
            (row.5.as_str(), row.6.as_deref()),
            ("vault:stand-in", Some("acct-stand-in"))
        );
        if row.1 == "main" {
            assert_eq!(row.7, None, "a main row carries no usage: {row:?}");
        } else {
            assert_eq!(
                row.2, None,
                "a request with no transcript row names none: {row:?}"
            );
            assert_eq!(
                row.7.as_deref(),
                Some(r#"{"usage":{"input_tokens":11,"output_tokens":2}}"#),
                "{row:?}"
            );
        }
    }
    let record = rig.runner.session(&reference).unwrap().unwrap();
    let owner = crate::payer::owner_principal(&serde_json::to_value(&record.owner).unwrap());
    let declared: (Option<String>, i64) = payer
        .store()
        .with_read(|c| {
            c.query_row(
                "SELECT owner_principal, declared_at_ms FROM payer_session WHERE harness='opencode' AND session=?1",
                [&native],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!(declared.0, owner);
    assert!(
        rows.iter().all(|row| declared.1 <= row.8),
        "the session was declared before any of its rows: {declared:?} {rows:?}"
    );
    rig.running.shutdown().await;
}

/// A rig whose server reaches the vault through the relay and loads a stand-in auth plugin
/// running the relay's across-restarts probe ([`crate::vault_relay::real_tests::ACROSS_RESTARTS`])
/// once, its report and asks in `files`. Answers the rig and the probe's report and ask
/// paths once the probe's watches are open, it has read its credential once, and it has
/// seen the first watch notice.
async fn vault_probe_rig(
    label: &str,
    files: &std::path::Path,
) -> (Rig, std::path::PathBuf, std::path::PathBuf) {
    use crate::vault_relay::{real_tests, stand_in::NOTICES, vault::Service};
    let report = files.join("vault.json");
    let ask = files.join("ask");
    let plugin = files.join("anthropic-auth");
    std::fs::create_dir_all(&plugin).unwrap();
    std::fs::write(
        plugin.join("package.json"),
        r#"{"name": "anthropic-auth", "private": true, "type": "module", "main": "./index.mjs"}"#,
    )
    .unwrap();
    std::fs::write(
        plugin.join("index.mjs"),
        [
            r#"import { existsSync, writeFileSync } from "node:fs";"#,
            real_tests::ACROSS_RESTARTS,
            // OpenCode loads the plugin once per folder it serves, and the module's
            // catalog reader opens a folder of its own, so the guard is per process:
            // a second probe would write the same report.
            r#"const probe = Symbol.for("thalamus.test.vault-restart-probe");
export default {
  id: "vault-restart-stand-in-auth",
  async setup() {
    if (globalThis[probe]) return;
    globalThis[probe] = true;
    void vaultAcrossRestarts(process.env.VAULT_RESTART_REPORT, process.env.VAULT_RESTART_ASK);
  },
};
"#,
        ]
        .join("\n"),
    )
    .unwrap();
    let hosts = crate::opencode2::Hosts {
        plugins: vec![plugin],
        env: [
            (
                "VAULT_RESTART_REPORT".to_owned(),
                report.to_string_lossy().into_owned(),
            ),
            (
                "VAULT_RESTART_ASK".to_owned(),
                ask.to_string_lossy().into_owned(),
            ),
        ]
        .into(),
        ..Default::default()
    };
    let rig = Rig::start_full(label, None, hosts, false, Some(true)).await;
    let vault = rig.vault.as_ref().unwrap().vault.clone();
    real_tests::watches_open(&vault, 60).await;
    real_tests::ask_read(&ask, 0);
    real_tests::reported(&report, 60, "the first read", |seen| {
        seen["reads"] == json!([42])
    })
    .await;
    vault.notify(Service::Claustrum, NOTICES[0]);
    real_tests::reported(&report, 30, "the first notice", |seen| {
        seen["notices"] == json!([1])
    })
    .await;
    (rig, report, ask)
}

/// The vault through the relay across a module restart, in the shared server: the server
/// keeps running under its holder, and its auth plugin keeps the vault client it took
/// before the restart. Adopting the server gives the relay its saved capability again.
/// A read asked while the relay is away waits, reconnects with the same token and succeeds.
/// The plugin's watches open before the restart keep delivering after it:
/// neither ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_the_vault_accessor_reads_and_watches_across_a_module_restart() {
    use crate::vault_relay::{real_tests, stand_in::NOTICES, vault::Service};
    let files = tempfile::tempdir().unwrap();
    // A short label: the relay's socket path lives under it.
    let (rig, report, ask) = vault_probe_rig("v15r", files.path()).await;
    let pid = rig.running.server_pid().await.expect("a running server");
    assert!(held_record(&rig).relay_provisioned);
    let grant_name = crate::module_secrets::relay_name("opencode2");
    let kept = rig.secrets.get(&grant_name).await.unwrap().unwrap();
    let saved: crate::vault_relay::capability::Saved =
        serde_json::from_slice(kept.value.expose()).unwrap();
    assert_eq!(
        saved.plugins,
        [crate::vault_relay::share::Plugin::Anthropic]
    );
    assert!(!rig.root.join("vault-relay/token").exists());
    assert!(!rig.root.join("pi-heads.json").exists());
    assert!(!thalamus_holder::record::secret_path(
        &thalamus_holder::holders_dir(&rig.root),
        "opencode2"
    )
    .exists());
    let asked = ask.clone();
    let (rig, reached) = rig
        .reopened_after(None, std::time::Duration::from_secs(1), move |_| {
            // A read asked while the relay is away.
            real_tests::ask_read(&asked, 1);
            std::thread::sleep(std::time::Duration::from_secs(1));
        })
        .await;
    reached.unwrap_or_else(|error| panic!("the held server wasn't adopted: {error}"));
    assert!(rig.runner.host_drain_deadline("opencode2").is_none());
    let vault = rig.vault.as_ref().unwrap();
    assert_eq!(
        rig.secrets.get(&grant_name).await.unwrap().unwrap().version,
        kept.version
    );
    assert_eq!(
        rig.running.server_pid().await,
        Some(pid),
        "a second server started"
    );
    // The probe's reads go on from the same client: the second is the one asked while
    // the relay was away.
    let seen = real_tests::reported(
        &report,
        90,
        "the read asked while the relay was away",
        |seen| seen["reads"].as_array().unwrap().len() == 2,
    )
    .await;
    assert_eq!(seen["reads"], json!([42, 42]), "{seen}");
    real_tests::watches_open(&vault.vault, 30).await;
    vault.vault.notify(Service::Claustrum, NOTICES[1]);
    let seen = real_tests::reported(&report, 30, "the notice sent after the restart", |seen| {
        seen["notices"].as_array().unwrap().len() == 2
    })
    .await;
    assert_eq!(seen["notices"], json!([1, 2]), "{seen}");
    assert_eq!(
        (&seen["scoped"], &seen["usage"]),
        (&Value::Null, &Value::Null),
        "a watch ended across the restart: {seen}"
    );
    rig.running.shutdown().await;
}

/// The signed floor (llm-runner §11.1.1) on real OpenCode 2.2.3, to Claude Opus 5.5 over
/// Anthropic Messages, whose signed reasoning the stand-in writes with a marker in its
/// text and signature (`THINK_SIGNED:<marker>`). A plan change that removes a tool leaves
/// the signed reasoning from before it out of the first request offering the new tools,
/// and of every later one; reasoning written after the change is kept; a module restart
/// sends the same history bytes. `view`: the session has a compaction provider, which
/// applies a view editing before the floor after the change (accepted: the floor covers
/// the signed part it would otherwise break); without it, the plugin strips through the
/// rides-only plan.
async fn signed_floor_on_opencode2(view: bool) {
    use cortexkit_role_compaction::view::{Edit, EditOp, View};
    let label = if view {
        "real-opencode2-floor-view"
    } else {
        "real-opencode2-floor"
    };
    let mc = view.then(|| Arc::new(super::test_providers::Mc::default()));
    let mut rig = Rig::start_full(label, mc, Default::default(), true, None).await;
    let binding = rig.binding("ses_signedfloor");
    let claude = json!({"provider": "claude", "model": "claude-opus-5-5"});
    let mut first_plan = plan(&["aft", "prefrontal-core"]);
    if view {
        first_plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    }
    let turn = |prompt: &str, send_id: &str| json!({"prompt": prompt, "send_id": send_id});
    let mut first = turn("THINK_SIGNED:FLOORONE First turn.", "first");
    first["model"] = claude.clone();
    first["plan"] = first_plan.clone();
    assert_eq!(rig.turn(&binding, first).await["state"], "completed");
    assert_eq!(
        rig.turn(&binding, turn("Second turn.", "second")).await["state"],
        "completed"
    );
    let carrying = |rig: &Rig, marker: &str| -> Vec<Value> {
        claude_requests(rig)
            .into_iter()
            .filter(|request| request["messages"].to_string().contains(marker))
            .collect()
    };
    let before = carrying(&rig, "Second turn.").remove(0);
    assert!(before.to_string().contains("SIG_FLOORONE"), "{before}");
    assert!(before.to_string().contains("Thought FLOORONE"), "{before}");

    // A reorder of the plan's tool items alone (its composition must stay as it is): the
    // model's tool set stays, so no floor.
    let mut reordered = first_plan.clone();
    reordered["tool_items"] = reordered_items(&reordered);
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": reordered, "policy": "immediately", "generation": 1}),
        )
        .await;
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    assert_eq!(
        rig.turn(&binding, turn("Reordered turn.", "reordered"))
            .await["state"],
        "completed"
    );
    let kept = carrying(&rig, "Reordered turn.").remove(0);
    let reference = binding.session_ref().unwrap();
    assert_eq!(
        rig.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .baseline
            .applied_generation,
        1
    );
    assert!(
        rig.runner.stored_floor(&reference).is_none(),
        "a reorder alone recorded a floor"
    );
    assert!(
        kept.to_string().contains("SIG_FLOORONE"),
        "a reorder stripped: {kept}"
    );
    assert_eq!(claude_tools(&kept), claude_tools(&before));

    // The plan takes `bash` away.
    let mut changed = without_tool(first_plan.clone(), "bash");
    changed["tool_items"] = reordered_items(&changed);
    let reply = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": changed, "policy": "immediately", "generation": 2}),
        )
        .await;
    assert_eq!(reply["accepted_generation"], 2, "{reply}");
    assert_eq!(
        rig.turn(&binding, turn("Third turn.", "third")).await["state"],
        "completed"
    );
    let after = carrying(&rig, "Third turn.").remove(0);
    assert!(
        !claude_tools(&after).contains(&"bash".to_owned()),
        "{after}"
    );
    for retired in ["SIG_FLOORONE", "Thought FLOORONE"] {
        assert!(
            !after.to_string().contains(retired),
            "the first request with the new tools carries {retired}: {after}"
        );
    }
    assert!(
        after.to_string().contains("Said FLOORONE"),
        "the answer's text went too: {after}"
    );
    let floor = rig
        .runner
        .stored_floor(&reference)
        .expect("the tool change recorded no floor");

    if view {
        // A view leaving out the first prompt edits before the floor's signed part.
        let mut provider = binding.clone();
        provider.role_versions = Some(std::collections::BTreeMap::from([(
            "compaction-runner".to_owned(),
            "v1".to_owned(),
        )]));
        provider.principal = Some(subc_protocol::Principal::Reserved {
            module_id: "magic-context".into(),
        });
        let page = rig
            .call(
                &provider,
                "session.entries",
                json!({"select": {"by": "after"}, "detail": "full"}),
            )
            .await;
        let prompt = page["entries"][0]["mid"].as_str().unwrap().to_owned();
        let edit = Edit::new(
            1,
            EditOp::Drop {
                mid: prompt,
                part: None,
            },
        );
        let accepted = rig
            .call(
                &provider,
                "session.apply_view",
                json!({"view": View::seal(1, vec![edit])}),
            )
            .await;
        assert_eq!(accepted["answer"], "accepted", "{accepted}");
    }

    // Reasoning written after the change is kept; the floor's stays out.
    assert_eq!(
        rig.turn(
            &binding,
            turn("THINK_SIGNED:FLOORTWO Fourth turn.", "fourth")
        )
        .await["state"],
        "completed"
    );
    assert_eq!(
        rig.turn(&binding, turn("Fifth turn.", "fifth")).await["state"],
        "completed"
    );
    let fifth = carrying(&rig, "Fifth turn.").remove(0);
    assert!(fifth.to_string().contains("SIG_FLOORTWO"), "{fifth}");
    assert!(!fifth.to_string().contains("SIG_FLOORONE"), "{fifth}");
    if view {
        assert!(
            !fifth.to_string().contains("First turn."),
            "the view didn't apply: {fifth}"
        );
    }

    // A restart renders the same history bytes, under the same floor.
    rig.restart().await;
    assert_eq!(rig.runner.stored_floor(&reference), Some(floor));
    assert_eq!(
        rig.turn(&binding, turn("Sixth turn.", "sixth")).await["state"],
        "completed"
    );
    let sixth = carrying(&rig, "Sixth turn.").remove(0);
    let shared = fifth["messages"].as_array().unwrap().len() - 1;
    assert_eq!(
        sixth["messages"].as_array().unwrap()[..shared],
        fifth["messages"].as_array().unwrap()[..shared],
        "the history before the restart renders other bytes"
    );
    assert!(!sixth.to_string().contains("SIG_FLOORONE"), "{sixth}");
    rig.running.shutdown().await;
}

/// `plan`'s tool items in reverse order, as the reorder above left them.
fn reordered_items(plan: &Value) -> Value {
    let mut items = plan["tool_items"].clone();
    items.as_array_mut().unwrap().reverse();
    items
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_tool_change_strips_earlier_signed_reasoning() {
    signed_floor_on_opencode2(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_tool_change_strips_earlier_signed_reasoning_under_a_view() {
    signed_floor_on_opencode2(true).await;
}

/// Sends a stopped process `SIGCONT` when dropped, so a failing test doesn't leave it
/// stopped.
#[cfg(unix)]
struct Resume(thalamus_harness::process_identity::ProcessIdentity);

#[cfg(unix)]
impl Drop for Resume {
    fn drop(&mut self) {
        let _ = thalamus_harness::process_identity::signal_process(&self.0, libc::SIGCONT);
    }
}

/// Late adoption: the new instance's start finds the server's holder not answering past its
/// hello wait (shortened here, as in the rig's other late-adoption test) and adopts no
/// host. Its relay does not restore the grant until a later retry adopts the server. Then
/// the next vault read through that server succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
#[cfg(unix)]
async fn real_opencode2_a_server_adopted_late_reaches_the_vault_with_the_kept_token() {
    use crate::vault_relay::real_tests;
    use std::time::Duration;
    let files = tempfile::tempdir().unwrap();
    // A short label: the relay's socket path lives under it.
    let (rig, report, ask) = vault_probe_rig("v15l", files.path()).await;
    let pid = rig.running.server_pid().await.expect("a running server");
    let stopped = held_record(&rig).holder.identity.clone();
    let resume = std::sync::Arc::new(std::sync::Mutex::new(None));
    let resumed = resume.clone();
    let (rig, reached) = rig
        .reopened_after(
            Some((Duration::from_secs(1), Duration::from_secs(2))),
            Duration::ZERO,
            move |_| {
                // Every holder stops answering before the new instance starts.
                assert!(matches!(
                    thalamus_harness::process_identity::signal_process(&stopped, libc::SIGSTOP),
                    Ok(true)
                ));
                *resumed.lock().unwrap() = Some(Resume(stopped));
            },
        )
        .await;
    assert!(
        reached
            .as_ref()
            .is_err_and(|refusal| refusal["error"] == "host_unknown"),
        "the start adopted a server whose holder doesn't answer: {reached:?}"
    );
    assert_eq!(rig.running.server_pid().await, None);
    assert!(rig.secrets.relay_grant("opencode2").is_none());
    // The holder answers again: a re-ask adopts the server.
    drop(resume.lock().unwrap().take());
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while rig.running.server_pid().await != Some(pid) {
        assert!(
            std::time::Instant::now() < deadline,
            "the held server wasn't adopted once its holder answered"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    real_tests::ask_read(&ask, 1);
    let seen = real_tests::reported(&report, 60, "a read once the server was adopted", |seen| {
        seen["reads"].as_array().unwrap().len() == 2
    })
    .await;
    assert_eq!(seen["reads"], json!([42, 42]), "{seen}");
    rig.running.shutdown().await;
}

/// The runner's clock, as a real module's.
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// The raw text of every request the stand-in model received, as it wrote them down.
fn raw_captures(rig: &Rig) -> String {
    String::from_utf8(
        std::process::Command::new("curl")
            .args(["-s", &format!("http://127.0.0.1:{}/", rig.port)])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
}

/// The tool names an Anthropic Messages request offered, in the order offered.
fn claude_tools_in_order(request: &Value) -> Vec<String> {
    request["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
        .collect()
}

/// A plan view's tool names, in its order.
fn view_tools(view: &Value) -> Vec<String> {
    view["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_owned())
        .collect()
}

/// The texts of an Anthropic Messages request's `system` blocks, in order.
fn claude_system_texts(request: &Value) -> Vec<String> {
    match &request["system"] {
        Value::String(text) => vec![text.clone()],
        Value::Array(blocks) => blocks
            .iter()
            .map(|block| block["text"].as_str().unwrap_or_default().to_owned())
            .collect(),
        _ => Vec::new(),
    }
}

/// `session.plan_view` on real OpenCode 2, to Claude Opus 5.5 over Anthropic
/// Messages: after a turn, the view's system text is the system the model was sent and
/// its tools are the tools it was offered, in that order, each schema's keys in the order
/// the model got them; `newest_step` lies between the send and the run's end. A plan
/// change under `notes_until_rebuild` is pending, and once a run has told the model of it,
/// its notes are the texts the model got, each as its own message, in order. After the change
/// applies, the view is the new plan.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_plan_view_is_what_the_model_was_sent() {
    // A module start always attaches the compaction state, which keeps what the view's
    // `newest_step` names.
    let rig = Rig::start_full(
        "real-opencode2-plan-view",
        Some(Arc::new(super::test_providers::Mc::default())),
        Default::default(),
        true,
        None,
    )
    .await;
    rig.provider.tool_schemas.lock().unwrap().insert(
        ("aft".into(), "read".into()),
        json!({"type": "object", "properties": {
            "zeta_param": {"type": "string"}, "alpha_param": {"type": "integer"}}}),
    );
    let binding = rig.binding("ses_planview");
    let claude = json!({"provider": "claude", "model": "claude-opus-5-5"});
    let refused = plan_view_record::call_raw(&rig.runner, &binding, "05-no-plan")
        .await
        .expect_err("a session without a plan has a plan view");
    assert_eq!(refused.code, "no_plan", "{refused:?}");
    eprintln!(
        "PLAN_VIEW_NO_PLAN {}",
        serde_json::to_string(&refused).unwrap()
    );
    let sent_at = now_ms();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "first", "model": claude,
                "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    let ended_at = now_ms();
    assert_eq!(status["state"], "completed", "{status}");
    let raw = plan_view_record::call_raw(&rig.runner, &binding, "01-opencode2-in-force")
        .await
        .unwrap();
    eprintln!("PLAN_VIEW_OPENCODE2 {raw}");
    let view: Value = serde_json::from_str(&raw).unwrap();
    let first = claude_requests(&rig)
        .last()
        .cloned()
        .expect("no Claude request");
    // The plugin puts the plan's system text in the request's system blocks; whatever
    // else goes in front (an auth plugin's header) is in blocks of its own.
    let text = view["system"]["text"].as_str().unwrap();
    assert!(text.contains("Frozen OpenCode 2 system"), "{view}");
    assert!(
        claude_system_texts(&first)
            .iter()
            .any(|block| block == text),
        "no system block is the plan's text {text:?}: {:?}",
        claude_system_texts(&first)
    );
    assert_eq!(view_tools(&view), claude_tools_in_order(&first), "{view}");
    // The schema's keys go to the model, and come back in the view, in the same order.
    let captured = raw_captures(&rig);
    let model_order = captured.find("alpha_param").unwrap() < captured.find("zeta_param").unwrap();
    let view_order = raw.find("alpha_param").unwrap() < raw.find("zeta_param").unwrap();
    assert_eq!(
        model_order, view_order,
        "the schema's keys came back reordered"
    );
    let step = &view["newest_step"];
    let at = step["at_ms"].as_u64().unwrap_or_else(|| panic!("{view}"));
    assert!(
        sent_at <= at && at <= ended_at,
        "{sent_at} <= {at} <= {ended_at}"
    );
    assert!(view.get("pending").is_none(), "{view}");

    // A change waiting as a note: pending, and told to the model by the next run.
    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Changed OpenCode 2 system".into());
    let changed = without_tool(plan(&["aft", "prefrontal-core"]), "bash");
    rig.call(
        &binding,
        "session.refresh",
        json!({"plan": changed, "policy": "notes_until_rebuild", "generation": 1,
            "system_note": SYSTEM_NOTE}),
    )
    .await;
    let view = rig.call(&binding, "session.plan_view", json!({})).await;
    assert_eq!(view["pending"], json!({"generation": 1}), "{view}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Second turn.", "send_id": "second"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let raw = plan_view_record::call_raw(&rig.runner, &binding, "02-opencode2-pending")
        .await
        .unwrap();
    eprintln!("PLAN_VIEW_OPENCODE2_PENDING {raw}");
    let view: Value = serde_json::from_str(&raw).unwrap();
    let removal = cortexkit_role_llm_runner::plan_notes::tool_removal("bash");
    let texts = [SYSTEM_NOTE.to_owned(), removal.clone()];
    assert_eq!(view["generation"], 0, "{view}");
    assert_eq!(
        view["pending"],
        json!({"generation": 1, "notes": texts}),
        "{view}"
    );
    let second = claude_requests(&rig)
        .into_iter()
        .rfind(|request| request.to_string().contains("Second turn."))
        .unwrap();
    let prompt = holding(&second, "Second turn.")[0];
    // Each text is a system message of its own, in order, right after the prompt.
    for (at, text) in texts.iter().enumerate() {
        let placed: Vec<usize> = second["messages"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .filter(|(_, message)| {
                message["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|block| block["text"] == json!(text))
            })
            .map(|(index, _)| index)
            .collect();
        assert_eq!(placed, [prompt + 1 + at], "{text:?}: {second}");
        assert_eq!(second["messages"][placed[0]]["role"], "system", "{second}");
    }

    // The flush applies the change; the next run is under it, and so is the view.
    rig.call(
        &binding,
        "session.flush_prefix",
        json!({"send_id": "flush"}),
    )
    .await;
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Third turn.", "send_id": "third"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let view = plan_view_record::call(&rig.runner, &binding, "03-opencode2-applied")
        .await
        .unwrap();
    let third = claude_requests(&rig)
        .into_iter()
        .rfind(|request| request.to_string().contains("Third turn."))
        .unwrap();
    assert_eq!(view["generation"], 1, "{view}");
    assert!(view.get("pending").is_none(), "{view}");
    assert!(view["newest_step"]["at_ms"].is_u64(), "{view}");
    let text = view["system"]["text"].as_str().unwrap();
    assert!(text.contains("Changed OpenCode 2 system"), "{view}");
    assert!(claude_system_texts(&third)
        .iter()
        .any(|block| block == text));
    assert_eq!(view_tools(&view), claude_tools_in_order(&third), "{view}");
    assert!(!view_tools(&view).contains(&"bash".to_owned()));

    // A change that adds a tool in the middle of the plan's order applies at the next
    // run's start; that run's request offers the tools in the plan's order, not with the
    // new one last.
    let mut added = without_tool(plan(&["aft", "prefrontal-core"]), "bash");
    for provider in added["composition"]["providers"].as_array_mut().unwrap() {
        if provider["provider"] == "aft" {
            let tools = provider["tools"].as_array_mut().unwrap();
            tools.push(json!({"name": "glob_probe", "capabilities": []}));
            tools.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        }
    }
    added["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &added["composition"]
    )
    .unwrap());
    rig.call(
        &binding,
        "session.refresh",
        json!({"plan": added, "policy": "immediately", "generation": 2}),
    )
    .await;
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Fourth turn.", "send_id": "fourth"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let view = rig.call(&binding, "session.plan_view", json!({})).await;
    let fourth = claude_requests(&rig)
        .into_iter()
        .rfind(|request| request.to_string().contains("Fourth turn."))
        .unwrap();
    assert_eq!(view["generation"], 2, "{view}");
    let names = view_tools(&view);
    let at = names.iter().position(|name| name == "glob_probe").unwrap();
    assert!(
        0 < at && at + 1 < names.len(),
        "not in the middle: {names:?}"
    );
    assert_eq!(names, claude_tools_in_order(&fourth), "{view}");
    plan_view_record::finish(&rig);
    rig.running.shutdown().await;
}

/// Real OpenCode 2.2.3: after a plain turn and two turns that each call a tool, every
/// message the runner took in holds, in its index, the part numbers mapping the whole
/// session gives it (`runner::store::message_numbers`), written as each was taken in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_the_index_numbers_each_message_as_the_whole_read() {
    let rig = Rig::start("real-opencode2-message-numbers").await;
    let binding = rig.binding("ses_messagenumbers01");
    let prompts = [
        "First turn.",
        "TOOL_TURN, then answer.",
        "TOOL_TURN, then answer again.",
    ];
    for (n, prompt) in prompts.iter().enumerate() {
        let mut send = json!({"prompt": prompt, "send_id": format!("numbers-{n}")});
        if n == 0 {
            send["model"] = model();
            send["plan"] = plan(&["aft", "prefrontal-core"]);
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
    rig.running.shutdown().await;
}

/// Real OpenCode 2.2.3: after a plain turn and two turns that each call a tool, the
/// part-number rows up to a cut halfway through the session are deleted; the fill reads
/// those messages' bodies back from OpenCode 2 and writes their rows again, and every page
/// below the cut, read as a provider's read before that window is, equals the whole
/// read's entries ([`Runner::pages_below_a_cut_are_the_whole_reads`]).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_pages_below_a_cut_are_the_whole_reads_after_the_fill() {
    let rig = Rig::start("real-opencode2-number-fill").await;
    super::test_providers::attach_to_runner(
        &rig.runner,
        &rig.store,
        &Arc::new(super::test_providers::Mc::default()),
    );
    let binding = rig.binding("ses_numberfill0001");
    let prompts = [
        "First turn.",
        "TOOL_TURN, then answer.",
        "TOOL_TURN, then answer again.",
    ];
    for (n, prompt) in prompts.iter().enumerate() {
        let mut send = json!({"prompt": prompt, "send_id": format!("fill-{n}")});
        if n == 0 {
            send["model"] = model();
            send["plan"] = plan(&["aft", "prefrontal-core"]);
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
    rig.running.shutdown().await;
}

fn fixture_crash(
    recorded: &thalamus_harness::process_identity::ProcessIdentity,
) -> Result<bool, thalamus_harness::process_identity::IdentityError> {
    #[cfg(unix)]
    {
        thalamus_harness::process_identity::signal_process(recorded, libc::SIGKILL)
    }
    #[cfg(windows)]
    thalamus_harness::test_support::crash_test_process(recorded)
}
