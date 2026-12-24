//! The OpenCode 2 host. The module starts one sealed OpenCode 2 server the first time a
//! session needs it and keeps it for every OpenCode 2 session: each worker and head is a
//! session in its own project folder, so one server serves them all (measured on 2.2.3:
//! nine 5,000-message sessions peak under 1 GB).
//!
//! The server runs under a holder (`thalamus_holder`, [`held`]), so it outlives a module
//! restart: the holder alone knows its address and password, and every call to it goes
//! through the holder. The module drives sessions over the server's HTTP API that way: it
//! creates them, posts each delivery under a message id it chooses and records before
//! posting, interrupts and reads them. The plugin it loads into the server reaches the
//! module through the holder too, at the plugin endpoint, which serves the per-request
//! render, the plan's tools and the pre-user hook.
//! The server's own config switches off project config, external skills and every built-in
//! tool, so a session sees only its plan.
use crate::runner::program_refusal::NoProgram;
use crate::runner::store::harness_content::{kept_row_heap, kept_windows_limit, Row};
use crate::{
    management::{OpenModel, SharedLedger},
    runner::{
        export::ExportFile,
        host::{
            canonicalize_project_root, ExportCount, ExportError, Host, HostExport, HostState,
            Launch, Launched, ProjectRootCheck, StandbyBind, StandbyCheck, StandbySession,
            SteerHandoff,
        },
        store::harness_content::ContentLocator,
    },
};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, value::RawValue, Value};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, Mutex, OnceLock, RwLock},
};
use thalamus_harness::{
    contract::{
        DeliverError, DeliveryClass, DeliveryId, HarnessIdentity, HostHandle, HostId,
        InterruptError, LandedVia, MessageId, NativeSessionId, SessionHandle, SessionId,
    },
    ledger::{DeliveryRequest, HostDeliveryMetadata, LandedEvidence, Receipt, ReceiptState},
    read_surface::{ReadError, Usage},
};
#[cfg(test)]
use thalamus_harness_opencode::http::ServerEndpoint;
use thalamus_harness_opencode::{host as launcher, http::HolderEndpoint, v2::Client};

mod attachments;
mod catalog_compat;
mod drain;
pub mod driver;
pub mod endpoint;
mod fetch_budget;
mod loader;
pub(crate) mod machine_config;
mod prompt;
#[cfg(test)]
mod prompt_tests;
#[cfg(test)]
pub(crate) mod retry_observation;
mod served;
mod window_pages;
pub(crate) use endpoint::plugin_protocol;
pub(crate) mod auth_plugins;
pub(crate) mod content;
mod ended_runs;
#[cfg(test)]
mod ended_tests;
pub(crate) mod ending;
mod fork;
pub(crate) mod held;
mod idle;
pub(crate) mod installed;
pub(crate) mod runner_hosts;
mod servers;
mod tool_step;
pub(crate) use crate::runner::host::ServerRole;
pub(crate) use idle::{call_on, worker_host, CallClient};
pub(crate) use servers::expects_workers;
use servers::{Module, WorkerServer};
#[cfg(test)]
mod missed_rows;
#[cfg(test)]
mod models_tests;
#[cfg(test)]
mod replace_tests;

/// Data folders whose OpenCode 2 hosts start as a shipped build's do, with no vault until
/// one is set ([`Opencode2Host::set_secrets`]). Other test hosts share an in-memory one.
#[cfg(test)]
static WITHOUT_A_VAULT: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());

/// Make hosts created under `root`, a test's data folder, start with no vault.
#[cfg(test)]
pub(crate) fn start_without_a_vault(root: &std::path::Path) {
    WITHOUT_A_VAULT.lock().unwrap().push(root.to_path_buf());
}

#[cfg(test)]
fn starts_without_a_vault(root: &std::path::Path) -> bool {
    WITHOUT_A_VAULT
        .lock()
        .unwrap()
        .iter()
        .any(|registered| root.starts_with(registered))
}
pub(crate) mod short_answer;
pub(crate) mod split_parts;
pub(crate) mod stored_media;
#[cfg(feature = "test-support")]
mod test_grants;
#[cfg(test)]
mod unknown_tests;
mod unresolved;

#[cfg(all(test, feature = "test-support", debug_assertions))]
impl Opencode2Host {
    pub(crate) async fn holder_for_test(&self) -> Arc<thalamus_holder::attached::Attached> {
        self.server
            .lock()
            .await
            .as_ref()
            .expect("the server is attached")
            .held
            .attachment()
    }
}

/// The harness name OpenCode 2 sessions carry on the wire and in the store.
pub use crate::runner::host::OPENCODE2 as HARNESS;

/// The folder in the plugin directory (`opencode2-plugin/thalamus/vault-accessor`) holding
/// the plugin that only installs the vault relay's accessor for the auth plugins, and
/// registers nothing.
pub const VAULT_ACCESSOR_PLUGIN: &str = "vault-accessor";

/// The encoding recorded with an OpenCode 2 landing: the receipt's message id is the id
/// the runner chose for the message and posted it under, and there is no part id.
pub const MESSAGE_ENCODING: &str = "host-message-v1";

/// The text of the hidden prompt the runner posts to resume a step a restart interrupted. The
/// plugin recognises the prompt by this exact text (`restartTriggersOf` in index.ts), and
/// reports it so the runner can end the run's restart wait.
pub(crate) const RESTART_PROMPT: &str = crate::runner::store::entry_codec::opencode2::RESUME_PROMPT;

/// The OpenCode 2 section of the module's configuration file.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The pinned OpenCode 2 executable.
    pub executable: PathBuf,
    /// The plugin version directory, loaded directly when no loader is configured.
    pub plugin: PathBuf,
    /// Fixed loader folder. Without it the server loads the plugin directly.
    #[serde(default)]
    pub loader: Option<PathBuf>,
    /// Provider configuration written into the server's own config file.
    #[serde(default = "empty_object")]
    pub providers: Value,
    /// Auth plugins, their variables and login entries for the server.
    #[serde(default)]
    pub hosts: Hosts,
    /// Enable tool-aware fork asks on this host.
    #[serde(default)]
    pub fork_tools: bool,
    /// Place newly admitted worker sessions on a separate server.
    #[serde(default)]
    pub worker_server: bool,
    /// How long a held server can finish its turns before a planned host update.
    /// Zero replaces immediately.
    #[serde(default = "crate::config::default_drain_max_minutes")]
    pub drain_max_minutes: u32,
}

/// The server's plugins loaded before the module's own (the person's auth plugins), the
/// variables those plugins read, and the provider entries OpenCode needs in its own
/// `auth.json` before it loads them.
#[derive(Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hosts {
    #[serde(default)]
    pub plugins: Vec<PathBuf>,
    #[serde(default)]
    pub env: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub auth: serde_json::Map<String, Value>,
    /// Unattended logins run before the server first starts, such as an auth plugin's
    /// vault method.
    #[serde(default)]
    #[serde(deserialize_with = "deserialize_logins")]
    pub logins: Vec<thalamus_harness_opencode::host::Login>,
    /// The providers whose auth plugin, as loaded here, reads a session's cache policy
    /// through the routing handle's `cache()` (llm-runner `cache_policy`). The module
    /// declares the group for OpenCode 2 sessions only while this names at least one;
    /// until then a caller's `cache` is refused by name. Empty by default: list a
    /// provider only once its plugin release reads the policy, since declaring tells
    /// callers their request reaches a plugin that acts on it.
    #[serde(default)]
    pub cache_policy: Vec<String>,
}

fn deserialize_logins<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<launcher::Login>, D::Error> {
    let logins = Vec::<launcher::Login>::deserialize(deserializer)?;
    for login in &logins {
        if login
            .plugin
            .as_deref()
            .is_some_and(|id| crate::vault_relay::share::Plugin::from_id(id).is_none())
        {
            return Err(serde::de::Error::custom("unknown relay plugin in login"));
        }
    }
    Ok(logins)
}

fn empty_object() -> Value {
    json!({})
}

/// What the shared server's launch digest covers ([`crate::holder_launch::digest`]), from its
/// configuration and whether the vault relay is switched on: everything that decides how
/// the server runs, apart from the plugin folder (its own digest), the server's password,
/// its port and its plugin's link (the holder's), and the relay's address and token.
/// `worker_server` controls session placement, not how this server runs.
pub(crate) fn launch_facts(config: &Config, relay: bool) -> std::io::Result<Value> {
    use crate::holder_launch::digest::{content_digest, file_digest};
    let env = crate::vault_relay::host_environment(
        &config.hosts.env,
        relay.then_some(&crate::vault_relay::HostVault::Unavailable),
    );
    let auth_plugins = config
        .hosts
        .plugins
        .iter()
        .map(|plugin| Ok(json!({"path": plugin, "content": content_digest(plugin)?})))
        .collect::<std::io::Result<Vec<_>>>()?;
    Ok(json!({
        "kind": HARNESS,
        "executable": file_digest(&config.executable)?,
        "arguments": thalamus_harness_opencode::host::served_arguments(0),
        "env": env,
        "providers": config.server_providers(),
        "disabled_builtins": BUILTINS
            .iter()
            .map(|name| format!("opencode.tool.{name}"))
            .collect::<Vec<_>>(),
        "native_tools": false,
        "own_compaction": true,
        "part_rows": false,
        "auth_plugins": auth_plugins,
        "vault_accessor": relay,
        "auth": config.hosts.auth,
        "logins": config
            .hosts
            .logins
            .iter()
            .map(|login| json!([login.provider, login.method]))
            .collect::<Vec<_>>(),
    }))
}

/// The digests a launch of the shared server records, and a start expects of a held one.
pub(crate) fn launch_digests(
    config: &Config,
    relay: bool,
) -> std::io::Result<crate::holder_launch::compat::Digests> {
    Ok(crate::holder_launch::compat::Digests {
        algorithm: crate::holder_launch::digest::ALGORITHM.into(),
        launch: crate::holder_launch::digest::launch_digest(&launch_facts(config, relay)?),
        plugin: crate::holder_launch::digest::content_digest(config.loaded_plugin())?,
    })
}

/// The running parts of the OpenCode 2 host: its plugin endpoint, the driver that brings
/// finished messages in, and the watcher that keeps the shared server up. Dropping it stops
/// them; the server itself runs on under its holder until a stop asks the holder to end it.
pub struct Running {
    host: Arc<Opencode2Host>,
    _heads: servers::RunningServer,
    _workers: Option<servers::RunningServer>,
    _serves: crate::runner::serves::RefreshTask,
    _installed: Option<[crate::harness_programs::Following; 2]>,
}

impl Running {
    /// The host this module start brought up.
    #[cfg(test)]
    pub(crate) fn host(&self) -> &Arc<Opencode2Host> {
        &self.host
    }

    /// A plugin request to `path` for session `reference`, which OpenCode 2 calls
    /// `session` and the host knows by `key`, through this start's endpoint, as the plugin
    /// sends it once the endpoint knows the session.
    #[cfg(test)]
    pub(crate) async fn plugin_request(
        &self,
        key: &str,
        reference: &str,
        session: &str,
        path: &str,
        value: Value,
    ) -> Result<Value, &'static str> {
        self._heads
            ._endpoint
            .test_request(key, reference, session, path, value)
            .await
    }

    /// Stop serving the plugin, as a module that crashed does: the server and its plugin
    /// run on under the holder, and reach no module.
    #[cfg(test)]
    pub(crate) fn stop_serving(&self) {
        self.host
            .stopped_serving
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Stop the shared server.
    pub async fn shutdown(&self) {
        self.host.shutdown().await;
    }

    /// Let the shared server go for the next module instance to adopt, as a stop that
    /// keeps the hosts does ([`Opencode2Host::release`]).
    pub async fn release(&self) {
        self.host.release().await;
    }

    /// Pause the shared server until the guard drops, and its process id. Its holder runs
    /// on and answers for it.
    #[cfg(all(unix, test))]
    pub(crate) async fn pause_server(&self) -> Option<(PausedServer, u32)> {
        let server = self.host.server.lock().await;
        let host = server.as_ref()?.held.record.host.clone()?;
        let pid = host.identity.pid;
        assert!(
            matches!(
                thalamus_harness::process_identity::signal_process(&host.identity, libc::SIGSTOP),
                Ok(true)
            ),
            "the server could not be paused"
        );
        Some((PausedServer(host.identity), pid))
    }

    /// Ask for the shared server as every host operation does first, starting or
    /// replacing it as that does.
    #[cfg(test)]
    pub(crate) async fn reach_server(&self) -> bool {
        self.host.client().await.is_ok()
    }

    /// The shared server's process id, when one runs.
    #[cfg(test)]
    pub(crate) async fn server_pid(&self) -> Option<u32> {
        let server = self.host.server.lock().await;
        Some(server.as_ref()?.held.record.host.as_ref()?.identity.pid)
    }

    /// The driver that brings the host's sessions in.
    #[cfg(test)]
    pub(crate) fn driver(&self) -> &Arc<driver::Driver> {
        &self._heads._driver
    }
}

/// A server paused by [`Running::pause_server`]; it runs again when this drops.
#[cfg(all(unix, test))]
pub(crate) struct PausedServer(thalamus_harness::process_identity::ProcessIdentity);

#[cfg(all(unix, test))]
impl Drop for PausedServer {
    fn drop(&mut self) {
        assert!(
            matches!(
                thalamus_harness::process_identity::signal_process(&self.0, libc::SIGCONT),
                Ok(true)
            ),
            "the paused server could not be resumed"
        );
    }
}

/// Start the plugin endpoint, driver and shared server for `host`. If the holder
/// process kept a server alive across a module restart, adopt that server instead.
pub async fn start(
    runner: &Arc<crate::runner::Runner>,
    host: Arc<Opencode2Host>,
) -> Result<Running, crate::Error> {
    let phase_started = tokio::time::Instant::now();
    host.reap_abandoned_auth_checks().await;
    runner.declare_cache_policy(HARNESS, &host.config.hosts.cache_policy);
    // anthropic-auth keeps the cache warm on this host; from 2.20.0 it warms a run's cache
    // only while the run waits on a tool call when the run asks so (`keep_warm:
    // "tool_waits"`, using the plugin's `tool_wait()`). The deployment that places this
    // build places anthropic-auth 2.20.0 or later with it.
    runner.declare_cache_tool_waits(HARNESS);
    let heads = servers::start(runner, &host).await;
    let catalog_host = host.clone();
    let module = host.module.clone();
    let serves = runner.serves.watch_catalog_with(
        host.catalog_client.subscribe(),
        move || module.installed.program_missing(),
        move |client| {
            let host = catalog_host.clone();
            async move { served::read_catalog(&host, &client).await }
        },
    );
    crate::wire::log_startup_phase("opencode_heads", phase_started);
    let phase_started = tokio::time::Instant::now();
    let workers = match &host.workers {
        Some(workers) => Some(servers::start(runner, &workers.server).await),
        None => None,
    };
    crate::wire::log_startup_phase("opencode_workers", phase_started);
    Ok(Running {
        _installed: host.follow_installed(),
        host,
        _heads: heads,
        _workers: workers,
        _serves: serves,
    })
}

pub(crate) fn configure_fork_tools(runner: &crate::runner::Runner, config: &Config) {
    let ids = config.fork_tools.then(|| {
        let providers = &config.providers;
        // Fork tools are described by fleet provider; an auth plugin's own name for a
        // provider means its fleet one.
        let ids: Vec<String> = if let Some(enabled) = providers["enabled_providers"].as_array() {
            enabled
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        } else {
            providers["provider"]
                .as_object()
                .into_iter()
                .flat_map(|items| items.keys().cloned())
                .collect()
        };
        let mut fleet = Vec::new();
        for id in ids {
            let id = crate::runner::provider_names::fleet_provider(&id).to_owned();
            if !fleet.contains(&id) {
                fleet.push(id);
            }
        }
        fleet
    });
    runner.set_opencode2_fork_tools(ids);
}

enum Adoption {
    Attached,
    Unknown(String),
    NotClassified,
    /// No server runs: there never was one, or its end is proven. A caller that needs one
    /// starts it.
    Dormant,
}

struct Server {
    held: held::Held,
    ready: bool,
}

/// What reaching the server found ([`Opencode2Host::client`]).
enum Reached {
    Client(Arc<Client>),
    /// Startup checked for a held server but has no operation requesting a new one.
    Dormant,
    /// The server `holder` kept ended, as its recorded ending says ([`ending`]), and its
    /// holder hadn't exited when that was learned: wait, at most a stop's wait, for the
    /// holder to be proven gone, and then reach the server again. `then`, when set, is the
    /// refusal if it isn't proven gone in time.
    AwaitGone {
        then: Option<Value>,
        /// This caller's claim ([`Opencode2Host::ending`]): while it waits, nobody asks the
        /// exiting holder again, which on its way out may not answer.
        claim: tokio::sync::watch::Sender<()>,
    },
    /// `client` reaches the server that follows the one `holder` kept, whose runs are still
    /// to end `interrupted` with `reason`, as its recorded ending says: they end first,
    /// through `client`, and only then is `client` handed out.
    EndRuns {
        holder: thalamus_harness::process_identity::ProcessIdentity,
        reason: String,
        client: Arc<Client>,
        /// This caller's claim on the ending ([`Opencode2Host::ending`]): held while it
        /// ends the runs, dropped once it has recorded them ended, or failed, or was
        /// cancelled, which lets the callers waiting on it go on.
        claim: tokio::sync::watch::Sender<()>,
    },
    /// Reach the server again at once: an ending was just recorded.
    Again,
    /// Another caller is ending the runs of a dead holder: wait until `done` closes, then
    /// reach the server again.
    Wait(tokio::sync::watch::Receiver<()>),
}

#[derive(Clone, Copy)]
enum ReachMode {
    Call,
    Watch,
    Adopt,
}

/// A dead holder's runs being ended by the caller that claimed it ([`Reached::EndRuns`]).
/// `done` closes when that caller drops its claim.
struct Ending {
    holder: thalamus_harness::process_identity::ProcessIdentity,
    done: tokio::sync::watch::Receiver<()>,
}

impl Ending {
    fn open(&self) -> bool {
        // The receiver errs once the claim's sender is dropped.
        self.done.has_changed().is_ok()
    }
}

/// What a test puts in place of ending the server's runs and of launching a server, to
/// order callers deterministically without a runner or an OpenCode 2 executable.
#[cfg(test)]
#[derive(Default)]
struct TestSeams {
    #[allow(clippy::type_complexity)]
    end_runs: OnceLock<
        Box<
            dyn Fn(
                    String,
                )
                    -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Value>> + Send>>
                + Send
                + Sync,
        >,
    >,
    #[allow(clippy::type_complexity)]
    launch: OnceLock<Box<dyn Fn() -> Result<Arc<Client>, Value> + Send + Sync>>,
    machine_config: OnceLock<machine_config::Paths>,
    /// Capture the exact spec before a holder is started.
    launch_spec: OnceLock<Mutex<Option<thalamus_holder::LaunchSpec>>>,
    /// How many times a caller started waiting for another caller's ending.
    waits: std::sync::atomic::AtomicUsize,
    /// How long a stop waits for the server to be proven gone, in place of [`STOP_WITHIN`].
    stop_within: OnceLock<std::time::Duration>,
    /// Hold an authenticated plugin exchange until the test releases it.
    plugin_exchange: OnceLock<(tokio::sync::Notify, tokio::sync::Notify)>,
    /// Run once a server to be replaced has been stopped and its attachment dropped,
    /// before the wait for it to be proven gone.
    #[allow(clippy::type_complexity)]
    after_replace_stop: OnceLock<
        Box<
            dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
                + Send
                + Sync,
        >,
    >,
}

/// How the watcher keeps a wanted shared server up between operations ([`watch`]). A
/// wanted server that went away is started again once its holder has reported its end
/// and exited. A server that stops answering is never stopped or
/// replaced: it may be building a large request, and it holds every hosted session's turn
/// in flight. It is named on health as degraded instead; disable then enable is the
/// operator's remedy.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Watch {
    /// How often the watcher looks whether the server's process exited.
    pub(crate) every: std::time::Duration,
    /// How often it asks a running server for its info, and how long it waits for the
    /// answer.
    pub(crate) probe_every: std::time::Duration,
    pub(crate) probe_wait: std::time::Duration,
    /// A server whose probes all went unanswered for this long, at least `hung_probes` of
    /// them in a row, is named on health as not answering. Far longer than any request
    /// takes to build: meanwhile every call the module makes to it fails after its own 10 s.
    pub(crate) hung_after: std::time::Duration,
    pub(crate) hung_probes: u32,
    /// The wait after a first failed start; each further failure in a row doubles it, up
    /// to `retry_max`.
    pub(crate) retry_first: std::time::Duration,
    pub(crate) retry_max: std::time::Duration,
}

impl Default for Watch {
    fn default() -> Self {
        use std::time::Duration;
        Self {
            every: Duration::from_secs(1),
            probe_every: Duration::from_secs(15),
            probe_wait: Duration::from_secs(10),
            hung_after: Duration::from_secs(120),
            hung_probes: 8,
            retry_first: Duration::from_secs(1),
            retry_max: Duration::from_secs(60),
        }
    }
}

/// The running server's unanswered probes in a row ([`Watch::hung_after`]).
#[derive(Debug, Default)]
struct Liveness {
    silent_since: Option<tokio::time::Instant>,
    missed: u32,
}

/// What one probe's answer made of the server.
#[derive(Debug, PartialEq, Eq)]
enum Probe {
    /// It answered; `after` probes in a row had gone unanswered before.
    Answered { after: u32 },
    /// It didn't answer, `missed` probes in a row, but not yet for long enough.
    Missed { missed: u32 },
    /// It answered no probe for `silent`, `missed` probes in a row: it is hung.
    Hung {
        silent: std::time::Duration,
        missed: u32,
    },
}

impl Liveness {
    /// Record whether the probe sent at `now` was `answered`.
    fn probed(&mut self, answered: bool, now: tokio::time::Instant, watch: &Watch) -> Probe {
        if answered {
            let after = std::mem::take(self).missed;
            return Probe::Answered { after };
        }
        let since = *self.silent_since.get_or_insert(now);
        self.missed += 1;
        let silent = now - since;
        if self.missed >= watch.hung_probes && silent >= watch.hung_after {
            Probe::Hung {
                silent,
                missed: self.missed,
            }
        } else {
            Probe::Missed {
                missed: self.missed,
            }
        }
    }
}

/// Failed starts of the server in a row, and when the next may be tried.
#[derive(Debug, Default)]
struct Retry {
    failed: u32,
    next: Option<tokio::time::Instant>,
}

impl Retry {
    fn due(&self, now: tokio::time::Instant) -> bool {
        self.next.is_none_or(|at| now >= at)
    }

    /// A start failed at `now`: answers how long until the next is tried.
    fn failed(&mut self, now: tokio::time::Instant, watch: &Watch) -> std::time::Duration {
        let wait = watch
            .retry_first
            .saturating_mul(1 << self.failed.min(16))
            .min(watch.retry_max);
        self.failed = self.failed.saturating_add(1);
        self.next = Some(now + wait);
        wait
    }
}

/// The watcher's task; aborted when [`Running`] drops.
struct Watcher(tokio::task::JoinHandle<()>);

impl Drop for Watcher {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// What the watcher finds of the shared server ([`Opencode2Host::seen`]).
enum Seen {
    /// No server is wanted: none was asked for yet, or the module shut it down.
    Unwanted,
    /// One is wanted, and none runs: it exited, or the last start failed.
    Gone,
    /// The replacement is alive but must settle the previous server's runs first.
    Ending,
    /// One runs, reached through this client.
    Running(Arc<Client>),
}

/// Keep a wanted shared server up ([`Watch`]): start a new
/// one, through a new holder, when the one wanted ended or failed to start, retrying at a
/// growing backoff; ask the holder of an Unknown server again every
/// [`thalamus_holder::reask_every`]; and name a server that answers no probe for
/// [`Watch::hung_after`] on health, never replacing or signalling it. Starts go through the
/// server's lock, as every operation's start does, so they never overlap.
async fn watch(host: std::sync::Weak<Opencode2Host>) {
    let mut liveness = Liveness::default();
    let mut retry = Retry::default();
    // The server the liveness record is about, and when it is probed next.
    let mut probed: Option<Arc<Client>> = None;
    let mut next_probe = tokio::time::Instant::now();
    // When the inputs whose outcome the holder couldn't confirm are read again.
    let mut next_settle = tokio::time::Instant::now();
    loop {
        let Some(every) = host.upgrade().map(|host| host.watch().every) else {
            return;
        };
        tokio::time::sleep(every).await;
        let Some(host) = host.upgrade() else {
            return;
        };
        let watch = host.watch();
        let now = tokio::time::Instant::now();
        host.release_installed();
        host.maybe_replace_drained().await;
        host.maybe_stop_idle().await;
        let client = match host.seen().await {
            Seen::Unwanted => {
                (liveness, retry, probed) = Default::default();
                continue;
            }
            seen @ (Seen::Gone | Seen::Ending) => {
                (liveness, probed) = Default::default();
                if !retry.due(now) {
                    continue;
                }
                match host.reclassify().await {
                    Ok(Some(_)) => {
                        tracing::info!(target: "opencode2", "the OpenCode 2 server is reachable again");
                        retry = Retry::default();
                        if let Some(runner) = host.runner.get().and_then(std::sync::Weak::upgrade) {
                            runner.host_reachable_again();
                        }
                    }
                    Ok(None) => retry = Retry::default(),
                    Err(error) => {
                        // An Unknown server's holder is asked again at its own interval.
                        let wait = if matches!(seen, Seen::Gone) && host.unknown().is_some() {
                            let reask = host.waits().1;
                            retry.next = Some(tokio::time::Instant::now() + reask);
                            reask
                        } else {
                            retry.failed(tokio::time::Instant::now(), &watch)
                        };
                        if !machine_config::is_refusal(&error) {
                            tracing::warn!(target: "opencode2", %error, retry_s = wait.as_secs_f64(),
                                "the OpenCode 2 server isn't reachable; trying again later");
                        }
                    }
                }
                continue;
            }
            Seen::Running(client) => client,
        };
        retry = Retry::default();
        if now >= next_settle && host.has_unresolved() {
            next_settle = now + unresolved::SETTLE_EVERY;
            host.settle_unresolved_soon();
        }
        if !probed
            .as_ref()
            .is_some_and(|probed| Arc::ptr_eq(probed, &client))
        {
            // A server the watcher hasn't probed yet (just started or adopted): its record
            // starts afresh, and its first probe comes a full period later, once it has
            // settled.
            probed = Some(client.clone());
            liveness = Liveness::default();
            next_probe = now + watch.probe_every;
        }
        if now < next_probe {
            continue;
        }
        let answered = matches!(
            tokio::time::timeout(watch.probe_wait, client.request("GET", "/api/info", None)).await,
            Ok(Ok(Some(_)))
        );
        let now = tokio::time::Instant::now();
        next_probe = now + watch.probe_every;
        // A probe can finish after a different server attached. Check under the same
        // lock that publishes the replacement, so an old answer can't change its health.
        let server = host.server.lock().await;
        if !server
            .as_ref()
            .is_some_and(|server| Arc::ptr_eq(&server.held.client, &client))
        {
            continue;
        }
        match liveness.probed(answered, now, &watch) {
            Probe::Answered { after: 0 } => {}
            Probe::Answered { after } => {
                tracing::info!(target: "opencode2", missed = after, "the OpenCode 2 server answers again");
                host.health_for(None);
            }
            Probe::Missed { missed } => {
                tracing::warn!(target: "opencode2", missed, "the OpenCode 2 server didn't answer a liveness probe");
            }
            Probe::Hung { silent, missed } => {
                tracing::error!(target: "opencode2", silent_s = silent.as_secs(), missed,
                    "the OpenCode 2 server answers no liveness probe; it is kept, with every turn on it");
                host.health_for(Some(format!(
                    "the OpenCode 2 server has answered no liveness probe for {} s ({missed} in a row); it is kept running, and disable then enable restarts it",
                    silent.as_secs()
                )));
            }
        }
    }
}

struct Attached {
    session: SessionId,
    /// The runner's reference for the session, which every endpoint route acts on.
    reference: String,
    /// The session's project folder, which decides the models the server offers it.
    directory: String,
}

#[cfg(test)]
thread_local! {
    static NATIVE_COMPARISONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl Attached {
    fn names(&self, native: &str) -> bool {
        #[cfg(test)]
        NATIVE_COMPARISONS.with(|count| count.set(count.get() + 1));
        self.session.0 == native
    }
}

/// How a content read reaches a running server: through its holder (the process that
/// keeps the OpenCode server across module restarts and relays the module's calls to
/// it), or, for a test whose reads go to a stand-in server, directly.
#[derive(Clone)]
pub(crate) enum Reach {
    Held(HolderEndpoint),
    #[cfg(test)]
    Direct(ServerEndpoint),
}

impl Reach {
    pub(crate) fn client(&self) -> Result<Client, thalamus_harness_opencode::http::ClientError> {
        match self {
            Self::Held(endpoint) => Client::through_holder(endpoint.clone()),
            #[cfg(test)]
            Self::Direct(endpoint) => Client::new(endpoint.clone()),
        }
    }
}

/// How to reach each running server, by the server's state folder, for content reads that
/// run outside any async task. A session's content locator names the server it lives on,
/// so a read never reaches another server's sessions.
static ENDPOINTS: OnceLock<RwLock<HashMap<String, Reach>>> = OnceLock::new();

/// How to reach the running OpenCode 2 server whose state folder is `server`, if it runs.
pub(crate) fn server_endpoint(server: &str) -> Option<Reach> {
    ENDPOINTS.get()?.read().ok()?.get(server).cloned()
}

pub(crate) fn publish_endpoint(server: &str, endpoint: Option<Reach>) {
    let mut endpoints = ENDPOINTS
        .get_or_init(|| RwLock::new(HashMap::new()))
        .write()
        .unwrap_or_else(|p| p.into_inner());
    match endpoint {
        Some(endpoint) => endpoints.insert(server.to_owned(), endpoint),
        None => endpoints.remove(server),
    };
}

/// Name `server` as running at `endpoint`, as a started server does, for a test whose
/// reads go to a stand-in instead.
#[cfg(test)]
pub(crate) fn publish_test_endpoint(server: &str, endpoint: Option<ServerEndpoint>) {
    publish_endpoint(server, endpoint.map(Reach::Direct));
}

pub struct Opencode2Host {
    idle: Option<idle::Idle>,
    role: ServerRole,
    // Only the heads instance is registered with the runner.
    workers: Option<WorkerServer>,
    module: Arc<Module>,
    ledger: SharedLedger,
    loader: Arc<crate::plugin_swap::Reports>,
    /// What every server is started with. With [`Self::installed`], its executable and
    /// sign-in plugins are empty: each launch looks them up ([`Self::launch_config`]).
    config: Config,
    installed: Option<installed::Source>,
    /// The server's private HOME, XDG roots and database live here.
    state_dir: PathBuf,
    inventory_dir: PathBuf,
    /// The module's data folder, where holders keep their records.
    data_root: PathBuf,
    holders_dir: PathBuf,
    /// The plugin endpoint, which answers the plugin's requests the holder passes on.
    plugin: OnceLock<std::sync::Weak<endpoint::Endpoint>>,
    /// This host, for the tasks that answer its plugin's requests; set by [`start`].
    this: OnceLock<std::sync::Weak<Opencode2Host>>,
    /// Set by a test that stops serving the plugin, as a crashed module does.
    #[cfg(test)]
    stopped_serving: std::sync::atomic::AtomicBool,
    /// The server's events, from the attachment of whichever holder is attached now, for the
    /// driver ([`Self::take_events`]).
    events: (
        thalamus_holder::attached::EventSink,
        Mutex<Option<thalamus_holder::events::Receiver<held::HeldEvent>>>,
    ),
    /// This instance's cached classification, changed under the server lock at
    /// the same attachment, release and bounded-refusal points as the transport.
    /// Admission never tries that async lock: a busy attached server stays attached.
    adoption: Mutex<Adoption>,
    /// The holder this instance saw lost: its link closed and its pid and start time
    /// proven gone. Once that holder's record is Gone with no reason recorded, the server's
    /// runs end `holder_lost`.
    lost_holder: Mutex<Option<thalamus_harness::process_identity::ProcessIdentity>>,
    /// The holder whose server's runs this instance has ended. A record found Gone again
    /// after its runs ended starts a new server straight away.
    runs_ended_for: Mutex<Option<thalamus_harness::process_identity::ProcessIdentity>>,
    /// The ending of a dead holder's runs that one caller has taken on, while it runs.
    /// Opened under `server`'s lock, so exactly one caller ends a holder's runs; every
    /// other caller waits for it, and no server starts until it is over.
    ending: Mutex<Option<Ending>>,
    /// Stand-ins a test puts in place of ending runs and launching a server.
    #[cfg(test)]
    seams: TestSeams,
    /// How long an attach waits for the holder's answer, and how often an Unknown
    /// server's holder is asked again ([`thalamus_holder::hello_wait`],
    /// [`thalamus_holder::reask_every`]); tests shorten them.
    waits: Mutex<(std::time::Duration, std::time::Duration)>,
    /// Set by a test to start servers without the vault accessor plugin while the relay
    /// is on, as servers started before there was one, to compare the two.
    #[cfg(test)]
    without_vault_accessor: std::sync::atomic::AtomicBool,
    /// The driver that brings each session's finished messages into the runner.
    driver: OnceLock<std::sync::Weak<driver::Driver>>,
    server: tokio::sync::Mutex<Option<Server>>,
    catalog_client: tokio::sync::watch::Sender<Option<Arc<Client>>>,
    /// Immutable outcomes from the most recent server start that passed readiness,
    /// shared with its handle. Kept after the server stops until another start replaces
    /// them; health reads never start a server.
    login_outcomes: Mutex<Arc<[launcher::LoginOutcome]>>,
    auth_plugin_failure: Mutex<Option<String>>,
    auth_plugin_trials: Mutex<Vec<auth_plugins::Trial>>,
    machine_config_block: Mutex<Option<(String, Value)>>,
    /// The attached server's holder record, for questions that can't wait on the server's
    /// lock.
    program: Mutex<Option<thalamus_holder::record::HolderRecord>>,
    /// Whether a server is wanted: set when an operation first asks for one, cleared when
    /// the module shuts it down. Changed only under `server`'s lock. The watcher keeps a
    /// wanted server up ([`watch`]).
    wanted: std::sync::atomic::AtomicBool,
    /// Set for good by [`Self::shutdown`]. An operation still in flight then (a delivery
    /// the old runner hadn't sent yet, a read of the session) must not start a new server.
    /// A server's launch record in its data folder marks the folder as in use, and the
    /// next module refuses to resume a folder whose recorded server is still running, so
    /// a server started during shutdown would leave the next module unable to start its
    /// own. Changed only under `server`'s lock.
    shut_down: std::sync::atomic::AtomicBool,
    /// How the watcher keeps the server up; tests shorten it.
    watch: Mutex<Watch>,
    attached: Mutex<attachments::Attachments>,
    /// Whether the driver has taken its first catch-up snapshot of `attached`. Both
    /// the snapshot and a new binding's check use the `attached` lock.
    caught_up: std::sync::atomic::AtomicBool,
    /// Each session's finished messages from the runner's window on, oldest first, read
    /// once from the server and then extended with the ones it adds, so a step reads only
    /// what is new and holds only the window. Memory only, within a byte budget; the
    /// server keeps the messages.
    transcripts: tokio::sync::Mutex<Transcripts>,
    /// The context window and output limit of each model the server offers in a folder.
    limits: Mutex<BTreeMap<ModelInFolder, (u64, u64)>>,
    /// The input kinds (`text`, `image`, `pdf`, ...) each model takes in a folder.
    inputs: Mutex<BTreeMap<ModelInFolder, Vec<String>>>,
    /// Every model the server listed in a folder, under the provider it listed it by:
    /// which name a fleet model runs under ([`Self::native_model`]).
    listed: Mutex<std::collections::BTreeSet<ModelInFolder>>,
    /// The configured executable and the version it reported, asked for while no server
    /// ran to say its own ([`Self::serving_version`]).
    probed: Mutex<Option<(PathBuf, String)>>,
    /// The runner, for the files a delivery's send attached.
    runner: OnceLock<std::sync::Weak<crate::runner::Runner>>,
    /// Per session, the turns OpenCode failed or interrupted itself, oldest first. OpenCode
    /// may record such an end (a plugin refused the turn's model request, say) only on the
    /// `idle` row that ends the turn, which the runner never stores, so the host reports it
    /// as how the run's turn ended ([`Host::turn_ending`]). Kept by the driver from the rows
    /// its passes read ([`driver::turn_ends`]); memory only, the newest few per session.
    ended_turns: Mutex<HashMap<String, Vec<EndedTurn>>>,
    /// Per session, the ids of the compaction markers the runner asked OpenCode for, newest
    /// last. OpenCode runs such a marker only once the turn is over, in the same drain, so
    /// when the module refuses it (its view was dropped meanwhile) the drain fails after
    /// the turn has finished; the driver reads that failure as the marker's, never the
    /// turn's ([`driver::turn_ends`]). Recorded when the marker is asked for, and again
    /// from the runner's own record when OpenCode's compaction asks for its text, so an
    /// instance started after the ask knows it too. Memory only, the newest few per session.
    asked_markers: Mutex<HashMap<String, Vec<String>>>,
    /// Fork answers on this server's sessions: each head's newest served request and each
    /// question a fork is asking now (`runner::fork`).
    forks: Arc<crate::runner::fork::Forks>,
    /// Inputs whose outcome the server's holder couldn't confirm, to read from the server
    /// and resolve, so the holder lets that session's inputs through again.
    unresolved: unresolved::Unresolveds,
}

/// The most ended turns [`Opencode2Host::ended_turns`] keeps per session. Only the turn
/// of a run still active is ever asked about, which is one of the newest.
const ENDED_TURNS_KEPT: usize = 8;

/// The most marker ids [`Opencode2Host::asked_markers`] keeps per session. The runner
/// asks for one marker at a time, so only the newest ever runs.
const ASKED_MARKERS_KEPT: usize = 8;

/// A turn OpenCode failed or interrupted itself ([`Opencode2Host::ended_turns`]).
struct EndedTurn {
    /// The ids that may name the turn as the runner reads a run's newest prompt: the row
    /// that opened the turn, and the model or folder switch rows written during it, which
    /// the runner stores in the user role.
    prompts: Vec<String>,
    /// How the turn's `idle` row says it ended.
    ended: driver::IdleEnding,
}

/// A session head's `input` facts for a model taking the input kinds `input`, or unknown
/// when the server listed none. Images and PDF documents are the attachment types the
/// prompt carries; other kinds are not inferred.
pub(crate) fn head_input(input: Option<&[String]>) -> Value {
    let Some(input) = input else {
        return json!({"attachments": "unknown"});
    };
    let takes = |kind: &str| input.iter().any(|k| k == kind);
    let mut mime_types = Vec::new();
    if takes("image") {
        mime_types.extend(["image/png", "image/jpeg", "image/webp"]);
    }
    if takes("pdf") {
        mime_types.push("application/pdf");
    }
    json!({
        "attachments": if input.iter().any(|k| k != "text") { "yes" } else { "no" },
        "modalities": input,
        "mime_types": mime_types,
    })
}

/// Messages per page when reading a session's transcript from the server.
const TRANSCRIPT_PAGE: u32 = 200;

/// Messages per page when a restored store's session is checked against the server's
/// history ([`crate::runner::restored`]). Small, since the check usually stops within the
/// first page: it reads only back to the newest message the store holds.
const HISTORY_PAGE: u32 = 20;

/// The most one session's kept transcript takes, in bytes of JSON as [`json_size`] counts
/// them. A window larger than this keeps only its newest messages, and a read reaching
/// further back reads the server again.
const TRANSCRIPT_BYTES: usize = 32 << 20;

/// A session's finished messages the host keeps, oldest first: the whole session
/// (`whole`), or from the start of the runner's window on, so what a step reads stays
/// bounded by the window. Read from the server once, then kept current by the driver
/// ([`Opencode2Host::passed`]).
struct Held {
    /// Shared with the reads that answered from them ([`Row`]).
    rows: Vec<Row>,
    /// Each row's size, as [`json_size`] counts its JSON and as [`kept_row_heap`]
    /// estimates its memory, and their sums.
    sizes: Vec<(usize, usize)>,
    bytes: usize,
    heap: usize,
    whole: bool,
    /// Oldest first: at this row, a server-issued cursor continues toward older rows.
    older_pages: Vec<(usize, String)>,
    /// The event stream's connection it was read under ([`Transcripts::epoch`]).
    epoch: u64,
    /// When a read or the driver last used it.
    used: tokio::time::Instant,
    /// When the server it was read from was launched: a reply created before then was
    /// cut off by an earlier server and is never being written ([`writing`]).
    launched_at_ms: Option<u64>,
}

impl Held {
    fn new(rows: Vec<Value>, whole: bool, launched_at_ms: Option<u64>) -> Self {
        let mut held = Self {
            rows: Vec::with_capacity(rows.len()),
            sizes: Vec::with_capacity(rows.len()),
            bytes: 0,
            heap: 0,
            whole,
            older_pages: Vec::new(),
            epoch: 0,
            used: tokio::time::Instant::now(),
            launched_at_ms,
        };
        held.extend(rows);
        held
    }

    fn cache_heap(&self) -> usize {
        self.heap
            + self.older_pages.capacity() * std::mem::size_of::<(usize, String)>()
            + self
                .older_pages
                .iter()
                .map(|(_, cursor)| cursor.capacity())
                .sum::<usize>()
    }

    fn extend(&mut self, rows: Vec<Value>) {
        for row in rows {
            let size = (json_size(&row), kept_row_heap(&row));
            self.bytes += size.0;
            self.heap += size.1;
            self.sizes.push(size);
            self.rows.push(Row::new(row));
        }
    }

    /// Drop the rows before `start`.
    fn drop_front(&mut self, start: usize) {
        if start == 0 {
            return;
        }
        for (bytes, heap) in self.sizes.drain(..start) {
            self.bytes -= bytes;
            self.heap -= heap;
        }
        self.rows.drain(..start);
        self.older_pages.retain_mut(|(at, _)| {
            if *at < start {
                return false;
            }
            *at -= start;
            true
        });
        self.whole = false;
    }

    /// Take what a driver pass read: `fresh`, every message the server lists after
    /// `survivor` (the newest message the runner stores), oldest first. The rows held
    /// after `survivor` are replaced by `fresh`'s finished ones, which is what reading the
    /// server again would hold: new messages are added, a message newer than the survivor
    /// that changed (one the runner doesn't store) is taken as it is now, and messages an
    /// undo removed go. `false` when no row held is `survivor`, and when a row held after
    /// it is missing from `fresh` with no undo (`undone`) to say it was removed: the
    /// server then lists it before `survivor` now (it lists messages in another order
    /// than when they were kept), so cutting it would lose a message the server holds.
    fn passed(&mut self, survivor: &str, fresh: &[Value], undone: bool) -> bool {
        let Some(at) = self
            .rows
            .iter()
            .rposition(|row| row["id"].as_str() == Some(survivor))
        else {
            return false;
        };
        let listed = |id: Option<&str>| fresh.iter().any(|row| row["id"].as_str() == id);
        if !undone
            && !self.rows[at + 1..]
                .iter()
                .all(|row| listed(row["id"].as_str()))
        {
            return false;
        }
        for (bytes, heap) in self.sizes.drain(at + 1..) {
            self.bytes -= bytes;
            self.heap -= heap;
        }
        self.rows.truncate(at + 1);
        self.older_pages.retain(|(row, _)| *row <= at);
        let launched = self.launched_at_ms;
        let end = fresh
            .iter()
            .position(|row| writing(row, launched))
            .unwrap_or(fresh.len());
        self.extend(fresh[..end].to_vec());
        true
    }

    /// Take `row`, message `mid` as the server serves it after OpenCode rewrote it, in
    /// place of the one held. `false` when the server holds no such message or is writing
    /// it again: what is held no longer matches the session. A message not held needs
    /// nothing.
    fn rewrite(&mut self, mid: &str, row: Option<&Value>) -> bool {
        let Some(at) = self
            .rows
            .iter()
            .position(|held| held["id"].as_str() == Some(mid))
        else {
            return true;
        };
        let Some(row) = row.filter(|row| !writing(row, self.launched_at_ms)) else {
            return false;
        };
        let size = (json_size(row), kept_row_heap(row));
        let (bytes, heap) = std::mem::replace(&mut self.sizes[at], size);
        self.bytes = self.bytes - bytes + size.0;
        self.heap = self.heap - heap + size.1;
        self.rows[at] = Row::new(row.clone());
        true
    }
}

/// About how many bytes `value` takes as JSON, counted without encoding it: what one
/// session's kept transcript is budgeted by.
fn json_size(value: &Value) -> usize {
    match value {
        Value::Null | Value::Bool(_) => 5,
        Value::Number(_) => 8,
        Value::String(text) => text.len() + 2,
        Value::Array(items) => items.iter().map(|item| json_size(item) + 1).sum::<usize>() + 2,
        Value::Object(fields) => {
            fields
                .iter()
                .map(|(key, value)| key.len() + 4 + json_size(value))
                .sum::<usize>()
                + 2
        }
    }
}

/// Every session's kept transcript, each within `per_session` bytes of JSON and all
/// within `total` bytes of memory ([`TRANSCRIPT_BYTES`] and [`kept_windows_limit`]).
struct Transcripts {
    /// Each session's transcript, with when it was last kept. Past `total`, the one kept
    /// longest ago goes, and an idle session's goes sooner ([`Self::let_go`]). That costs
    /// memory and time, never correctness: the session it belonged to reads its window from
    /// the server once, at its next read, as after a module restart.
    held: BTreeMap<String, (Held, u64)>,
    /// The memory they take together, by [`kept_row_heap`].
    heap: usize,
    clock: u64,
    per_session: usize,
    total: usize,
    /// One lock per session that a read of its transcript holds from start to end, so a
    /// read that overlaps another waits for what that one keeps, rather than finding
    /// nothing kept while the other has it out and reading the server all over again.
    /// The driver holds it too while it brings the transcript up to date.
    reading: BTreeMap<String, Arc<tokio::sync::Mutex<()>>>,
    /// How many times the driver's event stream has connected. A transcript read under
    /// an earlier connection isn't trusted unless the driver read what its session missed
    /// meanwhile ([`Opencode2Host::events_connected`]).
    epoch: u64,
    budget_warned: HashSet<String>,
}

impl Default for Transcripts {
    fn default() -> Self {
        Self {
            held: BTreeMap::new(),
            heap: 0,
            clock: 0,
            per_session: TRANSCRIPT_BYTES,
            total: kept_windows_limit(),
            reading: BTreeMap::new(),
            epoch: 0,
            budget_warned: HashSet::new(),
        }
    }
}

impl Transcripts {
    /// The lock reads of `native`'s transcript hold ([`Self::reading`]).
    fn reading(&mut self, native: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.reading.entry(native.to_owned()).or_default().clone()
    }

    /// Take `native`'s kept transcript out, to read and keep again.
    fn take(&mut self, native: &str) -> Option<Held> {
        let (held, _) = self.held.remove(native)?;
        self.heap -= held.cache_heap();
        Some(held)
    }

    /// Drop `native`'s transcript when nothing used it for `unused_for`.
    fn let_go(&mut self, native: &str, unused_for: std::time::Duration) {
        let kept = self.held.get(native);
        if kept.is_some_and(|(held, _)| held.used.elapsed() >= unused_for) {
            self.take(native);
        }
    }

    /// Keep `held` as `native`'s transcript. One over its budget keeps its newest rows;
    /// when all together are over theirs, the ones kept longest ago go.
    fn keep(&mut self, native: &str, mut held: Held) {
        self.take(native);
        let mut start = 0;
        let mut dropped = 0;
        while held.bytes - dropped > self.per_session {
            dropped += held.sizes[start].0;
            start += 1;
        }
        held.drop_front(start);
        let heap = held.cache_heap();
        while self.heap + heap > self.total {
            let Some(oldest) = self
                .held
                .iter()
                .min_by_key(|(_, (_, kept))| *kept)
                .map(|(native, _)| native.clone())
            else {
                break;
            };
            self.take(&oldest);
        }
        self.clock += 1;
        held.used = tokio::time::Instant::now();
        self.heap += heap;
        self.held.insert(native.to_owned(), (held, self.clock));
    }
}

/// The finished prefix of `rows`, the session's messages oldest first: everything before
/// the first assistant message still being written, as the runner stores them.
fn finished(rows: Vec<Value>, launched_at_ms: Option<u64>) -> Vec<Value> {
    let end = rows
        .iter()
        .position(|row| writing(row, launched_at_ms))
        .unwrap_or(rows.len());
    rows.into_iter().take(end).collect()
}

/// Whether `row` is an assistant message the server is still writing. A reply created
/// before the server was launched (`launched_at_ms`) is not, finished or not: only the
/// server that streamed it could finish it, and that server is gone. Intake stores such
/// a reply as abandoned by the same rule (`driver::store_rows`). Without it, the window
/// would stop at the cut-off reply for good, and a compaction marker written after it
/// would never be in the window, so every step asking for the rows below that marker
/// would be refused.
fn writing(row: &Value, launched_at_ms: Option<u64>) -> bool {
    row["type"] == "assistant"
        && !row["time"]["completed"].is_number()
        && !launched_at_ms.is_some_and(|launched| {
            row["time"]["created"]
                .as_u64()
                .is_some_and(|created| created < launched)
        })
}

/// For tests: how each holder this process launched exited, by its pid.
#[cfg(test)]
pub(crate) static HOLDER_EXITS: Mutex<Vec<(u32, std::process::ExitStatus)>> =
    Mutex::new(Vec::new());

/// For tests of what a read costs: by OpenCode's session id, how many requests to the
/// server reads of each session's window made, and how many messages they took.
#[cfg(test)]
pub(crate) static WINDOW_READS: Mutex<BTreeMap<String, (usize, usize)>> =
    Mutex::new(BTreeMap::new());

fn refusal(code: &str, message: impl std::fmt::Display) -> Value {
    json!({"ok": false, "error": code, "message": message.to_string()})
}

/// The host code a failed server start answers with, decided from the launcher's own
/// error. A fault only an operator can fix has a code of its own, the one Claude Code uses
/// for the same fault, so the runner refuses the start `host_unavailable` and its restart
/// recovery stops retrying. Every other failure is `host_unavailable`, which may pass by
/// itself, so the runner answers it `transient`. A missing file counts as a missing
/// executable only when the configured executable is in fact gone.
fn start_failure(error: &launcher::HostError, executable: &std::path::Path) -> &'static str {
    use launcher::HostError as E;
    match error {
        E::VersionRefused(_) => "host_version_unsupported",
        E::UnsupportedPlatform => "host_platform_unsupported",
        E::InvalidLaunch(_) | E::BridgeInactive(_) => "host_configuration_invalid",
        E::Io(io) if io.kind() == std::io::ErrorKind::NotFound && !executable.exists() => {
            "host_executable_missing"
        }
        E::ReadinessFailed { cause, .. } => start_failure(cause, executable),
        _ => "host_unavailable",
    }
}

impl Opencode2Host {
    pub(crate) fn sign_in_health_reason(&self) -> Option<String> {
        let outcomes = self
            .login_outcomes
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let mut failures: Vec<_> = outcomes
            .iter()
            .filter(|outcome| !outcome.signed_in)
            .map(|outcome| {
                format!(
                    "auth plugin {} failed to sign in ({}, {}) on the OpenCode 2 server",
                    outcome.plugin.as_deref().unwrap_or("(unspecified)"),
                    outcome.provider,
                    outcome.method
                )
            })
            .collect();
        failures.extend(self.auth_plugin_failure.lock().unwrap().clone());
        (!failures.is_empty()).then(|| failures.join("; "))
    }

    /// The sessions whose moved rows file the driver refused, each with the first message
    /// that differs from the server, or `None` when there is none.
    pub(crate) fn moved_rows_health_reason(&self) -> Option<String> {
        let driver = self.driver.get().and_then(std::sync::Weak::upgrade)?;
        let refused = driver.moved_rows_refused();
        (!refused.is_empty()).then(|| {
            let named: Vec<String> = refused
                .iter()
                .map(|(session, message)| format!("{session} (at {message})"))
                .collect();
            format!(
                "moved rows file refused for {}: it disagrees with the OpenCode 2 server",
                named.join(", ")
            )
        })
    }
    /// The key this host's server is known by in content locators: its state folder,
    /// which stays the same across server and module restarts.
    pub(crate) fn server_key(&self) -> String {
        self.state_dir.to_string_lossy().into_owned()
    }

    /// The wire protocol OpenCode 2 speaks to `provider`, as far as plan notes care: by the
    /// AI SDK package the configuration names for it, else by its built-in id. A plan
    /// note's form follows it (`runner::plan_notes::note_form`).
    pub(crate) fn note_protocol(&self, provider: &str) -> crate::runner::plan_notes::Protocol {
        use crate::runner::plan_notes::Protocol;
        match (
            provider,
            self.config.providers["provider"][provider]["npm"].as_str(),
        ) {
            (_, Some("@ai-sdk/anthropic")) | ("anthropic", None) => Protocol::AnthropicMessages,
            (_, Some("@ai-sdk/openai")) | ("openai", None) => Protocol::OpenAiResponses,
            _ => Protocol::Other,
        }
    }

    pub fn new(ledger: SharedLedger, config: Config, root: &std::path::Path) -> Self {
        Self::with_source(ledger, config, None, root)
    }

    /// A host that runs whichever OpenCode is installed when a server starts. `config` is
    /// the rest ([`crate::config::LaunchConfig::found_opencode2`]).
    pub(crate) fn installed(
        ledger: SharedLedger,
        config: Config,
        programs: Arc<crate::harness_programs::Programs>,
        root: &std::path::Path,
    ) -> Self {
        // The versions the plugin's loader is told of are measured from these files once.
        if let Err(error) = crate::runtime_trees::RuntimeTree::OpenCode2.prepare(programs.root()) {
            tracing::error!(target: "opencode2", %error, "OpenCode's plugin can't be written");
        }
        Self::with_source(ledger, config, Some(installed::Source { programs }), root)
    }

    fn with_source(
        ledger: SharedLedger,
        config: Config,
        installed: Option<installed::Source>,
        root: &std::path::Path,
    ) -> Self {
        let module = Arc::new(Module::new(root));
        let workers = expects_workers(root, &config).then(|| {
            let server = Arc::new(Self::new_server(
                ledger.clone(),
                config.clone(),
                installed.clone(),
                root,
                ServerRole::Workers,
                module.clone(),
            ));
            WorkerServer {
                adapter: server.clone(),
                server,
            }
        });
        let mut host = Self::new_server(ledger, config, installed, root, ServerRole::Heads, module);
        if let Some(workers) = &workers {
            // Both servers share the harness's record of in-flight fork questions.
            // The parent's locator decides where the child opens and runs its turns.
            host.forks = workers.server.forks.clone();
        }
        host.workers = workers;
        host
    }

    fn new_server(
        ledger: SharedLedger,
        config: Config,
        installed: Option<installed::Source>,
        root: &std::path::Path,
        role: ServerRole,
        module: Arc<Module>,
    ) -> Self {
        let loader =
            crate::plugin_swap::Reports::configured(config.loader.as_deref(), &config.plugin);
        Self {
            idle: (role == ServerRole::Workers).then(idle::Idle::default),
            role,
            workers: None,
            module,
            loader,
            ledger,
            config,
            installed,
            state_dir: root.join(role.handle_id()),
            inventory_dir: root.join("hosts"),
            data_root: root.to_path_buf(),
            holders_dir: thalamus_holder::holders_dir(root),
            plugin: OnceLock::new(),
            this: OnceLock::new(),
            #[cfg(test)]
            stopped_serving: std::sync::atomic::AtomicBool::new(false),
            events: {
                let (sender, receiver) = thalamus_holder::events::channel();
                (
                    thalamus_holder::attached::EventSink::OpenCode(sender),
                    Mutex::new(Some(receiver)),
                )
            },
            adoption: Mutex::new(Adoption::NotClassified),
            lost_holder: Mutex::new(None),
            runs_ended_for: Mutex::new(None),
            ending: Mutex::new(None),
            #[cfg(test)]
            seams: TestSeams::default(),
            waits: Mutex::new((
                thalamus_holder::hello_wait(),
                thalamus_holder::reask_every(),
            )),
            #[cfg(test)]
            without_vault_accessor: std::sync::atomic::AtomicBool::new(false),
            driver: OnceLock::new(),
            server: tokio::sync::Mutex::new(None),
            catalog_client: tokio::sync::watch::Sender::new(None),
            login_outcomes: Mutex::new(Arc::from([])),
            auth_plugin_failure: Mutex::new(None),
            auth_plugin_trials: Mutex::default(),
            machine_config_block: Mutex::new(None),
            program: Mutex::new(None),
            wanted: std::sync::atomic::AtomicBool::new(false),
            shut_down: std::sync::atomic::AtomicBool::new(false),
            watch: Mutex::new(Watch::default()),
            attached: Mutex::default(),
            caught_up: std::sync::atomic::AtomicBool::new(false),
            transcripts: tokio::sync::Mutex::new(Transcripts::default()),
            limits: Mutex::new(BTreeMap::new()),
            inputs: Mutex::new(BTreeMap::new()),
            listed: Mutex::new(std::collections::BTreeSet::new()),
            probed: Mutex::new(None),
            runner: OnceLock::new(),
            ended_turns: Mutex::new(HashMap::new()),
            asked_markers: Mutex::new(HashMap::new()),
            forks: Arc::default(),
            unresolved: Default::default(),
        }
    }

    /// The context window and output limit the server gives `model` in `directory`.
    async fn limits_in(&self, model: &OpenModel, directory: &str) -> Option<(u64, u64)> {
        self.listed_limits(model, directory).await.ok().flatten()
    }

    /// [`Self::limits_in`], telling a model the server doesn't list (`Ok(None)`) from one
    /// it couldn't be asked about: its model list wasn't read (`ModelsUnknown`), say while
    /// the server is restarting or too busy to answer within the read's budget.
    pub(crate) async fn listed_limits(
        &self,
        model: &OpenModel,
        directory: &str,
    ) -> Result<Option<(u64, u64)>, crate::runner::host::ModelsUnknown> {
        let model = self.native_model(model, directory).await?;
        let wanted = ModelInFolder::new(directory, &model.provider, &model.id);
        if let Some(limits) = self.limits.lock().unwrap().get(&wanted) {
            return Ok(Some(*limits));
        }
        self.learn_models(directory, &[&model.provider]).await?;
        Ok(self.limits.lock().unwrap().get(&wanted).copied())
    }

    /// The input kinds the server says `model` takes in `directory`, when it says.
    async fn input_in(&self, model: &OpenModel, directory: &str) -> Option<Vec<String>> {
        let model = self.native_model(model, directory).await.ok()?;
        let wanted = ModelInFolder::new(directory, &model.provider, &model.id);
        if let Some(input) = self.inputs.lock().unwrap().get(&wanted) {
            return Some(input.clone());
        }
        self.learn_models(directory, &[&model.provider])
            .await
            .ok()?;
        self.inputs.lock().unwrap().get(&wanted).cloned()
    }

    /// Fleet model `model` under the provider name the server runs it by in `directory`.
    /// An auth plugin can register a fleet provider's models under a name of its own
    /// ([`crate::runner::provider_names`]): claustrum-auth's `google-platform` holds the
    /// Gemini API-key models routing knows as `google`, even when the server also
    /// lists the original model. Read the server's list if neither name is known yet.
    pub(crate) async fn native_model(
        &self,
        model: &OpenModel,
        directory: &str,
    ) -> Result<OpenModel, crate::runner::host::ModelsUnknown> {
        use crate::runner::provider_names;
        let by_id = provider_names::native_by_id(model.clone());
        if by_id != *model {
            return Ok(by_id);
        }
        let Some(local) = provider_names::local_alias(&model.provider) else {
            return Ok(model.clone());
        };
        let listed_under = |provider: &str| {
            self.listed
                .lock()
                .unwrap()
                .contains(&ModelInFolder::new(directory, provider, &model.id))
        };
        if !listed_under(&model.provider) && !listed_under(local) {
            self.learn_models(directory, &[&model.provider, local])
                .await?;
        }
        let provider =
            provider_names::native_provider(&model.provider, &model.id, Some(&listed_under), None);
        Ok(OpenModel {
            provider: provider.to_owned(),
            id: model.id.clone(),
        })
    }

    /// Learn from a folder's catalog only after its plugins have settled. The private
    /// launch file describes the server we reached, including when a failed sign-in plugin
    /// update left the earlier configuration in place. The read waits until one of
    /// `providers` has models in the catalog, unless the server was started with none of
    /// them: then none can ever appear, and nothing is learned.
    async fn learn_models(
        &self,
        directory: &str,
        providers: &[&str],
    ) -> Result<(), crate::runner::host::ModelsUnknown> {
        use crate::runner::host::ModelsUnknown;

        let client = self.client().await.map_err(|error| {
            if machine_config::is_refusal(&error) {
                ModelsUnknown::LaunchRefused(error)
            } else {
                tracing::warn!(target: "opencode2", %directory, ?providers, %error,
                    "the server's model list couldn't be read");
                ModelsUnknown::Unavailable
            }
        })?;
        let read = async {
            let settings = self.catalog_settings()?;
            if !can_offer_one_of(&settings, providers) {
                return Ok(Vec::new());
            }
            let plugins = settings["plugin"]
                .as_array()
                .ok_or("no launch plugin list")?;
            let mut models = read_models(
                &client,
                directory,
                plugins,
                providers,
                thalamus_harness_opencode::v2::MODEL_READ_BUDGET,
            )
            .await?;
            // A saved plan can name a model the published list leaves out.
            catalog_compat::check_rows(&mut models, &client, directory, &settings).await;
            Ok::<_, String>(models)
        };
        let models = read.await.map_err(|error| {
            tracing::warn!(target: "opencode2", %directory, ?providers, %error,
                "the server's model list couldn't be read");
            ModelsUnknown::Unavailable
        })?;
        let mut limits = self.limits.lock().unwrap();
        let mut inputs = self.inputs.lock().unwrap();
        let mut listed = self.listed.lock().unwrap();
        for info in models {
            let Some(provider) = info["providerID"].as_str() else {
                continue;
            };
            let ids = [info["id"].as_str(), info["modelID"].as_str()];
            for id in ids.into_iter().flatten() {
                let wanted = ModelInFolder::new(directory, provider, id);
                listed.insert(wanted.clone());
                if let (Some(context), Some(output)) = (
                    info["limit"]["context"].as_u64(),
                    info["limit"]["output"].as_u64(),
                ) {
                    limits.insert(wanted.clone(), (context, output));
                }
                if let Some(input) = info["capabilities"]["input"].as_array() {
                    let input = input
                        .iter()
                        .filter_map(|kind| kind.as_str().map(str::to_owned))
                        .collect();
                    inputs.insert(wanted, input);
                }
            }
        }
        Ok(())
    }

    fn catalog_settings(&self) -> Result<Value, String> {
        let bytes = std::fs::read(self.state_dir.join("opencode.json"))
            .map_err(|error| error.to_string())?;
        serde_json::from_slice(&bytes).map_err(|error| error.to_string())
    }

    /// Wait for this server's plugins in a module-owned directory. The launcher disables
    /// project config, so the catalog doesn't depend on the session's working directory.
    pub(crate) async fn settle_served_models<'a>(
        &'a self,
        client: &Client,
    ) -> Result<(&'a str, Value), String> {
        let settings = self.catalog_settings()?;
        let plugins = settings["plugin"]
            .as_array()
            .ok_or("no launch plugin list")?;
        let directory = self
            .state_dir
            .to_str()
            .ok_or("server directory is not UTF-8")?;
        let settle = async {
            while !plugins_settled(client, directory, plugins).await? {
                tokio::time::sleep(MODEL_POLL).await;
            }
            Ok::<_, thalamus_harness_opencode::http::ClientError>(())
        };
        tokio::time::timeout(thalamus_harness_opencode::v2::MODEL_READ_BUDGET, settle)
            .await
            .map_err(|_| "the server's plugins didn't settle within the model read budget")?
            .map_err(|error| error.to_string())?;
        Ok((directory, settings))
    }

    /// The attached session `key`'s folder, when it is attached as `session`.
    fn directory(&self, key: &str, session: &SessionId) -> Option<String> {
        self.attached
            .lock()
            .unwrap()
            .get(key)
            .filter(|attached| attached.session == *session)
            .map(|attached| attached.directory.clone())
    }

    /// `native`'s finished messages, oldest first: the whole session.
    pub(crate) async fn finished_messages(&self, native: &str) -> Result<Vec<Value>, ReadError> {
        Ok(self
            .finished_messages_after(native, None)
            .await?
            .unwrap_or_default()
            .into_iter()
            .map(Row::unwrap_or_clone)
            .collect())
    }

    /// `native`'s finished messages after message `after`, oldest first (all of them when
    /// `after` is `None`); `None` when `after` isn't in the session any more.
    ///
    /// The first read pages the server newest first back to `after`, never through the
    /// session's older history, and keeps what it read. From then on the driver keeps it
    /// current from the messages each of its passes reads ([`Self::passed`]), so a read
    /// whose `after` is kept asks the server nothing. The server is read again only when
    /// nothing is kept (after a module restart, or when the memory budget dropped it),
    /// when the driver's event stream connected again since it was read and the session's
    /// missed changes couldn't be read ([`Self::events_connected`]), when the read reaches
    /// before what is kept (using an older-page cursor when possible), and on a
    /// host whose driver isn't running, where nothing keeps it current.
    pub(crate) async fn finished_messages_after(
        &self,
        native: &str,
        after: Option<&str>,
    ) -> Result<Option<Vec<Row>>, ReadError> {
        let reading = self.transcripts.lock().await.reading(native);
        let _reading = reading.lock().await;
        let (kept, epoch) = {
            let mut transcripts = self.transcripts.lock().await;
            (transcripts.take(native), transcripts.epoch)
        };
        let fed = self
            .driver
            .get()
            .and_then(std::sync::Weak::upgrade)
            .is_some_and(|driver| !driver.gap_pending(native));
        let mut budget =
            fetch_budget::Budget::new(fetch_budget::WINDOW_BYTES, fetch_budget::WINDOW_ROWS);
        if let Some(mut held) = kept.filter(|held| fed && held.epoch == epoch) {
            let start = match after {
                None => held.whole.then_some(0),
                Some(after) => held
                    .rows
                    .iter()
                    .position(|row| row["id"].as_str() == Some(after)),
            };
            if let Some(start) = start {
                let rows = crate::runner::store::harness_content::rows_after(&held.rows, after);
                // What's before `after` is never read again for this window.
                held.drop_front(start);
                self.transcripts.lock().await.keep(native, held);
                return Ok(rows);
            }
            let older = match after {
                Some(after) => {
                    Box::pin(self.read_before_kept(native, after, &held, &mut budget)).await?
                }
                None => None,
            };
            if let Some((rows, _requests, _read)) = older {
                #[cfg(test)]
                Self::note_window_reads(native, _requests, _read);
                self.transcripts.lock().await.keep(native, held);
                return Ok(Some(rows));
            }
        }
        // Boxed: a read can run on a caller's stack (a driver pass's undo, a step), and the
        // paged read's future is large in a debug build.
        let (held, _requests) = Box::pin(self.read_from_server(native, after, budget)).await?;
        #[cfg(test)]
        Self::note_window_reads(
            native,
            _requests,
            held.as_ref().map_or(0, |held| held.rows.len()),
        );
        let Some(mut held) = held else {
            return Ok(None);
        };
        held.epoch = epoch;
        let rows = crate::runner::store::harness_content::rows_after(&held.rows, after);
        self.transcripts.lock().await.keep(native, held);
        Ok(rows)
    }

    #[cfg(test)]
    fn note_window_reads(native: &str, requests: usize, rows: usize) {
        let mut reads = WINDOW_READS.lock().unwrap();
        let counts = reads.entry(native.to_owned()).or_default();
        counts.0 += requests;
        counts.1 += rows;
    }

    /// `native`'s finished messages from `after` on, read from the server: newest first
    /// back to `after`, or the whole session, oldest first, when `after` is `None` or is
    /// no longer in the session. `None` when the server holds no message `after` at all:
    /// a read whose anchor isn't on its first page asks for the anchor by id, so a read
    /// after a message an undo removed stops there, rather than paging through the whole
    /// session to find it isn't in it. Also answers how many requests the read took.
    async fn read_from_server(
        &self,
        native: &str,
        after: Option<&str>,
        mut budget: fetch_budget::Budget,
    ) -> Result<(Option<Held>, usize), ReadError> {
        #[cfg(test)]
        crate::runner::store::harness_content::check_history_read(native)
            .map_err(|_| ReadError::TransportUnavailable)?;
        let client = self
            .client()
            .await
            .map_err(|_| ReadError::TransportUnavailable)?;
        let launched = self.launched_at_ms(&client).await;
        let mut fresh = Vec::new();
        let mut cursor: Option<String> = None;
        let mut found = None;
        let mut requests = 0;
        let mut older_pages = Vec::new();
        let mut seen = HashSet::new();
        loop {
            let limit = budget.limit(TRANSCRIPT_PAGE);
            if limit == 0 || budget.bytes_left() == 0 {
                return Err(self.window_budget_exhausted(native, &budget).await);
            }
            let order = if after.is_some() { "desc" } else { "asc" };
            let (rows, cursors, bytes) = match client
                .messages_bounded(native, order, cursor.as_deref(), limit, budget.bytes_left())
                .await
            {
                Ok(page) => page,
                Err(thalamus_harness_opencode::http::ClientError::TooLarge) => {
                    return Err(self.window_budget_exhausted(native, &budget).await);
                }
                Err(_) => return Err(ReadError::TransportUnavailable),
            };
            if !budget.charge(bytes, rows.len()) {
                return Err(self.window_budget_exhausted(native, &budget).await);
            }
            requests += 1;
            for row in rows {
                if after.is_some() && row["id"].as_str() == after {
                    found = Some(row);
                    break;
                }
                fresh.push(row);
            }
            if found.is_some() {
                break;
            }
            let Some(next) = fetch_budget::continuation(&cursors, &mut seen)
                .map_err(|_| ReadError::TransportUnavailable)?
            else {
                break;
            };
            if after.is_some()
                && !fresh.is_empty()
                && older_pages
                    .last()
                    .is_none_or(|(seen, _)| *seen < fresh.len())
            {
                older_pages.push((fresh.len(), next.clone()));
            }
            if let (Some(after), 1) = (after, requests) {
                requests += 1;
                match client
                    .message_presence(native, after, budget.bytes_left())
                    .await
                {
                    Ok(None) => return Ok((None, requests)),
                    Ok(Some(bytes)) if budget.charge(bytes, 1) => {}
                    Ok(Some(_)) | Err(thalamus_harness_opencode::http::ClientError::TooLarge) => {
                        return Err(self.window_budget_exhausted(native, &budget).await);
                    }
                    Err(_) => return Err(ReadError::TransportUnavailable),
                }
            }
            cursor = Some(next);
        }
        let listed = fresh.len() + usize::from(found.is_some());
        let mut held = match (after, found) {
            (None, _) => Held::new(finished(fresh, launched), true, launched),
            (Some(_), Some(row)) => {
                fresh.reverse();
                let mut rows = vec![row];
                rows.extend(finished(fresh, launched));
                Held::new(rows, false, launched)
            }
            // The anchor is missing from the session's list though the check by id found
            // it: it was removed after that check, or the list leaves it out. What was read
            // is the whole session.
            (Some(_), None) => {
                fresh.reverse();
                Held::new(finished(fresh, launched), true, launched)
            }
        };
        held.older_pages = older_pages
            .into_iter()
            .rev()
            .map(|(seen, cursor)| (listed - seen, cursor))
            .filter(|(at, _)| *at < held.rows.len())
            .collect();
        Ok((Some(held), requests))
    }

    async fn window_budget_exhausted(
        &self,
        native: &str,
        budget: &fetch_budget::Budget,
    ) -> ReadError {
        if self
            .transcripts
            .lock()
            .await
            .budget_warned
            .insert(native.to_owned())
        {
            tracing::warn!(target: "opencode2", session = native, bytes = budget.bytes, rows = budget.rows,
                "OpenCode transcript read reached its budget; no partial window returned");
        }
        ReadError::TransportUnavailable
    }

    /// `native`'s finished messages after `after` as the server lists them now, read
    /// without the kept transcript and keeping nothing: what tests compare the kept
    /// transcript's answers with.
    #[cfg(test)]
    pub(crate) async fn server_messages_after(
        &self,
        native: &str,
        after: Option<&str>,
    ) -> Result<Option<Vec<Row>>, ReadError> {
        let budget =
            fetch_budget::Budget::new(fetch_budget::WINDOW_BYTES, fetch_budget::WINDOW_ROWS);
        let (held, _) = self.read_from_server(native, after, budget).await?;
        Ok(held
            .and_then(|held| crate::runner::store::harness_content::rows_after(&held.rows, after)))
    }

    /// Drop `native`'s kept transcript, as the memory budget does when it runs out.
    #[cfg(test)]
    pub(crate) async fn evict_transcript(&self, native: &str) {
        self.transcripts.lock().await.take(native);
    }

    /// The driver's pass over `native` read `fresh`: every message the server lists after
    /// `survivor`, the newest message the runner stores, oldest first (`None` when the
    /// pass met no stored message). `undone` when the pass found that an undo removed the
    /// runner's newest messages from the server. `rewritten` are the messages OpenCode
    /// rewrote since the pass before, as the server serves them now (`None` when they
    /// couldn't be read).
    /// The kept transcript takes them ([`Held::rewrite`], [`Held::passed`]), and stays
    /// what reading the server would answer. One that can't take them (it doesn't hold
    /// `survivor`, a rewritten message is gone or unfinished, the server lists its
    /// messages in another order than when they were kept, or it was read before the
    /// event stream last connected) is dropped instead, and read from the server when
    /// next needed.
    pub(crate) async fn passed(
        &self,
        native: &str,
        survivor: Option<&str>,
        fresh: &[Value],
        rewritten: Option<&[(String, Option<Value>)]>,
        undone: bool,
    ) {
        #[cfg(test)]
        let fresh = &{
            let missed = missed_rows::MISSED_ROWS.lock().unwrap();
            fresh
                .iter()
                .filter(|row| {
                    let mid = row["id"].as_str().unwrap_or_default();
                    !missed.contains(&(native.to_owned(), mid.to_owned()))
                })
                .cloned()
                .collect::<Vec<_>>()
        }[..];
        let reading = self.transcripts.lock().await.reading(native);
        let _reading = reading.lock().await;
        let mut transcripts = self.transcripts.lock().await;
        let Some(mut held) = transcripts.take(native) else {
            return;
        };
        let current = held.epoch == transcripts.epoch
            && rewritten.is_some_and(|rewritten| {
                rewritten
                    .iter()
                    .all(|(mid, row)| held.rewrite(mid, row.as_ref()))
            })
            && survivor.is_some_and(|survivor| held.passed(survivor, fresh, undone));
        if current {
            transcripts.keep(native, held);
        }
    }

    /// An identified event was lost and its log couldn't account for it. Wait for
    /// this session's in-flight read before evicting, so that read cannot put stale
    /// text back. Other sessions and the global connection epoch are unchanged.
    pub(crate) async fn events_missed(&self, native: &str) {
        let reading = self.transcripts.lock().await.reading(native);
        let _reading = reading.lock().await;
        self.transcripts.lock().await.take(native);
    }

    /// The driver's event stream connected, at the start or again after it dropped. The
    /// server's changes while it was down may include ones no pass reads (a stored
    /// message rewritten), so a kept transcript stays only for the sessions in `followed`,
    /// whose missed changes the driver read from their log and has their next pass apply
    /// ([`driver::Driver`]'s `connected`). Every other kept transcript is dropped, and
    /// its session's next read reads its window from the server again. A transcript read
    /// or kept while this runs belongs to the connection before, and so is dropped too
    /// unless its session is in `followed`.
    pub(crate) async fn events_connected(&self, followed: &[String]) {
        let mut transcripts = self.transcripts.lock().await;
        let before = transcripts.epoch;
        transcripts.epoch += 1;
        let natives: Vec<String> = transcripts.held.keys().cloned().collect();
        for native in natives {
            let keep = followed.contains(&native) && transcripts.held[&native].0.epoch == before;
            if keep {
                if let Some((held, _)) = transcripts.held.get_mut(&native) {
                    held.epoch = before + 1;
                }
            } else {
                transcripts.take(&native);
            }
        }
    }

    /// End the attachment `key` holds, and forget the session it held (`session` when it
    /// held none).
    async fn detach(&self, key: &str, session: &SessionId) {
        let attached = self.attached.lock().unwrap().remove(key);
        let native = attached.map_or_else(|| session.0.clone(), |attached| attached.session.0);
        self.forget(&native).await;
    }

    /// Drop what the host and its driver keep in memory for `native`, which is no longer
    /// attached here: its transcript, its pass schedule and its live queue.
    async fn forget(&self, native: &str) {
        {
            let mut transcripts = self.transcripts.lock().await;
            transcripts.take(native);
            transcripts.reading.remove(native);
        }
        self.ended_turns.lock().unwrap().remove(native);
        self.asked_markers.lock().unwrap().remove(native);
        if let Some(driver) = self.driver.get().and_then(std::sync::Weak::upgrade) {
            driver.forget(native);
        }
    }

    /// Whether the host keeps an ended turn of `native` ([`Self::ended_turns`]).
    pub(crate) fn keeps_ended_turns(&self, native: &str) -> bool {
        self.ended_turns.lock().unwrap().contains_key(native)
    }

    /// Record that the runner asked OpenCode for a compaction marker of `native` under
    /// message id `id` ([`Self::asked_markers`]).
    pub(crate) fn marker_asked(&self, native: &str, id: &str) {
        let mut asked = self.asked_markers.lock().unwrap();
        let ids = asked.entry(native.to_owned()).or_default();
        if ids.iter().any(|known| known == id) {
            return;
        }
        ids.push(id.to_owned());
        let over = ids.len().saturating_sub(ASKED_MARKERS_KEPT);
        ids.drain(..over);
    }

    /// Whether message `id` of `native` is a compaction marker the runner asked for
    /// ([`Self::asked_markers`]).
    pub(crate) fn is_asked_marker(&self, native: &str, id: &str) -> bool {
        self.asked_markers
            .lock()
            .unwrap()
            .get(native)
            .is_some_and(|ids| ids.iter().any(|known| known == id))
    }

    /// Take how turns of `native` ended, as a driver pass read them: for each turn, the
    /// ids that may name it ([`EndedTurn::prompts`]) and, when its last word is a failed
    /// or interrupted `idle` row, how that row says it ended. Such a turn is kept in place
    /// of what was kept for any of its ids; a turn that ended otherwise, or went on after
    /// such a row, drops it.
    pub(crate) fn turns_ended(
        &self,
        native: &str,
        ends: Vec<(Vec<String>, Option<driver::IdleEnding>)>,
    ) {
        let mut kept = self.ended_turns.lock().unwrap();
        let mut turns = kept.remove(native).unwrap_or_default();
        for (prompts, ended) in ends {
            turns.retain(|turn| !turn.prompts.iter().any(|id| prompts.contains(id)));
            if let Some(ended) = ended {
                turns.push(EndedTurn { prompts, ended });
            }
        }
        let over = turns.len().saturating_sub(ENDED_TURNS_KEPT);
        turns.drain(..over);
        if !turns.is_empty() {
            kept.insert(native.to_owned(), turns);
        }
    }

    pub fn ledger(&self) -> SharedLedger {
        self.ledger.clone()
    }

    /// Bring session `native`'s finished messages into the runner now: a caller that
    /// counts on the stored transcript (a run's completed steps) asks first. Nothing to do
    /// before the driver starts. Answers whether the pass handed the runner anything (new
    /// or changed messages, or an undo), so a caller that asks twice in a row can tell the
    /// second has nothing to bring.
    pub(crate) async fn bring_in(&self, native: &str) -> Result<bool, crate::Error> {
        let Some(driver) = self.driver.get().and_then(std::sync::Weak::upgrade) else {
            return Ok(false);
        };
        // The pass runs as a task of its own, on a fresh stack: a pass is deep (it also
        // stores what it read, and keeps the kept transcript current), and its callers
        // are deep already (a runner operation, a plugin's step), so on the caller's own
        // stack a debug build can overflow it. A caller that stops waiting leaves the pass
        // to finish, as the driver's own passes do.
        let native = native.to_owned();
        tokio::spawn(async move { driver.bring_in(&native).await })
            .await
            .map_err(|error| -> crate::Error {
                format!("the pass didn't finish: {error}").into()
            })?
    }

    /// The generation this instance attaches to holders at: its store lease's epoch, which
    /// every start raises above the one before.
    pub fn set_generation(&self, generation: u64) {
        self.module
            .generation
            .store(generation, std::sync::atomic::Ordering::SeqCst);
    }

    /// What this build serves and the digests it gives the server, which a held server's
    /// record must pass before this instance attaches to its holder.
    pub fn set_compat(&self, compat: impl Into<Arc<crate::holder_launch::compat::Compat>>) {
        *self.module.compat.lock().unwrap_or_else(|p| p.into_inner()) = compat.into();
    }

    pub fn set_secrets(&self, secrets: crate::module_secrets::Secrets) {
        *self.module.secrets.lock().unwrap() = Some(secrets);
    }

    fn secrets(&self) -> Result<crate::module_secrets::Secrets, Value> {
        self.module
            .secrets
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| refusal("host_unavailable", "the module's vault is not connected"))
    }

    fn compat(&self) -> Arc<crate::holder_launch::compat::Compat> {
        self.module
            .compat
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Where an Unknown or silent server is named.
    pub fn set_health(&self, health: Arc<crate::health::Health>) {
        health.loader_reports(&self.loader);
        let _ = self.module.health.set(health);
    }

    /// What health names wrong with the server now, for a test.
    #[cfg(test)]
    pub(crate) fn health_reason(&self) -> Option<String> {
        self.module.health.get()?.host_error(HARNESS)
    }

    /// Name the server on health as degraded for `reason`, or clear it.
    fn health_for(&self, reason: Option<String>) {
        self.module.health_for(
            self.role,
            reason.map(|reason| match self.role {
                ServerRole::Heads => reason,
                ServerRole::Workers => format!("{}: {reason}", self.role.holder_id()),
            }),
        );
    }

    /// How long an attach waits for the holder, and how often an Unknown server's holder is
    /// asked again.
    fn waits(&self) -> (std::time::Duration, std::time::Duration) {
        *self.waits.lock().unwrap()
    }

    /// Shorten [`Self::waits`], for a test.
    #[cfg(test)]
    pub(crate) fn set_waits(&self, hello: std::time::Duration, reask: std::time::Duration) {
        *self.waits.lock().unwrap() = (hello, reask);
    }

    /// Let the server go for the next module instance, as a stop that keeps the hosts
    /// does: this instance detaches from the holder and starts nothing more, and the holder
    /// keeps the server running for the next instance to adopt. Neither the watcher nor an
    /// operation still in flight starts another server or stops this one.
    pub(crate) async fn release(&self) {
        self.release_server().await;
        if let Some(workers) = &self.workers {
            workers.server.release_server().await;
        }
    }

    async fn release_server(&self) {
        let mut server = self.server.lock().await;
        self.shut_down
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.wanted
            .store(false, std::sync::atomic::Ordering::SeqCst);
        server.take();
        *self.program.lock().unwrap() = None;
        self.publish_catalog(None);
        *self.adoption.lock().unwrap() = Adoption::NotClassified;
        let trials = self.cancel_auth_plugin_trials();
        drop(server);
        auth_plugins::join_trials(trials).await;
    }

    /// Why the server's state is unknown, while it is.
    pub(crate) fn unknown(&self) -> Option<String> {
        match &*self.adoption.lock().unwrap() {
            Adoption::Unknown(why) => Some(why.clone()),
            _ => None,
        }
    }

    /// The server's events, for the driver; `None` once taken.
    pub(crate) fn take_events(&self) -> Option<thalamus_holder::events::Receiver<held::HeldEvent>> {
        self.events.1.lock().unwrap().take()
    }

    /// How the plugin's requests are answered: by the plugin endpoint, while it serves.
    fn plugin_answerer(&self) -> held::PluginAnswerer {
        let host = self.this.get().cloned().unwrap_or_default();
        Arc::new(move |path: String, headers, value: Value| {
            let host = host.clone();
            Box::pin(async move {
                let endpoint = host.upgrade().and_then(|host| {
                    #[cfg(test)]
                    if host
                        .stopped_serving
                        .load(std::sync::atomic::Ordering::SeqCst)
                    {
                        return None;
                    }
                    host.plugin.get()?.upgrade()
                });
                match endpoint {
                    Some(endpoint) => {
                        let (status, answer) = endpoint
                            .exchange_headers(endpoint.token(), &path, &headers, value)
                            .await;
                        (status.as_u16(), answer)
                    }
                    None => (503, json!({"error": "recovering"})),
                }
            })
        })
    }

    /// Have every server this host starts reach the vault as `vault` says: through the
    /// relay, or with the hosted marker alone when the relay didn't start.
    pub fn set_vault_relay(&self, vault: crate::vault_relay::HostVault) {
        let _ = self.module.vault_relay.set(vault);
    }

    /// The variables the server's plugins get ([`crate::vault_relay::host_environment`]).
    pub(crate) fn host_env(&self) -> BTreeMap<String, String> {
        crate::vault_relay::host_environment(&self.config.hosts.env, self.module.vault_relay.get())
    }

    /// The vault accessor plugin the server and its logins load before the auth plugins,
    /// while the vault relay is switched on: [`VAULT_ACCESSOR_PLUGIN`] in the plugin
    /// version folder, even when a loader loads that version, since the accessor imports
    /// the version's own vault client and the loader folder holds only the loader. Off,
    /// there is none, and both load the plugins they always have.
    fn vault_accessor(&self) -> Option<PathBuf> {
        #[cfg(test)]
        if self
            .without_vault_accessor
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return None;
        }
        self.module
            .vault_relay
            .get()
            .map(|_| self.config.plugin.join(VAULT_ACCESSOR_PLUGIN))
    }

    /// Start every later server without the vault accessor plugin, even while the relay is
    /// on, as a server started before there was one.
    #[cfg(test)]
    pub(crate) fn leave_out_vault_accessor(&self) {
        self.without_vault_accessor
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// The configuration of a server started now, and what keeps its program from being
    /// deleted. Its error is the reply to a launch.
    async fn launch_config(&self) -> Result<installed::Found, Value> {
        let Some(source) = &self.installed else {
            return Ok(installed::Found {
                config: self.config.clone(),
                pin: None,
            });
        };
        source.launch(&self.config).await
    }

    /// What the launcher starts a server with: its folders and the host side of `config`,
    /// from [`Self::launch_config`].
    fn host_config(&self, config: &Config) -> launcher::HostConfig {
        launcher::HostConfig {
            executable: config.executable.clone(),
            state_dir: self.state_dir.clone(),
            inventory_dir: self.inventory_dir.clone(),
            plugins: config.hosts.plugins.clone(),
            vault_accessor: self.vault_accessor(),
            env: self.host_env(),
            auth: self.config.hosts.auth.clone(),
            logins: config.hosts.logins.clone(),
        }
    }

    /// The version the configured executable reports, probed exactly as a launch probes
    /// it before spawning the server.
    pub(crate) async fn executable_version(&self) -> Result<String, String> {
        // Held until the probe ended: the installed version may not be deleted under it.
        let found = self
            .launch_config()
            .await
            .map_err(|refused| refused.to_string())?;
        launcher::executable_version(&self.host_config(&found.config))
            .await
            .map_err(|error| error.to_string())
    }

    /// The version of the server that runs, or else of the executable the next one starts
    /// from. `None` when neither says. Doesn't wait for a server that is starting.
    async fn serving_version(&self) -> Option<String> {
        if let Ok(server) = self.server.try_lock() {
            if let Some(version) = server.as_ref().and_then(|s| s.held.version.clone()) {
                return Some(version);
            }
        }
        let executable = self.launch_config().await.ok()?.config.executable;
        let probed = self.probed.lock().unwrap().clone();
        if let Some((_, version)) = probed.filter(|(of, _)| *of == executable) {
            return Some(version);
        }
        let version = self.executable_version().await.ok()?;
        *self.probed.lock().unwrap() = Some((executable, version.clone()));
        Some(version)
    }

    /// Whether a model request's step of `native` needs [`Self::bring_in`] before it
    /// reads the session, given `newest`, the newest message the request renders:
    /// `false` only when that message is already stored and no rewrite of a stored
    /// message waits for a pass, so a pass would bring nothing the step reads. `true`
    /// whenever that can't be told (no driver runs, the session isn't hosted, the store
    /// can't answer).
    pub(crate) fn bring_in_needed(&self, native: &str, newest: &str) -> bool {
        self.driver
            .get()
            .and_then(std::sync::Weak::upgrade)
            .is_none_or(|driver| driver.bring_in_needed(native, newest))
    }

    /// Hand the running driver the event OpenCode publishes when it rewrites stored
    /// message `mid` of session `native` in place, as if it came from the event stream.
    #[cfg(test)]
    pub(crate) fn test_rewrote(&self, native: &str, mid: &str) {
        let driver = self
            .driver
            .get()
            .and_then(std::sync::Weak::upgrade)
            .expect("a driver runs");
        driver.event(
            native,
            &serde_json::json!({"type": "session.message.content.updated",
                "data": {"sessionID": native, "messageID": mid}}),
        );
    }

    /// The running server's client: the server attached now, else one an earlier instance
    /// left under its holder, adopted, else a new one started through a new holder. An
    /// operation never replaces a server that runs, however slow it answers: it holds every
    /// hosted session's turn in flight. A server whose holder is recorded and doesn't answer
    /// is Unknown, and no second server starts while its holder, keeper or server isn't
    /// proven gone.
    pub(crate) async fn client(&self) -> Result<idle::CallClient, Value> {
        let activity = self.activity();
        let call = idle::call_on(&self.server_key());
        self.client_for(ReachMode::Call)
            .await?
            .map(|client| idle::CallClient::new(client, activity, call))
            .ok_or_else(|| refusal("host_unavailable", "the OpenCode 2 server is stopped"))
    }

    /// [`Self::client`] for the watcher, which alone asks an Unknown server's holder again,
    /// on its own timer.
    async fn reclassify(&self) -> Result<Option<Arc<Client>>, Value> {
        self.client_for(ReachMode::Watch).await
    }

    async fn client_for(&self, mode: ReachMode) -> Result<Option<Arc<Client>>, Value> {
        loop {
            match self.reach(mode).await? {
                Reached::Client(client) => return Ok(Some(client)),
                Reached::Dormant => return Ok(None),
                Reached::Again => {}
                Reached::AwaitGone { then, claim } => {
                    // A holder that has told this instance of its server's end exits by
                    // itself, and a new server starts only once it is proven gone. That
                    // takes it a moment, so the wait is here, outside the server's lock and
                    // under the claim, which keeps every other caller from asking the
                    // exiting holder again. The operation that found the ended server then
                    // goes on to a new one, and is refused only when the holder outlives
                    // the wait.
                    let gone = self.gone_within(self.stop_within()).await;
                    drop(claim);
                    if let (Some(refusal), Err(unproven)) = (then, gone) {
                        tracing::warn!(target: "opencode2", %unproven,
                            "the ended OpenCode 2 server's holder hasn't exited; no new server starts yet");
                        return Err(refusal);
                    }
                }
                Reached::EndRuns {
                    holder,
                    reason,
                    client,
                    claim,
                } => {
                    // Outside the server's lock: ending a run takes its session's lock, and
                    // an operation holding a session's lock may be waiting for the server.
                    // A failure drops the claim with the runs not recorded ended and their
                    // ending still on disk, so the next caller claims the ending again.
                    self.end_runs(&reason, &client).await?;
                    self.finish_ending(holder, &client).await?;
                    drop(claim);
                    return Ok(Some(client));
                }
                Reached::Wait(mut done) => {
                    #[cfg(test)]
                    self.seams
                        .waits
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    // Outside the server's lock, like the ending it waits for. It closes
                    // however that ending turns out; the next reach tells which.
                    let _ = done.changed().await;
                }
            }
        }
    }

    /// [`Self::client`] under the server's lock: the server, or the runs to end first.
    /// While the server is Unknown, an operation is refused at once with `host_unknown`:
    /// asking its holder again can take ten seconds or more, and an operation may hold
    /// its session's lock while it waits, so only the watcher asks again (`reclassify`).
    async fn reach(&self, mode: ReachMode) -> Result<Reached, Value> {
        if matches!(mode, ReachMode::Call) {
            if let Some(why) = self.unknown() {
                return Err(refusal(crate::runner::host::HOST_UNKNOWN, why));
            }
        }
        let mut server = self.server.lock().await;
        if self.shut_down.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(refusal(
                "host_unavailable",
                "the module has stopped its OpenCode 2 server and starts no other",
            ));
        }
        if let Some(refused) = self.module.installed.stopping() {
            return Err(refused);
        }
        if matches!(mode, ReachMode::Call) {
            self.wanted.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        let may_launch = !matches!(mode, ReachMode::Adopt)
            && self.wanted.load(std::sync::atomic::Ordering::SeqCst);
        if let Some(current) = server.as_ref() {
            match current.held.ended() {
                None => {
                    let client = current.held.client.clone();
                    let reached = self.hand_out(client)?;
                    if matches!(reached, Reached::Client(_)) && !current.ready {
                        // Removing the ending can succeed even when its directory sync
                        // fails. On retry, publish the now-unblocked server as usual.
                        self.publish_ready(server.as_mut().expect("the server is attached"));
                        drop(server);
                        self.wake_after_ending();
                    }
                    return Ok(reached);
                }
                Some(end) => {
                    let record = current.held.record.clone();
                    let holder = record.holder.identity.pid;
                    self.stop_server(&mut server);
                    match end {
                        held::End::Exit(notice) => {
                            tracing::warn!(target: "opencode2", holder, reason = notice.reason.as_str(),
                                "the held OpenCode 2 server ended; a new one starts once its holder has exited");
                            self.record_ending(
                                &record.holder.identity,
                                crate::held_exit::reason_of(Some(notice.reason)),
                            )?;
                            return Ok(self.claim_or_wait(&record.holder.identity, |claim| {
                                Reached::AwaitGone { then: None, claim }
                            }));
                        }
                        held::End::Lost(why) => {
                            tracing::warn!(target: "opencode2", holder, %why,
                                "the OpenCode 2 server's holder attachment ended; the server is adopted again or left Unknown");
                            if let Some(ended) = self.holder_lost(&record).await? {
                                return Ok(ended);
                            }
                        }
                    }
                }
            }
        }
        match self.acquire(&mut server, may_launch).await? {
            Reached::Client(client) => self.hand_out(client),
            other => Ok(other),
        }
    }

    /// Stop naming the server in `server`, if any, and drop its attachment: its holder
    /// detaches this instance and keeps the server.
    fn stop_server(&self, server: &mut Option<Server>) {
        server.take();
        *self.program.lock().unwrap() = None;
        self.publish_catalog(None);
        *self.adoption.lock().unwrap() = Adoption::NotClassified;
        publish_endpoint(&self.server_key(), None);
    }

    /// How the watcher keeps the server up.
    fn watch(&self) -> Watch {
        *self.watch.lock().unwrap()
    }

    /// Watch the server as `watch` says, for a test that can't wait out the defaults.
    #[cfg(test)]
    pub(crate) fn set_watch(&self, watch: Watch) {
        *self.watch.lock().unwrap() = watch;
    }

    /// What the watcher finds of the server now.
    async fn seen(&self) -> Seen {
        let server = self.server.lock().await;
        if self.shut_down.load(std::sync::atomic::Ordering::SeqCst) {
            return Seen::Unwanted;
        }
        if !self.wanted.load(std::sync::atomic::Ordering::SeqCst) {
            // A workers holder that didn't answer at startup can still be adopted,
            // but retrying that adoption doesn't request a new process.
            return if self.unknown().is_some() {
                Seen::Gone
            } else {
                Seen::Unwanted
            };
        }
        match server.as_ref() {
            Some(current) if current.held.ended().is_none() && !current.ready => Seen::Ending,
            Some(current) if current.held.ended().is_none() => {
                Seen::Running(current.held.client.clone())
            }
            _ => Seen::Gone,
        }
    }

    /// The server's holder record path.
    fn record_path(&self) -> PathBuf {
        thalamus_holder::record::record_path(&self.holders_dir, self.role.holder_id())
    }

    fn holder_record(&self) -> std::io::Result<Option<thalamus_holder::record::HolderRecord>> {
        let record = thalamus_holder::record::read_record(&self.record_path())?;
        if record
            .as_ref()
            .is_some_and(|record| record.host_id != self.role.holder_id())
        {
            return Err(std::io::Error::other("the record names a different holder"));
        }
        Ok(record)
    }

    /// Mark the server Unknown: new calls to it are refused and no replacement starts.
    fn mark_unknown(&self, why: String) -> Value {
        tracing::warn!(target: "opencode2", %why, "the OpenCode 2 server's state is unknown; no second server starts");
        self.health_for(Some(format!("OpenCode 2 server unknown: {why}")));
        *self.adoption.lock().unwrap() = Adoption::Unknown(why.clone());
        refusal(crate::runner::host::HOST_UNKNOWN, why)
    }

    fn mark_known(&self) {
        let was_unknown = matches!(
            std::mem::replace(&mut *self.adoption.lock().unwrap(), Adoption::Attached),
            Adoption::Unknown(_)
        );
        if was_unknown {
            self.health_for(None);
        }
    }

    /// No server runs. Only for one that never was or whose end is proven.
    fn mark_dormant(&self) {
        *self.adoption.lock().unwrap() = Adoption::Dormant;
        self.health_for(None);
    }

    /// Reach a server into `server`, which holds none, by what its holder record says
    /// ([`thalamus_holder::classify`]): adopt a Live server once it serves; record that the
    /// runs of a Gone one end by its recorded reason, or of one whose holder reports its end
    /// by that `exit` ([`ending`]), and start a new server once its holder is gone, through
    /// which those runs then end ([`Self::hand_out`]); leave an Unknown one unreached, named
    /// on health, with no second server and no signal.
    async fn acquire(
        &self,
        server: &mut Option<Server>,
        may_launch: bool,
    ) -> Result<Reached, Value> {
        use crate::held_exit::reason_of;
        use crate::runner::held_ends::HOLDER_LOST;
        use thalamus_holder::classify::{classify_found, Classification};
        use thalamus_holder::record::{absence, Absence};
        // While a caller ends an ended server's runs and waits for its holder to exit,
        // nobody asks that holder again: on its way out it may not answer, which would
        // read as Unknown.
        if let Some(wait) = self.ending_open() {
            return Ok(wait);
        }
        let generation = self
            .module
            .generation
            .load(std::sync::atomic::Ordering::SeqCst);
        let record = self.holder_record().map_err(|error| {
            self.mark_unknown(format!("its holder record can't be read: {error}"))
        })?;
        if !may_launch
            && record
                .as_ref()
                .is_none_or(|found| absence(found) == Absence::Gone)
        {
            self.mark_dormant();
            return Ok(Reached::Dormant);
        }
        // A server whose plugin isn't this build's is stopped through its holder and
        // launched fresh with this build's plugin. Only it: no other host is touched.
        let found = if let Some(found) = record {
            if let (thalamus_holder::record::Absence::NotProven(_), Some(why)) = (
                absence(&found),
                crate::holder_launch::compat::to_replace(&self.compat(), &found),
            ) {
                return self.replace(found, why, generation).await;
            }
            classify_found(
                &self.secrets()?,
                found,
                generation,
                self.waits().0,
                self.events.0.clone(),
                Some(self.plugin_answerer()),
                self.compat().as_ref(),
            )
            .await
        } else {
            // An unconfigured vault must still refuse even a first start.
            self.secrets()?;
            Classification::Absent
        };
        let attached = match found {
            Classification::Unknown(why) => return Err(self.mark_unknown(why)),
            Classification::Ended(attached, notice) => {
                // It ended while no instance was attached; its holder exits now. Its end
                // is recorded, and a new server starts once the holder and its keeper (the
                // process the holder started to be the server's parent) are proven gone,
                // which the caller waits for (`client_for`). The runs end once that server
                // is reached (`hand_out`).
                let holder = attached.record.holder.identity.clone();
                drop(attached);
                self.mark_known();
                self.record_ending(&holder, reason_of(Some(notice.reason)))?;
                let then = refusal(
                    "host_unavailable",
                    format!(
                        "the OpenCode 2 server ended ({}) while no module was attached, and its holder hasn't exited yet; a new one starts once it has",
                        notice.reason.as_str()
                    ),
                );
                return Ok(self.claim_or_wait(&holder, |claim| Reached::AwaitGone {
                    then: Some(then),
                    claim,
                }));
            }
            Classification::Gone(found) => {
                // Its runs end through the next server, before that server is handed out
                // (`hand_out`): their ending is recorded first, since the next server's
                // holder replaces this record, the evidence of their end. `runs_ended_for`
                // names this holder once the one caller that claimed the ending has ended
                // them; a later start here records nothing again.
                let holder = &found.holder.identity;
                let lost = self.lost_holder.lock().unwrap().as_ref() == Some(holder);
                let reason = if found.exit_reason.is_none() && lost {
                    HOLDER_LOST
                } else {
                    reason_of(found.exit_reason)
                };
                if !self.clean_stopped_record(&found) {
                    self.record_ending(holder, reason)?;
                }
                if !may_launch {
                    self.mark_dormant();
                    return Ok(Reached::Dormant);
                }
                if let Some(wait) = self.ending_open() {
                    return Ok(wait);
                }
                self.mark_known();
                return self.launch(server, generation).await.map(Reached::Client);
            }
            Classification::Absent => {
                if let Some(wait) = self.ending_open() {
                    return Ok(wait);
                }
                self.mark_known();
                return self.launch(server, generation).await.map(Reached::Client);
            }
            Classification::Live(attached) => attached,
        };
        let holder = attached.record.holder.identity.pid;
        let mut attached = held::Held::from_attached(attached)
            .map_err(|why| self.mark_unknown(format!("its holder {holder}: {why}")))?;
        // Adopted only once it serves. A holder that answers may hold a server that never
        // announced its listener (its keeper stopped between recording it and starting
        // it) or doesn't answer: it stays Unknown, and no second server starts. The
        // attachment closes with this answer.
        let wait = self.waits().0;
        let probe = tokio::time::timeout(wait, attached.client.get_bytes("/api/info")).await;
        let body = match probe {
            Ok(Ok(body)) => body,
            failure => {
                let why = match failure {
                    Ok(Err(error)) => error.to_string(),
                    _ => format!("no answer within {wait:?}"),
                };
                return Err(
                    self.mark_unknown(format!("the server its holder keeps isn't serving: {why}"))
                );
            }
        };
        if let Ok(info) = serde_json::from_slice::<Value>(&body) {
            if let Some(version) = info["version"].as_str() {
                attached.note_version(version);
            }
        }
        tracing::info!(target: "opencode2", holder,
            "adopted the OpenCode 2 server an earlier module instance left under its holder");
        self.begin_drain(&attached.record);
        let client = self.attached(server, attached);
        if self.role == ServerRole::Heads {
            self.update_auth_plugins(&server.as_ref().expect("the server is attached").held.record);
        }
        Ok(Reached::Client(client))
    }

    /// Wait, for at most `within`, until the server's holder record reads Gone or there is
    /// none: only then may a fresh server start. `Err` says why that isn't proven. A record
    /// that can't be read proves nothing about the server it names, so the wait goes on. No
    /// record is gone: a holder never removes its record, and a launch with no record is
    /// what a start with none does anyway.
    async fn gone_within(&self, within: std::time::Duration) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            let unproven = match self.holder_record() {
                Ok(Some(record))
                    if thalamus_holder::record::absence(&record)
                        == thalamus_holder::record::Absence::Gone =>
                {
                    if let Ok(secrets) = self.secrets() {
                        secrets.revoke_relay(&record.host_id);
                    }
                    return Ok(());
                }
                Ok(None) => return Ok(()),
                Ok(Some(_)) => "isn't proven gone".to_owned(),
                Err(error) => format!("can't be proven gone: its record can't be read ({error})"),
            };
            if tokio::time::Instant::now() >= deadline {
                return Err(unproven);
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// Keep `held` as the attached server. While the runs of an ended server are still to
    /// end ([`ending`]), it is named to content reads and wakes the runner only once they
    /// have ([`Self::announce`]): until each prompt the ended server left waiting has been
    /// withdrawn, nothing may reach the sessions on it.
    fn attached(&self, server: &mut Option<Server>, held: held::Held) -> Arc<Client> {
        let client = held.client.clone();
        let ending = !matches!(ending::read(&self.ending_path()), Ok(None));
        if !ending {
            publish_endpoint(&self.server_key(), Some(Reach::Held(held.endpoint.clone())));
        }
        // Inputs earlier instances sent whose outcome the holder couldn't confirm: until
        // each is resolved, the holder refuses its session's next inputs.
        let handed = held.attachment().handed_ops.clone();
        *self.program.lock().unwrap() = Some(held.record.clone());
        *server = Some(Server {
            held,
            ready: !ending,
        });
        self.wanted.store(true, std::sync::atomic::Ordering::SeqCst);
        self.reset_idle();
        self.publish_catalog(Some(client.clone()));
        self.note_handed(&handed);
        // The sign-ins of the server's last launch, which its holder kept; a launch that
        // follows sets its own. Health reads them without waiting on the server's lock.
        *self
            .login_outcomes
            .lock()
            .unwrap_or_else(|p| p.into_inner()) =
            launcher::recorded_login_outcomes(&self.state_dir).into();
        *self.adoption.lock().unwrap() = Adoption::Attached;
        // This attachment has answered a readiness probe. A complaint about the
        // previous attachment's unanswered probes no longer describes this server.
        *self.machine_config_block.lock().unwrap() = None;
        self.health_for(None);
        if let Some(runner) = self
            .runner
            .get()
            .and_then(std::sync::Weak::upgrade)
            .filter(|_| !ending)
        {
            runner.host_ready();
        }
        if let Some(driver) = self
            .driver
            .get()
            .and_then(std::sync::Weak::upgrade)
            .filter(|_| !ending)
        {
            driver.server_ready();
        }
        client
    }

    /// Read the model list again before the next answer: another server, or another
    /// sign-in plugin on this one, can offer other models or limits.
    fn forget_models(&self) {
        self.limits.lock().unwrap().clear();
        self.inputs.lock().unwrap().clear();
        self.listed.lock().unwrap().clear();
    }

    fn publish_catalog(&self, client: Option<Arc<Client>>) {
        self.forget_models();
        if self.role == ServerRole::Heads {
            self.catalog_client.send_replace(client);
        }
    }

    /// Start a new server into `server`, which holds none, through a new holder, and
    /// attach to it at `generation` once it is ready.
    async fn launch(
        &self,
        server: &mut Option<Server>,
        generation: u64,
    ) -> Result<Arc<Client>, Value> {
        self.launch_until_stopped(server, generation, None).await
    }

    async fn launch_until_stopped(
        &self,
        server: &mut Option<Server>,
        generation: u64,
        mut stop: Option<&mut auth_plugins::Stop>,
    ) -> Result<Arc<Client>, Value> {
        self.check_machine_config()?;
        self.loader.reset();
        let started = std::time::Instant::now();
        #[cfg(test)]
        if let Some(seam) = self.seams.launch.get() {
            return seam();
        }
        let unavailable = |error: &dyn std::fmt::Display| {
            tracing::warn!(target: "opencode2", %error, "the OpenCode 2 server did not start");
            refusal("host_unavailable", error)
        };
        let installed::Found { config: base, pin } =
            self.launch_config().await.inspect_err(|refused| {
                if NoProgram::is_launch_reply(refused) {
                    // Retrying changes nothing: an install does, and it starts the server.
                    self.wanted
                        .store(false, std::sync::atomic::Ordering::SeqCst);
                }
            })?;
        // A failure of the server itself (its version, its configuration, a missing
        // executable) answers its own code, as [`start_failure`] names it.
        let failed = |error: launcher::HostError| {
            tracing::warn!(target: "opencode2", %error, "the OpenCode 2 server did not start");
            refusal(start_failure(&error, &base.executable), error)
        };
        let mut providers = base.server_providers();
        if !providers.is_object() {
            providers = json!({});
        }
        // The launcher creates the server's folder itself on a first start, and resumes
        // the database inside it after that.
        let resume = self.state_dir.exists();
        let mut host = self.host_config(&base);
        let untrusted = |why: crate::catalog_trust::TrustRefusal| {
            tracing::warn!(target: "opencode2", %why, "the OpenCode 2 server was not started");
            refusal(why.reason(), why)
        };
        let compat = self.compat();
        if self.installed.is_some() {
            compat.first_facts(FIRST_FACTS_WAIT).await;
        }
        let catalog = compat.launch_catalog().await.map_err(untrusted)?;
        let mut config = base.clone();
        if let Some(paths) = &catalog.paths {
            paths.apply(&mut config.hosts.env);
            paths.apply(&mut host.env);
        }
        catalog.apply_trust(&mut host.env);
        let vault = self.module.vault_relay.get();
        let families = vault
            .and_then(crate::vault_relay::HostVault::relay)
            .map(|relay| (relay, auth_plugins::relay_plugins(&base)));
        // The standalone logins run before the holder exists. Their token stops working
        // when preparation ends, and is never passed on to the held server.
        let login_grant = if !host.logins.is_empty() {
            families.as_ref().map(|(relay, plugins)| {
                let (launch, grant) = relay.temporary(plugins.clone());
                launch.install(&mut host.env);
                grant
            })
        } else {
            None
        };
        let bridge = launcher::BridgeLaunch {
            system: None,
            plugin: base.loaded_plugin().to_path_buf(),
            // The holder sets the plugin's link: its own listener and token.
            url: String::new(),
            token: String::new(),
            providers,
            disabled_builtins: BUILTINS
                .iter()
                .map(|name| format!("opencode.tool.{name}"))
                .collect(),
            own_compaction: true,
        };
        self.stopping_for_drain();
        let prepared = if let Some(stop) = stop.as_deref() {
            launcher::prepare_held_until_stopped(
                host,
                bridge,
                resume,
                self.database_backup(&base),
                Some(stop.clone()),
            )
            .await
        } else {
            launcher::prepare_held(host, bridge, resume, self.database_backup(&base)).await
        };
        if let Some(grant) = login_grant {
            grant.revoke();
        }
        if stop
            .as_ref()
            .is_some_and(|stop| stop.has_changed().is_err())
        {
            return Err(auth_plugins::stopped());
        }
        let mut prepared = prepared.map_err(|error| match error {
            launcher::HostError::DatabaseBackup(error) => self.mark_unknown(error.to_string()),
            other => failed(other),
        })?;
        if vault.is_some() {
            prepared.env.remove(crate::vault_relay::ADDRESS_ENV);
            prepared.env.remove(crate::vault_relay::TOKEN_ENV);
        }
        // What a later build compares before it keeps this server across a restart.
        let mut digests = launch_digests(&config, self.module.vault_relay.get().is_some())
            .map_err(|error| unavailable(&format!("the server's digests: {error}")))?;
        if self.installed.is_some() {
            digests.plugin = installed::plugin_digest();
        }
        let spec = thalamus_holder::LaunchSpec {
            host_id: self.role.holder_id().into(),
            kind: HARNESS.into(),
            program: prepared.executable.clone(),
            args: prepared.arguments.clone(),
            env: prepared.env.clone(),
            env_clear: true,
            cwd: Some(prepared.cwd.clone()),
            launch_digest: digests.launch,
            digest_algorithm: Some(digests.algorithm),
            plugin: thalamus_holder::record::PluginEntry {
                path: Some(prepared.plugin_dir.clone()),
                digest: digests.plugin,
                protocols_in_use: [plugin_protocol()].into_iter().collect(),
            },
            pi: None,
            plugin_link: Some(thalamus_holder::plugin::PluginLink {
                url_variable: launcher::BRIDGE_URL_VARIABLE.into(),
                token_variable: String::new(),
                token_fd_variable: Some(launcher::BRIDGE_TOKEN_FD_VARIABLE.into()),
                withhold_token: false,
            }),
            control: Some(thalamus_holder::host_calls::ControlSpec {
                username: launcher::SERVER_USERNAME.into(),
                password_variable: launcher::PASSWORD_VARIABLE.into(),
                events_path: Some(launcher::EVENTS_PATH.into()),
            }),
            inventory: Some(thalamus_holder::process::InventorySpec {
                path: prepared.inventory_path.clone(),
                record: prepared.inventory_record.clone(),
            }),
            rpc: false,
            term_grace: Some(TERM_GRACE),
            stderr: None,
        };
        #[cfg(test)]
        if let Some(capture) = self.seams.launch_spec.get() {
            *capture.lock().unwrap() = Some(spec);
            return Err(refusal(
                "test_launch_captured",
                "the holder was not started",
            ));
        }
        let image = crate::holder_launch::image().map_err(|error| unavailable(&error))?;
        let pin = pin.map(Arc::new);
        if let Some((source, pin)) = self.installed.as_ref().zip(pin.as_ref()) {
            source
                .programs
                .opencode
                .hold(&self.data_root, self.role.holder_id(), pin.clone())
                .map_err(|error| unavailable(&format!("the installed version's note: {error}")))?;
        }
        // Preparation may spend time running sign-ins. Check again before starting the holder.
        self.check_machine_config()?;
        compat
            .trust
            .check(&catalog.held())
            .await
            .map_err(untrusted)?;
        // Once started, let the holder handshake publish its record, so even an
        // interrupted trial can stop the holder by its authenticated identity.
        if stop
            .as_ref()
            .is_some_and(|stop| stop.has_changed().is_err())
        {
            return Err(auth_plugins::stopped());
        }
        let launched = self
            .secrets()?
            .launch_with_relay(
                &self.data_root,
                &image,
                &spec,
                vault.zip(families.map(|(_, plugins)| plugins)),
                catalog.paths,
            )
            .await;
        let launched = match launched {
            Ok(launched) => launched,
            Err(thalamus_holder::LaunchError::Held(roles)) => {
                return Err(self.mark_unknown(format!(
                    "an earlier holder's {} isn't proven gone",
                    roles.join(", ")
                )))
            }
            Err(error) => return Err(unavailable(&error)),
        };
        // The holder is this process's child: reap it whenever it exits.
        let mut child = launched.child;
        let _ = std::thread::Builder::new()
            .name("opencode2-holder-reaper".into())
            .spawn(move || {
                let _status = child.wait();
                // A holder that never got as far as its record has nothing else to show that
                // its server may still run the installed version.
                drop(pin);
                #[cfg(test)]
                if let Ok(status) = _status {
                    HOLDER_EXITS.lock().unwrap().push((child.id(), status));
                }
            });
        let deadline = tokio::time::Instant::now() + launcher::STARTUP_BUDGET;
        let attaching = async {
            // The holder records its server before letting it run.
            let record = loop {
                match self.holder_record() {
                    Ok(Some(record)) if record.host.is_some() => break record,
                    Ok(Some(record)) if record.stopped => {
                        return Err(unavailable(
                            &"the server's holder ended before the server ran",
                        ))
                    }
                    _ => {}
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(unavailable(
                        &"the server's holder never recorded the server",
                    ));
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            };
            let attached = held::Held::attach(
                &self.secrets()?,
                &record,
                generation,
                self.waits().0,
                self.events.0.clone(),
                Some(self.plugin_answerer()),
                self.compat().as_ref(),
            )
            .await
            .map_err(|error| unavailable(&error))?;
            Ok((record, attached))
        };
        let (record, mut attached) = auth_plugins::unless_stopped(stop.as_deref_mut(), attaching)
            .await
            .ok_or_else(auth_plugins::stopped)??;
        let launched_pid = record.host.as_ref().map_or(0, |host| host.identity.pid);
        let client = attached.client.clone();
        let readiness = launcher::held_ready(
            |path| {
                let client = client.clone();
                async move {
                    client
                        .get_bytes(path)
                        .await
                        .map_err(|error| launcher::HostError::Health(error.to_string()))
                }
            },
            launched_pid,
            &prepared.version,
            &prepared.plugin_dir,
            prepared.accessor_dir.as_deref(),
            deadline,
        );
        let ready = auth_plugins::unless_stopped(stop, readiness)
            .await
            .ok_or_else(auth_plugins::stopped)?;
        if let Err(error) = ready {
            // Never admitted: its holder stops it, and the next start finds its record.
            let _ = attached.stop("readiness_failed").await;
            return Err(failed(error));
        }
        attached.note_version(&prepared.version);
        if let Err(error) = self.record_config_launch_facts(&record, &config) {
            tracing::warn!(target: "opencode2", %error, "could not record the OpenCode 2 launch facts");
        }
        let client = self.attached(server, attached);
        if matches!(ending::read(&self.ending_path()), Ok(None)) {
            self.finish_drain();
        }
        *self
            .login_outcomes
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = prepared.login_outcomes.into();
        tracing::info!(target: "opencode2", server = self.role.holder_id(),
            elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
            "started a new OpenCode 2 server");
        Ok(client)
    }

    /// Record that the server stored delivery `id` as message `message`: its receipt
    /// lands, as the runner's reconciliation expects. A delivery whose post got no answer
    /// is settled this way too, from the message the server holds.
    pub(crate) fn land(&self, id: &str, message: &str) -> Result<(), crate::Error> {
        land(&self.ledger, id, message)
    }

    /// Reach the server now, adopting it from its holder or starting it, answering why
    /// when it can't.
    pub async fn start_server(&self) -> Result<(), Value> {
        self.client().await.map(|_| ())
    }

    /// Stop the server and start a new one, which runs the logins again. Dropping the
    /// attachment would leave the server to its holder, so it is stopped through the
    /// holder as a shutdown stops it.
    #[cfg(test)]
    pub(crate) async fn restart_server(&self) -> Result<(), Value> {
        let mut server = self.server.lock().await;
        self.publish_catalog(None);
        if let Some(current) = server.take() {
            self.stop_held(current).await;
        }
        publish_endpoint(&self.server_key(), None);
        let generation = self
            .module
            .generation
            .load(std::sync::atomic::Ordering::SeqCst);
        self.launch(&mut server, generation).await.map(|_| ())
    }

    pub(crate) async fn copy_scenario(
        &self,
        native: &str,
    ) -> Result<(String, u64, u64), (&'static str, String)> {
        let unavailable = |error: String| ("unavailable", error);
        let client = self
            .client()
            .await
            .map_err(|error| unavailable(error.to_string()))?;
        if client
            .session(native)
            .await
            .map_err(|error| unavailable(error.to_string()))?
            .is_none()
        {
            return Err((
                "scenario_session_missing",
                format!("no shared-server session {native}"),
            ));
        }
        if client
            .active(native)
            .await
            .map_err(|error| unavailable(error.to_string()))?
        {
            return Err((
                "scenario_session_busy",
                "the source session must be idle".into(),
            ));
        }
        let copied = client
            .fork(native)
            .await
            .map_err(|error| unavailable(error.to_string()))?;
        let id = copied["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| unavailable("OpenCode's fork returned no session id".into()))?
            .to_owned();
        let database = stored_media::database(&self.server_key());
        let session = id.clone();
        let stats = tokio::task::spawn_blocking(move || {
            crate::scenario_copy::copied_rows(&database, &session)
        })
        .await
        .map_err(|error| error.to_string())
        .and_then(|stats| stats);
        match stats {
            Ok((messages, through)) => Ok((id, messages, through)),
            Err(error) => {
                // A copy without a billing boundary must not remain available for adoption.
                let removed = client.remove(&id).await;
                Err(unavailable(format!(
                    "cannot read copy {id}: {error}; cleanup: {removed:?}"
                )))
            }
        }
    }

    fn session(&self, key: &str) -> Option<SessionId> {
        self.attached
            .lock()
            .unwrap()
            .get(key)
            .map(|attached| attached.session.clone())
    }

    /// The host key and runner reference of the session OpenCode 2 names `native`, when
    /// the module hosts it.
    pub(crate) fn hosted(&self, native: &str) -> Option<(String, String)> {
        self.attached
            .lock()
            .unwrap()
            .by_native(native)
            .map(|(key, attached)| (key.clone(), attached.reference.clone()))
    }

    fn is_hosted(&self, native: &str) -> bool {
        self.attached.lock().unwrap().contains_native(native)
    }

    /// Every hosted session, as (host key, runner reference, native id).
    pub(crate) fn hosted_sessions(&self) -> Vec<(String, String, String)> {
        self.attached
            .lock()
            .unwrap()
            .iter()
            .map(|(key, attached)| {
                (
                    key.clone(),
                    attached.reference.clone(),
                    attached.session.0.clone(),
                )
            })
            .collect()
    }

    /// The native ids the holder's catch-up will wake. A binding added after the
    /// snapshot must schedule its own pass instead of waiting for another event.
    fn catch_up_sessions(&self) -> Vec<String> {
        let attached = self.attached.lock().unwrap();
        self.caught_up
            .store(true, std::sync::atomic::Ordering::Relaxed);
        attached
            .values()
            .map(|entry| entry.session.0.clone())
            .collect()
    }

    /// Add a binding, returning whether an existing session missed startup catch-up.
    fn attach_session(&self, key: &str, entry: Attached, created: bool) -> bool {
        let mut attached = self.attached.lock().unwrap();
        let already = attached
            .get(key)
            .is_some_and(|old| old.session == entry.session);
        attached.insert(key.to_owned(), entry);
        !created && !already && self.caught_up.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The running server's client, if the server is up, without starting it.
    pub(crate) async fn running_client(&self) -> Option<Arc<Client>> {
        self.server
            .lock()
            .await
            .as_ref()
            .filter(|server| server.ready && server.held.ended().is_none())
            .map(|server| server.held.client.clone())
    }

    /// The launch bound for this client's server, including one adopted from a holder.
    /// A replaced client has no bound: its rows must not be judged by a newer server's clock.
    pub(crate) async fn launched_at_ms(&self, client: &Arc<Client>) -> Option<u64> {
        let server = self.server.lock().await;
        let held = &server.as_ref()?.held;
        if !Arc::ptr_eq(client, &held.client) {
            return None;
        }
        held.record.host.as_ref()?.launched_at_ms
    }

    /// Whether to leave retry bookkeeping out of new seals for rows read from this client.
    /// A replaced client's rows must not inherit the new server's version policy.
    pub(crate) async fn retry_free_seals(&self, client: &Client) -> bool {
        self.server.lock().await.as_ref().is_some_and(|server| {
            std::ptr::eq(client, server.held.client.as_ref()) && server.held.retry_free_seals
        })
    }

    /// Fork answers on this server's sessions.
    pub(crate) fn forks(&self) -> &Arc<crate::runner::fork::Forks> {
        &self.forks
    }

    /// The server's client for a fork's work, starting the server if it isn't up.
    pub(crate) async fn fork_client(&self) -> Result<idle::CallClient, Value> {
        self.client().await
    }

    /// The model on head session `head`'s record on the server, as OpenCode names it
    /// (`{providerID, id, variant?}`): the model a fork's child session is created on.
    /// `None` when the server can't say. The head need not be attached: a module that
    /// has just started attaches a session only when it next sends to it, and an idle
    /// head can be forked before that.
    pub(crate) async fn session_model(&self, head: &str) -> Option<Value> {
        let info = self.client().await.ok()?.session(head).await.ok()??;
        info.get("model").filter(|model| model.is_object()).cloned()
    }

    /// Create fork session `child` as an empty root session in the head's folder
    /// `directory` and on `model` (`{providerID, id, variant?}`). A parented session on
    /// OpenCode 2.3.0 reports its answer to the head and wakes it, so the fork must have
    /// no parent. Every session runs under this server's one default agent.
    pub(crate) async fn create_fork_child(
        &self,
        directory: &str,
        child: &str,
        model: Value,
    ) -> Result<(), String> {
        let client = self.client().await.map_err(|error| error.to_string())?;
        client
            .create_child_session(child, directory, model)
            .await
            .map(drop)
            .map_err(|error| error.to_string())
    }

    /// Stop the server, for a stop that ends the hosts: its holder is sent a stop fenced at
    /// this instance's generation, the holder gives the server its SIGTERM grace before
    /// asking the keeper for its forced ladder, and the holder and keeper exit.
    /// Neither the watcher nor an operation still in flight
    /// starts another. A server whose state is Unknown is never signalled: the daemon's end
    /// of the module's containment ends it.
    pub async fn shutdown(&self) {
        self.shutdown_server().await;
        if let Some(workers) = &self.workers {
            workers.server.shutdown_server().await;
        }
    }

    async fn shutdown_server(&self) {
        let mut server = self.server.lock().await;
        *self.adoption.lock().unwrap() = Adoption::NotClassified;
        self.shut_down
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.wanted
            .store(false, std::sync::atomic::Ordering::SeqCst);
        self.publish_catalog(None);
        let trials = self.cancel_auth_plugin_trials();
        if let Some(current) = server.take() {
            self.stop_held(current).await;
        }
        publish_endpoint(&self.server_key(), None);
        if self.role == ServerRole::Workers {
            self.health_for(None);
        }
        drop(server);
        auth_plugins::join_trials(trials).await;
    }

    /// Stop `current`'s server through its holder and wait, at most [`STOP_WITHIN`], for
    /// the holder to report it gone.
    async fn stop_held(&self, current: Server) {
        if current.held.ended().is_none() {
            if let Err(error) = current.held.stop("shutdown").await {
                tracing::warn!(target: "opencode2", %error, "the OpenCode 2 server's holder refused its stop");
            }
            let _ = current.held.end(STOP_WITHIN).await;
        }
        // The holder exits once it delivered its notice, and its keeper with it. A record
        // that can't be read proves nothing, so the wait goes on for it as for one not yet
        // Gone; none at all is gone, since a holder never removes its record.
        let deadline = tokio::time::Instant::now() + self.stop_within();
        loop {
            match self.holder_record() {
                Ok(Some(record))
                    if thalamus_holder::record::absence(&record)
                        != thalamus_holder::record::Absence::Gone => {}
                Ok(_) => {
                    self.delete_holder_secret().await;
                    return;
                }
                Err(_) => {}
            }
            if tokio::time::Instant::now() >= deadline {
                tracing::warn!(target: "opencode2",
                    "the stopped OpenCode 2 server isn't proven gone within the stop's wait");
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// How long a stop waits for the server to be proven gone ([`STOP_WITHIN`]).
    async fn delete_holder_secret(&self) {
        if let Ok(secrets) = self.secrets() {
            if secrets.delete_holder(self.role.holder_id()).await.is_err() {
                tracing::warn!(target: "opencode2", "the stopped holder's secret could not be deleted from claustrum");
            }
        }
    }

    fn stop_within(&self) -> std::time::Duration {
        #[cfg(test)]
        if let Some(within) = self.seams.stop_within.get() {
            return *within;
        }
        STOP_WITHIN
    }
}

/// How long the first launch of an installed OpenCode waits for the model list. The module
/// normally has it long before anybody installs OpenCode.
const FIRST_FACTS_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// The server's opportunity to finish its SIGTERM cleanup before the forced ladder.
const TERM_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// Each observation wait after requesting a stop: the polite SIGTERM phase, the keeper's
/// forced ladder, the reap margin and the holder's exit. The notice wait is followed by a
/// separate absence wait with this same bound; it returns immediately if all are gone.
/// An already-ended detached holder gets the same bound to exit after adoption.
pub(crate) const STOP_WITHIN: std::time::Duration = TERM_GRACE
    .saturating_add(thalamus_host_supervisor::KEEPER_GRACE)
    .saturating_add(thalamus_host_supervisor::REAP_MARGIN)
    .saturating_add(thalamus_host_supervisor::NOTICE_MARGIN);

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct ModelInFolder {
    directory: String,
    provider: String,
    id: String,
}

impl ModelInFolder {
    fn new(directory: &str, provider: &str, id: &str) -> Self {
        Self {
            directory: directory.into(),
            provider: provider.into(),
            id: id.into(),
        }
    }
}

pub(crate) const MODEL_POLL: std::time::Duration = std::time::Duration::from_millis(200);

async fn plugins_settled(
    client: &Client,
    directory: &str,
    configured: &[Value],
) -> Result<bool, thalamus_harness_opencode::http::ClientError> {
    let listing = client.plugins(directory).await?;
    let plugins = listing["data"]
        .as_array()
        .ok_or(thalamus_harness_opencode::http::ClientError::InvalidResponse)?;
    // Configured entries are canonical file URIs. Match the inventory by source path:
    // a plugin that failed to load may not have declared its id.
    Ok(configured.iter().all(|uri| {
        plugins.iter().any(|plugin| {
            matches!(
                plugin["state"]["status"].as_str(),
                Some("active" | "failed")
            ) && plugin["source"]["path"].as_str().is_some_and(|path| {
                launcher::file_uri(std::path::Path::new(path)).is_ok_and(|path| *uri == path)
            })
        })
    }))
}

/// Whether a server started with the launch file `settings` can ever list models of one of
/// `providers`: OpenCode loads no provider outside `enabled_providers`, whichever plugin
/// registers it. A launch file without that list rules none out.
fn can_offer_one_of(settings: &Value, providers: &[&str]) -> bool {
    let Some(enabled) = settings["enabled_providers"].as_array() else {
        return true;
    };
    enabled
        .iter()
        .filter_map(Value::as_str)
        .any(|enabled| providers.contains(&enabled))
}

async fn read_models(
    client: &Client,
    directory: &str,
    configured: &[Value],
    providers: &[&str],
    budget: std::time::Duration,
) -> Result<Vec<Value>, String> {
    let poll = async {
        let mut first_error = None;
        loop {
            let read = async {
                if !plugins_settled(client, directory, configured).await? {
                    return Ok::<_, thalamus_harness_opencode::http::ClientError>(None);
                }
                let models = client.models(directory).await?;
                // A plugin can finish setup before it registers its provider. Absence
                // is definitive only once one of the providers has models in the catalog.
                Ok(models
                    .iter()
                    .any(|row| {
                        row["providerID"]
                            .as_str()
                            .is_some_and(|provider| providers.contains(&provider))
                    })
                    .then_some(models))
            };
            match read.await {
                Ok(Some(models)) => return Ok(models),
                Ok(None) => first_error = None,
                Err(error) => {
                    if let Some(first) = first_error.replace(error.to_string()) {
                        return Err(format!("{error} (first read: {first})"));
                    }
                    continue;
                }
            }
            tokio::time::sleep(MODEL_POLL).await;
        }
    };
    tokio::time::timeout(budget, poll).await.map_err(|_| {
        "the plugins or provider did not become ready within the model read budget".to_owned()
    })?
}

/// OpenCode 2's built-in tools, every one removed from the server: a session is offered
/// only the tools its plan names, which run in the module.
/// The ids are OpenCode's `opencode.tool.*` plugins. `artifact` and `automation` are
/// removed even though they only register tools under experimental flags.
/// Code Mode's `execute` tool is no plugin and can't be removed this way; the plugin's
/// tool gate refuses it like any other tool its plan doesn't name.
pub const BUILTINS: &[&str] = &[
    "artifact",
    "edit",
    "glob",
    "grep",
    "image-generate",
    "machine",
    "patch",
    "question",
    "read",
    "schedule",
    "automation",
    "session-interrupt",
    "session-search",
    "shell",
    "skill",
    "subagent",
    "todo",
    "video-generate",
    "webfetch",
    "websearch",
    "write",
];

/// A session id OpenCode 2 accepts (`ses` followed by anything), derived from the launch's
/// open id so a retried launch finds the session the first attempt created.
fn session_id(open_id: &uuid::Uuid) -> String {
    format!("ses_{}", open_id.simple())
}

// Crate split compatibility: use the runner's ID generator when OpenCode 2 is a crate.
pub(crate) use crate::runner::store::entry_codec::opencode2_protocol::message_id;

/// The agent every session on the shared server runs under: OpenCode 2's default
/// (`core/src/agent.ts` `defaultID`, 2.2.3). The plugin replaces its system text and tools
/// with the plan's on every request, so its own instructions never reach the model.
pub(crate) const DEFAULT_AGENT: &str = "build";

fn selectable_variant(variant: &str) -> bool {
    // Persistent reasoning adds host reminders and a deadline to the request.
    variant != "persistent"
}

fn model_ref(model: Option<&OpenModel>, variant: Option<&str>) -> Option<Value> {
    let model = model?;
    let mut reference = json!({"providerID": model.provider, "id": model.id});
    if let Some(variant) = variant.filter(|variant| selectable_variant(variant)) {
        reference["variant"] = json!(variant);
    }
    Some(reference)
}

/// Whether `stored`, the model a session's record holds, is `wanted`, a [`model_ref`].
/// OpenCode records a model chosen without a variant as variant `default`, and treats the
/// two alike when it switches models (`Session.switchModel` compares
/// `variant ?? "default"`, 2.2.3), so they compare alike here too: otherwise a delivery
/// naming no variant would always look like a model change.
fn same_model(stored: &Value, wanted: &Value) -> bool {
    fn variant(model: &Value) -> Option<&str> {
        model["variant"]
            .as_str()
            .filter(|variant| *variant != "default")
    }
    stored["providerID"] == wanted["providerID"]
        && stored["id"] == wanted["id"]
        && variant(stored) == variant(wanted)
}

/// Record in `ledger` that the server stored delivery `id` as message `message`: its
/// receipt lands, as the runner's reconciliation expects. A delivery whose post got no
/// answer is settled this way too, from the message the server holds.
pub(crate) fn land(ledger: &SharedLedger, id: &str, message: &str) -> Result<(), crate::Error> {
    let id = DeliveryId(id.into());
    let mut ledger = ledger.lock().unwrap();
    let receipt = ledger.record(&id)?.ok_or("delivery_unknown")?;
    match receipt.state {
        ReceiptState::Landed { .. } => Ok(()),
        ReceiptState::OutcomeUnknown => {
            ledger.transition(
                &id,
                ReceiptState::Landed {
                    via: LandedVia::Native,
                    evidence: LandedEvidence::HostHistory {
                        message_id: MessageId(message.into()),
                    },
                },
                crate::now(),
            )?;
            Ok(())
        }
        _ => {
            ledger.land_named(
                &id,
                HostDeliveryMetadata {
                    encoding: MESSAGE_ENCODING.into(),
                    message_id: MessageId(message.into()),
                    part_id: String::new(),
                },
                crate::now(),
            )?;
            Ok(())
        }
    }
}

impl Opencode2Host {
    pub(crate) const STARTS_SESSIONS: bool = true;
}

#[async_trait]
impl Host for Opencode2Host {
    async fn tool_position(
        &self,
        _reference: &str,
        native: &str,
        key: &str,
        call: &str,
    ) -> Option<crate::runner::host::ToolPosition> {
        let (mid, id) = key.split_once('/')?;
        if id != call {
            return None;
        }
        self.tool_position_for(native, mid, call).await
    }

    fn bind_standby(
        &self,
        runner: &crate::runner::Runner,
        reference: &str,
        session: StandbySession<'_>,
        check: StandbyCheck,
    ) -> Result<StandbyBind, crate::Error> {
        self.standby_binding(runner, reference, &session, check)
    }

    fn for_content(
        &self,
        content: Option<&ContentLocator>,
    ) -> Result<Option<&Arc<dyn Host>>, crate::Error> {
        let Some(ContentLocator::Opencode2 { server, .. }) = content else {
            return Ok(None);
        };
        Ok(self
            .alternate_server(server)?
            .map(|workers| &workers.adapter))
    }

    fn declares_tool_versions(&self) -> bool {
        true
    }
    /// The plugin installs the run's surface on its first model request.
    fn installs_discovered_tools(&self) -> bool {
        true
    }
    fn runner_holds_queued_sends(&self) -> bool {
        true
    }

    fn starts_sessions(&self) -> bool {
        Self::STARTS_SESSIONS
    }
    #[allow(private_interfaces)]
    fn fork_host(&self) -> Option<&dyn crate::runner::fork::ForkHost> {
        Some(self)
    }

    /// Structured output is served by the runner's lane on every send.
    fn structured_output_on_send(&self) -> bool {
        true
    }

    /// OpenCode 2 holds a steer in its inbox and adds it at the next step boundary, so a
    /// steer is posted like any delivery, marked `delivery: steer`.
    fn steer_handoff(&self) -> SteerHandoff {
        SteerHandoff::Delivered
    }

    /// A delivery lands when its row appears in the session's history, which OpenCode 2
    /// writes as the step that carries it begins.
    fn landing_proves_step(&self) -> bool {
        true
    }

    /// The plugin sets each request's tools and system text, so a plan change installs at
    /// the next run without restarting the shared server.
    /// The plugin enforces all three limits on each model request (`runner::run_params`).
    fn run_limit_support(&self) -> crate::runner::host::RunLimitSupport {
        crate::runner::host::RunLimitSupport {
            temperature: true,
            no_tools: true,
            max_output_tokens: true,
            max_steps: true,
        }
    }
    async fn sends_persistent_reasoning(&self) -> bool {
        self.serving_version().await.is_some_and(|version| {
            thalamus_harness_opencode::host::sends_persistent_reasoning(&version)
        })
    }
    fn reinstalls_in_place(&self) -> bool {
        true
    }

    /// The plugin renders every model request from the module's answer, tools and system
    /// text included, so a surface applied between two steps of a run reaches the next
    /// request. Mid-run apply only takes changes whose tools are already registered.
    fn mid_run_apply(&self, _launch: &crate::runner::host::Launch) -> bool {
        true
    }

    /// The plugin renders each model request from the view's render plan.
    /// OpenCode 2 wakes a session when a prompt is posted, and its interrupt takes every
    /// wake recorded before it as part of the turn it stops (`run-coordinator.ts`): a
    /// prompt posted first would wait in the session's inbox with nothing to start it.
    fn interrupts_before_delivery(&self) -> bool {
        true
    }

    fn held_identity(
        &self,
        _content: Option<&crate::runner::store::harness_content::ContentLocator>,
    ) -> Option<thalamus_harness::process_identity::ProcessIdentity> {
        let attached = self.server.try_lock().ok().and_then(|server| {
            server
                .as_ref()
                .and_then(|server| server.held.record.host.as_ref())
                .map(|host| host.identity.clone())
        });
        attached.or_else(|| {
            thalamus_holder::record::read_record(&self.record_path())
                .ok()
                .flatten()
                .and_then(|record| record.host.map(|host| host.identity))
        })
    }

    fn held_classification(&self, key: &str) -> crate::runner::host::HeldClassification {
        use crate::runner::host::HeldClassification;
        if self.worker_standby() && self.session(key).is_some() {
            // A parked server can take an interrupt on demand. It is not a lost
            // attachment whose interrupt must be fenced to an older generation.
            return HeldClassification::Attached;
        }
        match &*self.adoption.lock().unwrap() {
            Adoption::Attached => HeldClassification::Attached,
            Adoption::Unknown(_) => HeldClassification::Unknown,
            // A quiet chat has no binding here after a module restart. Nothing of it can be
            // running, and its next message starts the server.
            Adoption::Dormant if self.idle.is_some() => HeldClassification::Attached,
            Adoption::Dormant | Adoption::NotClassified => HeldClassification::NotClassified,
        }
    }

    fn program_refusal<'a>(
        &'a self,
        _key: Option<&'a str>,
    ) -> Option<crate::runner::program_refusal::ProgramCheck<'a>> {
        let source = self.installed.as_ref()?;
        // The program of a running server is on this computer, and both servers run the same.
        let runs = |host: &Self| host.program.lock().unwrap().is_some();
        if runs(self) || self.workers.as_ref().is_some_and(|w| runs(&w.server)) {
            return None;
        }
        Some(Box::pin(async move { source.available().await.err() }))
    }

    fn program_needed(&self) {
        if let Some(source) = &self.installed {
            if source.programs.own_opencode().need() {
                source.programs.store().announce();
            }
        }
    }

    fn setup_trouble(&self) -> Option<String> {
        self.installed
            .as_ref()?
            .programs
            .own_opencode()
            .setup_trouble()
    }

    fn program_waits(&self) -> bool {
        self.installed
            .as_ref()
            .is_some_and(|source| source.programs.own_opencode().waits())
            && self.none_runs()
    }

    fn reads_through_program(&self) -> bool {
        self.installed.is_some()
    }

    /// Every session runs on the shared server, which its holder keeps.
    fn holder_managed(
        &self,
        _content: Option<&crate::runner::store::harness_content::ContentLocator>,
    ) -> bool {
        true
    }

    fn may_be_held(
        &self,
        _content: Option<&crate::runner::store::harness_content::ContentLocator>,
    ) -> bool {
        true
    }

    /// The server's own list of the session's messages, newest first.
    async fn history_ids(
        &self,
        native: &str,
        _content: Option<&crate::runner::store::harness_content::ContentLocator>,
        cursor: Option<String>,
    ) -> Result<crate::runner::restored::HistoryPage, String> {
        #[cfg(test)]
        crate::runner::store::harness_content::check_history_read(native)?;
        let client = if self.idle.is_some() {
            self.content_client().await?
        } else {
            idle::CallClient::new(
                self.running_client()
                    .await
                    .ok_or("the server isn't running")?,
                None,
                idle::call_on(&self.server_key()),
            )
        };
        let (rows, cursors) = client
            .messages(native, "desc", cursor.as_deref(), HISTORY_PAGE)
            .await
            .map_err(|error| error.to_string())?;
        let ids = rows
            .iter()
            .map(|row| {
                row["id"]
                    .as_str()
                    .map(str::to_owned)
                    .ok_or("a message without an id")
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok((ids, cursors["next"].as_str().map(str::to_owned)))
    }

    fn renders_compaction(&self) -> bool {
        true
    }

    /// The driver learns of the server's changes from its event stream, which can trail
    /// an operation: an operation first reads the session's newest messages itself, so it
    /// never serves a message a person already undid.
    async fn catch_up(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        if self.session(key).as_ref() != Some(session) {
            return Ok(());
        }
        self.bring_in(&session.0).await.map(drop)
    }

    /// OpenCode stores a marker first as `running` and fills in its text and checkpoint
    /// when it completes; one that failed is asked for again later.
    fn written_markers(&self, rows: &[Row]) -> Vec<String> {
        rows.iter()
            .filter(|row| row["type"] == "compaction" && row["status"] == "completed")
            .filter_map(|row| row["id"].as_str().map(str::to_owned))
            .collect()
    }

    /// OpenCode keeps a failed marker (one a server stop interrupted, say) under its id and
    /// answers `409` to a second compaction asked for under that id.
    fn failed_markers(&self, rows: &[Row]) -> Vec<String> {
        rows.iter()
            .filter(|row| row["type"] == "compaction" && row["status"] == "failed")
            .filter_map(|row| row["id"].as_str().map(str::to_owned))
            .collect()
    }

    /// A finished marker whose checkpoint (the metadata the plugin's compaction hook
    /// writes, and a move script writes the same way) names this cut and checkpoint.
    fn standing_marker(&self, rows: &[Row], through: &str, checkpoint: u64) -> Option<String> {
        rows.iter()
            .filter(|row| row["type"] == "compaction" && row["status"] == "completed")
            .find(|row| {
                let stated = &row["metadata"]["cortexkit_checkpoint"];
                stated["through"] == through && stated["checkpoint"] == checkpoint
            })
            .and_then(|row| row["id"].as_str().map(str::to_owned))
    }

    /// The marker is OpenCode's own compaction message, written under this id.
    fn marker_id(&self) -> String {
        message_id()
    }

    async fn place_marker(&self, key: &str, session: &SessionId, id: &str) -> Result<(), String> {
        self.session(key)
            .filter(|attached| attached == session)
            .ok_or("the session isn't hosted here")?;
        let client = self.client().await.map_err(|error| error.to_string())?;
        // Recorded before asking: the server may take the ask even when its answer is
        // lost.
        self.marker_asked(&session.0, id);
        client
            .compact(&session.0, id)
            .await
            .map(drop)
            .map_err(|error| {
                self.input_failed(&session.0, id, &error);
                format!("{error:?}")
            })
    }

    async fn marker_failed(&self, key: &str, session: &SessionId, id: &str) -> bool {
        if self.session(key).as_ref() != Some(session) {
            return false;
        }
        let Ok(client) = self.client().await else {
            return false;
        };
        match client.message(&session.0, id).await {
            Ok(Some(row)) => !self.failed_markers(&[Arc::new(row)]).is_empty(),
            _ => false,
        }
    }

    async fn transcript(&self, key: &str, session: &SessionId) -> Result<Vec<Value>, ReadError> {
        self.session(key)
            .filter(|attached| attached == session)
            .ok_or(ReadError::SessionGone)?;
        self.finished_messages(&session.0).await
    }

    async fn transcript_after(
        &self,
        key: &str,
        session: &SessionId,
        after: Option<&str>,
    ) -> Result<Option<Vec<Row>>, ReadError> {
        self.session(key)
            .filter(|attached| attached == session)
            .ok_or(ReadError::SessionGone)?;
        self.finished_messages_after(&session.0, after).await
    }

    /// The kept copy follows the server's event stream, and a row the server wrote while
    /// no driver followed it (during a module start) never reaches it. Dropping it makes
    /// the next window read page the server again.
    async fn drop_held_window(&self, key: &str, session: &SessionId) {
        if self.session(key).as_ref() != Some(session) {
            return;
        }
        // Under the session's read lock, so a read that has the copy out doesn't keep it
        // back after it is dropped.
        let reading = self.transcripts.lock().await.reading(&session.0);
        let _reading = reading.lock().await;
        self.transcripts.lock().await.take(&session.0);
    }

    /// The window and output limit the server gives the model in the session's folder.
    /// What `model` takes beside text, from the input kinds the server lists for it:
    /// images (PNG, JPEG, WebP) and PDF documents. A model the server lists no input for
    /// is unknown, never refused.
    async fn model_input(
        &self,
        key: &str,
        session: &SessionId,
        model: &OpenModel,
    ) -> Result<cortexkit_role_llm_runner::read::HeadInput, crate::Error> {
        let input = match self.directory(key, session) {
            Some(directory) => self.input_in(model, &directory).await,
            None => None,
        };
        Ok(serde_json::from_value(head_input(input.as_deref()))?)
    }

    fn has_configured_model(&self) -> bool {
        self.configured_model().is_some()
    }

    fn configured_model(&self) -> Option<OpenModel> {
        self.config.providers["model"]
            .as_str()
            .and_then(|model| model.split_once('/'))
            .filter(|(provider, model)| !provider.trim().is_empty() && !model.trim().is_empty())
            .map(|(provider, model)| OpenModel {
                provider: provider.into(),
                id: model.into(),
            })
    }

    fn selects_variant(&self, _model: &OpenModel, variant: &str) -> bool {
        selectable_variant(variant)
    }

    /// A model the server lists for `directory` can be selected there: the server lists
    /// only models of providers its configuration enables. Its wire API follows the
    /// provider. Paid providers are distinct from subscription providers in the catalog.
    /// A list that couldn't be read says nothing about the model: the caller is told the
    /// models are unknown for now, never that this one can't be selected.
    async fn model_route(
        &self,
        model: &OpenModel,
        directory: &str,
    ) -> Result<Option<String>, crate::runner::host::ModelsUnknown> {
        use crate::runner::provider_names::{
            ANTHROPIC_PLATFORM, GOOGLE_API_KEY_WIRE, GOOGLE_PLATFORM, OPENAI_PLATFORM,
        };

        let native = self.native_model(model, directory).await?;
        if self.listed_limits(&native, directory).await?.is_none() {
            return Ok(None);
        }
        Ok(Some(
            match native.provider.as_str() {
                "anthropic" | ANTHROPIC_PLATFORM => "anthropic.messages",
                "openai" => "openai.chatgpt_responses",
                OPENAI_PLATFORM => "openai.responses",
                // antigravity-auth serves the `google` provider through Code Assist.
                "google" => "google.code_assist",
                // claustrum-auth serves Gemini API-key models through Google's own API.
                GOOGLE_PLATFORM => GOOGLE_API_KEY_WIRE,
                _ => "openai.chat_completions",
            }
            .to_owned(),
        ))
    }

    /// OpenCode 2's stored messages tell how a turn ended, except for a turn OpenCode
    /// failed or interrupted itself: that end may be only on the `idle` row ending the
    /// turn, which the runner never stores ([`Self::ended_turns`]).
    fn reports_turn_endings(&self) -> bool {
        true
    }

    /// OpenCode 2.3.0 retries a failed reply in the same turn (up to ten times a step),
    /// and writes a failed `idle` row only when it gives up (or an interrupted one when the
    /// turn is stopped meanwhile); 2.2.3 writes the failed row too.
    fn retries_failed_replies(&self) -> bool {
        true
    }

    /// A run whose newest prompt opened a turn OpenCode failed itself ended with that
    /// turn's error, as OpenCode 2 errors read everywhere ([`crate::runner::read::host_error`]),
    /// and one whose turn OpenCode interrupted ended interrupted.
    /// Answered from what the driver's passes kept, without asking the server, so the
    /// runner asks it under the session's lock. `None` for every other turn: its stored
    /// messages tell how it ended.
    fn turn_endings_local(&self) -> bool {
        true
    }

    fn local_turn_ending(
        &self,
        key: &str,
        session: &SessionId,
        _deliveries: &[DeliveryId],
        latest_user: Option<&str>,
    ) -> Option<crate::runner::host::TurnEnding> {
        self.session(key).filter(|attached| attached == session)?;
        let latest_user = latest_user?;
        let kept = self.ended_turns.lock().unwrap();
        let turn = kept
            .get(&session.0)?
            .iter()
            .rev()
            .find(|turn| turn.prompts.iter().any(|id| id == latest_user))?;
        Some(match &turn.ended {
            driver::IdleEnding::Failed(error) => crate::runner::host::TurnEnding::Failed(Box::new(
                crate::runner::read::host_error(&crate::runner::read::opencode2_error(error)),
            )),
            driver::IdleEnding::Interrupted => crate::runner::host::TurnEnding::Interrupted,
        })
    }

    /// The same answer as [`Host::local_turn_ending`], for a caller that asks this way.
    async fn turn_ending(
        &self,
        key: &str,
        session: &SessionId,
        deliveries: &[DeliveryId],
        latest_user: Option<&str>,
    ) -> Option<crate::runner::host::TurnEnding> {
        self.local_turn_ending(key, session, deliveries, latest_user)
    }

    /// OpenCode 2 parks a handed prompt in the session's inbox, under the message id the
    /// runner chose, and stores it only once a run takes it. A run that fails before
    /// taking it (its agent or model is one the server doesn't have, say) ends with a
    /// failed `idle` row carrying the error and leaves the prompt parked; nothing runs it
    /// until something else wakes the session, which would then run it late, out of turn.
    /// So a prompt still parked after a failed `idle` written since it was handed over is
    /// withdrawn from the inbox here and refused. Rows recording a model, agent or folder
    /// switch made since don't count as the session's last word.
    async fn refused_delivery(
        &self,
        key: &str,
        session: &SessionId,
        message: &str,
        since_ms: u64,
    ) -> Option<Value> {
        self.session(key).filter(|attached| attached == session)?;
        let client = self.client().await.ok()?;
        let inbox = client
            .request("GET", &format!("/api/session/{}/inbox", session.0), None)
            .await
            .ok()??;
        if !inbox.as_array()?.iter().any(|item| item["id"] == message) {
            return None;
        }
        let (rows, _) = client.messages(&session.0, "desc", None, 20).await.ok()?;
        let last = rows.iter().find(|row| {
            !matches!(
                row["type"].as_str(),
                Some("model-switched" | "agent-switched" | "location-switched")
            )
        })?;
        let refused = last["type"] == "idle"
            && last["outcome"] == "failed"
            && last["time"]["created"]
                .as_u64()
                .is_some_and(|created| created >= since_ms);
        if !refused {
            return None;
        }
        if ended_runs::withdraw_unstored(&client, &session.0, message)
            .await
            .ok()?
            != crate::runner::held_ends::PromptDisposition::Withdrawn
        {
            return None;
        }
        Some(crate::runner::read::opencode2_error(&last["error"]))
    }

    async fn withdraw_unstored(
        &self,
        key: &str,
        session: &SessionId,
        message: &str,
    ) -> Result<(), crate::Error> {
        self.session(key)
            .filter(|attached| attached == session)
            .ok_or("session_not_held")?;
        let client = self.client().await.map_err(|error| error.to_string())?;
        if ended_runs::withdraw_unstored(&client, &session.0, message).await?
            != crate::runner::held_ends::PromptDisposition::Withdrawn
        {
            return Err("prompt_withdrawal_unproven".into());
        }
        Ok(())
    }

    async fn holds_unstored(
        &self,
        key: &str,
        session: &SessionId,
        _delivery: &str,
        message: &str,
    ) -> Result<bool, crate::Error> {
        self.session(key)
            .filter(|attached| attached == session)
            .ok_or("session_not_held")?;
        let client = self.client().await.map_err(|error| error.to_string())?;
        ended_runs::waits_parked(&client, &session.0, message).await
    }

    /// The model on the session's record, which a person's pick in an attached terminal
    /// changes as the runner's own switches do. OpenCode records a model chosen without a
    /// variant as variant `default`, and compares models treating the two alike, so
    /// `default` reads as no variant here.
    async fn current_model(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Option<thalamus_harness::ledger::RunModel> {
        self.session(key).filter(|attached| attached == session)?;
        let info = self.client().await.ok()?.session(&session.0).await.ok()??;
        let model = &info["model"];
        Some(thalamus_harness::ledger::RunModel {
            // The runner compares this with the fleet model it asked for.
            provider: crate::runner::provider_names::fleet_provider(model["providerID"].as_str()?)
                .to_owned(),
            model: model["id"].as_str()?.to_owned(),
            variant: model["variant"]
                .as_str()
                .filter(|variant| *variant != "default")
                .map(str::to_owned),
        })
    }

    async fn model_limits(
        &self,
        key: &str,
        session: &SessionId,
        model: &OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        let Some(directory) = self
            .attached
            .lock()
            .unwrap()
            .get(key)
            .filter(|attached| attached.session == *session)
            .map(|attached| attached.directory.clone())
        else {
            return Ok(None);
        };
        Ok(self
            .limits_in(model, &directory)
            .await
            .map(|(context, output)| (context, Some(output))))
    }

    fn check_new_session_project_root<'a>(
        &'a self,
        project_root: &str,
        native_id: Option<&NativeSessionId>,
        open_id: &uuid::Uuid,
        server: Option<&str>,
        stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Option<ProjectRootCheck<'a>> {
        let missing = canonicalize_project_root(project_root).err()?;
        let server = self.launch_server(server, native_id, stamp);
        let native = Self::launch_native_id(native_id, open_id);
        Some(Box::pin(async move {
            let server = server?;
            let _activity = server.activity();
            let existing = server
                .client()
                .await?
                .session(&native.0)
                .await
                .map_err(|error| refusal("host_unavailable", error))?;
            if existing.is_none() {
                return Err(missing);
            }
            Ok(())
        }))
    }

    async fn launch(
        &self,
        key: &str,
        launch: &Launch,
        stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value> {
        let server =
            self.launch_server(launch.server.as_deref(), launch.native_id.as_ref(), stamp)?;
        let _activity = server.activity();
        if server.role == ServerRole::Workers && launch.server.is_none() {
            server.check_admission_model(launch).await?;
        }
        server.launch_session(key, launch).await
    }

    async fn abandon(&self, key: &str, launched: &Launched) {
        if !launched.created {
            return;
        }
        let deleted = match self.server_for_content(launched.content.as_ref()) {
            Ok(server) => server.delete(key, &launched.session.id).await,
            Err(_) => false,
        };
        if !deleted {
            tracing::warn!(target: "runner", session = %launched.session.id.0,
                "a refused start's host session could not be deleted");
        }
    }

    async fn prepare_ids(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        self.session(key)
            .filter(|session| *session == request.session)
            .ok_or(DeliverError::SessionGone)?;
        self.ledger
            .lock()
            .unwrap()
            .accept(request, crate::now())
            .map(|admission| admission.receipt)
            .map_err(|_| DeliverError::TransportUnavailable)
    }

    async fn hand_over(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, crate::runner::host::HandoverError> {
        self.ready_handover(key, request).await
    }

    fn catalog_turn(
        &self,
        _key: &str,
        _content: Option<&crate::runner::store::harness_content::ContentLocator>,
    ) -> Option<crate::catalog_trust::TrustRefusal> {
        self.compat()
            .catalog_turn(self.program.lock().unwrap().as_ref())
    }

    fn catalog_stale(&self) -> bool {
        self.compat().facts_stale()
    }

    async fn prepare_catalog(&self) -> Result<(), crate::catalog_trust::TrustRefusal> {
        self.compat().launch_catalog().await.map(drop)
    }

    fn catalog_now(&self) -> Option<crate::catalog_trust::Held> {
        self.compat().trust.period()
    }

    async fn check_catalog(
        &self,
        held: &crate::catalog_trust::Held,
    ) -> Result<(), crate::catalog_trust::TrustRefusal> {
        self.compat().trust.check(held).await
    }

    fn launch_block(&self) -> Option<(String, Value)> {
        self.machine_config_block.lock().unwrap().clone()
    }

    fn restart_waits_for_step(&self) -> bool {
        true
    }

    /// Post a queue entry to resume the cut step, using the same trigger id on retries
    /// so an entry OpenCode already stored is not posted again.
    async fn restart_turn(
        &self,
        key: &str,
        session: &SessionId,
        trigger: &str,
        _original_delivery: Option<&str>,
    ) -> Result<bool, &'static str> {
        if self.session(key).as_ref() != Some(session) {
            return Ok(false);
        }
        let Ok(client) = self.client().await else {
            return Ok(false);
        };
        match client.message(&session.0, trigger).await {
            Ok(Some(_)) => return Ok(true),
            Ok(None) => {}
            Err(_) => return Ok(false),
        }
        if let Some(driver) = self.driver.get().and_then(std::sync::Weak::upgrade) {
            if driver.bring_in(&session.0).await.is_err() {
                return Ok(false);
            }
            // The server may have finished the cut turn on its own before the restart, and
            // the runner may have looked before this server could be read: with the
            // history just brought in, a turn it proves finished ends from that history,
            // and the trigger, not stored above, is never posted.
            let runner = self.runner.get().and_then(std::sync::Weak::upgrade);
            if let (Some(runner), Some((_, reference))) = (runner, self.hosted(&session.0)) {
                match runner.end_finished_cut_turn(&reference, trigger).await {
                    Ok(true) => return Ok(false),
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(target: "opencode2", session = %session.0, %error,
                            "couldn't check whether the cut turn had finished; it resumes");
                    }
                }
            }
        }
        let body = json!({"id": trigger, "text": RESTART_PROMPT, "delivery": "queue"});
        Ok(self
            .checked_prompt(&client, client.place().await, &session.0, trigger, body)
            .await
            .is_ok())
    }

    /// Accept, choose and record the message id, hand over, then post. The id is
    /// recorded before posting, so the session's history can settle the receipt if the
    /// response is lost.
    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError> {
        let _activity = self.activity();
        let session = self
            .session(key)
            .filter(|session| *session == request.session)
            .ok_or(DeliverError::SessionGone)?;
        #[cfg(test)]
        crate::runner::host::pause_admission(&request.delivery_id.0).await;
        // The wait for a place comes before anything is read or recorded for this
        // delivery: a send cancelled meanwhile is refused by the ledger below, and one
        // still waiting at a restart was provably never handed over.
        let (client, place) = self.client_for_handover().await?;
        if place.waited && self.session(key).as_ref() != Some(&session) {
            return Err(DeliverError::SessionGone);
        }
        // A delivery that starts a run names the model it runs under. OpenCode 2 keeps the
        // model on the session and switches it for every later provider turn, a running
        // one included. So a delivery whose model differs from the session's waits in the
        // ledger while a turn runs (the runner offers it again once the session is idle),
        // and is otherwise switched first. A failed read or switch hands nothing over, and
        // the runner retries.
        if let Some(model) = &request.model {
            let fleet = OpenModel {
                provider: model.provider.clone(),
                id: model.model.clone(),
            };
            // The session runs the model under the server's own provider name for it.
            // Without the server's model list, only the model's id can tell that name.
            let listed = match self.directory(key, &session) {
                Some(directory) => self.native_model(&fleet, &directory).await.ok(),
                None => None,
            };
            let native =
                listed.unwrap_or_else(|| crate::runner::provider_names::native_by_id(fleet));
            let reference =
                model_ref(Some(&native), model.variant.as_deref()).expect("a model reference");
            let current = client
                .session(&session.0)
                .await
                .map_err(|_| DeliverError::TransportUnavailable)?
                .ok_or(DeliverError::SessionGone)?;
            if !same_model(&current["model"], &reference) {
                let busy = client
                    .active(&session.0)
                    .await
                    .map_err(|_| DeliverError::TransportUnavailable)?;
                if busy {
                    return self
                        .ledger
                        .lock()
                        .unwrap()
                        .accept(request, crate::now())
                        .map(|admission| admission.receipt)
                        .map_err(|_| DeliverError::TransportUnavailable);
                }
                if let Err(error) = client.switch_model_in(&place, &session.0, reference).await {
                    tracing::warn!(target: "opencode2", %error, delivery = %request.delivery_id.0, "switching the session's model before a delivery failed");
                    return Err(DeliverError::TransportUnavailable);
                }
            }
        }
        let id = request.delivery_id.clone();
        let (receipt, message) = {
            let mut ledger = self.ledger.lock().unwrap();
            let receipt = ledger
                .accept(request.clone(), crate::now())
                .map_err(|_| DeliverError::TransportUnavailable)?
                .receipt;
            if receipt.state != ReceiptState::Accepted {
                return Ok(receipt);
            }
            let message = receipt
                .host_metadata
                .as_ref()
                .map(|metadata| metadata.message_id.0.clone())
                .unwrap_or_else(message_id);
            ledger
                .bind_host_metadata(
                    &id,
                    HostDeliveryMetadata {
                        encoding: MESSAGE_ENCODING.into(),
                        message_id: MessageId(message.clone()),
                        part_id: String::new(),
                    },
                )
                .map_err(|_| DeliverError::TransportUnavailable)?;
            let receipt = ledger
                .transition(&id, ReceiptState::HandedToHost, crate::now())
                .map_err(|_| DeliverError::TransportUnavailable)?;
            (receipt, message)
        };
        // The stored message names its delivery: how it went in (the contract's entry
        // delivery mode) and which receipt it settles.
        let mode = match request.class {
            DeliveryClass::Steer => cortexkit_role_llm_runner::delivery_order::modes::STEER,
            _ => cortexkit_role_llm_runner::delivery_order::modes::IDLE_START,
        };
        let metadata = json!({
            crate::runner::store::entry_codec::opencode2::DELIVERY_KEY: {"mode": mode, "delivery_id": id.0},
        });
        let mut body = json!({
            "id": message,
            "text": request.text,
            "metadata": metadata,
            "delivery": match request.class {
                DeliveryClass::Steer => "steer",
                _ => "queue",
            },
        });
        // The files the send attached (its uploads), in order, as OpenCode 2's prompt
        // files: a base64 data URL each, which OpenCode stores inline. The send recorded
        // them before this delivery was handed over.
        let files = match self
            .runner
            .get()
            .and_then(std::sync::Weak::upgrade)
            .map(|runner| runner.delivery_uploads(&id.0))
            .transpose()
        {
            Ok(files) => files.unwrap_or_default(),
            Err(error) => {
                tracing::warn!(target: "opencode2", delivery = %id.0, %error, "an attachment could not be read before forwarding the prompt");
                return self
                    .ledger
                    .lock()
                    .unwrap()
                    .refuse_for_good(
                        &id,
                        DeliverError::NotAdmitted,
                        thalamus_harness::ledger::ATTACHMENT_UNREADABLE,
                        None,
                        crate::now(),
                    )
                    .map_err(|_| DeliverError::TransportUnavailable);
            }
        };
        if !files.is_empty() {
            use base64::Engine;
            body["files"] = Value::Array(
                files
                    .into_iter()
                    .map(|(mime, bytes)| {
                        json!({
                            "uri": format!(
                                "data:{mime};base64,{}",
                                base64::engine::general_purpose::STANDARD.encode(bytes)
                            ),
                            "source": {"type": "inline"},
                        })
                    })
                    .collect(),
            );
        }
        let delivered = self
            .checked_prompt(&client, place, &session.0, &message, body)
            .await;
        match delivered {
            Ok(_) => Ok(receipt),
            // The prompt provably never reached the model and cannot run later.
            Err(thalamus_harness_opencode::http::ClientError::NotSent(not_sent)) => {
                let blocked_by = not_sent
                    .blocking
                    .as_ref()
                    .and_then(|blocking| blocking.subject.as_deref())
                    .and_then(|subject| self.delivery_for_subject(&session.0, subject));
                let receipt = self
                    .ledger
                    .lock()
                    .unwrap()
                    .refuse_not_forwarded(
                        &id,
                        DeliverError::TransportUnavailable,
                        thalamus_harness::ledger::NotForwarded {
                            cause: not_sent.cause.into(),
                            blocked_by: blocked_by.clone(),
                        },
                        crate::now(),
                    )
                    .map_err(|_| DeliverError::TransportUnavailable)?;
                // Resolution can race the refusal's ledger write. Replay a checked
                // acknowledgement seen by this instance onto the newly stored receipt.
                if let Some(blocker) = &blocked_by {
                    if self
                        .unresolved
                        .resolved
                        .lock()
                        .unwrap()
                        .contains(&blocker.0)
                    {
                        self.ledger
                            .lock()
                            .unwrap()
                            .resolve_blocked_by(blocker, crate::now())
                            .map_err(|_| DeliverError::TransportUnavailable)?;
                    }
                }
                self.input_failed(
                    &session.0,
                    &message,
                    &thalamus_harness_opencode::http::ClientError::NotSent(not_sent.clone()),
                );
                tracing::warn!(target: "opencode2", delivery = %id.0, cause = not_sent.cause,
                    detail = not_sent.message.as_deref(), blocking = ?not_sent.blocking,
                    "a delivery's prompt was never forwarded; it is recorded as not sent");
                self.holder_full_pause(&not_sent).await;
                Ok(self
                    .ledger
                    .lock()
                    .unwrap()
                    .record(&id)
                    .map_err(|_| DeliverError::TransportUnavailable)?
                    .unwrap_or(receipt))
            }
            Err(error) => {
                self.input_failed(&session.0, &message, &error);
                tracing::warn!(target: "opencode2", %error, delivery = %id.0, "a delivery's post could not be settled; its message settles it");
                self.ledger
                    .lock()
                    .unwrap()
                    .transition(&id, ReceiptState::OutcomeUnknown, crate::now())
                    .map_err(|_| DeliverError::TransportUnavailable)
            }
        }
    }

    async fn interrupt(&self, key: &str, session: &SessionId) -> Result<(), InterruptError> {
        self.session(key)
            .filter(|attached| attached == session)
            .ok_or(InterruptError::SessionGone)?;
        let client = self
            .client()
            .await
            .map_err(|_| InterruptError::TransportUnavailable)?;
        client
            .interrupt(&session.0)
            .await
            .map(|_| ())
            .map_err(|_| InterruptError::TransportUnavailable)
    }

    async fn interrupt_held(
        &self,
        key: &str,
        session: &SessionId,
        op_id: &str,
        expected: &thalamus_harness::process_identity::ProcessIdentity,
    ) -> Result<(), InterruptError> {
        let _activity = self.activity();
        self.session(key)
            .filter(|attached| attached == session)
            .ok_or(InterruptError::SessionGone)?;
        let client = {
            let server = self.server.lock().await;
            let current = server
                .as_ref()
                .ok_or(InterruptError::TransportUnavailable)?;
            if current.held.ended().is_some()
                || current
                    .held
                    .record
                    .host
                    .as_ref()
                    .is_none_or(|host| &host.identity != expected)
            {
                return Err(InterruptError::TransportUnavailable);
            }
            current.held.client.clone()
        };
        if thalamus_harness::process_identity::read_identity(expected.pid)
            .ok()
            .flatten()
            .as_ref()
            != Some(expected)
        {
            return Err(InterruptError::TransportUnavailable);
        }
        // Do not use client(): it may acquire a replacement. This grant and client
        // belong only to the old, identity-checked holder attachment.
        client
            .interrupt_keyed(&session.0, op_id)
            .await
            .map(|_| ())
            .map_err(|_| InterruptError::TransportUnavailable)
    }

    async fn message(
        &self,
        _key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        let client = self
            .client()
            .await
            .map_err(|_| ReadError::TransportUnavailable)?;
        let message = client
            .message(&session.0, mid)
            .await
            .map_err(|_| ReadError::TransportUnavailable)?;
        message
            .map(|message| {
                serde_json::value::to_raw_value(&message)
                    .map_err(|_| ReadError::TransportUnavailable)
            })
            .transpose()
    }

    async fn newest(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Result<Vec<Box<RawValue>>, ReadError> {
        Err(ReadError::Unsupported)
    }

    async fn state(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<(HostState, Option<Usage>), ReadError> {
        self.session(key)
            .filter(|attached| attached == session)
            .ok_or(ReadError::SessionGone)?;
        let Ok(client) = self.client().await else {
            return Ok((HostState::Unknown, None));
        };
        Ok(match client.active(&session.0).await {
            Ok(true) => (HostState::Busy, None),
            Ok(false) => (HostState::Idle, None),
            Err(_) => (HostState::Unknown, None),
        })
    }

    async fn let_go_of_window(&self, session: &SessionId, unused_for: std::time::Duration) {
        let workers = self.workers.as_ref().map(|workers| workers.server.as_ref());
        for server in std::iter::once(self).chain(workers) {
            let mut transcripts = server.transcripts.lock().await;
            transcripts.let_go(&session.0, unused_for);
        }
    }

    /// The shared server keeps running for its other sessions; only the session's
    /// attachment ends here, with what the host kept in memory for it.
    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        self.detach(key, session).await;
        Ok(())
    }

    async fn delete(&self, key: &str, session: &SessionId) -> bool {
        let _activity = self.activity();
        self.detach(key, session).await;
        match self.client().await {
            Ok(client) => client.remove(&session.0).await.is_ok(),
            Err(_) => false,
        }
    }

    async fn retirement_reader_ready(
        &self,
        runner: &crate::runner::Runner,
        reference: &str,
        _key: &str,
        session: &SessionId,
    ) -> Result<bool, crate::Error> {
        let client = self.client().await.map_err(|error| error.to_string())?;
        if client.active(&session.0).await? {
            return Ok(false);
        }
        runner
            .billing_permits_shared_retirement(reference, self.role)
            .await
    }

    /// The server's own export of the session (`/api/experimental/session/:id/export`),
    /// written byte for byte as the server sent it, so the importer reads exactly what
    /// OpenCode 2 projects, unless the session leaves out messages of it
    /// ([`ExportFile::left_out`]). Its `messages` list is what the answer counts. An export that
    /// doesn't list `newest` was taken after the history changed under the runner.
    async fn export(
        &self,
        _key: &str,
        session: &SessionId,
        _content: Option<&ContentLocator>,
        newest: Option<&str>,
        mut file: ExportFile,
    ) -> Result<(ExportFile, HostExport), ExportError> {
        #[derive(Deserialize)]
        struct Export<'a> {
            #[serde(borrow)]
            messages: Vec<Listed<'a>>,
        }
        #[derive(Deserialize)]
        struct Listed<'a> {
            #[serde(borrow, default)]
            id: Option<std::borrow::Cow<'a, str>>,
        }
        let client = self
            .client()
            .await
            .map_err(|error| ExportError::Unavailable(error.to_string()))?;
        let export = client
            .session_export(&session.0)
            .await
            .map_err(|error| ExportError::Unavailable(error.to_string()))?
            .ok_or(ExportError::Gone)?;
        let listed: Export<'_> = serde_json::from_slice(&export).map_err(|error| {
            ExportError::Unavailable(format!("the server's export is unreadable: {error}"))
        })?;
        if let Some(newest) = newest {
            if !listed
                .messages
                .iter()
                .any(|row| row.id.as_deref() == Some(newest))
            {
                return Err(ExportError::Changed);
            }
        }
        let left_out = |row: &Listed<'_>| {
            row.id
                .as_deref()
                .is_some_and(|id| file.left_out().contains(id))
        };
        let kept = listed.messages.iter().filter(|row| !left_out(row)).count();
        let messages = kept as u64;
        let whole = kept == listed.messages.len();
        drop(listed);
        let export = if whole {
            export
        } else {
            without_messages(&export, file.left_out())
                .map_err(|error| {
                    ExportError::Unavailable(format!("the server's export is unreadable: {error}"))
                })?
                .into()
        };
        let file = tokio::task::spawn_blocking(move || file.write_all(&export).map(|()| file))
            .await
            .map_err(|error| ExportError::Unavailable(error.to_string()))?
            .map_err(|error| ExportError::Unavailable(error.to_string()))?;
        Ok((
            file,
            HostExport {
                extension: "json",
                count: ExportCount::Messages(messages),
            },
        ))
    }
}

/// `export`, OpenCode 2's own export of a session, without the messages `left_out` names.
/// Every other member and message keeps its bytes.
fn without_messages(
    export: &[u8],
    left_out: &std::collections::BTreeSet<String>,
) -> serde_json::Result<Vec<u8>> {
    use serde_json::value::{to_raw_value, RawValue};
    #[derive(Deserialize)]
    struct Id {
        #[serde(default)]
        id: Option<String>,
    }
    let mut members: std::collections::BTreeMap<String, Box<RawValue>> =
        serde_json::from_slice(export)?;
    let messages: Vec<Box<RawValue>> = match members.get("messages") {
        Some(messages) => serde_json::from_str(messages.get())?,
        None => Vec::new(),
    };
    let mut kept = Vec::with_capacity(messages.len());
    for message in messages {
        let Id { id } = serde_json::from_str(message.get())?;
        if !id.is_some_and(|id| left_out.contains(&id)) {
            kept.push(message);
        }
    }
    members.insert("messages".into(), to_raw_value(&kept)?);
    serde_json::to_vec(&members)
}

#[cfg(test)]
mod tests;

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod off_goldens;

/// Which host code each way the OpenCode 2 server can fail to start answers with: an
/// operator fault its own code, everything else `host_unavailable`.
#[cfg(test)]
mod start_failure_tests;
