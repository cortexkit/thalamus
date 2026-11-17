//! The OpenCode 2 host. The module starts one sealed OpenCode 2 server the first time a
//! session needs it and keeps it for every OpenCode 2 session: each worker and head is a
//! session in its own project folder, so one server serves them all (measured on 2.2.3:
//! nine 5,000-message sessions peak under 1 GB).
//!
//! The server runs under a holder (`crate::holder`, [`held`]), so it outlives a module
//! restart: the holder alone knows its address and password, and every call to it goes
//! through the holder. The module drives sessions over the server's HTTP API that way: it
//! creates them, posts each delivery under a message id it chooses and records before
//! posting, interrupts and reads them. The plugin it loads into the server reaches the
//! module through the holder too, at the plugin endpoint, which serves the per-request
//! render, the plan's tools and the pre-user hook.
//! The server's own config switches off project config, external skills and every built-in
//! tool, so a session sees only its plan.
use crate::runner::store::harness_content::{kept_row_heap, Row, KEPT_WINDOWS_HEAP_BYTES};
use crate::{
    management::{OpenModel, SharedLedger},
    runner::{
        export::ExportFile,
        host::{
            ExportCount, ExportError, Host, HostExport, HostState, Launch, Launched, SteerHandoff,
        },
        store::harness_content::ContentLocator,
    },
};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, value::RawValue, Value};
use std::{
    collections::{BTreeMap, HashMap},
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
use thalamus_harness_opencode::{
    host as launcher,
    http::{HolderEndpoint, ServerEndpoint},
    v2::Client,
};

pub mod driver;
pub mod endpoint;
#[cfg(test)]
pub(crate) mod retry_observation;
pub(crate) use endpoint::plugin_protocol;
#[cfg(test)]
mod ended_tests;
pub(crate) mod ending;
pub(crate) mod held;
#[cfg(test)]
mod replace_tests;
pub(crate) mod short_answer;
pub(crate) mod stored_media;
#[cfg(test)]
mod unknown_tests;
mod unresolved;

#[cfg(all(test, feature = "test-support", debug_assertions))]
impl Opencode2Host {
    pub(crate) async fn holder_for_test(&self) -> Arc<crate::holder::attached::Attached> {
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
pub const HARNESS: &str = "opencode2";

/// The folder in the plugin directory (`opencode2-plugin/thalamus/vault-accessor`) holding
/// the plugin that only installs the vault relay's accessor for the auth plugins, and
/// registers nothing.
pub const VAULT_ACCESSOR_PLUGIN: &str = "vault-accessor";

/// The encoding recorded with an OpenCode 2 landing: the receipt's message id is the id
/// the runner chose for the message and posted it under, and there is no part id.
pub const MESSAGE_ENCODING: &str = "host-message-v1";

/// The OpenCode 2 section of the module's configuration file.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The pinned OpenCode 2 executable.
    pub executable: PathBuf,
    /// The plugin directory loaded into the server (`opencode2-plugin/thalamus`).
    pub plugin: PathBuf,
    /// Provider configuration written into the server's own config file.
    #[serde(default = "empty_object")]
    pub providers: Value,
    /// Auth plugins, their variables and login entries for the server.
    #[serde(default)]
    pub hosts: Hosts,
}

/// The server's plugins loaded before the module's own (the person's auth plugins), the
/// variables those plugins read, and the provider entries OpenCode needs in its own
/// `auth.json` before it loads them.
#[derive(Clone, Default, Deserialize)]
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

/// What the shared server's launch digest covers ([`crate::holder::digest`]), from its
/// configuration and whether the vault relay is switched on: everything that decides how
/// the server runs, apart from the plugin folder (its own digest), the server's password,
/// its port and its plugin's link (the holder's), and the relay's address and token.
pub(crate) fn launch_facts(config: &Config, relay: bool) -> std::io::Result<Value> {
    use crate::holder::digest::{content_digest, file_digest};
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
        "providers": if config.providers.is_object() { config.providers.clone() } else { json!({}) },
        "disabled_builtins": BUILTINS
            .iter()
            .map(|name| format!("opencode.tool.{name}"))
            .collect::<Vec<_>>(),
        "native_tools": false,
        "own_compaction": true,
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
) -> std::io::Result<crate::holder::compat::Digests> {
    Ok(crate::holder::compat::Digests {
        algorithm: crate::holder::digest::ALGORITHM.into(),
        launch: crate::holder::digest::launch_digest(&launch_facts(config, relay)?),
        plugin: crate::holder::digest::content_digest(&config.plugin)?,
    })
}

/// The `opencode2` section of the module's configuration file, when there is one: the
/// file `THALAMUS_HARNESS_CONFIG` names, or `config.json` in the module's data folder.
/// Other sections are not read here.
pub fn configured(root: &std::path::Path) -> Result<Option<Config>, crate::Error> {
    let path = std::env::var_os("THALAMUS_HARNESS_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("config.json"));
    if !path.exists() {
        return Ok(None);
    }
    let file: Value = serde_json::from_slice(&std::fs::read(&path)?)?;
    match file.get("opencode2") {
        None | Some(Value::Null) => Ok(None),
        Some(section) => Ok(Some(serde_json::from_value(section.clone())?)),
    }
}

/// The running parts of the OpenCode 2 host: its plugin endpoint, the driver that brings
/// finished messages in, and the watcher that keeps the shared server up. Dropping it stops
/// them; the server itself runs on under its holder until a stop asks the holder to end it.
pub struct Running {
    host: Arc<Opencode2Host>,
    _endpoint: Arc<endpoint::Endpoint>,
    _driver: Arc<driver::Driver>,
    _watcher: Watcher,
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
        self._endpoint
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
    #[cfg(test)]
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
        &self._driver
    }
}

/// A server paused by [`Running::pause_server`]; it runs again when this drops.
#[cfg(test)]
pub(crate) struct PausedServer(thalamus_harness::process_identity::ProcessIdentity);

#[cfg(test)]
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

/// Start the plugin endpoint and the driver for `host`. The server itself starts when its
/// first session needs it, or is adopted from its holder when an earlier instance left one.
pub async fn start(
    runner: &Arc<crate::runner::Runner>,
    host: Arc<Opencode2Host>,
) -> Result<Running, crate::Error> {
    let endpoint = endpoint::Endpoint::new(runner.clone(), host.clone());
    runner.declare_cache_policy(&host.config.hosts.cache_policy);
    // The plugin reaches the endpoint through the server's holder.
    let _ = host.plugin.set(Arc::downgrade(&endpoint));
    let _ = host.this.set(Arc::downgrade(&host));
    let driver = driver::Driver::start(host.clone(), Arc::downgrade(runner));
    let _ = host.driver.set(Arc::downgrade(&driver));
    let _ = host.runner.set(Arc::downgrade(runner));
    let watcher = Watcher(tokio::spawn(watch(Arc::downgrade(&host))));
    // A session's messages are read from the server, so a module that restarts holding
    // sessions reaches the server before serving reads, not when a session next runs. A
    // server an earlier instance left under its holder is adopted, never started again; one
    // whose holder doesn't answer is Unknown, and no second server starts in its place.
    let recorded = matches!(
        crate::holder::record::read_record(&crate::holder::record::record_path(
            &host.holders_dir,
            held::HOST_ID
        )),
        Ok(Some(_)) | Err(_)
    );
    match runner.holds_live_session(HARNESS) {
        Ok(live) if live || recorded => {
            // Adopting the server lets its plugin ask about stored sessions before this
            // instance's recovery has resumed them on it: they are answered `503
            // recovering` until then ([`endpoint::Endpoint::exchange`]), never "not
            // managed", which would send their model requests without the module.
            if live {
                runner.expect_recovery();
            }
            if let Err(error) = host.start_server().await {
                tracing::warn!(target: "opencode2", %error, "the OpenCode 2 server isn't reachable; reads of its sessions are refused until it is");
            }
        }
        Ok(_) => {
            // No session or earlier holder needs adoption. The first send may
            // therefore start the lazy server; it is not an unresolved old host.
            let _server = host.server.lock().await;
            host.mark_known();
        }
        Err(error) => {
            tracing::warn!(target: "opencode2", %error, "could not tell whether OpenCode 2 sessions are recorded");
        }
    }
    Ok(Running {
        host,
        _endpoint: endpoint,
        _driver: driver,
        _watcher: watcher,
    })
}

enum Adoption {
    Attached,
    Unknown(String),
    NotClassified,
}

struct Server {
    held: held::Held,
}

/// Withdraw message `message` from the inbox of session `session` on `client`'s server,
/// where OpenCode 2 keeps a handed prompt until a run takes it, if it waits there.
/// Answers whether it waited there, or `None` when the server doesn't hold the session.
async fn withdraw_parked(
    client: &Client,
    session: &str,
    message: &str,
) -> Result<Option<bool>, crate::Error> {
    let Some(inbox) = client
        .request("GET", &format!("/api/session/{session}/inbox"), None)
        .await?
    else {
        return Ok(None);
    };
    let parked = inbox
        .as_array()
        .ok_or("inbox list unreadable")?
        .iter()
        .any(|item| item["id"] == message);
    if parked {
        client
            .request(
                "DELETE",
                &format!("/api/session/{session}/inbox/{message}"),
                None,
            )
            .await?;
    }
    Ok(Some(parked))
}

/// The server that follows an ended one, reached before the ended one's runs end
/// ([`Opencode2Host::end_runs`]). It opens the ended server's data folder: a message the
/// ended server stored is stored here, and a prompt it was handed and never ran still waits
/// in its session's inbox, where this server would run it at the session's next wake.
struct NextServer(Arc<Client>);

#[async_trait::async_trait]
impl crate::runner::held_ends::NextHost for NextServer {
    async fn withdraw_unstored(&self, session: &str, message: &str) -> Result<bool, String> {
        let stored = || async {
            self.0
                .message(session, message)
                .await
                .map(|found| found.is_some())
                .map_err(|error| error.to_string())
        };
        if stored().await? {
            return Ok(false);
        }
        // A session the server doesn't hold says nothing of what the ended one stored.
        if withdraw_parked(&self.0, session, message)
            .await
            .map_err(|error| error.to_string())?
            .is_none()
        {
            return Ok(false);
        }
        // Read again once it is withdrawn: anything that woke the session in between, a
        // person's attached terminal say, would have run the prompt and stored it.
        Ok(!stored().await?)
    }
}

/// The holders folders of the module instances whose endings fail
/// ([`Opencode2Host::fail_endings_for_test`]).
#[cfg(test)]
static FAILING_ENDINGS: Mutex<std::collections::BTreeSet<PathBuf>> =
    Mutex::new(std::collections::BTreeSet::new());

/// What reaching the server found ([`Opencode2Host::client`]).
enum Reached {
    Client(Arc<Client>),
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
    /// How many times a caller started waiting for another caller's ending.
    waits: std::sync::atomic::AtomicUsize,
    /// How long a stop waits for the server to be proven gone, in place of [`STOP_WITHIN`].
    stop_within: OnceLock<std::time::Duration>,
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

/// How the watcher keeps the shared server up between operations ([`watch`]). Every
/// session this module hosts on OpenCode 2 runs on the one server, so a server that went
/// away is started again without waiting for an operation to ask for it, once its holder
/// has reported its end and exited. A server that stops answering is never stopped or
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
    /// One runs, reached through this client.
    Running(Arc<Client>),
}

/// Keep `host`'s shared server up for as long as the host lives ([`Watch`]): start a new
/// one, through a new holder, when the one wanted ended or failed to start, retrying at a
/// growing backoff; ask the holder of an Unknown server again every
/// [`crate::holder::reask_every`]; and name a server that answers no probe for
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
        let client = match host.seen().await {
            Seen::Unwanted => {
                (liveness, retry, probed) = Default::default();
                continue;
            }
            Seen::Gone => {
                (liveness, probed) = Default::default();
                if !retry.due(now) {
                    continue;
                }
                match host.reclassify().await {
                    Ok(_) => {
                        tracing::info!(target: "opencode2", "the OpenCode 2 server is reachable again");
                        retry = Retry::default();
                    }
                    Err(error) => {
                        // An Unknown server's holder is asked again at its own interval.
                        let wait = if host.unknown().is_some() {
                            let reask = host.waits().1;
                            retry.next = Some(tokio::time::Instant::now() + reask);
                            reask
                        } else {
                            retry.failed(tokio::time::Instant::now(), &watch)
                        };
                        tracing::warn!(target: "opencode2", %error, retry_s = wait.as_secs_f64(),
                            "the OpenCode 2 server isn't reachable; trying again later");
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

/// How a content read reaches a running server: through its holder, or, for a test whose
/// reads go to a stand-in server, directly.
#[derive(Clone)]
pub(crate) enum Reach {
    Held(HolderEndpoint),
    #[cfg_attr(not(test), allow(dead_code))]
    Direct(ServerEndpoint),
}

impl Reach {
    pub(crate) fn client(&self) -> Result<Client, thalamus_harness_opencode::http::ClientError> {
        match self {
            Self::Held(endpoint) => Client::through_holder(endpoint.clone()),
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
    ledger: SharedLedger,
    config: Config,
    /// The server's private HOME, XDG roots and database live here.
    state_dir: PathBuf,
    inventory_dir: PathBuf,
    /// The module's data folder, where holders keep their records.
    data_root: PathBuf,
    holders_dir: PathBuf,
    /// The generation this module instance attaches to holders at: its store lease's epoch,
    /// which every start raises.
    generation: std::sync::atomic::AtomicU64,
    /// What this build serves of a server an earlier instance left under its holder; a
    /// holder whose record fails it at `hello` stays Unknown and unattached.
    compat: std::sync::Mutex<Arc<crate::holder::compat::Compat>>,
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
        tokio::sync::mpsc::UnboundedSender<held::HeldEvent>,
        Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<held::HeldEvent>>>,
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
    /// server's holder is asked again ([`crate::holder::hello_wait`],
    /// [`crate::holder::reask_every`]); tests shorten them.
    waits: Mutex<(std::time::Duration, std::time::Duration)>,
    health: OnceLock<Arc<crate::health::Health>>,
    /// What the server's auth plugins get instead of a vault connection, while the
    /// vault relay is switched on.
    vault_relay: OnceLock<crate::vault_relay::HostVault>,
    /// Set by a test to start servers without the vault accessor plugin while the relay
    /// is on, as servers started before there was one, to compare the two.
    #[cfg(test)]
    without_vault_accessor: std::sync::atomic::AtomicBool,
    /// The driver that brings each session's finished messages into the runner.
    driver: OnceLock<std::sync::Weak<driver::Driver>>,
    server: tokio::sync::Mutex<Option<Server>>,
    /// Immutable outcomes from the most recent server start that passed readiness,
    /// shared with its handle. Kept after the server stops until another start replaces
    /// them; health reads never start a server.
    login_outcomes: Mutex<Arc<[launcher::LoginOutcome]>>,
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
    attached: Mutex<BTreeMap<String, Attached>>,
    /// Each session's finished messages from the runner's window on, oldest first, read
    /// once from the server and then extended with the ones it adds, so a step reads only
    /// what is new and holds only the window. Memory only, within a byte budget; the
    /// server keeps the messages.
    transcripts: tokio::sync::Mutex<Transcripts>,
    /// The context window and output limit of each model the server offers, by
    /// (provider, model).
    limits: Mutex<BTreeMap<(String, String), (u64, u64)>>,
    /// The input kinds (`text`, `image`, `pdf`, ...) each model the server offers takes,
    /// by (provider, model).
    inputs: Mutex<BTreeMap<(String, String), Vec<String>>>,
    /// The runner, for the files a delivery's send attached.
    runner: OnceLock<std::sync::Weak<crate::runner::Runner>>,
    /// Per session, the turns OpenCode failed or interrupted itself, oldest first. OpenCode
    /// may record such an end (a plugin refused the turn's model request, say) only on the
    /// `idle` row that ends the turn, which the runner never stores, so the host reports it
    /// as how the run's turn ended ([`Host::turn_ending`]). Kept by the driver from the rows
    /// its passes read ([`driver::turn_ends`]); memory only, the newest few per session.
    ended_turns: Mutex<HashMap<String, Vec<EndedTurn>>>,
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
/// The most memory every session's kept transcripts take together, as [`kept_row_heap`]
/// estimates it ([`KEPT_WINDOWS_HEAP_BYTES`]). Past it, the transcript read longest ago
/// goes. That costs memory and time, never correctness: the session it belonged to reads
/// its window from the server once, at its next read, as after a module restart.
const TRANSCRIPTS_HEAP_BYTES: usize = KEPT_WINDOWS_HEAP_BYTES;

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
    /// The event stream's connection it was read under ([`Transcripts::epoch`]).
    epoch: u64,
}

impl Held {
    fn new(rows: Vec<Value>, whole: bool) -> Self {
        let mut held = Self {
            rows: Vec::with_capacity(rows.len()),
            sizes: Vec::with_capacity(rows.len()),
            bytes: 0,
            heap: 0,
            whole,
            epoch: 0,
        };
        held.extend(rows);
        held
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
        let end = fresh.iter().position(writing).unwrap_or(fresh.len());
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
        let Some(row) = row.filter(|row| !writing(row)) else {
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
/// within `total` bytes of memory ([`TRANSCRIPT_BYTES`] and [`TRANSCRIPTS_HEAP_BYTES`]).
struct Transcripts {
    /// Each session's transcript, with when it was last kept.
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
}

impl Default for Transcripts {
    fn default() -> Self {
        Self {
            held: BTreeMap::new(),
            heap: 0,
            clock: 0,
            per_session: TRANSCRIPT_BYTES,
            total: TRANSCRIPTS_HEAP_BYTES,
            reading: BTreeMap::new(),
            epoch: 0,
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
        self.heap -= held.heap;
        Some(held)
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
        while self.heap + held.heap > self.total {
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
        self.heap += held.heap;
        self.held.insert(native.to_owned(), (held, self.clock));
    }
}

/// The finished prefix of `rows`, the session's messages oldest first: everything before
/// the first assistant message still being written, as the runner stores them.
fn finished(rows: Vec<Value>) -> Vec<Value> {
    let end = rows.iter().position(writing).unwrap_or(rows.len());
    rows.into_iter().take(end).collect()
}

/// Whether `row` is an assistant message the server is still writing.
fn writing(row: &Value) -> bool {
    row["type"] == "assistant" && !row["time"]["completed"].is_number()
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
        let failures: Vec<_> = outcomes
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
    fn server_key(&self) -> String {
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
        Self {
            ledger,
            config,
            state_dir: root.join("opencode2-server"),
            inventory_dir: root.join("hosts"),
            data_root: root.to_path_buf(),
            holders_dir: crate::holder::holders_dir(root),
            // A module start sets its generation here ([`Self::set_generation`]): its store
            // lease's epoch, which every start raises. It must exceed 0, the generation a
            // new holder starts from.
            generation: std::sync::atomic::AtomicU64::new(1),
            compat: std::sync::Mutex::new(Arc::new(crate::holder::compat::Compat::this_build())),
            plugin: OnceLock::new(),
            this: OnceLock::new(),
            #[cfg(test)]
            stopped_serving: std::sync::atomic::AtomicBool::new(false),
            events: {
                let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
                (sender, Mutex::new(Some(receiver)))
            },
            adoption: Mutex::new(Adoption::NotClassified),
            lost_holder: Mutex::new(None),
            runs_ended_for: Mutex::new(None),
            ending: Mutex::new(None),
            #[cfg(test)]
            seams: TestSeams::default(),
            waits: Mutex::new((crate::holder::hello_wait(), crate::holder::reask_every())),
            health: OnceLock::new(),
            vault_relay: OnceLock::new(),
            #[cfg(test)]
            without_vault_accessor: std::sync::atomic::AtomicBool::new(false),
            driver: OnceLock::new(),
            server: tokio::sync::Mutex::new(None),
            login_outcomes: Mutex::new(Arc::from([])),
            wanted: std::sync::atomic::AtomicBool::new(false),
            shut_down: std::sync::atomic::AtomicBool::new(false),
            watch: Mutex::new(Watch::default()),
            attached: Mutex::new(BTreeMap::new()),
            transcripts: tokio::sync::Mutex::new(Transcripts::default()),
            limits: Mutex::new(BTreeMap::new()),
            inputs: Mutex::new(BTreeMap::new()),
            runner: OnceLock::new(),
            ended_turns: Mutex::new(HashMap::new()),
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
    async fn listed_limits(
        &self,
        model: &OpenModel,
        directory: &str,
    ) -> Result<Option<(u64, u64)>, crate::runner::host::ModelsUnknown> {
        let wanted = (model.provider.clone(), model.id.clone());
        if let Some(limits) = self.limits.lock().unwrap().get(&wanted) {
            return Ok(Some(*limits));
        }
        if !self.learn_models(directory).await {
            return Err(crate::runner::host::ModelsUnknown);
        }
        Ok(self.limits.lock().unwrap().get(&wanted).copied())
    }

    /// The input kinds the server says `model` takes in `directory`, when it says.
    async fn input_in(&self, model: &OpenModel, directory: &str) -> Option<Vec<String>> {
        let wanted = (model.provider.clone(), model.id.clone());
        if let Some(input) = self.inputs.lock().unwrap().get(&wanted) {
            return Some(input.clone());
        }
        self.learn_models(directory).await;
        self.inputs.lock().unwrap().get(&wanted).cloned()
    }

    /// Learn the limits and input kinds of every model the server offers in `directory`.
    /// Answers whether the server's list was read; a list that couldn't be read teaches
    /// nothing, and is logged.
    async fn learn_models(&self, directory: &str) -> bool {
        let client = match self.client().await {
            Ok(client) => client,
            Err(error) => {
                tracing::warn!(target: "opencode2", %directory, %error,
                    "the server's model list couldn't be read: the server can't be reached");
                return false;
            }
        };
        let models = match client.models(directory).await {
            Ok(models) => models,
            Err(error) => {
                tracing::warn!(target: "opencode2", %directory, %error,
                    "the server's model list couldn't be read");
                return false;
            }
        };
        let mut limits = self.limits.lock().unwrap();
        let mut inputs = self.inputs.lock().unwrap();
        for info in models {
            let Some(provider) = info["providerID"].as_str() else {
                continue;
            };
            let ids = [info["id"].as_str(), info["modelID"].as_str()];
            for id in ids.into_iter().flatten() {
                let wanted = (provider.to_owned(), id.to_owned());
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
        true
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
    /// before what is kept, and on a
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
            .is_some();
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
        }
        // Boxed: a read can run on a caller's stack (a driver pass's undo, a step), and the
        // paged read's future is large in a debug build.
        let (held, _requests) = Box::pin(self.read_from_server(native, after)).await?;
        #[cfg(test)]
        {
            let mut reads = WINDOW_READS.lock().unwrap();
            let counts = reads.entry(native.to_owned()).or_default();
            counts.0 += _requests;
            counts.1 += held.as_ref().map_or(0, |held| held.rows.len());
        }
        let Some(mut held) = held else {
            return Ok(None);
        };
        held.epoch = epoch;
        let rows = crate::runner::store::harness_content::rows_after(&held.rows, after);
        self.transcripts.lock().await.keep(native, held);
        Ok(rows)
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
    ) -> Result<(Option<Held>, usize), ReadError> {
        let client = self
            .client()
            .await
            .map_err(|_| ReadError::TransportUnavailable)?;
        let mut fresh = Vec::new();
        let mut cursor: Option<String> = None;
        let mut found = None;
        let mut requests = 0;
        loop {
            let order = if after.is_some() { "desc" } else { "asc" };
            let (rows, cursors) = client
                .messages(native, order, cursor.as_deref(), TRANSCRIPT_PAGE)
                .await
                .map_err(|_| ReadError::TransportUnavailable)?;
            requests += 1;
            for row in rows {
                if after.is_some() && row["id"].as_str() == after {
                    found = Some(row);
                    break;
                }
                fresh.push(row);
            }
            let Some(next) = cursors["next"].as_str().filter(|_| found.is_none()) else {
                break;
            };
            if let (Some(after), 1) = (after, requests) {
                requests += 1;
                let held = client
                    .message(native, after)
                    .await
                    .map_err(|_| ReadError::TransportUnavailable)?;
                if held.is_none() {
                    return Ok((None, requests));
                }
            }
            cursor = Some(next.to_owned());
        }
        let held = match (after, found) {
            (None, _) => Held::new(finished(fresh), true),
            (Some(_), Some(row)) => {
                fresh.reverse();
                let mut rows = vec![row];
                rows.extend(finished(fresh));
                Held::new(rows, false)
            }
            // The anchor is missing from the session's list though the check by id found
            // it: it was removed after that check, or the list leaves it out. What was read
            // is the whole session.
            (Some(_), None) => {
                fresh.reverse();
                Held::new(finished(fresh), true)
            }
        };
        Ok((Some(held), requests))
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
        let (held, _) = self.read_from_server(native, after).await?;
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

    /// The sessions whose transcript the host keeps now.
    pub(crate) async fn kept_transcripts(&self) -> Vec<String> {
        self.transcripts.lock().await.held.keys().cloned().collect()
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
        if let Some(driver) = self.driver.get().and_then(std::sync::Weak::upgrade) {
            driver.forget(native);
        }
    }

    /// Whether the host keeps an ended turn of `native` ([`Self::ended_turns`]).
    pub(crate) fn keeps_ended_turns(&self, native: &str) -> bool {
        self.ended_turns.lock().unwrap().contains_key(native)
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
        self.generation
            .store(generation, std::sync::atomic::Ordering::SeqCst);
    }

    /// What this build serves and the digests it gives the server, which a held server's
    /// record must pass before this instance attaches to its holder.
    pub fn set_compat(&self, compat: impl Into<Arc<crate::holder::compat::Compat>>) {
        *self.compat.lock().unwrap_or_else(|p| p.into_inner()) = compat.into();
    }

    fn compat(&self) -> Arc<crate::holder::compat::Compat> {
        self.compat
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Where an Unknown or silent server is named.
    pub fn set_health(&self, health: Arc<crate::health::Health>) {
        let _ = self.health.set(health);
    }

    /// What health names wrong with the server now, for a test.
    #[cfg(test)]
    pub(crate) fn health_reason(&self) -> Option<String> {
        self.health.get()?.host_error(HARNESS)
    }

    /// Name the server on health as degraded for `reason`, or clear it.
    fn health_for(&self, reason: Option<String>) {
        if let Some(health) = self.health.get() {
            health.host_for(HARNESS, reason);
        }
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
        let mut server = self.server.lock().await;
        self.shut_down
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.wanted
            .store(false, std::sync::atomic::Ordering::SeqCst);
        server.take();
        *self.adoption.lock().unwrap() = Adoption::NotClassified;
    }

    /// Why the server's state is unknown, while it is.
    pub(crate) fn unknown(&self) -> Option<String> {
        match &*self.adoption.lock().unwrap() {
            Adoption::Unknown(why) => Some(why.clone()),
            _ => None,
        }
    }

    /// The server's events, for the driver; `None` once taken.
    pub(crate) fn take_events(
        &self,
    ) -> Option<tokio::sync::mpsc::UnboundedReceiver<held::HeldEvent>> {
        self.events.1.lock().unwrap().take()
    }

    /// How the plugin's requests are answered: by the plugin endpoint, while it serves.
    fn plugin_answerer(&self) -> held::PluginAnswerer {
        let host = self.this.get().cloned().unwrap_or_default();
        Arc::new(move |path: String, value: Value| {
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
                        let (status, answer) =
                            endpoint.exchange(endpoint.token(), &path, value).await;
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
        let _ = self.vault_relay.set(vault);
    }

    /// The variables the server's plugins get ([`crate::vault_relay::host_environment`]).
    pub(crate) fn host_env(&self) -> BTreeMap<String, String> {
        crate::vault_relay::host_environment(&self.config.hosts.env, self.vault_relay.get())
    }

    /// The vault accessor plugin the server and its logins load before the auth plugins,
    /// while the vault relay is switched on: [`VAULT_ACCESSOR_PLUGIN`] in the plugin
    /// directory. Off, there is none, and both load the plugins they always have.
    fn vault_accessor(&self) -> Option<PathBuf> {
        #[cfg(test)]
        if self
            .without_vault_accessor
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return None;
        }
        self.vault_relay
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

    /// What the launcher starts a server with: its folders and the host side of the
    /// configuration.
    fn host_config(&self) -> launcher::HostConfig {
        launcher::HostConfig {
            executable: self.config.executable.clone(),
            state_dir: self.state_dir.clone(),
            inventory_dir: self.inventory_dir.clone(),
            plugins: self.config.hosts.plugins.clone(),
            vault_accessor: self.vault_accessor(),
            env: self.host_env(),
            auth: self.config.hosts.auth.clone(),
            logins: self.config.hosts.logins.clone(),
        }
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
    async fn client(&self) -> Result<Arc<Client>, Value> {
        self.client_for(false).await
    }

    /// [`Self::client`] for the watcher, which alone asks an Unknown server's holder again,
    /// on its own timer.
    async fn reclassify(&self) -> Result<Arc<Client>, Value> {
        self.client_for(true).await
    }

    async fn client_for(&self, reclassify: bool) -> Result<Arc<Client>, Value> {
        loop {
            match self.reach(reclassify).await? {
                Reached::Client(client) => return Ok(client),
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
                    ending::clear(&self.ending_path(), &holder).map_err(|error| {
                        tracing::warn!(target: "opencode2", %error, "the ended server's runs ended, but their record couldn't be removed");
                        refusal(
                            "host_unavailable",
                            format!("the ended OpenCode 2 server's record couldn't be removed: {error}"),
                        )
                    })?;
                    // Recorded before the claim is dropped: a caller the claim kept waiting
                    // then finds the runs ended and goes on to the server.
                    *self.runs_ended_for.lock().unwrap() = Some(holder);
                    self.announce().await;
                    drop(claim);
                    return Ok(client);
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
    async fn reach(&self, reclassify: bool) -> Result<Reached, Value> {
        if !reclassify {
            if let Some(why) = self.unknown() {
                return Err(refusal("host_unknown", why));
            }
        }
        let mut server = self.server.lock().await;
        if self.shut_down.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(refusal(
                "host_unavailable",
                "the module has stopped its OpenCode 2 server and starts no other",
            ));
        }
        self.wanted.store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(current) = server.as_ref() {
            match current.held.ended() {
                None => {
                    let client = current.held.client.clone();
                    return self.hand_out(client);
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
                                crate::runner::held_ends::reason_of(Some(notice.reason)),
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
        match self.acquire(&mut server).await? {
            Reached::Client(client) => self.hand_out(client),
            other => Ok(other),
        }
    }

    /// `client`, which reaches the running server, to hand out; or, while the runs of an
    /// ended server are still to end ([`ending`]), the duty to end them through `client`
    /// first, claimed for this caller, or a wait for the caller that claimed it. Until
    /// then the server is handed to nobody else: nothing reaches its sessions before each
    /// prompt the ended server left waiting in them has been withdrawn. An ending that
    /// names a holder not proven gone ends nothing: the server is Unknown, as when a
    /// holder doesn't answer.
    fn hand_out(&self, client: Arc<Client>) -> Result<Reached, Value> {
        if let Some(wait) = self.ending_open() {
            return Ok(wait);
        }
        match ending::read(&self.ending_path()) {
            Ok(None) => Ok(Reached::Client(client)),
            Ok(Some(ended))
                if thalamus_harness::process_identity::proven_gone(&ended.holder) =>
            {
                Ok(self.claim_or_wait(&ended.holder, |claim| Reached::EndRuns {
                    holder: ended.holder.clone(),
                    reason: ended.reason.clone(),
                    client,
                    claim,
                }))
            }
            Ok(Some(ended)) => Err(self.mark_unknown(format!(
                "the runs of an ended server are recorded still to end, but its holder {} isn't proven gone",
                ended.holder.pid
            ))),
            Err(error) => Err(self.mark_unknown(format!(
                "whether an ended server's runs are still to end can't be read: {error}"
            ))),
        }
    }

    /// Where the ending of the server's runs is recorded ([`ending`]).
    fn ending_path(&self) -> PathBuf {
        ending::path(&self.holders_dir, held::HOST_ID)
    }

    /// Record that the runs of the server `holder` kept are to end with `reason` once the
    /// next server is reached ([`ending`]): before anything replaces that holder's record,
    /// which is the evidence of its end. Refused when it can't be recorded; the runs then
    /// stay open, and the next caller records it again.
    fn record_ending(
        &self,
        holder: &thalamus_harness::process_identity::ProcessIdentity,
        reason: &str,
    ) -> Result<(), Value> {
        if self.runs_ended_for.lock().unwrap().as_ref() == Some(holder) {
            return Ok(());
        }
        ending::record(
            &self.ending_path(),
            &ending::Ending {
                holder: holder.clone(),
                reason: reason.to_owned(),
            },
        )
        .map_err(|error| {
            tracing::warn!(target: "opencode2", %error, "the ended OpenCode 2 server's end couldn't be recorded");
            refusal(
                "host_unavailable",
                format!("the ended OpenCode 2 server's end couldn't be recorded: {error}"),
            )
        })
    }

    /// Name the running server to content reads and wake the runner for it: once its
    /// holder is attached, or, after an ending, once that ending's runs have ended
    /// ([`Self::hand_out`]).
    async fn announce(&self) {
        let server = self.server.lock().await;
        let Some(current) = server
            .as_ref()
            .filter(|current| current.held.ended().is_none())
        else {
            return;
        };
        publish_endpoint(
            &self.server_key(),
            Some(Reach::Held(current.held.endpoint.clone())),
        );
        drop(server);
        if let Some(runner) = self.runner.get().and_then(std::sync::Weak::upgrade) {
            runner.host_ready();
        }
    }

    /// End the runs on the ended server `interrupted` with `reason`, from its holder's
    /// evidence (`crate::runner::held_ends`), withdrawing through `client`, which reaches
    /// the next server, each prompt the ended one left waiting and never stored.
    async fn end_runs(&self, reason: &str, client: &Arc<Client>) -> Result<(), Value> {
        #[cfg(test)]
        if FAILING_ENDINGS.lock().unwrap().contains(&self.holders_dir) {
            return Err(refusal(
                "host_unavailable",
                "this instance stopped before ending the ended server's runs",
            ));
        }
        #[cfg(test)]
        if let Some(seam) = self.seams.end_runs.get() {
            return seam(reason.to_owned()).await;
        }
        let Some(runner) = self.runner.get().and_then(std::sync::Weak::upgrade) else {
            return Ok(());
        };
        let next = NextServer(client.clone());
        runner
            .end_held_runs_through(
                &crate::runner::held_ends::HeldHost::Opencode2,
                reason,
                Some(&next),
            )
            .await
            .map(|_| ())
            .map_err(|error| {
                tracing::warn!(target: "opencode2", %error, reason, "the ended server's runs couldn't be ended; tried again");
                refusal(
                    "host_unavailable",
                    format!("the runs on the ended OpenCode 2 server couldn't be ended: {error}"),
                )
            })
    }

    /// The link to the server's holder `record` names broke with no `exit`. A holder whose
    /// pid and start time are proven gone is lost: once its keeper has stopped the server
    /// and the server is proven gone too, the server's runs end `holder_lost`, recorded
    /// here to end once the next server is reached. A server not proven gone by then keeps
    /// its runs open, and is Unknown until its record is Gone, when they end `holder_lost`
    /// too. A holder not proven gone may answer again: the next acquire adopts it or leaves
    /// it Unknown.
    async fn holder_lost(
        &self,
        record: &crate::holder::record::HolderRecord,
    ) -> Result<Option<Reached>, Value> {
        use crate::holder::classify::{holder_lost, HOLDER_LOSS_BOUND};
        let Some(gone) = holder_lost(record, HOLDER_LOSS_BOUND).await else {
            return Ok(None);
        };
        *self.lost_holder.lock().unwrap() = Some(record.holder.identity.clone());
        if !gone {
            return Ok(None);
        }
        self.record_ending(
            &record.holder.identity,
            crate::runner::held_ends::HOLDER_LOST,
        )?;
        Ok(Some(Reached::Again))
    }

    /// Under the server's lock: a claim for this caller on the ending of `holder`'s server
    /// (`then` makes it what the caller does under it), or, while another caller has
    /// claimed an ending, a wait for it. Two callers each ending the runs could otherwise
    /// end runs that a new server took in between, since ending a held host's runs ends
    /// every live OpenCode 2 run ([`crate::runner::held_ends::HeldHost::Opencode2`]).
    fn claim_or_wait(
        &self,
        holder: &thalamus_harness::process_identity::ProcessIdentity,
        then: impl FnOnce(tokio::sync::watch::Sender<()>) -> Reached,
    ) -> Reached {
        let mut ending = self.ending.lock().unwrap();
        if let Some(open) = ending.as_ref().filter(|ending| ending.open()) {
            if open.holder != *holder {
                // Not expected: a new holder starts only once no ending is open.
                tracing::warn!(target: "opencode2", ending = open.holder.pid, holder = holder.pid,
                    "another holder's runs are being ended; this one's end once that is over");
            }
            return Reached::Wait(open.done.clone());
        }
        let (claim, done) = tokio::sync::watch::channel(());
        *ending = Some(Ending {
            holder: holder.clone(),
            done,
        });
        then(claim)
    }

    /// Under the server's lock: a wait for the ending another caller has claimed, if one
    /// is open. No server starts while one is, so the ending can't reach a new server's
    /// runs.
    fn ending_open(&self) -> Option<Reached> {
        self.ending
            .lock()
            .unwrap()
            .as_ref()
            .filter(|ending| ending.open())
            .map(|ending| Reached::Wait(ending.done.clone()))
    }

    /// Stop naming the server in `server`, if any, and drop its attachment: its holder
    /// detaches this instance and keeps the server.
    fn stop_server(&self, server: &mut Option<Server>) {
        server.take();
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
        if !self.wanted.load(std::sync::atomic::Ordering::SeqCst)
            || self.shut_down.load(std::sync::atomic::Ordering::SeqCst)
        {
            return Seen::Unwanted;
        }
        match server.as_ref() {
            Some(current) if current.held.ended().is_none() => {
                Seen::Running(current.held.client.clone())
            }
            _ => Seen::Gone,
        }
    }

    /// The server's holder record and secret folder, and its record path.
    fn record_path(&self) -> PathBuf {
        crate::holder::record::record_path(&self.holders_dir, held::HOST_ID)
    }

    /// Mark the server Unknown for `why`: degraded by name on health, refused, and no
    /// second server started.
    fn mark_unknown(&self, why: String) -> Value {
        tracing::warn!(target: "opencode2", %why, "the OpenCode 2 server's state is unknown; no second server starts");
        self.health_for(Some(format!("OpenCode 2 server unknown: {why}")));
        *self.adoption.lock().unwrap() = Adoption::Unknown(why.clone());
        refusal("host_unknown", why)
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

    /// Reach a server into `server`, which holds none, by what its holder record says
    /// ([`crate::holder::classify`]): adopt a Live server once it serves; record that the
    /// runs of a Gone one end by its recorded reason, or of one whose holder reports its end
    /// by that `exit` ([`ending`]), and start a new server once its holder is gone, through
    /// which those runs then end ([`Self::hand_out`]); leave an Unknown one unreached, named
    /// on health, with no second server and no signal.
    async fn acquire(&self, server: &mut Option<Server>) -> Result<Reached, Value> {
        use crate::holder::classify::{classify, Classification};
        use crate::runner::held_ends::{reason_of, HOLDER_LOST};
        // While a caller ends an ended server's runs and waits for its holder to exit,
        // nobody asks that holder again: on its way out it may not answer, which would
        // read as Unknown.
        if let Some(wait) = self.ending_open() {
            return Ok(wait);
        }
        let generation = self.generation.load(std::sync::atomic::Ordering::SeqCst);
        // A server whose plugin isn't this build's is stopped through its holder and
        // launched fresh with this build's plugin. Only it: no other host is touched.
        if let Ok(Some(found)) = crate::holder::record::read_record(&self.record_path()) {
            if let (crate::holder::record::Absence::NotProven(_), Some(why)) = (
                crate::holder::record::absence(&found),
                crate::holder::client::to_replace(&self.compat(), &found),
            ) {
                return self.replace(found, why, generation).await;
            }
        }
        let found = classify(
            &self.holders_dir,
            &self.record_path(),
            generation,
            self.waits().0,
            self.events.0.clone(),
            Some(self.plugin_answerer()),
            &self.compat(),
        )
        .await;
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
                self.record_ending(holder, reason)?;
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
        let attached = held::Held::from_attached(attached)
            .map_err(|why| self.mark_unknown(format!("its holder {holder}: {why}")))?;
        // Adopted only once it serves. A holder that answers may hold a server that never
        // announced its listener (its keeper stopped between recording it and starting
        // it) or doesn't answer: it stays Unknown, and no second server starts. The
        // attachment closes with this answer.
        let wait = self.waits().0;
        let probe = tokio::time::timeout(wait, attached.client.get_bytes("/api/info")).await;
        if !matches!(probe, Ok(Ok(_))) {
            let why = match probe {
                Ok(Err(error)) => error.to_string(),
                _ => format!("no answer within {wait:?}"),
            };
            return Err(
                self.mark_unknown(format!("the server its holder keeps isn't serving: {why}"))
            );
        }
        tracing::info!(target: "opencode2", holder,
            "adopted the OpenCode 2 server an earlier module instance left under its holder");
        Ok(Reached::Client(self.attached(server, attached)))
    }

    /// Stop the server `found` names, whose plugin isn't this build's (`why`), through its
    /// holder, attached at `generation` only for that; then its runs are recorded to end
    /// `plugin_replaced` ([`ending`]), and the next reach launches a fresh server once the
    /// record reads Gone. A holder that
    /// can't be reached, or a server not proven gone after its stop, leaves the server
    /// Unknown, its runs open, and the watcher asks again.
    async fn replace(
        &self,
        found: crate::holder::record::HolderRecord,
        why: String,
        generation: u64,
    ) -> Result<Reached, Value> {
        let holder = found.holder.identity.clone();
        let attached = crate::holder::attached::Attached::attach_to_replace(
            &self.holders_dir,
            &found,
            generation,
            self.waits().0,
            &self.compat(),
        )
        .await
        .map_err(|error| {
            self.mark_unknown(format!(
                "its server is to be replaced ({why}), but its holder can't be reached to stop it: {error}"
            ))
        })?;
        tracing::warn!(target: "opencode2", holder = holder.pid, %why,
            "the OpenCode 2 server runs a plugin this build doesn't serve; it alone is stopped through its holder and started fresh");
        if attached.ended().is_none() {
            if let Err(error) = attached.stop("replaced").await {
                tracing::warn!(target: "opencode2", %error, "the replaced OpenCode 2 server's holder refused its stop");
            }
            let _ = attached.end(STOP_WITHIN).await;
        }
        drop(attached);
        #[cfg(test)]
        if let Some(seam) = self.seams.after_replace_stop.get() {
            seam().await;
        }
        if let Err(unproven) = self.gone_within(self.stop_within()).await {
            return Err(self.mark_unknown(format!(
                "its server, to be replaced ({why}), {unproven} after its stop"
            )));
        }
        self.mark_known();
        self.record_ending(&holder, crate::runner::held_ends::PLUGIN_REPLACED)?;
        Ok(Reached::Again)
    }

    /// Wait, for at most `within`, until the server's holder record reads Gone or there is
    /// none: only then may a fresh server start. `Err` says why that isn't proven. A record
    /// that can't be read proves nothing about the server it names, so the wait goes on. No
    /// record is gone: a holder never removes its record, and a launch with no record is
    /// what a start with none does anyway.
    async fn gone_within(&self, within: std::time::Duration) -> Result<(), String> {
        let path = self.record_path();
        let deadline = tokio::time::Instant::now() + within;
        loop {
            let unproven = match crate::holder::record::read_record(&path) {
                Ok(Some(record))
                    if crate::holder::record::absence(&record)
                        == crate::holder::record::Absence::Gone =>
                {
                    return Ok(())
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
        *server = Some(Server { held });
        self.note_handed(&handed);
        // The sign-ins of the server's last launch, which its holder kept; a launch that
        // follows sets its own. Health reads them without waiting on the server's lock.
        *self
            .login_outcomes
            .lock()
            .unwrap_or_else(|p| p.into_inner()) =
            launcher::recorded_login_outcomes(&self.state_dir).into();
        self.mark_known();
        if let Some(runner) = self
            .runner
            .get()
            .and_then(std::sync::Weak::upgrade)
            .filter(|_| !ending)
        {
            runner.host_ready();
        }
        client
    }

    /// Start a new server into `server`, which holds none, through a new holder, and
    /// attach to it at `generation` once it is ready.
    async fn launch(
        &self,
        server: &mut Option<Server>,
        generation: u64,
    ) -> Result<Arc<Client>, Value> {
        #[cfg(test)]
        if let Some(seam) = self.seams.launch.get() {
            return seam();
        }
        let unavailable = |error: &dyn std::fmt::Display| {
            tracing::warn!(target: "opencode2", %error, "the OpenCode 2 server did not start");
            refusal("host_unavailable", error)
        };
        // A failure of the server itself (its version, its configuration, a missing
        // executable) answers its own code, as [`start_failure`] names it.
        let failed = |error: launcher::HostError| {
            tracing::warn!(target: "opencode2", %error, "the OpenCode 2 server did not start");
            refusal(start_failure(&error, &self.config.executable), error)
        };
        let mut providers = self.config.providers.clone();
        if !providers.is_object() {
            providers = json!({});
        }
        // The launcher creates the server's folder itself on a first start, and resumes
        // the database inside it after that.
        let resume = self.state_dir.exists();
        let host = self.host_config();
        let bridge = launcher::BridgeLaunch {
            resume_session: None,
            system: None,
            plugin: self.config.plugin.clone(),
            // The holder sets the plugin's link: its own listener and token.
            url: String::new(),
            token: String::new(),
            providers,
            native_tools: false,
            disabled_builtins: BUILTINS
                .iter()
                .map(|name| format!("opencode.tool.{name}"))
                .collect(),
            own_compaction: true,
        };
        let prepared = launcher::prepare_held(host, bridge, resume)
            .await
            .map_err(failed)?;
        // What a later build compares before it keeps this server across a restart.
        let digests = launch_digests(&self.config, self.vault_relay.get().is_some())
            .map_err(|error| unavailable(&format!("the server's digests: {error}")))?;
        let spec = crate::holder::LaunchSpec {
            host_id: held::HOST_ID.into(),
            kind: HARNESS.into(),
            program: prepared.executable.clone(),
            args: prepared.arguments.clone(),
            env: prepared.env.clone(),
            env_clear: true,
            cwd: Some(prepared.cwd.clone()),
            launch_digest: digests.launch,
            digest_algorithm: Some(digests.algorithm),
            plugin: crate::holder::record::PluginEntry {
                path: Some(prepared.plugin_dir.clone()),
                digest: digests.plugin,
                protocols_in_use: [plugin_protocol()].into_iter().collect(),
            },
            pi: None,
            plugin_link: Some(crate::holder::plugin::PluginLink {
                url_variable: launcher::BRIDGE_URL_VARIABLE.into(),
                token_variable: String::new(),
                token_fd_variable: Some(launcher::BRIDGE_TOKEN_FD_VARIABLE.into()),
                withhold_token: false,
            }),
            control: Some(crate::holder::host_calls::ControlSpec {
                username: launcher::SERVER_USERNAME.into(),
                password_variable: launcher::PASSWORD_VARIABLE.into(),
                events_path: Some(launcher::EVENTS_PATH.into()),
            }),
            inventory: Some(crate::holder::process::InventorySpec {
                path: prepared.inventory_path.clone(),
                record: prepared.inventory_record.clone(),
            }),
            rpc: false,
            term_grace: Some(TERM_GRACE),
            stderr: None,
        };
        let image = crate::holder::image().map_err(|error| unavailable(&error))?;
        let data = self.data_root.clone();
        let launched =
            tokio::task::spawn_blocking(move || crate::holder::launch(&data, &image, &spec))
                .await
                .map_err(|error| unavailable(&error))?;
        let launched = match launched {
            Ok(launched) => launched,
            Err(crate::holder::LaunchError::Held(roles)) => {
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
                #[cfg(test)]
                if let Ok(status) = _status {
                    HOLDER_EXITS.lock().unwrap().push((child.id(), status));
                }
            });
        // The holder records its server before letting it run.
        let deadline = tokio::time::Instant::now() + launcher::STARTUP_BUDGET;
        let record = loop {
            match crate::holder::record::read_record(&self.record_path()) {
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
            &self.holders_dir,
            &record,
            generation,
            self.waits().0,
            self.events.0.clone(),
            Some(self.plugin_answerer()),
            &self.compat(),
        )
        .await
        .map_err(|error| unavailable(&error))?;
        let launched_pid = record.host.as_ref().map_or(0, |host| host.identity.pid);
        let client = attached.client.clone();
        let ready = launcher::held_ready(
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
        )
        .await;
        if let Err(error) = ready {
            // Never admitted: its holder stops it, and the next start finds its record.
            let _ = attached.stop("readiness_failed").await;
            return Err(failed(error));
        }
        let client = self.attached(server, attached);
        *self
            .login_outcomes
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = prepared.login_outcomes.into();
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

    /// While `failing`, every ending of an ended server's runs fails for the module
    /// instances whose holders live in `holders_dir`, as for an instance that dies after
    /// reaching the next server and before those runs end. Set before the instance starts:
    /// its start reaches the server.
    #[cfg(test)]
    pub(crate) fn fail_endings_for_test(holders_dir: &std::path::Path, failing: bool) {
        let mut failing_endings = FAILING_ENDINGS.lock().unwrap();
        if failing {
            failing_endings.insert(holders_dir.to_owned());
        } else {
            failing_endings.remove(holders_dir);
        }
    }

    /// Stop the server and start a new one, which runs the logins again. Dropping the
    /// attachment would leave the server to its holder, so it is stopped through the
    /// holder as a shutdown stops it.
    #[cfg(test)]
    pub(crate) async fn restart_server(&self) -> Result<(), Value> {
        let mut server = self.server.lock().await;
        if let Some(current) = server.take() {
            self.stop_held(current).await;
        }
        publish_endpoint(&self.server_key(), None);
        let generation = self.generation.load(std::sync::atomic::Ordering::SeqCst);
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
            .iter()
            .find(|(_, attached)| attached.session.0 == native)
            .map(|(key, attached)| (key.clone(), attached.reference.clone()))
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

    /// The running server's client, if the server is up, without starting it.
    pub(crate) async fn running_client(&self) -> Option<Arc<Client>> {
        self.server
            .lock()
            .await
            .as_ref()
            .filter(|server| server.held.ended().is_none())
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

    /// Fork answers on this server's sessions.
    pub(crate) fn forks(&self) -> &Arc<crate::runner::fork::Forks> {
        &self.forks
    }

    /// The server's client for a fork's work, starting the server if it isn't up.
    pub(crate) async fn fork_client(&self) -> Result<Arc<Client>, Value> {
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
        let mut server = self.server.lock().await;
        *self.adoption.lock().unwrap() = Adoption::NotClassified;
        self.shut_down
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.wanted
            .store(false, std::sync::atomic::Ordering::SeqCst);
        if let Some(current) = server.take() {
            self.stop_held(current).await;
        }
        publish_endpoint(&self.server_key(), None);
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
        let path = self.record_path();
        let deadline = tokio::time::Instant::now() + self.stop_within();
        loop {
            match crate::holder::record::read_record(&path) {
                Ok(Some(record))
                    if crate::holder::record::absence(&record)
                        != crate::holder::record::Absence::Gone => {}
                Ok(_) => return,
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
    fn stop_within(&self) -> std::time::Duration {
        #[cfg(test)]
        if let Some(within) = self.seams.stop_within.get() {
            return *within;
        }
        STOP_WITHIN
    }
}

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

/// OpenCode 2's built-in tools, every one removed from the server: a session is offered
/// only the tools its plan names, which run in the module.
/// The ids are OpenCode 2.3.0's `opencode.tool.*` plugins. `artifact` registers its tools
/// only under an experimental flag, and is removed so a flag set later can't add them.
/// Code Mode's `execute` tool is no plugin and can't be removed this way; the plugin's
/// tool gate refuses it like any other tool its plan doesn't name.
pub const BUILTINS: &[&str] = &[
    "artifact",
    "edit",
    "glob",
    "grep",
    "image-generate",
    "patch",
    "question",
    "read",
    "schedule",
    "shell",
    "skill",
    "subagent",
    "todo",
    "webfetch",
    "websearch",
    "write",
];

/// A session id OpenCode 2 accepts (`ses` followed by anything), derived from the launch's
/// open id so a retried launch finds the session the first attempt created.
fn session_id(open_id: &uuid::Uuid) -> String {
    format!("ses_{}", open_id.simple())
}

/// A message id in OpenCode 2's own form (`msg_` and its ascending id): six bytes of
/// time and counter as hex, then fourteen random base-62 characters.
pub(crate) fn message_id() -> String {
    use rand::RngCore;
    static LAST: Mutex<(u64, u64)> = Mutex::new((0, 0));
    let now = crate::now().0;
    let counter = {
        let mut last = LAST.lock().unwrap_or_else(|p| p.into_inner());
        if last.0 != now {
            *last = (now, 0);
        }
        last.1 += 1;
        last.1
    };
    let value = now.wrapping_mul(0x1000).wrapping_add(counter);
    let time: String = (0..6)
        .map(|index| format!("{:02x}", (value >> (40 - 8 * index)) & 0xff))
        .collect();
    const CHARS: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut bytes = [0u8; 14];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    let random: String = bytes
        .iter()
        .map(|byte| CHARS[usize::from(*byte) % 62] as char)
        .collect();
    format!("msg_{time}{random}")
}

/// The agent every session on the shared server runs under: OpenCode 2's default
/// (`core/src/agent.ts` `defaultID`, 2.2.3). The plugin replaces its system text and tools
/// with the plan's on every request, so its own instructions never reach the model.
const DEFAULT_AGENT: &str = "build";

fn model_ref(model: Option<&OpenModel>, variant: Option<&str>) -> Option<Value> {
    let model = model?;
    let mut reference = json!({"providerID": model.provider, "id": model.id});
    if let Some(variant) = variant {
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

#[async_trait]
impl Host for Opencode2Host {
    fn starts_sessions(&self) -> bool {
        true
    }
    fn opencode2(&self) -> Option<&Opencode2Host> {
        Some(self)
    }
    #[allow(private_interfaces)]
    fn fork_host(&self) -> Option<&dyn crate::runner::fork::ForkHost> {
        Some(self)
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
            no_tools: true,
            max_output_tokens: true,
            max_steps: true,
        }
    }
    fn reinstalls_in_place(&self) -> bool {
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
            crate::holder::record::read_record(&self.record_path())
                .ok()
                .flatten()
                .and_then(|record| record.host.map(|host| host.identity))
        })
    }

    fn held_classification(&self, _key: &str) -> crate::runner::host::HeldClassification {
        use crate::runner::host::HeldClassification;
        match &*self.adoption.lock().unwrap() {
            Adoption::Attached => HeldClassification::Attached,
            Adoption::Unknown(_) => HeldClassification::Unknown,
            Adoption::NotClassified => HeldClassification::NotClassified,
        }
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
        let client = self
            .running_client()
            .await
            .ok_or("the server isn't running")?;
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
        client
            .compact(&session.0, id)
            .await
            .map(drop)
            .map_err(|error| {
                self.input_failed(&session.0, id, &error);
                format!("{error:?}")
            })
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

    /// A model the server lists for `directory` can be selected there: the server lists
    /// only models of providers its configuration enables. Its wire API follows the
    /// provider, as the routing pairs this runner declares do (`wire::OPENCODE2_PAIRS`).
    /// A list that couldn't be read says nothing about the model: the caller is told the
    /// models are unknown for now, never that this one can't be selected.
    async fn model_route(
        &self,
        model: &OpenModel,
        directory: &str,
    ) -> Result<Option<String>, crate::runner::host::ModelsUnknown> {
        if self.listed_limits(model, directory).await?.is_none() {
            return Ok(None);
        }
        Ok(Some(
            match model.provider.as_str() {
                "anthropic" => "anthropic.messages",
                "openai" => "openai.chatgpt_responses",
                // antigravity-auth serves the `google` provider through Code Assist.
                "google" => "google.code_assist",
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
        client
            .request(
                "DELETE",
                &format!("/api/session/{}/inbox/{message}", session.0),
                None,
            )
            .await
            .ok()?;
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
        if withdraw_parked(&client, &session.0, message)
            .await?
            .ok_or("session_gone")?
        {
            tracing::info!(target: "opencode2", session = %session.0, %message, "withdrew a handed prompt the server never ran");
        }
        Ok(())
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
            provider: model["providerID"].as_str()?.to_owned(),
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

    async fn launch(
        &self,
        key: &str,
        launch: &Launch,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value> {
        let client = self.client().await?;
        // A session started for a head (`harness.host_start`) keeps the id its owner
        // chose; any other gets one derived from its launch, so a retried launch finds it.
        // Either way a session the server doesn't hold yet is created under that id.
        let native = launch
            .native_id
            .clone()
            .unwrap_or_else(|| NativeSessionId(session_id(&launch.open_id)));
        let existing = client
            .session(&native.0)
            .await
            .map_err(|error| refusal("host_unavailable", error))?;
        let model = model_ref(launch.model.as_ref(), launch.variant.as_deref());
        let created = existing.is_none();
        match existing {
            None => {
                client
                    .create_session(&native.0, &launch.project_root, model)
                    .await
                    .map_err(|error| refusal("host_unavailable", error))?;
            }
            // A session the server already holds (a head moved in from another OpenCode)
            // keeps the agent and model it ran under there. The sealed server has only its
            // default agent, and refuses every prompt under any other one, so the session
            // is put on that agent and on the launch's model, as a new session would be.
            Some(info) => {
                if info["agent"] != DEFAULT_AGENT {
                    client
                        .switch_agent(&native.0, DEFAULT_AGENT)
                        .await
                        .map_err(|error| refusal("host_unavailable", error))?;
                }
                if let Some(model) = model.filter(|model| !same_model(&info["model"], model)) {
                    client
                        .switch_model(&native.0, model)
                        .await
                        .map_err(|error| refusal("host_unavailable", error))?;
                }
            }
        }
        self.attached.lock().unwrap().insert(
            key.into(),
            Attached {
                session: SessionId(native.0.clone()),
                reference: launch.session_ref.clone(),
                directory: launch.project_root.clone(),
            },
        );
        Ok(Launched {
            session: SessionHandle {
                id: SessionId(native.0.clone()),
                native_id: native.clone(),
                host: HostHandle {
                    id: HostId("opencode2-server".into()),
                    harness: HarnessIdentity::Opencode2,
                },
            },
            registrations: Vec::new(),
            model: launch.model.clone(),
            content: Some(ContentLocator::Opencode2 {
                session: native.0,
                server: self.server_key(),
            }),
            created,
        })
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

    /// Accept, choose and record the message id, hand over, then post. The id is
    /// recorded before posting, so a reply lost in transit leaves a receipt whose message
    /// the session's history settles.
    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError> {
        let session = self
            .session(key)
            .filter(|session| *session == request.session)
            .ok_or(DeliverError::SessionGone)?;
        #[cfg(test)]
        crate::runner::host::pause_admission(&request.delivery_id.0).await;
        let client = self
            .client()
            .await
            .map_err(|_| DeliverError::TransportUnavailable)?;
        // A delivery that starts a run names the model it runs under. OpenCode 2 keeps the
        // model on the session and switches it for every later provider turn, a running
        // one included. So a delivery whose model differs from the session's waits in the
        // ledger while a turn runs (the runner offers it again once the session is idle),
        // and is otherwise switched first. A failed read or switch hands nothing over, and
        // the runner retries.
        if let Some(model) = &request.model {
            let reference = model_ref(
                Some(&OpenModel {
                    provider: model.provider.clone(),
                    id: model.model.clone(),
                }),
                model.variant.as_deref(),
            )
            .expect("a model reference");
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
                if let Err(error) = client.switch_model(&session.0, reference).await {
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
        match client.prompt(&session.0, body).await {
            Ok(_) => Ok(receipt),
            // Its holder proved the prompt never reached the server: it can never land.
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
                tracing::warn!(target: "opencode2", delivery = %id.0, blocking = ?not_sent.blocking,
                    "a delivery's post never reached the server; it is recorded as not sent");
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
                tracing::warn!(target: "opencode2", %error, delivery = %id.0, "a delivery's post had no answer; its message settles it");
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

    /// The shared server keeps running for its other sessions; only the session's
    /// attachment ends here, with what the host kept in memory for it.
    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        self.detach(key, session).await;
        Ok(())
    }

    async fn delete(&self, key: &str, session: &SessionId) -> bool {
        self.detach(key, session).await;
        match self.client().await {
            Ok(client) => client.remove(&session.0).await.is_ok(),
            Err(_) => false,
        }
    }

    /// The server's own export of the session (`/api/experimental/session/:id/export`),
    /// written byte for byte as the server sent it, so the importer reads exactly what
    /// OpenCode 2 projects. Its `messages` list is what the answer counts. An export that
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
        let messages = listed.messages.len() as u64;
        drop(listed);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_sign_ins_degrade_health_until_an_all_good_start() {
        let root = crate::tests::scratch::scratch("sign-in-health");
        let (_, ledger) = crate::tests::open(&root.join("store.db"));
        let host = Arc::new(Opencode2Host::new(
            ledger,
            Config {
                executable: root.join("opencode"),
                plugin: root.join("plugin"),
                providers: json!({}),
                hosts: Hosts::default(),
            },
            &root,
        ));
        let health = crate::health::Health::default();
        health.storage(None);
        health.connected(true);
        health.opencode2(&host);
        assert_eq!(health.report().0, subc_protocol::session::HealthStatus::Ok);
        let outcome = |plugin: Option<&str>, provider: &str, method: &str, signed_in| {
            launcher::LoginOutcome {
                plugin: plugin.map(str::to_owned),
                provider: provider.into(),
                method: method.into(),
                signed_in,
                reason: (!signed_in).then_some("login_exited"),
                exit_status: Some(if signed_in { 0 } else { 7 }),
            }
        };
        *host.login_outcomes.lock().unwrap() = Arc::from([
            outcome(
                Some("antigravity-auth"),
                "google",
                "antigravity-vault",
                false,
            ),
            outcome(Some("openai-auth"), "openai", "vault", false),
            outcome(Some("anthropic-auth"), "anthropic", "vault", true),
            outcome(None, "custom", "headless", false),
        ]);
        let (status, reason, metrics) = health.report();
        assert_eq!(status, subc_protocol::session::HealthStatus::Degraded);
        let expected = "auth plugin antigravity-auth failed to sign in (google, antigravity-vault) on the OpenCode 2 server; auth plugin openai-auth failed to sign in (openai, vault) on the OpenCode 2 server; auth plugin (unspecified) failed to sign in (custom, headless) on the OpenCode 2 server";
        assert_eq!(reason.as_deref(), Some(expected));
        assert_eq!(
            metrics["components"]["opencode_sign_in"],
            json!({"ready":false,"reason":expected})
        );
        health.host(Some("server restarting".into()));
        assert_eq!(health.report().1.as_deref(), Some("server restarting"));
        assert_eq!(
            health.report().2["components"]["opencode_sign_in"]["reason"],
            expected
        );
        health.host(None);
        *host.login_outcomes.lock().unwrap() = Arc::from([
            outcome(
                Some("antigravity-auth"),
                "google",
                "antigravity-vault",
                true,
            ),
            outcome(Some("openai-auth"), "openai", "vault", true),
        ]);
        let (status, reason, metrics) = health.report();
        assert_eq!(status, subc_protocol::session::HealthStatus::Ok);
        assert_eq!(reason, None);
        assert_eq!(
            metrics["components"]["opencode_sign_in"],
            json!({"ready":true,"reason":null})
        );
        assert!(!host.state_dir.exists(), "health must not start a server");
    }

    #[test]
    fn login_config_keeps_validated_optional_plugin_names() {
        let hosts: Hosts = serde_json::from_value(json!({"logins":[
            {"provider":"google","method":"vault","plugin":"antigravity-auth"},
            {"provider":"custom","method":"headless"}
        ]}))
        .unwrap();
        assert_eq!(hosts.logins[0].plugin.as_deref(), Some("antigravity-auth"));
        assert_eq!(hosts.logins[1].plugin, None);
        assert!(serde_json::from_value::<Hosts>(
            json!({"logins":[{"provider":"a","method":"vault","plugin":"unknown"}]})
        )
        .is_err());
    }

    #[tokio::test]
    async fn adoption_classification_follows_lifecycle_and_not_server_lock_contention() {
        use crate::runner::host::{HeldClassification, Host};
        let root = tempfile::tempdir().unwrap();
        let (_, ledger) = crate::tests::open(&root.path().join("store.db"));
        let host = Opencode2Host::new(
            ledger,
            Config {
                executable: root.path().join("opencode"),
                plugin: root.path().join("plugin"),
                providers: json!({}),
                hosts: Default::default(),
            },
            root.path(),
        );
        assert_eq!(
            host.held_classification("s"),
            HeldClassification::NotClassified
        );
        let mut server = host.server.lock().await;
        host.mark_unknown("holder did not answer".into());
        assert_eq!(host.held_classification("s"), HeldClassification::Unknown);
        assert_eq!(host.unknown().as_deref(), Some("holder did not answer"));
        // A proven absence permits lazy launch, just as an answering attachment does.
        host.mark_known();
        assert_eq!(host.held_classification("s"), HeldClassification::Attached);
        assert_eq!(host.unknown(), None);
        assert!(host.server.try_lock().is_err());
        assert_eq!(
            host.held_classification("another session"),
            HeldClassification::Attached
        );
        host.stop_server(&mut server);
        assert_eq!(
            host.held_classification("s"),
            HeldClassification::NotClassified
        );
        host.mark_known();
        assert_eq!(host.held_classification("s"), HeldClassification::Attached);
        drop(server);
        host.release().await;
        assert_eq!(
            host.held_classification("s"),
            HeldClassification::NotClassified
        );
    }

    fn row(id: &str, text: &str) -> Value {
        json!({"id": id, "type": "user", "text": text})
    }

    /// A model is reported unselectable only from a model list the server answered. When
    /// the list can't be read (here the server is Unknown, so no client is handed out; a
    /// server too busy to answer within the read's budget fails the same way), the answer
    /// is that the models are unknown for now, which a send is refused as retryable, not
    /// as naming a model the host can't select. A model learned from an earlier read
    /// still routes without a read.
    #[tokio::test]
    async fn a_model_list_that_cant_be_read_leaves_the_model_unknown_not_unselectable() {
        use crate::runner::host::Host;
        let root = tempfile::tempdir().unwrap();
        let (_, ledger) = crate::tests::open(&root.path().join("store.db"));
        let host = Opencode2Host::new(
            ledger,
            Config {
                executable: root.path().join("opencode"),
                plugin: root.path().join("plugin"),
                providers: json!({}),
                hosts: Default::default(),
            },
            root.path(),
        );
        host.mark_unknown("holder did not answer".into());
        let model = OpenModel {
            provider: "anthropic".into(),
            id: "claude-opus-5".into(),
        };
        let route = host.model_route(&model, "/work").await;
        assert!(
            route.is_err(),
            "a model list that couldn't be read answered {:?}, as if the server had listed it or not",
            route.ok()
        );
        host.limits.lock().unwrap().insert(
            (model.provider.clone(), model.id.clone()),
            (200_000, 32_000),
        );
        assert_eq!(
            host.model_route(&model, "/work")
                .await
                .ok()
                .flatten()
                .as_deref(),
            Some("anthropic.messages")
        );
    }

    /// A dead holder's runs end once, by the one caller that claimed the ending, through the
    /// next server, which is reached first and handed to no caller until those runs have
    /// ended. A second caller that finds the holder gone meanwhile waits for that ending
    /// rather than ending the runs again: a second, late ending would end the runs begun on
    /// the next server, since ending a held host's runs ends every live OpenCode 2 run.
    #[tokio::test]
    async fn a_dead_holders_runs_end_once_and_spare_the_next_servers_runs() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let root = tempfile::tempdir().unwrap();
        let (_, ledger) = crate::tests::open(&root.path().join("store.db"));
        let host = Arc::new(Opencode2Host::new(
            ledger,
            Config {
                executable: root.path().join("opencode"),
                plugin: root.path().join("plugin"),
                providers: json!({}),
                hosts: Default::default(),
            },
            root.path(),
        ));
        // The server's holder record names a holder that has exited: Gone.
        let mut exited = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let identity = thalamus_harness::process_identity::read_identity(exited.id())
            .unwrap()
            .unwrap();
        exited.kill().unwrap();
        exited.wait().unwrap();
        let record = crate::holder::record::HolderRecord {
            version: crate::holder::record::RECORD_VERSION,
            host_id: held::HOST_ID.into(),
            holder: crate::holder::record::HolderEntry {
                identity,
                exe_digest: "sha256:aa".into(),
                protocol: crate::holder::protocol::HOLDER_PROTOCOL.into(),
            },
            keeper: None,
            host: None,
            control_endpoint: "127.0.0.1:1".into(),
            launch_digest: String::new(),
            digest_algorithm: None,
            plugin: crate::holder::record::PluginEntry::default(),
            highest_generation: 0,
            instance: None,
            pi: None,
            pin: "/proc/self/exe".into(),
            stopped: false,
            exit_reason: None,
            exit_status: None,
        };
        std::fs::create_dir_all(&host.holders_dir).unwrap();
        crate::holder::record::write_record(&host.record_path(), &record).unwrap();

        // The runs on the servers, by name: live or ended.
        let runs = Arc::new(Mutex::new(BTreeMap::<&str, bool>::from([(
            "on the dead server",
            true,
        )])));
        let ends = Arc::new(AtomicUsize::new(0));
        let launches = Arc::new(AtomicUsize::new(0));
        let (entered, entered_seen) = tokio::sync::oneshot::channel::<()>();
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let first = Mutex::new(Some((entered, released)));
        let seam_runs = runs.clone();
        let seam_ends = ends.clone();
        let set = host.seams.end_runs.set(Box::new(move |_reason| {
            let runs = seam_runs.clone();
            let ends = seam_ends.clone();
            // The first ending is held at its start until the test lets it go.
            let first = first.lock().unwrap().take();
            Box::pin(async move {
                ends.fetch_add(1, SeqCst);
                if let Some((entered, released)) = first {
                    let _ = entered.send(());
                    let _ = released.await;
                }
                // As ending a held host's runs does: every run live now ends.
                for live in runs.lock().unwrap().values_mut() {
                    *live = false;
                }
                Ok(())
            })
        }));
        assert!(set.is_ok());
        let seam_launches = launches.clone();
        let set = host.seams.launch.set(Box::new(move || {
            seam_launches.fetch_add(1, SeqCst);
            Ok(Arc::new(
                Client::new(thalamus_harness_opencode::http::ServerEndpoint {
                    base_url: "http://127.0.0.1:9/".into(),
                    password: "unused".into(),
                })
                .unwrap(),
            ))
        }));
        assert!(set.is_ok());

        // A caller that gets the server begins a run on it straight away.
        let reach = |host: &Arc<Opencode2Host>, run: &'static str| {
            let host = host.clone();
            let runs = runs.clone();
            tokio::spawn(async move {
                host.client().await.map(|_| {
                    runs.lock().unwrap().insert(run, true);
                })
            })
        };
        let first_caller = reach(&host, "the first caller's");
        tokio::time::timeout(std::time::Duration::from_secs(10), entered_seen)
            .await
            .expect("the first caller never began ending the runs")
            .unwrap();
        let second_caller = reach(&host, "the second caller's");
        // The second caller either waits for the first one's ending, or finishes without.
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while host.seams.waits.load(SeqCst) == 0 && !second_caller.is_finished() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the second caller neither waited nor finished");
        let second_waited = !second_caller.is_finished();
        let launched_during_the_ending = launches.load(SeqCst);
        let recorded_during_the_ending = ending::read(&host.ending_path()).unwrap();
        release.send(()).unwrap();
        first_caller.await.unwrap().unwrap();
        second_caller.await.unwrap().unwrap();
        // A later caller reaches a server again, and ends nothing either.
        reach(&host, "a later caller's").await.unwrap().unwrap();

        assert_eq!(
            *runs.lock().unwrap(),
            BTreeMap::from([
                ("on the dead server", false),
                ("the first caller's", true),
                ("the second caller's", true),
                ("a later caller's", true),
            ]),
            "a run on the next server was ended by the dead holder's ending"
        );
        assert_eq!(ends.load(SeqCst), 1, "the dead holder's runs ended twice");
        assert!(
            second_waited,
            "the second caller didn't wait for the ending"
        );
        // The next server is reached before the dead one's runs end, for the prompts the
        // dead one left waiting to be withdrawn through it, and is handed to no caller
        // until they have ended.
        assert_eq!(
            launched_during_the_ending, 1,
            "the next server wasn't reached first"
        );
        assert_eq!(
            recorded_during_the_ending.map(|ended| ended.holder),
            Some(record.holder.identity.clone()),
            "the dead holder's ending wasn't recorded while its runs were open"
        );
        assert_eq!(ending::read(&host.ending_path()).unwrap(), None);
    }

    /// While the vault relay is switched on, the server and its logins load the vault
    /// accessor plugin from the plugin directory before the auth plugins, whether the relay
    /// started or not. Off, the launch names none and loads only the configured plugins.
    #[test]
    fn the_vault_accessor_plugin_loads_only_while_the_relay_is_on() {
        let host = |label: &str| {
            let root = crate::tests::scratch::scratch(label);
            let (_store, ledger) = crate::tests::open(&root.join("store.db"));
            Opencode2Host::new(
                ledger,
                Config {
                    executable: root.join("opencode"),
                    plugin: root.join("plugin"),
                    providers: json!({}),
                    hosts: Hosts {
                        plugins: vec![root.join("auth")],
                        ..Default::default()
                    },
                },
                &root,
            )
        };
        let off = host("opencode2-accessor-off");
        let launch = off.host_config();
        assert_eq!(launch.vault_accessor, None);
        assert_eq!(launch.plugins, off.config.hosts.plugins);
        for vault in [
            crate::vault_relay::HostVault::Relay(crate::vault_relay::Launch {
                address: "/relay.sock".into(),
                token: "t".repeat(64),
            }),
            crate::vault_relay::HostVault::Unavailable,
        ] {
            let on = host("opencode2-accessor-on");
            on.set_vault_relay(vault.clone());
            let launch = on.host_config();
            assert_eq!(
                launch.vault_accessor,
                Some(on.config.plugin.join("vault-accessor")),
                "{vault:?}"
            );
            assert_eq!(launch.plugins, on.config.hosts.plugins);
        }
    }

    /// A session OpenCode 2.2.3 put on a model with no variant reports it as variant
    /// `default`: that is the model a delivery naming no variant asks for, so nothing is
    /// switched and a busy session doesn't hold the delivery back. Any other difference
    /// is a change.
    #[test]
    fn the_default_variant_is_the_model_without_one() {
        let model = |id: &str| OpenModel {
            provider: "probe".into(),
            id: id.into(),
        };
        let stored = |id: &str, variant: Option<&str>| {
            let mut stored = json!({"providerID": "probe", "id": id});
            if let Some(variant) = variant {
                stored["variant"] = json!(variant);
            }
            stored
        };
        let wanted =
            |id: &str, variant: Option<&str>| model_ref(Some(&model(id)), variant).unwrap();
        for (on, asked) in [
            (stored("blind", Some("default")), wanted("blind", None)),
            (stored("blind", None), wanted("blind", Some("default"))),
            (stored("blind", None), wanted("blind", None)),
            (stored("blind", Some("high")), wanted("blind", Some("high"))),
        ] {
            assert!(same_model(&on, &asked), "{on} and {asked} are one model");
        }
        for (on, asked) in [
            (stored("blind", Some("high")), wanted("blind", None)),
            (
                stored("blind", Some("default")),
                wanted("blind", Some("high")),
            ),
            (stored("probe", Some("default")), wanted("blind", None)),
            (
                json!({"providerID": "other", "id": "blind", "variant": "default"}),
                wanted("blind", None),
            ),
            (Value::Null, wanted("blind", None)),
        ] {
            assert!(!same_model(&on, &asked), "{on} and {asked} differ");
        }
    }

    /// A kept transcript over its own budget of JSON keeps only its newest rows, and when
    /// every kept transcript together takes more memory than the total, the one kept
    /// longest ago goes.
    #[test]
    fn kept_transcripts_stay_within_their_budgets() {
        let one = row("msg_a00", &"x".repeat(80));
        let size = json_size(&one);
        let heap = kept_row_heap(&one);
        let mut transcripts = Transcripts {
            per_session: size * 4,
            total: heap * 10,
            ..Transcripts::default()
        };
        let rows = |session: &str, count: usize| {
            (0..count)
                .map(|n| row(&format!("msg_{session}{n:02}"), &"x".repeat(80)))
                .collect::<Vec<_>>()
        };
        transcripts.keep("ses_a", Held::new(rows("a", 6), true));
        let held = transcripts.take("ses_a").unwrap();
        let ids: Vec<&str> = held.rows.iter().filter_map(|r| r["id"].as_str()).collect();
        assert_eq!(ids, ["msg_a02", "msg_a03", "msg_a04", "msg_a05"]);
        assert!(
            !held.whole,
            "a cut transcript is no longer the whole session"
        );
        assert_eq!(held.bytes, size * 4);
        assert_eq!(held.heap, heap * 4);
        transcripts.keep("ses_a", held);
        transcripts.keep("ses_b", Held::new(rows("b", 4), false));
        // Reading `ses_a` again makes `ses_b` the one kept longest ago.
        let held = transcripts.take("ses_a").unwrap();
        transcripts.keep("ses_a", held);
        transcripts.keep("ses_c", Held::new(rows("c", 4), false));
        assert!(transcripts.held.contains_key("ses_a"));
        assert!(!transcripts.held.contains_key("ses_b"));
        assert!(transcripts.held.contains_key("ses_c"));
        assert_eq!(transcripts.heap, heap * 8);
        assert!(transcripts.heap <= transcripts.total);
    }

    /// A server is taken for hung only once its probes have gone unanswered for the whole
    /// budget, enough of them in a row: a slow answer or two never is, and any answer
    /// starts the count again.
    #[test]
    fn a_server_is_hung_only_after_its_probes_fail_for_the_whole_budget() {
        use std::time::Duration;
        let watch = Watch::default();
        let start = tokio::time::Instant::now();
        let at = |seconds: u64| start + Duration::from_secs(seconds);
        let mut liveness = Liveness::default();
        assert_eq!(
            liveness.probed(true, at(0), &watch),
            Probe::Answered { after: 0 }
        );
        // Silent for less than the budget, however many probes.
        for n in 0..20 {
            assert_eq!(
                liveness.probed(false, at(15 + n * 5), &watch),
                Probe::Missed {
                    missed: n as u32 + 1
                }
            );
        }
        assert_eq!(
            liveness.probed(true, at(130), &watch),
            Probe::Answered { after: 20 }
        );
        // Silent for the budget but too few probes in a row: not yet.
        assert!(matches!(
            liveness.probed(false, at(200), &watch),
            Probe::Missed { missed: 1 }
        ));
        assert!(matches!(
            liveness.probed(false, at(200 + 130), &watch),
            Probe::Missed { missed: 2 }
        ));
        let mut hung = None;
        for n in 3..=watch.hung_probes {
            hung = Some(liveness.probed(false, at(330 + u64::from(n)), &watch));
        }
        assert_eq!(
            hung,
            Some(Probe::Hung {
                silent: Duration::from_secs(130 + u64::from(watch.hung_probes)),
                missed: watch.hung_probes,
            })
        );
    }

    /// Failed starts wait a growing backoff before the next, up to its longest.
    #[test]
    fn failed_server_starts_back_off_to_the_longest_wait() {
        use std::time::Duration;
        let watch = Watch::default();
        let now = tokio::time::Instant::now();
        let mut retry = Retry::default();
        assert!(retry.due(now));
        let waits: Vec<u64> = (0..9)
            .map(|_| retry.failed(now, &watch).as_secs())
            .collect();
        assert_eq!(waits, [1, 2, 4, 8, 16, 32, 60, 60, 60]);
        assert!(!retry.due(now + Duration::from_secs(59)));
        assert!(retry.due(now + Duration::from_secs(60)));
    }

    /// A driver pass's messages become the kept transcript's newest rows: everything after
    /// the survivor is replaced by the pass's finished messages, so new messages are
    /// added, a message the runner doesn't store is taken as the server serves it now,
    /// messages an undo removed go, and a reply still being written waits. A transcript
    /// that doesn't hold the survivor can't take them, and nor can one holding a message
    /// after the survivor that the pass didn't read with no undo to remove it: the server
    /// lists that message before the survivor now, and cutting it would lose it. A message
    /// OpenCode rewrote is taken in place. Each time the sizes add up.
    #[test]
    fn a_kept_transcript_takes_what_a_pass_read() {
        let kept = || {
            Held::new(
                (0..4).map(|n| row(&format!("msg_{n}"), "text")).collect(),
                false,
            )
        };
        let ids = |held: &Held| -> Vec<String> {
            held.rows
                .iter()
                .filter_map(|row| row["id"].as_str().map(str::to_owned))
                .collect()
        };
        let sums_hold = |held: &Held| {
            assert_eq!(held.sizes.len(), held.rows.len());
            assert_eq!(
                held.bytes,
                held.rows.iter().map(|row| json_size(row)).sum::<usize>()
            );
            let heap: usize = held.rows.iter().map(|row| kept_row_heap(row)).sum();
            assert_eq!(held.heap, heap);
        };
        let idle = json!({"id": "msg_3", "type": "idle", "outcome": "done"});
        // Appended after the survivor, the newest row a non-model row the pass reads again.
        let mut held = kept();
        let fresh = [idle.clone(), row("msg_4", "new"), row("msg_5", "newer")];
        assert!(held.passed("msg_2", &fresh, false));
        assert_eq!(
            ids(&held),
            ["msg_0", "msg_1", "msg_2", "msg_3", "msg_4", "msg_5"]
        );
        assert_eq!(*held.rows[3], idle);
        sums_hold(&held);
        // An undo removed the newest two; the survivor is the oldest of them and the next
        // turn's prompt follows it.
        assert!(held.passed("msg_1", &[row("msg_6", "after the undo")], true));
        assert_eq!(ids(&held), ["msg_0", "msg_1", "msg_6"]);
        sums_hold(&held);
        // A reply still being written waits, and so does everything after it.
        let writing = json!({"id": "msg_7", "type": "assistant", "time": {"created": 1}});
        assert!(held.passed("msg_6", &[writing, row("msg_8", "later")], false));
        assert_eq!(ids(&held), ["msg_0", "msg_1", "msg_6"]);
        sums_hold(&held);
        // Nothing new.
        assert!(held.passed("msg_6", &[], false));
        assert_eq!(ids(&held), ["msg_0", "msg_1", "msg_6"]);
        // The server now lists the survivor after the message kept after it, with nothing
        // undone: the pass met the survivor first and never read the other one.
        let mut held = kept();
        assert!(!held.passed("msg_2", &[], false));
        let mut held = kept();
        assert!(!held.passed("msg_2", &[row("msg_4", "new")], false));
        // The survivor is before what is kept (an undo reached past the window's start).
        let mut held = kept();
        assert!(!held.passed("msg_older", &[row("msg_4", "new")], true));
        // A rewritten message is replaced in place; one gone or being written again can't
        // be; one not held needs nothing.
        let mut held = kept();
        assert!(held.rewrite("msg_1", Some(&row("msg_1", "a longer rewritten text"))));
        assert_eq!(*held.rows[1], row("msg_1", "a longer rewritten text"));
        sums_hold(&held);
        assert!(held.rewrite("msg_9", None));
        assert!(!held.rewrite("msg_2", None));
        let writing = json!({"id": "msg_3", "type": "assistant", "time": {"created": 1}});
        assert!(!held.rewrite("msg_3", Some(&writing)));
    }

    /// What a pass read reaches the kept transcript only when it was read under the
    /// event stream's current connection. Once the stream connects again, a transcript
    /// stays only when the driver read what its session missed meanwhile; nothing else
    /// kept before is trusted, fed or not.
    #[tokio::test]
    async fn a_reconnected_event_stream_keeps_only_the_transcripts_whose_missed_changes_were_read()
    {
        let root = crate::tests::scratch::scratch("opencode2-reconnect");
        let (_store, ledger) = crate::tests::open(&root.join("store.db"));
        let host = Opencode2Host::new(
            ledger,
            Config {
                executable: root.join("opencode"),
                plugin: root.join("plugin"),
                providers: json!({}),
                hosts: Default::default(),
            },
            &root,
        );
        let kept = || {
            Held::new(
                (0..3).map(|n| row(&format!("msg_{n}"), "text")).collect(),
                false,
            )
        };
        host.transcripts.lock().await.keep("ses_a", kept());
        host.passed(
            "ses_a",
            Some("msg_2"),
            &[row("msg_3", "new")],
            Some(&[]),
            false,
        )
        .await;
        assert_eq!(host.transcripts.lock().await.held["ses_a"].0.rows.len(), 4);
        // A rewritten message is taken as the server serves it now.
        let rewritten = [("msg_1".to_owned(), Some(row("msg_1", "rewritten")))];
        host.passed("ses_a", Some("msg_3"), &[], Some(&rewritten), false)
            .await;
        assert_eq!(
            *host.transcripts.lock().await.held["ses_a"].0.rows[1],
            row("msg_1", "rewritten")
        );
        // One that couldn't be read drops what is kept.
        host.passed("ses_a", Some("msg_3"), &[], None, false).await;
        assert!(host.transcripts.lock().await.held.is_empty());
        // So does a pass that met no stored message: it can't place what it read.
        host.transcripts.lock().await.keep("ses_a", kept());
        host.passed("ses_a", None, &[row("msg_4", "new")], Some(&[]), false)
            .await;
        assert!(host.transcripts.lock().await.held.is_empty());
        host.transcripts.lock().await.keep("ses_a", kept());
        host.transcripts.lock().await.keep("ses_b", kept());
        // The stream connects again, and the driver read what `ses_a` missed meanwhile but
        // not what `ses_b` did: only `ses_a`'s transcript stays, under the new connection,
        // and a pass feeds it.
        host.events_connected(&["ses_a".to_owned()]).await;
        let transcripts = host.transcripts.lock().await;
        assert_eq!(transcripts.held.keys().collect::<Vec<_>>(), ["ses_a"]);
        assert_eq!(transcripts.held["ses_a"].0.epoch, 1);
        assert_eq!(transcripts.heap, kept().heap);
        assert_eq!(transcripts.epoch, 1);
        drop(transcripts);
        host.passed(
            "ses_a",
            Some("msg_2"),
            &[row("msg_3", "new")],
            Some(&[]),
            false,
        )
        .await;
        assert_eq!(host.transcripts.lock().await.held["ses_a"].0.rows.len(), 4);
        // It connects again, and nothing missed was read: nothing kept before is trusted.
        host.events_connected(&[]).await;
        let transcripts = host.transcripts.lock().await;
        assert!(transcripts.held.is_empty());
        assert_eq!(transcripts.heap, 0);
        assert_eq!(transcripts.epoch, 2);
        drop(transcripts);
        // One read under the connection before (taken out while the stream connected)
        // isn't fed when it comes back, nor kept at the next connection.
        let mut stale = kept();
        stale.epoch = 1;
        host.transcripts.lock().await.keep("ses_a", stale);
        host.passed(
            "ses_a",
            Some("msg_2"),
            &[row("msg_3", "new")],
            Some(&[]),
            false,
        )
        .await;
        assert!(host.transcripts.lock().await.held.is_empty());
        let mut stale = kept();
        stale.epoch = 1;
        host.transcripts.lock().await.keep("ses_a", stale);
        host.events_connected(&["ses_a".to_owned()]).await;
        assert!(host.transcripts.lock().await.held.is_empty());
    }

    /// Stopping or deleting a session drops the transcript the host kept for it.
    #[tokio::test]
    async fn a_stopped_or_deleted_session_leaves_no_kept_transcript() {
        let root = crate::tests::scratch::scratch("opencode2-detach");
        let (_store, ledger) = crate::tests::open(&root.join("store.db"));
        let host = Opencode2Host::new(
            ledger,
            Config {
                executable: root.join("opencode"),
                plugin: root.join("plugin"),
                providers: json!({}),
                hosts: Default::default(),
            },
            &root,
        );
        for (key, native) in [("key_stop", "ses_stopped"), ("key_delete", "ses_deleted")] {
            host.attached.lock().unwrap().insert(
                key.into(),
                Attached {
                    session: SessionId(native.into()),
                    reference: format!("ref-{native}"),
                    directory: root.to_string_lossy().into_owned(),
                },
            );
            host.transcripts
                .lock()
                .await
                .keep(native, Held::new(vec![row("msg_1", "hello")], true));
        }
        Host::stop(&host, "key_stop", &SessionId("ses_stopped".into()))
            .await
            .unwrap();
        // No server runs here, so the delete itself can't reach one; the host forgets
        // the session all the same.
        Host::delete(&host, "key_delete", &SessionId("ses_deleted".into())).await;
        let transcripts = host.transcripts.lock().await;
        assert!(transcripts.held.is_empty(), "{:?}", transcripts.held.keys());
        assert_eq!(transcripts.heap, 0);
    }

    /// A run whose newest prompt opened a turn OpenCode failed itself ends with that
    /// turn's error, read as OpenCode 2 errors are; a turn the driver later reads going on
    /// (or ending otherwise) is no longer reported, and nor is any other session's.
    #[tokio::test]
    async fn a_failed_turn_is_reported_for_the_run_whose_newest_prompt_opened_it() {
        use crate::runner::host::TurnEnding;
        let root = crate::tests::scratch::scratch("opencode2-failed-turns");
        let (_store, ledger) = crate::tests::open(&root.join("store.db"));
        let host = Opencode2Host::new(
            ledger,
            Config {
                executable: root.join("opencode"),
                plugin: root.join("plugin"),
                providers: json!({}),
                hosts: Default::default(),
            },
            &root,
        );
        host.attached.lock().unwrap().insert(
            "key".into(),
            Attached {
                session: SessionId("ses_a".into()),
                reference: "ref-a".into(),
                directory: root.to_string_lossy().into_owned(),
            },
        );
        let session = SessionId("ses_a".into());
        // The answer comes from memory, so the runner asks it under the session's lock.
        assert!(Host::turn_endings_local(&host));
        let ending = |latest: &'static str| {
            let host = &host;
            let session = session.clone();
            async move { Host::local_turn_ending(host, "key", &session, &[], Some(latest)) }
        };
        let error = json!({"type": "unknown", "message": "Cannot send this request"});
        host.turns_ended(
            "ses_a",
            vec![
                (
                    vec!["msg_switch".into(), "msg_prompt".into()],
                    Some(driver::IdleEnding::Failed(error)),
                ),
                (vec!["msg_next".into()], None),
            ],
        );
        let Some(TurnEnding::Failed(failed)) = ending("msg_prompt").await else {
            panic!("the failed turn was not reported");
        };
        assert_eq!(failed.message, "Cannot send this request");
        assert_eq!(failed.class, "permanent");
        assert_eq!(failed.provider_code, "unknown");
        // The runner may read a switch written during the turn as its newest prompt.
        assert!(ending("msg_switch").await.is_some());
        // Asked the other way, the host answers the same.
        assert!(
            Host::turn_ending(&host, "key", &session, &[], Some("msg_prompt"))
                .await
                .is_some()
        );
        assert_eq!(ending("msg_next").await, None);
        assert_eq!(
            Host::turn_ending(
                &host,
                "key",
                &SessionId("ses_b".into()),
                &[],
                Some("msg_prompt")
            )
            .await,
            None
        );
        assert_eq!(
            Host::turn_ending(&host, "key", &session, &[], None).await,
            None
        );
        // A later pass reads the turn going on: it is no failure any more.
        host.turns_ended("ses_a", vec![(vec!["msg_prompt".into()], None)]);
        assert_eq!(ending("msg_prompt").await, None);
        assert!(!host.keeps_ended_turns("ses_a"));
        // A turn OpenCode interrupted is reported interrupted.
        host.turns_ended(
            "ses_a",
            vec![(
                vec!["msg_stopped".into()],
                Some(driver::IdleEnding::Interrupted),
            )],
        );
        assert_eq!(ending("msg_stopped").await, Some(TurnEnding::Interrupted));
        host.turns_ended("ses_a", vec![(vec!["msg_stopped".into()], None)]);
        // Only the newest few are kept.
        let error = json!({"type": "unknown", "message": "failed"});
        host.turns_ended(
            "ses_a",
            (0..ENDED_TURNS_KEPT + 2)
                .map(|n| {
                    (
                        vec![format!("msg_{n}")],
                        Some(driver::IdleEnding::Failed(error.clone())),
                    )
                })
                .collect(),
        );
        assert_eq!(
            host.ended_turns.lock().unwrap()["ses_a"].len(),
            ENDED_TURNS_KEPT
        );
        assert_eq!(ending("msg_0").await, None);
        assert!(ending("msg_9").await.is_some());
        // A session the host forgets leaves nothing kept.
        host.forget("ses_a").await;
        assert!(!host.keeps_ended_turns("ses_a"));
    }

    /// A window of a coding session as OpenCode 2.2.3 stores it, about `bytes` of JSON:
    /// turns of a prompt and four model steps, each step with reasoning, a short text and
    /// one tool call whose output runs from a line to a long file read. Every text is
    /// `shorter` times shorter than a coding session's.
    fn coding_window(bytes: usize, shorter: usize) -> Vec<String> {
        let prose = |seed: usize, len: usize| -> String {
            let words = [
                "the ", "runner ", "reads ", "a ", "file ", "then ", "edits ", "it ",
            ];
            (0..)
                .map(|n| words[(seed + n * 7) % words.len()])
                .flat_map(str::chars)
                .take(len / shorter)
                .collect()
        };
        let outputs = [150, 800, 3_000, 12_000, 400, 25_000, 1_500, 200];
        let mut rows = Vec::new();
        let mut total = 0;
        let mut n = 0usize;
        while total < bytes {
            let row = if n.is_multiple_of(5) {
                json!({"id": format!("msg_{n:026}"), "type": "user",
                    "metadata": {"cortexkit_delivery": {"delivery_id": format!("llmr:{n:064}"),
                        "mode": "idle_start"}},
                    "text": prose(n, 200 + n % 7 * 300), "time": {"created": 1_793_716_614_039u64 + n as u64}})
            } else {
                json!({"agent": "build", "cost": 0.0123, "finish": "tool-calls",
                "id": format!("msg_{n:026}"), "type": "assistant", "rawFinish": "tool_calls",
                "model": {"id": "claude-sonnet-5", "providerID": "anthropic", "variant": "default"},
                "time": {"completed": 1_793_716_614_084u64 + n as u64, "created": 1_793_716_614_064u64,
                    "streamed": 1_793_716_614_077u64},
                "tokens": {"cache": {"read": 120_000, "write": 1_000}, "input": 2_000,
                    "output": 300, "reasoning": 120},
                "content": [
                    {"type": "reasoning", "text": prose(n + 1, 300 + n % 5 * 400),
                        "time": {"created": 1_793_716_614_065u64, "completed": 1_793_716_614_066u64}},
                    {"type": "text", "text": prose(n + 2, 100 + n % 3 * 350)},
                    {"type": "tool", "executed": true, "id": format!("toolu_{n:024}"), "name": "read",
                        "state": {"status": "completed",
                            "input": {"filePath": format!("/project/src/module_{n}.rs"), "offset": 1, "limit": 400},
                            "content": [{"type": "text", "text": prose(n + 3, outputs[n % outputs.len()])}],
                            "metadata": {"truncated": false, "preview": prose(n + 4, 120)},
                            "title": format!("src/module_{n}.rs")},
                        "time": {"completed": 1_793_716_614_082u64, "created": 1_793_716_614_072u64,
                            "ran": 1_793_716_614_076u64}},
                ]})
            };
            let text = row.to_string();
            total += text.len();
            rows.push(text);
            n += 1;
        }
        rows
    }

    /// The test process's resident memory, in bytes, as Linux reports it.
    fn resident_bytes() -> usize {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let kib: usize = status
            .lines()
            .find(|line| line.starts_with("VmRSS"))
            .and_then(|line| line.split_whitespace().nth(1))
            .unwrap()
            .parse()
            .unwrap();
        kib << 10
    }

    /// How much memory a kept transcript really takes, per byte of its JSON and against
    /// [`kept_row_heap`]'s estimate: a session's window, parsed as a page from the server is,
    /// held 16 times over, against the process's resident memory before and after. Two
    /// windows: a coding session's, and one of short messages, whose small objects weigh
    /// more against their text. Run alone (Linux, release mode, `--nocapture`): it starts
    /// a process of its own, where no other test allocates meanwhile.
    #[test]
    #[ignore = "a measurement: Linux, release mode, --nocapture"]
    fn kept_transcript_memory_per_json_byte() {
        const ISOLATED: &str = "THALAMUS_TRANSCRIPT_MEMORY_ISOLATED";
        const TEST: &str = "opencode2::tests::kept_transcript_memory_per_json_byte";
        if std::env::var_os(ISOLATED).is_none() {
            for shape in ["coding", "short"] {
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        TEST,
                        "--nocapture",
                        "--ignored",
                        "--test-threads=1",
                    ])
                    .env(ISOLATED, shape)
                    .output()
                    .unwrap();
                println!("{}", String::from_utf8_lossy(&output.stdout));
                assert!(
                    output.status.success(),
                    "{}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            return;
        }
        const COPIES: usize = 16;
        let shape = std::env::var(ISOLATED).unwrap();
        let texts = coding_window(4 << 20, if shape == "coding" { 1 } else { 20 });
        let encoded: usize = texts.iter().map(String::len).sum();
        let page = format!("{{\"data\":[{}]}}", texts.join(","));
        drop(texts);
        let before = resident_bytes();
        let mut held = Vec::with_capacity(COPIES);
        let (mut counted, mut estimated) = (0, 0);
        for _ in 0..COPIES {
            // As the client reads a page: the reply parsed, its rows cloned out of it.
            let reply: Value = serde_json::from_str(&page).unwrap();
            let rows = reply["data"].as_array().cloned().unwrap();
            drop(reply);
            let kept = Held::new(rows, false);
            counted += kept.bytes;
            estimated += kept.heap;
            held.push(kept);
        }
        let grown = resident_bytes().saturating_sub(before);
        println!(
            "kept transcript memory: shape={shape} messages={} json_bytes={encoded} json_size={} heap_estimate={} copies={COPIES} resident_growth={grown} ratio_to_json_size={:.2} ratio_to_json_bytes={:.2} ratio_to_estimate={:.2}",
            held[0].rows.len(),
            held[0].bytes,
            held[0].heap,
            grown as f64 / counted as f64,
            grown as f64 / (encoded * COPIES) as f64,
            grown as f64 / estimated as f64,
        );
    }
}

/// Which host code each way the OpenCode 2 server can fail to start answers with: an
/// operator fault its own code, everything else `host_unavailable`.
#[cfg(test)]
mod start_failure_tests {
    use super::{launcher::HostError, start_failure};
    use std::io::{Error, ErrorKind};

    #[test]
    fn each_start_failure_answers_its_own_code() {
        let present = std::env::current_exe().unwrap();
        let missing = std::path::Path::new("/nonexistent/opencode-for-a-test");
        let readiness = |cause: HostError| HostError::ReadinessFailed {
            cause: Box::new(cause),
            log_path: "/tmp/startup.log".into(),
        };
        for (error, executable, code) in [
            (
                HostError::VersionRefused("9.9.9".into()),
                present.as_path(),
                "host_version_unsupported",
            ),
            (
                HostError::UnsupportedPlatform,
                present.as_path(),
                "host_platform_unsupported",
            ),
            (
                HostError::InvalidLaunch("a launch rule".into()),
                present.as_path(),
                "host_configuration_invalid",
            ),
            (
                HostError::BridgeInactive("not loaded".into()),
                present.as_path(),
                "host_configuration_invalid",
            ),
            (
                HostError::Io(Error::from(ErrorKind::NotFound)),
                missing,
                "host_executable_missing",
            ),
            // A missing file while the executable is there is some other file, which may
            // come back.
            (
                HostError::Io(Error::from(ErrorKind::NotFound)),
                present.as_path(),
                "host_unavailable",
            ),
            (
                HostError::Io(Error::from(ErrorKind::PermissionDenied)),
                missing,
                "host_unavailable",
            ),
            (
                readiness(HostError::VersionRefused("9.9.9".into())),
                present.as_path(),
                "host_version_unsupported",
            ),
            (
                readiness(HostError::StartupTimeout),
                present.as_path(),
                "host_unavailable",
            ),
            (
                HostError::StartupTimeout,
                present.as_path(),
                "host_unavailable",
            ),
            (
                HostError::ChildExited,
                present.as_path(),
                "host_unavailable",
            ),
            (
                HostError::AuthenticationRejected,
                present.as_path(),
                "host_unavailable",
            ),
            (
                HostError::Health("no answer".into()),
                present.as_path(),
                "host_unavailable",
            ),
            (
                HostError::IdentityMismatch(1),
                present.as_path(),
                "host_unavailable",
            ),
            (
                HostError::InvalidRecord("torn".into()),
                present.as_path(),
                "host_unavailable",
            ),
            (
                HostError::ShutdownTimeout(1),
                present.as_path(),
                "host_unavailable",
            ),
            (
                HostError::Worker("gone".into()),
                present.as_path(),
                "host_unavailable",
            ),
            (
                HostError::BootstrapUnsupported("system".into()),
                present.as_path(),
                "host_unavailable",
            ),
            (
                HostError::ForeignServer {
                    port: 1,
                    launched: 2,
                    answered: Some(3),
                },
                present.as_path(),
                "host_unavailable",
            ),
        ] {
            assert_eq!(start_failure(&error, executable), code, "{error:?}");
        }
    }
}
