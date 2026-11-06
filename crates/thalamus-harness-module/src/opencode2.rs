//! The OpenCode 2 host. The module starts one sealed OpenCode 2 server the first time a
//! session needs it and keeps it for every OpenCode 2 session: each worker and head is a
//! session in its own project folder, so one server serves them all (measured on 2.2.3:
//! nine 5,000-message sessions peak under 1 GB).
//!
//! The module drives sessions over the server's HTTP API: it creates them, posts each
//! delivery under a message id it chooses and records before posting, interrupts and reads
//! them. The plugin it loads into the server attaches each session to the module's head
//! endpoint, which serves the per-request render, the plan's tools and the pre-user hook.
//! The server's own config switches off project config, external skills and every built-in
//! tool, so a session sees only its plan.
use crate::{
    management::{OpenModel, SharedLedger},
    runner::{
        host::{Host, HostState, Launch, Launched, SteerHandoff},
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
use thalamus_harness_opencode::{host as launcher, runner::ServerEndpoint, v2::Client};

pub mod driver;
pub mod endpoint;

/// The harness name OpenCode 2 sessions carry on the wire and in the store.
pub const HARNESS: &str = "opencode2";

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
    /// Auth plugins, their variables and login entries, as for every launched host.
    #[serde(default)]
    pub hosts: crate::opencode::Hosts,
}

fn empty_object() -> Value {
    json!({})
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

/// The running parts of the OpenCode 2 host: its plugin endpoint's listener and the
/// driver that brings finished messages in. Dropping it stops both.
pub struct Running {
    host: Arc<Opencode2Host>,
    _listener: endpoint::Listener,
    _driver: Arc<driver::Driver>,
}

impl Running {
    /// Stop the shared server.
    pub async fn shutdown(&self) {
        self.host.shutdown().await;
    }

    /// Pause the shared server until the guard drops, and its process identity.
    #[cfg(test)]
    pub(crate) async fn pause_server(
        &self,
    ) -> Option<(thalamus_harness_opencode::host::Paused, u32)> {
        let server = self.host.server.lock().await;
        let server = server.as_ref()?;
        let pid = server.handle.record()?.process.pid;
        Some((server.handle.pause()?, pid))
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
        Some(server.as_ref()?.handle.record()?.process.pid)
    }
}

/// Start the plugin endpoint and the driver for `host`. The server itself starts when its
/// first session needs it.
pub async fn start(
    runner: &Arc<crate::runner::Runner>,
    host: Arc<Opencode2Host>,
) -> Result<Running, crate::Error> {
    let endpoint = endpoint::Endpoint::new(runner.clone(), host.clone());
    let token = endpoint.token().to_owned();
    let listener = endpoint::listen(endpoint).await?;
    host.set_link(PluginLink {
        url: listener.url.clone(),
        token,
    });
    let driver = driver::Driver::start(host.clone(), Arc::downgrade(runner));
    let _ = host.driver.set(Arc::downgrade(&driver));
    let _ = host.runner.set(Arc::downgrade(runner));
    // A session's messages are read from the server, so a module that restarts holding
    // sessions starts the server before serving reads, not when a session next runs.
    match runner.holds_live_session(HARNESS) {
        Ok(true) => {
            if let Err(error) = host.start_server().await {
                tracing::warn!(target: "opencode2", %error, "the OpenCode 2 server did not start; reads of its sessions are refused until a session starts it");
            }
        }
        Ok(false) => {}
        Err(error) => {
            tracing::warn!(target: "opencode2", %error, "could not tell whether OpenCode 2 sessions are recorded");
        }
    }
    Ok(Running {
        host,
        _listener: listener,
        _driver: driver,
    })
}

/// Where the plugin reaches the module, set once the head endpoint listens.
pub struct PluginLink {
    pub url: String,
    pub token: String,
}

struct Server {
    handle: launcher::HostHandle,
    client: Arc<Client>,
}

struct Attached {
    session: SessionId,
    /// The runner's reference for the session, which every endpoint route acts on.
    reference: String,
    /// The session's project folder, which decides the models the server offers it.
    directory: String,
}

/// Each running server's endpoint by the server's state folder, for content reads that
/// run outside any async task. A session's content locator names the server it lives on,
/// so a read never reaches another server's sessions.
static ENDPOINTS: OnceLock<RwLock<HashMap<String, ServerEndpoint>>> = OnceLock::new();

/// The endpoint of the running OpenCode 2 server whose state folder is `server`, if it runs.
pub(crate) fn server_endpoint(server: &str) -> Option<ServerEndpoint> {
    ENDPOINTS.get()?.read().ok()?.get(server).cloned()
}

/// Write the running server's address and password owner-only to `path`, replacing the
/// previous server's, so a person can attach a terminal: `OPENCODE_PASSWORD=<password>
/// <executable> --server <url> --session <session>`. A failure is logged; it never stops
/// the server.
fn write_attach(path: &std::path::Path, endpoint: &ServerEndpoint, executable: &std::path::Path) {
    use std::io::Write;
    let body = json!({
        "url": endpoint.base_url,
        "password": endpoint.password,
        "executable": executable,
    });
    let _ = std::fs::remove_file(path);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    // Owner-only where the system has file modes; on Windows the file takes its folder's
    // permissions, which the module's private data folder already restricts.
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let written = options
        .open(path)
        .and_then(|mut file| file.write_all(body.to_string().as_bytes()));
    if let Err(error) = written {
        tracing::warn!(target: "opencode2", %error, "the server's attach file was not written");
    }
}

fn publish_endpoint(server: &str, endpoint: Option<ServerEndpoint>) {
    let mut endpoints = ENDPOINTS
        .get_or_init(|| RwLock::new(HashMap::new()))
        .write()
        .unwrap_or_else(|p| p.into_inner());
    match endpoint {
        Some(endpoint) => endpoints.insert(server.to_owned(), endpoint),
        None => endpoints.remove(server),
    };
}

pub struct Opencode2Host {
    ledger: SharedLedger,
    config: Config,
    /// The server's private HOME, XDG roots and database live here.
    state_dir: PathBuf,
    inventory_dir: PathBuf,
    /// Where the running server's address and password are written, owner-only, so a
    /// person can attach a terminal to a session on it (`opencode --server`).
    attach_file: PathBuf,
    link: OnceLock<PluginLink>,
    /// The driver that brings each session's finished messages into the runner.
    driver: OnceLock<std::sync::Weak<driver::Driver>>,
    server: tokio::sync::Mutex<Option<Server>>,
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
}

/// A session head's `input` facts for a model taking the input kinds `input`, or unknown
/// when the server listed none. Images and PDF documents are the attachment types the
/// prompt carries; other kinds are not inferred.
fn head_input(input: Option<&[String]>) -> Value {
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

/// The most one session's kept transcript takes, in bytes of JSON as [`json_size`] counts
/// them. A window larger than this keeps only its newest messages, and a read reaching
/// further back reads the server again.
const TRANSCRIPT_BYTES: usize = 32 << 20;
/// The most every session's kept transcripts take together. Past it, the transcript read
/// longest ago goes.
const TRANSCRIPTS_BYTES: usize = 128 << 20;

/// A session's finished messages the host keeps between reads, oldest first: the whole
/// session (`whole`), or from the start of the runner's window on, so what a step reads
/// stays bounded by the window.
struct Held {
    rows: Vec<Value>,
    /// Each row's size, as [`json_size`] counts it, and their sum.
    sizes: Vec<usize>,
    bytes: usize,
    whole: bool,
}

impl Held {
    fn new(rows: Vec<Value>, whole: bool) -> Self {
        let sizes: Vec<usize> = rows.iter().map(json_size).collect();
        Self {
            bytes: sizes.iter().sum(),
            rows,
            sizes,
            whole,
        }
    }

    fn extend(&mut self, rows: Vec<Value>) {
        for row in rows {
            let size = json_size(&row);
            self.bytes += size;
            self.sizes.push(size);
            self.rows.push(row);
        }
    }

    /// Drop the rows before `start`.
    fn drop_front(&mut self, start: usize) {
        if start == 0 {
            return;
        }
        self.bytes -= self.sizes[..start].iter().sum::<usize>();
        self.rows.drain(..start);
        self.sizes.drain(..start);
        self.whole = false;
    }
}

/// About how many bytes `value` takes as JSON, counted without encoding it: what a kept
/// transcript is budgeted by.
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

/// Every session's kept transcript, each within `per_session` bytes and all within
/// `total` ([`TRANSCRIPT_BYTES`] and [`TRANSCRIPTS_BYTES`]).
struct Transcripts {
    /// Each session's transcript, with when it was last kept.
    held: BTreeMap<String, (Held, u64)>,
    bytes: usize,
    clock: u64,
    per_session: usize,
    total: usize,
}

impl Default for Transcripts {
    fn default() -> Self {
        Self {
            held: BTreeMap::new(),
            bytes: 0,
            clock: 0,
            per_session: TRANSCRIPT_BYTES,
            total: TRANSCRIPTS_BYTES,
        }
    }
}

impl Transcripts {
    /// Take `native`'s kept transcript out, to read and keep again.
    fn take(&mut self, native: &str) -> Option<Held> {
        let (held, _) = self.held.remove(native)?;
        self.bytes -= held.bytes;
        Some(held)
    }

    /// Keep `held` as `native`'s transcript. One over its budget keeps its newest rows;
    /// when all together are over theirs, the ones kept longest ago go.
    fn keep(&mut self, native: &str, mut held: Held) {
        self.take(native);
        let mut start = 0;
        let mut dropped = 0;
        while held.bytes - dropped > self.per_session {
            dropped += held.sizes[start];
            start += 1;
        }
        held.drop_front(start);
        while self.bytes + held.bytes > self.total {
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
        self.bytes += held.bytes;
        self.held.insert(native.to_owned(), (held, self.clock));
    }
}

/// The finished prefix of `rows`, the session's messages oldest first: everything before
/// the first assistant message still being written, as the runner stores them.
fn finished(rows: Vec<Value>) -> Vec<Value> {
    let end = rows
        .iter()
        .position(|row| row["type"] == "assistant" && !row["time"]["completed"].is_number())
        .unwrap_or(rows.len());
    rows.into_iter().take(end).collect()
}

fn refusal(code: &str, message: impl std::fmt::Display) -> Value {
    json!({"ok": false, "error": code, "message": message.to_string()})
}

impl Opencode2Host {
    /// The key this host's server is known by in content locators: its state folder,
    /// which stays the same across server and module restarts.
    fn server_key(&self) -> String {
        self.state_dir.to_string_lossy().into_owned()
    }

    pub fn new(ledger: SharedLedger, config: Config, root: &std::path::Path) -> Self {
        Self {
            ledger,
            config,
            state_dir: root.join("opencode2-server"),
            inventory_dir: root.join("hosts"),
            attach_file: root.join("opencode2-attach.json"),
            link: OnceLock::new(),
            driver: OnceLock::new(),
            server: tokio::sync::Mutex::new(None),
            attached: Mutex::new(BTreeMap::new()),
            transcripts: tokio::sync::Mutex::new(Transcripts::default()),
            limits: Mutex::new(BTreeMap::new()),
            inputs: Mutex::new(BTreeMap::new()),
            runner: OnceLock::new(),
        }
    }

    /// The context window and output limit the server gives `model` in `directory`.
    async fn limits_in(&self, model: &OpenModel, directory: &str) -> Option<(u64, u64)> {
        let wanted = (model.provider.clone(), model.id.clone());
        if let Some(limits) = self.limits.lock().unwrap().get(&wanted) {
            return Some(*limits);
        }
        self.learn_models(directory).await;
        self.limits.lock().unwrap().get(&wanted).copied()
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
    async fn learn_models(&self, directory: &str) {
        let Ok(client) = self.client().await else {
            return;
        };
        let Ok(models) = client.models(directory).await else {
            return;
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
            .unwrap_or_default())
    }

    /// `native`'s finished messages after message `after`, oldest first (all of them when
    /// `after` is `None`); `None` when `after` isn't in the session any more. The host keeps
    /// what it read, from `after` on, so a later read fetches only messages newer than the
    /// newest it holds. Reading from `after` the first time pages newest first back to it,
    /// never through the session's older history.
    pub(crate) async fn finished_messages_after(
        &self,
        native: &str,
        after: Option<&str>,
    ) -> Result<Option<Vec<Value>>, ReadError> {
        if let Some(mut held) = self.held_messages(native).await? {
            let covers = match after {
                None => held.whole,
                Some(after) => held
                    .rows
                    .iter()
                    .any(|row| row["id"].as_str() == Some(after)),
            };
            if covers {
                let rows = crate::runner::store::harness_content::rows_after(&held.rows, after);
                // What's before `after` is never read again for this window.
                let start = after
                    .and_then(|after| {
                        held.rows
                            .iter()
                            .position(|row| row["id"].as_str() == Some(after))
                    })
                    .unwrap_or(0);
                held.drop_front(start);
                self.transcripts.lock().await.keep(native, held);
                return Ok(rows);
            }
        }
        let client = self
            .client()
            .await
            .map_err(|_| ReadError::TransportUnavailable)?;
        // Newest first back to `after`, or the whole session.
        let mut fresh = Vec::new();
        let mut cursor: Option<String> = None;
        let mut found = None;
        loop {
            let order = if after.is_some() { "desc" } else { "asc" };
            let (rows, cursors) = client
                .messages(native, order, cursor.as_deref(), TRANSCRIPT_PAGE)
                .await
                .map_err(|_| ReadError::TransportUnavailable)?;
            for row in rows {
                if after.is_some() && row["id"].as_str() == after {
                    found = Some(row);
                    break;
                }
                fresh.push(row);
            }
            match cursors["next"].as_str() {
                Some(next) if found.is_none() => cursor = Some(next.to_owned()),
                _ => break,
            }
        }
        let held = match (after, found) {
            (None, _) => Held::new(finished(fresh), true),
            (Some(_), Some(row)) => {
                fresh.reverse();
                let mut rows = vec![row];
                rows.extend(finished(fresh));
                Held::new(rows, false)
            }
            // `after` isn't in the session any more: what was read is the whole session.
            (Some(_), None) => {
                fresh.reverse();
                Held::new(finished(fresh), true)
            }
        };
        let rows = crate::runner::store::harness_content::rows_after(&held.rows, after);
        self.transcripts.lock().await.keep(native, held);
        Ok(rows)
    }

    /// The messages held for `native`, brought up to date: newest first back to the last
    /// one held. `None` when none are held, or the last one held is gone (a revert),
    /// which drops what was held.
    async fn held_messages(&self, native: &str) -> Result<Option<Held>, ReadError> {
        let Some(mut held) = self.transcripts.lock().await.take(native) else {
            return Ok(None);
        };
        let Some(last) = held
            .rows
            .last()
            .and_then(|row| row["id"].as_str())
            .map(str::to_owned)
        else {
            return Ok(None);
        };
        let client = self
            .client()
            .await
            .map_err(|_| ReadError::TransportUnavailable)?;
        let mut fresh = Vec::new();
        let mut found = false;
        let mut cursor: Option<String> = None;
        loop {
            let (rows, cursors) = client
                .messages(native, "desc", cursor.as_deref(), TRANSCRIPT_PAGE)
                .await
                .map_err(|_| ReadError::TransportUnavailable)?;
            for row in rows {
                if row["id"].as_str() == Some(last.as_str()) {
                    found = true;
                    break;
                }
                fresh.push(row);
            }
            match cursors["next"].as_str() {
                Some(next) if !found => cursor = Some(next.to_owned()),
                _ => break,
            }
        }
        if !found {
            return Ok(None);
        }
        fresh.reverse();
        held.extend(finished(fresh));
        Ok(Some(held))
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
        self.transcripts.lock().await.take(native);
        if let Some(driver) = self.driver.get().and_then(std::sync::Weak::upgrade) {
            driver.forget(native);
        }
    }

    pub fn ledger(&self) -> SharedLedger {
        self.ledger.clone()
    }

    /// Set where the plugin reaches the module. The server is started only after this.
    /// Bring session `native`'s finished messages into the runner now: a caller that
    /// counts on the stored transcript (a run's completed steps) asks first. Nothing to do
    /// before the driver starts.
    pub(crate) async fn bring_in(&self, native: &str) -> Result<(), crate::Error> {
        match self.driver.get().and_then(std::sync::Weak::upgrade) {
            Some(driver) => driver.bring_in(native).await,
            None => Ok(()),
        }
    }

    pub fn set_link(&self, link: PluginLink) {
        let _ = self.link.set(link);
    }

    /// The running server's client, starting the server first if none runs or the last
    /// one exited. A server is replaced only once its process has exited: a running one
    /// may be slow to answer while it builds a large request, and it holds every head's
    /// turn in flight, so stopping it for being slow would end them all.
    async fn client(&self) -> Result<Arc<Client>, Value> {
        let mut server = self.server.lock().await;
        if let Some(current) = server.as_ref() {
            if !current.handle.has_exited() {
                return Ok(current.client.clone());
            }
            if let Some(mut gone) = server.take() {
                tracing::warn!(target: "opencode2", "the OpenCode 2 server exited; starting a new one");
                let _ = gone.handle.shutdown().await;
            }
            publish_endpoint(&self.server_key(), None);
        }
        let link = self
            .link
            .get()
            .ok_or_else(|| refusal("host_unavailable", "the head endpoint isn't listening yet"))?;
        let mut providers = self.config.providers.clone();
        if !providers.is_object() {
            providers = json!({});
        }
        // The launcher creates the server's folder itself on a first start, and resumes
        // the database inside it after that.
        let resume = self.state_dir.exists();
        let host = launcher::HostConfig {
            executable: self.config.executable.clone(),
            state_dir: self.state_dir.clone(),
            inventory_dir: self.inventory_dir.clone(),
            head: None,
            plugins: self.config.hosts.plugins.clone(),
            env: self.config.hosts.env.clone(),
            auth: self.config.hosts.auth.clone(),
            logins: self.config.hosts.logins.clone(),
        };
        let bridge = launcher::BridgeLaunch {
            resume_session: None,
            system: None,
            plugin: self.config.plugin.clone(),
            url: link.url.clone(),
            token: link.token.clone(),
            providers,
            native_tools: false,
            disabled_builtins: BUILTINS
                .iter()
                .map(|name| format!("opencode.tool.{name}"))
                .collect(),
            own_compaction: true,
        };
        let handle = if resume {
            launcher::resume_managed(host, bridge).await
        } else {
            launcher::start_managed(host, bridge).await
        }
        .map_err(|error| {
            tracing::warn!(target: "opencode2", %error, "the OpenCode 2 server did not start");
            refusal("host_unavailable", error)
        })?;
        let endpoint = ServerEndpoint {
            base_url: handle.endpoint().base_url.clone(),
            password: handle.endpoint().password.clone(),
        };
        let client = Arc::new(
            Client::new(endpoint.clone()).map_err(|error| refusal("host_unavailable", error))?,
        );
        write_attach(&self.attach_file, &endpoint, &self.config.executable);
        publish_endpoint(&self.server_key(), Some(endpoint));
        *server = Some(Server {
            handle,
            client: client.clone(),
        });
        Ok(client)
    }

    /// Record that the server stored delivery `id` as message `message`: its receipt
    /// lands, as the runner's reconciliation expects. A delivery whose post got no answer
    /// is settled this way too, from the message the server holds.
    pub(crate) fn land(&self, id: &str, message: &str) -> Result<(), crate::Error> {
        land(&self.ledger, id, message)
    }

    /// Start the server now if it isn't running, answering why when it can't start.
    pub async fn start_server(&self) -> Result<(), Value> {
        self.client().await.map(|_| ())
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
            .map(|server| server.client.clone())
    }

    /// Stop the server, for module shutdown.
    pub async fn shutdown(&self) {
        if let Some(mut server) = self.server.lock().await.take() {
            let _ = server.handle.shutdown().await;
        }
        publish_endpoint(&self.server_key(), None);
    }
}

/// OpenCode 2's built-in tools, every one removed from the server: a session is offered
/// only the tools its plan names, which run in the module.
/// The ids are OpenCode 2.2.3's `opencode.tool.*` plugins.
pub const BUILTINS: &[&str] = &[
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
        self.bring_in(&session.0).await
    }

    /// OpenCode stores a marker first as `running` and fills in its text and checkpoint
    /// when it completes; one that failed is asked for again later.
    fn written_markers(&self, rows: &[Value]) -> Vec<String> {
        rows.iter()
            .filter(|row| row["type"] == "compaction" && row["status"] == "completed")
            .filter_map(|row| row["id"].as_str().map(str::to_owned))
            .collect()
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
            .map_err(|error| format!("{error:?}"))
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
    ) -> Result<Option<Vec<Value>>, ReadError> {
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
    async fn model_route(
        &self,
        model: &OpenModel,
        directory: &str,
    ) -> Result<Option<String>, crate::runner::host::ModelsUnknown> {
        if self.limits_in(model, directory).await.is_none() {
            return Ok(None);
        }
        Ok(Some(
            match model.provider.as_str() {
                "anthropic" => "anthropic.messages",
                "openai" => "openai.chatgpt_responses",
                _ => "openai.chat_completions",
            }
            .to_owned(),
        ))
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
        let inbox = client
            .request("GET", &format!("/api/session/{}/inbox", session.0), None)
            .await?
            .ok_or("session_gone")?;
        let parked = inbox
            .as_array()
            .ok_or("inbox list unreadable")?
            .iter()
            .any(|item| item["id"] == message);
        if parked {
            client
                .request(
                    "DELETE",
                    &format!("/api/session/{}/inbox/{message}", session.0),
                    None,
                )
                .await?;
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
        let files = self
            .runner
            .get()
            .and_then(std::sync::Weak::upgrade)
            .map(|runner| runner.delivery_uploads(&id.0))
            .transpose()
            .map_err(|_| DeliverError::TransportUnavailable)?
            .unwrap_or_default();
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
            Err(error) => {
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
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: &str, text: &str) -> Value {
        json!({"id": id, "type": "user", "text": text})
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

    /// A kept transcript over its own budget keeps only its newest rows, and when every
    /// kept transcript together is over the total, the one kept longest ago goes.
    #[test]
    fn kept_transcripts_stay_within_their_budgets() {
        let size = json_size(&row("msg_a00", &"x".repeat(80)));
        let mut transcripts = Transcripts {
            per_session: size * 4,
            total: size * 10,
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
        transcripts.keep("ses_a", held);
        transcripts.keep("ses_b", Held::new(rows("b", 4), false));
        // Reading `ses_a` again makes `ses_b` the one kept longest ago.
        let held = transcripts.take("ses_a").unwrap();
        transcripts.keep("ses_a", held);
        transcripts.keep("ses_c", Held::new(rows("c", 4), false));
        assert!(transcripts.held.contains_key("ses_a"));
        assert!(!transcripts.held.contains_key("ses_b"));
        assert!(transcripts.held.contains_key("ses_c"));
        assert_eq!(transcripts.bytes, size * 8);
        assert!(transcripts.bytes <= transcripts.total);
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
        assert_eq!(transcripts.bytes, 0);
    }
}
