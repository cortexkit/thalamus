//! Owns one private OpenCode 1 server and admitted session per runner host key.
use crate::{
    bridge::{Bridge, Launch},
    health::Health,
    lanes::{Host, Runner},
    management::SharedLedger,
    Error,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};
use thalamus_harness::{
    contract::*,
    ledger::{DeliveryRequest, Receipt},
};
use thalamus_harness_opencode::{
    host,
    runner::{self, Admission, RunnerOptions},
};
use tokio::sync::Mutex;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Canonical directory boundaries for managed projects; legacy lane roots are fallbacks.
    #[serde(default)]
    pub allowed_roots: Vec<PathBuf>,
    /// Publish and retain v1 session events. Disabled unless explicitly enabled.
    #[serde(default)]
    pub session_events: bool,
    #[serde(default)]
    pub executable: PathBuf,
    #[serde(default)]
    pub plugin: PathBuf,
    #[serde(default = "empty_object")]
    pub providers: Value,
    #[serde(default)]
    pub native_tools: crate::native_tools::Config,
    #[serde(default)]
    pub mc_ui: crate::mc_ui::Config,
    /// Settings for every host the module launches, heads and workers alike: plugins
    /// loaded before the bridge (the person's auth plugins), the variables those plugins
    /// read, and the provider entries OpenCode needs in its own `auth.json` before it
    /// loads them.
    #[serde(default)]
    pub hosts: Hosts,
}

#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hosts {
    #[serde(default)]
    pub plugins: Vec<PathBuf>,
    #[serde(default)]
    pub env: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub auth: serde_json::Map<String, Value>,
}

/// The state folder name of the head instance that serves native session `native`. Its
/// OpenCode database is seeded before the first start, so the host resumes that session
/// instead of creating one. The `launch-` prefix keeps it inside the folders the resume
/// check admits.
pub(crate) fn head_folder(native: &NativeSessionId) -> String {
    format!("launch-head-{}", native.0)
}

pub(crate) fn worker_directory(root: &std::path::Path) -> std::io::Result<PathBuf> {
    let directory = root.join("opencode-sessions");
    std::fs::create_dir_all(&directory)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(directory)
}

fn write_attach(
    folder: &std::path::Path,
    endpoint: &runner::ServerEndpoint,
    session: Option<&str>,
    directory: Option<&std::path::Path>,
) {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let body = json!({
        "url": endpoint.base_url,
        "password": endpoint.password,
        "session": session,
        "directory": directory,
    });
    let path = folder.join("attach.json");
    let _ = std::fs::remove_file(&path);
    let written = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .and_then(|mut file| file.write_all(body.to_string().as_bytes()));
    if let Err(error) = written {
        tracing::warn!(target: "host", reason = "head_attach_unwritten", error = %error, "head attach file was not written");
    }
}

fn check_plugin(path: &std::path::Path) -> Result<(), Error> {
    if path.is_dir() {
        std::fs::read(path.join("server.mjs"))?;
    } else {
        std::fs::read(path)?;
    }
    Ok(())
}

fn empty_object() -> Value {
    json!({})
}

/// Module providers cap their own replies; the host denies OpenCode's file-reading tools, so the model cannot recover a truncated reply.
fn prepare_tool_output_limits(providers: &mut Value) {
    let frame_limit = subc_protocol::MAX_DELIVERED_FRAME_LEN;
    // Splitting on newlines can produce one more line segment than the byte count.
    providers["tool_output"] = json!({
        "max_bytes": frame_limit,
        "max_lines": frame_limit + 1,
    });
}

/// The OpenCode 1 permission, and tool, that loads skills.
const SKILL_PERMISSION: &str = "skill";

/// Denies OpenCode's `skill` permission in a private host's `settings` unless the session's
/// plan registered a tool of that name. OpenCode 1.18.35 always registers a built-in
/// `customize-opencode` skill, offers the `skill` tool, and lists every available skill in
/// the system prompt unless the agent's `skill` permission is denied
/// (`SystemPrompt.skills`, packages/opencode/src/session/system.ts:107-118). None of that
/// comes from the plan, so it must not reach the model. Every prompt's tool switches
/// (`runner::builtins::prompt_tools`) already drop the `skill` tool from the request, but
/// not the listing: OpenCode decides that from the agent's permission alone, never the
/// session's. So the deny also goes into the config's top-level `permission`, which
/// OpenCode merges into every agent.
fn deny_ungranted_skill(settings: &mut Value, registrations: &[crate::native_tools::Registration]) {
    let granted = registrations
        .iter()
        .any(|r| r.names.iter().any(|name| name == SKILL_PERMISSION));
    if !granted {
        crate::management::Permissions {
            deny: vec![json!(SKILL_PERMISSION)],
        }
        .apply(settings);
    }
}

impl Config {
    pub fn from_env() -> Result<Self, Error> {
        let path = std::env::var_os("THALAMUS_HARNESS_CONFIG")
            .ok_or("OpenCode adapter configuration is missing")?;
        Self::from_path(path.into())
    }
    pub(crate) fn from_path(path: PathBuf) -> Result<Self, Error> {
        let config: Self = serde_json::from_slice(&std::fs::read(path)?)?;
        config.check()?;

        Ok(config)
    }
    fn check(&self) -> Result<(), Error> {
        if self.allowed_roots.iter().any(|root| !root.is_absolute()) {
            return Err("allowed_roots must be absolute".into());
        }
        if self.mc_ui.enabled
            && !self
                .mc_ui
                .connection_file
                .as_ref()
                .is_some_and(|path| path.is_absolute())
        {
            return Err("mc_ui_connection_file_must_be_absolute".into());
        }
        if !self.providers.is_object() {
            return Err("provider_configuration_invalid".into());
        }
        if self.executable.as_os_str().is_empty() {
            return Err("no harness configured".into());
        }
        check_plugin(&self.plugin)?;
        if self.hosts.plugins.iter().any(|p| !p.is_absolute()) {
            return Err("host plugins must be absolute".into());
        }
        Ok(())
    }
}
/// Answers the private-host runner's currentness check from the delivery id and the
/// ledger; see [`crate::runner::still_current`].
struct Current(SharedLedger);
#[async_trait]
impl runner::Currentness for Current {
    async fn still_current(
        &self,
        id: &DeliveryId,
        _session: &SessionId,
        _class: DeliveryClass,
    ) -> Result<bool, runner::CurrentnessError> {
        let ledger = self
            .0
            .lock()
            .map_err(|_| runner::CurrentnessError::Unavailable)?;
        Ok(crate::runner::still_current(&ledger, id))
    }
}
struct Clock;
impl runner::Clock for Clock {
    fn now(&self) -> thalamus_harness::ledger::Timestamp {
        crate::now()
    }
}
struct Live {
    bootstrap: crate::management::Bootstrap,
    runner_closed: bool,
    host: Host,
    launch: Launch,
    runner: Runner,
    session: SessionHandle,
    monitor: tokio::task::JoinHandle<()>,
    event_monitor: Option<tokio::task::JoinHandle<()>>,
    scope: Option<crate::management::SessionScope>,
    /// The accepted root selects the host project and must be repeated on a live reopen.
    project_root: Option<PathBuf>,
    model: Option<crate::management::OpenModel>,
    native_policy: Vec<crate::native_tools::Selection>,
    native_registrations: Vec<crate::native_tools::Registration>,
    last_read_status: Option<thalamus_harness::read_surface::Status>,
}
impl Drop for Live {
    fn drop(&mut self) {
        self.launch.revoke();
        self.monitor.abort();
        if let Some(monitor) = &self.event_monitor {
            monitor.abort();
        }
    }
}
type Slot = Arc<Mutex<Option<Live>>>;
/// The lane name stored on every session record this manager writes, marking which
/// host adapter owns it (OpenCode 1, through the module-launched host and its plugin).
const LANE_NAME: &str = "v1";
#[cfg(feature = "runner-crash-hooks")]
mod command_capture;
mod delete;
mod open;
pub struct Manager {
    open_locks: Mutex<BTreeMap<String, Arc<Mutex<()>>>>,
    pub(crate) session_events: Option<Arc<crate::session_events::Publisher>>,
    config: Config,
    root: PathBuf,
    bridge: Bridge,
    ledger: SharedLedger,
    clock: Arc<dyn runner::Clock>,
    health: Arc<Health>,
    callers: Mutex<BTreeMap<String, Slot>>,
    native_provider: Option<Arc<dyn crate::native_tools::Provider>>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Refusal {
    /// The session's folder exists but isn't under a configured allowed root.
    ProjectRootNotAllowed,
    /// The session's folder no longer exists, for example a worker's worktree that
    /// core removed when its task ended.
    ProjectRootMissing,
    BootstrapUnsupported(String),
    BootstrapInvalid(String),
    SessionMoving {
        holder: Option<String>,
    },
    NoAdapter,
    ProjectRootNotApplied,
    NotAdmitted,
    UnsupportedPolicy,
    ResumeUnsupported,
    SessionClosed,
    InvalidInventory,
    HostConfigurationInvalid,
    HostVersionUnsupported,
    HostSupervisorVersionSkew,
    HostSupervisorStartupFailed(String),
    StartupTimeout,
    HostUnavailable,
    SessionGone,
    TransportUnavailable,
    NativeTools(crate::native_tools::OpenSessionError),
    ScopeNotCarrier,
    ProjectRootMismatch(crate::management::RootSource),
}
/// Everything one open asks for. `project_root` and `model` are `None` only for in-process
/// test callers; the runner always supplies a checked root.
#[derive(Clone, Copy, Default)]
pub struct OpenOptions<'a> {
    pub session_id: Option<&'a SessionId>,
    pub bootstrap: Option<&'a crate::management::Bootstrap>,
    pub native: Option<&'a NativeSessionId>,
    pub scope: Option<&'a crate::management::SessionScope>,
    pub project_root: Option<&'a std::path::Path>,
    pub model: Option<&'a crate::management::OpenModel>,
    /// The OpenCode 1 model variant every prompt of the session carries, set by the
    /// module's `llm-runner/v1` admission.
    pub model_variant: Option<&'a str>,
    pub runner_session_ref: Option<&'a str>,
    pub native_tools: &'a [crate::native_tools::Selection],
    /// Create the native session with every tool denied (an llm-runner `tools: []`
    /// admission). Only OpenCode 1 supports it.
    pub no_tools: bool,
    /// The runner's `submit_result` definition, offered in the launch's tool catalog.
    pub submit: Option<&'a Value>,
}
impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Refusal {}
impl Refusal {
    fn retryable(&self) -> bool {
        !matches!(
            self,
            Self::ProjectRootNotAllowed
                | Self::ProjectRootMissing
                | Self::BootstrapUnsupported(_)
                | Self::BootstrapInvalid(_)
                | Self::NoAdapter
                | Self::ProjectRootNotApplied
                | Self::UnsupportedPolicy
                | Self::ResumeUnsupported
                | Self::SessionClosed
                | Self::SessionGone
                | Self::InvalidInventory
                | Self::HostConfigurationInvalid
                | Self::HostVersionUnsupported
                | Self::ScopeNotCarrier
                | Self::ProjectRootMismatch(_)
                | Self::NativeTools(
                    crate::native_tools::OpenSessionError::NativePresetInvalid { .. }
                        | crate::native_tools::OpenSessionError::NativeToolNameCollision { .. }
                        | crate::native_tools::OpenSessionError::ScopeNotCarrier
                )
        )
    }
}

fn host_refusal(error: host::HostError) -> Refusal {
    match error {
        host::HostError::ReadinessFailed { cause, .. } => host_refusal(*cause),
        host::HostError::BootstrapUnsupported(field) => Refusal::BootstrapUnsupported(field),
        host::HostError::InvalidRecord(_) => Refusal::InvalidInventory,
        host::HostError::InvalidLaunch(_) => Refusal::HostConfigurationInvalid,
        host::HostError::VersionRefused(_) => Refusal::HostVersionUnsupported,
        host::HostError::Io(error) if thalamus_host_supervisor::is_version_skew(&error) => {
            Refusal::HostSupervisorVersionSkew
        }
        host::HostError::Io(error)
            if thalamus_host_supervisor::startup_failure(&error).is_some() =>
        {
            Refusal::HostSupervisorStartupFailed(error.to_string())
        }
        host::HostError::UnsupportedPlatform => Refusal::NoAdapter,
        host::HostError::StartupTimeout => Refusal::StartupTimeout,
        _ => Refusal::HostUnavailable,
    }
}

fn host_error_code(error: &host::HostError) -> &'static str {
    match error {
        host::HostError::ReadinessFailed { cause, .. } => host_error_code(cause),
        host::HostError::BootstrapUnsupported(_) => "bootstrap_unsupported",
        host::HostError::InvalidRecord(_) => "invalid_inventory",
        host::HostError::InvalidLaunch(_) => "host_configuration_invalid",
        host::HostError::VersionRefused(_) => "host_version_unsupported",
        host::HostError::Io(error) if thalamus_host_supervisor::is_version_skew(error) => {
            "host_supervisor_version_skew"
        }
        host::HostError::Io(error)
            if thalamus_host_supervisor::startup_failure(error).is_some() =>
        {
            "host_supervisor_startup_failed"
        }
        host::HostError::UnsupportedPlatform => "no_adapter",
        host::HostError::StartupTimeout => "startup_timeout",
        _ => "host_unavailable",
    }
}

fn open_session_error_code(error: OpenSessionError) -> &'static str {
    match error {
        OpenSessionError::RunnerUnsupported => "runner_unsupported",
        OpenSessionError::HostBusy => "host_busy",
        OpenSessionError::HostGone => "host_gone",
        OpenSessionError::NotAdmitted => "not_admitted",
        OpenSessionError::InvalidLaunchPlan => "invalid_launch_plan",
        OpenSessionError::ProjectRootNotApplied => "project_root_not_applied",
        OpenSessionError::TransportUnavailable => "transport_unavailable",
    }
}

impl Manager {
    /// The model a private OpenCode host runs every prompt with: the model the open
    /// request named, else the `model` of the module's configured provider settings.
    /// The host's private config then names it, and the OpenCode 1 runner puts it on
    /// every prompt it sends. `None` when neither names
    /// one; OpenCode would then pick a model the module cannot know.
    /// Whether this module's hosts load `provider`. OpenCode loads only the providers
    /// its config's `enabled_providers` lists, when it lists any, and refuses a prompt
    /// naming any other with "Model not found".
    pub(crate) fn serves_provider(&self, provider: &str) -> bool {
        match self
            .config
            .providers
            .get("enabled_providers")
            .and_then(Value::as_array)
        {
            Some(enabled) => enabled.iter().any(|name| name == provider),
            None => true,
        }
    }

    pub(crate) fn effective_model(
        &self,
        requested: Option<&crate::management::OpenModel>,
    ) -> Option<crate::management::OpenModel> {
        requested.cloned().or_else(|| {
            self.config
                .providers
                .get("model")
                .and_then(Value::as_str)
                .and_then(|s| s.split_once('/'))
                .map(|(provider, id)| crate::management::OpenModel {
                    provider: provider.into(),
                    id: id.into(),
                })
        })
    }

    /// Route runner-managed model steps through the runner's compaction boundary.
    /// Serves every session's native tools from `provider`, as a configured provider would.
    #[cfg(test)]
    pub(crate) fn serve_native_tools_from(
        &mut self,
        provider: Arc<dyn crate::native_tools::Provider>,
    ) {
        self.config.native_tools.enabled = true;
        self.native_provider = Some(provider);
    }
    pub(crate) fn set_runner(&self, runner: &Arc<crate::runner::Runner>) {
        self.bridge.set_runner(runner);
    }
    pub(crate) async fn drain_runner_bridge(&self) {
        self.bridge.drain().await;
    }
    pub fn set_step_hook(&self, steps: Arc<dyn crate::bridge::shim::StepHook>) {
        self.bridge.set_step_hook(steps);
    }
    pub fn set_window_ingest(&self, ingest: Arc<dyn crate::bridge::shim_v4::WindowIngest>) {
        self.bridge.set_window_ingest(ingest);
    }
    /// Which run limits this manager's runner sessions can enforce: `tools: []` through
    /// the session permission the OpenCode 1 adapter sets at creation, and the output cap
    /// and step limit through the shim's step hook, which must be installed and enforcing.
    pub(crate) fn run_limit_support(&self) -> crate::runner::host::RunLimitSupport {
        let hooked = self.bridge.enforces_run_limits();
        crate::runner::host::RunLimitSupport {
            no_tools: true,
            max_output_tokens: hooked,
            max_steps: hooked,
        }
    }
    #[cfg(test)]
    pub(crate) fn reopen_runner_system_store(&self) {
        self.bridge.reopen_system_store();
    }
    #[cfg(test)]
    pub(crate) fn stop_runner_bridge(&mut self) {
        self.bridge.stop_for_tests();
    }
    #[cfg(test)]
    pub(crate) async fn runner_test_endpoint(
        &self,
        key: &str,
    ) -> (host::ServerEndpoint, host::HostRecord, PathBuf) {
        let slot = self.slot(key).await;
        let live = slot.lock().await;
        let live = live.as_ref().unwrap();
        let host = &live.host.0;
        (
            host.endpoint().clone(),
            host.record().unwrap().clone(),
            host.log_path().unwrap(),
        )
    }
    pub fn native_tools_enabled(&self) -> bool {
        self.config.native_tools.enabled
    }
    pub(crate) async fn history_page(
        &self,
        caller: &str,
        session: &SessionId,
        before: Option<&str>,
        limit: usize,
    ) -> Result<
        (Vec<Box<serde_json::value::RawValue>>, bool),
        thalamus_harness::read_surface::ReadError,
    > {
        use thalamus_harness::read_surface::ReadError;
        let owned = self.slot(caller).await;
        let slot = owned.lock().await;
        let live = slot
            .as_ref()
            .filter(|live| live.session.id == *session)
            .ok_or(ReadError::NotAdmitted)?;
        live.runner
            .0
            .history_page(&live.session, before, limit)
            .await
    }

    pub(crate) async fn history_message(
        &self,
        caller: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<serde_json::value::RawValue>>, thalamus_harness::read_surface::ReadError>
    {
        use thalamus_harness::read_surface::ReadError;
        let owned = self.slot(caller).await;
        let slot = owned.lock().await;
        let live = slot
            .as_ref()
            .filter(|live| live.session.id == *session)
            .ok_or(ReadError::NotAdmitted)?;
        live.runner.0.history_message(&live.session, mid).await
    }

    pub(crate) async fn held_calls(
        &self,
        caller: &str,
    ) -> Vec<cortexkit_role_llm_runner::run::HeldCall> {
        self.slot(caller)
            .await
            .lock()
            .await
            .as_ref()
            .map(|live| live.launch.held_calls())
            .unwrap_or_default()
    }
    pub(crate) async fn native_registrations(
        &self,
        caller: &str,
    ) -> Vec<crate::native_tools::Registration> {
        self.slot(caller)
            .await
            .lock()
            .await
            .as_ref()
            .map(|live| live.native_registrations.clone())
            .unwrap_or_default()
    }
    pub fn new(
        config: Config,
        root: PathBuf,
        ledger: SharedLedger,
        health: Arc<Health>,
    ) -> Result<Self, Error> {
        Self::new_with_store(config, root, ledger, health, None)
    }
    pub(crate) fn new_with_store(
        config: Config,
        root: PathBuf,
        ledger: SharedLedger,
        health: Arc<Health>,
        store: Option<Arc<cortexkit_store::SqliteStore>>,
    ) -> Result<Self, Error> {
        config.check()?;
        ledger
            .lock()
            .map_err(|_| "ledger mutex poisoned")?
            .enable_session_deletion()?;
        ledger
            .lock()
            .map_err(|_| "ledger mutex poisoned")?
            .enable_session_open()?;
        let session_events = if config.session_events {
            Some(crate::session_events::Publisher::open(
                store.clone().ok_or("session_events_store_unavailable")?,
                &health,
            )?)
        } else {
            None
        };
        if config.mc_ui.enabled && store.is_none() {
            return Err("mc_ui_store_unavailable".into());
        }
        let native_provider = crate::native_tools::SubcProvider::from_config(&config.native_tools)?;
        health.native_tools_configured(config.native_tools.enabled);
        let bridge = Bridge::with_mc_ui(health.clone(), &config.mc_ui, store)?;
        Ok(Self {
            open_locks: Mutex::new(BTreeMap::new()),
            session_events,
            config,
            root,
            bridge,
            ledger,
            clock: Arc::new(Clock),
            health,
            callers: Mutex::new(BTreeMap::new()),
            native_provider,
        })
    }
    async fn slot(&self, caller: &str) -> Slot {
        self.callers
            .lock()
            .await
            .entry(caller.to_owned())
            .or_insert_with(|| Arc::new(Mutex::new(None)))
            .clone()
    }
    /// Configured project roots remain authorization boundaries when no allowed roots are listed.
    fn configured_roots(&self) -> Vec<(crate::management::RootSource, &std::path::Path)> {
        use crate::management::RootSource;
        let mut roots = Vec::new();
        if let Some(root) = &self.config.native_tools.project_root {
            roots.push((RootSource::NativeTools, root.as_path()));
        }
        roots
    }
    pub async fn open_session(
        &self,
        caller: &str,
        options: OpenOptions<'_>,
    ) -> Result<SessionHandle, Refusal> {
        self.open_session_with_event_stamp(caller, options, None, None)
            .await
    }
    /// Open a session whose host events are published as session events. With a route
    /// stamp, the agent header is the stamp's agent when core authorized the stamp for
    /// this session's scope, and absent otherwise. With no stamp at all, it is
    /// `stored_agent`, the agent recorded when the session was admitted: a relaunch after
    /// a restart or a plan change has no route, and its events must still name their agent.
    pub(crate) async fn open_session_with_event_stamp(
        &self,
        caller: &str,
        options: OpenOptions<'_>,
        event_stamp: Option<&subc_protocol::scope::ScopeStamp>,
        stored_agent: Option<&str>,
    ) -> Result<SessionHandle, Refusal> {
        let result = self
            .open_session_inner(caller, options, event_stamp, stored_agent)
            .await;
        if let Err(refusal) = &result {
            crate::logging::refusal("harness_launch", &json!({"error":refusal}));
        }
        result
    }

    async fn open_session_inner(
        &self,
        caller: &str,
        options: OpenOptions<'_>,
        event_stamp: Option<&subc_protocol::scope::ScopeStamp>,
        stored_agent: Option<&str>,
    ) -> Result<SessionHandle, Refusal> {
        if let Some(bootstrap) = options.bootstrap {
            self.check_bootstrap(bootstrap)?;
        }
        if let Some(refusal) = options
            .project_root
            .and_then(|root| self.root_refusal(root))
        {
            return Err(refusal);
        }
        let OpenOptions {
            session_id,
            bootstrap,
            native,
            scope,
            project_root,
            model,
            model_variant,
            runner_session_ref,
            native_tools: native_policy,
            no_tools,
            submit,
        } = options;
        if self.config.executable.as_os_str().is_empty() {
            return Err(Refusal::NoAdapter);
        }
        let slot = self.slot(caller).await;
        let mut live = slot.lock().await;
        if let Some(existing) = live.as_mut() {
            if existing.scope.as_ref().map(|s| (&s.owner, &s.scope_ref))
                != scope.map(|s| (&s.owner, &s.scope_ref))
                || existing.model.as_ref() != model
                || existing.native_policy != native_policy
                || existing.bootstrap != bootstrap.cloned().unwrap_or_default()
            {
                return Err(Refusal::UnsupportedPolicy);
            }
            if existing.project_root.as_deref() != project_root {
                return Err(Refusal::ProjectRootMismatch(
                    crate::management::RootSource::OpenSession,
                ));
            }
            if native.is_some_and(|id| id != &existing.session.native_id) {
                return Err(Refusal::ResumeUnsupported);
            }
            if existing.host.healthy().await {
                if !existing.launch.admitted(&existing.session.native_id) {
                    return Err(Refusal::NotAdmitted);
                }
                self.refresh_scope(existing, scope).await;
                return Ok(existing.session.clone());
            }
            // A host that died or was stopped without its entry being cleared would
            // otherwise refuse every later open of this session. Revoke its credential,
            // make sure the process is gone, and start a fresh host below.
            self.bridge.revoke(&existing.launch);
            self.health
                .bridge_for(caller, Some("launch credential revoked".into()));
            if let Some(mut dead) = live.take() {
                if let Err(error) = dead.host.shutdown().await {
                    tracing::warn!(target: "thalamus-harness.host", caller, error = %error,
                        "a dead private host did not shut down cleanly before its relaunch");
                }
            }
        }
        let deadline = tokio::time::Instant::now() + host::STARTUP_BUDGET;
        self.health
            .host_for(caller, Some("private host starting".into()));
        // Waiting for the first admission is not a failed handshake. Preserve any earlier
        // launch failure until a successful admission clears it, but do not invent one here.
        // Name the state directory with separate randomness, not the bearer token: directory
        // paths appear in host logs and must not reveal the credential.
        let resumed = match native {
            Some(native) => Some(self.resume_locator(caller, native)?),
            None => None,
        };
        let name = resumed
            .as_ref()
            .map(|stored| stored.session.host.id.0.clone())
            .unwrap_or_else(|| format!("launch-{:016x}", rand::random::<u64>()));
        // Only new runner workers use the billing root. Legacy workers and heads
        // keep their original paths, including paths stored inside OpenCode.
        let state_dir = match &resumed {
            Some(stored) => stored.path.clone(),
            None if runner_session_ref.is_some() && !name.starts_with("launch-head-") => {
                worker_directory(&self.root)
                    .map_err(|_| Refusal::HostUnavailable)?
                    .join(&name)
            }
            None => self.root.join(&name),
        };
        let session_id = resumed
            .as_ref()
            .map(|stored| &stored.session.id)
            .or(session_id);
        let provider = self.native_provider.as_ref().map(|provider| {
            project_root
                .and_then(|root| provider.for_root(root))
                .unwrap_or_else(|| provider.clone())
        });
        let native_tools = match (&provider, scope) {
            _ if native_policy.is_empty() => None,
            (Some(provider), Some(scope)) => Some(
                crate::native_tools::Lane::freeze(
                    provider.clone(),
                    self.ledger.clone(),
                    scope.clone(),
                    native_policy,
                )
                .await
                .map_err(Refusal::NativeTools)?,
            ),
            _ => None,
        };
        let native_registrations = native_tools
            .as_ref()
            .map(|l| l.registrations().to_vec())
            .unwrap_or_default();
        let native_tools = native_tools.filter(|lane| !lane.is_empty());
        let offered = native_tools.is_some();
        if self.config.native_tools.enabled {
            self.health.native_tools_for(
                caller,
                offered,
                (!offered).then_some(if native_policy.is_empty() {
                    "no native tools selected"
                } else if scope.is_some() {
                    "selection contains no native tools"
                } else {
                    "no session scope: provider tools not offered"
                }),
            );
        }
        let launch = self
            .bridge
            .launch_with_native_tools(native_tools)
            .map_err(|_| Refusal::HostUnavailable)?;
        launch.set_runner_session(runner_session_ref);
        launch.require_scope(self.config.native_tools.enabled && scope.is_none());
        launch.set_submit(submit.cloned());
        if self.config.mc_ui.enabled {
            let root = project_root.unwrap_or(&self.root).to_path_buf();
            let harness: String = "opencode".into();
            let route = self
                .bridge
                .ui_route_session(scope.cloned(), root.clone(), harness.clone());
            launch.ui_scope(scope.cloned(), root.clone(), harness);
            launch.ui_route(route);
        }
        let current: Arc<dyn runner::Currentness> = Arc::new(Current(self.ledger.clone()));
        let effective_model = self.effective_model(model);
        let (mut host, runner, opened) = {
            let (executable, plugin, providers) = (
                &self.config.executable,
                &self.config.plugin,
                &self.config.providers,
            );
            let head = name
                .starts_with("launch-head-")
                .then(|| {
                    project_root.map(|root| host::HeadLaunch {
                        project_root: root.to_path_buf(),
                    })
                })
                .flatten();
            let host_config = host::HostConfig {
                executable: executable.clone(),
                state_dir: state_dir.clone(),
                inventory_dir: self.root.join("hosts"),
                head,
                plugins: self.config.hosts.plugins.clone(),
                env: self.config.hosts.env.clone(),
                auth: self.config.hosts.auth.clone(),
            };
            let bridge_config = host::BridgeLaunch {
                resume_session: native.map(|native| native.0.clone()),
                system: bootstrap.and_then(|b| b.system.clone()),
                plugin: plugin.clone(),
                url: self.bridge.url.clone(),
                token: launch.token.clone(),
                providers: {
                    let mut providers = providers.clone();
                    prepare_tool_output_limits(&mut providers);
                    if let Some(model) = &effective_model {
                        providers["model"] = json!(format!("{}/{}", model.provider, model.id));
                    }
                    if let Some(bootstrap) = bootstrap {
                        if let Some(agent) = &bootstrap.agent {
                            providers["default_agent"] = json!(agent);
                        }
                        for (field, present) in [
                            ("system", bootstrap.system.is_some()),
                            ("agent", bootstrap.agent.is_some()),
                            ("permissions", bootstrap.permissions.is_some()),
                            ("disabled_builtins", bootstrap.disabled_builtins.is_some()),
                        ] {
                            if present {
                                providers["thalamus_bootstrap_field"] = json!(field);
                                break;
                            }
                        }
                        if let Some(permissions) = &bootstrap.permissions {
                            permissions.apply(&mut providers);
                        }
                        if let Some(names) = &bootstrap.disabled_builtins {
                            let mut tools =
                                providers["tools"].as_object().cloned().unwrap_or_default();
                            tools.extend(names.iter().map(|name| (name.clone(), json!(false))));
                            providers["tools"] = json!(tools);
                            crate::management::Permissions {
                                deny: names
                                    .iter()
                                    .map(|name| {
                                        json!(if matches!(name.as_str(), "write" | "patch") {
                                            "edit"
                                        } else {
                                            name
                                        })
                                    })
                                    .collect(),
                            }
                            .apply(&mut providers);
                        }
                    }
                    deny_ungranted_skill(&mut providers, &native_registrations);
                    providers
                },
                // The plugin loads its tool catalog when the runner offers it any tool,
                // its own `submit_result` included.
                native_tools: offered || submit.is_some(),
                mc_ui: self.config.mc_ui.enabled,
                disabled_builtins: Vec::new(),
                // A runner-managed session's history belongs to the runner and its
                // compaction provider: OpenCode must never summarize or prune it.
                own_compaction: runner_session_ref.is_some(),
            };
            let result = if resumed.is_some() {
                host::resume_managed(host_config, bridge_config).await
            } else {
                host::start_managed(host_config, bridge_config).await
            };
            let host = match result {
                Ok(host) => host,
                Err(error) => {
                    self.bridge.revoke(&launch);
                    let host_log_path = match &error {
                        host::HostError::ReadinessFailed { log_path, .. } => Some(log_path),
                        _ => None,
                    };
                    tracing::warn!(
                        target: "host",
                        reason = "private_host_start_failed",
                        code = host_error_code(&error),
                        error = %error,
                        host_log_path = ?host_log_path,
                        "private host failed to start"
                    );
                    self.health.host_for(
                        caller,
                        Some(format!("private host startup failed: {error}")),
                    );
                    return Err(host_refusal(error));
                }
            };
            if host.lane() != host::HostLane::V1 {
                // The module drives OpenCode 1 only; an executable that turns out to be
                // another major is shut down rather than run without its bridge lane.
                self.bridge.revoke(&launch);
                let mut host = host;
                let _ = host.shutdown().await;
                self.health.host_for(
                    caller,
                    Some("configured executable is not OpenCode 1".into()),
                );
                return Err(Refusal::NoAdapter);
            }
            let endpoint = runner::ServerEndpoint {
                base_url: host.endpoint().base_url.clone(),
                password: host.endpoint().password.clone(),
            };
            if name.starts_with("launch-head-") {
                // The person drives a head with `opencode attach`, which needs this
                // launch's address and password. Owner-only, beside the head's state.
                write_attach(
                    &self.root.join(&name),
                    &endpoint,
                    native.map(|n| n.0.as_str()),
                    project_root,
                );
            }
            if let (Some(folder), Some(root)) = (host.session_directory(), project_root) {
                // Two short `git rev-parse` runs, once per launch.
                launch.set_session_paths(runner::host_text::SessionPaths::new(&folder, root));
            }
            let project_root = project_root.map(|p| p.to_string_lossy().into_owned());
            // The session is served from the host's private folder, never from the caller's
            // project; the project root names the session and roots its plan tools.
            let host_directory = host
                .session_directory()
                .map(|folder| folder.to_string_lossy().into_owned());
            let granted: Vec<String> = native_registrations
                .iter()
                .flat_map(|r| r.names.iter().cloned())
                .collect();
            let options = RunnerOptions {
                session_id: session_id.cloned(),
                project_root,
                host_directory,
                tools: Some(runner::builtins::prompt_tools(&granted, no_tools)),
                admission: Arc::new(launch.clone()),
                files: runner_session_ref.map(|_| {
                    Arc::new(crate::runner::store::uploads::PromptFiles(
                        self.ledger
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .agent_data_store()
                            .clone(),
                    )) as Arc<dyn runner::PromptFiles>
                }),
                // The same selected model configures the host and every prompt.
                model: effective_model
                    .as_ref()
                    .map(|m| json!({"providerID":m.provider,"modelID":m.id})),
                // A variant belongs to the model the open named, never to the
                // configured fallback model.
                variant: model.and(model_variant).map(str::to_owned),
                ..RunnerOptions::default()
            };
            let runner = Runner(
                runner::Runner::new(
                    endpoint,
                    self.ledger.clone(),
                    current,
                    self.clock.clone(),
                    facts(),
                    options,
                )
                .map_err(|_| Refusal::HostUnavailable)?,
            );
            let handle = HostHandle {
                id: HostId(name.clone()),
                harness: HarnessIdentity::Opencode,
            };
            // OpenCode 1 takes the session's permission rules at creation; each rule
            // here is a permission name the session denies. `*` names every tool.
            let plan = LaunchPlan {
                arguments: vec![],
                permission_rules: if no_tools { vec!["*".into()] } else { vec![] },
            };
            let opening = async {
                match native {
                    Some(native) => runner.0.resume_session(&handle, native).await.map_err(
                        |error| match error {
                            ResumeSessionError::NotAdmitted => OpenSessionError::NotAdmitted,
                            ResumeSessionError::SessionGone => OpenSessionError::HostGone,
                            _ => OpenSessionError::TransportUnavailable,
                        },
                    ),
                    None => runner.0.open_session(&handle, &plan).await,
                }
            };
            let opened = tokio::time::timeout_at(deadline, opening)
                .await
                .unwrap_or(Err(OpenSessionError::TransportUnavailable));
            (Host(Box::new(host)), runner, opened)
        };
        self.health.host_for(caller, None);
        match opened {
            Ok(session) => {
                let stored = delete::StoredSession {
                    session: session.clone(),
                    lane: LANE_NAME.into(),
                    path: state_dir.clone(),
                };
                self.ledger
                    .lock()
                    .map_err(|_| Refusal::TransportUnavailable)?
                    .remember_session(caller, &session.id, &Some(stored))
                    .map_err(|_| Refusal::TransportUnavailable)?;
                if let Some(root) = project_root.and_then(std::path::Path::to_str) {
                    let record = thalamus_harness::agent_data::SessionRecord {
                        harness: session.host.harness,
                        native_id: session.native_id.clone(),
                        project_root: root.to_owned(),
                        lane: LANE_NAME.into(),
                    };
                    let native_path = state_dir.clone();
                    self.ledger
                        .lock()
                        .map_err(|_| Refusal::TransportUnavailable)?
                        .register_agent_session(&session.id, &record, Some(&native_path))
                        .inspect_err(|_| {
                            tracing::error!(target: "ledger", reason = "register_agent_session_failed", "ledger write failed");
                        })
                        .map_err(|_| Refusal::TransportUnavailable)?;
                }
                // Read the grade once, from the runner's facts for this session, while no
                // delivery holds the session lock; describe then never waits on host I/O.
                // Unreadable facts report `weak`, so core keeps its own turn-end heuristics.
                let turn_end_quality = runner
                    .host_facts(&session)
                    .await
                    .map(|facts| *facts.capabilities.turn_end_quality.value())
                    .unwrap_or(Quality::Weak);
                launch
                    .attach(runner.clone(), session.clone())
                    .map_err(|_| Refusal::NotAdmitted)?;
                self.health.bridge_for(caller, None);
                let event_monitor = if let Some(publisher) = &self.session_events {
                    crate::session_events::subscribe(
                        publisher.clone(),
                        &runner,
                        &session,
                        scope,
                        event_stamp,
                        stored_agent,
                    )
                    .await
                } else {
                    None
                };
                let endpoint = host.monitor();
                let log = host.log_path();
                let credential = launch.clone();
                let health = self.health.clone();
                let monitor_caller = caller.to_owned();
                let monitor = tokio::spawn(async move {
                    let mut ticks = tokio::time::interval(std::time::Duration::from_secs(1));
                    loop {
                        ticks.tick().await;
                        if !endpoint.healthy().await {
                            tracing::warn!(target: "host", reason = "host_stop", "private harness host exited or stopped responding");
                            credential.revoke();
                            health.host_for(
                                &monitor_caller,
                                Some("private host exited or stopped responding".into()),
                            );
                            health.bridge_for(
                                &monitor_caller,
                                Some("launch credential revoked".into()),
                            );
                            break;
                        }
                        if let Some(path) = &log {
                            if let Ok(bytes) = tokio::fs::read(path).await {
                                let text = String::from_utf8_lossy(&bytes);
                                if [
                                    "THALAMUS_OBSERVE_FAILED",
                                    "THALAMUS_OBSERVE_OVERFLOW",
                                    "THALAMUS_OBSERVE_UNROUTABLE",
                                ]
                                .iter()
                                .any(|code| text.contains(code))
                                {
                                    health.observation(Some(
                                        "plugin reported undelivered observations".into(),
                                    ));
                                }
                            }
                        }
                    }
                });
                *live = Some(Live {
                    bootstrap: bootstrap.cloned().unwrap_or_default(),
                    runner_closed: false,
                    host,
                    launch,
                    runner,
                    session: session.clone(),
                    monitor,
                    event_monitor,
                    scope: scope.cloned(),
                    project_root: project_root.map(std::path::Path::to_path_buf),
                    model: model.cloned(),
                    native_policy: native_policy.to_vec(),
                    native_registrations,
                    last_read_status: None,
                });
                self.health.session_for(caller, json!({"harness":"opencode","lane":LANE_NAME,"version":crate::lanes::VERSION,"turn_end_quality":turn_end_quality,"native_tools":offered,"native_tools_reason":null}));
                Ok(session)
            }
            Err(error) => {
                let refused = launch.admission_refusal();
                self.bridge.revoke(&launch);
                let host_log_path = host.log_path();
                let _ = host.shutdown().await;
                tracing::warn!(
                    target: "host",
                    reason = "private_host_reach_failed",
                    code = open_session_error_code(error),
                    admission_refusal = refused,
                    error = %error,
                    host_log_path = ?host_log_path,
                    "private host session could not be reached"
                );
                self.health.bridge_for(
                    caller,
                    Some(refused.map_or_else(
                        || "plugin admission not recorded".into(),
                        |reason| format!("plugin admission refused: {reason}"),
                    )),
                );
                Err(if native.is_some() && error == OpenSessionError::HostGone {
                    Refusal::SessionGone
                } else if error == OpenSessionError::ProjectRootNotApplied {
                    Refusal::ProjectRootNotApplied
                } else if error == OpenSessionError::NotAdmitted {
                    Refusal::NotAdmitted
                } else {
                    Refusal::TransportUnavailable
                })
            }
        }
    }
    async fn access(
        &self,
        caller: &str,
        session: &SessionId,
    ) -> Result<(Runner, SessionHandle), Refusal> {
        let slot = self.slot(caller).await;
        let mut live = slot.lock().await;
        let live = live.as_mut().ok_or(Refusal::NotAdmitted)?;
        match self
            .ledger
            .lock()
            .map_err(|_| Refusal::TransportUnavailable)?
            .agent_write_allowed(&live.session.id)
        {
            Ok(()) => {}
            Err(thalamus_harness::ledger::LedgerError::Refused(
                thalamus_harness::ledger::LedgerRefusal::SessionMoving { holder },
            )) => return Err(Refusal::SessionMoving { holder }),
            Err(_) => return Err(Refusal::TransportUnavailable),
        }
        if live.session.id != *session || !live.launch.admitted(&live.session.native_id) {
            return Err(Refusal::NotAdmitted);
        }
        if !live.host.healthy().await {
            self.bridge.revoke(&live.launch);
            self.health
                .host_for(caller, Some("private host exited".into()));
            self.health
                .bridge_for(caller, Some("launch credential revoked".into()));
            return Err(Refusal::HostUnavailable);
        }
        Ok((live.runner.clone(), live.session.clone()))
    }
    pub async fn deliver(
        &self,
        caller: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        let (runner, session) = self
            .access(caller, &request.session)
            .await
            .map_err(|error| match error {
                Refusal::NotAdmitted => DeliverError::NotAdmitted,
                Refusal::HostUnavailable | Refusal::SessionGone => DeliverError::SessionGone,
                _ => DeliverError::TransportUnavailable,
            })?;
        runner.submit(&session, request).await
    }
    pub(crate) async fn prepare_steer(
        &self,
        caller: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        let (runner, session) = self
            .access(caller, &request.session)
            .await
            .map_err(|error| match error {
                Refusal::NotAdmitted => DeliverError::NotAdmitted,
                Refusal::HostUnavailable | Refusal::SessionGone => DeliverError::SessionGone,
                _ => DeliverError::TransportUnavailable,
            })?;
        runner
            .0
            .prepare_ids(&session, request)
            .await
            .map_err(|error| match error {
                runner::RunnerError::NotAdmitted => DeliverError::NotAdmitted,
                runner::RunnerError::Gone => DeliverError::SessionGone,
                _ => DeliverError::TransportUnavailable,
            })
    }
    pub async fn interrupt(&self, caller: &str, session: &SessionId) -> Result<(), InterruptError> {
        let (runner, session) =
            self.access(caller, session)
                .await
                .map_err(|error| match error {
                    Refusal::NotAdmitted => InterruptError::NotAdmitted,
                    _ => InterruptError::SessionGone,
                })?;
        runner.interrupt(&session, "management interrupt").await?;
        Ok(())
    }
    /// Write messages into the private OpenCode host's own store, for the native
    /// compaction marker. Only for the session `caller` opened and still holds. The
    /// host names its database after its release channel, so the database is the one
    /// whose `session` table holds this session.
    pub(crate) async fn store_host_messages(
        &self,
        caller: &str,
        session: &SessionId,
        messages: &[serde_json::Value],
    ) -> Result<(), crate::Error> {
        let (directory, native) = {
            let owned = self.slot(caller).await;
            let slot = owned.lock().await;
            let live = slot
                .as_ref()
                .filter(|live| live.session.id == *session)
                .ok_or("marker_session_not_held")?;
            let record = live.host.record().ok_or("marker_host_record")?;
            (
                record.state_dir.join("data").join("opencode"),
                live.session.native_id.0.clone(),
            )
        };
        let messages = messages.to_vec();
        tokio::task::spawn_blocking(move || -> Result<(), crate::Error> {
            let path = session_database(&directory, &native)?.ok_or("marker_database_not_found")?;
            crate::compaction::opencode::store_messages(&path, &messages)
        })
        .await?
    }

    /// Where the session `caller` opened and still holds keeps its messages: the host's
    /// database file and the native session id in it.
    pub(crate) async fn content_locator(
        &self,
        caller: &str,
        session: &SessionId,
    ) -> Result<Option<crate::runner::store::harness_content::ContentLocator>, crate::Error> {
        let (directory, native) = {
            let owned = self.slot(caller).await;
            let slot = owned.lock().await;
            let live = slot
                .as_ref()
                .filter(|live| live.session.id == *session)
                .ok_or("content_session_not_held")?;
            let record = live.host.record().ok_or("content_host_record")?;
            (
                record.state_dir.join("data").join("opencode"),
                live.session.native_id.0.clone(),
            )
        };
        tokio::task::spawn_blocking(move || {
            Ok(session_database(&directory, &native)?.map(|database| {
                crate::runner::store::harness_content::ContentLocator::Opencode {
                    database,
                    session: native,
                }
            }))
        })
        .await?
    }

    /// The limits OpenCode resolved for `model` in the private host of the session
    /// `caller` opened and still holds.
    pub(crate) async fn model_limits(
        &self,
        caller: &str,
        session: &SessionId,
        model: &crate::management::OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        let owned = self.slot(caller).await;
        let slot = owned.lock().await;
        let live = slot
            .as_ref()
            .filter(|live| live.session.id == *session)
            .ok_or("model_limits_session_not_held")?;
        Ok(live
            .runner
            .0
            .model_limits(&model.provider, &model.id)
            .await?)
    }

    /// Execution state of the session the caller opened and still holds.
    pub(crate) async fn runner_state(
        &self,
        caller: &str,
        session: &SessionId,
    ) -> Result<
        thalamus_harness_opencode::runner::SessionStatus,
        thalamus_harness::read_surface::ReadError,
    > {
        use thalamus_harness::read_surface::ReadError;
        let owned = self.slot(caller).await;
        let slot = owned.lock().await;
        let live = slot
            .as_ref()
            .filter(|live| live.session.id == *session)
            .ok_or(ReadError::NotAdmitted)?;
        if live.host.exit_reason().await.is_some() {
            return Ok(thalamus_harness_opencode::runner::SessionStatus::Closed);
        }
        live.runner
            .0
            .model_state(&live.session)
            .await
            .map_err(|_| ReadError::TransportUnavailable)
    }

    /// The newest prompt this session's host refused before its first model step.
    /// Move a live host's tool lane and UI route to `scope`, a newer epoch of the scope
    /// it runs under. A host that isn't live, or runs another session, is left alone:
    /// its next open carries the session's recorded scope.
    pub(crate) async fn rescope(
        &self,
        caller: &str,
        session: &SessionId,
        scope: &crate::management::SessionScope,
    ) {
        let owned = self.slot(caller).await;
        let mut slot = owned.lock().await;
        if let Some(live) = slot.as_mut().filter(|live| live.session.id == *session) {
            self.refresh_scope(live, Some(scope)).await;
        }
    }

    pub(crate) async fn refused_prompt(
        &self,
        caller: &str,
        session: &SessionId,
    ) -> Option<(String, Value)> {
        let owned = self.slot(caller).await;
        let slot = owned.lock().await;
        let live = slot.as_ref().filter(|live| live.session.id == *session)?;
        let refused = live.runner.0.refused_prompt(&live.session).await.ok()??;
        Some((refused.parent, refused.error))
    }

    pub(crate) async fn model_input(
        &self,
        caller: &str,
        session: &SessionId,
        model: &crate::management::OpenModel,
    ) -> Result<cortexkit_role_llm_runner::read::HeadInput, crate::Error> {
        let owned = self.slot(caller).await;
        let slot = owned.lock().await;
        let live = slot
            .as_ref()
            .filter(|live| live.session.id == *session)
            .ok_or("model_input_session_not_held")?;
        let input = live
            .runner
            .0
            .model_input(&model.provider, &model.id)
            .await?;
        Ok(serde_json::from_value(input)?)
    }

    /// The bounded recovery tail of the session the caller still holds.
    pub(crate) async fn raw_newest(
        &self,
        caller: &str,
        session: &SessionId,
    ) -> Result<Vec<Box<serde_json::value::RawValue>>, thalamus_harness::read_surface::ReadError>
    {
        use thalamus_harness::read_surface::ReadError;
        let owned = self.slot(caller).await;
        let slot = owned.lock().await;
        let live = slot
            .as_ref()
            .filter(|live| live.session.id == *session)
            .ok_or(ReadError::NotAdmitted)?;
        live.runner.newest_raw(&live.session).await
    }

    /// One native message of the session the caller opened and still holds.
    pub(crate) async fn raw_message(
        &self,
        caller: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<serde_json::value::RawValue>>, thalamus_harness::read_surface::ReadError>
    {
        use thalamus_harness::read_surface::ReadError;
        let owned = self.slot(caller).await;
        let slot = owned.lock().await;
        let live = slot
            .as_ref()
            .filter(|live| live.session.id == *session)
            .ok_or(ReadError::NotAdmitted)?;
        live.runner.message_raw(&live.session, mid).await
    }

    /// The host's current state for the session `caller` opened and still holds. A host
    /// that has exited reports `ended`, keeping what it last reported.
    pub async fn status(
        &self,
        caller: &str,
        session: &SessionId,
    ) -> Result<thalamus_harness::read_surface::Status, thalamus_harness::read_surface::ReadError>
    {
        use thalamus_harness::read_surface::{ReadError, State, Status};
        let slot = self.slot(caller).await;
        let mut slot = slot.lock().await;
        let live = slot
            .as_mut()
            .filter(|live| live.session.id == *session)
            .ok_or(ReadError::NotAdmitted)?;
        let status = if let Some(reason) = live.host.exit_reason().await {
            let mut status = live.last_read_status.clone().unwrap_or(Status {
                state: State::Ended,
                ended_reason: None,
                last_turn: None,
                usage_total: None,
                todos: None,
                result_text: None,
            });
            status.state = State::Ended;
            status.ended_reason = Some(reason);
            status
        } else {
            #[cfg(feature = "runner-crash-hooks")]
            command_capture::record(caller, live.host.0.endpoint(), live.project_root.as_deref())
                .await;
            live.runner.status_snapshot(&live.session).await?
        };
        live.last_read_status = Some(status.clone());
        if serde_json::to_vec(&status)
            .map_err(|_| ReadError::TransportUnavailable)?
            .len()
            > thalamus_harness::read_surface::MAX_PAGE_BYTES
        {
            return Err(ReadError::EntryTooLarge);
        }
        Ok(status)
    }

    async fn close_locked(
        &self,
        caller: &str,
        slot: &mut Option<Live>,
    ) -> Result<(), CloseSessionError> {
        let live = slot.as_mut().ok_or(CloseSessionError::NotAdmitted)?;
        self.health.native_tools_closed(caller);
        self.health.session_closed(caller);
        self.bridge.close_launch(&live.launch).await;
        if !live.runner_closed {
            live.runner.close_session(&live.session).await?;
            live.runner_closed = true;
        }
        live.host
            .shutdown()
            .await
            .map_err(|_| CloseSessionError::TransportUnavailable)?;
        self.record_closed(caller, &live.session.id)
            .map_err(|_| CloseSessionError::TransportUnavailable)?;
        slot.take();
        Ok(())
    }
    pub async fn shutdown(&self) {
        let slots: Vec<_> = self.callers.lock().await.values().cloned().collect();
        for slot in slots {
            if let Some(mut live) = slot.lock().await.take() {
                self.bridge.close_launch(&live.launch).await;
                // Explicit close records the session as closed; module teardown
                // stops the host but leaves the retained session resumable.
                let _ = live.host.shutdown().await;
            }
        }
    }
    pub(crate) async fn stop_host(&self, caller: &str, session: &SessionId) -> Result<(), Error> {
        let slot = self.slot(caller).await;
        let mut live = slot.lock().await;
        if live
            .as_ref()
            .is_some_and(|host| host.session.id == *session)
        {
            // Clear the entry even when shutdown fails: a stopped host left in place
            // would refuse every later open of this session.
            let mut host = live.take().expect("checked above");
            self.bridge.close_launch(&host.launch).await;
            host.host.shutdown().await?;
        }
        Ok(())
    }
}
fn facts() -> HostFacts {
    fn host<T>(value: T) -> Capability<T> {
        Capability::Host { value }
    }
    HostFacts {
        capabilities: Capabilities {
            runner: host(true),
            bridge: host(true),
            steer: host(Some(LandedVia::Native)),
            steer_interrupts_tools: host(false),
            queue: host(Some(QueueMode::Emulated)),
            start_turn_idle: host(true),
            interrupt: host(true),
            transcript_pages: host(false),
            turn_end_quality: host(Quality::Weak),
            hooks: host(vec![
                HookCapability {
                    name: "experimental.chat.messages.transform".into(),
                    kind: HookKind::Gate,
                },
                HookCapability {
                    name: "tool.execute.before".into(),
                    kind: HookKind::Gate,
                },
            ]),
            tools: host(ToolEntry::Native),
            replaces_builtins: host(BTreeMap::new()),
            tool_loading: host(ToolLoading {
                can_defer_definitions: false,
                module_tools: AlwaysLoaded::Native,
                mid_session_changes: false,
            }),
            system_notice: host(SystemNoticeMode::Emulated),
            ui_notice: host(false),
            wire_only: host(vec![WireOnly::HistoryTransform]),
            emulated_history: host(EmulatedHistory::NoPersistence),
        },
        // A selector names a scope but does not describe its kind or authority attributes.
        // Provider admission uses daemon stamps; do not invent those host facts here.
        scope: ScopeFacts {
            scope: ScopeId(String::new()),
            authority_owner: String::new(),
            owner_authorized: false,
            kind: ScopeKind::Worker {
                parent: ScopeId(String::new()),
            },
        },
    }
}

/// The database in a host's data `directory` whose `session` table holds `native`. The
/// host names its database after its release channel, so the file is found by content.
fn session_database(
    directory: &std::path::Path,
    native: &str,
) -> Result<Option<std::path::PathBuf>, crate::Error> {
    for entry in std::fs::read_dir(directory)? {
        let path = entry?.path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        if !(name.starts_with("opencode") && name.ends_with(".db")) {
            continue;
        }
        let holds = rusqlite::Connection::open_with_flags(
            &path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .and_then(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM session WHERE id=?1)",
                [native],
                |row| row.get::<_, bool>(0),
            )
        })
        .unwrap_or(false);
        if holds {
            return Ok(Some(path));
        }
    }
    Ok(None)
}

// The fake OpenCode configuration is shared with the full-start test in tests.rs.
#[cfg(test)]
#[path = "opencode_tests.rs"]
pub(crate) mod tests;
