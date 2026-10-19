//! Owns one private server and admitted session per authenticated management caller.
pub use crate::pi::Config as PiConfig;
use crate::{
    bridge::{Bridge, Launch},
    core_client::{self, CoreClient},
    health::Health,
    lanes::{Host, Lane, Runner},
    management::SharedLedger,
    Error,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};
use thalamus_harness::{
    contract::*,
    ledger::{DeliveryRequest, LedgerError, LedgerRefusal, Receipt},
};
use thalamus_harness_opencode::{
    host,
    runner::{self, Admission, RunnerOptions},
    runner_v2,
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
    #[serde(default)]
    pub opencode2: Option<OpenCode2Config>,
    #[serde(default)]
    pub pi: Option<PiConfig>,
    #[serde(default)]
    pub claude_code: Option<crate::claude::Config>,
    #[serde(default = "empty_object")]
    pub providers: Value,
    #[serde(default)]
    pub magic_context: MagicContextConfig,
    #[serde(default)]
    pub native_tools: crate::native_tools::Config,
    #[serde(default)]
    pub mc_relay: crate::mc_relay::Config,
    #[serde(default)]
    pub mc_ui: crate::mc_ui::Config,
    #[serde(default)]
    pub mc_historian: bool,
    /// Off by default. Like the historian, it takes effect only with
    /// `magic_context` (which itself requires `mc_relay`).
    #[serde(default)]
    pub mc_dreamer: bool,
    /// Off by default. Bridges enrolled sessions of an OpenCode server the user runs
    /// himself; it requires `magic_context` and `mc_relay`.
    #[serde(default)]
    pub user_bridge: crate::user_bridge::Config,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenCode2Config {
    pub executable: PathBuf,
    pub plugin: PathBuf,
    #[serde(default = "empty_object")]
    pub providers: Value,
}

fn check_plugin(path: &std::path::Path) -> Result<(), Error> {
    if path.is_dir() {
        std::fs::read(path.join("server.mjs"))?;
    } else {
        std::fs::read(path)?;
    }
    Ok(())
}

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MagicContextConfig {
    pub enabled: bool,
    pub host_runner: Option<PathBuf>,
    pub project_root: Option<PathBuf>,
    pub connection_file: Option<PathBuf>,
    pub storage_dir: Option<PathBuf>,
    pub config_path: Option<PathBuf>,
}

impl MagicContextConfig {
    pub(crate) fn launch(&self) -> Result<Option<host::MagicContextLaunch>, Error> {
        if !self.enabled {
            return Ok(None);
        }
        let path = |value: &Option<PathBuf>| -> Result<PathBuf, Error> {
            let path = value.as_ref().ok_or("Magic Context launch path missing")?;
            if !path.is_absolute() {
                return Err("Magic Context launch paths must be absolute".into());
            }
            Ok(path.clone())
        };
        let launch = host::MagicContextLaunch {
            host_runner: path(&self.host_runner)?,
            project_root: path(&self.project_root)?,
            connection_file: path(&self.connection_file)?,
            storage_dir: path(&self.storage_dir)?,
            config_path: path(&self.config_path)?,
        };
        std::fs::read(&launch.host_runner)?;
        Ok(Some(launch))
    }
}
fn empty_object() -> Value {
    json!({})
}

#[cfg(test)]
mod relay_config_tests {
    #[test]
    fn mc_lane_requires_relay_before_launch_or_plugin_read() {
        let config: super::Config = serde_json::from_value(serde_json::json!({
            "executable":"/does-not-exist/opencode", "plugin":"/does-not-exist/plugin.mjs",
            "magic_context":{"enabled":true}
        }))
        .unwrap();
        assert_eq!(
            config.check().unwrap_err().to_string(),
            "mc_lane_requires_relay"
        );
    }
    #[test]
    fn pi_mc_lane_requires_relay_before_extension_read() {
        let pi = |relay: bool| -> super::Config {
            serde_json::from_value(serde_json::json!({
                "pi":{"executable":"/does-not-exist/pi","node":"/does-not-exist/node",
                    "extension":"/does-not-exist/index.mjs","agent_dir_root":"/does-not-exist/agents",
                    "provider":"probe","model":"probe","models":{},
                    "mc_lane":{"enabled":true,"host_runner":"/does-not-exist/host-runner.js",
                        "connection_file":"/does-not-exist/subc.json","storage_dir":"/does-not-exist/mc",
                        "config_path":"/does-not-exist/mc.jsonc"}},
                "mc_relay":{"enabled":relay,"connection_file":"/does-not-exist/subc.json"}
            }))
            .unwrap()
        };
        assert_eq!(
            pi(false).check().unwrap_err().to_string(),
            "mc_lane_requires_relay",
            "the Pi lane passed its check with the relay off"
        );
        // With the relay on, the lane passes its own check and start-up goes on to read the
        // extension, which this configuration names but does not provide.
        assert_ne!(
            pi(true).check().unwrap_err().to_string(),
            "mc_lane_requires_relay"
        );
        let mut relative = pi(true);
        relative.pi.as_mut().unwrap().mc_lane.storage_dir = Some("mc".into());
        assert_eq!(
            relative.check().unwrap_err().to_string(),
            "Pi mc_lane paths must be set and absolute"
        );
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
        if self.magic_context.enabled
            && self.opencode2.is_none()
            && !self.executable.as_os_str().is_empty()
            && !self.mc_relay.enabled
        {
            return Err("mc_lane_requires_relay".into());
        }
        if let Some(pi) = &self.pi {
            pi.mc_lane.check(self.mc_relay.enabled)?;
        }
        if self.mc_ui.enabled && !self.mc_relay.enabled {
            return Err("mc_ui_requires_relay".into());
        }
        if self.user_bridge.enabled && !self.magic_context.enabled {
            return Err("user_bridge_requires_mc_lane".into());
        }
        if self.user_bridge.enabled && !self.mc_relay.enabled {
            return Err("user_bridge_requires_relay".into());
        }
        if !self.providers.is_object()
            || self
                .opencode2
                .as_ref()
                .is_some_and(|c| !c.providers.is_object())
        {
            return Err("provider_configuration_invalid".into());
        }
        if !self.executable.as_os_str().is_empty() {
            check_plugin(&self.plugin)?;
        }
        if let Some(config) = &self.opencode2 {
            check_plugin(&config.plugin)?;
        }
        if let Some(config) = &self.pi {
            std::fs::read(&config.extension)?;
        }
        if let Some(config) = &self.claude_code {
            config.check()?;
        }
        if self.executable.as_os_str().is_empty()
            && self.opencode2.is_none()
            && self.pi.is_none()
            && self.claude_code.is_none()
            && !self.user_bridge.enabled
        {
            return Err("no harness configured".into());
        }
        Ok(())
    }
}
struct Current(Arc<dyn CoreClient>);
#[async_trait]
impl runner::Currentness for Current {
    async fn still_current(
        &self,
        id: &DeliveryId,
        session: &SessionId,
        class: DeliveryClass,
    ) -> Result<bool, runner::CurrentnessError> {
        match core_client::still_current(
            self.0.as_ref(),
            &core_client::CurrentRequest {
                effect_id: id.clone(),
                session: session.clone(),
                class,
            },
        )
        .await
        {
            core_client::Currentness::Current => Ok(true),
            core_client::Currentness::NotCurrent { .. } => Ok(false),
            core_client::Currentness::Unavailable { .. } => {
                Err(runner::CurrentnessError::Unavailable)
            }
        }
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
    turn_end_quality: Quality,
    lane: Lane,
    native_policy: Vec<crate::native_tools::Selection>,
    native_registrations: Vec<crate::native_tools::Registration>,
    native_unreachable: Vec<String>,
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
mod delete;
mod open;
pub struct Manager {
    open_locks: Mutex<BTreeMap<String, Arc<Mutex<()>>>>,
    pub(crate) session_events: Option<Arc<crate::session_events::Publisher>>,
    config: Config,
    root: PathBuf,
    bridge: Bridge,
    ledger: SharedLedger,
    core: Arc<dyn CoreClient>,
    clock: Arc<dyn runner::Clock>,
    health: Arc<Health>,
    callers: Mutex<BTreeMap<String, Slot>>,
    native_provider: Option<Arc<dyn crate::native_tools::Provider>>,
    claude: Option<crate::claude::Manager>,
    user: Option<crate::user_bridge::UserBridge>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Refusal {
    ProjectRootNotAllowed,
    BootstrapUnsupported(String),
    BootstrapInvalid(String),
    SessionMoving { holder: Option<String> },
    NoAdapter,
    ProjectRootNotApplied,
    NotAdmitted,
    UnsupportedPolicy,
    ResumeUnsupported,
    HostUnavailable,
    SessionGone,
    TransportUnavailable,
    NativeTools(crate::native_tools::OpenFailure),
    ScopeNotCarrier,
    ProjectRootMismatch(crate::management::RootSource),
}
/// Everything one open asks for. `project_root` and `model` are `None` only for in-process
/// callers predating them; the management wire always supplies a checked root.
#[derive(Clone, Copy, Default)]
pub struct OpenOptions<'a> {
    pub session_id: Option<&'a SessionId>,
    pub bootstrap: Option<&'a crate::management::Bootstrap>,
    pub harness: crate::management::OpenHarness,
    pub native: Option<&'a NativeSessionId>,
    pub requires_magic_context: bool,
    pub scope: Option<&'a crate::management::SessionScope>,
    pub project_root: Option<&'a std::path::Path>,
    pub model: Option<&'a crate::management::OpenModel>,
    /// The OpenCode 1 model variant every prompt of the session carries. It is not part of
    /// the `harness.open` wire; only the module's `llm-runner/v1` admission sets it.
    pub model_variant: Option<&'a str>,
    pub runner_session_ref: Option<&'a str>,
    pub native_tools: &'a [crate::native_tools::Selection],
}
impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Refusal {}
impl Manager {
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
        let Host::Opencode(host) = &live.host else {
            panic!("expected OpenCode host")
        };
        (
            host.endpoint().clone(),
            host.record().unwrap().clone(),
            host.log_path().unwrap(),
        )
    }
    pub fn native_tools_enabled(&self) -> bool {
        self.config.native_tools.enabled
    }
    pub(crate) async fn native_registrations(
        &self,
        caller: &str,
    ) -> Vec<crate::native_tools::Registration> {
        if let Some(claude) = &self.claude {
            if claude.owns(caller).await {
                return claude.native_registrations(caller).await;
            }
        }
        self.slot(caller)
            .await
            .lock()
            .await
            .as_ref()
            .map(|live| live.native_registrations.clone())
            .unwrap_or_default()
    }
    pub(crate) async fn native_unreachable(&self, caller: &str) -> Vec<String> {
        if let Some(claude) = &self.claude {
            if claude.owns(caller).await {
                return claude.native_unreachable(caller).await;
            }
        }
        self.slot(caller)
            .await
            .lock()
            .await
            .as_ref()
            .map(|live| live.native_unreachable.clone())
            .unwrap_or_default()
    }
    #[cfg(test)]
    pub(crate) fn use_native_provider_for_tests(
        &mut self,
        provider: Arc<dyn crate::native_tools::Provider>,
    ) {
        self.native_provider = Some(provider);
    }
    #[cfg(test)]
    pub(crate) async fn claude_events_for_tests(
        &self,
        caller: &str,
        id: &SessionId,
    ) -> tokio::sync::broadcast::Receiver<thalamus_harness_claude::runner::Event> {
        self.claude
            .as_ref()
            .unwrap()
            .access(caller, id)
            .await
            .unwrap()
            .events()
    }
    pub fn new(
        config: Config,
        root: PathBuf,
        ledger: SharedLedger,
        core: Arc<dyn CoreClient>,
        health: Arc<Health>,
    ) -> Result<Self, Error> {
        Self::new_with_store(config, root, ledger, core, health, None)
    }
    pub(crate) fn new_with_store(
        config: Config,
        root: PathBuf,
        ledger: SharedLedger,
        core: Arc<dyn CoreClient>,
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
        let native_provider = if config.opencode2.is_some()
            || config.claude_code.is_some()
            || !config.executable.as_os_str().is_empty()
        {
            crate::native_tools::SubcProvider::from_config(&config.native_tools)?
        } else {
            None
        };
        health.native_tools_configured(config.native_tools.enabled);
        let pi_lane = config.pi.as_ref().map(|pi| &pi.mc_lane);
        health.magic_context_configured(
            (config.magic_context.enabled
                && config.opencode2.is_none()
                && !config.executable.as_os_str().is_empty())
                || pi_lane.is_some_and(|lane| lane.enabled),
            config
                .magic_context
                .config_path
                .as_ref()
                .or(pi_lane.and_then(|lane| lane.config_path.as_ref()))
                .is_some_and(|p| p.is_absolute()),
        );
        let claude = config
            .claude_code
            .clone()
            .map(|c| {
                crate::claude::Manager::new(
                    c,
                    root.clone(),
                    ledger.clone(),
                    core.clone(),
                    health.clone(),
                )
            })
            .transpose()?;
        let historian = if config.mc_historian && config.magic_context.enabled {
            Some(crate::mc_historian::Journal::open(
                store.clone().ok_or("mc_historian_store_unavailable")?,
            )?)
        } else {
            None
        };
        let dreamer = if config.mc_dreamer && config.magic_context.enabled {
            Some(crate::mc_dreamer::Journal::open(
                store.clone().ok_or("mc_dreamer_store_unavailable")?,
            )?)
        } else {
            None
        };
        let user_store = if config.user_bridge.enabled {
            Some(store.clone().ok_or("user_bridge_store_unavailable")?)
        } else {
            None
        };
        let bridge = Bridge::with_claimants(
            health.clone(),
            &config.mc_relay,
            &config.mc_ui,
            store,
            historian,
            dreamer,
        )?;
        let user = user_store
            .map(|store| {
                crate::user_bridge::UserBridge::start(
                    &config.magic_context,
                    &root,
                    store,
                    &bridge,
                    None,
                )
            })
            .transpose()?;
        Ok(Self {
            open_locks: Mutex::new(BTreeMap::new()),
            session_events,
            user,
            claude,
            config,
            root,
            bridge,
            ledger,
            core,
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
    pub async fn open(
        &self,
        caller: &str,
        native: Option<&NativeSessionId>,
        requires_magic_context: bool,
    ) -> Result<SessionHandle, Refusal> {
        self.open_with_scope(caller, native, requires_magic_context, None)
            .await
    }
    pub async fn open_with_scope(
        &self,
        caller: &str,
        native: Option<&NativeSessionId>,
        requires_magic_context: bool,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<SessionHandle, Refusal> {
        self.open_session(
            caller,
            OpenOptions {
                native,
                requires_magic_context,
                scope,
                ..OpenOptions::default()
            },
        )
        .await
    }
    /// Legacy lane roots remain authorization boundaries when no allowed roots are listed.
    fn configured_roots(&self) -> Vec<(crate::management::RootSource, &std::path::Path)> {
        use crate::management::RootSource;
        let mut roots = Vec::new();
        if let Some(root) = &self.config.magic_context.project_root {
            roots.push((RootSource::MagicContext, root.as_path()));
        }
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
        self.open_session_with_event_stamp(caller, options, None)
            .await
    }
    pub(crate) async fn open_session_with_event_stamp(
        &self,
        caller: &str,
        options: OpenOptions<'_>,
        event_stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<SessionHandle, Refusal> {
        let result = self.open_session_inner(caller, options, event_stamp).await;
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
    ) -> Result<SessionHandle, Refusal> {
        if let Some(bootstrap) = options.bootstrap {
            self.check_bootstrap(options.harness, bootstrap)?;
        }
        if options
            .project_root
            .is_some_and(|root| !self.root_allowed(root))
        {
            return Err(Refusal::ProjectRootNotAllowed);
        }
        if options.harness == crate::management::OpenHarness::ClaudeCode {
            let slot = self.slot(caller).await;
            let live = slot.lock().await;
            if live.is_some() {
                return Err(Refusal::UnsupportedPolicy);
            }
            let session = self
                .claude
                .as_ref()
                .ok_or(Refusal::NoAdapter)?
                .open(
                    caller,
                    options,
                    self.native_provider.as_ref().map(|provider| {
                        options
                            .project_root
                            .and_then(|root| provider.for_root(root))
                            .unwrap_or_else(|| provider.clone())
                    }),
                )
                .await?;
            self.ledger
                .lock()
                .map_err(|_| Refusal::TransportUnavailable)?
                .remember_session(
                    caller,
                    &session.id,
                    &Some(delete::StoredSession {
                        session: session.clone(),
                        project_root: options.project_root.unwrap_or(&self.root).to_owned(),
                        scope: options.scope.cloned(),
                        lane: "claude_code".into(),
                        mc_active: false,
                        path: PathBuf::new(),
                    }),
                )
                .map_err(|_| Refusal::TransportUnavailable)?;
            return Ok(session);
        }
        if let Some(claude) = &self.claude {
            if claude.owns(caller).await {
                return Err(Refusal::UnsupportedPolicy);
            }
        }
        let OpenOptions {
            session_id,
            bootstrap,
            harness,
            native,
            requires_magic_context,
            scope,
            project_root,
            model,
            model_variant,
            runner_session_ref,
            native_tools: native_policy,
        } = options;
        if (harness == crate::management::OpenHarness::Pi && self.config.pi.is_none())
            || (harness == crate::management::OpenHarness::Opencode
                && self.config.opencode2.is_none()
                && self.config.executable.as_os_str().is_empty())
        {
            return Err(Refusal::NoAdapter);
        }
        let pi = harness == crate::management::OpenHarness::Pi;
        let pi_lane = self
            .config
            .pi
            .as_ref()
            .map(|config| &config.mc_lane)
            .filter(|lane| pi && lane.enabled);
        if requires_magic_context
            && if pi {
                pi_lane.is_none()
            } else {
                self.config.opencode2.is_some() || !self.config.magic_context.enabled
            }
        {
            return Err(Refusal::UnsupportedPolicy);
        }
        let magic_context = if let Some(lane) = pi_lane {
            // Pi's Magic Context binding names the session's own project root.
            let project = project_root.ok_or(Refusal::UnsupportedPolicy)?;
            lane.launch(project).map_err(|_| {
                self.health
                    .magic_context_failure("magic_context_launch_config_invalid");
                Refusal::UnsupportedPolicy
            })?
        } else if pi || self.config.opencode2.is_some() {
            None
        } else {
            let mut config = self.config.magic_context.clone();
            if let Some(root) = project_root {
                config.project_root = Some(root.to_owned());
            }
            config.launch().map_err(|_| {
                self.health
                    .magic_context_failure("magic_context_launch_config_invalid");
                Refusal::UnsupportedPolicy
            })?
        };
        let slot = self.slot(caller).await;
        let mut live = slot.lock().await;
        if let Some(claude) = &self.claude {
            if claude.owns(caller).await {
                return Err(Refusal::UnsupportedPolicy);
            }
        }
        if let Some(existing) = live.as_mut() {
            if existing.session.host.harness != harness.identity() {
                return Err(Refusal::UnsupportedPolicy);
            }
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
            if !existing.host.healthy().await {
                self.bridge.revoke(&existing.launch);
                self.health
                    .host_for(caller, Some("private host is unavailable".into()));
                self.health
                    .bridge_for(caller, Some("launch credential revoked".into()));
                return Err(Refusal::HostUnavailable);
            }
            if !existing.launch.admitted(&existing.session.native_id) {
                return Err(Refusal::NotAdmitted);
            }
            self.refresh_scope(existing, scope).await;
            return Ok(existing.session.clone());
        }
        if native.is_some() {
            return Err(Refusal::ResumeUnsupported);
        }
        let deadline = tokio::time::Instant::now() + host::STARTUP_BUDGET;
        self.health
            .host_for(caller, Some("private host starting".into()));
        // Waiting for the first admission is not a failed handshake. Preserve any earlier
        // launch failure until a successful admission clears it, but do not invent one here.
        // Name the state directory with separate randomness, not the bearer token: directory
        // paths appear in host logs and must not reveal the credential.
        let name = format!("launch-{:016x}", rand::random::<u64>());
        let provider = self.native_provider.as_ref().map(|provider| {
            project_root
                .and_then(|root| provider.for_root(root))
                .unwrap_or_else(|| provider.clone())
        });
        let native_tools = match (&provider, scope) {
            _ if pi || native_policy.is_empty() => None,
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
        let native_unreachable = native_tools
            .as_ref()
            .map(|lane| lane.unreachable().to_vec())
            .unwrap_or_default();
        let native_tools = native_tools.filter(|lane| !lane.is_empty());
        let offered = native_tools.is_some();
        if self.config.native_tools.enabled {
            self.health.native_tools_for(
                caller,
                offered,
                (!offered).then_some(if pi {
                    crate::pi::NATIVE_TOOLS_UNAVAILABLE
                } else if native_policy.is_empty() {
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
            .launch_with_lanes(magic_context.clone(), native_tools)
            .map_err(|_| Refusal::HostUnavailable)?;
        launch.set_runner_session(runner_session_ref);
        launch.require_scope(self.config.native_tools.enabled && scope.is_none());
        if self.config.mc_relay.enabled {
            // The UI relay must share the step relay's exact binding, so both use one
            // root, scope and harness.
            let root = project_root
                .or_else(|| magic_context.as_ref().map(|mc| mc.project_root.as_path()))
                .unwrap_or(&self.root)
                .to_path_buf();
            let harness: String = if pi { "pi" } else { "opencode" }.into();
            let relay = self
                .bridge
                .mc_relay_session(scope.cloned(), root.clone(), harness.clone());
            self.health.mc_relay_for(caller, &relay.diagnostics());
            launch.ui_scope(scope.cloned(), root.clone(), harness.clone());
            launch.relay_scope(relay);
        }
        if pi {
            launch.select(Lane::Pi, self.ledger.clone());
        }
        let current: Arc<dyn runner::Currentness> = Arc::new(Current(self.core.clone()));
        let effective_model = model.cloned().or_else(|| {
            let providers = self
                .config
                .opencode2
                .as_ref()
                .map_or(&self.config.providers, |c| &c.providers);
            providers
                .get("model")
                .and_then(Value::as_str)
                .and_then(|s| s.split_once('/'))
                .map(|(provider, id)| crate::management::OpenModel {
                    provider: provider.into(),
                    id: id.into(),
                })
        });
        let (mut host, runner, opened, lane) = if pi {
            let config = self.config.pi.as_ref().ok_or(Refusal::NoAdapter)?;
            let project = project_root.ok_or(Refusal::UnsupportedPolicy)?;
            let (host, stdio, handle, native) = crate::pi::start(
                config,
                &self.root,
                &name,
                project,
                model,
                &self.bridge.url,
                &launch,
                magic_context.as_ref(),
                bootstrap,
            )
            .await
            .map_err(|error| {
                self.bridge.revoke(&launch);
                self.health.host_for(
                    caller,
                    Some(format!("private host startup failed: {error}")),
                );
                Refusal::HostUnavailable
            })?;
            let runner = crate::pi::runner(
                self.ledger.clone(),
                current,
                self.clock.clone(),
                &launch,
                lane_facts(Lane::Pi),
                session_id.cloned(),
            );
            let (process_identity, stop_requested) = match &host {
                Host::Pi(pi_host) => {
                    let pi_host = pi_host.lock().await;
                    (
                        Some(pi_host.record().process.clone()),
                        Some(pi_host.stop_requested()),
                    )
                }
                Host::Opencode(_) => (None, None),
            };
            let exit = stdio.exit;
            let opened = tokio::time::timeout_at(
                deadline,
                runner.attach(
                    &handle,
                    native,
                    thalamus_harness_pi::runner::PiStdio {
                        stdin: Box::new(stdio.stdin),
                        stdout: Box::new(stdio.stdout),
                        // The Pi host waiter reports the child's OS exit status here; keep the
                        // classification typed instead of forwarding a debug string.
                        exited: Box::pin(async move {
                            let exit = exit.await;
                            if stop_requested
                                .is_some_and(|stop| stop.load(std::sync::atomic::Ordering::SeqCst))
                            {
                                ExitReason::Stopped
                            } else {
                                ExitReason::from_exit_status(exit.code, exit.signal)
                            }
                        }),
                        process_identity,
                    },
                ),
            )
            .await
            .unwrap_or(Err(thalamus_harness_pi::runner::RunnerError::NotAdmitted))
            .map_err(|error| match error {
                thalamus_harness_pi::runner::RunnerError::NotAdmitted => {
                    OpenSessionError::NotAdmitted
                }
                _ => OpenSessionError::TransportUnavailable,
            });
            (host, Runner::Pi(runner), opened, Lane::Pi)
        } else {
            let (executable, plugin, providers) = self.config.opencode2.as_ref().map_or(
                (
                    &self.config.executable,
                    &self.config.plugin,
                    &self.config.providers,
                ),
                |c| (&c.executable, &c.plugin, &c.providers),
            );
            if executable.as_os_str().is_empty() {
                self.bridge.revoke(&launch);
                return Err(Refusal::NoAdapter);
            }
            let host_config = host::HostConfig {
                executable: executable.clone(),
                state_dir: self.root.join(&name),
                inventory_dir: self.root.join("hosts"),
            };
            let bridge_config = host::BridgeLaunch {
                system: bootstrap.and_then(|b| b.system.clone()),
                plugin: plugin.clone(),
                url: self.bridge.url.clone(),
                token: launch.token.clone(),
                providers: {
                    let mut providers = providers.clone();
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
                    providers
                },
                magic_context: magic_context.clone(),
                native_tools: offered,
                mc_ui: self.config.mc_ui.enabled,
                mc_dreamer: self.config.mc_dreamer && self.config.magic_context.enabled,
                disabled_builtins: Vec::new(),
                own_compaction: false,
            };
            let result = host::start_managed(host_config, bridge_config).await;
            let mut host = match result {
                Ok(host) => host,
                Err(error) => {
                    self.bridge.revoke(&launch);
                    self.health.host_for(
                        caller,
                        Some(format!("private host startup failed: {error}")),
                    );
                    return Err(match error {
                        host::HostError::BootstrapUnsupported(field) => {
                            Refusal::BootstrapUnsupported(field)
                        }
                        _ => Refusal::HostUnavailable,
                    });
                }
            };
            let lane = match host.lane() {
                host::HostLane::V1 => Lane::V1,
                host::HostLane::V2 => Lane::V2,
            };
            if lane == Lane::V2
                && self.config.magic_context.enabled
                && self.config.opencode2.is_none()
            {
                self.bridge.revoke(&launch);
                let _ = host.shutdown().await;
                return Err(Refusal::UnsupportedPolicy);
            }
            launch.select(lane, self.ledger.clone());
            let endpoint = runner::ServerEndpoint {
                base_url: host.endpoint().base_url.clone(),
                password: host.endpoint().password.clone(),
            };
            let project_root = project_root.map(|p| p.to_string_lossy().into_owned());
            let runner = if lane == Lane::V1 {
                let options = RunnerOptions {
                    session_id: session_id.cloned(),
                    project_root,
                    admission: Arc::new(launch.clone()),
                    // The same selected model configures the host and every V1 prompt.
                    model: effective_model
                        .as_ref()
                        .map(|m| json!({"providerID":m.provider,"modelID":m.id})),
                    // A variant belongs to the model the open named, never to the
                    // configured fallback model.
                    variant: model.and(model_variant).map(str::to_owned),
                    ..RunnerOptions::default()
                };
                Runner::V1(
                    runner::Runner::new(
                        endpoint,
                        self.ledger.clone(),
                        current,
                        self.clock.clone(),
                        lane_facts(lane),
                        options,
                    )
                    .map_err(|_| Refusal::HostUnavailable)?,
                )
            } else {
                Runner::V2(
                    runner_v2::Runner::new(
                        endpoint,
                        self.ledger.clone(),
                        current,
                        self.clock.clone(),
                        lane_facts(lane),
                        runner_v2::RunnerOptions {
                            session_id: session_id.cloned(),
                            admission: Arc::new(launch.clone()),
                            project_root,
                            model: effective_model.as_ref().map(|m| runner_v2::ModelRef {
                                id: m.id.clone(),
                                provider_id: m.provider.clone(),
                            }),
                            ..Default::default()
                        },
                    )
                    .map_err(|_| Refusal::HostUnavailable)?,
                )
            };
            let handle = HostHandle {
                id: HostId(name.clone()),
                harness: HarnessIdentity::Opencode,
            };
            let plan = LaunchPlan {
                arguments: vec![],
                permission_rules: vec![],
            };
            let opened = match &runner {
                Runner::V1(runner) => {
                    tokio::time::timeout_at(deadline, runner.open_session(&handle, &plan)).await
                }
                Runner::V2(runner) => {
                    tokio::time::timeout_at(deadline, runner.open_session(&handle, &plan)).await
                }
                Runner::Pi(_) | Runner::Claude(_) => unreachable!(),
            }
            .unwrap_or(Err(OpenSessionError::TransportUnavailable));
            (Host::Opencode(Box::new(host)), runner, opened, lane)
        };
        self.health.host_for(caller, None);
        match opened {
            Ok(session) => {
                let stored = delete::StoredSession {
                    session: session.clone(),
                    project_root: project_root.unwrap_or(&self.root).to_owned(),
                    scope: scope.cloned(),
                    lane: lane.name().into(),
                    mc_active: magic_context.is_some(),
                    path: if lane == Lane::Pi {
                        self.root.join("pi-sessions").join(&name)
                    } else {
                        self.root.join(&name)
                    },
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
                        lane: lane.name().into(),
                    };
                    let native_path = if lane == Lane::Pi {
                        self.root.join("pi-sessions").join(&name)
                    } else {
                        self.root.join(&name)
                    };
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
                        lane,
                        project_root.unwrap_or(&self.root),
                        scope,
                        event_stamp,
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
                    turn_end_quality,
                    lane,
                    native_policy: native_policy.to_vec(),
                    native_registrations,
                    native_unreachable,
                    last_read_status: None,
                });
                self.health.session_for(caller, json!({"harness":harness,"lane":lane.name(),"version":lane.version(),"turn_end_quality":turn_end_quality,"magic_context":lane == Lane::V1 && self.config.magic_context.enabled,"magic_context_reason":if lane == Lane::V1 { None } else { Some("magic_context_adapter_unavailable") },"native_tools":offered,"native_tools_reason":if pi { Some(crate::pi::NATIVE_TOOLS_UNAVAILABLE) } else { None }}));
                Ok(session)
            }
            Err(error) => {
                self.bridge.revoke(&launch);
                let _ = host.shutdown().await;
                self.health
                    .bridge_for(caller, Some("plugin admission not recorded".into()));
                Err(if error == OpenSessionError::ProjectRootNotApplied {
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
        if let Some(claude) = &self.claude {
            if claude.owns(caller).await {
                return claude.deliver(caller, request).await;
            }
        }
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
    pub async fn moving(
        &self,
        caller: &str,
        session: &SessionId,
    ) -> Result<Option<Option<String>>, Refusal> {
        let slot = self.slot(caller).await;
        let live = slot.lock().await;
        if live.as_ref().is_none_or(|live| live.session.id != *session) {
            return Ok(None);
        }
        match self
            .ledger
            .lock()
            .map_err(|_| Refusal::TransportUnavailable)?
            .agent_write_allowed(session)
        {
            Ok(()) => Ok(None),
            Err(LedgerError::Refused(LedgerRefusal::SessionMoving { holder })) => Ok(Some(holder)),
            Err(_) => Err(Refusal::TransportUnavailable),
        }
    }
    pub async fn interrupt(&self, caller: &str, session: &SessionId) -> Result<(), InterruptError> {
        if let Some(claude) = &self.claude {
            if claude.owns(caller).await {
                return claude.interrupt(caller, session).await;
            }
        }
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
    pub async fn close(&self, caller: &str, session: &SessionId) -> Result<(), CloseSessionError> {
        if let Some(claude) = &self.claude {
            if claude.owns(caller).await {
                claude.close(caller, session).await?;
                self.record_closed(caller, session)
                    .map_err(|_| CloseSessionError::TransportUnavailable)?;
                return Ok(());
            }
        }
        let slot = self.slot(caller).await;
        let mut slot = slot.lock().await;
        if slot.as_ref().is_none_or(|live| live.session.id != *session) {
            return Err(CloseSessionError::NotAdmitted);
        }
        self.close_locked(caller, &mut slot).await
    }

    pub async fn read(
        &self,
        caller: &str,
        session: &SessionId,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<thalamus_harness::read_surface::Page, thalamus_harness::read_surface::ReadError>
    {
        use thalamus_harness::read_surface::ReadError;
        let read_slot = self.slot(caller).await;
        let slot = read_slot.lock().await;
        let live = slot
            .as_ref()
            .filter(|live| live.session.id == *session)
            .ok_or(ReadError::NotAdmitted)?;
        live.runner.read_history(&live.session, cursor, limit).await
    }

    /// The OpenCode message rows of `caller`'s session, each exactly as the host returned
    /// it. Like `read`, it answers only for the session `caller` opened and still holds.
    pub(crate) async fn raw_history(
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
        live.runner.history_raw(&live.session).await
    }

    pub async fn status(
        &self,
        caller: &str,
        session: &SessionId,
    ) -> Result<Value, thalamus_harness::read_surface::ReadError> {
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
            live.runner.status_snapshot(&live.session).await?
        };
        live.last_read_status = Some(status.clone());
        let reply = crate::management::status_reply(session, &self.live_session_ref(live), status)
            .map_err(|_| ReadError::TransportUnavailable)?;
        if serde_json::to_vec(&reply)
            .map_err(|_| ReadError::TransportUnavailable)?
            .len()
            > thalamus_harness::read_surface::MAX_PAGE_BYTES
        {
            return Err(ReadError::EntryTooLarge);
        }
        Ok(reply)
    }

    fn live_session_ref(&self, live: &Live) -> String {
        use thalamus_harness::session_events::{Harness, SessionRef};
        let harness = Harness::for_identity(live.session.host.harness)
            .expect("managed harness has event identity");
        SessionRef::of(
            harness,
            &live
                .project_root
                .as_deref()
                .unwrap_or(&self.root)
                .to_string_lossy(),
            &live.session.native_id.0,
        )
        .as_str()
        .into()
    }

    pub async fn session_ref(&self, caller: &str, session: &SessionId) -> Option<String> {
        let slot = self.slot(caller).await;
        let slot = slot.lock().await;
        slot.as_ref()
            .filter(|live| live.session.id == *session)
            .map(|live| self.live_session_ref(live))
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
    pub async fn admitted_count(&self) -> usize {
        let slots: Vec<_> = self.callers.lock().await.values().cloned().collect();
        let count = slots
            .iter()
            .filter(|slot| {
                slot.try_lock().ok().is_some_and(|live| {
                    live.as_ref()
                        .is_some_and(|live| live.launch.admitted(&live.session.native_id))
                })
            })
            .count();
        count
            + if let Some(claude) = &self.claude {
                claude.sessions().await.len()
            } else {
                0
            }
    }
    /// Runs a user-session management operation. `principal` is the daemon-stamped
    /// caller identity from the route binding, never one claimed in the request.
    pub fn user_session(
        &self,
        principal: Option<&subc_protocol::Principal>,
        op: crate::user_bridge::Op,
    ) -> Value {
        if !crate::user_bridge::permitted(principal) {
            return json!({"ok":false,"error":"caller_not_permitted"});
        }
        match &self.user {
            Some(user) => user.dispatch(&self.bridge, principal, op),
            None => json!({"ok":false,"error":"user_bridge_disabled"}),
        }
    }
    pub async fn shutdown(&self) {
        if let Some(user) = &self.user {
            user.shutdown();
        }
        if let Some(claude) = &self.claude {
            claude.shutdown().await;
        }
        let slots: Vec<_> = self.callers.lock().await.values().cloned().collect();
        for slot in slots {
            if let Some(mut live) = slot.lock().await.take() {
                self.bridge.close_launch(&live.launch).await;
                let _ = live.runner.close_session(&live.session).await;
                let _ = live.host.shutdown().await;
            }
        }
    }
    pub async fn magic_context_admitted(&self) -> bool {
        self.config.magic_context.enabled
            && self
                .sessions()
                .await
                .iter()
                .any(|s| s.harness == HarnessIdentity::Opencode && s.lane == "v1")
    }
    /// Admitted sessions for `harness.describe`. Like `admitted_count`, a slot that is busy
    /// (for example mid-open) is skipped rather than making describe wait for a host.
    pub async fn sessions(&self) -> Vec<crate::management::SessionDescription> {
        let slots: Vec<_> = self.callers.lock().await.values().cloned().collect();
        let mut sessions = Vec::new();
        let mut busy = false;
        if let Some(claude) = &self.claude {
            sessions.extend(claude.sessions().await);
        }
        for slot in slots {
            let Ok(live) = slot.try_lock() else {
                busy = true;
                continue;
            };
            let Some(live) = live.as_ref() else { continue };
            if !live.launch.admitted(&live.session.native_id) {
                continue;
            }
            if self.ledger.lock().ok().is_some_and(|ledger| {
                matches!(
                    ledger.agent_write_allowed(&live.session.id),
                    Err(thalamus_harness::ledger::LedgerError::Refused(
                        thalamus_harness::ledger::LedgerRefusal::SessionMoving { holder: Some(_) }
                    ))
                )
            }) {
                continue;
            }
            sessions.push(crate::management::SessionDescription {
                ended: None,
                harness: live.session.host.harness,
                lane: live.lane.name().into(),
                model: live.model.clone(),
                native_id: live.session.native_id.clone(),
                native_tools: live.native_registrations.clone(),
                project_root: live
                    .project_root
                    .as_ref()
                    .map(|root| root.to_string_lossy().into_owned()),
                session: live.session.id.clone(),
                turn_end_quality: live.turn_end_quality,
                unreachable: live.native_unreachable.clone(),
                version: live.lane.version().into(),
            });
        }
        if !busy {
            sessions.extend(self.lost_sessions(&sessions));
        }
        sessions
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
fn lane_facts(lane: Lane) -> HostFacts {
    let mut facts = facts();
    let hooks = match lane {
        Lane::V1 => vec![
            "experimental.chat.messages.transform",
            "tool.execute.before",
        ],
        Lane::V2 => vec!["session.context", "tool.execute.before"],
        Lane::Pi => vec!["pi.context", "pi.before_provider_request", "pi.tool_call"],
    };
    facts.capabilities.hooks = Capability::Host {
        value: hooks
            .into_iter()
            .map(|name| HookCapability {
                name: name.into(),
                kind: HookKind::Gate,
            })
            .collect(),
    };
    facts
}
pub fn describe() -> Value {
    json!({"harness":"opencode","lane":"v1","version":"1.18.35","capabilities":{
        "runner":true,"bridge":true,"steer":"native","steer_interrupts_tools":false,
        "queue":"emulated","start_turn_idle":true,"interrupt":true,"transcript_pages":false,
        "turn_end_quality":"weak","system_notice":"emulated","ui_notice":false,
        "hooks":{"gate":["experimental.chat.messages.transform","tool.execute.before"],"observe":["event","chat.message","tool.execute.after"]},
        "history_transform":false,"magic_context":false,"native_tools":false,
        "tools":"unverified","replaces_builtins":"unverified","tool_loading":"unverified",
        "wire_only":["history_transform"],"emulated_history":"not_used"
    },"limits":{"sessions_per_caller":1,"cross_launch_resume":false,"managed_history":false}})
}
pub fn descriptions() -> Vec<Value> {
    let mut v2 = describe();
    v2["lane"] = json!("v2");
    v2["version"] = json!("2.0.26");
    v2["capabilities"]["turn_end_quality"] = json!("strong");
    v2["capabilities"]["system_notice"] = json!("native");
    v2["capabilities"]["hooks"] = json!({"gate":["session.context","tool.execute.before"],"observe":Lane::V2.observe_hooks()});
    let mut pi = describe();
    pi["harness"] = json!("pi");
    pi["lane"] = json!("rpc");
    pi["version"] = json!(Lane::Pi.version());
    pi["capabilities"]["system_notice"] = json!("native");
    pi["capabilities"]["transcript_pages"] = json!(true);
    pi["capabilities"]["native_tools_reason"] = json!(crate::pi::NATIVE_TOOLS_UNAVAILABLE);
    pi["capabilities"]["hooks"] = json!({"gate":["pi.context","pi.before_provider_request","pi.tool_call"],"observe":Lane::Pi.observe_hooks()});
    vec![describe(), v2, pi, crate::claude::describe()]
}

#[cfg(test)]
#[path = "opencode_tests.rs"]
mod tests;
