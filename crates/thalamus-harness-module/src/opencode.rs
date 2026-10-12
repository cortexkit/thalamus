//! Owns one private server and admitted session per authenticated management caller.
use crate::{
    bridge::{Bridge, Launch},
    core_client::{self, CoreClient},
    health::Health,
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
    runner::{self, Admission, Runner, RunnerOptions},
};
use tokio::sync::Mutex;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub executable: PathBuf,
    pub plugin: PathBuf,
    #[serde(default = "empty_object")]
    pub providers: Value,
    #[serde(default)]
    pub magic_context: MagicContextConfig,
    #[serde(default)]
    pub native_tools: crate::native_tools::Config,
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
    fn launch(&self) -> Result<Option<host::MagicContextLaunch>, Error> {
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
impl Config {
    pub fn from_env() -> Result<Self, Error> {
        let path = std::env::var_os("THALAMUS_HARNESS_CONFIG")
            .ok_or("OpenCode adapter configuration is missing")?;
        Self::from_path(path.into())
    }
    pub(crate) fn from_path(path: PathBuf) -> Result<Self, Error> {
        let config: Self = serde_json::from_slice(&std::fs::read(path)?)?;
        std::fs::read(&config.plugin)?;

        Ok(config)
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
    host: host::HostHandle,
    launch: Launch,
    runner: Runner,
    session: SessionHandle,
    monitor: tokio::task::JoinHandle<()>,
    scope: Option<crate::management::SessionScope>,
    /// The root the session was opened with. It is checked against the configured Magic
    /// Context and native-tools roots and recorded, but does not yet choose the root those
    /// lanes use; they still take theirs from module configuration.
    project_root: Option<PathBuf>,
    model: Option<crate::management::OpenModel>,
    turn_end_quality: Quality,
}
impl Drop for Live {
    fn drop(&mut self) {
        self.launch.revoke();
        self.monitor.abort();
    }
}
type Slot = Arc<Mutex<Option<Live>>>;
pub struct Manager {
    config: Config,
    root: PathBuf,
    bridge: Bridge,
    ledger: SharedLedger,
    core: Arc<dyn CoreClient>,
    clock: Arc<dyn runner::Clock>,
    health: Arc<Health>,
    callers: Mutex<BTreeMap<String, Slot>>,
    native_provider: Option<Arc<dyn crate::native_tools::Provider>>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Refusal {
    NotAdmitted,
    UnsupportedPolicy,
    ResumeUnsupported,
    HostUnavailable,
    SessionGone,
    TransportUnavailable,
    ProviderCatalogUnavailable,
    ScopeNotCarrier,
    ProjectRootMismatch(crate::management::RootSource),
}
/// Everything one open asks for. `project_root` and `model` are `None` only for in-process
/// callers predating them; the management wire always supplies a checked root.
#[derive(Clone, Copy, Default)]
pub struct OpenOptions<'a> {
    pub native: Option<&'a NativeSessionId>,
    pub requires_magic_context: bool,
    pub scope: Option<&'a crate::management::SessionScope>,
    pub project_root: Option<&'a std::path::Path>,
    pub model: Option<&'a crate::management::OpenModel>,
}
impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Refusal {}
impl Manager {
    pub fn new(
        config: Config,
        root: PathBuf,
        ledger: SharedLedger,
        core: Arc<dyn CoreClient>,
        health: Arc<Health>,
    ) -> Result<Self, Error> {
        std::fs::read(&config.plugin)?;
        let native_provider = crate::native_tools::SubcProvider::from_config(&config.native_tools)?;
        health.native_tools_configured(config.native_tools.enabled);
        health.magic_context_configured(
            config.magic_context.enabled,
            config
                .magic_context
                .config_path
                .as_ref()
                .is_some_and(|p| p.is_absolute()),
        );
        Ok(Self {
            config,
            root,
            bridge: Bridge::start(health.clone())?,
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
    /// Project roots this configuration is bound to. Magic Context and native tools each
    /// take a root from module configuration, so an open naming a different root would get
    /// a session bound to the wrong project.
    fn configured_roots(&self) -> Vec<(crate::management::RootSource, &std::path::Path)> {
        use crate::management::RootSource;
        let mut roots = Vec::new();
        if self.config.magic_context.enabled {
            if let Some(root) = &self.config.magic_context.project_root {
                roots.push((RootSource::MagicContext, root.as_path()));
            }
        }
        if self.config.native_tools.enabled {
            if let Some(root) = &self.config.native_tools.project_root {
                roots.push((RootSource::NativeTools, root.as_path()));
            }
        }
        roots
    }
    pub async fn open_session(
        &self,
        caller: &str,
        options: OpenOptions<'_>,
    ) -> Result<SessionHandle, Refusal> {
        let OpenOptions {
            native,
            requires_magic_context,
            scope,
            project_root,
            model,
        } = options;
        if let Some(root) = project_root {
            // `OpenParams::check` has already refused a relative root. With no configured
            // root nothing in the session is bound to a project yet, so the root is accepted
            // and only recorded on the session, where a reopen must repeat it.
            if let Some((source, _)) = self
                .configured_roots()
                .into_iter()
                .find(|(_, configured)| *configured != root)
            {
                return Err(Refusal::ProjectRootMismatch(source));
            }
        }
        if requires_magic_context && !self.config.magic_context.enabled {
            return Err(Refusal::UnsupportedPolicy);
        }
        let magic_context = self.config.magic_context.launch().map_err(|_| {
            self.health
                .magic_context_failure("magic_context_launch_config_invalid");
            Refusal::UnsupportedPolicy
        })?;
        let slot = self.slot(caller).await;
        let mut live = slot.lock().await;
        if let Some(existing) = live.as_mut() {
            if existing.scope.as_ref() != scope || existing.model.as_ref() != model {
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
            if existing.host.endpoint().health_version().await.is_err() {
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
        let native_tools = match (&self.native_provider, scope) {
            (Some(provider), Some(scope)) => Some(
                crate::native_tools::Lane::freeze(
                    provider.clone(),
                    self.ledger.clone(),
                    scope.clone(),
                )
                .await
                .map_err(|outcome| match outcome {
                    crate::native_tools::Outcome::ProviderError { code, .. }
                        if code == "scope_not_carrier" =>
                    {
                        Refusal::ScopeNotCarrier
                    }
                    _ => Refusal::ProviderCatalogUnavailable,
                })?,
            ),
            _ => None,
        };
        let offered = native_tools.is_some();
        if self.config.native_tools.enabled {
            self.health.native_tools_for(
                caller,
                offered,
                (!offered).then_some("no session scope: provider tools not offered"),
            );
        }
        let launch = self
            .bridge
            .launch_with_lanes(magic_context.clone(), native_tools)
            .map_err(|_| Refusal::HostUnavailable)?;
        launch.require_scope(self.config.native_tools.enabled && scope.is_none());
        let result = host::start_managed(
            host::HostConfig {
                executable: self.config.executable.clone(),
                state_dir: self.root.join(&name),
                inventory_dir: self.root.join("hosts"),
            },
            host::BridgeLaunch {
                plugin: self.config.plugin.clone(),
                url: self.bridge.url.clone(),
                token: launch.token.clone(),
                providers: self.config.providers.clone(),
                magic_context,
                native_tools: offered,
                disabled_builtins: Vec::new(),
                own_compaction: false,
            },
        )
        .await;
        let mut host = match result {
            Ok(host) => host,
            Err(error) => {
                self.bridge.revoke(&launch);
                self.health.host_for(
                    caller,
                    Some(format!("private host startup failed: {error}")),
                );
                return Err(Refusal::HostUnavailable);
            }
        };
        self.health.host_for(caller, None);
        let runner = Runner::new(
            runner::ServerEndpoint {
                base_url: host.endpoint().base_url.clone(),
                password: host.endpoint().password.clone(),
            },
            self.ledger.clone(),
            Arc::new(Current(self.core.clone())),
            self.clock.clone(),
            facts(),
            RunnerOptions {
                admission: Arc::new(launch.clone()),
                // An open's model wins over the configured default; the session keeps it.
                model: match model {
                    Some(model) => Some(json!({"providerID":model.provider,"modelID":model.id})),
                    None => self
                        .config
                        .providers
                        .get("model")
                        .and_then(Value::as_str)
                        .and_then(|s| s.split_once('/'))
                        .map(|(provider, model)| json!({"providerID":provider,"modelID":model})),
                },
                ..RunnerOptions::default()
            },
        )
        .map_err(|_| Refusal::HostUnavailable)?;
        let handle = HostHandle {
            id: HostId(name),
            harness: HarnessIdentity::Opencode,
        };
        let plan = LaunchPlan {
            arguments: vec![],
            permission_rules: vec![],
        };
        match tokio::time::timeout_at(deadline, runner.open_session(&handle, &plan))
            .await
            .unwrap_or(Err(OpenSessionError::TransportUnavailable))
        {
            Ok(session) => {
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
                let endpoint = host.endpoint().clone();
                let log = host.log_path();
                let credential = launch.clone();
                let health = self.health.clone();
                let monitor_caller = caller.to_owned();
                let monitor = tokio::spawn(async move {
                    let mut ticks = tokio::time::interval(std::time::Duration::from_secs(1));
                    loop {
                        ticks.tick().await;
                        if endpoint.health_version().await.is_err() {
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
                    host,
                    launch,
                    runner,
                    session: session.clone(),
                    monitor,
                    scope: scope.cloned(),
                    project_root: project_root.map(std::path::Path::to_path_buf),
                    model: model.cloned(),
                    turn_end_quality,
                });
                Ok(session)
            }
            Err(error) => {
                self.bridge.revoke(&launch);
                let _ = host.shutdown().await;
                self.health
                    .bridge_for(caller, Some("plugin admission not recorded".into()));
                Err(if error == OpenSessionError::NotAdmitted {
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
        if live.session.id != *session || !live.launch.admitted(&live.session.native_id) {
            return Err(Refusal::NotAdmitted);
        }
        if live.host.endpoint().health_version().await.is_err() {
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
        runner
            .submit(&session, request)
            .await
            .map_err(|error| match error {
                runner::RunnerError::NotAdmitted => DeliverError::NotAdmitted,
                runner::RunnerError::Ledger(thalamus_harness::ledger::LedgerError::Refused(
                    thalamus_harness::ledger::LedgerRefusal::DeliveryIdTextMismatch
                    | thalamus_harness::ledger::LedgerRefusal::DeliveryIdMetadataMismatch
                    | thalamus_harness::ledger::LedgerRefusal::CallerIdReuse,
                )) => DeliverError::DeliveryIdReuse,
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
    pub async fn close(&self, caller: &str, session: &SessionId) -> Result<(), CloseSessionError> {
        let slot = self.slot(caller).await;
        let mut slot = slot.lock().await;
        if slot.as_ref().is_none_or(|live| live.session.id != *session) {
            return Err(CloseSessionError::NotAdmitted);
        }
        let mut live = slot.take().ok_or(CloseSessionError::NotAdmitted)?;
        self.health.native_tools_closed(caller);
        self.bridge.revoke(&live.launch);
        let closed = live.runner.close_session(&live.session).await;
        live.host
            .shutdown()
            .await
            .map_err(|_| CloseSessionError::TransportUnavailable)?;
        closed?;
        Ok(())
    }
    pub async fn admitted_count(&self) -> usize {
        let slots: Vec<_> = self.callers.lock().await.values().cloned().collect();
        slots
            .iter()
            .filter(|slot| {
                slot.try_lock().ok().is_some_and(|live| {
                    live.as_ref()
                        .is_some_and(|live| live.launch.admitted(&live.session.native_id))
                })
            })
            .count()
    }
    pub async fn shutdown(&self) {
        let slots: Vec<_> = self.callers.lock().await.values().cloned().collect();
        for slot in slots {
            if let Some(mut live) = slot.lock().await.take() {
                self.bridge.revoke(&live.launch);
                let _ = live.runner.close_session(&live.session).await;
                let _ = live.host.shutdown().await;
            }
        }
    }
    pub async fn magic_context_admitted(&self) -> bool {
        self.config.magic_context.enabled && self.admitted_count().await > 0
    }
    /// Admitted sessions for `harness.describe`. Like `admitted_count`, a slot that is busy
    /// (for example mid-open) is skipped rather than making describe wait for a host.
    pub async fn sessions(&self) -> Vec<crate::management::SessionDescription> {
        let slots: Vec<_> = self.callers.lock().await.values().cloned().collect();
        let mut sessions = Vec::new();
        for slot in slots {
            let Ok(live) = slot.try_lock() else { continue };
            let Some(live) = live.as_ref() else { continue };
            if !live.launch.admitted(&live.session.native_id) {
                continue;
            }
            sessions.push(crate::management::SessionDescription {
                harness: live.session.host.harness,
                model: live.model.clone(),
                native_id: live.session.native_id.clone(),
                project_root: live
                    .project_root
                    .as_ref()
                    .map(|root| root.to_string_lossy().into_owned()),
                session: live.session.id.clone(),
                turn_end_quality: live.turn_end_quality,
            });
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

#[cfg(test)]
#[path = "opencode_tests.rs"]
mod tests;
