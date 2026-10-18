//! Module-owned headless Claude sessions. Credentials remain a separate gateway facility.
use crate::{
    core_client::{self, CoreClient},
    health::Health,
    management::{SessionScope, SharedLedger},
    opencode::{OpenOptions, Refusal},
    Error,
};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex as StdMutex, RwLock,
    },
    time::Duration,
};
use thalamus_harness::{
    contract::*,
    ledger::{DeliveryRequest, Receipt},
};
use thalamus_harness_claude::{
    host, mcp,
    runner::{self, ToolUseOwners},
    transcript,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    sync::{Mutex, Notify},
    task::JoinHandle,
};
use uuid::Uuid;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub gateway_registration: bool,
    pub executable: PathBuf,
    pub mod_dir: PathBuf,
    pub gateway_url: String,
    #[serde(default = "default_model")]
    pub model: String,
}
fn default_model() -> String {
    "claude-sonnet-4-5".into()
}
fn process_exit_reason(status: &std::process::ExitStatus) -> ExitReason {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        ExitReason::from_exit_status(status.code(), status.signal())
    }
    #[cfg(not(unix))]
    {
        ExitReason::from_exit_status(status.code(), None)
    }
}
impl Config {
    pub fn check(&self) -> Result<(), Error> {
        let loopback = self
            .gateway_url
            .strip_prefix("http://")
            .and_then(|authority| {
                authority
                    .trim_end_matches('/')
                    .parse::<std::net::SocketAddr>()
                    .ok()
            })
            .is_some_and(|address| {
                address.ip() == std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
                    && address.port() != 0
            });
        if !self.executable.is_absolute()
            || !self.mod_dir.is_absolute()
            || !self.mod_dir.is_dir()
            || !loopback
            || self.model.is_empty()
        {
            return Err("invalid Claude configuration".into());
        }
        Ok(())
    }
}

// The main conversational agents (heads) run in the operator's front end, never
// in a module-launched Claude process. Before heads can launch here, read the
// daemon's authoritative head/worker/ephemeral kind rather than a caller's claim.
fn is_worker_launch() -> bool {
    true
}

struct Clock;
impl runner::Clock for Clock {
    fn now(&self) -> thalamus_harness::ledger::Timestamp {
        crate::now()
    }
}
struct Current(Arc<dyn CoreClient>, Arc<Admission>);
#[async_trait]
impl runner::Currentness for Current {
    async fn still_current(
        &self,
        effect_id: &DeliveryId,
        session: &SessionId,
        class: DeliveryClass,
    ) -> Result<bool, runner::CurrentnessError> {
        if !self.1.initialized.load(Ordering::Acquire) {
            let mut first = self.1.first.lock().unwrap();
            match first.as_ref() {
                Some((id, _)) if id != effect_id => {
                    return Err(runner::CurrentnessError::Unavailable)
                }
                None => *first = Some((effect_id.clone(), tokio::time::Instant::now())),
                _ => {}
            }
        }
        match core_client::still_current(
            self.0.as_ref(),
            &core_client::CurrentRequest {
                effect_id: effect_id.clone(),
                session: session.clone(),
                class,
            },
        )
        .await
        {
            core_client::Currentness::Current => Ok(true),
            core_client::Currentness::NotCurrent { .. } => Ok(false),
            _ => Err(runner::CurrentnessError::Unavailable),
        }
    }
}
struct DenyConsent;
#[async_trait]
impl runner::Consent for DenyConsent {
    async fn decide(&self, _: runner::ConsentAsk) -> runner::protocol_shim::PermissionDecision {
        runner::protocol_shim::PermissionDecision::Deny {
            message: "host permission carrier unavailable; use module tools or ask in text".into(),
        }
    }
}
struct Admission {
    allowed: AtomicBool,
    initialized: AtomicBool,
    first: StdMutex<Option<(DeliveryId, tokio::time::Instant)>>,
}
impl runner::Admission for Admission {
    fn admitted(&self, _: &NativeSessionId) -> bool {
        self.allowed.load(Ordering::Acquire)
    }
}
struct History(PathBuf);
impl runner::LandingReader for History {
    fn landing(&self, uuid: Uuid, text: &str) -> runner::Landing {
        match transcript::SessionFile::open(&self.0).map(|s| s.landing(uuid, text)) {
            Ok(transcript::Landing::Landed { row }) => runner::Landing::Landed {
                row: MessageId(row.to_string()),
            },
            Ok(transcript::Landing::Absent) => runner::Landing::Absent,
            _ if !self.0.exists() => runner::Landing::Absent,
            _ => runner::Landing::Conflict,
        }
    }
}
#[derive(Default)]
struct Carrier {
    runner: RwLock<Option<(runner::Session, SessionHandle)>>,
    admission: RwLock<Option<Arc<Admission>>>,
    lane: Option<Arc<crate::native_tools::Lane>>,
}
impl mcp::ToolUseOwners for Carrier {
    fn owner(&self, id: &str) -> Option<mcp::AgentRef> {
        if !self.admission.read().ok()?.as_ref().is_some_and(|a| {
            a.allowed.load(Ordering::Acquire) && a.initialized.load(Ordering::Acquire)
        }) {
            return None;
        }
        self.runner
            .read()
            .ok()?
            .as_ref()?
            .0
            .owners()
            .owner(id)
            .map(|o| mcp::AgentRef(o.0))
    }
}
#[async_trait]
impl mcp::ToolCarrier for Carrier {
    fn call_deadline(&self, name: &str, args: &Value) -> Option<Duration> {
        let lane = self.lane.as_ref()?;
        let catalog = lane.catalog();
        let tool = catalog["tools"]
            .as_array()?
            .iter()
            .find(|t| t["name"] == name)?;
        let tool = serde_json::from_value(tool.clone()).ok()?;
        Some(Duration::from_millis(lane.deadline(&tool, args)))
    }

    async fn execute(
        &self,
        owner: mcp::AgentRef,
        name: &str,
        call_id: &str,
        args: Value,
    ) -> Result<Value, mcp::ToolError> {
        // Claude subagents share MCP, but their native id conveys no tool authority.
        // Core must map that id to a daemon execution scope before it can call tools;
        // otherwise a subagent could inherit permissions reserved for its parent.
        if !self
            .admission
            .read()
            .ok()
            .and_then(|a| a.clone())
            .is_some_and(|a| {
                a.allowed.load(Ordering::Acquire) && a.initialized.load(Ordering::Acquire)
            })
        {
            return Err(tool_error("session_gone"));
        }
        if owner.0 != "head" {
            return Err(tool_error("subagent_scope_unavailable"));
        }
        let (runner, session) = self
            .runner
            .read()
            .ok()
            .and_then(|r| r.clone())
            .ok_or_else(|| tool_error("session_gone"))?;
        let lane = self
            .lane
            .as_ref()
            .ok_or_else(|| tool_error("tool_not_selected"))?;
        match lane
            .execute(
                crate::lanes::Runner::Claude(runner),
                session,
                name,
                call_id,
                args,
            )
            .await
        {
            crate::native_tools::Outcome::Completed { result } => Ok(result),
            outcome => {
                let code = match &outcome {
                    crate::native_tools::Outcome::OutcomeUnknown { code }
                    | crate::native_tools::Outcome::ProviderError { code, .. } => code.clone(),
                    crate::native_tools::Outcome::Cancelled => "cancelled".into(),
                    crate::native_tools::Outcome::DeadlineExceeded => "deadline_exceeded".into(),
                    _ => "provider_unavailable: aft".into(),
                };
                Err(mcp::ToolError {
                    code,
                    message: serde_json::to_string(&outcome).unwrap_or_default(),
                })
            }
        }
    }
}
fn tool_error(code: &str) -> mcp::ToolError {
    mcp::ToolError {
        code: code.into(),
        message: code.into(),
    }
}

struct Live {
    native_policy: Vec<crate::native_tools::Selection>,
    runner: runner::Session,
    session: SessionHandle,
    description: crate::management::SessionDescription,
    scope: Option<SessionScope>,
    admission: Arc<Admission>,
    stop: Arc<Notify>,
    monitor: JoinHandle<Result<(), String>>,
    mcp: mcp::McpServer,
    carrier: Arc<Carrier>,
}
type Slot = Arc<Mutex<Option<Live>>>;
pub struct Manager {
    gateway: RwLock<Option<Arc<dyn crate::gateway_client::GatewayClient>>>,
    config: Config,
    root: PathBuf,
    ledger: SharedLedger,
    core: Arc<dyn CoreClient>,
    health: Arc<Health>,
    workers: Arc<StdMutex<super::claude_workers::Workers>>,
    callers: Mutex<BTreeMap<String, Slot>>,
    started: tokio::sync::watch::Receiver<Option<bool>>,
    collector: StdMutex<Option<JoinHandle<()>>>,
}
impl Manager {
    pub fn new(
        config: Config,
        root: PathBuf,
        ledger: SharedLedger,
        core: Arc<dyn CoreClient>,
        health: Arc<Health>,
    ) -> Result<Self, Error> {
        config.check()?;
        let gateway = if config.gateway_registration {
            Some(Arc::new(crate::gateway_client::LiveGateway::from_process(
                root.clone(),
            )?)
                as Arc<dyn crate::gateway_client::GatewayClient>)
        } else {
            None
        };
        let workers = Arc::new(StdMutex::new(super::claude_workers::Workers::open(&root)?));
        let (ready, started) = tokio::sync::watch::channel(None);
        let maintenance_workers = workers.clone();
        let maintenance_health = health.clone();
        let inventory = root.join("processes");
        let collector = tokio::spawn(async move {
            let swept = host::sweep(inventory.clone())
                .await
                .is_ok_and(|r| r.refused.is_empty());
            let no_live_records = !inventory.exists()
                || std::fs::read_dir(&inventory).is_ok_and(|entries| {
                    !entries.flatten().any(|e| {
                        e.file_name().to_string_lossy().starts_with("claude-")
                            && e.path().extension().is_some_and(|x| x == "json")
                    })
                });
            let recovered = swept
                && no_live_records
                && maintenance_workers
                    .lock()
                    .unwrap()
                    .recover(crate::now())
                    .is_ok();
            ready.send_replace(Some(recovered));
            if !recovered {
                maintenance_health.host_for(
                    "claude-retention",
                    Some("worker orphan recovery failed".into()),
                );
                return;
            }
            let mut ticks = tokio::time::interval(Duration::from_secs(30));
            loop {
                ticks.tick().await;
                let failed = maintenance_workers
                    .lock()
                    .unwrap()
                    .collect(crate::now())
                    .is_err();
                maintenance_health.host_for(
                    "claude-retention",
                    failed.then(|| "worker retention failed".into()),
                );
            }
        });
        Ok(Self {
            gateway: RwLock::new(gateway),
            config,
            root,
            ledger,
            core,
            health,
            workers,
            callers: Mutex::new(BTreeMap::new()),
            started,
            collector: StdMutex::new(Some(collector)),
        })
    }
    #[cfg(test)]
    fn use_gateway_for_tests(&self, gateway: Arc<dyn crate::gateway_client::GatewayClient>) {
        *self.gateway.write().unwrap() = Some(gateway);
    }
    async fn startup(&self) -> Result<(), Refusal> {
        let mut started = self.started.clone();
        loop {
            let ready = *started.borrow_and_update();
            match ready {
                Some(true) => return Ok(()),
                Some(false) => return Err(Refusal::HostUnavailable),
                None => started
                    .changed()
                    .await
                    .map_err(|_| Refusal::HostUnavailable)?,
            }
        }
    }
    async fn slot(&self, caller: &str) -> Slot {
        self.callers
            .lock()
            .await
            .entry(caller.into())
            .or_insert_with(|| Arc::new(Mutex::new(None)))
            .clone()
    }
    pub async fn owns(&self, caller: &str) -> bool {
        self.slot(caller).await.lock().await.is_some()
    }
    pub(crate) async fn current_session(&self, caller: &str) -> Option<SessionHandle> {
        self.slot(caller)
            .await
            .lock()
            .await
            .as_ref()
            .filter(|live| {
                live.admission.allowed.load(Ordering::Acquire)
                    && live.runner.liveness() != runner::Liveness::Gone
            })
            .map(|live| live.session.clone())
    }
    pub async fn open(
        &self,
        caller: &str,
        options: OpenOptions<'_>,
        provider: Option<Arc<dyn crate::native_tools::Provider>>,
    ) -> Result<SessionHandle, Refusal> {
        self.startup().await?;
        if options.requires_magic_context {
            return Err(Refusal::UnsupportedPolicy);
        }
        let project = options.project_root.ok_or(Refusal::ProjectRootNotApplied)?;
        let model = options
            .model
            .cloned()
            .unwrap_or(crate::management::OpenModel {
                id: self.config.model.clone(),
                provider: "anthropic".into(),
            });
        if model.provider != "anthropic" {
            return Err(Refusal::UnsupportedPolicy);
        }
        let slot = self.slot(caller).await;
        let mut slot = slot.lock().await;
        if let Some(live) = slot.as_ref() {
            if live.scope.as_ref() != options.scope
                || live.description.model.as_ref() != Some(&model)
                || live.native_policy != options.native_tools
            {
                return Err(Refusal::UnsupportedPolicy);
            }
            if live.description.project_root.as_deref() != project.to_str() {
                return Err(Refusal::ProjectRootMismatch(
                    crate::management::RootSource::OpenSession,
                ));
            }
            if options.native.is_some_and(|n| n != &live.session.native_id) {
                return Err(Refusal::ResumeUnsupported);
            }
            if !live.admission.allowed.load(Ordering::Acquire)
                || live.runner.liveness() == runner::Liveness::Gone
            {
                return Err(Refusal::HostUnavailable);
            }
            return Ok(live.session.clone());
        }
        // Astrocyte can acknowledge a finished worker's directory at any time. Do not
        // resume another process into that directory while retention may delete it.
        if options.native.is_some() {
            return Err(Refusal::ResumeUnsupported);
        }
        let lane = match (provider, options.scope) {
            _ if options.native_tools.is_empty() => None,
            (Some(provider), Some(scope)) => Some(
                crate::native_tools::Lane::freeze(
                    provider,
                    self.ledger.clone(),
                    scope.clone(),
                    options.native_tools,
                )
                .await
                .map_err(Refusal::NativeTools)?,
            ),
            _ => None,
        };
        let native_registrations = lane
            .as_ref()
            .map(|l| l.registrations().to_vec())
            .unwrap_or_default();
        let native_unreachable = lane
            .as_ref()
            .map(|lane| lane.unreachable().to_vec())
            .unwrap_or_default();
        let lane = lane.filter(|lane| !lane.is_empty());
        let tools = lane
            .as_ref()
            .map(|l| {
                l.catalog()["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|t| mcp::ToolDefinition {
                        name: t["name"].as_str().unwrap().into(),
                        description: t["description"].as_str().unwrap().into(),
                        input_schema: t["input_schema"].clone(),
                    })
                    .collect()
            })
            .unwrap_or_default();
        let carrier = Arc::new(Carrier {
            lane,
            ..Default::default()
        });
        let mcp = mcp::McpServer::bind(
            tools,
            carrier.clone(),
            carrier.clone(),
            mcp::DEFAULT_ATTRIBUTION_WAIT,
        )
        .await
        .map_err(|_| Refusal::TransportUnavailable)?;
        let mcp_config = json!({"mcpServers":{"thalamus":{"type":"http","url":mcp.endpoint(),"headers":{"Authorization":mcp.authorization()}}}});
        assert!(is_worker_launch());
        let worker = self
            .workers
            .lock()
            .unwrap()
            .create()
            .map_err(|_| Refusal::TransportUnavailable)?;
        let id = Uuid::new_v4();
        let instance_token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        let gateway = self.gateway.read().unwrap().clone();
        let launch = match gateway {
            Some(gateway) => match crate::gateway_client::Launch::register(
                gateway,
                instance_token.clone(),
                id.to_string(),
                &model.id,
            )
            .await
            {
                Ok(launch) => Some(launch),
                Err(_) => {
                    let _ = self
                        .workers
                        .lock()
                        .unwrap()
                        .done(&worker.worker_id, crate::now());
                    return Err(Refusal::HostUnavailable);
                }
            },
            None => None,
        };
        let plan = host::LaunchPlan {
            executable: self.config.executable.clone(),
            project_root: project.into(),
            data_dir: self.root.clone(),
            session: host::SessionStart::New(id),
            model: model.id.clone(),
            mod_dir: self.config.mod_dir.clone(),
            mcp_config,
            settings: json!({"permissions":{"allow":["mcp__thalamus__*"]}}),
            disallowed_tools: vec![
                "Bash",
                "Read",
                "Edit",
                "Write",
                "NotebookEdit",
                "CronCreate",
                "CronDelete",
                "CronList",
                "ScheduleWakeup",
                "Workflow",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            append_system_prompt: None,
            gateway_url: self.config.gateway_url.clone(),
            credential: host::LaunchCredential::opaque_instance(instance_token)
                .map_err(|_| Refusal::HostUnavailable)?,
        };
        let child = match host::start_worker(plan, worker.path.clone()).await {
            Ok(child) => child,
            Err(_) => {
                if let Some(launch) = &launch {
                    // A start error does not prove child exit. Report refused so
                    // provider requests cannot use the warmed credential, but keep
                    // the token/session registration until expiry or recovery
                    // confirms that any partially launched child is gone.
                    let _ = launch.admission(false).await;
                }
                let _ = self
                    .workers
                    .lock()
                    .unwrap()
                    .done(&worker.worker_id, crate::now());
                return Err(Refusal::HostUnavailable);
            }
        };
        self.attach(
            caller,
            options.session_id.cloned(),
            options.scope.cloned(),
            options.native_tools.to_vec(),
            native_registrations,
            native_unreachable,
            project.into(),
            model,
            worker,
            mcp,
            carrier,
            child,
            launch,
            &mut slot,
        )
        .await
    }
    #[allow(clippy::too_many_arguments)]
    async fn attach(
        &self,
        caller: &str,
        session_id: Option<SessionId>,
        scope: Option<SessionScope>,
        native_policy: Vec<crate::native_tools::Selection>,
        native_registrations: Vec<crate::native_tools::Registration>,
        native_unreachable: Vec<String>,
        project: PathBuf,
        model: crate::management::OpenModel,
        worker: super::claude_workers::Root,
        mcp: mcp::McpServer,
        carrier: Arc<Carrier>,
        child: host::HostChild,
        launch: Option<Arc<crate::gateway_client::Launch>>,
        slot: &mut Option<Live>,
    ) -> Result<SessionHandle, Refusal> {
        let session = SessionHandle {
            id: session_id
                .unwrap_or_else(|| SessionId(format!("claude-{}", child.record.session_id))),
            native_id: NativeSessionId(child.record.session_id.to_string()),
            host: HostHandle {
                id: HostId(worker.worker_id.clone()),
                harness: HarnessIdentity::ClaudeCode,
            },
        };
        let path = host::session_file(&worker.path, &project, child.record.session_id);
        let record = thalamus_harness::agent_data::SessionRecord {
            harness: HarnessIdentity::ClaudeCode,
            native_id: session.native_id.clone(),
            project_root: project.to_string_lossy().into_owned(),
            lane: "stream-json".into(),
        };
        if self
            .ledger
            .lock()
            .unwrap()
            .register_agent_session(&session.id, &record, Some(&path))
            .inspect_err(|_| {
                tracing::error!(target: "ledger", reason = "register_agent_session_failed", "ledger write failed");
            })
            .is_err()
        {
            if host::stop(child).await.is_ok() {
                if let Some(launch) = &launch {
                    let _ = launch.unregister().await;
                }
            }
            let _ = self
                .workers
                .lock()
                .unwrap()
                .done(&worker.worker_id, crate::now());
            return Err(Refusal::TransportUnavailable);
        }
        let admission = Arc::new(Admission {
            allowed: AtomicBool::new(true),
            initialized: AtomicBool::new(false),
            first: StdMutex::new(None),
        });
        *carrier.admission.write().unwrap() = Some(admission.clone());
        let stop = Arc::new(Notify::new());
        let pipe_closed = Arc::new(Notify::new());
        let host::HostChild {
            stdin,
            stdout,
            mut exit,
            record,
        } = child;
        // The CLI emits init only after a prompt. Keep the pipe bounded and revoke
        // admission before exposing a bad init to the runner or allowing later sends.
        let (read, mut forwarded) = tokio::io::duplex(256 * 1024);
        let init_admission = admission.clone();
        let init_stop = stop.clone();
        let report_pipe_closed = pipe_closed.clone();
        let init_model = model.id.clone();
        let init_health = self.health.clone();
        let init_caller = caller.to_owned();
        let init_launch = launch.clone();
        let pipe = tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if let Ok(value) = serde_json::from_str::<Value>(&line) {
                    if value["type"] == "system" && value["subtype"] == "init" {
                        let valid = valid_init(&value, &init_model);
                        let reported = match &init_launch {
                            Some(launch) => launch.admission(valid).await.is_ok(),
                            None => true,
                        };
                        if !valid || !reported {
                            init_admission.allowed.store(false, Ordering::Release);
                            init_health
                                .bridge_for(&init_caller, Some("Claude init refused".into()));
                            init_stop.notify_one();
                            report_pipe_closed.notify_one();
                            return;
                        }
                        init_admission.initialized.store(true, Ordering::Release);
                        init_health.bridge_for(&init_caller, None);
                    }
                }
                if forwarded.write_all(line.as_bytes()).await.is_err()
                    || forwarded.write_all(b"\n").await.is_err()
                {
                    break;
                }
            }
            report_pipe_closed.notify_one();
        });
        let (runner, actor) = runner::Runner::spawn(
            session.id.clone(),
            session.native_id.clone(),
            read,
            stdin,
            runner::Seams {
                ledger: self.ledger.clone(),
                currentness: Arc::new(Current(self.core.clone(), admission.clone())),
                clock: Arc::new(Clock),
                admission: admission.clone(),
                landing: Arc::new(History(path)),
                consent: Arc::new(DenyConsent),
            },
            runner::RunnerOptions::default(),
        )
        .map_err(|_| Refusal::HostUnavailable)?;
        *carrier.runner.write().unwrap() = Some((runner.clone(), session.clone()));
        let monitor_stop = stop.clone();
        let monitor_pipe_closed = pipe_closed.clone();
        let process_identity = record.process.clone();
        let monitor_admission = admission.clone();
        let monitor_runner = runner.clone();
        let monitor_health = self.health.clone();
        let monitor_caller = caller.to_owned();
        let workers = self.workers.clone();
        let monitor_carrier = carrier.clone();
        let mut renewals = tokio::time::interval_at(
            tokio::time::Instant::now() + crate::gateway_client::RENEW_INTERVAL,
            crate::gateway_client::RENEW_INTERVAL,
        );
        let monitor = tokio::spawn(async move {
            let mut ticks = tokio::time::interval(Duration::from_secs(1));
            let result = loop {
                tokio::select! {
                    biased;
                    _ = monitor_stop.notified() => {
                        monitor_admission.allowed.store(false, Ordering::Release);
                        actor.abort();
                        pipe.abort();
                        let _ = actor.await;
                        match host::stop_process(record, true).await {
                            Ok(_) => break exit.await.map(|_| ExitReason::Stopped).map_err(|e| e.to_string()),
                            Err(_) => return Err("Claude stop failed; worker remains active".into()),
                        }
                    }
                    status = &mut exit => break status.map(|status| process_exit_reason(&status)).map_err(|e| e.to_string()),
                    _ = monitor_pipe_closed.notified() => {
                        let process_is_still_ours = thalamus_harness::process_identity::read_identity(process_identity.pid)
                            .ok()
                            .flatten()
                            .is_some_and(|current| current == process_identity);
                        if process_is_still_ours {
                            // The stdout reader ended while the identity-checked host process
                            // remained alive, so this is a lost transport rather than an exit.
                            break Ok(ExitReason::TransportLost);
                        }
                    }
                    _ = ticks.tick() => {
                        if !monitor_admission.initialized.load(Ordering::Acquire) && monitor_admission.first.lock().unwrap().as_ref().is_some_and(|(_, since)| since.elapsed() >= Duration::from_secs(30)) { monitor_stop.notify_one(); }
                        monitor_health.session_for(&monitor_caller, json!({"harness":"claude-code","lane":"stream-json","turn_end_quality":"weak","liveness":format!("{:?}",monitor_runner.liveness()).to_lowercase(),"credentials":if launch.is_some() { "gateway-registered" } else { "disabled" }}));
                    }
                    _ = renewals.tick(), if launch.is_some() => {
                        if launch.as_ref().unwrap().renew().await.is_err() {
                            monitor_admission.allowed.store(false, Ordering::Release);
                            monitor_health.bridge_for(&monitor_caller, Some("gateway registration renewal failed".into()));
                            monitor_stop.notify_one();
                        }
                    }
                }
            };
            monitor_admission.allowed.store(false, Ordering::Release);
            let unregister = match &launch {
                Some(launch) if result.is_ok() => launch
                    .unregister()
                    .await
                    .map_err(|_| "gateway unregister failed".to_owned()),
                Some(launch) => {
                    let _ = launch.admission(false).await;
                    Ok(())
                }
                None => Ok(()),
            };
            let exit_reason = result.as_ref().copied().unwrap_or(ExitReason::Unknown);
            let _ = monitor_runner.host_exited(exit_reason).await;
            if let Some(lane) = &monitor_carrier.lane {
                lane.close().await;
            }
            *monitor_carrier.runner.write().unwrap() = None;
            monitor_health.host_for(&monitor_caller, Some("Claude process exited".into()));
            tracing::info!(target: "host", reason = "host_stop", "Claude harness process exited");
            workers
                .lock()
                .unwrap()
                .done(&worker.worker_id, crate::now())
                .inspect_err(|_| {
                    tracing::error!(target: "ledger", reason = "worker_done_write_failed", "ledger write failed");
                })
                .map_err(|_| "worker done write failed".to_owned())?;
            result.and(unregister)
        });
        let description = crate::management::SessionDescription {
            ended: None,
            harness: HarnessIdentity::ClaudeCode,
            lane: "stream-json".into(),
            model: Some(model),
            native_id: session.native_id.clone(),
            native_tools: native_registrations,
            project_root: project.to_str().map(str::to_owned),
            session: session.id.clone(),
            turn_end_quality: Quality::Weak,
            unreachable: native_unreachable,
            version: host::ACCEPTED[0].into(),
        };
        self.health.host_for(caller, None);
        self.health
            .bridge_for(caller, Some("Claude init pending first prompt".into()));
        self.health
            .native_tools_for(caller, carrier.lane.is_some(), None);
        *slot = Some(Live {
            runner,
            session: session.clone(),
            description,
            native_policy,
            scope,
            admission,
            stop,
            monitor,
            mcp,
            carrier,
        });
        Ok(session)
    }
    pub async fn access(&self, caller: &str, id: &SessionId) -> Result<runner::Session, Refusal> {
        let slot = self.slot(caller).await;
        let live = slot.lock().await;
        let live = live
            .as_ref()
            .filter(|l| l.session.id == *id)
            .ok_or(Refusal::NotAdmitted)?;
        if !live.admission.allowed.load(Ordering::Acquire)
            || live.runner.liveness() == runner::Liveness::Gone
        {
            return Err(Refusal::SessionGone);
        }
        self.ledger
            .lock()
            .unwrap()
            .agent_write_allowed(id)
            .map_err(|_| Refusal::TransportUnavailable)?;
        Ok(live.runner.clone())
    }
    pub async fn deliver(
        &self,
        caller: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        self.access(caller, &request.session)
            .await
            .map_err(|e| {
                if e == Refusal::NotAdmitted {
                    DeliverError::NotAdmitted
                } else {
                    DeliverError::SessionGone
                }
            })?
            .deliver(request)
            .await
            .map_err(deliver_error)
    }
    pub async fn interrupt(&self, caller: &str, id: &SessionId) -> Result<(), InterruptError> {
        self.access(caller, id)
            .await
            .map_err(|_| InterruptError::NotAdmitted)?
            .interrupt()
            .await
            .map_err(|_| InterruptError::TransportUnavailable)
    }
    pub async fn close(&self, caller: &str, id: &SessionId) -> Result<(), CloseSessionError> {
        let slot = self.slot(caller).await;
        let mut slot = slot.lock().await;
        if slot.as_ref().is_none_or(|l| l.session.id != *id) {
            return Err(CloseSessionError::NotAdmitted);
        }
        let live = slot.take().unwrap();
        live.admission.allowed.store(false, Ordering::Release);
        live.stop.notify_one();
        let stopped = live
            .monitor
            .await
            .map_err(|_| CloseSessionError::TransportUnavailable)?;
        if let Some(lane) = &live.carrier.lane {
            lane.close().await;
        }
        live.mcp.shutdown().await;
        *live.carrier.runner.write().unwrap() = None;
        self.health.session_closed(caller);
        self.health.native_tools_closed(caller);
        self.health.host_for(caller, None);
        self.health.bridge_for(caller, None);
        stopped.map_err(|_| CloseSessionError::TransportUnavailable)
    }
    pub async fn sessions(&self) -> Vec<crate::management::SessionDescription> {
        let slots: Vec<_> = self.callers.lock().await.values().cloned().collect();
        slots
            .into_iter()
            .filter_map(|s| {
                s.try_lock().ok().and_then(|l| {
                    l.as_ref()
                        .filter(|l| l.admission.allowed.load(Ordering::Acquire))
                        .map(|l| l.description.clone())
                })
            })
            .collect()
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
            .map(|live| live.description.native_tools.clone())
            .unwrap_or_default()
    }
    pub(crate) async fn native_unreachable(&self, caller: &str) -> Vec<String> {
        self.slot(caller)
            .await
            .lock()
            .await
            .as_ref()
            .map(|live| live.description.unreachable.clone())
            .unwrap_or_default()
    }
    pub async fn shutdown(&self) {
        let callers: Vec<_> = self.callers.lock().await.keys().cloned().collect();
        for caller in callers {
            let id = self
                .slot(&caller)
                .await
                .lock()
                .await
                .as_ref()
                .map(|l| l.session.id.clone());
            if let Some(id) = id {
                let _ = self.close(&caller, &id).await;
            }
        }
    }
}
impl Drop for Manager {
    fn drop(&mut self) {
        for slot in self.callers.get_mut().values() {
            if let Ok(live) = slot.try_lock() {
                if let Some(live) = live.as_ref() {
                    live.admission.allowed.store(false, Ordering::Release);
                    live.stop.notify_one();
                }
            }
        }
        if let Some(task) = self.collector.get_mut().unwrap().take() {
            task.abort();
        }
    }
}

pub(crate) fn deliver_error(error: runner::RunnerError) -> DeliverError {
    match error {
        runner::RunnerError::NotAdmitted => DeliverError::NotAdmitted,
        runner::RunnerError::Gone => DeliverError::SessionGone,
        _ => DeliverError::TransportUnavailable,
    }
}
fn valid_init(init: &Value, model: &str) -> bool {
    init["model"] == model
        && init["plugins"]
            .as_array()
            .is_some_and(|p| p.len() == 1 && p[0]["source"] == "thalamus@inline")
        && init["mcp_servers"].as_array().is_some_and(|m| {
            m.len() == 1 && m[0]["name"] == "thalamus" && m[0]["status"] == "connected"
        })
        && init
            .get("setting_sources")
            .is_none_or(|s| s.as_array().is_some_and(Vec::is_empty))
}
pub fn describe() -> Value {
    json!({"harness":"claude-code","lane":"stream-json","version":host::ACCEPTED[0],"capabilities":{"runner":true,"bridge":true,"steer":"native","steer_interrupts_tools":false,"queue":"emulated","start_turn_idle":true,"interrupt":true,"turn_end_quality":"weak","system_notice":"emulated","ui_notice":false,"tools":"mcp","transcript_pages":false,"tool_loading":"unverified","wire_only":["history_transform","cache_markers","outbound_validation"]},"limits":{"sessions_per_caller":1,"cross_launch_resume":false,"credentials":"gateway-registration-opt-in","init_admission":"gateway-held-when-registered"}})
}

#[cfg(test)]
#[path = "claude_tests.rs"]
mod tests;
