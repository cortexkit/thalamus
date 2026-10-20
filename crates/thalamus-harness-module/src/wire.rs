use crate::{
    cli,
    core_client::{spawn_drainer, SubcCoreClient},
    health::Health,
    management::{self, Request, SharedLedger},
    Error, MODULE_ID,
};
use cortexkit_store::SqliteStore;
use cortexkit_store_types::StorageDescriptor;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_protocol::{
    manifest::*,
    session::{HealthStatus, ModuleControlRequest, ModuleControlResponse},
    ErrorBody, Flags, Frame, FrameType, ModuleHelloAckBody, ModuleHelloBody, Priority,
    PROTOCOL_VERSION,
};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use thalamus_harness::ledger::{HoldLimit, Ledger};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    sync::mpsc,
};

const HELLO_TIMEOUT: Duration = Duration::from_secs(30);
const QUEUE_CAPACITY: usize = 64;
const MAX_REQUEST_BYTES: usize = 64 * 1024;
/// The llm-runner contract's transport frame limit, 4,194,304 bytes including the
/// 21-byte frame header (CONTRACT.md §2 and §12, where the same limit bounds replies).
/// It is the only limit on a runner operation's request: a `session.send` carries its
/// prompt and system text whole, and Magic Context's historian system prompt alone is
/// about 63 KB, so the 64 KiB cap above, meant for management requests, does not
/// apply to runner operations.
pub(crate) const RUNNER_FRAME_LIMIT: usize = 4_194_304;
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

const DECLARE_AGENT_DATA: bool = true;

fn agent_data_roles(declare_agent_data: bool) -> Vec<ProviderRole> {
    if !declare_agent_data {
        return Vec::new();
    }
    vec![ProviderRole::InternalService {
        service_id: cortexkit_role_agent_data::SERVICE_ID.into(),
        transport: InternalTransport::Bulk,
        agent_facing: false,
        operations: cortexkit_role_agent_data::REQUIRED_OPS
            .iter()
            .map(|s| s.to_string())
            .collect(),
    }]
}

pub fn manifest(nonce: Option<subc_os::LaunchNonceSource>) -> ModuleManifest {
    manifest_declaring(nonce, DECLARE_AGENT_DATA)
}

/// Allow tests to exercise discovery with the agent-data participant declared or omitted.
pub(crate) fn manifest_declaring(
    nonce: Option<subc_os::LaunchNonceSource>,
    declare_agent_data: bool,
) -> ModuleManifest {
    ModuleManifest::builder(MODULE_ID, env!("CARGO_PKG_VERSION"))
        .trust_tier(Some(TrustTier::FirstParty))
        .capabilities(Some(CapabilityDeclarations {
            provides: if declare_agent_data {
                vec![cortexkit_role_agent_data::PROVIDES.into(), subc_protocol::scope::FLOW_SCOPES_CAPABILITY.into()]
            } else {
                vec![subc_protocol::scope::FLOW_SCOPES_CAPABILITY.into()]
            },
            requires: vec![],
            must_never_reach: vec![],
        }))
        .provides(agent_data_roles(declare_agent_data).into_iter().chain([ProviderRole::ManagementSurface {
            operations: vec![
                ManagementOperation { name: "events_get".into(), kind: ManagementOperationKind::Query, description: None },
                ManagementOperation { name: "harness.read".into(), kind: ManagementOperationKind::Query, description: None },
                ManagementOperation { name: "harness.status".into(), kind: ManagementOperationKind::Query, description: None },
                ManagementOperation {
                    name: "harness.describe".into(),
                    kind: ManagementOperationKind::Query,
                    description: None,
                },
                ManagementOperation {
                    name: "harness.open".into(), kind: ManagementOperationKind::Mutate, description: None,
                },
                ManagementOperation {
                    name: "harness.close".into(), kind: ManagementOperationKind::Mutate, description: None,
                },
                ManagementOperation {
                    name: "harness.delete".into(), kind: ManagementOperationKind::Mutate, description: None,
                },
                ManagementOperation {
                    name: "harness.interrupt".into(), kind: ManagementOperationKind::Mutate, description: None,
                },
                ManagementOperation {
                    name: "harness.deliver".into(),
                    kind: ManagementOperationKind::Mutate,
                    description: None,
                },
            ],
            // The supervisor supplies THALAMUS_HARNESS_CONFIG with these module-owned launch settings.
            config_schema: serde_json::json!({"type":"object","properties":{"allowed_roots":{"type":"array","items":{"type":"string"},"default":[]},"session_events":{"type":"boolean","default":false},"executable":{"type":"string"},"plugin":{"type":"string"},"providers":{"type":"object"},"opencode_rows":{"type":"object","properties":{"database":{"type":"string"},"server_url":{"type":"string"},"busy_timeout_ms":{"type":"integer","minimum":0}},"required":["database","server_url"],"additionalProperties":false},"native_tools":{"type":"object","properties":{"enabled":{"type":"boolean","default":false},"connection_file":{"type":"string"},"project_root":{"type":"string"}},"additionalProperties":false},"mc_ui":{"type":"object","properties":{"enabled":{"type":"boolean","default":false},"connection_file":{"type":"string"}},"additionalProperties":false}},"required":["executable","plugin"],"additionalProperties":false}),
            observability: vec![],
            identity_scope: vec![IdentityScope::Project, IdentityScope::Session],
            concurrency: Concurrency::ModuleManaged,
        }]).collect())
        .bindings(Some(Bindings {
            storage: StorageBinding {
                kind: StorageKind::Sqlite,
                scope: StorageScope::Project,
                owns_schema: true,
            },
            vault_grants: vec![],
            identity: IdentityBinding {
                requires: vec![],
                optional: vec![],
            },
        }))
        // The compaction advance notice (`compaction.advanced`) is published on its
        // contract subject but not declared here: manifest event names admit no dots,
        // and a module needs no declaration to publish under its own prefix.
        .events(Some(crate::session_events::EVENT_NAMES.iter().map(|name| EventDeclaration::new(*name, 1).with_headers(vec!["session_ref".into()])).collect()))
        .provenance(Some(cli::provenance(nonce)))
        .build()
}
/// Host compaction providers for runner sessions: provider routes, advance notices
/// and `view_ready` intake on the module's bus connection, and the shim's step hook.
fn start_compaction(
    runner: &Arc<crate::runner::Runner>,
    manager: &Arc<crate::opencode::Manager>,
    store: &Arc<cortexkit_store::SqliteStore>,
    bus: Arc<crate::session_events::live::LiveBus>,
    connection_file: std::path::PathBuf,
) {
    let routes = crate::compaction::client::SubcRoutes::new(connection_file);
    match crate::compaction::service::Compaction::open(
        store.clone(),
        Arc::new(routes),
        bus.clone(),
        Arc::new(|| crate::now().0),
    ) {
        Ok(compaction) => {
            runner.set_compaction(compaction);
            runner.spawn_view_consumer(bus);
            manager.set_step_hook(Arc::new(crate::runner::compaction::Steps(Arc::downgrade(
                runner,
            ))));
        }
        Err(error) => {
            tracing::error!(target: "compaction", reason = "compaction_store_unavailable", error = %error, "compaction providers are not hosted");
        }
    }
}

fn flags() -> Flags {
    Flags::new(false, Priority::Passive, false)
}

pub async fn handshake<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    nonce: Option<&subc_os::LaunchNonce>,
) -> Result<ModuleHelloAckBody, Error> {
    let body = serde_json::to_vec(&ModuleHelloBody {
        manifest: manifest(nonce.map(|n| n.source())),
        protocol_ver: PROTOCOL_VERSION,
        control_ops: Some(vec![
            subc_protocol::session::MODULE_CONTROL_OP_HEALTH_CHECK.into()
        ]),
        launch_nonce: nonce.map(|n| n.value().to_owned()),
    })?;
    let hello = Frame::build(FrameType::Hello, flags(), 0, 0, 1, body)?;
    tokio::time::timeout(HELLO_TIMEOUT, async {
        write_frame(stream, &hello).await?;
        let frame = read_frame(stream)
            .await?
            .ok_or("daemon closed before HELLO_ACK")?;
        match frame.header.ty {
            FrameType::HelloAck => Ok(serde_json::from_slice(&frame.body)?),
            FrameType::Error => {
                let error: ErrorBody = serde_json::from_slice(&frame.body)?;
                Err(format!("HELLO refused: {} — {}", error.code, error.message).into())
            }
            other => Err(format!("expected HELLO_ACK, got {other:?}").into()),
        }
    })
    .await
    .map_err(|_| "HELLO_ACK timed out")?
}

/// The host-readiness reason when the OpenCode adapter has no usable configuration.
pub(crate) const OPENCODE_CONFIG_UNAVAILABLE: &str = "OpenCode configuration missing or unreadable";

pub fn open_ledger(
    ack: &ModuleHelloAckBody,
) -> Result<(Arc<SqliteStore>, SharedLedger, PathBuf), Error> {
    let descriptor: StorageDescriptor = serde_json::from_value(
        ack.storage
            .clone()
            .ok_or("HELLO_ACK has no storage descriptor")?,
    )?;
    if descriptor.module_id != MODULE_ID {
        return Err("storage descriptor belongs to another module".into());
    }
    let root = match &descriptor.backend {
        cortexkit_store_types::StorageBackend::Sqlite { path } => PathBuf::from(path)
            .parent()
            .ok_or("store path has no parent")?
            .to_path_buf(),
        _ => return Err("harness ledger requires sqlite storage".into()),
    };
    let store = Arc::new(cortexkit_store::open_sqlite(&descriptor)?);
    let mut ledger = Ledger::open(store.clone(), HoldLimit(60_000))?;
    ledger.restart_sweep(crate::now()).inspect_err(|_| {
        tracing::error!(target: "ledger", reason = "restart_sweep_failed", "ledger write failed");
    })?;
    Ok((store, Arc::new(Mutex::new(ledger)), root))
}

pub(crate) fn configure_opencode(
    config: Result<crate::opencode::Config, Error>,
    root: PathBuf,
    ledger: SharedLedger,
    store: Arc<SqliteStore>,
    client: Arc<dyn crate::core_client::CoreClient>,
    health: Arc<Health>,
) -> Option<Arc<crate::opencode::Manager>> {
    match config.and_then(|config| {
        crate::opencode::Manager::new_with_store(
            config,
            root,
            ledger,
            client,
            health.clone(),
            Some(store),
        )
    }) {
        Ok(manager) => Some(Arc::new(manager)),
        Err(_) => {
            health.host(Some(OPENCODE_CONFIG_UNAVAILABLE.into()));
            // No session has been launched, so there is no handshake failure to report.
            // Configuration failure belongs to host readiness, not bridge handshake health.
            None
        }
    }
}

type RuntimeConfig = (
    Result<crate::opencode::Config, Error>,
    Option<crate::opencode_rows::Config>,
);

fn runtime_config() -> Result<RuntimeConfig, Error> {
    let Some(path) = std::env::var_os("THALAMUS_HARNESS_CONFIG") else {
        return Ok((crate::opencode::Config::from_env(), None));
    };
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(_) => return Ok((crate::opencode::Config::from_env(), None)),
    };
    match serde_json::from_slice::<serde_json::Value>(&bytes) {
        Ok(value) if value.get("opencode_rows").is_some() => parse_runtime_config(&bytes),
        _ => Ok((crate::opencode::Config::from_env(), None)),
    }
}

pub(crate) fn parse_runtime_config(bytes: &[u8]) -> Result<RuntimeConfig, Error> {
    let mut value: serde_json::Value = serde_json::from_slice(bytes)?;
    let rows = value
        .as_object_mut()
        .and_then(|v| v.remove("opencode_rows"));
    let rows = rows.map(serde_json::from_value).transpose()?;
    // Manager::new_with_store still validates executable/plugin paths and host
    // feature combinations. Only the rows block is removed before decoding the
    // launch settings; their other unknown keys continue to refuse.
    Ok((serde_json::from_value(value).map_err(Error::from), rows))
}

pub async fn run(connection_file_path: PathBuf) -> Result<(), Error> {
    run_inner(connection_file_path, |_| {}).await
}

/// Run the normal module with an adapter-observation seam for private-bus tests.
/// The callback receives the configured publisher, never a substitute transport.
#[cfg(feature = "test-support")]
pub async fn run_with_session_events(
    connection_file_path: PathBuf,
    observe: impl FnOnce(Arc<crate::session_events::Publisher>),
) -> Result<(), Error> {
    run_inner(connection_file_path, observe).await
}

async fn run_inner(
    connection_file_path: PathBuf,
    observe: impl FnOnce(Arc<crate::session_events::Publisher>),
) -> Result<(), Error> {
    // Both module HELLO and SDK consumer authentication use subc_os::launch_nonce().
    // It caches the daemon's secret because the inherited pipe is readable only once.
    let nonce = subc_os::launch_nonce()?;
    let connection = connection_file::read(&connection_file_path).inspect_err(|_| {
        tracing::error!(target: "control", reason = "connection_file_unavailable", "daemon connection failed");
    })?;
    let endpoint = connection
        .endpoints
        .first()
        .ok_or("connection file has no endpoints")?;
    let mut stream = tokio::time::timeout(
        HELLO_TIMEOUT,
        TcpStream::connect(format!("{}:{}", endpoint.host, endpoint.port)),
    )
    .await??;
    authenticate_client(&mut stream, &connection, Duration::from_secs(2)).await?;
    let ack = handshake(&mut stream, nonce.as_ref()).await.inspect_err(|_| {
        tracing::error!(target: "control", reason = "module_handshake_failed", "daemon handshake failed");
    })?;
    let health = Arc::new(Health::default());
    health.connected(true);
    let boot = tokio::task::spawn_blocking(move || open_ledger(&ack)).await?;
    let (ledger, drainer, manager, door, participant, runner) = match boot {
        Ok((store, ledger, root)) => {
            health.storage(None);
            // Declare this module's backup catalog before anything is served: Engram
            // reads the file beside `store.db` at capture time, and a module that never
            // wrote one is absent from every backup. The write is best effort, so its
            // failure is reported on health and the module keeps serving.
            health.engram_catalog(crate::engram_catalog::write_at_start_in(&root));
            let door: Arc<dyn thalamus_harness::agent_data::Door + Send + Sync> = Arc::new(
                crate::engram_door::EngramDoor::new(crate::engram_door::LiveClient::new(
                    connection_file_path.clone(),
                    root.clone(),
                    nonce.as_ref(),
                )),
            );
            // Receipts and currentness checks for the runner's own deliveries are answered
            // locally; everything else still reaches core.
            let wake = Arc::new(tokio::sync::Notify::new());
            let client: Arc<dyn crate::core_client::CoreClient> =
                Arc::new(crate::runner::RunnerCore::new(
                    Arc::new(SubcCoreClient::new(
                        connection_file_path.clone(),
                        root.clone(),
                    )),
                    wake.clone(),
                ));
            let (config, rows) = runtime_config()?;
            let opencode1 = config
                .as_ref()
                .ok()
                .filter(|c| c.opencode2.is_none() && !c.executable.as_os_str().is_empty())
                .map(|c| c.native_tools.clone());
            let participant =
                crate::agent_data::Participant::open(store.clone(), rows)?.map(Arc::new);
            let manager = configure_opencode(
                config,
                root.clone(),
                ledger.clone(),
                store.clone(),
                client.clone(),
                health.clone(),
            );
            // Session events and compaction notices share one renewable bus credential.
            let bus = Arc::new(crate::session_events::live::LiveBus::new(
                connection_file_path.clone(),
                root.clone(),
            ));
            if let Some(events) = manager
                .as_ref()
                .and_then(|manager| manager.session_events.as_ref())
            {
                events.start_with_bus(bus.clone());
                observe(events.clone());
            }
            let runner = match (&manager, opencode1) {
                (Some(manager), Some(native_tools)) => {
                    let plans = crate::native_tools::SubcProvider::from_config(&native_tools)
                        .ok()
                        .flatten();
                    crate::runner::Runner::new(
                        store.clone(),
                        ledger.clone(),
                        manager.clone(),
                        plans,
                        wake,
                    )
                    .inspect_err(|_| {
                        tracing::error!(target: "runner", reason = "runner_store_unavailable", "llm-runner surface disabled");
                    })
                    .ok()
                    .inspect(|runner| {
                        start_compaction(runner, manager, &store, bus.clone(), connection_file_path.clone())
                    })
                }
                _ => None,
            };
            let drainer = spawn_drainer(ledger.clone(), store, client, health.clone());
            (
                Some(ledger),
                Some(drainer),
                manager,
                door,
                participant,
                runner,
            )
        }
        Err(e) => {
            health.storage(Some(e.to_string()));
            (
                None,
                None,
                None,
                Arc::new(thalamus_harness::agent_data::UnwiredDoor)
                    as Arc<dyn thalamus_harness::agent_data::Door + Send + Sync>,
                None,
                None,
            )
        }
    };
    let watcher = runner.as_ref().map(|runner| runner.spawn_watcher());
    let (mut reader, mut writer) = tokio::io::split(stream);
    let (tx, mut rx) = mpsc::channel::<Frame>(QUEUE_CAPACITY);
    let mut writer_task = tokio::spawn(async move {
        while let Some(frame) = rx.recv().await {
            tokio::time::timeout(WRITE_TIMEOUT, write_frame(&mut writer, &frame)).await??;
        }
        Ok::<_, Error>(())
    });
    let result = tokio::select! {
        result = serve_with_participant(&mut reader, &tx, ledger.clone(), health.clone(), manager.clone(), door, participant, runner) => result,
        result = &mut writer_task => match result { Ok(Ok(())) => Ok(()), Ok(Err(e)) => Err(e), Err(e) => Err(e.into()) },
    };
    if let Some(watcher) = watcher {
        watcher.abort();
    }
    if let Some(manager) = manager {
        manager.shutdown().await;
    }
    health.connected(false);
    if let Some(task) = drainer {
        task.abort();
    }
    writer_task.abort();
    if let Some(ledger) = ledger {
        tokio::task::spawn_blocking(move || -> Result<(), Error> {
            ledger
                .lock()
                .map_err(|_| "ledger mutex poisoned")?
                .restart_sweep(crate::now()).inspect_err(|_| {
                    tracing::error!(target: "ledger", reason = "shutdown_sweep_failed", "ledger write failed");
                })?;
            Ok(())
        })
        .await??;
    }
    result
}

fn reply(request: &Frame, ty: FrameType, value: serde_json::Value) -> Result<Frame, Error> {
    Ok(Frame::build_with_version(
        request.header.ver,
        ty,
        flags(),
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        serde_json::to_vec(&value)?,
    )?)
}
fn error(request: &Frame, code: &str, message: &str) -> Result<Frame, Error> {
    reply(
        request,
        FrameType::Error,
        serde_json::json!({"code":code,"message":message}),
    )
}
async fn send(tx: &mpsc::Sender<Frame>, frame: Frame) -> Result<(), Error> {
    tokio::time::timeout(WRITE_TIMEOUT, tx.send(frame))
        .await
        .map_err(|_| "control egress congested")?
        .map_err(|_| "control writer closed")?;
    Ok(())
}

struct Job {
    frame: Frame,
    request: Request,
    caller: Option<String>,
    principal: Option<subc_protocol::Principal>,
    scope: Option<subc_protocol::scope::ScopeStamp>,
}
struct Worker(tokio::task::JoinHandle<()>);
impl Drop for Worker {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub async fn serve<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    ledger: Option<SharedLedger>,
    health: Arc<Health>,
) -> Result<(), Error> {
    serve_with_manager(reader, tx, ledger, health, None).await
}
pub async fn serve_with_manager<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    ledger: Option<SharedLedger>,
    health: Arc<Health>,
    manager: Option<Arc<crate::opencode::Manager>>,
) -> Result<(), Error> {
    serve_with_door(
        reader,
        tx,
        ledger,
        health,
        manager,
        Arc::new(thalamus_harness::agent_data::UnwiredDoor),
    )
    .await
}

pub async fn serve_with_door<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    ledger: Option<SharedLedger>,
    health: Arc<Health>,
    manager: Option<Arc<crate::opencode::Manager>>,
    door: Arc<dyn thalamus_harness::agent_data::Door + Send + Sync>,
) -> Result<(), Error> {
    serve_with_participant(reader, tx, ledger, health, manager, door, None, None).await
}

/// Serve with the `llm-runner/v1` surface wired to `runner`, as the module does when it
/// hosts OpenCode 1 sessions.
pub async fn serve_with_runner<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    ledger: Option<SharedLedger>,
    health: Arc<Health>,
    manager: Option<Arc<crate::opencode::Manager>>,
    runner: Option<Arc<crate::runner::Runner>>,
) -> Result<(), Error> {
    serve_with_participant(
        reader,
        tx,
        ledger,
        health,
        manager,
        Arc::new(thalamus_harness::agent_data::UnwiredDoor),
        None,
        runner,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn serve_with_participant<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    ledger: Option<SharedLedger>,
    health: Arc<Health>,
    manager: Option<Arc<crate::opencode::Manager>>,
    door: Arc<dyn thalamus_harness::agent_data::Door + Send + Sync>,
    participant: Option<Arc<crate::agent_data::Participant>>,
    runner: Option<Arc<crate::runner::Runner>>,
) -> Result<(), Error> {
    let mut subscriptions =
        std::collections::HashMap::<(u16, u32, u64), tokio::task::AbortHandle>::new();
    let mut runner_jobs = tokio::task::JoinSet::new();
    let events = manager.as_ref().and_then(|m| m.session_events.clone());
    let queries = Arc::new(crate::session_events::scope_query::Queries::default());
    let worker_queries = queries.clone();
    let mut routes = std::collections::BTreeMap::<
        (u16, u32),
        (
            String,
            Option<subc_protocol::Principal>,
            subc_protocol::RouteTarget,
            Option<subc_protocol::scope::ScopeStamp>,
            Option<subc_protocol::BindIdentity>,
        ),
    >::new();
    // The role versions each route's consumer declared at route.bind, kept beside
    // `routes` under the same key.
    let mut role_versions =
        std::collections::BTreeMap::<(u16, u32), std::collections::BTreeMap<String, String>>::new();
    let (work_tx, mut work_rx) = mpsc::channel::<Job>(QUEUE_CAPACITY);
    let egress = tx.clone();
    let worker_health = health.clone();
    let worker_ledger = ledger.clone();
    let _worker = Worker(tokio::spawn(async move {
        let mut jobs = tokio::task::JoinSet::new();
        loop {
            let job = tokio::select! {
                Some(_) = jobs.join_next(), if !jobs.is_empty() => continue,
                job = work_rx.recv(), if jobs.len() < QUEUE_CAPACITY => match job { Some(job) => job, None => break },
            };
            let shared = worker_ledger.clone();
            let manager = manager.clone();
            let worker_health = worker_health.clone();
            let egress = egress.clone();
            let queries = worker_queries.clone();
            jobs.spawn(async move {
                let event_stamp = if manager.as_ref().is_some_and(|m| m.session_events.is_some()) {
                    if let Request::Open { params } = &job.request {
                        if params.scope.as_ref().is_some_and(|scope| Some(&scope.owner) == job.principal.as_ref()) {
                            queries.resolve(params.scope.as_ref().expect("scope checked"), &egress).await
                        } else { None }
                    } else { None }
                } else { None };
                let result = match job.request {
                    Request::Open { ref params }
                        if params.scope.as_ref().zip(job.scope.as_ref()).is_some_and(|(scope, stamp)| {
                            scope.owner != stamp.owner || scope.scope_ref != stamp.scope_ref || scope.epoch != stamp.scope_epoch
                        }) => {
                        Ok(serde_json::json!({"ok":false,"error":"scope_not_carrier"}))
                    }
                    Request::Open { ref params }
                        if params
                            .scope
                            .as_ref()
                            .is_some_and(|scope| Some(&scope.owner) != job.principal.as_ref()) =>
                    {
                        // Only the daemon-attested scope owner may assign its scope
                        // to a host; otherwise a local caller could borrow the module's
                        // carrier authority for another agent's provider tools.
                        Ok(serde_json::json!({"ok":false,"error":"scope_owner_mismatch"}))
                    }
                    Request::Describe {} => {
                        let mut description = management::describe();
                        if let Some(manager) = manager.as_ref() {
                            description["admitted_adapters"] =
                                serde_json::json!(manager.admitted_count().await);
                            description["sessions"] = serde_json::json!(manager.sessions().await);
                        }
                        let (status, reason, metrics) = worker_health.report();
                        if let Some(native) = metrics["components"].get("native_tools") {
                            description["adapters"][0]["native_tools"] = native.clone();
                            description["adapters"][0]["capabilities"]["native_tools"] =
                                native["offered"].clone();
                            if native["offered"] == true {
                                description["adapters"][0]["capabilities"]["tools"] =
                                    serde_json::json!("native");
                            }
                        }
                        description["health"] =
                            serde_json::json!({"status":status,"reason":reason,"metrics":metrics});
                        Ok(description)
                    }
                    request => match manager {
                        Some(manager) => {
                            management::dispatch_live_scoped(
                                request,
                                job.caller.as_deref(),
                                job.principal.as_ref(),
                                &manager,
                                event_stamp.as_ref(),
                            )
                            .await
                        }
                        None => tokio::task::spawn_blocking(move || {
                            management::dispatch(request, &shared.ok_or("ledger unavailable")?)
                        })
                        .await
                        .unwrap_or_else(|e| Err(e.into())),
                    },
                };
                let response = match result {
                    Ok(value) => {
                        crate::logging::refusal("management", &value);
                        reply(&job.frame, FrameType::Response, serde_json::json!({"result":value}))
                    }
                    Err(e) => {
                        tracing::warn!(target: "ledger", reason = "delivery_refused", "harness management operation failed");
                        error(&job.frame, "delivery_refused", &e.to_string())
                    }
                };
                if let Ok(frame) = response {
                    let _ = send(&egress, frame).await;
                }
            });
        }
    }));
    let mut agent_jobs = tokio::task::JoinSet::new();
    loop {
        let frame = match read_frame(reader).await? {
            Some(frame) => frame,
            None => return Ok(()),
        };
        if queries.receive(&frame) {
            continue;
        }
        match frame.header.ty {
            FrameType::Goodbye if frame.header.channel == 0 => return Ok(()),
            FrameType::Ping if frame.header.channel == 0 => {
                let pong = Frame::build_with_version(
                    frame.header.ver,
                    FrameType::Pong,
                    frame.header.flags,
                    0,
                    frame.header.epoch,
                    frame.header.corr,
                    vec![],
                )?;
                send(tx, pong).await?;
            }
            FrameType::Request if frame.header.channel == 0 => {
                let response = control(&frame, &health);
                if response.is_ok() {
                    if let Ok(body) = serde_json::from_slice::<serde_json::Value>(&frame.body) {
                        if body["op"] == "route.bind" {
                            if let Some(channel) = body["route_channel"]
                                .as_u64()
                                .and_then(|n| u16::try_from(n).ok())
                            {
                                // The authenticated daemon stamps scope/principal on route.bind.
                                // Use those stamps to isolate callers, never identity claimed in an RPC body.
                                let caller = if body["scope"].is_null() {
                                    format!("route:{channel}:{}", body["epoch"])
                                } else {
                                    management::caller_identity(&body["scope"], &body["principal"])
                                };
                                if let Some(epoch) =
                                    body["epoch"].as_u64().and_then(|n| u32::try_from(n).ok())
                                {
                                    let principal =
                                        serde_json::from_value(body["principal"].clone()).ok();
                                    if let Ok(target) =
                                        serde_json::from_value(body["target"].clone())
                                    {
                                        routes.retain(|(bound_channel, _), _| {
                                            *bound_channel != channel
                                        });
                                        role_versions.retain(|(bound_channel, _), _| {
                                            *bound_channel != channel
                                        });
                                        if let Ok(versions) =
                                            serde_json::from_value(body["role_versions"].clone())
                                        {
                                            role_versions.insert((channel, epoch), versions);
                                        }
                                        routes.insert(
                                            (channel, epoch),
                                            (
                                                caller,
                                                principal,
                                                target,
                                                serde_json::from_value(body["scope"].clone()).ok(),
                                                serde_json::from_value(body["identity"].clone())
                                                    .ok(),
                                            ),
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
                let response =
                    response.or_else(|e| error(&frame, "invalid_request", &e.to_string()));
                send(tx, response?).await?;
            }
            FrameType::Request => {
                let binding = routes
                    .get(&(frame.header.channel, frame.header.epoch))
                    .cloned();
                if binding.as_ref().is_some_and(|(_, _, target, _, _)| matches!(target, subc_protocol::RouteTarget::InternalService { module_id, service_id } if module_id == MODULE_ID && service_id == cortexkit_role_agent_data::SERVICE_ID)) {
                    let principal = binding.and_then(|(_, p, _, _, _)| p);
                    if !crate::agent_data::admitted(principal.as_ref()) {
                        send(tx, error(&frame, "caller_forbidden", "only entorhinal may move agent data")?).await?;
                        continue;
                    }
                    while agent_jobs.try_join_next().is_some() {}
                    if agent_jobs.len() >= QUEUE_CAPACITY {
                        send(tx, error(&frame, "unavailable", "bounded agent-data queue full")?).await?;
                        continue;
                    }
                    let shared = ledger.clone();
                    let egress = tx.clone();
                    let door = door.clone();
                    let participant = participant.clone();
                    agent_jobs.spawn(async move {
                        let bytes = frame.body.clone();
                        let result = tokio::task::spawn_blocking(move || crate::agent_data::dispatch_with_participant(shared.as_ref(), principal.as_ref(), &bytes, door.as_ref(), participant.as_deref())).await;
                        let result = result.unwrap_or_else(|e| Err(cortexkit_role_agent_data::errors::ErrorBody::new(cortexkit_role_agent_data::errors::RefusalCode::Unavailable, e.to_string())));
                        let response = match result {
                            Ok(value) => reply(&frame, FrameType::Response, serde_json::json!({"result":value})),
                            Err(body) => serde_json::to_value(body).map_err(Error::from).and_then(|body| reply(&frame, FrameType::Error, body)),
                        };
                        if let Ok(response) = response { let _ = send(&egress, response).await; }
                    });
                    continue;
                }
                if event_operation(&frame).is_some() {
                    while agent_jobs.try_join_next().is_some() {}
                    if agent_jobs.len() >= QUEUE_CAPACITY {
                        send(tx, error(&frame, "busy", "bounded query queue full")?).await?;
                        continue;
                    }
                    let events = events.clone();
                    let stamp = binding
                        .as_ref()
                        .and_then(|(_, _, _, stamp, _)| stamp.clone());
                    let principal = binding
                        .as_ref()
                        .and_then(|(_, principal, _, _, _)| principal.clone());
                    let egress = tx.clone();
                    agent_jobs.spawn(async move {
                        let response = tokio::task::spawn_blocking(move || {
                            event_request(
                                &frame,
                                events.as_deref(),
                                crate::session_events::Viewer {
                                    principal: principal.as_ref(),
                                    stamp: stamp.as_ref(),
                                },
                            )
                        })
                        .await;
                        if let Ok(Ok(response)) = response {
                            let _ = send(&egress, response).await;
                        }
                    });
                    continue;
                }
                if let Some(operation) = runner_operation(&frame) {
                    let (method, params) = match operation {
                        Ok(operation) => operation,
                        Err(refusal) => {
                            send(tx, refusal_frame(&frame, &refusal)?).await?;
                            continue;
                        }
                    };
                    while runner_jobs.try_join_next().is_some() {}
                    subscriptions.retain(|_, handle| !handle.is_finished());
                    let Some(runner) = runner.clone() else {
                        send(
                            tx,
                            error(
                                &frame,
                                "transient",
                                "the llm-runner surface is not available",
                            )?,
                        )
                        .await?;
                        continue;
                    };
                    let Some(identity) = binding
                        .as_ref()
                        .and_then(|(_, _, _, _, identity)| identity.clone())
                    else {
                        send(
                            tx,
                            error(&frame, "invalid_params", "the route has no bind identity")?,
                        )
                        .await?;
                        continue;
                    };
                    if runner_jobs.len() + subscriptions.len() >= QUEUE_CAPACITY {
                        send(tx, error(&frame, "transient", "bounded runner queue full")?).await?;
                        continue;
                    }
                    let runner_binding = crate::runner::Binding {
                        identity,
                        principal: binding
                            .as_ref()
                            .and_then(|(_, principal, _, _, _)| principal.clone()),
                        stamp: binding
                            .as_ref()
                            .and_then(|(_, _, _, stamp, _)| stamp.clone()),
                        role_versions: role_versions
                            .get(&(frame.header.channel, frame.header.epoch))
                            .cloned(),
                    };
                    let egress = tx.clone();
                    if method == cortexkit_role_llm_runner::ops::SESSION_SUBSCRIBE {
                        let key = (frame.header.channel, frame.header.epoch, frame.header.corr);
                        let handle = runner_jobs.spawn(subscribe_stream(
                            runner,
                            runner_binding,
                            params,
                            frame,
                            egress,
                        ));
                        subscriptions.insert(key, handle);
                    } else {
                        runner_jobs.spawn(async move {
                            let response = match runner.dispatch(&runner_binding, &frame.body).await
                            {
                                Ok(text) => runner_reply(&frame, &method, &text),
                                Err(refusal) => refusal_frame(&frame, &refusal),
                            };
                            if let Ok(frame) = response {
                                let _ = send(&egress, frame).await;
                            }
                        });
                    }
                    continue;
                }
                let parsed = if frame.body.len() <= MAX_REQUEST_BYTES {
                    serde_json::from_slice::<Request>(&frame.body).map_err(|e| e.to_string())
                } else {
                    Err("request exceeds 64 KiB".into())
                };
                match parsed {
                    Ok(request) => {
                        if let Err(job) = work_tx.try_send(Job {
                            frame,
                            request,
                            caller: binding.as_ref().map(|(caller, _, _, _, _)| caller.clone()),
                            scope: binding
                                .as_ref()
                                .and_then(|(_, _, _, stamp, _)| stamp.clone()),
                            principal: binding.and_then(|(_, principal, _, _, _)| principal),
                        }) {
                            send(
                                tx,
                                error(
                                    &job.into_inner().frame,
                                    "busy",
                                    "bounded dispatch queue full",
                                )?,
                            )
                            .await?;
                        }
                    }
                    Err(e) => send(tx, error(&frame, "invalid_request", &e)?).await?,
                }
            }
            FrameType::Cancel => {
                if let Some(handle) = subscriptions.remove(&(
                    frame.header.channel,
                    frame.header.epoch,
                    frame.header.corr,
                )) {
                    handle.abort();
                }
            }
            _ => {}
        }
    }
}

/// The method and params of a request this module's `llm-runner/v1` surface serves.
/// The runner operation a request frame carries, decided by its method and never by
/// its size, so a large runner request is never answered by the management parser.
/// `None` when the frame is not a runner operation. A runner operation whose frame is
/// above [`RUNNER_FRAME_LIMIT`] is refused `invalid_params`, naming its size and the
/// limit; the transport closes a connection that sends such a frame before it gets
/// here, so this only guards a transport that does not.
pub(crate) fn runner_operation(
    frame: &Frame,
) -> Option<Result<(String, serde_json::Value), crate::runner::Refusal>> {
    let mut body: serde_json::Value = serde_json::from_slice(&frame.body).ok()?;
    let method = body.get("method")?.as_str()?.to_owned();
    if !crate::runner::serves(&method, body.get("params")) {
        return None;
    }
    let bytes = frame.body.len() + subc_protocol::HEADER_LEN;
    if bytes > RUNNER_FRAME_LIMIT {
        return Some(Err(crate::runner::Refusal::new(
            cortexkit_role_llm_runner::errors::INVALID_PARAMS,
            "the request exceeds the transport frame limit",
            Some(
                serde_json::json!({"field": "request", "bytes": bytes, "limit": RUNNER_FRAME_LIMIT}),
            ),
        )));
    }
    let params = body
        .get_mut("params")
        .map(serde_json::Value::take)
        .unwrap_or(serde_json::json!({}));
    Some(Ok((method, params)))
}

fn reply_text(request: &Frame, ty: FrameType, text: &str) -> Result<Frame, Error> {
    Ok(Frame::build_with_version(
        request.header.ver,
        ty,
        flags(),
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        text.as_bytes().to_vec(),
    )?)
}

fn runner_reply(request: &Frame, method: &str, text: &str) -> Result<Frame, Error> {
    if method == crate::runner::DELETE_EXTENSION {
        // The extension keeps the older harness management envelope; role ops do not.
        reply_text(
            request,
            FrameType::Response,
            &format!("{{\"result\":{text}}}"),
        )
    } else {
        reply_text(request, FrameType::Response, text)
    }
}

fn refusal_frame(request: &Frame, refusal: &crate::runner::Refusal) -> Result<Frame, Error> {
    reply(request, FrameType::Error, serde_json::to_value(refusal)?)
}

/// Serve one `session.subscribe`: refuse a bad attach point, otherwise stream every
/// durable event after it as STREAM_DATA frames, then keep following the session until
/// the caller cancels or the connection closes.
async fn subscribe_stream(
    runner: Arc<crate::runner::Runner>,
    binding: crate::runner::Binding,
    params: serde_json::Value,
    frame: Frame,
    egress: mpsc::Sender<Frame>,
) {
    let mut subscription = match runner.subscribe(&binding, &params) {
        Ok(subscription) => subscription,
        Err(refusal) => {
            if let Ok(frame) = refusal_frame(&frame, &refusal) {
                let _ = send(&egress, frame).await;
            }
            return;
        }
    };
    loop {
        // Waits on the session's change signal; an idle stream does no work.
        let events = match runner.next_events(&mut subscription).await {
            Ok(events) => events,
            Err(e) => {
                let _ = send(
                    &egress,
                    match error(&frame, "transient", &e.to_string()) {
                        Ok(f) => f,
                        Err(_) => return,
                    },
                )
                .await;
                return;
            }
        };
        for event in events {
            let Ok(data) = reply(&frame, FrameType::StreamData, event) else {
                return;
            };
            if send(&egress, data).await.is_err() {
                return;
            }
        }
    }
}

fn event_operation(frame: &Frame) -> Option<String> {
    if frame.body.len() > MAX_REQUEST_BYTES {
        return None;
    }
    let body: serde_json::Value = serde_json::from_slice(&frame.body).ok()?;
    let op = body.get("method")?.as_str()?;
    (op == "events_get").then(|| op.into())
}

pub(crate) fn event_request(
    frame: &Frame,
    publisher: Option<&crate::session_events::Publisher>,
    viewer: crate::session_events::Viewer<'_>,
) -> Result<Frame, Error> {
    use serde_json::json;
    let body: serde_json::Value = serde_json::from_slice(&frame.body)?;
    event_operation(frame).ok_or("invalid event operation")?;
    let args = body.get("params").cloned().unwrap_or(json!({}));
    let result = match serde_json::from_value::<crate::session_events::Get>(args) {
        Ok(request) => match publisher {
            Some(publisher) => publisher.get(&request, viewer),
            None => Err(crate::session_events::not_visible()),
        },
        Err(_) => return error(frame, "invalid_request", "invalid events_get arguments"),
    };
    match result {
        Ok(result) => reply(frame, FrameType::Response, json!({"result":result})),
        Err(refusal) => error(frame, refusal.code, &refusal.message),
    }
}

fn control(frame: &Frame, health: &Health) -> Result<Frame, Error> {
    let mut body: serde_json::Value = serde_json::from_slice(&frame.body)?;
    if body.get("op").and_then(|op| op.as_str()) == Some("route.bind") {
        // The scope field is daemon-supplied caller metadata, retained by the dispatch router.
        // Remove it before parsing the closed route-bind DTO so new metadata attributes from
        // a newer daemon do not prevent an otherwise valid connection.
        if let Some(object) = body.as_object_mut() {
            object.remove("scope");
        }
    }
    let request: ModuleControlRequest = serde_json::from_value(body)?;
    let response = match request {
        ModuleControlRequest::RouteBind { .. } => ModuleControlResponse::RouteBindAck {},
        ModuleControlRequest::HealthCheck {} => {
            let (status, detail, metrics) = health.report();
            debug_assert!(status != HealthStatus::Failing);
            ModuleControlResponse::HealthCheck {
                status,
                detail,
                metrics: Some(metrics),
            }
        }
    };
    reply(frame, FrameType::Response, serde_json::to_value(response)?)
}

#[cfg(test)]
mod runner_wire_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn role_replies_are_bare_and_harness_extension_keeps_its_envelope() {
        let request = Frame::build(FrameType::Request, flags(), 7, 1, 99, b"{}".to_vec()).unwrap();
        let describe = crate::runner::describe();
        let frame = runner_reply(
            &request,
            cortexkit_role_llm_runner::ops::ROLE_DESCRIBE,
            &describe.to_string(),
        )
        .unwrap();
        let decoded: cortexkit_role_llm_runner::describe::RoleDescribe =
            serde_json::from_slice(&frame.body)
                .expect("the top-level role answer must contain majors");
        assert_eq!(
            decoded.majors[0].version,
            cortexkit_role_llm_runner::PROVIDES
        );
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&frame.body).unwrap(),
            describe
        );
        for method in crate::runner::OPS
            .iter()
            .filter(|m| **m != cortexkit_role_llm_runner::ops::SESSION_SUBSCRIBE)
        {
            for text in ["{\"state\":\"active\"}", "\"ack\"", "{\"messages\":[]}"] {
                let response = runner_reply(&request, method, text).unwrap();
                assert_eq!(response.header.ty, FrameType::Response);
                assert_eq!(response.body, text.as_bytes(), "{method}");
            }
        }
        let extension =
            runner_reply(&request, crate::runner::DELETE_EXTENSION, "{\"ok\":true}").unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&extension.body).unwrap(),
            json!({"result":{"ok":true}})
        );
        let refusal = crate::runner::Refusal::invalid("delivery");
        let error = refusal_frame(&request, &refusal).unwrap();
        assert_eq!(error.header.ty, FrameType::Error);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&error.body).unwrap(),
            json!({"code":"invalid_params","message":refusal.message,"detail":{"field":"delivery"}})
        );
    }
}
