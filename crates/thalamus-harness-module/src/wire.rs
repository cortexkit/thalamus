use crate::config::ModuleMode;
use crate::{cli, health::Health, management::SharedLedger, Error, MODULE_ID};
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
pub(crate) const RUNNER_FRAME_LIMIT: usize = cortexkit_role_llm_runner::TRANSPORT_FRAME_LIMIT;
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

pub fn manifest_for(mode: ModuleMode, nonce: Option<subc_os::LaunchNonceSource>) -> ModuleManifest {
    if mode == ModuleMode::OpenCode {
        return manifest(nonce);
    }
    // Pi heads claim no OpenCode reserved services or app surface. They declare routing
    // for the `pi` harness: the Pi extension relays an auth plugin's account choice.
    // They read no project from a route's binding: a Pi head's folder comes from Pi.
    // They publish compaction notices under their own identity, by the provider
    // contract's dotted v1 name.
    ModuleManifest::builder(mode.module_id(), env!("CARGO_PKG_VERSION"))
        .trust_tier(Some(TrustTier::FirstParty))
        .capabilities(Some(CapabilityDeclarations { provides: vec![subc_protocol::scope::BIND_NO_PROJECT_CAPABILITY.into()], requires: vec![], must_never_reach: vec![] }))
        .provides(vec![ProviderRole::ManagementSurface {
            operations: vec![],
            config_schema: serde_json::json!({"type":"object","properties":{},"additionalProperties":false}),
            observability: vec![],
            identity_scope: vec![IdentityScope::Project, IdentityScope::Session],
            concurrency: Concurrency::ModuleManaged,
        }])
        .bindings(Some(Bindings {
            storage: StorageBinding { kind: StorageKind::Sqlite, scope: StorageScope::Project, owns_schema: true },
            vault_grants: vec![],
            identity: IdentityBinding { requires: vec![], optional: vec![] },
        }))
        .events(Some(vec![EventDeclaration::new("compaction.advanced", 1)]))
        .role_declarations(routing_declarations("pi"))
        .provenance(Some(cli::provenance(nonce)))
        .build()
}

/// This runner's entry in the manifest's `role_declarations["routing/v1"]` slot, which
/// the routing provider reads from the daemon catalog. Its shape and spellings come from
/// `cortexkit-role-routing` (CONTRACT.md §1.2 there). Routing selects this runner for a
/// route only when one declared pair matches both the route's wire family (for example
/// `anthropic.messages`) and the login method of the vault account serving it (for
/// example `oauth`). Our hosts load only anthropic-auth today, so the one pair they can drive
/// is Anthropic's Messages API with a Claude subscription login. Add a pair only when
/// another auth plugin loads in our hosts. The runner asks routing for each account
/// choice through the `cortexkit.routing` relay its host plugin exposes, so it follows
/// that choice. Routing selects this runner for a session only once its policy lists it.
/// `harness` is the one harness the module hosts: `opencode` for this module, `pi` for
/// Pi heads, whose relay lives in the Pi extension. Pi heads are the person's own Pi
/// processes, so routing can't ask that module to start a session.
pub(crate) fn routing_declarations(
    harness: &str,
) -> std::collections::BTreeMap<String, serde_json::Map<String, serde_json::Value>> {
    let slot = serde_json::json!({"runner": {
        "pairs": [{"wire_api": "anthropic.messages", "auth_method": "oauth"}],
        "follows_account_choice": true,
        "starts_sessions": harness != "pi",
        "harnesses": [harness],
        "default_harness": harness,
    }});
    let serde_json::Value::Object(slot) = slot else {
        unreachable!("a JSON object literal")
    };
    std::collections::BTreeMap::from([("routing/v1".to_owned(), slot)])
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
                vec![cortexkit_role_agent_data::PROVIDES.into(), subc_protocol::scope::FLOW_SCOPES_CAPABILITY.into(), subc_protocol::scope::SCOPE_WORKDIR_CAPABILITY.into(), subc_protocol::peer::OPERATOR_APP_CAPABILITY.into(), subc_protocol::scope::BIND_NO_PROJECT_CAPABILITY.into()]
            } else {
                vec![subc_protocol::scope::FLOW_SCOPES_CAPABILITY.into(), subc_protocol::scope::SCOPE_WORKDIR_CAPABILITY.into(), subc_protocol::peer::OPERATOR_APP_CAPABILITY.into(), subc_protocol::scope::BIND_NO_PROJECT_CAPABILITY.into()]
            },
            requires: vec![],
            must_never_reach: vec![],
        }))
        .provides(agent_data_roles(declare_agent_data).into_iter().chain([ProviderRole::ManagementSurface {
            operations: vec![
                ManagementOperation { name: "events_get".into(), kind: ManagementOperationKind::Query, description: None },
            ].into_iter().chain(crate::app_reader::operations()).collect(),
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
        // The provider contract uses this dotted v1 name for compaction notices.
        .events(Some(
            crate::session_events::EVENT_NAMES
                .iter()
                .map(|name| EventDeclaration::new(*name, 1).with_headers(vec!["session_ref".into(), "agent".into()]))
                .chain([EventDeclaration::new("compaction.advanced", 1)])
                .collect(),
        ))
        .operation_delivery(crate::app_reader::operation_delivery())
        .flow_operations(Some(vec!["events_get".into()]))
        .role_declarations(routing_declarations("opencode"))
        // Only `upload.chunk` takes a raw payload, up to 8 MiB per framed request.
        .operation_payload(crate::app_reader::uploads::operation_payload())
        .provenance(Some(cli::provenance(nonce)))
        .build()
}
/// Host compaction only after every restored runner session has a fresh history line.
fn start_compaction(
    runner: &Arc<crate::runner::Runner>,
    manager: &Arc<crate::opencode::Manager>,
    store: &Arc<cortexkit_store::SqliteStore>,
    high_water: Arc<thalamus_high_water::HighWater>,
    bus: Arc<crate::session_events::live::LiveBus>,
    connection_file: std::path::PathBuf,
) -> Result<(), Error> {
    open_compaction(
        runner,
        store,
        high_water,
        bus,
        connection_file,
        crate::MODULE_ID,
    )?;
    manager.set_runner(runner);
    Ok(())
}

/// The runner's compaction service: provider routes and the notice bus attesting
/// `module_id`, sessions restored onto fresh history lines first, then the consumer
/// that takes the providers' views.
fn open_compaction(
    runner: &Arc<crate::runner::Runner>,
    store: &Arc<cortexkit_store::SqliteStore>,
    high_water: Arc<thalamus_high_water::HighWater>,
    bus: Arc<crate::session_events::live::LiveBus>,
    connection_file: std::path::PathBuf,
    module_id: &'static str,
) -> Result<(), Error> {
    let routes = crate::compaction::client::SubcRoutes::new(connection_file, module_id);
    let compaction = crate::compaction::service::Compaction::open(
        store.clone(),
        high_water.clone(),
        Arc::new(routes),
        bus.clone(),
        Arc::new(|| crate::now().0),
    )?;
    restore_runner_sessions(runner, store, &high_water, compaction)?;
    runner.spawn_view_consumer(bus);
    Ok(())
}

/// Move repaired sessions onto fresh lineage ids before a watcher, recovery worker
/// or request handler can restart native hosts. Reusing a pre-restore lineage would
/// claim continuity for runner state that the restored store has lost.
pub(crate) fn restore_runner_sessions(
    runner: &Arc<crate::runner::Runner>,
    store: &SqliteStore,
    high_water: &thalamus_high_water::HighWater,
    compaction: Arc<crate::compaction::service::Compaction>,
) -> Result<(), Error> {
    runner.set_compaction(compaction);
    thalamus_runner_core::high_water::settle_lost_sessions(
        store,
        high_water,
        &mut crate::high_water::Transition(runner),
    )?;
    Ok(())
}

fn flags() -> Flags {
    Flags::new(false, Priority::Passive, false)
}

pub async fn handshake<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    nonce: Option<&subc_os::LaunchNonce>,
) -> Result<ModuleHelloAckBody, Error> {
    handshake_for(stream, nonce, ModuleMode::OpenCode).await
}

pub async fn handshake_for<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    nonce: Option<&subc_os::LaunchNonce>,
    mode: ModuleMode,
) -> Result<ModuleHelloAckBody, Error> {
    let body = serde_json::to_vec(&ModuleHelloBody {
        manifest: manifest_for(mode, nonce.map(|n| n.source())),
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

fn storage_descriptor_for(
    ack: &ModuleHelloAckBody,
    mode: ModuleMode,
) -> Result<StorageDescriptor, Error> {
    let descriptor: StorageDescriptor = serde_json::from_value(
        ack.storage
            .clone()
            .ok_or("HELLO_ACK has no storage descriptor")?,
    )?;
    if descriptor.module_id != mode.module_id() {
        return Err("storage descriptor belongs to another module".into());
    }
    Ok(descriptor)
}

fn module_data_root(descriptor: &StorageDescriptor) -> Result<PathBuf, Error> {
    match &descriptor.backend {
        cortexkit_store_types::StorageBackend::Sqlite { path } => Ok(PathBuf::from(path)
            .parent()
            .ok_or("store path has no parent")?
            .to_path_buf()),
        _ => Err("harness ledger requires sqlite storage".into()),
    }
}

pub fn open_ledger(
    ack: &ModuleHelloAckBody,
) -> Result<(Arc<SqliteStore>, SharedLedger, PathBuf), Error> {
    open_ledger_for(ack, ModuleMode::OpenCode)
}

pub fn open_ledger_for(
    ack: &ModuleHelloAckBody,
    mode: ModuleMode,
) -> Result<(Arc<SqliteStore>, SharedLedger, PathBuf), Error> {
    let descriptor = storage_descriptor_for(ack, mode)?;
    let root = module_data_root(&descriptor)?;
    if mode == ModuleMode::PiHeads {
        let paths = mode.paths(root.parent().ok_or("Pi data path has no parent")?);
        if root != paths.data
            || !matches!(&descriptor.backend, cortexkit_store_types::StorageBackend::Sqlite { path } if std::path::Path::new(path) == paths.store)
        {
            return Err("Pi storage must use thalamus-pi/store.db".into());
        }
    }
    // Opened with the removals journal, which replays every deletion the database has
    // not applied (a restored older copy) before anything reads it. A journal error
    // stops the start with its reason name on the storage health detail.
    let store = Arc::new(
        crate::removals::open(&descriptor).map_err(|error| crate::removals::describe(&error))?,
    );
    let path = match &descriptor.backend {
        cortexkit_store_types::StorageBackend::Sqlite { path } => PathBuf::from(path),
        _ => unreachable!(),
    };
    let handle = crate::high_water::open(store.clone(), &path)?;
    let mut ledger = Ledger::open(store.clone(), HoldLimit(60_000))?.with_high_water(handle);
    ledger.restart_sweep(crate::now()).inspect_err(|_| {
        tracing::error!(target: "ledger", reason = "restart_sweep_failed", "ledger write failed");
    })?;
    Ok((store, Arc::new(Mutex::new(ledger)), root))
}

/// The stores and services a start opens over the ledger's store, in that order.
pub(crate) struct Opened {
    pub(crate) manager: Option<Arc<crate::opencode::Manager>>,
    pub(crate) participant: Option<Arc<crate::agent_data::Participant>>,
    pub(crate) runner: Option<Arc<crate::runner::Runner>>,
    /// Session events and compaction notices share one renewable bus credential.
    pub(crate) bus: Arc<crate::session_events::live::LiveBus>,
    /// Receipts that answer a repeated app send without sending it again.
    pub(crate) app_sends: Arc<crate::app_reader::send_store::Receipts>,
    /// The phone's file uploads: their rows in the store, their blobs in the data
    /// directory.
    pub(crate) uploads: Arc<crate::app_reader::uploads::Uploads>,
    #[cfg(test)]
    pub(crate) scan_move: tokio::sync::watch::Receiver<bool>,
}

/// Everything a start opens after the ledger: the agent-data participant and head
/// backup, the OpenCode manager, and the runner with its compaction service. Each
/// applies its own migration chains to the store, so a start's chains are the ones
/// this function and [`open_ledger`] apply together.
#[allow(clippy::too_many_arguments)]
pub(crate) fn open_runtime(
    runtime: RuntimeConfig,
    store: &Arc<SqliteStore>,
    ledger: &SharedLedger,
    root: &std::path::Path,
    high_water: &Arc<thalamus_high_water::HighWater>,
    health: &Arc<Health>,
    connection_file_path: &std::path::Path,
    nonce: Option<&subc_os::LaunchNonce>,
    machine_id: Option<subc_protocol::MachineId>,
) -> Result<Opened, Error> {
    let (config, rows, backup) = runtime;
    let opencode1 = config
        .as_ref()
        .ok()
        .filter(|c| !c.executable.as_os_str().is_empty())
        .map(|c| c.native_tools.clone());
    let head_source = backup.as_ref().filter(|c| c.enabled).map(|config| {
        use crate::head_backup::source::{CoreHeads, LiveQueries, NativeEvidence, RegistryRoots};
        let queries = Arc::new(LiveQueries::new(connection_file_path.to_path_buf(), nonce));
        let evidence = NativeEvidence {
            store: Some(store.clone()),
            opencode: rows.clone(),
            pi_sessions: config.pi_sessions.clone(),
        };
        Arc::new(CoreHeads::new(
            queries.clone(),
            RegistryRoots::new(queries, evidence),
            machine_id,
        )) as Arc<dyn crate::head_backup::HeadSource>
    });
    // The scan cache's one-time move out of store.db can take tens of seconds
    // on a large store, so it runs after opening, on its own thread, while the
    // module serves; head backup and agent-data operations wait for it.
    let participant =
        crate::agent_data::Participant::open_configured_with(store.clone(), rows, backup, true)?
            .map(Arc::new);
    if let (Some(participant), Some(source)) = (&participant, head_source) {
        participant.set_head_source(source);
    }
    #[cfg(test)]
    let (scan_done, scan_move) = tokio::sync::watch::channel(false);
    if let Some(participant) = &participant {
        let health = health.clone();
        participant.start_scan_move(move |reason| {
            #[cfg(test)]
            if reason.as_deref() != Some("scan_cache_moving") {
                let _ = scan_done.send(true);
            }
            health.scan_cache(reason);
        })?;
    }
    let manager = configure_opencode(
        config,
        root.to_path_buf(),
        ledger.clone(),
        store.clone(),
        health.clone(),
    );
    // Session events and compaction notices share one renewable bus credential.
    let bus = Arc::new(crate::session_events::live::LiveBus::new(
        connection_file_path.to_path_buf(),
        crate::MODULE_ID,
    ));
    let runner = match (&manager, opencode1) {
        (Some(manager), Some(native_tools)) => {
            let plans = crate::native_tools::SubcProvider::from_config(&native_tools)
                .ok()
                .flatten();
            let runner = crate::runner::Runner::new(
                store.clone(),
                high_water.clone(),
                ledger.clone(),
                manager.clone(),
                plans,
            )?;
            let step_publisher = match &manager.session_events {
                Some(publisher) => publisher.clone(),
                None => {
                    // Step hints are a runner capability even when lifecycle events
                    // are disabled. They still share the renewable bus connection.
                    let publisher = crate::session_events::Publisher::open(store.clone(), health)?;
                    publisher.start_with_bus(bus.clone());
                    publisher
                }
            };
            runner.set_step_publisher(step_publisher);
            runner.set_routing(crate::routing::Relay::live(
                connection_file_path.to_path_buf(),
                nonce,
                crate::MODULE_ID,
            ));
            let routes = crate::compaction::client::SubcRoutes::new(
                connection_file_path.to_path_buf(),
                crate::MODULE_ID,
            );
            runner.enable_billing(
                root,
                // Astrocyte serves `watermark.get` on its management surface.
                Some(routes.management_transport("astrocyte")),
            )?;
            start_compaction(
                &runner,
                manager,
                store,
                high_water.clone(),
                bus.clone(),
                connection_file_path.to_path_buf(),
            )?;
            Some(runner)
        }
        _ => None,
    };
    let app_sends = crate::app_reader::send_store::Receipts::open(store.clone())?;
    let uploads = crate::app_reader::uploads::Uploads::open(store.clone(), root)?;
    Ok(Opened {
        manager,
        participant,
        runner,
        bus,
        app_sends,
        uploads,
        #[cfg(test)]
        scan_move,
    })
}

pub(crate) fn configure_opencode(
    config: Result<crate::opencode::Config, Error>,
    root: PathBuf,
    ledger: SharedLedger,
    store: Arc<SqliteStore>,
    health: Arc<Health>,
) -> Option<Arc<crate::opencode::Manager>> {
    match config.and_then(|config| {
        crate::opencode::Manager::new_with_store(config, root, ledger, health.clone(), Some(store))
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
    Option<crate::head_backup::Config>,
);

fn runtime_config() -> Result<RuntimeConfig, Error> {
    let Some(path) = std::env::var_os("THALAMUS_HARNESS_CONFIG") else {
        return Ok((crate::opencode::Config::from_env(), None, None));
    };
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(_) => return Ok((crate::opencode::Config::from_env(), None, None)),
    };
    match serde_json::from_slice::<serde_json::Value>(&bytes) {
        Ok(value) if value.get("opencode_rows").is_some() || value.get("head_backup").is_some() => {
            parse_runtime_config(&bytes)
        }
        _ => Ok((crate::opencode::Config::from_env(), None, None)),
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
    let backup = value
        .as_object_mut()
        .and_then(|v| v.remove("head_backup"))
        .map(serde_json::from_value)
        .transpose()?;
    Ok((
        serde_json::from_value(value).map_err(Error::from),
        rows,
        backup,
    ))
}

pub async fn run(connection_file_path: PathBuf) -> Result<(), Error> {
    run_inner(connection_file_path, |_| {}).await
}

pub async fn run_mode(connection_file_path: PathBuf, mode: ModuleMode) -> Result<(), Error> {
    mode.enter();
    match mode {
        ModuleMode::OpenCode => run(connection_file_path).await,
        ModuleMode::PiHeads => run_pi_heads(connection_file_path).await,
    }
}

async fn run_pi_heads(connection_file_path: PathBuf) -> Result<(), Error> {
    let mode = ModuleMode::PiHeads;
    let nonce = subc_os::launch_nonce()?;
    let connection = connection_file::read(&connection_file_path)?;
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
    let ack = handshake_for(&mut stream, nonce.as_ref(), mode).await?;
    let (store, ledger, root) =
        tokio::task::spawn_blocking(move || open_ledger_for(&ack, mode)).await??;
    let paths = mode.paths(root.parent().ok_or("Pi data path has no parent")?);
    // This mode never reads OpenCode's environment-selected configuration.
    if paths.config.exists() {
        let config: serde_json::Map<String, serde_json::Value> =
            serde_json::from_slice(&std::fs::read(&paths.config)?)?;
        if !config.is_empty() {
            return Err("Pi heads config has unknown fields".into());
        }
    }
    thalamus_host_supervisor::pin_self_executable(&paths.pin, &crate::supervisor_build_identity())?;
    let health = Arc::new(Health::default());
    health.connected(true);
    health.engram_catalog(crate::engram_catalog::write_pi_at_start_in(&root));
    health.watch_lease(&store);
    let high_water = ledger
        .lock()
        .map_err(|_| "ledger mutex poisoned")?
        .high_water()
        .ok_or("high-water check missing")?;
    health.high_water(high_water.report().metrics());
    crate::high_water::start_top_up(&high_water);
    health.storage(None);
    let pi_host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone())?);
    // Plans come from core and their tools from the providers they name, both reached
    // through the daemon under this module's own attested identity.
    let runner = crate::runner::Runner::pi_heads_with(
        store.clone(),
        high_water.clone(),
        ledger.clone(),
        pi_host.clone(),
        Some(crate::native_tools::SubcProvider::shared(
            connection_file_path.clone(),
        )),
    )?;
    // Magic Context compaction, attesting this module's own identity. As in the
    // OpenCode mode, restored sessions move to fresh history lines before any Pi head
    // can attach.
    let bus = Arc::new(crate::session_events::live::LiveBus::new(
        connection_file_path.clone(),
        crate::PI_MODULE_ID,
    ));
    open_compaction(
        &runner,
        &store,
        high_water,
        bus,
        connection_file_path.clone(),
        crate::PI_MODULE_ID,
    )?;
    runner.set_routing(crate::routing::Relay::live(
        connection_file_path.clone(),
        nonce.as_ref(),
        crate::PI_MODULE_ID,
    ));
    health.runner(&runner);
    let endpoint = crate::pi_head::open::Endpoint::new(
        runner.clone(),
        pi_host,
        Arc::new(crate::pi_head::core_plan::CorePlanSource::new(
            connection_file_path.clone(),
            nonce.as_ref(),
        )),
        Arc::new(crate::pi_head::open::HealthLiveness(health.clone())),
    );
    let listener =
        crate::pi_head::open::listen(endpoint, crate::pi_head::open::discovery_path()?).await?;
    let (mut reader, mut writer) = tokio::io::split(stream);
    let (tx, mut rx) = mpsc::channel::<Frame>(QUEUE_CAPACITY);
    let mut writer_task = tokio::spawn(async move {
        while let Some(frame) = rx.recv().await {
            tokio::time::timeout(WRITE_TIMEOUT, write_frame(&mut writer, &frame)).await??;
        }
        Ok::<_, Error>(())
    });
    let result = tokio::select! {
        result = serve_with_runner(&mut reader, &tx, Some(ledger.clone()), health.clone(), None, Some(runner.clone())) => result,
        result = &mut writer_task => match result { Ok(result) => result, Err(error) => Err(error.into()) },
    };
    writer_task.abort();
    drop(listener);
    shutdown_with_hosts(Some(&runner), async {}).await;
    health.connected(false);
    tokio::task::spawn_blocking(move || -> Result<(), Error> {
        let mut ledger = ledger.lock().map_err(|_| "ledger mutex poisoned")?;
        ledger.restart_sweep(crate::now())?;
        if let Some(handle) = ledger.high_water() {
            handle.close()?;
        }
        Ok(())
    })
    .await??;
    result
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
    // HELLO_ACK supplies the local machine name, not peer authentication.
    // Without it we cannot identify local heads, so backup remains unavailable.
    let machine_id = ack
        .machine_id
        .as_deref()
        .and_then(|id| subc_protocol::MachineId::parse(id).ok());
    let boot = tokio::task::spawn_blocking(move || open_ledger(&ack)).await?;
    let (ledger, manager, door, participant, runner, app_sends, uploads, agent_lookup) = match boot
    {
        Ok((store, ledger, root)) => {
            let high_water = ledger
                .lock()
                .map_err(|_| "ledger mutex poisoned")?
                .high_water()
                .ok_or("high-water check missing")?;
            health.high_water(high_water.report().metrics());
            crate::high_water::start_top_up(&high_water);
            health.storage(None);
            health.watch_lease(&store);
            // Now that this process holds the store lease, pin this build's executable
            // for host launches, so a deploy that replaces the installed file before the
            // next restart can't stop new hosts from starting.
            if let Err(error) = thalamus_host_supervisor::pin_self_executable(
                &root.join("host-supervisor"),
                &crate::supervisor_build_identity(),
            ) {
                tracing::warn!(
                    target: "lifecycle",
                    %error,
                    "could not pin this build's executable; a deploy before the next restart will stop new hosts starting"
                );
            }
            // Declare this module's backup catalog before anything is served: Engram
            // reads the file beside `store.db` at capture time, and a module that never
            // wrote one is absent from every backup. The write is best effort, so its
            // failure is reported on health and the module keeps serving.
            health.engram_catalog(crate::engram_catalog::write_at_start_in(&root));
            let door: Arc<dyn thalamus_harness::agent_data::Door + Send + Sync> = Arc::new(
                crate::engram_door::EngramDoor::new(crate::engram_door::LiveClient::new(
                    connection_file_path.clone(),
                    nonce.as_ref(),
                )),
            );
            let Opened {
                manager,
                participant,
                runner,
                bus,
                app_sends,
                uploads,
                ..
            } = open_runtime(
                runtime_config()?,
                &store,
                &ledger,
                &root,
                &high_water,
                &health,
                &connection_file_path,
                nonce.as_ref(),
                machine_id.clone(),
            )?;
            if let Some(events) = manager
                .as_ref()
                .and_then(|manager| manager.session_events.as_ref())
            {
                events.start_with_bus(bus);
                observe(events.clone());
            }
            (
                Some(ledger),
                manager,
                door,
                participant,
                runner,
                Some(app_sends),
                Some(uploads),
                Some(Arc::new(crate::agent_data::resolve::LiveLookup::new(
                    connection_file_path.clone(),
                    nonce.as_ref(),
                ))
                    as Arc<dyn crate::app_reader::resolve::Entorhinal>),
            )
        }
        Err(e) => {
            health.storage(Some(e.to_string()));
            (
                None,
                None,
                Arc::new(thalamus_harness::agent_data::UnwiredDoor)
                    as Arc<dyn thalamus_harness::agent_data::Door + Send + Sync>,
                None,
                None,
                None,
                None,
                None,
            )
        }
    };
    let watcher = runner.as_ref().map(|runner| runner.spawn_watcher());
    let backup_watcher = match participant
        .as_ref()
        .map(|participant| participant.spawn_backup(door.clone()))
        .transpose()
    {
        Ok(watcher) => watcher.flatten(),
        Err(error) => {
            tracing::warn!(target: "head_backup", reason = "head_backup_priority_failed", error = %error, "head backup worker disabled");
            None
        }
    };
    let app_resolver = Arc::new(crate::app_reader::broca::LazyBrocaSources::live(
        connection_file_path.clone(),
        nonce
            .as_ref()
            .map(|nonce| subc_client_rs::ConsumerIdentity {
                module_id: crate::MODULE_ID.into(),
                launch_nonce: nonce.value().into(),
            }),
        runner.as_ref().map(|runner| {
            Arc::new(crate::app_reader::local::LocalRoutes::new(Arc::downgrade(
                runner,
            ))) as Arc<dyn crate::app_reader::broca::BrocaRoutes>
        }),
    ));
    let (mut reader, mut writer) = tokio::io::split(stream);
    let (tx, mut rx) = mpsc::channel::<Frame>(QUEUE_CAPACITY);
    let mut writer_task = tokio::spawn(async move {
        while let Some(frame) = rx.recv().await {
            tokio::time::timeout(WRITE_TIMEOUT, write_frame(&mut writer, &frame)).await??;
        }
        Ok::<_, Error>(())
    });
    let result = tokio::select! {
        result = serve_with_app_participant(&mut reader, &tx, ledger.clone(), health.clone(), manager.clone(), door, participant, runner.clone(), AppReaderInit::Lazy(app_resolver, app_sends, uploads), agent_lookup) => result,
        result = &mut writer_task => match result { Ok(Ok(())) => Ok(()), Ok(Err(e)) => Err(e), Err(e) => Err(e.into()) },
    };
    let stop_deadline = tokio::time::Instant::now() + Duration::from_secs(25);
    if let Some(watcher) = backup_watcher {
        watcher.shutdown().await;
    }
    if let Some(watcher) = watcher {
        watcher.abort();
    }
    if let Some(manager) = &manager {
        // Reserve the runner's five-second sealing budget within the daemon's stop
        // budget. OPEN, BATCH, and CHUNK have no request timeout and can remain active;
        // this timeout stops waiting, not their work. An unfinished durable runner
        // write follows the existing crash-recovery path at the next start.
        if tokio::time::timeout_at(
            stop_deadline - Duration::from_secs(5),
            manager.drain_runner_bridge(),
        )
        .await
        .is_err()
        {
            tracing::warn!(target: "runner", reason = "bridge_drain_budget_exhausted", "window ingest did not drain before shutdown sealing");
        }
    }
    let shutdown = shutdown_with_hosts(runner.as_deref(), async {
        if let Some(manager) = manager {
            manager.shutdown().await;
        }
    });
    if tokio::time::timeout_at(stop_deadline, shutdown)
        .await
        .is_err()
    {
        tracing::warn!(target: "runner", reason = "host_shutdown_budget_exhausted", "shutdown sealing or host teardown exhausted the stop budget");
    }
    health.connected(false);
    writer_task.abort();
    if let Some(ledger) = ledger {
        tokio::task::spawn_blocking(move || -> Result<(), Error> {
            let mut ledger = ledger.lock().map_err(|_| "ledger mutex poisoned")?;
            ledger.restart_sweep(crate::now()).inspect_err(|_| {
                tracing::error!(target: "ledger", reason = "shutdown_sweep_failed", "ledger write failed");
            })?;
            if let Some(handle) = ledger.high_water() { handle.close()?; }
            Ok(())
        })
        .await??;
    }
    result
}

pub(crate) async fn shutdown_with_hosts(
    runner: Option<&crate::runner::Runner>,
    stop_hosts: impl std::future::Future<Output = ()>,
) {
    if let Some(runner) = runner {
        if let Err(error) = runner.shutdown().await {
            tracing::warn!(%error, "runner shutdown did not close every run");
        }
    }
    stop_hosts.await;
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
pub(crate) async fn send(tx: &mpsc::Sender<Frame>, frame: Frame) -> Result<(), Error> {
    tokio::time::timeout(WRITE_TIMEOUT, tx.send(frame))
        .await
        .map_err(|_| "control egress congested")?
        .map_err(|_| "control writer closed")?;
    Ok(())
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
    serve_with_app_participant(
        reader,
        tx,
        ledger,
        health,
        manager,
        door,
        participant,
        runner,
        AppReaderInit::Ready(Arc::new(crate::app_reader::AppReader::default())),
        None,
    )
    .await
}

enum AppReaderInit {
    Ready(Arc<crate::app_reader::AppReader>),
    /// The daemon-backed reader and sender, with the store that keeps send receipts
    /// (absent when the store could not be opened: sends then go unrecorded, and
    /// only the runner's own key keeps a repeat from being delivered twice).
    Lazy(
        Arc<crate::app_reader::broca::LazyBrocaSources>,
        Option<Arc<crate::app_reader::send_store::Receipts>>,
        Option<Arc<crate::app_reader::uploads::Uploads>>,
    ),
}

#[cfg(test)]
pub(crate) async fn serve_with_lazy_app_reader<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    health: Arc<Health>,
    app_resolver: Arc<crate::app_reader::broca::LazyBrocaSources>,
) -> Result<(), Error> {
    serve_with_app_participant(
        reader,
        tx,
        None,
        health,
        None,
        Arc::new(thalamus_harness::agent_data::UnwiredDoor),
        None,
        None,
        AppReaderInit::Lazy(app_resolver, None, None),
        None,
    )
    .await
}

/// Supply source resolution and the session display hub without changing the transport path.
pub async fn serve_with_app_reader<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    health: Arc<Health>,
    app: Arc<crate::app_reader::AppReader>,
) -> Result<(), Error> {
    serve_with_app_participant(
        reader,
        tx,
        None,
        health,
        None,
        Arc::new(thalamus_harness::agent_data::UnwiredDoor),
        None,
        None,
        AppReaderInit::Ready(app),
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn serve_with_app_participant<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    ledger: Option<SharedLedger>,
    health: Arc<Health>,
    manager: Option<Arc<crate::opencode::Manager>>,
    door: Arc<dyn thalamus_harness::agent_data::Door + Send + Sync>,
    participant: Option<Arc<crate::agent_data::Participant>>,
    runner: Option<Arc<crate::runner::Runner>>,
    app: AppReaderInit,
    agent_lookup: Option<Arc<dyn crate::app_reader::resolve::Entorhinal>>,
) -> Result<(), Error> {
    let (app, background) = match app {
        AppReaderInit::Ready(app) => (app, Vec::new()),
        AppReaderInit::Lazy(app_resolver, receipts, uploads) => {
            let sends = Arc::new(crate::app_reader::send::Sender::new(
                app_resolver.clone(),
                receipts,
            ));
            // Receipt pruning, and the sweep that resumes worker steers held when
            // the module last stopped; both run in the background.
            let mut background = sends.start();
            // Expired and finished uploads are cleaned up off the request path.
            background.extend(uploads.as_ref().map(|uploads| uploads.start()));
            (
                Arc::new(
                    crate::app_reader::AppReader::with_sender(app_resolver, sends)
                        .with_uploads(uploads),
                ),
                background,
            )
        }
    };
    let mut app_connection = crate::app_reader::Connection::new(app);
    let mut recovery_jobs = tokio::task::JoinSet::<()>::new();
    if let Some(runner) = &runner {
        health.runner(runner);
        recovery_jobs.spawn(runner.background_recovery());
    }
    let mut subscriptions =
        std::collections::HashMap::<(u16, u32, u64), tokio::task::AbortHandle>::new();
    let mut runner_jobs = tokio::task::JoinSet::new();
    let events = manager.as_ref().and_then(|m| m.session_events.clone());
    let mut routes =
        std::collections::BTreeMap::<(u16, u32), crate::app_reader::RouteBinding>::new();
    // The role versions each route's consumer declared at route.bind, kept beside
    // `routes` under the same key.
    let mut role_versions =
        std::collections::BTreeMap::<(u16, u32), std::collections::BTreeMap<String, String>>::new();
    let mut agent_jobs = tokio::task::JoinSet::new();
    let mut closing = std::collections::BTreeSet::new();
    let result = async {
    loop {
        let mut frame = match read_frame(reader).await? {
            Some(frame) => frame,
            None => return Ok(()),
        };
        match frame.header.ty {
            FrameType::Goodbye if frame.header.channel == 0 => return Ok(()),
            FrameType::Goodbye => {
                let key = (frame.header.channel, frame.header.epoch);
                app_connection.end_route(key.0, key.1);
                routes.remove(&key);
                role_versions.remove(&key);
                closing.remove(&key);
            }
            FrameType::Push if frame.header.channel == 0 => {
                if let Ok(body) = serde_json::from_slice::<serde_json::Value>(&frame.body) {
                    if matches!(body["op"].as_str(), Some("route.closing" | "route.closed")) {
                        let channels: Vec<u16> = body["channels"].as_array().into_iter().flatten()
                            .filter_map(|v| v.as_u64().and_then(|n| u16::try_from(n).ok())).collect();
                        let affected: Vec<_> = routes.keys().copied().filter(|(c, _)| channels.contains(c)).collect();
                        for key in affected {
                            if body["op"] == "route.closing" {
                                closing.insert(key);
                            } else {
                                app_connection.end_route(key.0, key.1);
                                routes.remove(&key);
                                role_versions.remove(&key);
                                closing.remove(&key);
                            }
                        }
                    }
                }
            }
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
                let response = control(&frame, &health).await;
                if let Ok((_, peer)) = &response {
                    if let Ok(body) = serde_json::from_slice::<serde_json::Value>(&frame.body) {
                        if body["op"] == "route.bind" {
                            if let Some(channel) = body["route_channel"]
                                .as_u64()
                                .and_then(|n| u16::try_from(n).ok())
                            {
                                // The authenticated daemon stamps scope/principal on route.bind.
                                // Use those stamps to isolate callers, never identity claimed in an RPC body.
                                if let Some(epoch) =
                                    body["epoch"].as_u64().and_then(|n| u32::try_from(n).ok())
                                {
                                    let principal =
                                        serde_json::from_value(body["principal"].clone()).ok();
                                    if let Ok(target) =
                                        serde_json::from_value(body["target"].clone())
                                    {
                                        for (old_channel, old_epoch) in routes.keys().filter(|(c, _)| *c == channel) {
                                            app_connection.end_route(*old_channel, *old_epoch);
                                        }
                                        closing.retain(|(c, _)| *c != channel);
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
                                                principal,
                                                target,
                                                serde_json::from_value(body["scope"].clone()).ok(),
                                                serde_json::from_value(body["identity"].clone())
                                                    .ok(),
                                                peer.operator_app.clone(),
                                            ),
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
                let response =
                    response.map(|(frame, _)| frame).or_else(|e| error(&frame, "invalid_request", &e.to_string()));
                send(tx, response?).await?;
            }
            FrameType::Request => {
                let binding = routes
                    .get(&(frame.header.channel, frame.header.epoch))
                    .cloned();
                if let Some(crate::app_reader::AppRequest { method, params, payload }) = crate::app_reader::request(&mut frame) {
                    let key = (frame.header.channel, frame.header.epoch);
                    let refusal = if closing.contains(&key) {
                        Some(("route_closing", "route admission is closed"))
                    } else if binding.is_none() {
                        if routes.keys().any(|(channel, _)| *channel == key.0) {
                            Some(("stale_route_epoch", "the request names a stale route epoch"))
                        } else {
                            Some(("unknown_channel", "the request names an absent channel"))
                        }
                    } else { None };
                    if let Some((code, message)) = refusal {
                        send(tx, error(&frame, code, message)?).await?;
                    } else {
                        app_connection.dispatch(frame, binding, method, params, payload, tx).await?;
                    }
                    continue;
                }
                if binding.as_ref().is_some_and(|(_, target, _, _, _)| matches!(target, subc_protocol::RouteTarget::InternalService { module_id, service_id } if module_id == MODULE_ID && service_id == cortexkit_role_agent_data::SERVICE_ID)) {
                    let principal = binding.and_then(|(p, _, _, _, _)| p);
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
                    let agent_lookup = agent_lookup.clone();
                    agent_jobs.spawn(async move {
                        let bytes = frame.body.clone();
                        let result = tokio::task::spawn_blocking(move || crate::agent_data::dispatch_with_lookup(shared.as_ref(), principal.as_ref(), &bytes, door.as_ref(), participant.as_deref(), &crate::agent_data_files::NativeFiles::from_home(), agent_lookup.as_deref())).await;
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
                    let stamp = binding.as_ref().and_then(|(_, _, stamp, _, _)| stamp.clone());
                    let principal = binding
                        .as_ref()
                        .and_then(|(principal, _, _, _, _)| principal.clone());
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
                    if !runner.serves_method(&method) {
                        send(tx, refusal_frame(&frame, &crate::runner::Refusal::invalid("method"))?).await?;
                        continue;
                    }
                    let Some(identity) = binding
                        .as_ref()
                        .and_then(|(_, _, _, identity, _)| identity.clone())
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
                            .and_then(|(principal, _, _, _, _)| principal.clone()),
                        stamp: binding.as_ref().and_then(|(_, _, stamp, _, _)| stamp.clone()),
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
                                Ok(text) => runner_reply(&frame, &text),
                                Err(refusal) => refusal_frame(&frame, &refusal),
                            };
                            if let Ok(frame) = response {
                                let _ = send(&egress, frame).await;
                            }
                        });
                    }
                    continue;
                }
                // Every operation this module serves is matched above; anything else
                // is refused.
                let message = if frame.header.flags.is_binary() {
                    match subc_protocol::framed_body::decode(&frame.body) {
                        Err(error) => format!("malformed framed body: {error}"),
                        Ok(_) => "unknown management method".into(),
                    }
                } else if frame.body.len() <= MAX_REQUEST_BYTES {
                    "unknown management method".into()
                } else {
                    "request exceeds 64 KiB".into()
                };
                send(tx, error(&frame, "invalid_request", &message)?).await?;
            }
            FrameType::Cancel => {
                app_connection.cancel((frame.header.channel, frame.header.epoch, frame.header.corr));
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
    }.await;
    app_connection.shutdown().await;
    for task in background {
        task.abort();
    }
    result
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

/// The RESPONSE frame of every llm-runner role reply, and of the `harness.host_start`
/// extension, which shares the envelope: the body is the contract's
/// `{"result": <answer>}`, built by `cortexkit_role_llm_runner::wire::reply_body`.
/// Refusals are ERROR frames carrying the refusal object (`refusal_frame`), and
/// `session.subscribe` events are bare STREAM_DATA frames (`stream_frame`); neither
/// passes through here.
pub(crate) fn runner_reply(request: &Frame, text: &str) -> Result<Frame, Error> {
    Ok(Frame::build_with_version(
        request.header.ver,
        FrameType::Response,
        flags(),
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        runner_reply_body(text)?,
    )?)
}

/// The RESPONSE body [`runner_reply`] sends for `text`, the answer the runner encoded:
/// the answer is taken as JSON rather than wrapped as a string, and encoded again inside
/// the envelope, which can change its length. A reply that must fit one transport frame
/// is measured with this function, so it counts the bytes the frame carries.
pub(crate) fn runner_reply_body(text: &str) -> Result<Vec<u8>, serde_json::Error> {
    let answer: &serde_json::value::RawValue = serde_json::from_str(text)?;
    let body = cortexkit_role_llm_runner::wire::reply_body(answer)?;
    Ok(body)
}

/// One `session.subscribe` event as a STREAM_DATA frame: the event object itself,
/// never the `result` envelope role replies carry.
fn stream_frame(request: &Frame, event: serde_json::Value) -> Result<Frame, Error> {
    reply(request, FrameType::StreamData, event)
}

fn refusal_frame(request: &Frame, refusal: &crate::runner::Refusal) -> Result<Frame, Error> {
    reply(request, FrameType::Error, serde_json::to_value(refusal)?)
}

/// Serve one `session.subscribe`: refuse a bad attach point, otherwise stream every
/// durable event after it, then the current display and live updates, as STREAM_DATA
/// frames until the caller cancels or the connection closes. Sequence numbers belong
/// to the subscription, so both lanes use the same counter.
async fn subscribe_stream(
    runner: Arc<crate::runner::Runner>,
    binding: crate::runner::Binding,
    params: serde_json::Value,
    frame: Frame,
    egress: mpsc::Sender<Frame>,
) {
    let mut subscription = match runner.subscribe(&binding, &params).await {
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
            let data = match stream_frame(&frame, event) {
                Ok(data) => data,
                Err(_) => {
                    let refusal = crate::runner::Refusal::new(
                        "reply_too_large",
                        "subscription event exceeds the transport frame limit",
                        None,
                    );
                    if let Ok(reply) = refusal_frame(&frame, &refusal) {
                        let _ = send(&egress, reply).await;
                    }
                    return;
                }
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

async fn control(
    frame: &Frame,
    health: &Health,
) -> Result<(Frame, subc_protocol::peer::RouteBindPeer), Error> {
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
    let mut peer = subc_protocol::peer::RouteBindPeer::default();
    let response = match request {
        ModuleControlRequest::RouteBind { .. } => {
            // The daemon sends the route's peer facts, such as the operator-app stamp,
            // in the same route.bind body as the control request, so they are read
            // from that body.
            peer = serde_json::from_slice(&frame.body)?;
            ModuleControlResponse::RouteBindAck {}
        }
        ModuleControlRequest::HealthCheck {} => {
            health.check_lease().await;
            let (status, detail, metrics) = health.report();
            debug_assert!(status != HealthStatus::Failing);
            ModuleControlResponse::HealthCheck {
                status,
                detail,
                metrics: Some(metrics),
            }
        }
    };
    Ok((
        reply(frame, FrameType::Response, serde_json::to_value(response)?)?,
        peer,
    ))
}

#[cfg(test)]
mod runner_wire_tests {
    use super::*;
    use serde_json::json;

    /// The member names of a RESPONSE body, which must be a JSON object.
    fn keys(frame: &Frame) -> Vec<String> {
        serde_json::from_slice::<serde_json::Value>(&frame.body)
            .unwrap()
            .as_object()
            .expect("a role reply body is an object")
            .keys()
            .cloned()
            .collect()
    }

    #[test]
    fn role_replies_and_the_harness_extension_share_one_result_envelope() {
        use cortexkit_role_llm_runner::wire::read_reply;
        let request = Frame::build(FrameType::Request, flags(), 7, 1, 99, b"{}".to_vec()).unwrap();
        let describe = crate::runner::describe();
        let frame = runner_reply(&request, &describe.to_string()).unwrap();
        assert_eq!(keys(&frame), ["result"]);
        // The contract's reader refuses a bare answer or extra top-level members, so
        // decoding through it proves the body is the one envelope.
        let decoded: cortexkit_role_llm_runner::describe::RoleDescribe =
            read_reply(&frame.body).expect("the answer inside the envelope must contain majors");
        assert_eq!(
            decoded.majors[0].version,
            cortexkit_role_llm_runner::PROVIDES
        );
        assert_eq!(
            read_reply::<serde_json::Value>(&frame.body).unwrap(),
            describe
        );
        for text in ["{\"state\":\"active\"}", "\"ack\"", "{\"messages\":[]}"] {
            let response = runner_reply(&request, text).unwrap();
            assert_eq!(response.header.ty, FrameType::Response);
            assert_eq!(response.body, format!("{{\"result\":{text}}}").as_bytes());
            assert_eq!(
                read_reply::<serde_json::Value>(&response.body).unwrap(),
                serde_json::from_str::<serde_json::Value>(text).unwrap()
            );
        }
        let extension = runner_reply(&request, "{\"ok\":true}").unwrap();
        assert_eq!(
            read_reply::<serde_json::Value>(&extension.body).unwrap(),
            json!({"ok":true})
        );
        let refusal = crate::runner::Refusal::invalid("delivery");
        let error = refusal_frame(&request, &refusal).unwrap();
        assert_eq!(error.header.ty, FrameType::Error);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&error.body).unwrap(),
            json!({"code":"invalid_params","message":refusal.message,"detail":{"field":"delivery"}})
        );
    }

    #[test]
    fn subscribe_stream_frames_carry_the_bare_event() {
        let request = Frame::build(FrameType::Request, flags(), 7, 1, 99, b"{}".to_vec()).unwrap();
        let event = json!({"kind":"run_started","seq":3,"run_id":"r1"});
        let frame = stream_frame(&request, event.clone()).unwrap();
        assert_eq!(frame.header.ty, FrameType::StreamData);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&frame.body).unwrap(),
            event
        );
    }
}
