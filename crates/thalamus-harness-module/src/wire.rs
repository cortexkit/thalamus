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
/// How many `session.subscribe` streams one connection holds open at once. A stream is
/// an idle task until its session changes, so it is bounded apart from the requests in
/// flight ([`QUEUE_CAPACITY`]), and ends when its route closes.
const SUBSCRIPTION_CAPACITY: usize = 1024;
const MAX_REQUEST_BYTES: usize = 64 * 1024;
/// The llm-runner contract's transport frame limit, 4,194,304 bytes including the
/// 21-byte frame header (CONTRACT.md §2 and §12, where the same limit bounds replies).
/// It is the only limit on a runner operation's request: a `session.send` carries its
/// prompt and system text whole, and Magic Context's historian system prompt alone is
/// about 63 KB, so the 64 KiB cap above, meant for management requests, does not
/// apply to runner operations.
pub(crate) const RUNNER_FRAME_LIMIT: usize = cortexkit_role_llm_runner::TRANSPORT_FRAME_LIMIT;
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

pub fn manifest(nonce: Option<subc_os::LaunchNonceSource>) -> ModuleManifest {
    ModuleManifest::builder(MODULE_ID, env!("CARGO_PKG_VERSION"))
        .trust_tier(Some(TrustTier::FirstParty))
        .capabilities(Some(CapabilityDeclarations {
            // `compaction-runner/v1`: this module serves a compaction provider's calls
            // on its sessions (`session.entries`, `session.apply_view`,
            // `session.applied_view`). A plan composer gives a session a compaction
            // item only when its runner declares it.
            provides: vec![
                subc_protocol::scope::FLOW_SCOPES_CAPABILITY.into(),
                subc_protocol::scope::SCOPE_WORKDIR_CAPABILITY.into(),
                subc_protocol::scope::BIND_NO_PROJECT_CAPABILITY.into(),
                cortexkit_role_compaction::COMPACTION_RUNNER_PROVIDES.into(),
            ],
            requires: vec![],
            must_never_reach: vec![],
        }))
        .provides(vec![ProviderRole::ManagementSurface {
            operations: vec![
                ManagementOperation {
                    name: "events_get".into(),
                    kind: ManagementOperationKind::Query,
                    description: None,
                },
                // The operator rebuilds harness data missing from disk from the agent
                // streams in Engram (`crate::agent_streams`).
                ManagementOperation {
                    name: crate::agent_streams::RESTORE_OPERATION.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: None,
                },
                ManagementOperation {
                    name: crate::scenario_copy::OPERATION.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: None,
                },
            ],
            config_schema: serde_json::json!({"type":"object","properties":{},"additionalProperties":false}),
            observability: vec![],
            identity_scope: vec![IdentityScope::Project, IdentityScope::Session],
            concurrency: Concurrency::ModuleManaged,
        }])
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
        .role_declarations(routing_declarations(
            ROUTED_HARNESSES,
            RUNNER_PAIRS,
            Some(OPENCODE2_PROVIDERS),
            HARNESS_LIMITS,
        ))
        .events(Some(
            crate::session_events::EVENT_NAMES
                .iter()
                .map(|name| EventDeclaration::new(*name, 1).with_headers(vec!["session_ref".into(), "agent".into()]))
                .collect(),
        ))
        .flow_operations(Some(vec!["events_get".into()]))
        .provenance(Some(cli::provenance(nonce)))
        // The name the CortexKit apps show for this module, on their Permissions pages
        // among others. It is a fixed literal the protocol's display-name rules accept,
        // which `manifest_names_the_module_agent_runner` checks.
        .display_name(Some(DISPLAY_NAME.to_owned()))
        .expect("the module's display name is valid plain text")
        .build()
}

/// The module's name as people see it in the CortexKit apps.
pub(crate) const DISPLAY_NAME: &str = "Agent Runner";

/// The `(wire_api, auth_method)` pairs the shared OpenCode 2 server can drive: one per
/// auth plugin it loads that signs in there. anthropic-auth drives Anthropic's Messages
/// API with a Claude subscription, openai-auth the ChatGPT backend with a ChatGPT
/// subscription, claustrum-auth OpenAI-compatible Chat Completions with an API key, and
/// antigravity-auth Google's Code Assist backend with an Antigravity sign-in (the
/// `google` provider's models, Gemini and the Claude models Google serves alike). A pair
/// is added once its plugin loads in the server's configuration and signs in there.
const OPENCODE2_PAIRS: &[(&str, &str)] = &[
    ("anthropic.messages", "oauth"),
    ("openai.chatgpt_responses", "chatgpt"),
    ("openai.chat_completions", "apikey"),
    ("google.code_assist", "antigravity"),
];

// A harness entry can only narrow the runner-wide pairs, so Claude Code's gateway
// pair must also appear here. Routing matches a gateway's provider limit by what it
// serves; its own provider id is never listed in the provider limits below.
const GATEWAY_PAIR: (&str, &str) = ("anthropic.messages", crate::routing::GATEWAY_METHOD);
const RUNNER_PAIRS: &[(&str, &str)] = &[
    OPENCODE2_PAIRS[0],
    OPENCODE2_PAIRS[1],
    OPENCODE2_PAIRS[2],
    OPENCODE2_PAIRS[3],
    GATEWAY_PAIR,
];

/// The providers the shared OpenCode 2 server signs in, by the model catalog's provider
/// id (routing matches `standing_limits.explicit_providers` against it). The API-key
/// pair alone would let routing pick any provider's key in the vault, including one the
/// server doesn't enable. The limit applies to every pair, so the subscription
/// providers are listed too. Keep it equal to the server's enabled providers that have
/// a pair above.
const OPENCODE2_PROVIDERS: &[&str] = &[
    "anthropic",
    "openai",
    "google",
    "deepseek",
    "cerebras",
    "openrouter",
    "opencode-go",
    "ollama-cloud",
];

/// Pi loads only anthropic-auth and relays its subscription choices through the extension.
const PI_LIMIT: HarnessLimit = HarnessLimit {
    pairs: &[("anthropic.messages", "oauth")],
    providers: &["anthropic"],
};

/// Claude Code's gateway can send with a subscription or the company key routing chose.
const CLAUDE_CODE_LIMIT: HarnessLimit = HarnessLimit {
    pairs: &[("anthropic.messages", "oauth"), GATEWAY_PAIR],
    providers: &["anthropic"],
};

/// What one harness can drive, a subset of the runner-wide pairs and providers.
pub(crate) struct HarnessLimit {
    pub pairs: &'static [(&'static str, &'static str)],
    pub providers: &'static [&'static str],
}

/// Every harness has a limit: an unlisted harness would inherit the gateway pair,
/// which only Claude Code can drive. OpenCode 2 retains its existing four pairs and
/// providers, and Pi retains its subscription-only limit.
const HARNESS_LIMITS: &[(&str, HarnessLimit)] = &[
    (
        crate::opencode2::HARNESS,
        HarnessLimit {
            pairs: OPENCODE2_PAIRS,
            providers: OPENCODE2_PROVIDERS,
        },
    ),
    (crate::pi_head::HARNESS, PI_LIMIT),
    (crate::claude_code::HARNESS, CLAUDE_CODE_LIMIT),
];

#[cfg(test)]
pub(crate) const PI_PAIRS_FOR_TESTS: &[(&str, &str)] = PI_LIMIT.pairs;
#[cfg(test)]
pub(crate) const OPENCODE2_PAIRS_FOR_TESTS: &[(&str, &str)] = OPENCODE2_PAIRS;

/// The harnesses routing may select this runner for: OpenCode 2, the default; Pi heads,
/// whose relay lives in the Pi extension; and Claude Code, whose gateway asks routing for
/// each request's account.
const ROUTED_HARNESSES: &[&str] = &[
    crate::opencode2::HARNESS,
    crate::pi_head::HARNESS,
    crate::claude_code::HARNESS,
];

/// This runner's entry in the manifest's `role_declarations["routing/v1"]` slot, which
/// the routing provider reads from the daemon catalog. Its shape and spellings come from
/// `cortexkit-role-routing` (CONTRACT.md §1.2 there). Routing selects this runner for a
/// route only when one declared pair matches both the route's wire family (for example
/// `anthropic.messages`) and the login method of the vault account serving it (for
/// example `oauth`); `pairs` are those the module's hosts can drive. The runner asks
/// routing for each account choice through the `cortexkit.routing` relay its host
/// plugin exposes, so it follows that choice. Routing selects this runner for a session
/// only once its policy lists it. `harnesses` are the harnesses the module hosts that
/// relay account choices, the first being the default. The runner starts OpenCode 2
/// sessions when routing asks; a Pi head is the person's own Pi process, which routing
/// can't start, so a runner listing only `pi` says it starts none. `providers`, when
/// given, limits the runner to credentials of those providers
/// (`standing_limits.explicit_providers`). `limits` narrows both for single harnesses
/// (`harness_limits`, routing 0.7.11 and later); each must stay within the runner-wide
/// values, which routing checks.
pub(crate) fn routing_declarations(
    harnesses: &[&str],
    pairs: &[(&str, &str)],
    providers: Option<&[&str]>,
    limits: &[(&str, HarnessLimit)],
) -> std::collections::BTreeMap<String, serde_json::Map<String, serde_json::Value>> {
    let pair_values = |pairs: &[(&str, &str)]| -> Vec<serde_json::Value> {
        pairs
            .iter()
            .map(|(wire_api, auth_method)| serde_json::json!({"wire_api": wire_api, "auth_method": auth_method}))
            .collect()
    };
    let harness_limits: serde_json::Map<String, serde_json::Value> = limits
        .iter()
        .filter(|(harness, _)| harnesses.contains(harness))
        .map(|(harness, limit)| {
            let entry = serde_json::json!({
                "pairs": pair_values(limit.pairs),
                "explicit_providers": limit.providers,
            });
            ((*harness).to_owned(), entry)
        })
        .collect();
    let pairs = pair_values(pairs);
    let slot = serde_json::json!({"runner": {
        "pairs": pairs,
        "follows_account_choice": true,
        "starts_sessions": harnesses.iter().any(|harness| *harness != "pi"),
        "harnesses": harnesses,
        "default_harness": harnesses.first(),
    }});
    let serde_json::Value::Object(mut slot) = slot else {
        unreachable!("a JSON object literal")
    };
    if let Some(providers) = providers {
        slot["runner"]["standing_limits"] = serde_json::json!({"explicit_providers": providers});
    }
    if !harness_limits.is_empty() {
        slot["runner"]["harness_limits"] = serde_json::Value::Object(harness_limits);
    }
    std::collections::BTreeMap::from([("routing/v1".to_owned(), slot)])
}

/// The runner's compaction: each session's provider state and the routes to
/// providers, attesting this module's id. Sessions a store restore affected move to
/// fresh history lines first.
fn open_compaction(
    runner: &Arc<crate::runner::Runner>,
    store: &Arc<cortexkit_store::SqliteStore>,
    high_water: Arc<thalamus_high_water::HighWater>,
    connection_file: std::path::PathBuf,
    root: &std::path::Path,
) -> Result<(), Error> {
    let compaction = crate::runner::Compacting {
        sessions: crate::neutral::session::Compaction::new(
            crate::neutral::store::CompactionStore::open(store.clone())?,
        ),
        routes: Arc::new(crate::neutral::route::Routes::new(
            connection_file.clone(),
            MODULE_ID,
        )),
        modules: Arc::new(crate::compaction::client::SubcRoutes::new(
            connection_file,
            MODULE_ID,
        )),
        last_requests: Default::default(),
        notices: Default::default(),
        moved_views: Some(crate::moved_view::folder(root)),
    };
    restore_runner_sessions(runner, store, &high_water, Arc::new(compaction))
}

/// Move repaired sessions onto fresh lineage ids before a watcher, recovery worker
/// or request handler can restart native hosts. Reusing a pre-restore lineage would
/// claim continuity for runner state that the restored store has lost.
pub(crate) fn restore_runner_sessions(
    runner: &Arc<crate::runner::Runner>,
    store: &SqliteStore,
    high_water: &thalamus_high_water::HighWater,
    compaction: Arc<crate::runner::Compacting>,
) -> Result<(), Error> {
    runner.set_compaction(compaction);
    crate::high_water::runner_state::settle_lost_sessions(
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

fn storage_descriptor(ack: &ModuleHelloAckBody) -> Result<StorageDescriptor, Error> {
    let descriptor: StorageDescriptor = serde_json::from_value(
        ack.storage
            .clone()
            .ok_or("HELLO_ACK has no storage descriptor")?,
    )?;
    if descriptor.module_id != MODULE_ID {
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
    let descriptor = storage_descriptor(ack)?;
    let root = module_data_root(&descriptor)?;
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

/// Everything a start opens after the ledger: session events, the runner with the hosts
/// the configuration names (a send naming another harness is refused `invalid_params
/// {field: "harness"}`), its routing relay and billing, and compaction. Each applies its
/// own migration chains to the store, so a start's chains are the ones this function and
/// [`open_ledger`] apply together.
/// What a start opens after the ledger: the runner, its session-event publisher, and the
/// OpenCode 2, Claude Code and Pi hosts when the configuration names them.
pub(crate) struct OpenedRunner {
    pub runner: Arc<crate::runner::Runner>,
    pub events: Arc<crate::session_events::Publisher>,
    pub opencode2: Option<Arc<crate::opencode2::Opencode2Host>>,
    pub claude_code: Option<Arc<crate::claude_code::host::ClaudeCodeHost>>,
    /// The Pi host and the configuration's `pi` section, when it has one.
    pub pi: Option<(Arc<crate::pi_head::PiHeadHost>, crate::config::PiConfig)>,
    /// The runner's routing relay, whose observation outbox the stop drains.
    pub routing: Arc<crate::routing::Relay>,
}

pub(crate) fn open_runner(
    store: &Arc<SqliteStore>,
    ledger: &SharedLedger,
    root: &std::path::Path,
    high_water: Arc<thalamus_high_water::HighWater>,
    health: &Arc<Health>,
    connection_file_path: &std::path::Path,
    nonce: Option<&subc_os::LaunchNonce>,
) -> Result<OpenedRunner, Error> {
    // Session events and step hints share one renewable bus credential.
    let bus = Arc::new(crate::session_events::live::LiveBus::new(
        connection_file_path.to_path_buf(),
        crate::MODULE_ID,
    ));
    let events = crate::session_events::Publisher::open(store.clone(), health)?;
    events.start_with_bus(bus);
    // The shared OpenCode 2 server, when the module's configuration names one. It
    // starts when its first session needs it.
    let opencode2 = crate::opencode2::configured(root)?.map(|config| {
        Arc::new(crate::opencode2::Opencode2Host::new(
            ledger.clone(),
            config,
            root,
        ))
    });
    let mut hosts: std::collections::BTreeMap<String, Arc<dyn crate::runner::host::Host>> =
        std::collections::BTreeMap::new();
    if let Some(host) = &opencode2 {
        hosts.insert(crate::opencode2::HARNESS.into(), host.clone());
    }
    // Claude Code sessions, when the configuration has a `claude_code` section naming the
    // one Claude Code version the host accepts. Each session's process starts with its
    // first delivery, once the gateway and the MCP server are wired in
    // (`ClaudeCodeHost::set_gateway`, `set_tools`, in `start_claude_code`).
    let claude_code = crate::claude_code::configured(root)?
        .map(|config| crate::claude_code::host::ClaudeCodeHost::new(ledger.clone(), config, root));
    if let Some(host) = &claude_code {
        hosts.insert(crate::claude_code::HARNESS.into(), host.clone());
        host.set_health(health.clone());
    }
    // Pi heads, when the configuration has a `pi` section. Each head attaches through the
    // Pi attach endpoint, which starts with the hosted-head supervisor in `start_pi`.
    let pi = match crate::config::PiConfig::configured(root)? {
        Some(config) => Some((
            Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone())?),
            config,
        )),
        None => None,
    };
    if let Some((host, _)) = &pi {
        hosts.insert(
            crate::pi_head::HARNESS.into(),
            host.clone() as Arc<dyn crate::runner::host::Host>,
        );
    }
    let runner = crate::runner::Runner::with_hosts(
        store.clone(),
        high_water.clone(),
        ledger.clone(),
        hosts,
        Some(crate::native_tools::SubcProvider::shared(
            connection_file_path.to_path_buf(),
        )),
    )?;
    runner.set_step_publisher(events.clone());
    // The relay's observations wait in the store's routing outbox until routing has them;
    // rows it parks degrade the module's health until they are sent.
    let parked_health = health.clone();
    let routing = crate::routing::Relay::live(
        connection_file_path.to_path_buf(),
        nonce,
        crate::MODULE_ID,
        store.clone(),
        Arc::new(move |reason: Option<String>| parked_health.routing_outbox(reason)),
    )?;
    runner.set_routing(routing.clone());
    let routes = crate::compaction::client::SubcRoutes::new(
        connection_file_path.to_path_buf(),
        crate::MODULE_ID,
    );
    runner.enable_billing(
        root,
        // Astrocyte serves `watermark.get` on its management surface.
        Some(routes.management_transport("astrocyte")),
    )?;
    // The payer store Astrocyte reads who paid for each request from. One that can't open
    // costs only the payer rows: every session is served as before, and its calls are
    // recorded without their payer.
    match crate::payer::Payer::open(root, Some(routes.management_transport("astrocyte"))) {
        Ok(payer) => {
            if let Err(error) = runner.enable_payer(payer) {
                tracing::error!(target: "payer", %error, "the payer store didn't start; requests go without payer rows");
            }
        }
        Err(error) => {
            tracing::error!(target: "payer", %error, "the payer store didn't open; requests go without payer rows");
        }
    }
    // The agent streams' cursor chain is applied at every start, streams on or off, so a
    // start's chains don't depend on the configuration.
    crate::agent_streams::migrate(store)?;
    open_compaction(
        &runner,
        store,
        high_water,
        connection_file_path.to_path_buf(),
        root,
    )?;
    if let Some(host) = &claude_code {
        host.attach_runner(&runner);
    }
    Ok(OpenedRunner {
        runner,
        events,
        opencode2,
        claude_code,
        pi,
        routing,
    })
}

/// A configured Pi host's attach endpoint and hosted-head supervisor, kept alive together:
/// dropping the listener stops it taking attaches and removes its discovery file.
struct Pi {
    hosted: crate::pi_hosted::Hosted,
    _listener: crate::pi_head::open::Listener,
}

/// Start the Pi attach endpoint for `host`, publishing its discovery file in `root`, and
/// then the heads listed with `pi-head add`, which attach to it. Plans for attaching heads
/// come from core, reached through the daemon under this module's attested identity.
#[allow(clippy::too_many_arguments)]
async fn start_pi(
    runner: &Arc<crate::runner::Runner>,
    host: Arc<crate::pi_head::PiHeadHost>,
    config: crate::config::PiConfig,
    root: &std::path::Path,
    health: &Arc<Health>,
    connection_file_path: &std::path::Path,
    nonce: Option<&subc_os::LaunchNonce>,
    vault: Option<crate::vault_relay::HostVault>,
) -> Result<Pi, Error> {
    let endpoint = crate::pi_head::open::Endpoint::new(
        runner.clone(),
        host.clone(),
        Arc::new(crate::pi_head::core_plan::CorePlanSource::new(
            connection_file_path.to_path_buf(),
            nonce,
        )),
        Arc::new(crate::pi_head::open::HealthLiveness(health.clone())),
    );
    let discovery = crate::pi_head::open::discovery_path(root);
    let listener = crate::pi_head::open::listen(endpoint, discovery.clone()).await?;
    // Heads listed with `pi-head add` start once the endpoint they attach to listens,
    // and stop before it goes away.
    let hosted = crate::pi_hosted::start(
        root.to_path_buf(),
        discovery,
        config.hosted_heads,
        host,
        vault,
    );
    Ok(Pi {
        hosted,
        _listener: listener,
    })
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
    let mut agent_streams = None;
    let (ledger, runner, events, opencode2, claude_code, pi, _vault_relay, routing) = match boot {
        Ok((store, ledger, root)) => {
            let high_water = ledger
                .lock()
                .map_err(|_| "ledger mutex poisoned")?
                .high_water()
                .ok_or("high-water check missing")?;
            health.high_water(high_water.report().metrics());
            let restored = crate::agent_streams::restore_reported(high_water.report());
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
            // The Claude Code host (when configured) is registered with the runner here;
            // its gateway address and MCP server are wired in where those start, below.
            let OpenedRunner {
                runner,
                events,
                opencode2,
                claude_code,
                pi,
                routing,
            } = open_runner(
                &store,
                &ledger,
                &root,
                high_water,
                &health,
                &connection_file_path,
                nonce.as_ref(),
            )?;
            observe(events.clone());
            // Agent streams, when the configuration turns them on. A failure to start them
            // is logged and leaves every session served.
            let door = Arc::new(crate::agent_streams::live::SubcDoor::new(
                connection_file_path.clone(),
                nonce.as_ref(),
            ));
            agent_streams = crate::agent_streams::open(
                &root,
                &store,
                door,
                &runner,
                opencode2.clone(),
                &health,
                restored,
            )
            .inspect_err(|error| {
                tracing::error!(target: "agent_streams", %error, "agent streams didn't start");
            })
            .ok()
            .flatten();
            // The vault relay, when the configuration turns it on: the hosts' auth plugins
            // then reach the vault only through it. It lives until this start ends. One
            // that can't start is logged and leaves the hosts the hosted marker alone, so
            // their auth plugins refuse vault reads while every session is still served.
            let vault_relay = crate::vault_relay::open_for_hosts(
                &root,
                || {
                    Arc::new(crate::vault_relay::Live::new(
                        connection_file_path.clone(),
                        nonce.as_ref(),
                    ))
                },
                opencode2.as_deref(),
            )?;
            // A configured Pi host's attach endpoint and the heads it starts, which reach
            // the vault through the relay while it is on. If the endpoint can't start, only
            // Pi heads are lost: every other host's sessions keep being served.
            let pi = match pi {
                Some((host, config)) => match start_pi(
                    &runner,
                    host,
                    config,
                    &root,
                    &health,
                    &connection_file_path,
                    nonce.as_ref(),
                    vault_relay.as_ref().map(|opened| opened.hosts.clone()),
                )
                .await
                {
                    Ok(started) => Some(started),
                    Err(error) => {
                        tracing::error!(target: "lifecycle", %error,
                            "the Pi attach endpoint didn't start; Pi heads can't attach");
                        None
                    }
                },
                None => None,
            };
            (
                Some(ledger),
                Some(runner),
                Some(events),
                opencode2,
                claude_code,
                pi,
                vault_relay,
                Some(routing),
            )
        }
        Err(e) => {
            health.storage(Some(e.to_string()));
            (None, None, None, None, None, None, None, None)
        }
    };
    if let Some(host) = &opencode2 {
        health.opencode2(host);
    }
    let opencode2 = match (&runner, opencode2) {
        (Some(runner), Some(host)) => Some(crate::opencode2::start(runner, host).await?),
        _ => None,
    };
    // A configured Claude Code host needs the two loopback servers its sessions talk
    // to: the MCP server that serves their plan tools, and the gateway every model
    // request of theirs goes through. Both live as long as this module serves. If
    // either fails to start, only Claude Code is lost: the host refuses to launch a
    // session without them, while every other host's sessions keep being served.
    let claude_code = match (&runner, &ledger, claude_code) {
        (Some(runner), Some(ledger), Some(host)) => {
            match start_claude_code(runner, ledger, host, &connection_file_path).await {
                Ok(started) => Some(started),
                Err(error) => {
                    tracing::error!(target: "lifecycle", %error,
                        "Claude Code's MCP server or gateway didn't start; its sessions are refused");
                    None
                }
            }
        }
        _ => None,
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
        result = serve_with_services(
            &mut reader,
            &tx,
            health.clone(),
            events,
            runner.clone(),
            agent_streams.as_ref().map(|started| started.restorer.clone()),
        ) => result,
        result = &mut writer_task => match result { Ok(Ok(())) => Ok(()), Ok(Err(e)) => Err(e), Err(e) => Err(e.into()) },
    };
    let stop_deadline = tokio::time::Instant::now() + Duration::from_secs(25);
    if let Some(watcher) = watcher {
        watcher.abort();
    }
    drop(agent_streams);
    let stop_opencode2 = async {
        if let Some(opencode2) = &opencode2 {
            opencode2.shutdown().await;
        }
        if let Some(claude_code) = &claude_code {
            claude_code.host.shutdown().await;
        }
    };
    // The Pi heads this module started stop first, and their endpoint closes with them,
    // so no head attaches or sends while the runner seals its runs.
    let stop = async {
        if let Some(pi) = pi {
            pi.hosted.shutdown().await;
        }
        shutdown_with_hosts(runner.as_deref(), stop_opencode2).await;
    };
    if tokio::time::timeout_at(stop_deadline, stop).await.is_err() {
        tracing::warn!(target: "runner", reason = "host_shutdown_budget_exhausted", "shutdown sealing or host teardown exhausted the stop budget");
    }
    // The observations not yet sent to routing, the run endings sealing stored among
    // them, go out before the module exits. The wait comes out of the stop budget: a stop
    // that left less than the drain's own bound waits only until the budget ends, and
    // whatever the drain couldn't send stays in the outbox for the next start.
    if let Some(routing) = &routing {
        let drain_deadline =
            stop_deadline.min(tokio::time::Instant::now() + crate::routing::DRAIN_BUDGET);
        routing.drain(drain_deadline).await;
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
    if let Some(payer) = runner.as_ref().and_then(|runner| runner.payer()) {
        if let Err(error) = tokio::task::spawn_blocking(move || payer.close()).await? {
            tracing::warn!(target: "payer", %error, "the payer store's clean stop wasn't recorded");
        }
    }
    result
}

/// A configured Claude Code host and the servers its sessions use, kept alive together:
/// dropping the listener or the gateway stops them taking connections.
struct ClaudeCode {
    host: Arc<crate::claude_code::host::ClaudeCodeHost>,
    _tools: crate::claude_code::mcp::Listener,
    _gateway: crate::claude_code::gateway::Gateway,
}

/// Start the MCP server and the gateway for `host`, and hand both to it before any of
/// its sessions launches.
async fn start_claude_code(
    runner: &Arc<crate::runner::Runner>,
    ledger: &SharedLedger,
    host: Arc<crate::claude_code::host::ClaudeCodeHost>,
    connection_file_path: &std::path::Path,
) -> Result<ClaudeCode, Error> {
    use crate::claude_code::{gateway, mcp};
    let server = mcp::Server::new();
    let tools = mcp::listen(server.clone()).await?;
    host.set_tools(crate::claude_code::host::Tools {
        server,
        url: tools.url.clone(),
        lane: mcp::ModuleLane::new(runner.clone(), ledger.clone()),
    });
    let (upstream, vault) = claude_code_gateway_ends(connection_file_path)?;
    let gateway = gateway::Gateway::start(gateway::GatewayConfig {
        upstream,
        sessions: host.clone(),
        vault,
    })
    .await?;
    host.set_gateway(gateway.base_url());
    tracing::info!(target: "lifecycle", gateway = %gateway.base_url(), tools = %tools.url,
        "Claude Code host ready");
    Ok(ClaudeCode {
        host,
        _tools: tools,
        _gateway: gateway,
    })
}

/// Where Claude Code's gateway sends model requests, and the vault their accounts are read
/// from: Anthropic, with the module's own vault. A build with the `test-support` feature
/// sends them instead to the loopback stand-in model its environment names, with one fixed
/// test account (`claude_code::gateway::stand_in`); a shipped build has no such code.
fn claude_code_gateway_ends(
    connection_file_path: &std::path::Path,
) -> Result<
    (
        crate::claude_code::gateway::Upstream,
        crate::claude_code::gateway::Vault,
    ),
    Error,
> {
    use crate::claude_code::gateway;
    #[cfg(feature = "test-support")]
    if let Some(stand_in) = gateway::stand_in::from_environment()? {
        tracing::warn!(target: "lifecycle",
            "Claude Code's gateway sends to a test stand-in model with a test account");
        return Ok(stand_in);
    }
    Ok((
        gateway::Upstream::anthropic(),
        gateway::Vault::claustrum(connection_file_path.to_path_buf(), MODULE_ID),
    ))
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

/// Serve control requests only, with no runner: what a start whose store didn't open
/// serves, and what tests of the control surface use.
pub async fn serve<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    health: Arc<Health>,
) -> Result<(), Error> {
    serve_with_runner(reader, tx, health, None, None).await
}

/// The daemon peer's identity stamps on a bound route, kept per (channel, epoch).
type RouteBinding = (
    Option<subc_protocol::Principal>,
    subc_protocol::RouteTarget,
    Option<subc_protocol::scope::ScopeStamp>,
    Option<subc_protocol::BindIdentity>,
);

/// Serve the control channel, `events_get`, and the `llm-runner/v1` surface wired to
/// `runner`.
pub async fn serve_with_runner<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    health: Arc<Health>,
    events: Option<Arc<crate::session_events::Publisher>>,
    runner: Option<Arc<crate::runner::Runner>>,
) -> Result<(), Error> {
    serve_with_services(reader, tx, health, events, runner, None).await
}

/// [`serve_with_runner`], also serving `agent_streams.restore` with `restorer` when agent
/// streams are on.
pub async fn serve_with_services<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    health: Arc<Health>,
    events: Option<Arc<crate::session_events::Publisher>>,
    runner: Option<Arc<crate::runner::Runner>>,
    restorer: Option<Arc<crate::agent_streams::Restorer>>,
) -> Result<(), Error> {
    let mut recovery_jobs = tokio::task::JoinSet::<()>::new();
    if let Some(runner) = &runner {
        health.runner(runner);
        recovery_jobs.spawn(runner.background_recovery());
    }
    let mut subscriptions =
        std::collections::HashMap::<(u16, u32, u64), tokio::task::AbortHandle>::new();
    let mut runner_jobs = tokio::task::JoinSet::new();
    let mut routes = std::collections::BTreeMap::<(u16, u32), RouteBinding>::new();
    // The role versions each route's consumer declared at route.bind, kept beside
    // `routes` under the same key.
    let mut role_versions =
        std::collections::BTreeMap::<(u16, u32), std::collections::BTreeMap<String, String>>::new();
    let mut event_jobs = tokio::task::JoinSet::new();
    let mut closing = std::collections::BTreeSet::new();
    let result = async {
        loop {
            let frame = match read_frame(reader).await? {
                Some(frame) => frame,
                None => return Ok(()),
            };
            match frame.header.ty {
                FrameType::Goodbye if frame.header.channel == 0 => return Ok(()),
                FrameType::Goodbye => {
                    let key = (frame.header.channel, frame.header.epoch);
                    routes.remove(&key);
                    role_versions.remove(&key);
                    closing.remove(&key);
                    end_subscriptions(&mut subscriptions, key);
                }
                FrameType::Push if frame.header.channel == 0 => {
                    if let Ok(body) = serde_json::from_slice::<serde_json::Value>(&frame.body) {
                        if matches!(body["op"].as_str(), Some("route.closing" | "route.closed")) {
                            let channels: Vec<u16> = body["channels"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .filter_map(|v| v.as_u64().and_then(|n| u16::try_from(n).ok()))
                                .collect();
                            let affected: Vec<_> = routes
                                .keys()
                                .copied()
                                .filter(|(c, _)| channels.contains(c))
                                .collect();
                            for key in affected {
                                if body["op"] == "route.closing" {
                                    closing.insert(key);
                                } else {
                                    routes.remove(&key);
                                    role_versions.remove(&key);
                                    closing.remove(&key);
                                    end_subscriptions(&mut subscriptions, key);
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
                    if response.is_ok() {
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
                                            closing.retain(|(c, _)| *c != channel);
                                            routes.retain(|(bound_channel, _), _| {
                                                *bound_channel != channel
                                            });
                                            role_versions.retain(|(bound_channel, _), _| {
                                                *bound_channel != channel
                                            });
                                            if let Ok(versions) = serde_json::from_value(
                                                body["role_versions"].clone(),
                                            ) {
                                                role_versions.insert((channel, epoch), versions);
                                            }
                                            routes.insert(
                                                (channel, epoch),
                                                (
                                                    principal,
                                                    target,
                                                    serde_json::from_value(body["scope"].clone())
                                                        .ok(),
                                                    serde_json::from_value(
                                                        body["identity"].clone(),
                                                    )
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
                    if event_operation(&frame).is_some() {
                        while event_jobs.try_join_next().is_some() {}
                        if event_jobs.len() >= QUEUE_CAPACITY {
                            send(tx, error(&frame, "busy", "bounded query queue full")?).await?;
                            continue;
                        }
                        let events = events.clone();
                        let stamp = binding.as_ref().and_then(|(_, _, stamp, _)| stamp.clone());
                        let principal = binding
                            .as_ref()
                            .and_then(|(principal, _, _, _)| principal.clone());
                        let egress = tx.clone();
                        event_jobs.spawn(async move {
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
                    // The operator's restore from agent streams, a management request.
                    if frame.body.len() <= MAX_REQUEST_BYTES
                        && crate::agent_streams::is_restore(&frame.body)
                    {
                        let principal = binding
                            .as_ref()
                            .and_then(|(principal, ..)| principal.clone());
                        let scoped = binding
                            .as_ref()
                            .is_some_and(|(_, _, stamp, _)| stamp.is_some());
                        let (restorer, egress) = (restorer.clone(), tx.clone());
                        event_jobs.spawn(async move {
                            let answer = crate::agent_streams::serve_restore(
                                restorer.as_deref(),
                                principal.as_ref(),
                                scoped,
                                &frame.body,
                            )
                            .await;
                            let response = match answer {
                                Ok(result) => reply(
                                    &frame,
                                    FrameType::Response,
                                    serde_json::json!({"result": result}),
                                ),
                                Err((code, message)) => error(&frame, code, &message),
                            };
                            if let Ok(response) = response {
                                let _ = send(&egress, response).await;
                            }
                        });
                        continue;
                    }
                    if frame.body.len() <= MAX_REQUEST_BYTES
                        && crate::scenario_copy::is_copy(&frame.body)
                    {
                        while event_jobs.try_join_next().is_some() {}
                        if event_jobs.len() >= QUEUE_CAPACITY {
                            send(tx, error(&frame, "busy", "bounded query queue full")?).await?;
                            continue;
                        }
                        let principal = binding
                            .as_ref()
                            .and_then(|(principal, ..)| principal.clone());
                        let scoped = binding
                            .as_ref()
                            .is_some_and(|(_, _, stamp, _)| stamp.is_some());
                        let (runner, egress) = (runner.clone(), tx.clone());
                        event_jobs.spawn(async move {
                            let answer = crate::scenario_copy::serve(
                                runner.as_deref(),
                                principal.as_ref(),
                                scoped,
                                &frame.body,
                            )
                            .await;
                            let response = match answer {
                                Ok(result) => reply(
                                    &frame,
                                    FrameType::Response,
                                    serde_json::json!({"result": result}),
                                ),
                                Err((code, message)) => error(&frame, code, &message),
                            };
                            if let Ok(response) = response {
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
                            .and_then(|(_, _, _, identity)| identity.clone())
                        else {
                            // Logged for the same reason as any refused send
                            // (`log_refused_send`): the sender's messages never arrive, and
                            // nothing else records why.
                            if method == cortexkit_role_llm_runner::ops::SESSION_SEND {
                                tracing::info!(target: "runner", code = "invalid_params",
                                    "a session.send was refused: its route has no bind identity");
                            }
                            send(
                                tx,
                                error(&frame, "invalid_params", "the route has no bind identity")?,
                            )
                            .await?;
                            continue;
                        };
                        // A session is served only the methods listed for its harness.
                        if !runner.serves_method(&identity.harness, &method) {
                            send(
                                tx,
                                refusal_frame(&frame, &crate::runner::Refusal::invalid("method"))?,
                            )
                            .await?;
                            continue;
                        }
                        // Subscriptions run in `runner_jobs` too; each is bounded on its own.
                        let streaming = method == cortexkit_role_llm_runner::ops::SESSION_SUBSCRIBE;
                        let full = if streaming {
                            subscriptions.len() >= SUBSCRIPTION_CAPACITY
                        } else {
                            runner_jobs.len().saturating_sub(subscriptions.len()) >= QUEUE_CAPACITY
                        };
                        if full {
                            send(tx, error(&frame, "transient", "bounded runner queue full")?)
                                .await?;
                            continue;
                        }
                        let runner_binding = crate::runner::Binding {
                            identity,
                            principal: binding
                                .as_ref()
                                .and_then(|(principal, _, _, _)| principal.clone()),
                            stamp: binding.as_ref().and_then(|(_, _, stamp, _)| stamp.clone()),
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
                                // A compaction provider's route answers the op's answer
                                // object itself, not llm-runner's `{"result": ...}`.
                                let bare = runner_binding.serves_compaction_provider();
                                let response =
                                    match runner.dispatch(&runner_binding, &frame.body).await {
                                        Ok(text) if bare => bare_reply(&frame, &text),
                                        Ok(text) => runner_reply(&frame, &text),
                                        Err(refusal) => {
                                            log_refused_send(&method, &runner_binding, &refusal);
                                            refusal_frame(&frame, &refusal)
                                        }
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
    .await;
    result
}

/// The method and params of a request this module's `llm-runner/v1` surface serves.
/// The runner operation a request frame carries, decided by its method and never by
/// its size, so a large runner request is never answered by the management parser.
/// `None` when the frame is not a runner operation. A runner operation whose frame is
/// above [`RUNNER_FRAME_LIMIT`] is refused `invalid_params`, naming its size and the
/// limit; the transport closes a connection that sends such a frame before it gets
/// here, so this only guards a transport that does not.
/// Stop the `session.subscribe` streams opened on the route `key`, which has closed. A
/// stream on a quiet session sends nothing, so it would never notice its route had gone
/// and would hold its slot until the module restarts.
fn end_subscriptions(
    subscriptions: &mut std::collections::HashMap<(u16, u32, u64), tokio::task::AbortHandle>,
    key: (u16, u32),
) {
    subscriptions.retain(|&(channel, epoch, _), handle| {
        if (channel, epoch) == key {
            handle.abort();
            false
        } else {
            true
        }
    });
}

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

/// The RESPONSE frame of a `compaction-runner/v1` reply: the body is the op's answer
/// object as the runner encoded it (compaction contract W1.1).
pub(crate) fn bare_reply(request: &Frame, text: &str) -> Result<Frame, Error> {
    Ok(Frame::build_with_version(
        request.header.ver,
        FrameType::Response,
        flags(),
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        text.as_bytes().to_vec(),
    )?)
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

/// Log a refused `session.send`: who sent it, to which session, the refusal's code and the
/// member it names. A refusal writes nothing to the store, so without this line a sender
/// whose messages never arrive can't be told from one whose sends are refused. Only sends
/// are logged: a refused read or status poll can repeat many times a second.
fn log_refused_send(
    method: &str,
    binding: &crate::runner::Binding,
    refusal: &crate::runner::Refusal,
) {
    if method != cortexkit_role_llm_runner::ops::SESSION_SEND {
        return;
    }
    let caller = binding
        .attested()
        .map(|principal| format!("{principal:?}"))
        .unwrap_or_default();
    let field = refusal
        .detail
        .as_ref()
        .and_then(|detail| detail["field"].as_str())
        .unwrap_or("-");
    tracing::info!(target: "runner", caller = %caller, harness = %binding.identity.harness,
        session = %binding.identity.session, code = %refusal.code, field,
        "a session.send was refused");
}

fn refusal_frame(request: &Frame, refusal: &crate::runner::Refusal) -> Result<Frame, Error> {
    reply(request, FrameType::Error, serde_json::to_value(refusal)?)
}

/// The frame that ends a subscription whose next page failed with `e`, and the reason the
/// stream's close line names. A caller that may no longer read the session gets the
/// refusal a new subscribe would get, not a retryable error, since a retry would only be
/// refused again. That happens once the session's plan stops listing the caller among its
/// readers, or an adoption gives the session another owner. Any other failure is
/// retryable.
fn stream_end_frame(frame: &Frame, e: &crate::Error) -> (&'static str, Result<Frame, Error>) {
    match e.downcast_ref::<crate::runner::subscribe::ReadRevoked>() {
        Some(revoked) => ("read revoked", refusal_frame(frame, &revoked.0)),
        None => ("error", error(frame, "transient", &e.to_string())),
    }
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
    let caller = binding
        .attested()
        .map(|principal| format!("{principal:?}"))
        .unwrap_or_default();
    let from = match params.get("from") {
        Some(serde_json::Value::Object(_)) => "cursor".to_owned(),
        Some(serde_json::Value::String(from)) => from.clone(),
        _ => "live".to_owned(),
    };
    let mut subscription = match runner.subscribe(&binding, &params).await {
        Ok(subscription) => subscription,
        Err(refusal) => {
            tracing::info!(target: "runner", caller = %caller, from = %from, code = %refusal.code,
                "a session.subscribe was refused");
            if let Ok(frame) = refusal_frame(&frame, &refusal) {
                let _ = send(&egress, frame).await;
            }
            return;
        }
    };
    let start = subscription
        .after
        .as_ref()
        .map(|c| (c.wal_seq, c.sub_index));
    tracing::info!(target: "runner", session = %subscription.session_ref, caller = %caller,
        from = %from, wal_seq = ?start.map(|s| s.0), sub_index = ?start.map(|s| s.1),
        "a session.subscribe stream opened");
    let mut log = StreamLog {
        session: subscription.session_ref.clone(),
        caller,
        reason: "route closed",
        frames: 0,
        delivered: start,
    };
    loop {
        // Waits on the session's change signal; an idle stream does no work.
        let events = match runner.next_events(&mut subscription).await {
            Ok(events) => events,
            Err(e) => {
                let (reason, ended) = stream_end_frame(&frame, &e);
                log.reason = reason;
                if let Ok(ended) = ended {
                    let _ = send(&egress, ended).await;
                }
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
                    log.reason = "reply_too_large";
                    if let Ok(reply) = refusal_frame(&frame, &refusal) {
                        let _ = send(&egress, reply).await;
                    }
                    return;
                }
            };
            if send(&egress, data).await.is_err() {
                log.reason = "subscriber gone";
                return;
            }
            log.frames += 1;
        }
        log.delivered = subscription
            .after
            .as_ref()
            .map(|c| (c.wal_seq, c.sub_index));
    }
}

/// Logs how a `session.subscribe` stream ended and how far it had delivered, so a
/// subscriber's view of a session can be checked against the event log. A stream whose
/// route closes is dropped mid-await, skipping every `return`, so the line comes from
/// this guard's drop, and `reason` says "route closed" unless a return set another.
struct StreamLog {
    session: String,
    caller: String,
    reason: &'static str,
    frames: u64,
    delivered: Option<(u64, u64)>,
}

impl Drop for StreamLog {
    fn drop(&mut self) {
        let (wal_seq, sub_index) = self.delivered.unzip();
        tracing::info!(target: "runner", session = %self.session, caller = %self.caller,
            reason = self.reason, frames = self.frames, ?wal_seq, ?sub_index,
            "a session.subscribe stream ended");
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

async fn control(frame: &Frame, health: &Health) -> Result<Frame, Error> {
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
    reply(frame, FrameType::Response, serde_json::to_value(response)?)
}

#[cfg(test)]
mod runner_wire_tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn removed_runner_sign_in_is_an_unknown_management_op_for_every_caller() {
        let manifest = serde_json::to_value(manifest(None)).unwrap();
        assert!(!manifest["capabilities"]["provides"]
            .as_array()
            .unwrap()
            .contains(&json!(subc_protocol::peer::OPERATOR_APP_CAPABILITY)));
        assert!(!manifest["provides"]
            .as_array()
            .unwrap()
            .iter()
            .any(|role| role["operations"].as_array().is_some_and(|ops| ops
                .iter()
                .any(|op| op["name"] == "connectors.runner_sign_in"))));
        let (mut client, mut server) = tokio::io::duplex(8192);
        let (tx, mut rx) = mpsc::channel(8);
        let task = tokio::spawn(async move {
            serve_with_runner(&mut server, &tx, Arc::new(Health::default()), None, None).await
        });
        for (principal, harness, operator_app) in [
            (
                json!({"kind":"unverified"}),
                "desktop",
                json!({"app":"alfonso-desktop","pid":42}),
            ),
            (json!({"kind":"direct"}), "desktop", json!(null)),
            (
                json!({"kind":"reserved","module_id":"callosum"}),
                "fed-phone:123",
                json!(null),
            ),
            (
                json!({"kind":"reserved","module_id":"cingulate"}),
                "desktop",
                json!(null),
            ),
        ] {
            let bind = json!({"op":"route.bind","route_channel":7,"epoch":1,
                "principal":principal,"identity":{"harness":harness,"session":""},
                "operator_app":operator_app,
                "target":{"kind":"management_surface","module_id":crate::MODULE_ID}});
            let frame = Frame::build(
                FrameType::Request,
                flags(),
                0,
                0,
                1,
                serde_json::to_vec(&bind).unwrap(),
            )
            .unwrap();
            write_frame(&mut client, &frame).await.unwrap();
            assert_eq!(rx.recv().await.unwrap().header.ty, FrameType::Response);
            let mut replies = Vec::new();
            for method in ["connectors.runner_sign_in", "unknown.management_op"] {
                let frame = Frame::build(
                    FrameType::Request,
                    flags(),
                    7,
                    1,
                    2,
                    serde_json::to_vec(&json!({"method":method})).unwrap(),
                )
                .unwrap();
                write_frame(&mut client, &frame).await.unwrap();
                let reply = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(reply.header.ty, FrameType::Error);
                replies.push(serde_json::from_slice::<serde_json::Value>(&reply.body).unwrap());
            }
            assert_eq!(replies[0], replies[1]);
            assert_eq!(replies[0]["code"], "invalid_request");
            assert_eq!(replies[0]["message"], "unknown management method");
        }
        drop(client);
        task.await.unwrap().unwrap();
    }

    /// Every op a host's list declares reaches the runner through the frame loop. The
    /// loop recognizes runner ops by name before it looks at the route's harness, so an op
    /// declared for a host and missing from that recognition is offered by `role.describe`
    /// and then answered "unknown management method", which a caller can't tell from a
    /// runner that is down. With no runner behind the loop, a recognized op is refused as
    /// unavailable (or answered, for the ops the loop serves itself); only an unrecognized
    /// one gets the unknown-method reply.
    #[tokio::test]
    async fn every_op_a_host_declares_is_recognized_by_the_frame_loop() {
        let (mut client, mut server) = tokio::io::duplex(1 << 16);
        let (tx, mut rx) = mpsc::channel(8);
        let task = tokio::spawn(async move {
            serve_with_runner(&mut server, &tx, Arc::new(Health::default()), None, None).await
        });
        let hosts: [(&str, &[&str]); 3] = [
            ("opencode2", crate::runner::OPS_OPENCODE2),
            (crate::pi_head::HARNESS, crate::runner::OPS_PI),
            ("claude-code", crate::runner::OPS_CLAUDE_CODE),
        ];
        for (channel, (harness, ops)) in (7u16..).zip(hosts) {
            assert!(!ops.is_empty(), "{harness}");
            let bind = json!({"op":"route.bind","route_channel":channel,"epoch":1,
                "principal":{"kind":"reserved","module_id":"prefrontal-core"},
                "identity":{"harness":harness,"session":"ses_recognized"},
                "target":{"kind":"management_surface","module_id":crate::MODULE_ID}});
            let frame = Frame::build(
                FrameType::Request,
                flags(),
                0,
                0,
                1,
                serde_json::to_vec(&bind).unwrap(),
            )
            .unwrap();
            write_frame(&mut client, &frame).await.unwrap();
            assert_eq!(rx.recv().await.unwrap().header.ty, FrameType::Response);
            for (corr, method) in (2u64..).zip(ops.iter()) {
                let frame = Frame::build(
                    FrameType::Request,
                    flags(),
                    channel,
                    1,
                    corr,
                    serde_json::to_vec(&json!({"method":method,"params":{}})).unwrap(),
                )
                .unwrap();
                write_frame(&mut client, &frame).await.unwrap();
                let reply = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                let body = serde_json::from_slice::<serde_json::Value>(&reply.body).unwrap();
                assert_ne!(
                    body["message"], "unknown management method",
                    "{harness} declares {method}, and the frame loop doesn't recognize it"
                );
            }
        }
        drop(client);
        task.await.unwrap().unwrap();
    }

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

    /// A subscription ended because its caller may no longer read the session ends with
    /// the refusal a new subscribe would get, so the caller doesn't retry; any other
    /// failure ends it with a retryable error.
    #[test]
    fn a_revoked_subscription_ends_with_its_refusal_not_a_retryable_error() {
        let request = Frame::build(FrameType::Request, flags(), 7, 1, 99, b"{}".to_vec()).unwrap();
        let revoked: crate::Error = Box::new(crate::runner::subscribe::ReadRevoked(
            crate::runner::Refusal::new("scope_owner_mismatch", "not a reader", None),
        ));
        let (reason, ended) = stream_end_frame(&request, &revoked);
        let ended = ended.unwrap();
        assert_eq!(reason, "read revoked");
        assert_eq!(ended.header.ty, FrameType::Error);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&ended.body).unwrap()["code"],
            "scope_owner_mismatch"
        );
        let other: crate::Error = "the store went away".into();
        let (reason, ended) = stream_end_frame(&request, &other);
        assert_eq!(reason, "error");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&ended.unwrap().body).unwrap()["code"],
            "transient"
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

    /// A build without the `test-support` feature ignores the stand-in variable: with it
    /// set to a loopback address, Claude Code's gateway still sends with a subscription,
    /// which goes to Anthropic (`Upstream::Subscription`). The
    /// vault comes from the same branch, `Vault::claustrum`, since this build compiles no
    /// other vault: `claude_code::gateway::stand_in` exists only with the feature.
    #[cfg(not(feature = "test-support"))]
    #[test]
    fn a_build_without_test_support_never_redirects_the_claude_code_gateway() {
        std::env::set_var("THALAMUS_TEST_CLAUDE_CODE_UPSTREAM", "127.0.0.1:9");
        let ends = claude_code_gateway_ends(std::path::Path::new("/nonexistent/subc.json"));
        std::env::remove_var("THALAMUS_TEST_CLAUDE_CODE_UPSTREAM");
        let (upstream, _vault) = ends.expect("a shipped build's gateway ends never fail");
        assert_eq!(format!("{upstream:?}"), "Subscription");
    }

    /// A test build takes the stand-in its environment names. One that isn't on loopback is
    /// refused, so the gateway doesn't start and no Claude Code session runs. Without the
    /// variable the gateway sends with a subscription, which goes to Anthropic
    /// (`Upstream::Subscription`), as a shipped build always does.
    #[cfg(feature = "test-support")]
    #[test]
    fn a_test_build_sends_to_the_named_loopback_stand_in_only() {
        use crate::claude_code::gateway::stand_in::UPSTREAM_ENV;
        let connection = std::path::Path::new("/nonexistent/subc.json");
        std::env::set_var(UPSTREAM_ENV, "127.0.0.1:9");
        let taken = claude_code_gateway_ends(connection);
        std::env::set_var(UPSTREAM_ENV, "10.0.0.7:443");
        let remote = claude_code_gateway_ends(connection);
        std::env::remove_var(UPSTREAM_ENV);
        let unset = claude_code_gateway_ends(connection);
        let (upstream, _vault) = taken.expect("a loopback stand-in is taken");
        assert!(
            format!("{upstream:?}").contains("http://127.0.0.1:9"),
            "{upstream:?}"
        );
        let refusal = remote
            .err()
            .expect("a remote stand-in is refused")
            .to_string();
        assert!(refusal.contains("loopback"), "{refusal}");
        let (upstream, _vault) = unset.expect("without the variable the gateway is Anthropic's");
        assert_eq!(format!("{upstream:?}"), "Subscription");
    }
}
