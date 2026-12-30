use crate::agent_streams::journal::ChatFolders;
use crate::runner::import::app as chat_import;
use crate::runner_assembly::UpgradeAssembly;
use crate::{
    cli, harness_ops, health::Health, management::SharedLedger,
    repair_hidden_pi_replies as pi_repair, runner::retention::apply as retention_apply, Error,
    MODULE_ID,
};
use cortexkit_store::SqliteStore;
use cortexkit_store_types::StorageDescriptor;
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_protocol::{
    manifest::*, ErrorBody, Flags, Frame, FrameType, ModuleHelloAckBody, ModuleHelloBody, Priority,
    PROTOCOL_VERSION,
};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use thalamus_harness::ledger::{HoldLimit, Ledger};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    sync::mpsc,
};

mod agent_data;
mod control_requests;
use control_requests::{blocking_control, control, BlockingControl};
mod diagnostics_findings;
mod health_check;
use health_check::current_health;
#[cfg(all(test, target_os = "linux", target_arch = "x86_64"))]
pub(crate) use health_check::{health_answer_for_test, settings_health_for_test};
#[cfg(test)]
pub(crate) mod move_samples;
mod operator_confirm;
mod paired_device;
mod personal_app;
mod personal_routes;
#[cfg(test)]
mod personal_wire_tests;
#[cfg(test)]
mod retention_apply_tests;
mod upgrade;

const HELLO_TIMEOUT: Duration = Duration::from_secs(30);
const QUEUE_CAPACITY: usize = 64;
/// How many answers to one of the daemon's own questions (its health check, a settings
/// review) are made at once.
const CONTROL_CAPACITY: usize = 8;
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
/// How long the daemon may take for one frame before its connection counts as lost, which stops
/// every host. On an overloaded computer a large frame can take many seconds, and a daemon that is
/// gone closes the connection, which the reader sees at once.
const WRITE_TIMEOUT: Duration = Duration::from_secs(120);
// Matches subc-protocol 0.39.6's DRAIN_DAEMON_SHUTDOWN_V2_CAPABILITY.
const DRAIN_DAEMON_SHUTDOWN_V2_CAPABILITY: &str = "drain-daemon-shutdown/v2";
// The config requests use 2–4 and consumer claims start at 1 << 63.
const DRAIN_READY_CORR: u64 = 5;
const DRAIN_WAITING_CORR: u64 = 6;

pub fn manifest(nonce: Option<subc_os::LaunchNonceSource>) -> ModuleManifest {
    manifest_with_harnesses(nonce, routing_declaration::ROUTED_HARNESSES)
}

pub(crate) fn manifest_with_harnesses(
    nonce: Option<subc_os::LaunchNonceSource>,
    harnesses: &[&str],
) -> ModuleManifest {
    // What a person can undo without having to install anything again.
    let routine: Vec<String> = vec![
        crate::runner::harness_move::TRANSLATE.into(),
        crate::scenario_copy::OPERATION.into(),
    ];
    // CortexKit's own desktop and phone apps, which the daemon recognizes, may confirm these
    // themselves. From a terminal the daemon always asks the person about a program that comes
    // or goes.
    let confirmed = [
        routine.clone(),
        vec![harness_ops::INSTALL.into(), harness_ops::REMOVE.into()],
    ]
    .concat();
    let titled = ModuleManifest::builder(MODULE_ID, env!("CARGO_PKG_VERSION"))
        .trust_tier(Some(TrustTier::FirstParty))
        // OpenCode, Pi, Claude Code and Antigravity run as this module's child programs, with
        // their sign-in plugins.
        .hosts_third_party_code(true)
        .confirm_operations(Some(confirmed))
        .routine_operations(Some(routine))
        .capabilities(Some(CapabilityDeclarations {
            // `compaction-runner/v1`: this module serves a compaction provider's calls
            // on its sessions (`session.entries`, `session.apply_view`,
            // `session.applied_view`). A plan composer gives a session a compaction
            // item only when its runner declares it.
            provides: vec![
                subc_protocol::scope::FLOW_SCOPES_CAPABILITY.into(),
                subc_protocol::scope::SCOPE_WORKDIR_CAPABILITY.into(),
                // A worker's spending checks need the agent it works for, not just its project.
                subc_protocol::scope::SCOPE_ON_BEHALF_OF_CAPABILITY.into(),
                subc_protocol::scope::BIND_NO_PROJECT_CAPABILITY.into(),
                crate::personal::SCOPE_CAPABILITY.into(),
                crate::personal::CONFINED_CAPABILITY.into(),
                cortexkit_role_compaction::COMPACTION_RUNNER_PROVIDES.into(),
                cortexkit_role_agent_data::PROVIDES.into(),
                crate::doctor::PROVIDES.into(),
                // Asks the daemon to say on a phone's route whether that phone proved that it
                // runs the released app (`paired_device`).
                subc_protocol::peer::PEER_BUILD_CAPABILITY.into(),
                // A restart waits until Claude Code and Antigravity have finished their step.
                subc_protocol::session::ACCEPTING_DRAIN_CAPABILITY.into(),
            ],
            requires: vec![],
            must_never_reach: vec![],
        }))
        .provides(std::iter::once(ProviderRole::ManagementSurface {
            operations: vec![
                ManagementOperation {
                    name: "events_get".into(),
                    kind: ManagementOperationKind::Query,
                    description: Some(
                        "Read messages, run updates, and other recorded events for a chat.".into(),
                    ),
                },
                ManagementOperation {
                    name: diagnostics_findings::OPERATION.into(),
                    kind: ManagementOperationKind::Query,
                    description: Some(
                        "Read what is wrong now: agents' chats whose turns keep failing, and this module's own health.".into(),
                    ),
                },
                // The operator rebuilds harness data missing from disk from the agent
                // streams in Engram (`crate::agent_streams`).
                ManagementOperation {
                    name: crate::agent_streams::RESTORE_OPERATION.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some(
                        "Used by an operator to rebuild missing OpenCode, Pi, or Claude Code data from saved chat records.".into(),
                    ),
                },
                ManagementOperation {
                    name: retention_apply::OPERATION.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some("Assign a retention policy to existing idle chats without one.".into()),
                },
                ManagementOperation {
                    name: pi_repair::OPERATION.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some("Check or repair the index of selected historical Pi replies that Pi hid after intake.".into()),
                },
                ManagementOperation {
                    name: crate::runner::harness_move::TRANSLATE.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some(
                        "Used by an operator to prepare a chat's history for a move between OpenCode and Claude Code.".into(),
                    ),
                },
                // A chat move started from the apps: prefrontal freezes the old chat,
                // translates it, and for an OpenCode or Claude Code destination installs
                // the first view; Magic Context reads the move list in pages. Prefrontal
                // offers the move only when every one of these is declared here.
                ManagementOperation {
                    name: crate::runner::harness_move::FREEZE.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some(
                        "Stop new messages to a chat that is about to move to another harness.".into(),
                    ),
                },
                ManagementOperation {
                    name: crate::runner::harness_move::LIST_PAGE.into(),
                    kind: ManagementOperationKind::Query,
                    description: Some(
                        "Read one page of a moved or imported chat's list.".into(),
                    ),
                },
                ManagementOperation {
                    name: crate::runner::harness_move::INSTALL_VIEW.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some(
                        "Install a moved chat's first compaction view before its first turn.".into(),
                    ),
                },
                ManagementOperation {
                    name: crate::runner::harness_move::ABORT.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some(
                        "Used by an operator or another module to cancel an unfinished chat move and resume the original chat.".into(),
                    ),
                },
                ManagementOperation {
                    name: crate::runner::harness_move::RESET_DESTINATION.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some(
                        "Set aside an unused Claude Code chat admitted after its move was canceled, so the move can be retried.".into(),
                    ),
                },
                ManagementOperation {
                    name: crate::scenario_copy::OPERATION.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some(
                        "Used by an operator to copy an idle OpenCode chat's completed history into a new chat.".into(),
                    ),
                },
                ManagementOperation {
                    name: harness_ops::STATUS.into(),
                    kind: ManagementOperationKind::Query,
                    description: Some("Read harness availability and install progress.".into()),
                },
                ManagementOperation {
                    name: harness_ops::INSTALL.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some("Install a harness for Thalamus without changing personal copies.".into()),
                },
                ManagementOperation {
                    name: harness_ops::REMOVE.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some("Remove a harness's private Thalamus copies.".into()),
                },
                ManagementOperation {
                    name: harness_ops::CHOOSE_FOLDER.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some("Choose a folder for a chat waiting to be brought back from backup.".into()),
                },
                ManagementOperation {
                    name: chat_import::LIST_SOURCES.into(),
                    kind: ManagementOperationKind::Query,
                    description: Some("List existing OpenCode and Pi chats without changing them.".into()),
                },
                ManagementOperation {
                    name: chat_import::PREPARE.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some("Check an existing chat and seal a copy for its install, before anything is created for it.".into()),
                },
                ManagementOperation {
                    name: chat_import::DISCARD.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some("Release a sealed chat copy that will not be installed.".into()),
                },
                ManagementOperation {
                    name: chat_import::INSTALL.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some("Copy an existing chat into Thalamus without starting it.".into()),
                },
                ManagementOperation {
                    name: chat_import::INSTALL_VIEW.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: Some("Stage the compaction view before starting an imported chat.".into()),
                },
            ].into_iter().chain(personal_app::operations()).collect(),
            config_schema: serde_json::json!({"type":"object","properties":{},"additionalProperties":false}),
            observability: vec![],
            identity_scope: vec![IdentityScope::Project, IdentityScope::Session],
            concurrency: Concurrency::ModuleManaged,
        }).chain(std::iter::once(agent_data::role())).collect())
        .operation_title("events_get", "Read chat events")
        .expect("events_get has a declared operation and a valid title")
        .operation_title(diagnostics_findings::OPERATION, "Read current problems")
        .expect("diagnostics findings has a declared operation and a valid title")
        .operation_title(crate::agent_streams::RESTORE_OPERATION, "Restore chat data")
        .expect("agent stream restore has a declared operation and a valid title")
        .operation_title(retention_apply::OPERATION, "Apply chat retention")
        .expect("retention apply has a declared operation and a valid title")
        .operation_title(pi_repair::OPERATION, "Repair hidden Pi replies")
        .expect("hidden Pi reply repair has a declared operation and a valid title")
        .operation_title(
            crate::runner::harness_move::TRANSLATE,
            "Move a chat between harnesses",
        )
        .expect("harness translation has a declared operation and a valid title")
        .operation_title(crate::runner::harness_move::FREEZE, "Freeze a chat before its move")
        .expect("harness move freeze has a declared operation and a valid title")
        .operation_title(crate::runner::harness_move::LIST_PAGE, "Read a chat move or import list")
        .expect("harness move list paging has a declared operation and a valid title")
        .operation_title(crate::runner::harness_move::INSTALL_VIEW, "Install a moved chat's first view")
        .expect("harness move view install has a declared operation and a valid title")
        .operation_title(crate::runner::harness_move::ABORT, "Cancel a chat move")
        .expect("harness move cancellation has a declared operation and a valid title")
        .operation_title(crate::runner::harness_move::RESET_DESTINATION, "Reset an empty chat move destination")
        .expect("harness move reset has a declared operation and a valid title")
        .operation_title(crate::scenario_copy::OPERATION, "Copy an OpenCode chat")
        .expect("scenario copying has a declared operation and a valid title")
        .operation_title(harness_ops::STATUS, "See which agent programs are installed")
        .expect("harness status has a declared operation and a valid title")
        .operation_title(harness_ops::INSTALL, "Install an agent program")
        .expect("harness install has a declared operation and a valid title")
        .operation_title(harness_ops::REMOVE, "Remove a private harness")
        .expect("harness removal has a declared operation and a valid title")
        .operation_title(harness_ops::CHOOSE_FOLDER, "Choose a folder for a returning chat")
        .expect("choosing a folder has a declared operation and a valid title")
        .operation_title(chat_import::LIST_SOURCES, "List chats for import")
        .expect("import listing has a declared operation and a valid title")
        .operation_title(chat_import::PREPARE, "Prepare an existing chat for install")
        .expect("import preparation has a declared operation and a valid title")
        .operation_title(chat_import::DISCARD, "Discard a prepared chat")
        .expect("import discard has a declared operation and a valid title")
        .operation_title(chat_import::INSTALL, "Install an existing chat")
        .expect("chat import has a declared operation and a valid title")
        .operation_title(chat_import::INSTALL_VIEW, "Stage an imported chat's view")
        .expect("import view staging has a declared operation and a valid title");
    personal_app::titles()
        .fold(titled, |manifest, (operation, title)| {
            manifest
                .operation_title(operation, title)
                .expect("each operation for a person's own app has a valid title")
        })
        // A Lucide icon name; the apps show a generic icon if they don't know it.
        .icon("blocks")
        .expect("the module icon is a valid Lucide name")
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
        .role_declarations(routing_declaration::routing_declarations(harnesses))
        .provider_declarations(Some(vault_declaration()))
        .events(Some(
            crate::session_events::EVENT_NAMES
                .iter()
                .zip(crate::session_events::EVENT_SUMMARIES)
                .map(|(name, summary)| {
                    let mut headers = vec!["session_ref".into(), "agent".into()];
                    if crate::session_events::TURN_EVENTS.contains(name) {
                        headers.push(crate::session_events::RUN_HEADER.into());
                    }
                    EventDeclaration::new(*name, 1)
                        .with_headers(headers)
                        .with_summary(Some(summary.into()))
                })
                .collect(),
        ))
        .flow_operations(Some(vec![
            "events_get".into(),
            diagnostics_findings::OPERATION.into(),
        ]))
        .provenance(Some(cli::provenance(nonce)))
        // The name the CortexKit apps and `ck` show for this module, on their Permissions
        // pages among others. It is a fixed literal the protocol's display-name rules
        // accept, which `manifest_names_the_module_third_party_harnesses` checks.
        .display_name(Some(DISPLAY_NAME.to_owned()))
        .expect("the module's display name is valid plain text")
        // The project's own name, which the apps show under the display name.
        .module_name(Some(MODULE_NAME.to_owned()))
        .expect("the module's own name is valid plain text")
        .build()
}

/// What this module reads from the Credential Vault: people's model logins, company gateways,
/// and the key of the encrypted chat files, which it shares with Model Runner. The vault takes
/// the declaration from a module that the daemon marks as CortexKit's own. Without it the module
/// would depend on rows that Setup writes, and a person can remove those on the Permissions page.
fn vault_declaration() -> subc_protocol::provider_declarations::ProviderDeclarations {
    let grants = ["llm-provider", "llm-gateway", "llm-runner"]
        .map(|category| serde_json::json!({"category": category, "operation": "read"}));
    let entry = [
        ("v".to_owned(), 1.into()),
        ("grants".to_owned(), grants.to_vec().into()),
    ];
    [("claustrum".to_owned(), entry.into_iter().collect())].into()
}

/// The module's name as people see it in the CortexKit apps and `ck`: what it does, since
/// the apps hide internal module names.
pub(crate) const DISPLAY_NAME: &str = "Third-Party Harnesses";

/// The project's own name, shown under [`DISPLAY_NAME`] in the apps' Settings.
pub(crate) const MODULE_NAME: &str = "Thalamus";

/// The runner's compaction: each session's provider state and the routes to
/// providers, attesting this module's id. Sessions a store restore affected move to
/// fresh history lines first.
pub(crate) fn open_compaction(
    runner: &Arc<crate::runner::Runner>,
    store: &Arc<cortexkit_store::SqliteStore>,
    high_water: Arc<thalamus_high_water::HighWater>,
    connection_file: std::path::PathBuf,
    moved_views_under: Option<&std::path::Path>,
) -> Result<(), Error> {
    let compaction = crate::runner::Compacting {
        sessions: crate::neutral::session::Compaction::new(
            crate::neutral::store::CompactionStore::open_with_number_floor(
                store.clone(),
                crate::runner::import::store::admitted_refs,
                crate::runner::import::store::tag_floor,
            )?,
        ),
        routes: Arc::new(crate::neutral::route::Routes::new(
            connection_file.clone(),
            runner.daemon_upgrade.clone(),
        )),
        modules: Arc::new(crate::compaction::client::SubcRoutes::new(
            connection_file,
            runner.daemon_upgrade.clone(),
        )),
        last_requests: Default::default(),
        notices: Default::default(),
        moved_views: moved_views_under.map(crate::moved_view::folder),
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
    handshake_manifest(stream, nonce, manifest(nonce.map(|n| n.source())), None).await
}

#[derive(Debug)]
struct HelloRefused(String);

impl std::fmt::Display for HelloRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "module HELLO was refused ({})", self.0)
    }
}

impl std::error::Error for HelloRefused {}

async fn handshake_manifest<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    nonce: Option<&subc_os::LaunchNonce>,
    manifest: ModuleManifest,
    resume_token: Option<String>,
) -> Result<ModuleHelloAckBody, Error> {
    let control_ops = vec![
        subc_protocol::session::MODULE_CONTROL_OP_HEALTH_CHECK.into(),
        config_gate::SCHEMA_OP.into(),
        subc_protocol::config::CONFIG_REVIEW_OP.into(),
    ];
    let mut capabilities = vec![
        subc_protocol::session::DRAIN_DAEMON_SHUTDOWN_CAPABILITY.into(),
        DRAIN_DAEMON_SHUTDOWN_V2_CAPABILITY.into(),
    ];
    if upgrade::LIVE_UPGRADE {
        capabilities.push(subc_protocol::session::LIVE_UPGRADE_CAPABILITY.into());
    }
    let body = serde_json::to_vec(&ModuleHelloBody {
        manifest,
        protocol_ver: PROTOCOL_VERSION,
        control_ops: Some(control_ops),
        launch_nonce: nonce.map(|n| n.value().to_owned()),
        module_capabilities: Some(capabilities),
        resume_token,
    })?;
    let hello = Frame::build(FrameType::Hello, flags(), 0, 0, 1, body)?;
    tokio::time::timeout(HELLO_TIMEOUT, async {
        write_frame(stream, &hello).await?;
        let frame = read_frame(stream)
            .await?
            .ok_or("daemon closed before HELLO_ACK")?;
        match frame.header.ty {
            FrameType::HelloAck => {
                let ack: ModuleHelloAckBody = serde_json::from_slice(&frame.body)?;
                if frame.header.channel != 0
                    || frame.header.epoch != 0
                    || frame.header.corr != hello.header.corr
                    || ack.negotiated_ver != PROTOCOL_VERSION
                {
                    return Err("HELLO_ACK did not match the module registration".into());
                }
                Ok(ack)
            }
            FrameType::Error => {
                let error: ErrorBody = serde_json::from_slice(&frame.body)?;
                Err(HelloRefused(error.code).into())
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
        cortexkit_store_types::StorageBackend::Sqlite { path } => {
            let root = Path::new(path).parent().ok_or("store path has no parent")?;
            let root = if root.as_os_str().is_empty() {
                Path::new(".")
            } else {
                root
            };
            crate::private_fs::resolve_root(root).map_err(|error| {
                format!("resolving module data folder {}: {error}", root.display()).into()
            })
        }
        _ => Err("harness ledger requires sqlite storage".into()),
    }
}

#[derive(Clone)]
pub(crate) struct ModuleStorage {
    descriptor: StorageDescriptor,
    root: PathBuf,
}

impl ModuleStorage {
    pub(crate) fn from_ack(ack: &ModuleHelloAckBody) -> Result<Self, Error> {
        let descriptor = storage_descriptor(ack)?;
        // Keep the daemon's descriptor for store and lease operations. Resolve only the
        // root used to find the module's private files, once for this start.
        let root = module_data_root(&descriptor)?;
        Ok(Self { descriptor, root })
    }

    /// The CortexKit data folder, which holds each module's own folder. Taken from the path
    /// that the daemon gave, because this module's folder can be a link to another place.
    fn data_folder(&self) -> Option<PathBuf> {
        let cortexkit_store_types::StorageBackend::Sqlite { path } = &self.descriptor.backend
        else {
            return None;
        };
        // Models and other programs read paths below this folder, so they get the spelling
        // that every Windows program understands, with one kind of separator.
        #[cfg(windows)]
        let path = crate::claude_code::process::ordinary_windows_path(path);
        #[cfg(windows)]
        let path: &str = &path;
        let folder = Path::new(path).parent()?.parent()?;
        Some(folder.components().collect())
    }
}

pub fn open_ledger(
    ack: &ModuleHelloAckBody,
) -> Result<(Arc<SqliteStore>, SharedLedger, PathBuf), Error> {
    open_ledger_reporting(ModuleStorage::from_ack(ack)?, |_| {})
}

fn open_ledger_reporting(
    ModuleStorage { descriptor, root }: ModuleStorage,
    restore_status: impl Fn(Option<String>),
) -> Result<(Arc<SqliteStore>, SharedLedger, PathBuf), Error> {
    if thalamus_high_water::restore_install::is_interrupted(&root) {
        return Err(start_hold::RestoreCutOff.into());
    }
    // Opened with the removals journal, which replays every deletion the database has
    // not applied (a restored older copy) before anything reads it. A journal error
    // stops the start with its reason name on the storage health detail.
    let store = Arc::new(crate::removals::open(&descriptor).map_err(|error| {
        start_hold::StoreNotOpened {
            error,
            folder: root.clone(),
        }
    })?);
    // The chain versions can move between the start's preflight and the lease it now
    // holds, so they are read again before any chain migrates. A refusal drops the store,
    // and its lease with it.
    crate::preflight::recheck_store(&store)?;
    crate::store_schema::migrate_main(&store)?;
    let path = match &descriptor.backend {
        cortexkit_store_types::StorageBackend::Sqlite { path } => PathBuf::from(path),
        _ => unreachable!(),
    };
    let handle = crate::restore_install::finish_backup_restore_with(
        &store,
        &path,
        restore_status,
        |kept| {
            let handle = crate::high_water::open_preserving(store.clone(), &path, kept)?;
            if !kept.is_empty() {
                crate::agent_streams::bring_back::prepare_preserving(&store, kept)?;
            }
            Ok(handle)
        },
    )?;
    // The restart sweep of deliveries left in flight runs once the hosts have started
    // (`sweep_in_flight`), since one handed to a host its holder kept settles from that
    // host instead.
    let ledger = Ledger::open(store.clone(), HoldLimit(60_000))?.with_high_water(handle);
    Ok((store, Arc::new(Mutex::new(ledger)), root))
}

/// The restart sweep (`Ledger::restart_sweep_except`): every delivery still in flight is marked
/// `outcome_unknown` and is never sent again, except one handed to a native session in
/// `held` ([`crate::runner::Runner::held_host_sessions`]). Such a host is kept by its
/// holder across the restart, so the delivery stays `handed_to_host` and settles from the
/// host's own evidence. A start runs it once its held hosts are known (OpenCode 2's server
/// adopted, the hosted Pi heads registered as recovering), and a stop once its hosts are
/// stopped or let go.
pub(crate) fn sweep_in_flight(
    ledger: &SharedLedger,
    held: &std::collections::BTreeSet<String>,
) -> Result<(), Error> {
    ledger
        .lock()
        .map_err(|_| "ledger mutex poisoned")?
        .restart_sweep_except(crate::now(), |receipt| {
            held.contains(&receipt.request.session.0)
        })?;
    Ok(())
}

/// What [`open_runner`] assembles: the runner, its session-event publisher and routing
/// relay, and adapters for the OpenCode 2, Claude Code and Pi hosts named by the
/// configuration.
pub(crate) struct OpenedRunner {
    pub runner: Arc<crate::runner::Runner>,
    pub events: Arc<crate::session_events::Publisher>,
    pub opencode2: Option<Arc<crate::opencode2::Opencode2Host>>,
    pub claude_code: Option<Arc<crate::claude_code::host::ClaudeCodeHost>>,
    pub antigravity: Option<Arc<crate::antigravity::host::AntigravityHost>>,
    /// The Pi host and the configuration's `pi` section, when it has one.
    pub pi: Option<(Arc<crate::pi_head::PiHeadHost>, crate::config::PiConfig)>,
    /// The runner's routing relay, whose observation outbox the stop drains.
    pub routing: Arc<crate::routing::Relay>,
}

/// Assemble the runner on an opened store. A start calls it again on the same store after an
/// error.
#[allow(clippy::too_many_arguments)]
pub(crate) fn open_runner(
    store: &Arc<SqliteStore>,
    ledger: &SharedLedger,
    root: &std::path::Path,
    high_water: Arc<thalamus_high_water::HighWater>,
    health: &Arc<Health>,
    connection_file_path: &std::path::Path,
    nonce: Option<&subc_os::LaunchNonce>,
    compat: &Arc<crate::holder_launch::compat::Compat>,
    secrets: &crate::module_secrets::Secrets,
    config: &crate::config::LaunchConfig,
    programs: &Arc<crate::harness_programs::Programs>,
    upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
) -> Result<OpenedRunner, Error> {
    #[cfg(test)]
    startup_compat_tests::received(root, "runner", compat);
    // Session events and step hints share one renewable bus credential.
    let bus = Arc::new(crate::session_events::live::LiveBus::with_reachability(
        connection_file_path.to_path_buf(),
        crate::MODULE_ID,
        health.bus.clone(),
    ));
    let events = crate::session_events::Publisher::open(store.clone(), health.as_ref())?;
    events.start_with_bus(bus.clone());
    health.late_results(ledger);
    crate::native_tools::share_late_results(ledger, root);
    let route_events =
        crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT)?;
    route_events.start(Arc::new(crate::session_events::live::FactBus::new(
        bus.clone(),
    )));
    // The shared OpenCode 2 server, when the module's configuration names one. It
    // starts when its first session needs it.
    // Without a section it is the installed OpenCode, looked up at each start of a server.
    let opencode2_config = config
        .opencode2
        .clone()
        .or_else(|| config.found_opencode2(root));
    let opencode2 = opencode2_config.as_ref().map(|launch| {
        let (ledger, launch) = (ledger.clone(), launch.clone());
        let host = Arc::new(match config.finds_opencode2 {
            true => {
                crate::opencode2::Opencode2Host::installed(ledger, launch, programs.clone(), root)
            }
            false => crate::opencode2::Opencode2Host::new(ledger, launch, root),
        });
        // The server's holder takes this instance at a generation above every earlier
        // instance's, so a later instance always displaces this one and never the reverse.
        host.set_generation(attach_generation(root, store.epoch()));
        // A held server's record must pass what this build serves before it attaches.
        host.set_compat(compat.clone());
        host.set_secrets(secrets.clone());
        host.set_health(health.clone());
        host
    });
    let mut hosts: std::collections::BTreeMap<String, Arc<dyn crate::runner::host::Host>> =
        std::collections::BTreeMap::new();
    if let Some(host) = &opencode2 {
        hosts.insert(crate::opencode2::HARNESS.into(), host.clone());
    }
    // Claude Code sessions, unless the settings switch it off: with the program a
    // `claude_code` section names, else with the one found on this computer when a process
    // starts. Each session's process starts with its first delivery, once the gateway and
    // the MCP server are wired in (`ClaudeCodeHost::set_gateway`, `set_tools`, in
    // `start_claude_code`).
    let claude_code_fork_tools =
        config.hosts_claude_code() && config.settings.claude_code.fork_tools;
    let claude_code = match config.claude_code.clone() {
        Some(config) => Some(crate::claude_code::host::ClaudeCodeHost::new(
            ledger.clone(),
            config,
            root,
        )),
        None => config.finds_claude_code.then(|| {
            crate::claude_code::host::ClaudeCodeHost::installed(ledger.clone(), programs.clone())
        }),
    };
    if let Some(host) = &claude_code {
        hosts.insert(crate::claude_code::HARNESS.into(), host.clone());
        host.catalog_trust.set(compat.trust.clone());
        host.set_health(health.clone());
    }
    let antigravity = match config.antigravity.clone() {
        Some(config) => Some(crate::antigravity::host::AntigravityHost::new(
            ledger.clone(),
            config,
            root,
        )),
        None => config.finds_antigravity.then(|| {
            crate::antigravity::host::AntigravityHost::installed(ledger.clone(), programs.clone())
        }),
    };
    if let Some(host) = &antigravity {
        hosts.insert(crate::antigravity::HARNESS.into(), host.clone());
        host.catalog_trust.set(compat.trust.clone());
    }
    // Pi heads, when the configuration has a `pi` section. Each head attaches through the
    // Pi attach endpoint, which starts with the hosted-head supervisor in `start_pi`.
    let pi = match config.pi.clone() {
        Some(config) => Some((
            Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone())?),
            config,
        )),
        None => None,
    };
    if let Some((host, _)) = &pi {
        if config.finds_pi() {
            host.set_programs(programs.clone());
        }
        host.catalog_trust.set_launches(compat.clone());
        hosts.insert(
            crate::pi_head::HARNESS.into(),
            host.clone() as Arc<dyn crate::runner::host::Host>,
        );
    }
    let runner = crate::runner::Runner::with_upgrade(
        store.clone(),
        high_water.clone(),
        ledger.clone(),
        hosts,
        Some(crate::native_tools::SubcProvider::with_upgrade(
            connection_file_path.to_path_buf(),
            upgrade.clone(),
        )),
        upgrade,
        crate::runner::RunnerMode::Managed,
    )?;
    runner.set_fork_tools_on(crate::claude_code::HARNESS, claude_code_fork_tools);
    runner.set_fork_tools_on(
        crate::antigravity::HARNESS,
        config.hosts_antigravity() && config.settings.antigravity.fork_tools,
    );
    runner.set_harness_move_root(root.to_path_buf());
    runner.set_switched_off(crate::runner_assembly::switched_off(&config.settings));
    runner.set_plan_pauses(true);
    runner.set_plan_waits(true);
    runner.set_session_holds(true);
    runner.set_spend_limit_refusals(true);
    runner.set_spend_check_waits(true);
    runner.set_spending_unsettled(true);
    runner.set_turn_end_stamps(true);
    runner.set_mid_run_model(true);
    runner.set_follows_folder(true);
    runner.set_package_source(Arc::new(
        crate::runner::harness_move::package_route::Daemon::new(
            connection_file_path.to_path_buf(),
            runner.daemon_upgrade.clone(),
        ),
    ));
    if let Some(config) = &opencode2_config {
        crate::opencode2::configure_fork_tools(&runner, config);
    }
    #[cfg(any(unix, windows))]
    if let Some((host, config)) = &pi {
        let rows = runner.seed_pi_session_files(host.as_ref())?;
        runner.set_fork_tools_on(crate::pi_head::HARNESS, config.fork_tools);
        tracing::debug!(target: "pi_head", rows, "seeded held Pi session-file associations from stored session rows");
    }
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
        runner.daemon_upgrade.clone(),
    )?;
    routing.attach_events(&route_events);
    runner.set_routing(routing.clone());
    runner.start_budget_release_worker(routing.clone());
    let routes = crate::compaction::client::SubcRoutes::new(
        connection_file_path.to_path_buf(),
        runner.daemon_upgrade.clone(),
    );
    let effort_catalog = crate::runner::effort_catalog::Catalog::new(
        routes.shared_tool_transport(crate::runner::effort_catalog::MODULE),
    );
    effort_catalog.set_trust(compat.trust.clone());
    runner.set_effort_catalog(effort_catalog.clone());
    runner.watch_tracker_catalog(connection_file_path.to_path_buf());
    runner
        .enable_billing(
            root,
            // Astrocyte serves `watermark.get` on its management surface.
            Some(routes.management_transport("astrocyte")),
        )
        .map_err(|error| {
            let folder = root.join("opencode-sessions");
            format!("the folder {} can't be used: {error}", folder.display())
        })?;
    // The separate payer store can come up after the runner has started serving chats.
    let declare = config
        .settings
        .payer
        .declare
        .iter()
        .map(|host| host.feed())
        .collect();
    runner.start_payer(
        root,
        Some(routes.management_transport("astrocyte")),
        declare,
    );
    open_compaction(
        &runner,
        store,
        high_water,
        connection_file_path.to_path_buf(),
        Some(root),
    )?;
    // Nothing below fails. What outlives the runner starts only here, so an attempt that
    // failed above leaves nothing running beside the next one.
    crate::native_tools::late_events::start(
        ledger.clone(),
        Arc::new(crate::native_tools::late_events::sdk::SdkBus::new(
            bus.clone(),
        )),
    );
    crate::fact_events::start_send_publishers(store.clone(), bus, health);
    health.fact_events(route_events);
    compat.trust.attach(&effort_catalog);
    let refresh = crate::model_facts::Refresh::new(
        root.to_path_buf(),
        Arc::new(config.clone()),
        compat,
        &effort_catalog,
    );
    effort_catalog.start(refresh.map(|refresh| Box::new(refresh) as _));
    if let Some(host) = &claude_code {
        host.attach_runner(&runner);
    }
    if let Some(host) = &antigravity {
        host.attach_runner(&runner);
    }
    crate::antigravity::save_recorded_layouts(&runner, root);
    Ok(OpenedRunner {
        runner,
        events,
        opencode2,
        claude_code,
        antigravity,
        pi,
        routing,
    })
}

/// A configured Pi host's holder-facing attach endpoint and hosted-head supervisor.
struct Pi {
    hosted: crate::pi_hosted::Hosted,
    /// Kept to close the heads' routes at a stop, before the runner seals its runs.
    endpoint: Arc<crate::pi_head::open::Endpoint>,
}

/// Start the holder-facing Pi attach endpoint for `host`, and then the heads listed
/// with `pi-head add`, which attach through their holders. Plans for attaching heads
/// come from core, reached through the daemon under this module's attested identity.
#[cfg(any(unix, windows))]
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
    generation: u64,
    compat: Arc<crate::holder_launch::compat::Compat>,
    secrets: crate::module_secrets::Secrets,
    programs: &Arc<crate::harness_programs::Programs>,
) -> Result<Pi, Error> {
    #[cfg(test)]
    startup_compat_tests::received(root, "pi", &compat);
    let found = config
        .hosted_heads
        .as_ref()
        .is_some_and(|hosted| hosted.found.is_some());
    let endpoint = crate::pi_head::open::Endpoint::new(
        runner.clone(),
        host.clone(),
        Arc::new(crate::pi_head::core_plan::CorePlanSource::new(
            connection_file_path.to_path_buf(),
            nonce,
            runner.daemon_upgrade.clone(),
        )),
        Arc::new(crate::pi_head::open::HealthLiveness(health.clone())),
    );
    if let Some(hosted) = &config.hosted_heads {
        runner.declare_cache_policy(crate::pi_head::HARNESS, &hosted.cache_policy);
        // As on OpenCode 2: anthropic-auth 2.20.0 and later, placed with this build, warm a
        // run's cache only during its tool waits when the run asks so.
        runner.declare_cache_tool_waits(crate::pi_head::HARNESS);
    }
    if let Some(hosted) = &config.hosted_heads {
        if let Some(loader) = &hosted.loader {
            let commit = crate::pi_hosted::build_commit();
            let extension = hosted.extension(root, commit.as_deref())?;
            endpoint.configure_loader(loader, &extension, health);
        }
    }
    if found {
        // A chat that is stored here is one somebody goes on with.
        if !runner
            .private_host_launches(crate::pi_head::HARNESS)?
            .is_empty()
        {
            programs.pi.need_for_stored_chats()?;
        }
        let (endpoint, health) = (Arc::downgrade(&endpoint), health.clone());
        programs.pi.on_extension(move |tree| {
            if let Some(endpoint) = endpoint.upgrade() {
                endpoint.configure_loader(tree, tree, &health);
            }
        });
        if programs.pi.needed() {
            // A Pi of an earlier instance asks for this build's extension right after its
            // attach. Before Pi is needed there is none, and nothing is written for it.
            programs.pi.prepare_extension().await?;
        }
    }
    // Every head an earlier instance left running under its holder: its attach waits
    // (`503 recovering`) until this instance's supervisor adopts it, rather than being
    // refused as a Pi this instance never started.
    crate::pi_hosted::recovering(root, &host);
    // The holder's plugin connection is the only path to the attach endpoint.
    let hosted = crate::pi_hosted::start(
        root.to_path_buf(),
        secrets,
        config.hosted_heads,
        found.then(|| programs.pi.clone()),
        host,
        vault,
        generation,
        compat,
        Arc::downgrade(&endpoint),
        health.clone(),
        Arc::downgrade(runner),
        config.drain_max_minutes,
        config.sessions_max,
        config.idle_stop_minutes,
    );
    Ok(Pi { hosted, endpoint })
}

#[cfg(not(any(unix, windows)))]
#[allow(clippy::too_many_arguments)]
async fn start_pi(
    runner: &Arc<crate::runner::Runner>,
    host: Arc<crate::pi_head::PiHeadHost>,
    config: crate::config::PiConfig,
    root: &std::path::Path,
    health: &Arc<Health>,
    _connection_file_path: &std::path::Path,
    _nonce: Option<&subc_os::LaunchNonce>,
    vault: Option<crate::vault_relay::HostVault>,
    generation: u64,
    compat: Arc<crate::holder_launch::compat::Compat>,
    secrets: crate::module_secrets::Secrets,
    _programs: &Arc<crate::harness_programs::Programs>,
) -> Result<Pi, Error> {
    #[cfg(test)]
    startup_compat_tests::received(root, "pi", &compat);
    crate::pi_hosted::start(
        root.to_path_buf(),
        secrets,
        config.hosted_heads,
        None,
        host,
        vault,
        generation,
        compat,
        std::sync::Weak::new(),
        health.clone(),
        Arc::downgrade(runner),
        config.drain_max_minutes,
        config.sessions_max,
        config.idle_stop_minutes,
    )
    .map(|never| match never {})
}

/// What this build serves of the hosts earlier instances left under holders in the module
/// data folder `root`, and the digests its configuration there gives each of them: a held
/// host launched with other settings or another plugin isn't adopted
/// ([`crate::holder_launch::digest`]).
pub(crate) fn start_compat(
    root: &std::path::Path,
    config: Arc<crate::config::LaunchConfig>,
) -> crate::holder_launch::compat::Compat {
    #[cfg(test)]
    if let Some(compat) = startup_compat_tests::computed(root) {
        return compat;
    }
    let mut compat = crate::holder_launch::compat::Compat::this_build();
    compat.trust = crate::catalog_trust::Checker::open(root);
    if let Some(paths) = config.cached_model_paths(root, &compat.trust) {
        compat.update_model_paths(root, config.clone(), paths);
    }
    compat.opencode2_launch = crate::opencode2::auth_plugins::expectation(root, &config);
    let source = crate::holder_launch::digest::source(root, config);
    compat.digests = crate::holder_launch::digest::expectations(&source);
    compat.source = Some(source);
    compat
}

/// [`start_compat`] for the start's adoption, carrying the holders its preflight found
/// silent (`silent`), so adoption doesn't wait the hello bound on them a second time.
fn held_compat(
    root: &std::path::Path,
    silent: &crate::holder_launch::compat::SilentHolders,
    config: Arc<crate::config::LaunchConfig>,
) -> crate::holder_launch::compat::Compat {
    let mut compat = start_compat(root, config);
    compat.silent = silent.clone();
    // This process serves the folder, so what it sees of a withdrawal is kept for its next
    // start.
    compat.trust.own_marker();
    compat
}

/// Name each held host the passing preflight adopts flagged (`flagged`, by host id, with
/// what differs): once per start in the log, and in health's detail, which it doesn't
/// degrade. Such a host is served as it runs, and takes this build's settings at its next
/// launch.
fn flag_held_settings(health: &Health, flagged: &std::collections::BTreeMap<String, String>) {
    for (host, differs) in flagged {
        tracing::warn!(target: "lifecycle", host, %differs,
            "a held host runs settings this build wouldn't launch it with; it is adopted and gets them at its next launch");
    }
    health.held_settings(
        (!flagged.is_empty()).then(|| flagged.values().cloned().collect::<Vec<_>>().join("; ")),
    );
}

async fn blocking_compat(
    compute: impl FnOnce() -> crate::holder_launch::compat::Compat + Send + 'static,
) -> Result<crate::holder_launch::compat::Compat, Error> {
    Ok(tokio::task::spawn_blocking(compute).await?)
}

async fn prepare_compat(
    root: &std::path::Path,
    silent: &crate::holder_launch::compat::SilentHolders,
    config: Arc<crate::config::LaunchConfig>,
) -> Result<crate::holder_launch::compat::Compat, Error> {
    let root = root.to_owned();
    let silent = silent.clone();
    // Executable and plugin hashing must not block the task polling the control loop.
    blocking_compat(move || held_compat(&root, &silent, config)).await
}

/// One start's opened store and launch snapshot. Every host uses the same bytes the
/// preflight judged, rather than re-reading potentially replaced launch files between phases.
pub(crate) struct CompatibleStart {
    pub store: Arc<SqliteStore>,
    pub ledger: SharedLedger,
    pub root: PathBuf,
    pub compat: Arc<crate::holder_launch::compat::Compat>,
}

/// Run the start's compatibility preflight ([`crate::preflight`]) until it passes, then open
/// the store. While it refuses, or the store doesn't open, the instance stays up and serves
/// nothing: health names the cause, a runner request is refused transient, and both are
/// tried again every re-ask interval ([`thalamus_holder::reask_every`]), so the instance
/// goes on once, say, the holders it can't serve have ended or the disk has space again.
/// `None` when a drain notice came first: the instance then exits without a store.
async fn open_once_compatible(
    storage: &ModuleStorage,
    health: &Arc<Health>,
    drain: &crate::drain::Drain,
    serving: &tokio::sync::watch::Sender<Serving>,
    silent: &crate::holder_launch::compat::SilentHolders,
    secrets: &crate::module_secrets::Snapshot,
    config: Arc<crate::config::LaunchConfig>,
) -> Option<CompatibleStart> {
    open_compatible_within(
        storage,
        health,
        drain,
        serving,
        thalamus_holder::hello_wait(),
        thalamus_holder::reask_every(),
        silent,
        secrets,
        config,
    )
    .await
}

/// [`open_once_compatible`], waiting at most `wait` for each holder's `describe` and
/// trying again every `reask` while the start can't go on. The holders that didn't
/// answer the passing run are left in `silent` for the start's adoption.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn open_compatible_within(
    storage: &ModuleStorage,
    health: &Arc<Health>,
    drain: &crate::drain::Drain,
    serving: &tokio::sync::watch::Sender<Serving>,
    wait: Duration,
    reask: Duration,
    silent: &crate::holder_launch::compat::SilentHolders,
    secrets: &crate::module_secrets::Snapshot,
    config: Arc<crate::config::LaunchConfig>,
) -> Option<CompatibleStart> {
    let mut prepared: Option<Arc<crate::holder_launch::compat::Compat>> = None;
    let mut hold = start_hold::Hold::new(health, serving, drain);
    let ModuleStorage { descriptor, root } = storage;
    loop {
        if drain.notice().is_some() {
            return None;
        }
        silent.clear();
        let compat = match &prepared {
            Some(compat) => compat.clone(),
            None => match prepare_compat(root, silent, config.clone()).await {
                Ok(compat) => {
                    let compat = Arc::new(compat);
                    prepared = Some(compat.clone());
                    compat
                }
                Err(error) => {
                    hold.start(&error);
                    if hold.wait(reask).await {
                        continue;
                    }
                    return None;
                }
            },
        };
        #[cfg(test)]
        startup_compat_tests::received(root, "preflight", &compat);
        compat.judged.clear();
        let checked = crate::preflight::check(root, descriptor, &compat, secrets, wait).await;
        let refusal = match checked {
            Err(refusal) => refusal,
            Ok(_) => {
                if drain.notice().is_some() {
                    return None;
                }
                // After a failed attempt health and the refusals keep naming its cause until
                // this one has worked.
                if !hold.holding() {
                    health.preflight_passed();
                    serving.send_replace(Serving::Starting);
                }
                let storage = storage.clone();
                let start_health = health.clone();
                let phase_started = tokio::time::Instant::now();
                let opened = tokio::task::spawn_blocking(move || {
                    open_ledger_reporting(storage, |reason| start_health.restore_retention(reason))
                })
                .await
                .unwrap_or_else(|error| Err(error.into()));
                match opened {
                    Err(error) => match error.downcast::<crate::preflight::Refusal>() {
                        Ok(refusal) => *refusal,
                        Err(error) => {
                            health.storage(Some(error.to_string()));
                            hold.start(&error);
                            if hold.wait(reask).await {
                                continue;
                            }
                            return None;
                        }
                    },
                    Ok((store, ledger, root)) => {
                        log_startup_phase("store_open", phase_started);
                        hold.over();
                        flag_held_settings(health, &compat.judged.flagged());
                        return Some(CompatibleStart {
                            store,
                            ledger,
                            root,
                            compat,
                        });
                    }
                }
            }
        };
        tracing::warn!(target: "lifecycle", reason = "preflight_refused", %refusal,
            "this build can't serve what an earlier instance left; serving nothing until it can");
        health.held(
            refusal.to_string(),
            refusal.sentence(),
            refusal.health_cause(),
        );
        serving.send_replace(Serving::Refused(refusal.sentence()));
        if !hold.wait(reask).await {
            return None;
        }
    }
}

pub async fn run(connection_file_path: PathBuf, user_path: PathBuf) -> Result<(), Error> {
    run_started(connection_file_path, user_path, tokio::time::Instant::now()).await
}

#[doc(hidden)]
pub async fn run_started(
    connection_file_path: PathBuf,
    user_path: PathBuf,
    started: tokio::time::Instant,
) -> Result<(), Error> {
    // Only online entry points adopt. The inherited descriptor must be close-on-exec
    // before startup can launch any holder or host; holder/offline modes never get here.
    let inherited = subc_client_rs::registration::adopt_channel()?;
    on_heap(|| {
        run_inner(
            connection_file_path,
            user_path,
            |_, _| {},
            inherited,
            started,
        )
    })
    .await
}

/// `future`'s result as a future on the heap. A module start is one deep chain of large
/// futures, which together can fill the stack of the thread that runs them. A function of its
/// own, so that the caller's stack frame has no room set aside for the whole future.
#[inline(never)]
fn on_heap<F: std::future::Future>(future: impl FnOnce() -> F) -> std::pin::Pin<Box<F>> {
    Box::pin(future())
}

pub(crate) fn log_startup_phase(phase: &'static str, started: tokio::time::Instant) {
    tracing::info!(target: "lifecycle", phase, elapsed_ms = started.elapsed().as_millis() as u64,
        "startup phase finished");
}

mod config_gate;
mod daemon_features;
pub(crate) mod disabled_hosts;
mod gateway_hosts;
pub(crate) mod registration;
mod routing_declaration;
#[cfg(test)]
mod routing_tests;
mod scope_describe;
pub(crate) mod start_hold;
mod stream_services;
#[cfg(feature = "test-support")]
mod test_grants;
#[cfg(test)]
use gateway_hosts::claude_code_gateway_ends;
use gateway_hosts::{start_antigravity, start_claude_code};
#[cfg(test)]
pub(crate) use gateway_hosts::{start_antigravity_with_deps, Antigravity};

#[cfg(all(feature = "runner-crash-hooks", debug_assertions, unix))]
mod control_close_hook;

#[cfg(test)]
mod startup_compat_tests;

/// The generation this instance attaches to holders at: its store lease's epoch `epoch`,
/// or one more than the highest generation any holder record in `root` names, whichever
/// is larger. A holder refuses a `hello` that doesn't exceed the highest generation it
/// took, so an instance below it could adopt none of its hosts. The lease's epoch only
/// grows while its lease file lives beside the store, which a restore of `store.db` alone
/// keeps; but a store that arrives without its lease file (a lost or deleted lease file, a
/// data folder put back by hand) starts a fresh lease just above the epoch its database
/// last recorded, which can be below a generation a later instance attached its holders
/// at. A record that can't be read names no generation.
pub(crate) fn attach_generation(root: &std::path::Path, epoch: u64) -> u64 {
    let dir = thalamus_holder::holders_dir(root);
    let highest = std::fs::read_dir(&dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension().is_some_and(|ext| ext == "json")
                && path
                    .file_name()
                    .is_some_and(|name| !name.to_string_lossy().starts_with('.'))
        })
        .filter_map(|path| thalamus_holder::record::read_record(&path).ok().flatten())
        .map(|record| record.highest_generation)
        .max();
    match highest {
        Some(highest) => epoch.max(highest.saturating_add(1)),
        None => epoch,
    }
}

#[cfg(test)]
mod generation_tests;

async fn run_inner(
    connection_file_path: PathBuf,
    user_path: PathBuf,
    observe: impl FnOnce(&crate::runner::Runner, &tokio::sync::watch::Sender<Serving>),
    inherited: Option<Box<dyn subc_client_rs::ModuleStream>>,
    started: tokio::time::Instant,
) -> Result<(), Error> {
    debug_assert!(
        inherited.is_some() || !subc_os::registration_channel::supervised(),
        "a supervised start must adopt its registration before initializing hosts"
    );
    // The path the daemon launches this module from, before a deploy can replace it: a
    // restart's stop asks the build placed there whether it adopts the held hosts.
    crate::holder_launch::digest::note_placed_image();
    // Only the initial connection can use the inherited registration channel or nonce.
    let registered_channel = inherited.is_some();
    // Cache the fallback nonce before any child can inherit its one-read pipe.
    // An adopted connection attests the module without sending that nonce in HELLO.
    let nonce = subc_os::launch_nonce()?;
    let connection = connection_file::read(&connection_file_path).inspect_err(|_| {
        tracing::error!(target: "control", reason = "connection_file_unavailable", "daemon connection failed");
    })?;
    let endpoint = connection
        .endpoints
        .first()
        .ok_or("connection file has no endpoints")?;
    let mut stream: Box<dyn subc_client_rs::ModuleStream> = match inherited {
        Some(stream) => stream,
        None => Box::new(
            tokio::time::timeout(
                HELLO_TIMEOUT,
                TcpStream::connect(format!("{}:{}", endpoint.host, endpoint.port)),
            )
            .await??,
        ),
    };
    authenticate_client(&mut stream, &connection, Duration::from_secs(2)).await?;
    let hello_nonce = nonce.as_ref().filter(|_| !registered_channel);
    let manifest = manifest(hello_nonce.map(|nonce| nonce.source()));
    #[cfg(not(windows))]
    let hello_manifest = manifest.clone();
    #[cfg(windows)]
    let hello_manifest = manifest;
    let ack = handshake_manifest(&mut stream, hello_nonce, hello_manifest, None).await.inspect_err(|_| {
        tracing::error!(target: "control", reason = "module_handshake_failed", "daemon handshake failed");
    })?;
    daemon_features::log_fallbacks(&ack);
    let health = Arc::new(Health::default());
    health.bus.start(started);
    let drain = Arc::new(crate::drain::Drain::default());
    drain.set_takes_reports(
        ack.subc_capabilities
            .iter()
            .any(|word| word == subc_protocol::session::DRAIN_WAITING_CAPABILITY),
    );
    let signal = Arc::new(crate::runner::daemon_upgrade::Upgrade::default());
    let (serving, _) = tokio::sync::watch::channel(Serving::Starting);
    // The holders the start's preflight found silent, which its adoption doesn't wait on again.
    let silent = crate::holder_launch::compat::SilentHolders::default();
    let storage = ModuleStorage::from_ack(&ack)?;
    let root = &storage.root;
    let personal = crate::personal::Access::opening(root.clone());
    let deployment = crate::config::config_path(root);
    // The status operations and the hosts share one install store, version list and set of
    // version probes: a pin a host takes is what refuses a removal.
    let management = Arc::new(harness_ops::StatusReader::refreshing(root.clone()));
    let programs = crate::harness_programs::Programs::new(management.clone());
    // Before the control connection can take an install or a removal.
    let _ = programs.hold_carried();
    let mut control = upgrade::Control::new(
        #[cfg(not(windows))]
        &connection_file_path,
        #[cfg(not(windows))]
        manifest,
        root,
        &deployment,
        &user_path,
        stream,
        ack.clone(),
        health.clone(),
        management.clone(),
        drain.clone(),
        serving.clone(),
        personal.clone(),
        &signal.scopes,
        #[cfg(not(windows))]
        signal.clone(),
        registered_channel,
    )?;
    // Convert the legacy settings before declaring the new file, so the daemon can
    // capture the converted bytes on its first get.
    let mut hold = start_hold::Hold::new(&health, &serving, &drain);
    let settings_files = [deployment.as_path(), user_path.as_path()];
    let loaded = loop {
        let read = start_hold::stamps(settings_files).await;
        let loaded = match crate::config::converter::convert(root, &deployment, &user_path) {
            Ok(_) => control.initial_settings().await,
            Err(error) => Ok(Err(error.into())),
        };
        let end = match loaded {
            Ok(Ok(loaded)) => break loaded,
            Ok(Err(error)) => {
                hold.settings(&error);
                let again =
                    hold.wait_for_files(thalamus_holder::reask_every(), settings_files, read);
                match control.through_start(None, again).await {
                    Ok(true) => continue,
                    // A drain notice came: the daemon ends the connection next.
                    Ok(false) => control.wait(None).await,
                    Err(end) => end,
                }
            }
            Err(end) => end,
        };
        return registration::connection_result(
            end.result,
            registered_channel,
            end.restart || drain.notice().is_some(),
        );
    };
    let config = Arc::new(loaded.config);
    if !config.personal_chats_enabled {
        personal.disable();
    }
    management.set_switched_off(config.settings.switched_off().collect());
    let warnings = config.warnings.iter().map(|warning| {
        tracing::warn!(target: "settings", pointer = %warning.pointer, reason = warning.reason, "settings warning");
        format!("{}: {}", warning.pointer, warning.reason)
    }).collect();
    let (unapproved, summary, cause) = loaded
        .unapproved
        .map(|(detail, summary, cause)| (Some(detail), summary, Some(cause)))
        .unwrap_or_default();
    health.settings(unapproved, summary, warnings, cause);
    for (component, reason) in &config.plugin_fallbacks {
        tracing::warn!(target: "plugin", component, %reason, "using the bundled runtime tree");
    }
    health.plugin_fallbacks(config.plugin_fallbacks.clone());
    hold.over();
    let opening = async {
        let mut hold = start_hold::Hold::new(&health, &serving, &drain);
        let mut vault = start_hold::VaultWait::new(&health, &serving);
        let (secrets, resolver) =
            crate::module_secrets::connect(&connection_file_path, &mut vault, signal.clone()).await;
        let snapshot = loop {
            let ready = match secrets.snapshot(root, &mut vault).await {
                Ok(snapshot) => crate::module_secrets::remove_legacy_files(root).map(|()| snapshot),
                Err(error) => Err(error),
            };
            let error = match ready {
                Ok(snapshot) => break snapshot,
                Err(error) => error,
            };
            hold.start(&error);
            if !hold.wait(thalamus_holder::reask_every()).await {
                return (None, secrets, resolver);
            }
            vault.again();
        };
        let opened = open_once_compatible(
            &storage,
            &health,
            &drain,
            &serving,
            &silent,
            &snapshot,
            config.clone(),
        )
        .await;
        (opened, secrets, resolver)
    };
    let (opened, secrets, resolver) = match control.through_start(Some(&config), opening).await {
        Err(end) => {
            // The connection ended before the start passed its preflight: nothing was
            // opened or adopted, so this instance exits as it is.
            return registration::connection_result(
                end.result,
                registered_channel,
                end.restart || drain.notice().is_some(),
            );
        }
        Ok(opened) => opened,
    };
    let Some(opened) = opened else {
        // A drain came before the preflight passed: the store stays unopened and every
        // holder as it was. The instance exits once the daemon ends the connection.
        serving.send_replace(Serving::Unavailable);
        let end = control.wait(Some((&config, false))).await;
        return registration::connection_result(
            end.result,
            registered_channel,
            end.restart || drain.notice().is_some(),
        );
    };
    // Set once the connection has ended: a start that waits for its next attempt then ends.
    let (connection_ended, mut ending) = tokio::sync::watch::channel(false);
    let starting_hosts = async {
        // The data folder exists now, and the loaders need their entries before a host attaches.
        let plugin_data = opened.root.clone();
        if let Err(error) = tokio::task::spawn_blocking(move || {
            crate::runtime_trees::prepare_at_start(&plugin_data);
        })
        .await
        {
            tracing::warn!(target: "plugin", %error, "could not prepare bundled runtime trees");
        }
        // Whether the daemon keeps this module's containment, and its held hosts, across
        // a restart: it decides what the stop does on a drain `restart` (`crate::drain`).
        let carry_containment = config.settings.carry_containment;
        let (
            database,
            runner,
            events,
            opencode2,
            claude_code,
            antigravity,
            pi,
            _vault_relay,
            routing,
        ) = 'opened: {
            let CompatibleStart {
                store,
                ledger,
                root,
                compat,
            } = opened;
            secrets.prune_gone(&root).await;
            let high_water = ledger
                .lock()
                .map_err(|_| "ledger mutex poisoned")?
                .high_water()
                .ok_or("high-water check missing")?;
            health.high_water(high_water.report().metrics());
            let restored = crate::agent_streams::restore_reported(high_water.report());
            // Before the runner opens: a chat without its data serves nothing until it is back.
            // Every stream is checked again while such a chat is left, also at a later start.
            // The high-water repair records that the streams need checking. Don't queue
            // this again: the first start may already have listed just the backup chats.
            let restored = crate::agent_streams::bring_back::prepare(&store, false)? || restored;
            crate::high_water::start_top_up(&high_water);
            health.storage(None);
            health.watch_lease(&store);
            // Now that this process holds the store lease, pin this build's executable
            // for host launches, so a deploy that replaces the installed file before the
            // next restart can't stop new hosts from starting.
            // Keep a pinned executable an earlier build's holder or its host's
            // parent process (the keeper) may still be running from.
            let in_use = thalamus_holder::record::pins_in_use(&thalamus_holder::holders_dir(&root));
            if let Err(error) = thalamus_host_supervisor::pin_self_executable(
                &root.join("host-supervisor"),
                &crate::supervisor_build_identity(),
                &|path| in_use.keeps(path),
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
            if carry_containment {
                tracing::info!(target: "lifecycle", carry_containment,
                            "a restart keeps this module's hosts");
            } else {
                tracing::info!(target: "lifecycle", carry_containment,
                            "a restart stops this module's hosts");
            }
            // The Claude Code host (when configured) is registered with the runner here;
            // its gateway address and MCP server are wired in where those start, below.
            let mut hold = start_hold::Hold::new(&health, &serving, &drain);
            let OpenedRunner {
                runner,
                events,
                opencode2,
                claude_code,
                antigravity,
                pi,
                routing,
            } = loop {
                let opened = open_runner(
                    &store,
                    &ledger,
                    &root,
                    high_water.clone(),
                    &health,
                    &connection_file_path,
                    nonce.as_ref(),
                    &compat,
                    &secrets,
                    &config,
                    &programs,
                    signal.clone(),
                );
                let error = match opened {
                    Ok(opened) => break opened,
                    Err(error) => error,
                };
                hold.start(&error);
                let goes_on = tokio::select! {
                    goes_on = hold.wait(thalamus_holder::reask_every()) => goes_on,
                    _ = ending.wait_for(|ended| *ended) => false,
                };
                if !goes_on {
                    break 'opened (None, None, None, None, None, None, None, None, None);
                }
            };
            hold.over();
            runner.set_carry_containment(carry_containment);
            runner.wait_for_steady_clock();
            if let Some(folder) = storage.data_folder() {
                runner.save_outputs_below(folder);
            }
            let keys = crate::archive_key::ArchiveKeys::new(resolver.clone());
            let files = crate::runner::closed::files::ClosedFiles::new(&root, Arc::new(keys));
            runner.set_closed_files(files);
            drain.set_runner(&runner);
            observe(&runner, &serving);
            #[cfg(any(unix, windows))]
            crate::pi_hosted::sessions::check_at_start(&root, &health);
            // Only the holder of the store lease may clean up: until then an earlier
            // instance can still be installing. Nothing waits for it.
            let installs = management.store().clone();
            // An earlier instance could start servers until its lease ended.
            let opencode = programs.hold_carried();
            let own = programs.own_opencode().clone();
            let cleaned = tokio::task::spawn_blocking(move || {
                installs.recover_at_start(opencode);
                if opencode {
                    own.all_held();
                }
            });
            let updated = Arc::downgrade(&management);
            tokio::spawn(async move {
                let _ = cleaned.await;
                harness_ops::updates::keep(updated).await;
            });
            let persons_pi = programs.pi.clone();
            tokio::spawn(async move { persons_pi.clean_up_from_now().await });
            if !config.hosts_claude_code() {
                crate::harness_sign_ins::forget(&root);
            }
            disabled_hosts::stop(
                &root,
                &config,
                &compat,
                attach_generation(&root, store.epoch()),
                &secrets,
                &runner,
                &health,
            )
            .await;
            if !config.hosts_opencode2() {
                for holder in [
                    crate::opencode2::held::HOST_ID,
                    crate::opencode2::held::WORKERS_HOST_ID,
                ] {
                    programs.opencode.release_gone(&root, holder);
                }
            }
            // The plugins reach the vault only through the relay, even when it is unavailable.
            let mut vault_relay = crate::vault_relay::open_for_hosts(
                &root,
                || {
                    Arc::new(crate::vault_relay::Live::with_upgrade(
                        connection_file_path.clone(),
                        nonce.as_ref(),
                        signal.clone(),
                    ))
                },
                opencode2.as_deref(),
                &secrets,
                &health,
            )
            .await;
            vault_relay.wake_account_waits(&runner);
            if vault_relay.relay.is_none() {
                compat.relay_unavailable();
            }
            // A configured Pi host's attach endpoint and the heads it starts, which reach
            // the vault through the relay while it is on. If the endpoint can't start, only
            // Pi heads are lost: every other host's sessions keep being served.
            let phase_started = tokio::time::Instant::now();
            let pi = match pi {
                Some((host, config)) => match on_heap(|| {
                    start_pi(
                        &runner,
                        host,
                        config,
                        &root,
                        &health,
                        &connection_file_path,
                        nonce.as_ref(),
                        Some(vault_relay.hosts.clone()),
                        attach_generation(&root, store.epoch()),
                        compat.clone(),
                        secrets.clone(),
                        &programs,
                    )
                })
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
            log_startup_phase("pi", phase_started);
            (
                Some((ledger, store, restored)),
                Some(runner),
                Some(events),
                opencode2,
                claude_code,
                antigravity,
                pi,
                Some(vault_relay),
                Some(routing),
            )
        };
        let (ledger, stream_store) = match database {
            Some((ledger, store, restored)) => (Some(ledger), Some((store, restored))),
            None => (None, None),
        };
        if let Some(host) = &opencode2 {
            health.opencode2(host);
        }
        // From here on, keep the opened resources even if startup fails: hosted
        // processes may already be running, and only the orderly stop below ends their
        // runs as interrupted and stops each host through its holder.
        let mut start_error = None;
        let phase_started = tokio::time::Instant::now();
        let (opencode2, opencode2_host) = match (&runner, opencode2) {
            (Some(runner), Some(host)) => match crate::opencode2::start(runner, host.clone()).await
            {
                Ok(running) => (Some(running), Some(host)),
                Err(error) => {
                    start_error = Some(error);
                    (None, None)
                }
            },
            _ => {
                log_startup_phase("opencode_heads", phase_started);
                log_startup_phase("opencode_workers", phase_started);
                (None, None)
            }
        };
        // A configured Claude Code host needs the two loopback servers its sessions talk
        // to: the MCP server that serves their plan tools, and the gateway every model
        // request of theirs goes through. Both live as long as this module serves. If
        // either fails to start, only Claude Code is lost: the host refuses to launch a
        // session without them, while every other host's sessions keep being served.
        let phase_started = tokio::time::Instant::now();
        let claude_code = match (&runner, &ledger, claude_code) {
            (Some(runner), Some(ledger), Some(host)) if start_error.is_none() => {
                let antigravity_on = config.hosts_antigravity();
                match start_claude_code(
                    runner,
                    ledger,
                    host,
                    resolver.clone(),
                    &programs,
                    antigravity_on,
                )
                .await
                {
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
        log_startup_phase("claude_code", phase_started);
        let phase_started = tokio::time::Instant::now();
        let antigravity = match (&runner, &ledger, antigravity) {
            (Some(runner), Some(ledger), Some(host)) if start_error.is_none() => {
                match start_antigravity(runner, ledger, host, resolver.clone()).await {
                    Ok(started) => Some(started),
                    Err(error) => {
                        tracing::error!(target:"lifecycle", %error, "Antigravity's MCP server or gateway didn't start; its sessions are refused");
                        None
                    }
                }
            }
            _ => None,
        };
        log_startup_phase("antigravity", phase_started);
        // Deliveries the last instance left in flight are swept only now: every held host has
        // been adopted or registered (OpenCode 2's server above, the hosted Pi heads in
        // `start_pi`), so a delivery handed to one stays in flight for its host to settle.
        let phase_started = tokio::time::Instant::now();
        if let (None, Some(ledger), Some(runner)) = (&start_error, &ledger, &runner) {
            let (ledger, runner) = (ledger.clone(), runner.clone());
            start_error = tokio::task::spawn_blocking(move || -> Result<(), Error> {
                sweep_in_flight(&ledger, &runner.held_host_sessions()?)
            })
            .await
            .map_err(Error::from)
            .and_then(|result| result)
            .inspect_err(|_| {
                tracing::error!(target: "ledger", reason = "restart_sweep_failed", "ledger write failed");
            }).err();
        }
        log_startup_phase("restart_sweep", phase_started);
        let watcher = runner.as_ref().map(|runner| runner.spawn_watcher());
        Ok::<_, Error>((
            carry_containment,
            ledger,
            runner,
            events,
            opencode2,
            opencode2_host,
            claude_code,
            antigravity,
            pi,
            _vault_relay,
            watcher,
            routing,
            stream_store,
            start_error,
        ))
    };
    tokio::pin!(starting_hosts);
    // A connection that ends while the start opens its hosts is stopped once they are
    // open, as before the control channel was served during the start.
    let (ended, opened_hosts) = match control
        .through_start(Some(&config), &mut starting_hosts)
        .await
    {
        Ok(started) => (None, started),
        Err(end) => {
            connection_ended.send_replace(true);
            (Some(end), starting_hosts.await)
        }
    };
    let (
        carry_containment,
        ledger,
        runner,
        events,
        opencode2,
        opencode2_host,
        claude_code,
        antigravity,
        pi,
        _vault_relay,
        watcher,
        routing,
        stream_store,
        mut start_error,
    ) = match opened_hosts {
        Ok(started) => started,
        Err(error) => {
            if ended.is_none() {
                let _ = control.report_startup(&config, false).await;
            }
            return Err(error);
        }
    };
    let hosts_ready = runner.is_some()
        && (config.pi.is_none() || pi.is_some())
        && (!config.hosts_claude_code() || claude_code.is_some())
        && (!config.hosts_antigravity() || antigravity.is_some());
    let personal_task = (config.personal_chats_enabled && ended.is_none() && start_error.is_none())
        .then(|| {
            personal.start(
                root.clone(),
                connection_file_path.clone(),
                &signal,
                health.clone(),
                drain.clone(),
                config.personal.clone(),
            )
        });
    let mut recovery_jobs = tokio::task::JoinSet::<()>::new();
    if ended.is_none() && start_error.is_none() {
        let root = root.clone();
        recovery_jobs.spawn_blocking(move || crate::personal::refresh_installed_plugins(&root));
    }
    let phase_started = tokio::time::Instant::now();
    let producer = match (&runner, stream_store) {
        (Some(runner), Some((store, restored))) if ended.is_none() && start_error.is_none() => {
            let door = Arc::new(crate::agent_streams::live::SubcDoor::with_upgrade(
                connection_file_path.clone(),
                nonce.as_ref(),
                signal.clone(),
            ));
            match stream_services::ready(
                runner,
                events,
                store.clone(),
                door.clone(),
                opencode2_host.clone(),
                claude_code
                    .as_ref()
                    .map(|_| crate::claude_code::process::PINNED_VERSION.to_owned()),
                antigravity
                    .as_ref()
                    .map(|running| running.host.clone() as Arc<dyn ChatFolders>),
                restored,
                crate::agent_data::STREAM_NAMING,
            ) {
                Ok((ready, mut producer)) => {
                    runner.set_move_receiver(
                        crate::agent_data::receive::Receiver::new(
                            root,
                            door.clone(),
                            door.clone(),
                            opencode2_host
                                .map(|host| host as Arc<dyn crate::agent_data::receive::Host>),
                        )
                        .with_file_hosts(
                            pi.as_ref().and_then(|pi| pi.endpoint.move_host()),
                            claude_code.as_ref().map(|claude| {
                                crate::agent_data::receive::FileHost::ClaudeCode(
                                    claude.host.clone(),
                                )
                            }),
                        )
                        .with_chats(
                            antigravity
                                .as_ref()
                                .map(|running| running.host.clone() as Arc<dyn ChatFolders>),
                        ),
                    );
                    if let Serving::Ready {
                        restorer: Some(restorer),
                        ..
                    } = &ready
                    {
                        producer.bring_back =
                            Some(crate::agent_streams::bring_back::Service::start(
                                store.clone(),
                                door.clone(),
                                door.clone(),
                                restorer.clone(),
                                runner,
                            ));
                    }
                    producer.discard = Some(crate::agent_streams::discard::Service::start(
                        store,
                        door.clone(),
                        door,
                        producer.cover.clone(),
                        runner.clone(),
                    ));
                    health.runner(runner);
                    health.agent_streams(&producer);
                    recovery_jobs.spawn(runner.background_recovery());
                    log_startup_phase("stream_services", phase_started);
                    serving.send_replace(ready);
                    log_startup_phase("ready", started);
                    let runner = runner.clone();
                    let cleanup = runner.clone();
                    recovery_jobs.spawn(async move {
                        runner.prune_tool_call_tombstones_after_start().await;
                    });
                    recovery_jobs.spawn(async move {
                        cleanup.clean_import_preparations_periodically().await;
                    });
                    Some(producer)
                }
                Err(error) => {
                    log_startup_phase("stream_services", phase_started);
                    serving.send_replace(Serving::Unavailable);
                    start_error = Some(error);
                    None
                }
            }
        }
        _ => {
            serving.send_replace(Serving::Unavailable);
            None
        }
    };
    // ACK waits for the runner and each configured host's service. Listed Pi
    // heads attach independently; a failing head is reported on host health.
    let ready = hosts_ready && producer.is_some();
    let ended = match ended {
        Some(end) => Some(end),
        None => control.report_startup(&config, ready).await.err(),
    };
    let startup_failed = start_error.is_some();
    let end = match (start_error, ended) {
        (Some(error), end) => upgrade::End {
            result: Err(error),
            restart: end.is_some_and(|end| end.restart),
        },
        (None, Some(end)) => end,
        (None, None) => control.wait(Some((&config, ready))).await,
    };
    drop(control);
    let result = end.result;
    serving.send_replace(Serving::Unavailable);
    if let Some(runner) = &runner {
        runner.stop_import_conversions();
    }
    drop(producer);
    drop(recovery_jobs);
    // The drain notice, when the daemon sent one, and the carried-containment setting
    // decide whether this stop keeps the held hosts; either way it ends `STOP_BOUND` from
    // here, the end of the control connection.
    let notice = drain.notice();
    let stop_deadline = crate::drain::stop_deadline(tokio::time::Instant::now());
    let personal_stop = personal_task.map(|task| task.stop(stop_deadline));
    // A restart keeps the held hosts only while the instance the daemon starts next can
    // adopt them: the build now at this module's placed path says so, by its own
    // measurement when it is this build, and by its `stage-compatibility` answer when a
    // deploy put another build there. The check is bounded to leave the stop its time.
    let daemon_shutdown = notice
        .as_ref()
        .is_some_and(|notice| notice.reason == subc_client_rs::RouteCloseReason::DaemonShutdown);
    let reason = if end.restart && !daemon_shutdown {
        Some(&subc_client_rs::RouteCloseReason::Restart)
    } else {
        notice.as_ref().map(|notice| &notice.reason)
    };
    let row = match crate::drain::row(reason, carry_containment && !startup_failed) {
        crate::drain::Row::KeepHosts => {
            let bound = crate::holder_launch::digest::NEXT_BUILD_CHECK_BOUND
                .min(stop_deadline.saturating_duration_since(tokio::time::Instant::now()) / 2);
            let adopts =
                crate::holder_launch::digest::next_instance_adopts(root, bound, config.clone())
                    .await;
            crate::drain::row_checked(reason, carry_containment, || {
                adopts.err().into_iter().collect()
            })
        }
        crate::drain::Row::StopHosts => crate::drain::Row::StopHosts,
    };
    tracing::info!(target: "lifecycle", ?row, ?reason,
        "the control connection ended; stopping");
    if let Some(watcher) = watcher {
        watcher.abort();
    }
    // The native sessions on held hosts, read before the stop lets any host go: a stop
    // that keeps the hosts leaves what was handed to them in flight for the next instance
    // (`sweep_in_flight` below). A stop that ends them leaves nothing in flight.
    let held = match (row, &runner) {
        (crate::drain::Row::KeepHosts, Some(runner)) => {
            runner.held_host_sessions().unwrap_or_else(|error| {
                tracing::warn!(target: "ledger", %error, "the sessions on held hosts couldn't be read; the stop's sweep marks every delivery in flight unknown");
                Default::default()
            })
        }
        _ => Default::default(),
    };
    // The Pi heads' endpoint is closed before the runner seals, through its own handle,
    // since the heads themselves stop with the other held hosts after the seal.
    let pi_endpoint = pi.as_ref().map(|pi| pi.endpoint.clone());
    // Only one of the two held-host futures below runs, by row, and each takes the Pi
    // supervisor: dropped without either, it would stop every head. The rest of the Pi
    // parts (the attach listener) live until this stop is over.
    let (pi_hosted, _pi_parts) = match pi {
        Some(Pi { hosted, endpoint }) => (Some(hosted), Some(endpoint)),
        None => (None, None),
    };
    let pi_hosted = std::sync::Mutex::new(pi_hosted);
    let take_pi = || pi_hosted.lock().unwrap_or_else(|p| p.into_inner()).take();
    let stop = stop_for(
        row,
        runner.as_deref(),
        move || {
            if let Some(endpoint) = pi_endpoint {
                endpoint.close();
            }
        },
        async {
            stop_held_together(
                async {
                    if let Some(hosted) = take_pi() {
                        hosted.shutdown().await;
                    }
                },
                async {
                    if let Some(opencode2) = &opencode2 {
                        opencode2.shutdown().await;
                    }
                },
            )
            .await;
        },
        async {
            if let Some(hosted) = take_pi() {
                hosted.release().await;
            }
            if let Some(opencode2) = &opencode2 {
                opencode2.release().await;
            }
        },
        async {
            if let Some(claude_code) = &claude_code {
                claude_code.host.shutdown().await;
            }
        },
        async {
            if let Some(antigravity) = &antigravity {
                antigravity.host.shutdown().await;
            }
        },
    );
    if tokio::time::timeout_at(stop_deadline, stop).await.is_err() {
        tracing::warn!(target: "runner", reason = "host_shutdown_budget_exhausted", "shutdown sealing or host teardown exhausted the stop budget");
    }
    // A Pi supervisor the stop's time ran out on: a stop that keeps the hosts still lets
    // its heads go to their holders rather than dropping it, which would stop them.
    if let Some(hosted) = take_pi() {
        match row {
            crate::drain::Row::KeepHosts => hosted.let_go(),
            #[cfg(any(unix, windows))]
            crate::drain::Row::StopHosts => drop(hosted),
            #[cfg(not(any(unix, windows)))]
            crate::drain::Row::StopHosts => match hosted {},
        }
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
    let ledger_stop = if let Some(ledger) = ledger {
        tokio::task::spawn_blocking(move || -> Result<(), Error> {
            let swept = sweep_in_flight(&ledger, &held).inspect_err(|_| {
                tracing::error!(target: "ledger", reason = "shutdown_sweep_failed", "ledger write failed");
            });
            let closed = (|| {
                let ledger = ledger.lock().map_err(|_| "ledger mutex poisoned")?;
                if let Some(handle) = ledger.high_water() { handle.close()?; }
                Ok(())
            })();
            swept.and(closed)
        })
        .await.map_err(Error::from).and_then(|result| result)
    } else {
        Ok(())
    };
    let payer_stop = if let Some(payer) = runner.as_ref().and_then(|runner| runner.payer()) {
        tokio::task::spawn_blocking(move || {
            if let Err(error) = payer.close() {
                tracing::warn!(target: "payer", %error, "the payer store's clean stop wasn't recorded");
            }
        }).await.map_err(Error::from)
    } else {
        Ok(())
    };
    if let Some(stopped) = personal_stop {
        stopped.await;
    }
    if startup_failed {
        if let Err(error) = ledger_stop.and(payer_stop) {
            tracing::warn!(target: "lifecycle", %error, "store cleanup failed after startup failed");
        }
        return result;
    }
    ledger_stop?;
    payer_stop?;
    registration::connection_result(result, registered_channel, end.restart || notice.is_some())
}

/// What a live module does to its runs and hosts as it stops, for `row` (`crate::drain`).
/// `close_pi` closes the Pi heads' routes, `stop_held` stops the hosts the daemon can
/// carry to the next instance (the hosted Pi heads and the OpenCode 2 server),
/// `release_held` lets those hosts go to their holders for the next instance to adopt,
/// `stop_claude_code` stops every `claude`, and `stop_antigravity` stops Antigravity's
/// agent. Only one of `stop_held` and `release_held` runs. This seals the runs that the
/// row ends, once and before any of the stops starts, so none of them seals anything.
pub(crate) async fn stop_for(
    row: crate::drain::Row,
    runner: Option<&crate::runner::Runner>,
    close_pi: impl FnOnce(),
    stop_held: impl std::future::Future<Output = ()>,
    release_held: impl std::future::Future<Output = ()>,
    stop_claude_code: impl std::future::Future<Output = ()>,
    stop_antigravity: impl std::future::Future<Output = ()>,
) {
    match row {
        // The daemon keeps this module's containment for the next instance, so the module
        // neither seals the held hosts' runs nor stops those hosts: it lets each go to its
        // holder, which keeps it running for the next instance. Claude Code and Antigravity
        // never survive a restart: their sessions' active runs are sealed, and only then are
        // their programs stopped, together, so that neither waits for the other.
        crate::drain::Row::KeepHosts => {
            if let Some(runner) = runner {
                if let Err(error) = runner.shutdown_ending_hosts().await {
                    tracing::warn!(%error, "runner shutdown did not close every run of the hosts this restart stops");
                }
            }
            tokio::join!(biased; stop_claude_code, stop_antigravity, release_held);
        }
        // The Pi heads are closed to new runs and dispatch first, so a head that sends
        // while the runner seals starts nothing. Then every active run is sealed, and only
        // then is each host stopped.
        crate::drain::Row::StopHosts => {
            close_pi();
            shutdown_with_hosts(runner, async {
                tokio::join!(biased; stop_held, stop_claude_code, stop_antigravity);
            })
            .await;
        }
    }
}

/// Independent holders stop together so an unresponsive Pi cannot consume the server's
/// opportunity to stop. The caller seals the runs before polling either future.
pub(crate) async fn stop_held_together(
    pi: impl std::future::Future<Output = ()>,
    server: impl std::future::Future<Output = ()>,
) {
    tokio::join!(pi, server);
}

// Reserve the routing drain's five seconds plus five seconds for sealing runs. The held
// hosts stop concurrently, so each responding holder's own steps must fit, not their sum.
// Pi's longer notice wait and the server's separate absence wait are observation bounds:
// an unresponsive holder is ultimately capped by the deadline around the whole stop.
const HOST_STOP_RESERVE: std::time::Duration =
    crate::routing::DRAIN_BUDGET.saturating_add(std::time::Duration::from_secs(5));
const _: () = {
    let pi = thalamus_holder::rpc::STDIN_GRACE
        .saturating_add(thalamus_host_supervisor::KEEPER_GRACE)
        .saturating_add(thalamus_host_supervisor::REAP_MARGIN)
        .saturating_add(thalamus_host_supervisor::NOTICE_MARGIN);
    assert!(
        pi.saturating_add(HOST_STOP_RESERVE).as_millis() <= crate::drain::STOP_BOUND.as_millis()
    );
    assert!(
        crate::opencode2::STOP_WITHIN
            .saturating_add(HOST_STOP_RESERVE)
            .as_millis()
            <= crate::drain::STOP_BOUND.as_millis()
    );
};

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
/// What a request for an operation that this module doesn't serve is told.
fn unknown_method(request: &Frame) -> &'static str {
    if request.body.len() <= MAX_REQUEST_BYTES {
        "unknown management method"
    } else {
        "request exceeds 64 KiB"
    }
}

fn error(request: &Frame, code: &str, message: &str) -> Result<Frame, Error> {
    reply(
        request,
        FrameType::Error,
        serde_json::json!({"code":code,"message":message}),
    )
}

/// The refusal of a runner request while the start can't go on, for the reason `why` that
/// [`served`] gave. With a damaged database it isn't `transient`: only a person can bring it
/// back, and a caller that tries again would do so for ever.
fn not_served(request: &Frame, why: &str) -> Result<Frame, Error> {
    if why != start_hold::STORE_DAMAGED {
        return error(request, "transient", why);
    }
    let body = serde_json::json!({"code": "host_unavailable", "message": why,
        "detail": {"host_error": "store_damaged"}});
    reply(request, FrameType::Error, body)
}

pub(crate) async fn send(tx: &mpsc::Sender<Frame>, frame: Frame) -> Result<(), Error> {
    tokio::time::timeout(WRITE_TIMEOUT, tx.send(frame))
        .await
        .map_err(|_| "control egress congested")?
        .map_err(|_| "control writer closed")?;
    Ok(())
}

// Match ModuleHandle::drain_ready on the registration stream this module owns.
async fn send_drain_ready(tx: &mpsc::Sender<Frame>, version: u8) -> Result<(), Error> {
    let body = serde_json::to_vec(&subc_protocol::session::ModuleDrainReady::Ready {})?;
    send(
        tx,
        Frame::build_with_version(
            version,
            FrameType::Request,
            flags(),
            0,
            0,
            DRAIN_READY_CORR,
            body,
        )?,
    )
    .await
}

/// Until when Claude Code and Antigravity may finish their steps before a restart. What is left
/// of the daemon's time is for the hand-back of the tool calls that still run then.
fn steps_end(notice: &crate::drain::Notice) -> tokio::time::Instant {
    const HAND_BACK: Duration = Duration::from_secs(9);
    let left = notice
        .deadline
        .duration_since(std::time::SystemTime::now())
        .unwrap_or_default();
    tokio::time::Instant::now() + left.saturating_sub(HAND_BACK)
}

/// The first part of a restart, while the daemon still serves this module: let the running
/// steps finish, tell the daemon what it waits for, and then that the restart can go on.
async fn finish_steps_before_restart(
    runner: Option<Arc<crate::runner::Runner>>,
    tx: mpsc::Sender<Frame>,
    version: u8,
    limit: tokio::time::Instant,
    reports: bool,
) {
    let mut handed_back = None;
    if let Some(runner) = runner {
        runner.begin_restart_pause();
        let (steps, mut changed) = tokio::sync::watch::channel(Vec::new());
        let telling = async {
            while changed.changed().await.is_ok() {
                let open = changed.borrow_and_update().clone();
                if reports && !open.is_empty() {
                    if let Err(error) = send_drain_waiting(&tx, version, &open).await {
                        tracing::warn!(target: "lifecycle", %error, "could not say what the restart waits for");
                    }
                    // The daemon takes one report a second.
                    tokio::time::sleep(Duration::from_millis(1_100)).await;
                }
            }
            std::future::pending::<()>().await
        };
        let open = tokio::select! {
            open = runner.finish_open_steps(limit, |open| {
                tracing::info!(target: "lifecycle", steps = open.len(), "the restart waits for running steps");
                steps.send_replace(open.to_vec());
            }) => open,
            () = telling => return,
        };
        handed_back = Some(runner.hand_back_open_calls(&open).await);
    }
    if let Err(error) = send_drain_ready(&tx, version).await {
        tracing::warn!(target: "lifecycle", %error, "could not say that the restart can go on");
    }
    // The control loop ends this job with itself: until then no handed back chat calls again.
    let _handed_back = handed_back;
    std::future::pending::<()>().await
}

async fn send_drain_waiting(
    tx: &mpsc::Sender<Frame>,
    version: u8,
    open: &[crate::runner::restart_pause::OpenStep],
) -> Result<(), Error> {
    use subc_protocol::session::{DrainWaitingWork, ModuleDrainWaiting, DRAIN_WAITING_MAX_ROWS};
    let rows = open.iter().take(DRAIN_WAITING_MAX_ROWS).map(|step| {
        DrainWaitingWork::new(if step.chat { "chat" } else { "worker" }, step.since_ms)
            .with_phase(if step.tool { "tool" } else { "answer" })
    });
    let more = open.len().saturating_sub(DRAIN_WAITING_MAX_ROWS) as u64;
    let body = serde_json::to_vec(&ModuleDrainWaiting::new(
        rows.collect(),
        (more > 0).then_some(more),
    ))?;
    let frame = Frame::build_with_version(
        version,
        FrameType::Request,
        flags(),
        0,
        0,
        DRAIN_WAITING_CORR,
        body,
    )?;
    send(tx, frame).await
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

mod reader;

/// The daemon peer's identity stamps on a bound route, kept per (channel, epoch).
type RouteBinding = (
    Option<subc_protocol::Principal>,
    subc_protocol::RouteTarget,
    Option<subc_protocol::scope::ScopeStamp>,
    Option<subc_protocol::BindIdentity>,
);

/// Admit the operator to an operation of the management surface that only `ck` calls: on a
/// route that names no session.
fn admit_operator_management(
    operation: &str,
    binding: Option<&RouteBinding>,
) -> Result<(), (&'static str, String)> {
    if binding
        .is_some_and(|(.., identity)| identity.as_ref().is_some_and(|id| !id.session.is_empty()))
    {
        return Err((
            "caller_forbidden",
            format!("{operation} is the operator's: call it on a route that names no session"),
        ));
    }
    admit_person(operation, binding)
}

/// Admit any program of the person, such as `ck` or the desktop app. An app names itself in its
/// route's identity (`session` holds a name of the app's own), so that name isn't a chat's and
/// refuses nobody. A chat's own route has a scope, and the daemon stamps it.
fn admit_person(
    operation: &str,
    binding: Option<&RouteBinding>,
) -> Result<(), (&'static str, String)> {
    let Some((principal, subc_protocol::RouteTarget::ManagementSurface { .. }, stamp, _)) = binding
    else {
        return Err((
            "caller_forbidden",
            format!("{operation} is served on the management surface"),
        ));
    };
    crate::agent_streams::admit_operator(operation, principal.as_ref(), stamp.is_some())
}

/// Serve the control channel, `events_get`, `diagnostics.findings`, and the `llm-runner/v1`
/// surface wired to `runner`.
pub async fn serve_with_runner<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    health: Arc<Health>,
    events: Option<Arc<crate::session_events::Publisher>>,
    runner: Option<Arc<crate::runner::Runner>>,
) -> Result<(), Error> {
    let drain = crate::drain::Drain::default();
    serve_with_drain(reader, tx, health, events, runner, &drain).await
}

/// [`serve_with_runner`], recording each drain notice the daemon sends in `drain`, for
/// the stop that follows once the connection ends.
pub(crate) async fn serve_with_drain<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    health: Arc<Health>,
    events: Option<Arc<crate::session_events::Publisher>>,
    runner: Option<Arc<crate::runner::Runner>>,
    drain: &crate::drain::Drain,
) -> Result<(), Error> {
    let mut recovery_jobs = tokio::task::JoinSet::<()>::new();
    if let Some(runner) = &runner {
        drain.set_runner(runner);
        health.runner(runner);
        recovery_jobs.spawn(runner.background_recovery());
    }
    let serving = match runner {
        Some(runner) => Serving::Ready {
            runner,
            events,
            restorer: None,
            #[cfg(feature = "test-support")]
            opencode2: None,
        },
        None => Serving::Unavailable,
    };
    let (_serving, watched) = tokio::sync::watch::channel(serving);
    serve_from(reader, tx, health, watched, drain, None, None).await
}

/// What the control loop serves the `llm-runner/v1` surface and `events_get` from. A start
/// serves its control channel from the daemon's handshake on, so health checks, pings and
/// drain notices are answered while it runs its compatibility preflight
/// ([`crate::preflight`]) and opens the store; the runner comes once it has.
#[derive(Clone)]
pub(crate) enum Serving {
    /// The start is still running: a request for the runner waits until it is done, as it
    /// waited in the connection before the control loop served anything.
    Starting,
    /// The start can't go on yet, and this sentence says why ([`start_hold`]): answered
    /// transient at once, since the instance serves nothing until a later attempt works.
    Refused(String),
    Ready {
        runner: Arc<crate::runner::Runner>,
        events: Option<Arc<crate::session_events::Publisher>>,
        restorer: Option<Arc<crate::agent_streams::Restorer>>,
        #[cfg(feature = "test-support")]
        opencode2: Option<Arc<crate::opencode2::Opencode2Host>>,
    },
    /// No runner: the instance is stopping, or its start ended before it had one.
    Unavailable,
}

/// The runner a request is served by, and the session-event publisher.
type Served = (
    Arc<crate::runner::Runner>,
    Option<Arc<crate::session_events::Publisher>>,
    Option<Arc<crate::agent_streams::Restorer>>,
);

/// What a request for the runner gets now: `Ok` with the runner and the event publisher,
/// `Err` with a transient refusal's text, or `None` while the start is still running.
fn served(serving: &Serving) -> Option<Result<Served, String>> {
    match serving {
        Serving::Starting => None,
        Serving::Refused(why) => Some(Err(why.clone())),
        Serving::Ready {
            runner,
            events,
            restorer,
            ..
        } => Some(Ok((runner.clone(), events.clone(), restorer.clone()))),
        Serving::Unavailable => Some(Err("the llm-runner surface is not available".into())),
    }
}

/// [`served`], waiting while the start is still running.
async fn served_once_started(
    mut serving: tokio::sync::watch::Receiver<Serving>,
) -> Result<Served, String> {
    match serving
        .wait_for(|serving| !matches!(serving, Serving::Starting))
        .await
    {
        Ok(now) => served(&now).unwrap_or_else(|| Err("the module is stopping".into())),
        Err(_) => Err("the module is stopping".into()),
    }
}

/// The control loop: [`serve_with_drain`] with the runner read from `serving` as each
/// request arrives.
pub(crate) async fn serve_from<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    health: Arc<Health>,
    serving: tokio::sync::watch::Receiver<Serving>,
    drain: &crate::drain::Drain,
    claims: Option<Arc<registration::Claims>>,
    config_replies: Option<&config_gate::Replies>,
) -> Result<(), Error> {
    serve_control(
        reader,
        tx,
        health,
        serving,
        crate::personal::Access::default(),
        None,
        drain,
        claims,
        config_replies,
        None,
        #[cfg(not(windows))]
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn serve_control<R: AsyncRead + Unpin>(
    reader: &mut R,
    tx: &mpsc::Sender<Frame>,
    health: Arc<Health>,
    serving: tokio::sync::watch::Receiver<Serving>,
    personal: crate::personal::Access,
    scope_connection: Option<Arc<crate::personal::scopes::Connection>>,
    drain: &crate::drain::Drain,
    claims: Option<Arc<registration::Claims>>,
    config_replies: Option<&config_gate::Replies>,
    management: Option<Arc<harness_ops::StatusReader>>,
    #[cfg(not(windows))] upgrade: Option<&upgrade::Notice>,
) -> Result<(), Error> {
    let _close_claims = registration::CloseClaims(claims.clone());
    let mut shutdown_jobs = tokio::task::JoinSet::new();
    let mut before_restart: Option<tokio::task::AbortHandle> = None;
    let mut restart_waited = false;
    let mut ready_requested = false;
    let mut subscriptions =
        std::collections::HashMap::<(u16, u32, u64), tokio::task::AbortHandle>::new();
    let mut runner_jobs = tokio::task::JoinSet::new();
    let mut personal_jobs = tokio::task::JoinSet::new();
    let mut app_jobs = tokio::task::JoinSet::new();
    let mut apps = personal_app::Routes::default();
    let notices = Arc::new(personal_app::Notices::default());
    if let Some(connection) = scope_connection
        .as_ref()
        .filter(|connection| connection.supported)
    {
        let (personal, serving, connection) =
            (personal.clone(), serving.clone(), connection.clone());
        app_jobs.spawn(async move {
            if let (Ok(apps), Ok(_)) = (personal.apps().await, served_once_started(serving).await) {
                apps.connected(connection).await;
            }
        });
    }
    let mut personal_subscriptions = std::collections::HashMap::new();
    let confirmations = Arc::new(operator_confirm::Confirmations::default());
    let mut routes = std::collections::BTreeMap::<(u16, u32), RouteBinding>::new();
    // The routes of paired devices; an entry counts only while `routes` still has its route.
    let mut devices = std::collections::BTreeMap::<(u16, u32), paired_device::Device>::new();
    let mut readers = std::collections::BTreeMap::<(u16, u32), reader::Reader>::new();
    let mut event_jobs = tokio::task::JoinSet::new();
    // Reads of stored events and of current problems. They wait for a start that still runs,
    // so they have places of their own: however many wait, other operations go on.
    let mut read_jobs = tokio::task::JoinSet::new();
    // The daemon's own questions, apart from all other work and from each other: a busy
    // module still says how it is.
    let mut health_jobs = tokio::task::JoinSet::new();
    let mut review_jobs = tokio::task::JoinSet::new();
    let result = async {
        loop {
            let frame = match read_frame(reader).await? {
                Some(frame) => frame,
                None => return Ok(()),
            };
            // Resolve replies to module requests here; their waiters must not block
            // the reader that also serves the daemon and the caller's route.
            if claims.as_ref().is_some_and(|claims| claims.receive(&frame))
                || scope_connection.as_ref().is_some_and(|connection| connection.receive(&frame))
                || config_replies.is_some_and(|replies| replies.receive(&frame))
                || confirmations.receive(&frame)
                || notices.receive(&frame)
            {
                continue;
            }
            match frame.header.ty {
                FrameType::Goodbye if frame.header.channel == 0 => return Ok(()),
                FrameType::Goodbye => {
                    let key = (frame.header.channel, frame.header.epoch);
                    routes.remove(&key);
                    readers.remove(&key);
                    personal_app::close_route(&personal, &mut apps, &notices, &mut app_jobs, key);
                    end_subscriptions(&mut subscriptions, key);
                    end_subscriptions(&mut personal_subscriptions, key);
                    confirmations.close_route(key);
                }
                FrameType::Push if frame.header.channel == 0 => {
                    #[cfg(not(windows))]
                    if let Some(upgrade) = upgrade {
                        if let Ok(subc_protocol::session::ModuleControlCommand::Upgrading { reconnect_by_ms }) =
                            serde_json::from_slice(&frame.body)
                        {
                            upgrade.record(reconnect_by_ms);
                            continue;
                        }
                    }
                    // The daemon is about to stop this module; what the stop does to the
                    // hosts and runs is decided from this notice once the connection ends.
                    if let Some(notice) = crate::drain::decode(&frame.body) {
                        let runner = drain.runner();
                        if notice.accepting_restart() {
                            let limit = steps_end(&notice);
                            drain.on_draining(notice);
                            restart_waited = true;
                            if before_restart.is_none() {
                                before_restart = Some(shutdown_jobs.spawn(finish_steps_before_restart(
                                    runner, tx.clone(), frame.header.ver, limit, drain.takes_reports(),
                                )));
                            }
                            continue;
                        }
                        // The restart goes on before every step has finished: somebody pressed
                        // "Restart now". A running command still gets the notice's few seconds to
                        // go on in the background.
                        if let (Some(waiting), Some(runner)) = (before_restart.take(), runner) {
                            if notice.reason != subc_client_rs::RouteCloseReason::DaemonShutdown {
                                shutdown_jobs.spawn(async move {
                                    let open = runner.open_steps().unwrap_or_default();
                                    let _handed_back = runner.hand_back_open_calls(&open).await;
                                    std::future::pending::<()>().await
                                });
                            }
                            waiting.abort();
                        }
                        let ready = notice.accepting_shutdown() && !ready_requested;
                        let budget = notice.deadline.duration_since(std::time::SystemTime::now())
                            .unwrap_or_default().min(crate::drain::STOP_BOUND);
                        let readiness_budget = if ready {
                            budget.saturating_sub(crate::runner::shutdown_tools::SHUTDOWN_TEARDOWN_RESERVE)
                        } else {
                            budget
                        };
                        let now = tokio::time::Instant::now();
                        let publish_by = now + readiness_budget;
                        let settle_by = now + if ready {
                            readiness_budget.saturating_sub(crate::runner::shutdown_tools::UNKNOWN_JOURNAL_WINDOW)
                        } else {
                            readiness_budget
                        };
                        let settle = drain.on_draining(notice);
                        if let Serving::Ready { runner, .. } = &*serving.borrow() {
                            runner.close_steer_replays();
                        }
                        if settle.is_some() || ready {
                            ready_requested |= ready;
                            let (tx, ver) = (tx.clone(), frame.header.ver);
                            shutdown_jobs.spawn(async move {
                                if let Some(settle) = settle {
                                    settle.until(settle_by).await;
                                    if ready {
                                        settle.publish_unknown_until(publish_by).await;
                                    }
                                }
                                if ready {
                                    if let Err(error) = send_drain_ready(&tx, ver).await {
                                        tracing::warn!(target: "lifecycle", %error, "could not send shutdown readiness");
                                    }
                                }
                            });
                        }
                        continue;
                    }
                    if let Ok(body) = serde_json::from_slice::<serde_json::Value>(&frame.body) {
                        if body["op"] == subc_protocol::config::CONFIG_CHANGED_OP {
                            match serde_json::from_value::<subc_protocol::config::ConfigChanged>(body) {
                                // A project has no settings of this module.
                                Ok(hint) if hint.project_id.is_some() => {}
                                Ok(_) => {
                                    if let Some(replies) = config_replies {
                                        replies.hint();
                                    }
                                }
                                Err(_) => tracing::warn!(target: "settings", "ignoring malformed config.changed"),
                            }
                            continue;
                        }
                        if body["op"] == "route.closed" {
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
                                 routes.remove(&key);
                                 readers.remove(&key);
                                 personal_app::close_route(&personal, &mut apps, &notices, &mut app_jobs, key);
                                 end_subscriptions(&mut subscriptions, key);
                                 end_subscriptions(&mut personal_subscriptions, key);
                                 confirmations.close_route(key);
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
                    let jobs = match blocking_control(&frame) {
                        Some(BlockingControl::Health) => Some(&mut health_jobs),
                        Some(BlockingControl::Review) => Some(&mut review_jobs),
                        None => None,
                    };
                    if let Some(jobs) = jobs {
                        while jobs.try_join_next().is_some() {}
                        if jobs.len() >= CONTROL_CAPACITY {
                            send(tx, error(&frame, "busy", "the same request is being answered already")?).await?;
                            continue;
                        }
                        let (egress, health) = (tx.clone(), health.clone());
                        jobs.spawn(async move {
                            let answer = control(&frame, &health).await
                                .or_else(|e| error(&frame, "invalid_request", &e.to_string()));
                            if let Ok(answer) = answer {
                                let _ = send(&egress, answer).await;
                            }
                        });
                        continue;
                    }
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
                                            let stale: Vec<_> = apps.keys().copied().filter(|(old_channel, _)| *old_channel == channel).collect();
                                            for key in stale {
                                                personal_app::close_route(&personal, &mut apps, &notices, &mut app_jobs, key);
                                            }
                                            routes.retain(|&(bound_channel, bound_epoch), _| {
                                                if bound_channel == channel && bound_epoch != epoch {
                                                    confirmations.close_route((bound_channel, bound_epoch));
                                                }
                                                bound_channel != channel
                                            });
                                            readers.retain(|(bound_channel, _), _| {
                                                *bound_channel != channel
                                            });
                                            devices.retain(|(bound_channel, _), _| *bound_channel != channel);
                                            if let Some(device) = paired_device::Device::of(&body) {
                                                devices.insert((channel, epoch), device);
                                            }
                                            let (reader, stamp) = reader::Reader::from_bind(&body, &target);
                                            if reader.app {
                                                let notice = Arc::new(personal_app::Reverse::new(tx.clone(), notices.clone(), channel, epoch));
                                                let harness = body["identity"]["harness"].as_str().expect("an app bind names its harness");
                                                let process = body["identity"]["session"].as_str().expect("an app bind names its session");
                                                apps.insert((channel, epoch), Arc::new(crate::personal::AppRoute::new(harness.into(), process.into(), notice)));
                                            }
                                            readers.insert((channel, epoch), reader);
                                            routes.insert(
                                                (channel, epoch),
                                                (
                                                    principal,
                                                    target,
                                                    stamp,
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
                FrameType::Response | FrameType::Error
                    if restart_waited && frame.header.channel == 0 && frame.header.epoch == 0
                        && frame.header.corr == DRAIN_WAITING_CORR =>
                {
                    if frame.header.ty == FrameType::Error {
                        tracing::warn!(target: "lifecycle", "the daemon took no report of what the restart waits for");
                    }
                }
                FrameType::Response | FrameType::Error
                    if (ready_requested || restart_waited) && frame.header.channel == 0
                        && frame.header.epoch == 0 && frame.header.corr == DRAIN_READY_CORR =>
                {
                    if frame.header.ty == FrameType::Response &&
                        serde_json::from_slice::<subc_protocol::session::ModuleDrainReady>(&frame.body).is_ok()
                    {
                        tracing::info!(target: "lifecycle", "daemon acknowledged readiness");
                    } else {
                        tracing::warn!(target: "lifecycle", "daemon did not acknowledge readiness");
                    }
                }
                FrameType::Request => {
                    let key = (frame.header.channel, frame.header.epoch);
                    let binding = routes.get(&key).cloned();
                    if let Some(operation) = personal_app::intercept(&frame, readers.get(&key), binding.as_ref()) {
                        personal_app::enqueue(frame, operation, apps.get(&key).cloned(), &personal, scope_connection.as_ref(), &serving, tx, &mut app_jobs).await?;
                        continue;
                    }
                    if let Some(reader) = readers.get(&key).filter(|reader| reader.personal) {
                        personal_routes::enqueue(frame, binding, reader, &personal, &serving, tx, &mut personal_jobs, &mut personal_subscriptions).await?;
                        continue;
                    }
                    if agent_data::is_route(binding.as_ref()) {
                        let principal = binding.as_ref().and_then(|(principal, ..)| principal.as_ref());
                        let request = match crate::agent_data::admit(principal)
                            .and_then(|()| crate::agent_data::decode(&frame.body)) {
                            Ok(request) => request,
                            Err(refusal) => {
                                send(tx, agent_data::refusal(&frame, refusal)?).await?;
                                continue;
                            }
                        };
                        while runner_jobs.try_join_next().is_some() {}
                        if runner_jobs.len().saturating_sub(subscriptions.len()) >= QUEUE_CAPACITY {
                            send(tx, agent_data::refusal(&frame, crate::agent_data::unavailable("bounded runner queue full"))?).await?;
                            continue;
                        }
                        let (serving, egress) = (serving.clone(), tx.clone());
                        runner_jobs.spawn(async move {
                            if let Ok(response) = agent_data::answer(serving, &frame, request).await {
                                let _ = send(&egress, response).await;
                            }
                        });
                        continue;
                    }
                    #[cfg(feature = "test-support")]
                    if frame.body.len() <= MAX_REQUEST_BYTES && test_grants::is_request(&frame.body)
                    {
                        while event_jobs.try_join_next().is_some() {}
                        if event_jobs.len() >= QUEUE_CAPACITY {
                            send(tx, error(&frame, "busy", "bounded query queue full")?).await?;
                            continue;
                        }
                        let (serving, egress, bound) =
                            (serving.clone(), tx.clone(), binding.is_some());
                        event_jobs.spawn(async move {
                            if let Ok(response) = test_grants::answer(serving, &frame, bound).await
                            {
                                let _ = send(&egress, response).await;
                            }
                        });
                        continue;
                    }
                    // Each of the module's own operations below reads the body to find its name.
                    // A session's call is none of them.
                    let own = !session_call(&frame.body);
                    if let Some(event_name) = own.then(|| event_operation(&frame)).flatten() {
                        let principal = binding
                            .as_ref()
                            .and_then(|(principal, _, _, _)| principal.as_ref());
                        while read_jobs.try_join_next().is_some() {}
                        if read_jobs.len() >= QUEUE_CAPACITY {
                            log_event_get_refusal(&frame, principal, event_name, "busy");
                            send(tx, error(&frame, "busy", "bounded query queue full")?).await?;
                            continue;
                        }
                        let events = serving.clone();
                        let bound = binding.is_some();
                        let stamp = binding.as_ref().and_then(|(_, _, stamp, _)| stamp.clone());
                        let principal = principal.cloned();
                        let egress = tx.clone();
                        read_jobs.spawn(async move {
                            let events = served_once_started(events)
                                .await
                                .ok()
                                .and_then(|(_, events, _)| events);
                            let response = tokio::task::spawn_blocking(move || {
                                event_request(
                                    &frame,
                                    events.as_deref(),
                                    crate::session_events::Viewer {
                                        principal: principal.as_ref(),
                                        stamp: stamp.as_ref(),
                                    },
                                    bound,
                                )
                            })
                            .await;
                            if let Ok(Ok(response)) = response {
                                let _ = send(&egress, response).await;
                            }
                        });
                        continue;
                    }
                    if own
                        && frame.body.len() <= MAX_REQUEST_BYTES
                        && diagnostics_findings::is_request(&frame.body)
                    {
                        let (principal, stamp) = binding
                            .as_ref()
                            .map(|(principal, _, stamp, _)| (principal.as_ref(), stamp.as_ref()))
                            .unwrap_or_default();
                        let window_ms = match diagnostics_findings::admit(principal, stamp)
                            .and_then(|()| diagnostics_findings::window_ms(&frame.body))
                        {
                            Ok(window_ms) => window_ms,
                            Err((code, message)) => {
                                send(tx, error(&frame, code, &message)?).await?;
                                continue;
                            }
                        };
                        while read_jobs.try_join_next().is_some() {}
                        if read_jobs.len() >= QUEUE_CAPACITY {
                            send(tx, error(&frame, "busy", "bounded query queue full")?).await?;
                            continue;
                        }
                        let (serving, health, egress) =
                            (serving.clone(), health.clone(), tx.clone());
                        read_jobs.spawn(async move {
                            let runner = served_once_started(serving).await.map(|(runner, ..)| runner);
                            let response =
                                match diagnostics_findings::answer(runner, health, window_ms).await {
                                    Ok(body) => reply(&frame, FrameType::Response, body),
                                    Err(why) => error(&frame, "unavailable", &why),
                                };
                            if let Ok(response) = response {
                                let _ = send(&egress, response).await;
                            }
                        });
                        continue;
                    }
                    // The operator's restore from agent streams, a management request.
                    if own
                        && frame.body.len() <= MAX_REQUEST_BYTES
                        && crate::agent_streams::is_restore(&frame.body)
                    {
                        let principal = binding
                            .as_ref()
                            .and_then(|(principal, ..)| principal.clone());
                        let scoped = binding
                            .as_ref()
                            .is_some_and(|(_, _, stamp, _)| stamp.is_some());
                        if let Err((code, message)) = crate::agent_streams::admit_operator(
                            crate::agent_streams::RESTORE_OPERATION,
                            principal.as_ref(),
                            scoped,
                        ) {
                            send(tx, error(&frame, code, &message)?).await?;
                            continue;
                        }
                        while event_jobs.try_join_next().is_some() {}
                        if event_jobs.len() >= QUEUE_CAPACITY {
                            send(tx, error(&frame, "busy", "bounded query queue full")?).await?;
                            continue;
                        }
                        let (restorer, egress) = (serving.clone(), tx.clone());
                        let op = crate::agent_streams::RESTORE_OPERATION;
                        let question = match confirmations.ask(tx, &frame, op, operator_confirm::summary(op, &frame.body))? {
                            Ok(question) => question,
                            Err(refusal) => {
                                send(tx, refusal_frame(&frame, &refusal)?).await?;
                                continue;
                            }
                        };
                        event_jobs.spawn(async move {
                            let response = operator_confirm::then(&frame, Some(question), async {
                                let restorer = served_once_started(restorer)
                                    .await
                                    .ok()
                                    .and_then(|(_, _, restorer)| restorer);
                                match crate::agent_streams::serve_restore(
                                    restorer.as_deref(),
                                    principal.as_ref(),
                                    scoped,
                                    &frame.body,
                                ).await {
                                    Ok(result) => reply(&frame, FrameType::Response, serde_json::json!({"result": result})),
                                    Err((code, message)) => error(&frame, code, &message),
                                }
                            }).await;
                            if let Ok(response) = response {
                                let _ = send(&egress, response).await;
                            }
                        });
                        continue;
                    }
                    if own
                        && !frame.header.flags.is_binary()
                        && frame.body.len() <= MAX_REQUEST_BYTES
                        && retention_apply::is_request(&frame.body)
                    {
                        if let Err((code, message)) = admit_operator_management(retention_apply::OPERATION, binding.as_ref()) {
                            send(tx, error(&frame, code, &message)?).await?;
                            continue;
                        }
                        let request = match retention_apply::decode(&frame.body) {
                            Ok(request) => request,
                            Err(refusal) => {
                                send(tx, refusal_frame(&frame, &refusal)?).await?;
                                continue;
                            }
                        };
                        while event_jobs.try_join_next().is_some() {}
                        if event_jobs.len() >= QUEUE_CAPACITY {
                            send(tx, error(&frame, "busy", "bounded query queue full")?).await?;
                            continue;
                        }
                        let (runner, egress) = (serving.clone(), tx.clone());
                        let question = match confirmations.ask(tx, &frame, retention_apply::OPERATION, operator_confirm::retention_summary(&request))? {
                            Ok(question) => question,
                            Err(refusal) => {
                                send(tx, refusal_frame(&frame, &refusal)?).await?;
                                continue;
                            }
                        };
                        event_jobs.spawn(async move {
                            let response = operator_confirm::then(&frame, Some(question), async {
                                match served_once_started(runner).await {
                                    Ok((runner, _, _)) => match runner.apply_retention(request).await {
                                        Ok(result) => reply(&frame, FrameType::Response, serde_json::json!({"result": result})),
                                        Err(refusal) => refusal_frame(&frame, &refusal),
                                    },
                                    Err(why) => error(&frame, "unavailable", &why),
                                }
                            }).await;
                            if let Ok(response) = response {
                                let _ = send(&egress, response).await;
                            }
                        });
                        continue;
                    }
                    if own
                        && !frame.header.flags.is_binary()
                        && frame.body.len() <= MAX_REQUEST_BYTES
                        && pi_repair::is_request(&frame.body)
                    {
                        let op = pi_repair::OPERATION;
                        if let Err((code, message)) = admit_operator_management(op, binding.as_ref()) {
                            send(tx, error(&frame, code, &message)?).await?;
                            continue;
                        }
                        let request = match pi_repair::decode(&frame.body) {
                            Ok(request) => request,
                            Err(refusal) => {
                                send(tx, refusal_frame(&frame, &refusal)?).await?;
                                continue;
                            }
                        };
                        while event_jobs.try_join_next().is_some() {}
                        if event_jobs.len() >= QUEUE_CAPACITY {
                            send(tx, error(&frame, "busy", "bounded query queue full")?).await?;
                            continue;
                        }
                        let question = request.apply.then(|| {
                            confirmations.ask(tx, &frame, op, operator_confirm::summary(op, &frame.body))
                        });
                        let question = match question.transpose()?.transpose() {
                            Ok(question) => question,
                            Err(refusal) => {
                                send(tx, refusal_frame(&frame, &refusal)?).await?;
                                continue;
                            }
                        };
                        let (runner, egress) = (serving.clone(), tx.clone());
                        event_jobs.spawn(async move {
                            let response = operator_confirm::then(&frame, question, async {
                                match served_once_started(runner).await {
                                    Ok((runner, _, _)) => match runner.repair_hidden_pi_replies(request.session_ref, request.ordinals, request.apply).await {
                                        Ok(result) => reply(&frame, FrameType::Response, serde_json::json!({"result": result})),
                                        Err(refusal) => refusal_frame(&frame, &refusal),
                                    },
                                    Err(why) => error(&frame, "unavailable", &why),
                                }
                            }).await;
                            if let Ok(response) = response {
                                let _ = send(&egress, response).await;
                            }
                        });
                        continue;
                    }
                    if let Some(op) = (own && !frame.header.flags.is_binary())
                        .then(|| chat_import::operation(&frame.body))
                        .flatten()
                        .filter(|op| frame.body.len() <= MAX_REQUEST_BYTES || *op == chat_import::Op::InstallView)
                    {
                        let principal = binding.as_ref().and_then(|(principal, target, ..)| {
                            if op == chat_import::Op::ListPage || matches!(target, subc_protocol::RouteTarget::ManagementSurface { .. }) {
                                principal.as_ref()
                            } else {
                                None
                            }
                        });
                        let scoped = binding.as_ref().is_some_and(|(_, _, stamp, _)| stamp.is_some());
                        let bound = binding.as_ref().and_then(|(_, _, _, identity)| identity.as_ref())
                            .is_some_and(|identity| !identity.session.is_empty());
                        if let Err(refusal) = chat_import::admit(op, principal, scoped, bound) {
                            send(tx, refusal_frame(&frame, &refusal)?).await?;
                            continue;
                        }
                        let request = match chat_import::decode(&frame.body) {
                            Ok(request) => request,
                            Err(refusal) => {
                                send(tx, refusal_frame(&frame, &refusal)?).await?;
                                continue;
                            }
                        };
                        while event_jobs.try_join_next().is_some() {}
                        if event_jobs.len() >= QUEUE_CAPACITY {
                            send(tx, error(&frame, "busy", "bounded query queue full")?).await?;
                            continue;
                        }
                        let (runner, egress) = (serving.clone(), tx.clone());
                        event_jobs.spawn(async move {
                            let response = match served_once_started(runner).await {
                                Ok((runner, _, _)) => match chat_import::serve(&runner, request, bound).await {
                                    Ok(result) if op == chat_import::Op::ListPage => bare_reply(&frame, &result.to_string()),
                                    Ok(result) => reply(&frame, FrameType::Response, serde_json::json!({"result": result})),
                                    Err(refusal) => refusal_frame(&frame, &refusal),
                                },
                                Err(why) => error(&frame, "unavailable", &why),
                            };
                            if let Ok(response) = response {
                                let _ = send(&egress, response).await;
                            }
                        });
                        continue;
                    }
                    if let Some(operation) = (own && !frame.header.flags.is_binary())
                        .then(|| crate::runner::harness_move::operation(&frame.body))
                        .flatten()
                        .filter(|op| frame.body.len() <= MAX_REQUEST_BYTES || *op == crate::runner::harness_move::INSTALL_VIEW)
                    {
                        let principal = binding.as_ref().and_then(|(principal, ..)| principal.as_ref());
                        let scoped = binding.as_ref().is_some_and(|(_, _, stamp, _)| stamp.is_some());
                        let move_binding = binding.as_ref().and_then(|(principal, _, stamp, identity)| {
                            Some(crate::runner::Binding {
                                principal: principal.clone(),
                                identity: identity.clone()?,
                                stamp: stamp.clone(),
                                role_versions: None,
                                neutral_roles: false,
                            })
                        });
                        let route = match crate::runner::harness_move::admit(operation, principal, scoped, move_binding.as_ref()) {
                            Ok(route) => route,
                            Err(refusal) => {
                                send(tx, refusal_frame(&frame, &refusal)?).await?;
                                continue;
                            }
                        };
                        let install = operation == crate::runner::harness_move::INSTALL_VIEW;
                        while event_jobs.try_join_next().is_some() {}
                        if event_jobs.len() >= QUEUE_CAPACITY {
                            send(tx, error(&frame, if install { "transient" } else { "busy" }, "bounded query queue full")?).await?;
                            continue;
                        }
                        let (runner, egress) = (serving.clone(), tx.clone());
                        // Magic Context reads `list_page` on the old chat's compaction-runner
                        // route, where an answer is the op's answer object itself
                        // (`cortexkit-role-compaction` W1.1), as `session.entries` is there. The
                        // other move operations are prefrontal's and carry llm-runner's
                        // `{"result": ...}`.
                        let bare = operation == crate::runner::harness_move::LIST_PAGE;
                        let question = matches!(principal, Some(subc_protocol::Principal::Direct)).then(|| {
                            confirmations.ask(tx, &frame, operation, operator_confirm::summary(operation, &frame.body))
                        });
                        let question = match question.transpose()?.transpose() {
                            Ok(question) => question,
                            Err(refusal) => {
                                send(tx, refusal_frame(&frame, &refusal)?).await?;
                                continue;
                            }
                        };
                        event_jobs.spawn(async move {
                            let response = operator_confirm::then(&frame, question, async {
                                match served_once_started(runner).await {
                                    Ok((runner, _, _)) => match crate::runner::harness_move::serve_route(&runner, route, &frame.body).await {
                                        Ok(result) if bare => bare_reply(&frame, &result.to_string()),
                                        Ok(result) => reply(&frame, FrameType::Response, serde_json::json!({"result": result})),
                                        Err(refusal) => refusal_frame(&frame, &refusal),
                                    },
                                    Err(why) => error(&frame, if install { "transient" } else { "unavailable" }, &why),
                                }
                            }).await;
                            if let Ok(response) = response {
                                let _ = send(&egress, response).await;
                            }
                        });
                        continue;
                    }
                    // The calls that move a chat with its sealed history.
                    if let Some(operation) = (own && !frame.header.flags.is_binary())
                        .then(|| crate::runner::harness_move::calls::operation(&frame.body))
                        .flatten()
                    {
                        while event_jobs.try_join_next().is_some() {}
                        if event_jobs.len() >= QUEUE_CAPACITY {
                            send(tx, error(&frame, "busy", "bounded query queue full")?).await?;
                            continue;
                        }
                        let principal = binding.as_ref().and_then(|(principal, ..)| principal.clone());
                        let move_binding = binding.as_ref().and_then(|(principal, _, stamp, identity)| {
                            Some(crate::runner::Binding {
                                principal: principal.clone(),
                                identity: identity.clone()?,
                                stamp: stamp.clone(),
                                role_versions: None,
                                neutral_roles: false,
                            })
                        });
                        let (runner, egress) = (serving.clone(), tx.clone());
                        event_jobs.spawn(async move {
                            let response = match served_once_started(runner).await {
                                Ok((runner, _, _)) => match crate::runner::harness_move::calls::serve(
                                    &runner,
                                    operation,
                                    principal.as_ref(),
                                    move_binding.as_ref(),
                                    &frame.body,
                                )
                                .await
                                {
                                    Ok(result) => reply(&frame, FrameType::Response, serde_json::json!({"result": result})),
                                    Err(refusal) => refusal_frame(&frame, &refusal),
                                },
                                Err(why) => error(&frame, "unavailable", &why),
                            };
                            if let Ok(response) = response {
                                let _ = send(&egress, response).await;
                            }
                        });
                        continue;
                    }
                    if own
                        && frame.body.len() <= MAX_REQUEST_BYTES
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
                        let op = crate::scenario_copy::OPERATION;
                        if let Err((code, message)) = crate::agent_streams::admit_operator(op, principal.as_ref(), scoped) {
                            send(tx, error(&frame, code, &message)?).await?;
                            continue;
                        }
                        let (runner, egress) = (serving.clone(), tx.clone());
                        let question = match confirmations.ask(tx, &frame, op, operator_confirm::summary(op, &frame.body))? {
                            Ok(question) => question,
                            Err(refusal) => {
                                send(tx, refusal_frame(&frame, &refusal)?).await?;
                                continue;
                            }
                        };
                        event_jobs.spawn(async move {
                            let response = operator_confirm::then(&frame, Some(question), async {
                                let runner = served_once_started(runner)
                                    .await
                                    .ok()
                                    .map(|(runner, _, _)| runner);
                                match crate::scenario_copy::serve(runner.as_deref(), principal.as_ref(), scoped, &frame.body).await {
                                    Ok(result) => reply(&frame, FrameType::Response, serde_json::json!({"result": result})),
                                    Err((code, message)) => error(&frame, code, &message),
                                }
                            }).await;
                            if let Ok(response) = response {
                                let _ = send(&egress, response).await;
                            }
                        });
                        continue;
                    }
                    if let Some(request) = (own
                        && !frame.header.flags.is_binary()
                        && frame.body.len() <= MAX_REQUEST_BYTES)
                        .then(|| harness_ops::WireRequest::parse(&frame.body))
                        .flatten()
                    {
                        let op = request.op.name();
                        let device = binding.is_some()
                            && devices
                                .get(&(frame.header.channel, frame.header.epoch))
                                .is_some_and(|device| device.may_ask(op));
                        if let Err((code, message)) = admit_person(op, binding.as_ref()).or_else(|refused| {
                            device.then_some(()).ok_or(refused)
                        }) {
                            let caller = binding.as_ref().and_then(|(principal, ..)| principal.as_ref());
                            let scoped = binding.as_ref().is_some_and(|(_, _, stamp, _)| stamp.is_some());
                            tracing::warn!(target: "harness_ops", operation = op, ?caller, scoped, "refused a request about the agent programs");
                            send(tx, error(&frame, code, &message)?).await?;
                            continue;
                        }
                        while event_jobs.try_join_next().is_some() {}
                        if event_jobs.len() >= QUEUE_CAPACITY {
                            send(tx, error(&frame, "busy", "bounded query queue full")?).await?;
                            continue;
                        }
                        let management = management.clone();
                        if !request.needs_runner() && management.is_none() {
                            send(tx, error(&frame, "unavailable", "harness management has no module data directory")?).await?;
                            continue;
                        }
                        let question = request.confirmation(management.as_deref()).map(|summary| {
                            summary.map(|summary| confirmations.ask(tx, &frame, op, summary))
                        });
                        let question = match question {
                            Ok(question) => question.transpose()?.transpose(),
                            Err(refusal) => Err(refusal),
                        };
                        let question = match question {
                            Ok(question) => question,
                            Err(refusal) => {
                                send(tx, refusal_frame(&frame, &refusal)?).await?;
                                continue;
                            }
                        };
                        let egress = tx.clone();
                        let serving = serving.clone();
                        let work = async move {
                            let response = operator_confirm::then(&frame, question, async {
                                let runner = if request.needs_runner() {
                                    match served_once_started(serving).await {
                                        Ok((runner, _, _)) => Some(runner),
                                        Err(why) => return error(&frame, "unavailable", &why),
                                    }
                                } else {
                                    None
                                };
                                match request.serve(management.as_deref(), runner.as_deref()).await {
                                    Ok(value) => {
                                        let mut value = value?;
                                        if device {
                                            let home = management.as_deref().and_then(harness_ops::StatusReader::home);
                                            paired_device::without_home(&mut value, home.as_deref());
                                        }
                                        reply(&frame, FrameType::Response, value)
                                    }
                                    Err(refusal) => refusal_frame(&frame, &refusal),
                                }
                            }).await;
                            if let Ok(response) = response {
                                let _ = send(&egress, response).await;
                            }
                        };
                        #[cfg(test)]
                        let work = crate::causes::inherit_for_test(work);
                        event_jobs.spawn(work);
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
                        // The runner as the start has it now: one still starting is waited
                        // for in the request's own job, so this loop keeps reading.
                        let now = served(&serving.borrow());
                        let runner = match now {
                            None => None,
                            Some(Ok((runner, _, _))) => Some(runner),
                            Some(Err(why)) => {
                                send(tx, not_served(&frame, &why)?).await?;
                                continue;
                            }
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
                        if runner
                            .as_ref()
                            .is_some_and(|runner| !runner.serves_route_method(&identity.harness, &identity.session, &method))
                        {
                            let answer = unserved_runner_method(&frame, &method)?;
                            send(tx, answer).await?;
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
                        let harness = identity.harness.clone();
                        let route_session = identity.session.clone();
                        let reader = readers.get(&(frame.header.channel, frame.header.epoch));
                        let runner_binding = crate::runner::Binding {
                            identity,
                            principal: binding
                                .as_ref()
                                .and_then(|(principal, _, _, _)| principal.clone()),
                            stamp: binding.as_ref().and_then(|(_, _, stamp, _)| stamp.clone()),
                            role_versions: reader.and_then(|r| r.role_versions.clone()),
                            neutral_roles: reader.is_some_and(|r| r.neutral_roles),
                        };
                        let egress = tx.clone();
                        let waited = serving.clone();
                        // The method is checked again in the closure and logged after it.
                        let checked = method.clone();
                        // The runner, checked as above once a start still running has it;
                        // `None` once the request has been answered without it.
                        let runner_once_started =
                            move |frame: Frame, egress: mpsc::Sender<Frame>| async move {
                                if let Some(runner) = runner {
                                    return Some((runner, frame));
                                }
                                let answer = match served_once_started(waited).await {
                                    Ok((runner, _, _))
                                        if runner.serves_route_method(&harness, &route_session, &checked) =>
                                    {
                                        return Some((runner, frame));
                                    }
                                    Ok(_) => unserved_runner_method(&frame, &checked),
                                    Err(why) => not_served(&frame, &why),
                                };
                                if let Ok(answer) = answer {
                                    let _ = send(&egress, answer).await;
                                }
                                None
                            };
                        if streaming {
                            let key = (frame.header.channel, frame.header.epoch, frame.header.corr);
                            let handle = runner_jobs.spawn(async move {
                                let Some((runner, frame)) =
                                    runner_once_started(frame, egress.clone()).await
                                else {
                                    return;
                                };
                                subscribe_stream(runner, runner_binding, params, frame, egress)
                                    .await;
                            });
                            subscriptions.insert(key, handle);
                        } else {
                            runner_jobs.spawn(async move {
                                let Some((runner, frame)) =
                                    runner_once_started(frame, egress.clone()).await
                                else {
                                    return;
                                };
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
                    } else {
                        unknown_method(&frame).into()
                    };
                    send(tx, error(&frame, "invalid_request", &message)?).await?;
                }
                FrameType::Cancel => {
                    confirmations.cancel(&frame);
                    let key = (frame.header.channel, frame.header.epoch, frame.header.corr);
                    if let Some(handle) = subscriptions.remove(&key).or_else(|| personal_subscriptions.remove(&key)) {
                        let running = !handle.is_finished();
                        handle.abort();
                        // A cancelled stream keeps its correlation's flow-control slot,
                        // in the daemon and in the caller's client, until a terminal
                        // frame ends it. Without one, every cancelled watch kept a slot
                        // until its route closed, and a route its caller keeps open
                        // filled its watch window and refused every new watch. The end
                        // is a StreamEnd, as the provider SDK sends when a stream handler
                        // returns on its cancellation.
                        if running {
                            send(tx, stream_end(&frame)?).await?;
                        }
                    }
                }
                _ => {}
            }
        }
    }
    .await;
    result
}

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

/// Extract the method and parameters of a request recognized by the runner. Return
/// `None` if the request cannot be decoded or is not recognized. For recognized
/// requests, refuse frames above [`RUNNER_FRAME_LIMIT`] as `invalid_params` rather
/// than passing them to the management parser.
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

fn unserved_runner_method(frame: &Frame, method: &str) -> Result<Frame, Error> {
    if method == crate::runner::SESSION_HOLD {
        return error(frame, "invalid_request", unknown_method(frame));
    }
    refusal_frame(frame, &crate::runner::Refusal::invalid("method"))
}

/// The RESPONSE frame of a `compaction-runner/v1` reply contains the answer object
/// as the runner encoded it, without a `result` envelope.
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

pub(crate) use crate::runner::runner_reply_body;

/// One `session.subscribe` event as a STREAM_DATA frame: the event object itself,
/// never the `result` envelope role replies carry.
fn stream_frame(request: &Frame, event: serde_json::Value) -> Result<Frame, Error> {
    reply(request, FrameType::StreamData, event)
}

/// The bodiless StreamEnd that ends `request`'s stream.
fn stream_end(request: &Frame) -> Result<Frame, Error> {
    Ok(Frame::build_with_version(
        request.header.ver,
        FrameType::StreamEnd,
        flags(),
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        Vec::new(),
    )?)
}

/// Log a refused `session.send` or `harness.host_start`: who sent it, to which session,
/// the refusal's code and the member it names. A refusal writes nothing to the store, so
/// without this line a sender whose messages never arrive, or an owner whose session
/// never starts, can't be told from one whose requests are refused. Only these two are
/// logged: a refused read or status poll can repeat many times a second.
fn log_refused_send(
    method: &str,
    binding: &crate::runner::Binding,
    refusal: &crate::runner::Refusal,
) {
    if method != cortexkit_role_llm_runner::ops::SESSION_SEND
        && method != crate::runner::HOST_START_EXTENSION
    {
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
    // Some refusals of one field have several causes (a scope with no folder, or a
    // folder that isn't there); only the detail names which one.
    let problem = refusal
        .detail
        .as_ref()
        .and_then(|detail| detail["problem"].as_str())
        .unwrap_or("-");
    tracing::info!(target: "runner", method, caller = %caller, harness = %binding.identity.harness,
        session = %binding.identity.session, code = %refusal.code, field, problem,
        "a send or session start was refused");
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
        reason: "cancelled or route closed",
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
/// route closes, or that its caller cancels, is dropped mid-await, skipping every
/// `return`, so the line comes from this guard's drop, and `reason` says "cancelled or
/// route closed" unless a return set another.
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

/// Whether `body` calls an operation of a session, such as `session.send`.
fn session_call(body: &[u8]) -> bool {
    #[derive(serde::Deserialize)]
    struct Method<'a> {
        #[serde(borrow)]
        method: std::borrow::Cow<'a, str>,
    }
    serde_json::from_slice::<Method<'_>>(body).is_ok_and(|body| {
        body.method.starts_with("session.") && crate::runner::serves(&body.method, None)
    })
}

fn event_operation(frame: &Frame) -> Option<&'static str> {
    if frame.body.len() > MAX_REQUEST_BYTES {
        return None;
    }
    let body: serde_json::Value = serde_json::from_slice(&frame.body).ok()?;
    let op = body.get("method")?.as_str()?;
    (op == "events_get").then(|| event_name_for_log(&body["params"]))
}

fn event_name_for_log(args: &serde_json::Value) -> &'static str {
    use crate::session_events::{EVENT_NAMES, ROUTE_FACT, STEP_FINISHED};
    let Some(name) = args["event_name"].as_str() else {
        return "<missing>";
    };
    // The requested name is caller-controlled. Log only known labels, not arbitrary
    // text or the sender suffix of a send_state event.
    EVENT_NAMES
        .into_iter()
        .chain([ROUTE_FACT, STEP_FINISHED])
        .find(|&known| known == name)
        .unwrap_or(if name.starts_with("send_state.") {
            "send_state"
        } else {
            "<unrecognized>"
        })
}

fn log_event_get_refusal(
    frame: &Frame,
    principal: Option<&subc_protocol::Principal>,
    event_name: &'static str,
    reason: &'static str,
) {
    let caller_module_id = match principal {
        Some(subc_protocol::Principal::Reserved { module_id }) => Some(module_id.as_str()),
        _ => None,
    };
    tracing::info!(target: "session_events", reason, caller_module_id,
        route_channel = frame.header.channel, route_epoch = frame.header.epoch,
        event_name, "events_get refused");
}

pub(crate) fn event_request(
    frame: &Frame,
    publisher: Option<&crate::session_events::Publisher>,
    viewer: crate::session_events::Viewer<'_>,
    bound: bool,
) -> Result<Frame, Error> {
    use serde_json::json;
    let body: serde_json::Value = serde_json::from_slice(&frame.body)?;
    let event_name = event_operation(frame).ok_or("invalid event operation")?;
    let args = body.get("params").cloned().unwrap_or(json!({}));
    let result = match serde_json::from_value::<crate::session_events::Get>(args) {
        Ok(request) => match publisher {
            Some(publisher) => publisher.get(&request, viewer),
            None => Err(crate::session_events::not_visible("no_publisher")),
        },
        Err(_) => {
            log_event_get_refusal(frame, viewer.principal, event_name, "invalid_request");
            return error(frame, "invalid_request", "invalid events_get arguments");
        }
    };
    match result {
        Ok(result) => reply(frame, FrameType::Response, json!({"result":result})),
        Err(refusal) => {
            let reason = if refusal.reason == "no_principal" && !bound {
                "no_binding"
            } else {
                refusal.reason
            };
            log_event_get_refusal(frame, viewer.principal, event_name, reason);
            error(frame, refusal.code, &refusal.message)
        }
    }
}

#[cfg(test)]
mod runner_wire_tests {
    use super::*;
    use serde_json::json;

    async fn launch_for_wire_test(
        root: &std::path::Path,
        observe: impl FnOnce(&crate::runner::Runner, &tokio::sync::watch::Sender<Serving>)
            + Send
            + 'static,
    ) -> (
        tokio::task::JoinHandle<Result<(), Error>>,
        TcpStream,
        tokio::task::JoinHandle<()>,
    ) {
        launch_with_daemon_ops(root, observe, &[]).await
    }

    pub(super) async fn launch_with_daemon_ops(
        root: &std::path::Path,
        observe: impl FnOnce(&crate::runner::Runner, &tokio::sync::watch::Sender<Serving>)
            + Send
            + 'static,
        ops: &[&str],
    ) -> (
        tokio::task::JoinHandle<Result<(), Error>>,
        TcpStream,
        tokio::task::JoinHandle<()>,
    ) {
        launch_with_daemon_caps(root, observe, ops, &[]).await
    }

    pub(super) async fn launch_with_daemon_caps(
        root: &std::path::Path,
        observe: impl FnOnce(&crate::runner::Runner, &tokio::sync::watch::Sender<Serving>)
            + Send
            + 'static,
        ops: &[&str],
        capabilities: &[&str],
    ) -> (
        tokio::task::JoinHandle<Result<(), Error>>,
        TcpStream,
        tokio::task::JoinHandle<()>,
    ) {
        launch_with_daemon_sdk(root, observe, ops, capabilities, None).await
    }

    pub(super) async fn launch_with_daemon_sdk(
        root: &std::path::Path,
        observe: impl FnOnce(&crate::runner::Runner, &tokio::sync::watch::Sender<Serving>)
            + Send
            + 'static,
        ops: &[&str],
        capabilities: &[&str],
        extension: Option<crate::module_secrets::test_daemon::Extension>,
    ) -> (
        tokio::task::JoinHandle<Result<(), Error>>,
        TcpStream,
        tokio::task::JoinHandle<()>,
    ) {
        use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
        use subc_transport::connection_file::{ConnectionInfo, Endpoint};
        use tokio::net::TcpListener;

        assert!(std::env::var_os("THALAMUS_HARNESS_CONFIG").is_none());
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let connection_path = root.join("connection.json");
        let key = vec![7; 32];
        let daemon_id = [9; 16];
        // SDK consumers require a supported daemon version before they open routes.
        let version = "0.49.3";
        connection_file::write_atomic(
            &connection_path,
            &ConnectionInfo {
                schema: 1,
                wire_version: Some(2),
                endpoints: vec![Endpoint {
                    host: "127.0.0.1".into(),
                    port: listener.local_addr().unwrap().port(),
                }],
                key: key.clone(),
                daemon_id,
                pid: std::process::id(),
                daemon_ver: version.into(),
            },
        )
        .unwrap();
        // This fixture models an unregistered start over its private TCP connection.
        let task = tokio::spawn(run_inner(
            connection_path,
            root.join("user.jsonc"),
            observe,
            None,
            tokio::time::Instant::now(),
        ));
        let (mut control, _) = listener.accept().await.unwrap();
        subc_transport::authenticate_server(
            &mut control,
            &key,
            &daemon_id,
            version,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let hello = read_frame(&mut control).await.unwrap().unwrap();
        assert_eq!(hello.header.ty, FrameType::Hello);
        let ack = ModuleHelloAckBody {
            resume_token: None,
            negotiated_ver: 2,
            subc_ops: ops.iter().map(|op| (*op).to_owned()).collect(),
            subc_capabilities: capabilities.iter().map(|name| (*name).to_owned()).collect(),
            machine_id: None,
            storage: Some(
                serde_json::to_value(StorageDescriptor {
                    module_id: crate::MODULE_ID.into(),
                    storage_namespace: crate::MODULE_ID.into(),
                    isolation: Isolation::Module,
                    backend: StorageBackend::Sqlite {
                        path: root.join("store.db").display().to_string(),
                    },
                })
                .unwrap(),
            ),
        };
        write_frame(
            &mut control,
            &Frame::build(
                FrameType::HelloAck,
                flags(),
                0,
                0,
                hello.header.corr,
                serde_json::to_vec(&ack).unwrap(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
        let sdk = tokio::spawn(async move {
            let mut clients = tokio::task::JoinSet::new();
            let vault = crate::module_secrets::test_daemon::State::default();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        clients.spawn(crate::module_secrets::test_daemon::serve_with(accepted.unwrap().0,
                            key.clone(), daemon_id, version.into(), vault.clone(), extension.clone()));
                    }
                    _ = clients.join_next(), if !clients.is_empty() => {},
                }
            }
        });
        (task, control, sdk)
    }

    async fn startup_error_records_a_clean_stop(inject: &str, expected: &str) {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("user.jsonc"), "{}").unwrap();
        // Inject only after the runner has opened and applied its startup migrations.
        let store = root.path().join("store.db");
        let inject = inject.to_owned();
        let (module, _control, sdk) = launch_for_wire_test(root.path(), move |_, _| {
            rusqlite::Connection::open(store)
                .unwrap()
                .execute_batch(&inject)
                .unwrap();
        })
        .await;
        let stopped = tokio::time::timeout(Duration::from_secs(10), module).await;
        sdk.abort();
        let error = stopped
            .expect("failed startup kept the module running")
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
        let sidecar: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.path().join("store.high-water")).unwrap())
                .unwrap();
        assert_eq!(sidecar["state"], "closed", "startup skipped the clean stop");
    }

    #[tokio::test]
    async fn a_stream_service_start_error_runs_the_orderly_stop() {
        startup_error_records_a_clean_stop(
            "UPDATE cortexkit_schema_version SET version = version + 1 WHERE namespace = 'thalamus'",
            "store chain thalamus is at version 2; this build knows up to 1",
        ).await;
    }

    #[tokio::test]
    async fn a_restart_sweep_error_runs_the_orderly_stop() {
        startup_error_records_a_clean_stop("DROP TABLE harness_delivery", "harness_delivery").await;
    }

    #[cfg(any(unix, windows))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_reaches_ready_while_the_tombstone_prune_is_blocked() {
        let root = crate::tests::module_data_dir();
        // A Pi endpoint runs HeadTools::resume during startup, without launching a head.
        std::fs::write(root.path().join("config.json"), br#"{"format":2,"pi":{}}"#).unwrap();
        std::fs::write(
            root.path().join("user.jsonc"),
            br#"{"pi":{"enabled":true}}"#,
        )
        .unwrap();
        let (observe, serving) = tokio::sync::oneshot::channel();
        let (entered, pruning) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel::<()>();
        let (module, control, sdk) = launch_for_wire_test(root.path(), move |runner, serving| {
            runner.store.before_tombstone_prune_for_test(move || {
                let _ = entered.send(());
                // Dropping the sender also releases a synchronous prune if the test fails.
                let _ = blocked.recv();
            });
            assert!(observe.send(serving.subscribe()).is_ok());
        })
        .await;
        let mut serving = tokio::time::timeout(Duration::from_secs(10), serving)
            .await
            .expect("the module did not open its runner")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), pruning)
            .await
            .expect("the module did not start its tombstone prune")
            .unwrap();
        let ready = tokio::time::timeout(
            Duration::from_secs(3),
            serving.wait_for(|state| matches!(state, Serving::Ready { .. })),
        )
        .await
        .is_ok_and(|result| result.is_ok());
        drop(release);
        drop(control);
        let stopped = tokio::time::timeout(Duration::from_secs(10), module).await;
        sdk.abort();
        assert!(
            ready,
            "startup did not reach ready while the tombstone prune was blocked"
        );
        stopped.expect("the module did not stop").unwrap().unwrap();
    }

    /// A start removes what a stopped program install left, and lets no time limit erase a
    /// chat before it has seen the computer's date for an hour.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_start_cleans_up_installs_and_distrusts_the_date_at_first() {
        let root = crate::tests::module_data_dir();
        std::fs::write(
            root.path().join("user.jsonc"),
            br#"{"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#,
        )
        .unwrap();
        let harnesses = root.path().join("harnesses");
        let leftover = harnesses
            .join("claude-code")
            .join(format!(".install-{}", uuid::Uuid::new_v4()));
        for folder in [&harnesses, leftover.parent().unwrap(), &leftover] {
            crate::private_fs::create_dir(folder).unwrap();
        }
        let (observe, expiry) = tokio::sync::oneshot::channel();
        let (module, control, sdk) = launch_for_wire_test(root.path(), move |runner, _| {
            let long_past = crate::runner::retention::Deadline::after(1, 1);
            let _ = observe.send(runner.expiry_for("chat", "lineage", Some(long_past)));
        })
        .await;
        let expiry = tokio::time::timeout(Duration::from_secs(10), expiry)
            .await
            .expect("the module did not open its runner")
            .unwrap();
        assert_eq!(expiry, None);
        tokio::time::timeout(Duration::from_secs(10), async {
            while leftover.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the start kept a stopped install's files");
        drop(control);
        tokio::time::timeout(Duration::from_secs(10), module)
            .await
            .expect("the module did not stop")
            .unwrap()
            .unwrap();
        sdk.abort();
    }

    async fn carry_containment_start(enabled: bool, expected_message: &str) {
        // The shared capture observes this thread; keep startup on the test's current-thread runtime.
        let (lines, _capture) = crate::logging::tests::Lines::of(&[
            "a restart keeps this module's hosts",
            "a restart stops this module's hosts",
        ]);
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("user.jsonc"),
            serde_json::to_vec(&json!({"carry_containment": enabled})).unwrap(),
        )
        .unwrap();
        let (mut task, mut control, sdk) = launch_for_wire_test(root.path(), |_, _| {}).await;
        loop {
            let request = Frame::build(
                FrameType::Request,
                flags(),
                0,
                0,
                1,
                serde_json::to_vec(&json!({"op": "health.check"})).unwrap(),
            )
            .unwrap();
            write_frame(&mut control, &request).await.unwrap();
            let response = tokio::select! {
                ended = &mut task => panic!("module startup ended before its runner: {ended:?}"),
                frame = read_frame(&mut control) => frame.unwrap().unwrap(),
            };
            let response: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
            if response["metrics"].get("placement_live_runs").is_some() {
                assert_eq!(response["metrics"]["carry_containment"], json!(enabled));
                assert_eq!(
                    response["metrics"]["components"]["agent_streams"]["ready"],
                    true
                );
                break;
            }
        }
        drop(control);
        task.await.unwrap().unwrap();
        sdk.abort();
        let logged = lines.taken();
        assert_eq!(logged.len(), 1, "{logged:?}");
        assert_eq!(logged[0].target, "lifecycle");
        assert_eq!(logged[0].message, expected_message);
        assert_eq!(
            logged[0].fields,
            crate::logging::tests::fields(&[("carry_containment", &enabled.to_string())])
        );
        println!(
            "{} carry_containment={}",
            logged[0].message, logged[0].fields["carry_containment"]
        );
    }

    #[tokio::test]
    async fn carry_containment_true_is_logged_once_at_start() {
        tokio::time::timeout(
            Duration::from_secs(10),
            carry_containment_start(true, "a restart keeps this module's hosts"),
        )
        .await
        .expect("module startup did not finish");
    }

    #[tokio::test]
    async fn carry_containment_false_is_logged_once_at_start() {
        tokio::time::timeout(
            Duration::from_secs(10),
            carry_containment_start(false, "a restart stops this module's hosts"),
        )
        .await
        .expect("module startup did not finish");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bind_and_ping_answer_while_compatibility_digest_work_is_blocked() {
        let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        struct Release(Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);
        impl Drop for Release {
            fn drop(&mut self) {
                *self.0 .0.lock().unwrap() = true;
                self.0 .1.notify_all();
            }
        }
        // Release even on assertion failure, so a synchronous-hashing regression cannot hang.
        let release = Release(gate.clone());
        let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (mut client, mut server) = tokio::io::duplex(8192);
        let (tx, mut rx) = mpsc::channel(8);
        let (_serving, watched) = tokio::sync::watch::channel(Serving::Starting);
        let finished = completed.clone();
        let task = tokio::spawn(async move {
            let health = Arc::new(Health::default());
            let drain = crate::drain::Drain::default();
            let hashing = blocking_compat(move || {
                entered.send(()).unwrap();
                let (lock, wake) = &*gate;
                let _released = wake
                    .wait_while(lock.lock().unwrap(), |open| !*open)
                    .unwrap();
                finished.store(true, std::sync::atomic::Ordering::SeqCst);
                crate::holder_launch::compat::Compat::this_build()
            });
            // As at startup, both futures are polled by the same task.
            let (served, prepared) = tokio::join!(
                serve_from(&mut server, &tx, health, watched, &drain, None, None),
                hashing,
            );
            served.unwrap();
            prepared.unwrap();
        });
        waiting.await.unwrap();
        let bind = json!({"op":"route.bind","route_channel":7,"epoch":1,
            "principal":{"kind":"unverified"},"identity":{"harness":"desktop","session":""},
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
        let ack = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("route.bind waited for blocked compatibility digest work")
            .unwrap();
        assert_eq!(
            (ack.header.ty, ack.header.channel, ack.header.corr),
            (FrameType::Response, 0, 1)
        );
        assert!(matches!(
            serde_json::from_slice::<subc_protocol::session::ModuleControlResponse>(&ack.body)
                .unwrap(),
            subc_protocol::session::ModuleControlResponse::RouteBindAck {}
        ));
        let ping = Frame::build(FrameType::Ping, flags(), 0, 0, 2, vec![]).unwrap();
        write_frame(&mut client, &ping).await.unwrap();
        let pong = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("ping waited for blocked compatibility digest work")
            .unwrap();
        assert_eq!(
            (pong.header.ty, pong.header.channel, pong.header.corr),
            (FrameType::Pong, 0, 2)
        );
        assert!(!completed.load(std::sync::atomic::Ordering::SeqCst));
        drop(release);
        drop(client);
        task.await.unwrap();
        assert!(completed.load(std::sync::atomic::Ordering::SeqCst));
    }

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
                json!({"app":"example-desktop","pid":42}),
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

    /// A route without a scope may do more than a scoped one, so a scope that can't be read
    /// refuses the bind. A member that a newer service adds to a scope doesn't.
    #[tokio::test]
    async fn a_bind_whose_scope_cannot_be_read_is_refused() {
        let health = Arc::new(Health::default());
        let scope = json!({"owner": {"kind": "reserved", "module_id": "prefrontal-core"},
            "ref": "scope-1", "scope_epoch": 1, "kind": "head", "owner_authorized": false});
        let mut newer = scope.clone();
        newer["added_later"] = json!({"any": "thing"});
        let mut unknown = scope.clone();
        unknown["kind"] = json!("added-later");
        for (scope, bound) in [
            (json!(null), true),
            (scope, true),
            (newer, true),
            (unknown, false),
            (json!("scope-1"), false),
        ] {
            let bind = json!({"op": "route.bind", "route_channel": 7, "epoch": 1, "scope": scope,
                "principal": {"kind": "direct"}, "identity": {"harness": "desktop", "session": ""},
                "target": {"kind": "management_surface", "module_id": crate::MODULE_ID}});
            let body = serde_json::to_vec(&bind).unwrap();
            let frame = Frame::build(FrameType::Request, flags(), 0, 0, 1, body).unwrap();
            assert_eq!(control(&frame, &health).await.is_ok(), bound, "{bind}");
        }
    }

    async fn import_wire_frame(
        client: &mut tokio::io::DuplexStream,
        replies: &mut mpsc::Receiver<Frame>,
        channel: u16,
        body: &serde_json::Value,
    ) -> Frame {
        let frame = Frame::build(
            FrameType::Request,
            flags(),
            channel,
            u32::from(channel != 0),
            1,
            serde_json::to_vec(body).unwrap(),
        )
        .unwrap();
        write_frame(client, &frame).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), replies.recv())
            .await
            .expect("import request did not answer")
            .unwrap()
    }

    async fn import_wire_bind(
        client: &mut tokio::io::DuplexStream,
        replies: &mut mpsc::Receiver<Frame>,
        principal: serde_json::Value,
        session: &str,
    ) {
        let bind = json!({"op":"route.bind","route_channel":7,"epoch":1,
            "principal":principal,"identity":{"harness":"pi","session":session},
            "target":{"kind":"management_surface","module_id":crate::MODULE_ID}});
        assert_eq!(
            import_wire_frame(client, replies, 0, &bind).await.header.ty,
            FrameType::Response
        );
    }

    async fn import_wire_refusal(
        client: &mut tokio::io::DuplexStream,
        replies: &mut mpsc::Receiver<Frame>,
        method: &str,
        params: serde_json::Value,
        expected: &str,
    ) -> serde_json::Value {
        let response = import_wire_frame(
            client,
            replies,
            7,
            &json!({"method":method,"params":params}),
        )
        .await;
        assert_eq!(response.header.ty, FrameType::Error, "{method}");
        let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(body["code"], expected, "{method}: {body}");
        body
    }

    async fn import_wire_list(
        client: &mut tokio::io::DuplexStream,
        replies: &mut mpsc::Receiver<Frame>,
        params: serde_json::Value,
    ) {
        let response = import_wire_frame(
            client,
            replies,
            7,
            &json!({"method":"import.list_sources","params":params}),
        )
        .await;
        assert_eq!(response.header.ty, FrameType::Response);
        let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        assert!(body["result"]["source"]["state"].is_string(), "{body}");
        assert!(body["result"]["sessions"].is_array(), "{body}");
    }

    #[tokio::test]
    async fn import_wire_routes_listing_and_enforces_caller_admission() {
        let f = crate::runner::stand_in::fixture_for(crate::pi_head::HARNESS);
        let (mut client, mut server) = tokio::io::duplex(8192);
        let (tx, mut replies) = mpsc::channel(8);
        let runner = f.runner.clone();
        let task = tokio::spawn(async move {
            serve_with_runner(
                &mut server,
                &tx,
                Arc::new(Health::default()),
                None,
                Some(runner),
            )
            .await
        });
        let prefrontal = json!({"kind":"reserved","module_id":"prefrontal"});
        let mc = json!({"kind":"reserved","module_id":"magic-context"});
        for (principal, can_list, can_install, can_page) in [
            (prefrontal, false, true, false),
            (
                json!({"kind":"reserved","module_id":"prefrontal-core"}),
                false,
                true,
                false,
            ),
            (mc.clone(), true, false, true),
            (json!({"kind":"direct"}), true, false, false),
            (json!({"kind":"unverified"}), false, false, false),
            (
                json!({"kind":"reserved","module_id":"other"}),
                false,
                false,
                false,
            ),
        ] {
            import_wire_bind(&mut client, &mut replies, principal, "").await;
            let params = json!({"harness":"pi","limit":1});
            if can_list {
                import_wire_list(&mut client, &mut replies, params).await;
            } else {
                import_wire_refusal(
                    &mut client,
                    &mut replies,
                    "import.list_sources",
                    params,
                    "caller_forbidden",
                )
                .await;
            }
            for (method, params, allowed) in [
                (
                    "import.prepare",
                    json!({"request_key":"k","import_id":"run","source":{"harness":"pi","session":"id"},"tag_floor":0}),
                    can_install,
                ),
                (
                    "import.discard",
                    json!({"prepare_id":format!("prep_{}", "a".repeat(64))}),
                    can_install,
                ),
                (
                    "import.install",
                    json!({"request_key":"k","import_id":"run","source":{"harness":"pi","session":"id"},"tag_floor":0}),
                    can_install,
                ),
                (
                    "import.install_view",
                    json!({"request_key":"k","session_id_new":"ses_id","view":{},"tag_checkpoint":0}),
                    can_install,
                ),
            ] {
                let expected = if allowed && method == "import.install_view" {
                    "not_installed"
                } else if allowed {
                    "unavailable"
                } else {
                    "caller_forbidden"
                };
                import_wire_refusal(&mut client, &mut replies, method, params, expected).await;
            }
            let expected = if can_page {
                "transient"
            } else {
                "compaction_not_permitted"
            };
            let body = import_wire_refusal(
                &mut client,
                &mut replies,
                "harness_move.list_page",
                json!({"list_id":"imp_list","offset":0,"limit":100}),
                expected,
            )
            .await;
            if !can_page {
                assert_eq!(body["detail"]["reason"], "provider_mismatch");
            }
        }
        import_wire_bind(&mut client, &mut replies, mc.clone(), "").await;
        import_wire_refusal(
            &mut client,
            &mut replies,
            "harness_move.list_page",
            json!({"list_id":"move_list","offset":0,"limit":100}),
            "transient",
        )
        .await;
        import_wire_bind(&mut client, &mut replies, mc, "ses_bound").await;
        import_wire_refusal(
            &mut client,
            &mut replies,
            "harness_move.list_page",
            json!({"list_id":"imp_list","offset":0,"limit":100}),
            "list_gone",
        )
        .await;
        drop(client);
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn import_wire_validates_before_looking_up_used_request_keys() {
        let f = crate::runner::stand_in::fixture_for(crate::pi_head::HARNESS);
        f.store.with_conn_fenced(|tx| tx.execute_batch(
            "INSERT INTO thalamus_import_claim
             (harness, session, request_key, request_digest, session_ref_new, phase)
             VALUES ('pi', 'old', 'claimed', 'other-digest', 'ref', 'claimed');
             INSERT INTO thalamus_import_receipt VALUES ('import.install_view', 'landed', 'other-digest', '{}');
             INSERT INTO thalamus_import_preparation
             (prepare_id, request_key, request_digest, import_id, harness, session, tag_floor, state)
             VALUES ('prep_old', 'prepared', 'other-digest', 'run', 'pi', 'old', 0, 'preparing');",
        )).unwrap();
        let (mut client, mut server) = tokio::io::duplex(8192);
        let (tx, mut replies) = mpsc::channel(8);
        let runner = f.runner.clone();
        let task = tokio::spawn(async move {
            serve_with_runner(
                &mut server,
                &tx,
                Arc::new(Health::default()),
                None,
                Some(runner),
            )
            .await
        });
        import_wire_bind(
            &mut client,
            &mut replies,
            json!({"kind":"reserved","module_id":"prefrontal"}),
            "",
        )
        .await;
        for (op, params, extra) in [
            (
                "import.prepare",
                json!({"request_key":"prepared","import_id":"run","source":{"harness":"pi","session":"new"},"tag_floor":0}),
                "params",
            ),
            (
                "import.install",
                json!({"request_key":"claimed","import_id":"run","source":{"harness":"pi","session":"new"},"tag_floor":0}),
                "source",
            ),
            (
                "import.install_view",
                json!({"request_key":"landed","session_id_new":"ses_id","view":{},"tag_checkpoint":0}),
                "params",
            ),
        ] {
            let mut malformed = params.clone();
            if extra == "source" {
                malformed["source"]["path"] = json!("/not/accepted");
            } else {
                malformed["unexpected"] = json!(true);
            }
            import_wire_refusal(&mut client, &mut replies, op, malformed, "invalid_params").await;
            import_wire_refusal(
                &mut client,
                &mut replies,
                op,
                params,
                "request_key_conflict",
            )
            .await;
        }
        for (op, params) in [
            (
                "import.install",
                json!({"request_key":"landed","import_id":"run","source":{"harness":"pi","session":"new"},"tag_floor":0}),
            ),
            (
                "import.install_view",
                json!({"request_key":"claimed","session_id_new":"ses_id","view":{},"tag_checkpoint":0}),
            ),
        ] {
            let expected = if op == "import.install_view" {
                "not_installed"
            } else {
                "unavailable"
            };
            import_wire_refusal(&mut client, &mut replies, op, params, expected).await;
        }
        import_wire_bind(&mut client, &mut replies, json!({"kind":"direct"}), "").await;
        for params in [
            json!({"harness":"pi","after":"bad!"}),
            json!({"harness":"pi","after":"bnVsbA"}),
            json!({"harness":"pi","limit":0}),
            json!({"harness":"pi","limit":501}),
            json!({"harness":"pi","request_key":"never-stored"}),
        ] {
            import_wire_refusal(
                &mut client,
                &mut replies,
                "import.list_sources",
                params,
                "invalid_params",
            )
            .await;
        }
        import_wire_list(
            &mut client,
            &mut replies,
            json!({"harness":"pi","limit":500,"after":"WzEsImlkIl0"}),
        )
        .await;
        let counts = f.store.with_read(|conn| conn.query_row(
            "SELECT (SELECT COUNT(*) FROM thalamus_import_claim), (SELECT COUNT(*) FROM thalamus_import_receipt)",
            [], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )).unwrap();
        assert_eq!(counts, (1, 1));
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
        let hosts: [(&str, &[&str]); 4] = [
            ("opencode2", crate::runner::OPS_OPENCODE2),
            (crate::pi_head::HARNESS, crate::runner::OPS_PI),
            ("claude-code", crate::runner::OPS_CLAUDE_CODE),
            ("antigravity", crate::runner::OPS_ANTIGRAVITY),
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

    /// A call that the frame loop takes for a session's passes over the module's own operations.
    #[test]
    fn no_operation_of_the_modules_own_is_taken_for_a_sessions() {
        let called = |method: &str| {
            session_call(&serde_json::to_vec(&json!({"method": method, "params": {}})).unwrap())
        };
        assert!(called("session.send") && called("session.entries"));
        for own in [
            "events_get",
            diagnostics_findings::OPERATION,
            crate::agent_streams::RESTORE_OPERATION,
            retention_apply::OPERATION,
            pi_repair::OPERATION,
            chat_import::LIST_SOURCES,
            crate::runner::harness_move::LIST_PAGE,
            // The first view after a change of harness (`harness_move::calls`).
            "session.install_view",
            crate::scenario_copy::OPERATION,
            "harness.status",
        ] {
            assert!(!called(own), "{own}");
        }
        assert!(!session_call(
            br#"{"method":"session.send","method":"events_get"}"#
        ));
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
    /// vault comes from the shared startup resolver, since this build compiles no
    /// other vault: `claude_code::gateway::stand_in` exists only with the feature.
    #[cfg(not(feature = "test-support"))]
    #[test]
    fn a_build_without_test_support_never_redirects_the_claude_code_gateway() {
        std::env::set_var("THALAMUS_TEST_CLAUDE_CODE_UPSTREAM", "127.0.0.1:9");
        let ends = claude_code_gateway_ends(Arc::new(
            cortexkit_claustrum_client::UnavailableCredentialResolver,
        ));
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
        let resolver: Arc<dyn cortexkit_claustrum_client::CredentialResolver> =
            Arc::new(cortexkit_claustrum_client::UnavailableCredentialResolver);
        std::env::set_var(UPSTREAM_ENV, "127.0.0.1:9");
        let taken = claude_code_gateway_ends(resolver.clone());
        std::env::set_var(UPSTREAM_ENV, "10.0.0.7:443");
        let remote = claude_code_gateway_ends(resolver.clone());
        std::env::remove_var(UPSTREAM_ENV);
        let unset = claude_code_gateway_ends(resolver);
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
