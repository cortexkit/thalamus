#![forbid(unsafe_code)]
// The status object is a single flat json! literal, and the macro recurses once per
// key, so adding a field can exhaust the default limit of 128. Raising it keeps the
// surface flat: the alternative is nesting keys that existing readers already parse
// by name, which trades a build setting for a breaking change to a consumed contract.
#![recursion_limit = "256"]

//! The thalamus module: the wire binary that a subc daemon spawns and supervises.
//!
//! Lifecycle:
//!   1. read `--subc <connection-file>`, HMAC-authenticate as a client to the
//!      daemon;
//!   2. launch the byte-honest local context gateway listener (thalamus-core) on a loopback
//!      port — the wire-tap: Claude Code, pointed at it via ANTHROPIC_BASE_URL,
//!      has its Anthropic traffic captured + forwarded verbatim;
//!   3. send `HELLO { manifest }` registering a ManagementSurface exposing
//!      `proxy.status`, await `HELLO_ACK`;
//!   4. serve channel-0 control (`route.bind` → ack, `PING` → `PONG`) and
//!      route-channel `proxy.status` → the live proxy health snapshot.
//!
//! Configuration is env-driven (a config-file layer lands later):
//!   AIPROXY_LISTEN       listen spec (bare port or host:port), default 127.0.0.1:8378
//!   AIPROXY_CAPTURE_DIR  request/response dump dir; capture disabled when unset
//!   AIPROXY_CC_STEP_BUNDLE  path to the operator-selected Claude Code step capability
//!                        bundle (JSON). Without it the step lane cannot attach and
//!                        managed turns are refused.
//!   AIPROXY_STATE_DIR    dir for the durable failure-state file. Defaults to
//!                        <data-home>/cortexkit/<module id>/aiproxy-state, which is
//!                        the path a deployed gateway uses, so a harness that spawns
//!                        this binary must set this or XDG_DATA_HOME to keep its
//!                        writes out of the operator's state. The temp directory is
//!                        the last resort when neither home variable is set.
//!
//! The daemon owns this process's stdio, so stderr is invisible; every failure
//! path instead writes a readable reason into the durable failure state
//! (thalamus-core::failure).

use std::{
    collections::BTreeMap,
    error::Error,
    ffi::OsString,
    fmt,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};

use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use serde::Deserialize;
use serde_json::json;
use subc_client_rs::{CallError, ConsumerOptions, SubcConsumer};
use thalamus_core::DecisionLog;
use thalamus_core::{
    build_upstream_client,
    compaction_observation::CompactionObservations,
    descent_edge::DescentEdgeStore,
    empty_guidance_slot, empty_pipeline_slot, empty_reduce_sink_slot, parse_listen_addr,
    proxy::{GuidanceSlot, ProxyState, ReduceSinkSlot},
    run_listener, CaptureSink, CommandStoreError, DeferredCommandStore, EnqueueCommand,
    FailureSink, GuidanceProvider, IngressAllocator, InstanceMap, LineageCohort, MidLatencyStats,
    MidStore, PipelineSlot, ReduceSink, ReduceStats, ResponseObservationStore, ToolUseResolution,
    TransformPipeline, TransformStats, UnresolvedReason, Upstream, UsageStore,
    MAX_REQUEST_SEQUENCE,
};

pub mod async_compaction;
mod attach_check;
mod cc_step_codec;
mod cc_step_lane;
mod ck_map;
mod command_client;
mod engram_catalog;
#[cfg(test)]
mod gateway_tests;
mod guidance_client;
mod reduce_client;
mod runner_read;
mod step_contract;
// Credential clients install only with explicit opt-in. The daemon must identify
// the launch-management caller as reserved:thalamus-harness; a request-body caller
// name is not authority. This check works even without a Magic Context transform.
#[allow(dead_code)]
mod upstream_credential;
use attach_check::AttachCheck;
use cc_step_lane::{CommandIntegration, DeadlineStats, StepLane, HARNESS_CLAUDE_CODE};
use command_client::spawn_command_worker;
use guidance_client::{GuidanceCache, GuidanceSmoke};
use reduce_client::{spawn_reduce_sink, ReduceEnqueueSink};
use subc_client_rs::CallOptions;
use subc_protocol::{
    manifest::{
        build_provenance_from_source, Bindings, BuildGitShaSource, Concurrency, IdentityBinding,
        IdentityScope, ManagementOperation, ManagementOperationKind, ManifestProvenance,
        ModuleManifest, ProviderRole, StorageBinding, StorageKind, StorageScope, TrustTier,
    },
    session::{HealthStatus, ModuleControlRequest, ModuleControlResponse},
    ErrorBody, Flags, Frame, FrameType, ModuleHelloAckBody, ModuleHelloBody, Principal, Priority,
    PROTOCOL_VERSION, SUBC_MODULE_ID_ENV,
};
use subc_protocol::{BindIdentity, RouteTarget};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufWriter},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
};

const DEFAULT_MODULE_ID: &str = "thalamus";
const DEFAULT_LISTEN: &str = "127.0.0.1:8378";
const DEFAULT_TRANSFORM_TARGET: &str = "magic-context";
const PROXY_STATUS_OP: &str = "proxy.status";
const SESSION_COMMAND_ENQUEUE_OP: &str = "session.command.enqueue";

/// How often the in-memory usage, instance, and lineage maps are swept.
const MAP_SWEEP_INTERVAL: std::time::Duration = std::time::Duration::from_secs(300);
/// Evict a usage entry after this long with no new response recorded under its key.
const USAGE_IDLE_TTL_MS: i64 = 30 * 60 * 1000;
/// Evict an instance entry after this long with no parent traffic. A ctx_* tool call
/// is always downstream of a same-turn request that refreshes the entry, so idle
/// eviction only reaps dead launches, never a live one.
const INSTANCE_IDLE_TTL_MS: i64 = 30 * 60 * 1000;

/// The `session.resolve` management op. Without `tool_use_id`: `{ instance_token } →
/// { session_id, last_traffic_ms } | { session_id: null }`, resolving a per-launch
/// instance token (carried on CC traffic as `x-ck-instance`) to the human's active PARENT
/// conversation key, so magic-context's `ctx_*` tool handlers can scope to the live
/// conversation. With `tool_use_id`: `{ session } | { unresolved: true, reason }`,
/// naming the conversation (head or subagent) whose response asked for that tool call.
/// Exact-match, read-only.
const SESSION_RESOLVE_OP: &str = "session.resolve";
/// How long `session.resolve` waits for a tool call it has not seen yet. The id is
/// normally recorded before Claude Code can run the tool, so a wait only covers the
/// stream and the tool call racing each other. subc-mcp gives up after 8 seconds, so
/// this stays well below that: the gateway always answers before the caller stops
/// listening, and an unresolved answer is one subc-mcp can act on.
const TOOL_USE_RESOLVE_WAIT: std::time::Duration = std::time::Duration::from_secs(5);
const HELLO_CORR: u64 = 1;
const HELLO_ACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
const EGRESS_BUFFER: usize = 64;

#[tokio::main]
async fn main() -> Result<(), ModuleError> {
    // Help and version are answered here, before any file is read or any socket opened.
    // Asking a program to explain itself is what someone does when they are unsure what
    // it will do, so it must not be the invocation that starts a gateway serving live
    // traffic. Answered later, a help request would fall through into the ordinary
    // startup path -- reading the connection file, attaching to the daemon, binding the
    // listener -- and be stopped only by whatever unrelated error happened to come
    // first, if any did.
    if help_requested(std::env::args_os().skip(1)) {
        println!("{USAGE}");
        return Ok(());
    }
    if version_requested(std::env::args_os().skip(1)) {
        println!(
            "{}",
            version_line(
                env!("CARGO_PKG_VERSION"),
                env!("CK_THALAMUS_BUILD_GIT_SHA"),
                env!("CK_THALAMUS_BUILD_TREE_STATE")
            )
        );
        return Ok(());
    }
    // Read by the deploy check before this binary is placed, so it must answer without
    // touching the store it describes.
    if migration_chains_requested(std::env::args_os().skip(1)) {
        println!("{}", migration_chains_json());
        return Ok(());
    }
    let config = ModuleConfig::from_env()?;
    // Held for the whole process: dropping this handle stops the segment writer while the
    // gateway keeps serving, which produces an empty log file rather than an error -- and
    // an empty segment reads as a quiet gateway rather than a stopped writer.
    let _log = install_logger(&config);
    run(config).await
}

/// Install the fleet logger, or carry on without it.
///
/// A gateway that cannot write its diagnostics is still a gateway; refusing to boot over
/// a log directory would turn a reporting problem into an outage. The failure is written
/// to stderr because at that moment stderr is all there is.
fn install_logger(config: &ModuleConfig) -> Option<cortexkit_log::Handle> {
    match cortexkit_log::init(cortexkit_log::Config::in_dir(
        &config.module_id,
        logs_dir_for(&config.state_dir),
    )) {
        Ok(handle) => Some(handle),
        Err(error) => {
            eprintln!("thalamus could not install the fleet logger: {error}");
            None
        }
    }
}

/// This instance's module data directory, derived from its state directory.
///
/// The fleet shape is `<module data dir>/aiproxy-state` and `<module data dir>/logs/`,
/// so the state directory's parent is the data directory. Deriving from the state
/// directory rather than resolving the data home again is what keeps an isolated
/// instance isolated: a test rig or container that redirects `AIPROXY_STATE_DIR` gets
/// its logs and its backup catalog beside its own state, instead of writing into the
/// directory an operator's supervised gateway is using.
fn module_data_dir(state_dir: &Path) -> PathBuf {
    match state_dir.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
        _ => state_dir.to_path_buf(),
    }
}

/// Where this instance's log segments belong.
fn logs_dir_for(state_dir: &Path) -> PathBuf {
    module_data_dir(state_dir).join("logs")
}

#[cfg(test)]
mod logs_dir_tests {
    use super::*;

    /// Segments follow the state directory, so redirecting one redirects both.
    ///
    /// The alternative -- resolving the data home again here -- reads as equivalent and
    /// is not: an instance that redirects its state to stay out of an operator's data
    /// would keep appending to the operator's segment, because the second resolver never
    /// hears about the redirection. That is one writer too many on a file someone counts
    /// lines in, and nothing about it looks wrong from either side.
    #[test]
    fn segments_follow_a_redirected_state_directory() {
        let redirected = PathBuf::from("/tmp/rig-7/state/aiproxy-state");
        assert_eq!(
            logs_dir_for(&redirected),
            PathBuf::from("/tmp/rig-7/state/logs"),
            "a redirected instance must keep its segments beside its own state"
        );

        let fleet = PathBuf::from("/home/u/.local/share/cortexkit/thalamus/aiproxy-state");
        assert_eq!(
            logs_dir_for(&fleet),
            PathBuf::from("/home/u/.local/share/cortexkit/thalamus/logs"),
            "the supervised shape is <module data dir>/logs"
        );

        // A parentless path has nowhere above it to put the directory; the segment still
        // needs somewhere to go, and below is the only direction left.
        assert_eq!(
            logs_dir_for(Path::new("state")),
            PathBuf::from("state/logs"),
            "a relative leaf still resolves to a writable directory"
        );
    }

    /// The target on each call site becomes the logger name an operator filters on.
    ///
    /// `CK_LOG` selects by logger name, so a target that does not render as
    /// `thalamus.<component>` silently excludes those lines from the filter meant to
    /// select them, and nothing fails: a line that is never emitted looks exactly like a
    /// component that had nothing to say. The target strings are opaque to the compiler,
    /// so this reads them back out of a real segment rather than trusting them.
    ///
    /// Installs the process-global subscriber, so it must remain the only test in this
    /// binary that does.
    #[test]
    fn call_site_targets_render_as_filterable_logger_names() {
        let dir = thalamus_core::test_scratch_dir("log-names");
        let _ = std::fs::remove_dir_all(&dir);
        // No `spec`, so this runs the filter an unconfigured gateway actually gets. The
        // supervising daemon here injects no CK_LOG, so the crate's default root decides
        // what is emitted, and the healthy attach line is an `info` that exists to make
        // silence meaningful -- under a stricter default it would vanish and take its own
        // evidence with it. Forcing a level here would prove the names and hide that.
        let handle = cortexkit_log::init(cortexkit_log::Config::in_dir("thalamus", &dir))
            .expect("install the fleet logger");

        tracing::info!(target: "attach", "probe");
        tracing::warn!(target: "guidance", "probe");
        tracing::info!(target: "transform", "probe");
        tracing::warn!(target: "reduce", "probe");
        tracing::error!("probe");
        tracing::debug!(target: "reduce", "below the default threshold");
        drop(handle);

        let segment = std::fs::read_dir(&dir)
            .expect("the segment directory must exist")
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .find(|path| path.extension().is_some_and(|ext| ext == "log"))
            .expect("a segment must have been created");
        let rendered = std::fs::read_to_string(&segment).expect("read the segment");
        let _ = std::fs::remove_dir_all(&dir);

        for logger in [
            "thalamus.attach",
            "thalamus.guidance",
            "thalamus.transform",
            "thalamus.reduce",
        ] {
            assert!(
                rendered.contains(&format!("{logger}:")),
                "{logger} must render as a logger name so CK_LOG can select it; got:\n{rendered}"
            );
        }
        assert!(
            rendered.contains("thalamus:"),
            "an untargeted site must fall back to the bare module id; got:\n{rendered}"
        );
        // The two per-attempt reduce records were env-gated off before this crate existed.
        // They stay off under the default filter, so adopting the crate did not quietly
        // turn a pair of debug records into ordinary output on every delivery.
        assert!(
            !rendered.contains("below the default threshold"),
            "a debug record must stay below the default root level; got:\n{rendered}"
        );
    }
}

/// What this binary is and how it is meant to be started. Deliberately says that the
/// daemon supervises it: someone running it by hand has usually reached for the wrong
/// tool, and the environment variables are useless without the connection file the
/// daemon provides.
const USAGE: &str = "\
ck-thalamus - the context gateway, supervised by the ck-subc daemon.

Usage:
  ck-thalamus --subc <connection-file>    start the gateway (normally the daemon does this)
  ck-thalamus --version | -V              print the version
  ck-thalamus --migration-chains          print the store migration chains this build
                                          applies, as JSON, and exit
  ck-thalamus --help | -h                 print this

Configuration is read from the environment, not from flags. The names live in
ModuleConfig::from_env; AIPROXY_LISTEN sets the loopback address, and the rest carry
their own documentation there.";

fn help_requested(args: impl IntoIterator<Item = OsString>) -> bool {
    args.into_iter().any(|arg| arg == "--help" || arg == "-h")
}

fn version_requested(args: impl IntoIterator<Item = OsString>) -> bool {
    args.into_iter()
        .any(|arg| arg == "--version" || arg == "-V")
}

fn migration_chains_requested(args: impl IntoIterator<Item = OsString>) -> bool {
    args.into_iter().any(|arg| arg == "--migration-chains")
}

/// `{"<namespace>": <highest version>, ...}`, the form `probes/rollback_floor_check.py`
/// reads.
fn migration_chains_json() -> String {
    let mut chains: serde_json::Map<String, serde_json::Value> = thalamus_core::migration_chains()
        .into_iter()
        .map(|(namespace, version)| (namespace.to_string(), version.into()))
        .collect();
    chains.insert(
        thalamus_runner_core::NAMESPACE.into(),
        thalamus_runner_core::MIGRATIONS
            .last()
            .expect("tag migrations")
            .version
            .into(),
    );
    serde_json::Value::Object(chains).to_string()
}

/// Where durable diagnostics live when `AIPROXY_STATE_DIR` is unset.
///
/// Under the data home rather than the temp directory. macOS resolves the temp directory
/// to a path the OS cleans on a schedule, including underneath a running process, and the
/// sinks that write here create their directory once at open and never retry -- so a
/// cleanup mid-session makes every later write fail silently for the lifetime of the
/// gateway, with no restart occurring to heal it.
///
/// Every shipped configuration sets the variable, so this default is only reached by an
/// unconfigured or hand-started instance. That is the case least likely to be watched,
/// which is the argument for the safe path being the default rather than the documented
/// one.
fn default_state_dir(module_id: &str) -> PathBuf {
    let home = std::env::var_os("XDG_DATA_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|value| !value.is_empty())
                .map(|home| PathBuf::from(home).join(".local/share"))
        });
    match home {
        Some(home) => home.join("cortexkit").join(module_id).join("aiproxy-state"),
        // Nowhere durable to write. The temp directory is worse than the data home and
        // better than refusing to boot: a gateway serving traffic with fragile
        // diagnostics beats one that does not serve at all.
        None => std::env::temp_dir().join(format!("thalamus-state-{module_id}")),
    }
}

struct ModuleConfig {
    codex: upstream_credential::gateway::config::CodexConfig,
    upstream_credentials: bool,
    connection_file_path: PathBuf,
    module_id: String,
    listen: String,
    capture_dir: Option<PathBuf>,
    /// The operator-selected Claude Code capability bundle, compared with Magic
    /// Context's role descriptions at attach.
    step_bundle: Option<PathBuf>,
    state_dir: PathBuf,
    upstream_override: Option<String>,
    /// The module id of the compaction transform to route to (a ToolProvider,
    /// e.g. "magic-context"). When unset, no transform is installed and the proxy
    /// is a pure byte-honest pass-through.
    transform_target: Option<String>,
    /// The context-window denominator for the transform's usage fill signal.
    /// Defaults to the real 200k; overridable via AIPROXY_CONTEXT_LIMIT_TOKENS so a
    /// bounded fold-demonstration drive can scale the denominator down (the measured
    /// token count stays real) to reach the transform's execute band in a few turns.
    context_limit_tokens: u64,
}

impl ModuleConfig {
    fn from_env() -> Result<Self, ModuleError> {
        let connection_file_path = parse_subc_arg(std::env::args_os().skip(1))?;
        let module_id = std::env::var(SUBC_MODULE_ID_ENV)
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_MODULE_ID.to_string());
        let listen = std::env::var("AIPROXY_LISTEN")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_LISTEN.to_string());
        let capture_dir = std::env::var_os("AIPROXY_CAPTURE_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let step_bundle = std::env::var_os("AIPROXY_CC_STEP_BUNDLE")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let state_dir = std::env::var_os("AIPROXY_STATE_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| default_state_dir(&module_id));
        // Hermetic-test escape hatch: point the upstream at a loopback mock instead
        // of api.anthropic.com. `host:port` form; forwarded over plain HTTP.
        let upstream_override = std::env::var("AIPROXY_UPSTREAM_HTTP")
            .ok()
            .filter(|v| !v.trim().is_empty());
        // The compaction transform target module id (a ToolProvider). Default:
        // magic-context. Set AIPROXY_TRANSFORM_TARGET="" to disable the transform
        // (pure pass-through), or to another module id for tests.
        let transform_target = match std::env::var("AIPROXY_TRANSFORM_TARGET") {
            Ok(v) if v.trim().is_empty() => None,
            Ok(v) => Some(v),
            Err(_) => Some(DEFAULT_TRANSFORM_TARGET.to_string()),
        };
        let context_limit_tokens = std::env::var("AIPROXY_CONTEXT_LIMIT_TOKENS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(thalamus_core::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS);
        Ok(Self {
            codex: {
                let codex = upstream_credential::gateway::config::CodexConfig::from_env()
                    .map_err(|reason| ModuleError::Message(reason.into()))?;
                if codex.enabled
                    && std::env::var("AIPROXY_UPSTREAM_CREDENTIALS").as_deref() != Ok("1")
                {
                    return Err(ModuleError::Message(
                        "codex_requires_upstream_credentials".into(),
                    ));
                }
                codex
            },
            upstream_credentials: std::env::var("AIPROXY_UPSTREAM_CREDENTIALS")
                .is_ok_and(|value| value == "1"),
            connection_file_path,
            module_id,
            listen,
            capture_dir,
            step_bundle,
            state_dir,
            upstream_override,
            transform_target,
            context_limit_tokens,
        })
    }

    fn failure_state_path(&self) -> PathBuf {
        self.state_dir.join("failure-state.json")
    }
}

/// Only an abnormal control-plane exit should stop the data-plane listener.
/// Stop the listener and its sweeper once the control connection has ended, however it
/// ended.
///
/// A clean end is the daemon closing the connection, which is how it asks a module to
/// stop: at a daemon shutdown and at every supervised restart. Nothing useful survives it.
/// Every managed turn needs the transform route, which runs over that same daemon, so a
/// listener left behind could only refuse turns -- while still holding the loopback port
/// and the store lease its replacement needs. It also never ends on its own, so the daemon
/// would wait out its shutdown deadline and then SIGTERM it.
fn stop_data_plane_tasks(
    proxy_task: tokio::task::JoinHandle<()>,
    sweep_task: tokio::task::JoinHandle<()>,
) {
    proxy_task.abort();
    sweep_task.abort();
}

async fn run(config: ModuleConfig) -> Result<(), ModuleError> {
    // Restrict existing gateway-owned data directories before opening any sinks.
    let _ = thalamus_core::private_fs::create_private_dir_all(&config.state_dir);
    let _ = thalamus_core::private_fs::create_private_dir_all(config.state_dir.join("decisions"));
    if let Some(dir) = &config.capture_dir {
        let _ = thalamus_core::private_fs::create_private_dir_all(dir);
    }
    if let Some(parent) = config.failure_state_path().parent() {
        let _ = thalamus_core::private_fs::create_private_dir_all(parent);
    }
    // Declare this module's backup catalog now that the data directory exists, and
    // before anything is served: Engram reads the file at capture time, and a gateway
    // that never wrote one is missing from every backup. A failure here is reported on
    // the status surface and in the log; it never stops the gateway from serving.
    let catalog_failure = engram_catalog::write_at_start(&module_data_dir(&config.state_dir));
    // The inherited pipe can be read only once. Use the process-wide cached
    // accessor shared with the SDK, before any connection can consume the nonce.
    let launch_nonce =
        subc_os::launch_nonce().map_err(|e| ModuleError::Message(format!("launch nonce: {e}")))?;
    // Build the shared proxy state (capture + durable failure sink + upstream
    // client) and bind the listener BEFORE registering, so a bind failure is a
    // startup error the daemon sees, not a silent no-listener.
    let capture = match &config.capture_dir {
        Some(dir) => CaptureSink::to_dir(dir),
        None => CaptureSink::disabled(),
    };
    // The durable per-turn decision log lives under the always-present state_dir (not
    // the opt-in capture_dir) so the diagnostic trail is on by default. A per-launch
    // file id keeps a restart from truncating a prior launch's rows.
    let boot_started_at_ms = now_ms_i64().max(0) as u64;
    let launch_id = boot_started_at_ms.to_string();
    let decision_log = DecisionLog::to_dir(config.state_dir.join("decisions"), &launch_id);
    let failure = Arc::new(Mutex::new(FailureSink::open(config.failure_state_path())));
    let failure_count_at_boot = failure
        .lock()
        .map(|sink| sink.state().failure_count)
        .unwrap_or_default();
    let listen_addr = parse_listen_addr(&config.listen)
        .map_err(|e| record_and_wrap(&failure, format!("parse listen addr: {e}")))?;
    let listener = TcpListener::bind(listen_addr)
        .await
        .map_err(|e| record_and_wrap(&failure, format!("bind {listen_addr}: {e}")))?;
    // The bound address may differ from the requested spec (port 0 → ephemeral);
    // report the real one so a consumer can discover where the proxy is listening.
    let bound_addr = listener
        .local_addr()
        .map_err(|e| record_and_wrap(&failure, format!("resolve bound addr: {e}")))?
        .to_string();

    let upstream = match &config.upstream_override {
        Some(hostport) => Upstream::http_from_hostport(hostport),
        None => Upstream::default(),
    };
    // The pipeline slot is filled AFTER the handshake (it needs the leased store +
    // the consumer connection). The listener starts now with an empty slot, so an
    // early request forwards raw until the transform is installed.
    let pipeline_slot = empty_pipeline_slot();
    // The guidance provider is filled post-handshake alongside the pipeline (the
    // guidance fetch needs the consumer). Shared with the listener's ProxyState so the
    // core forward path can read the per-session frozen block.
    let guidance_slot = empty_guidance_slot();
    let reduce_sink_slot = empty_reduce_sink_slot();
    let reduce_stats = Arc::new(ReduceStats::default());
    // The usage tracker feeds the transform's fold pressure signal, and the instance
    // map backs `session.resolve`; both are only relevant when a transform is
    // configured. The instance map is shared between the serve loop (which upserts on
    // parent requests) and the management handler (which resolves), so it is cloned.
    let usage_store = config.transform_target.as_ref().map(|_| UsageStore::new());
    let instance_map = config.transform_target.as_ref().map(|_| InstanceMap::new());
    // Shared with StatusView so `proxy.status` can surface the subagent parse-miss
    // drift counter (incremented on the serve loop, read by the status handler).
    let subagent_parse_miss = Arc::new(AtomicU64::new(0));
    // Shared with StatusView so `proxy.status` surfaces when a 1M-window session appears
    // (its fill denominator uses the conservative nominal window until its true ceiling
    // is empirically derived).
    let context_1m_seen = Arc::new(AtomicU64::new(0));
    // Shared with StatusView so `proxy.status` surfaces how often the harness asked for a
    // summary of its own conversation. Those requests are set aside rather than
    // transformed, so they leave no trace in the per-turn decision record and this counter
    // is the only sign the skip is happening.
    let compaction_seen = Arc::new(AtomicU64::new(0));
    let transcript_reads_before_compaction = Arc::new(AtomicU64::new(0));
    let transcript_reads_after_compaction = Arc::new(AtomicU64::new(0));
    let ingress_allocator = Arc::new(IngressAllocator::new());
    let lineage_cohort = LineageCohort::new();
    let response_observations = ResponseObservationStore::with_cohort(lineage_cohort.clone());
    // Summary requests the gateway recognises, waiting for the turn that follows them.
    // Built ONCE here and handed to both halves: the request path records into it and the
    // transform claims from it, and two separately constructed maps would record and claim
    // in different places while looking correct from either side.
    let compaction_observations = CompactionObservations::new();
    let upstream_client = build_upstream_client(&upstream);
    let upstream_unavailable_reason = upstream_client.unavailable_reason();
    let credential_slot = Arc::new(std::sync::RwLock::new(None));
    let codex_slot = thalamus_core::proxy::empty_codex_route_slot();
    let plugin_auth =
        thalamus_core::plugin_auth::PluginAuth::create(&config.state_dir).map_err(|e| {
            record_and_wrap(&failure, format!("publish private plugin credential: {e}"))
        })?;
    let proxy_state = ProxyState {
        plugin_auth,
        // A configured transform is a promise this gateway made about every turn it
        // serves. Recorded separately from whether one is currently installed, so a
        // gateway that failed to install the thing it was configured for refuses rather
        // than quietly becoming a plain forwarder.
        transform_required: config.transform_target.is_some(),
        channel2_ledger: Default::default(),
        client: upstream_client,
        upstream,
        capture: capture.clone(),
        credentials: credential_slot.clone(),
        failure: Arc::clone(&failure),
        pipeline: Arc::clone(&pipeline_slot),
        usage_store: usage_store.clone(),
        instance_map: instance_map.clone(),
        context_limit_tokens: config.context_limit_tokens,
        subagent_parse_miss: Arc::clone(&subagent_parse_miss),
        compaction_seen: Arc::clone(&compaction_seen),
        compaction_observations: compaction_observations.clone(),
        transcript_reads_before_compaction: Arc::clone(&transcript_reads_before_compaction),
        transcript_reads_after_compaction: Arc::clone(&transcript_reads_after_compaction),
        decision_log: decision_log.clone(),
        context_1m_seen: Arc::clone(&context_1m_seen),
        connection_semaphore: thalamus_core::default_connection_semaphore(),
        guidance: Arc::clone(&guidance_slot),
        reduce_sink: Arc::clone(&reduce_sink_slot),
        reduce_stats: Arc::clone(&reduce_stats),
        ingress_allocator: Arc::clone(&ingress_allocator),
        codex: codex_slot.clone(),
    };
    let proxy_task = tokio::spawn(async move {
        if let Err(e) = run_listener(listener, proxy_state).await {
            // The accept loop only returns on a fatal listener error.
            tracing::error!("listener stopped: {e}");
        }
    });

    // These maps share one timer but retain independent activity clocks and TTLs.
    let sweep_usage = usage_store.clone();
    let sweep_instances = instance_map.clone();
    let sweep_lineages = lineage_cohort.clone();
    let sweep_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(MAP_SWEEP_INTERVAL);
        ticker.tick().await; // the first tick fires immediately; skip it
        loop {
            ticker.tick().await;
            let now = now_ms_i64();
            if let Some(u) = sweep_usage.as_ref() {
                u.sweep_idle(now, USAGE_IDLE_TTL_MS);
            }
            if let Some(m) = sweep_instances.as_ref() {
                m.sweep_idle(now, INSTANCE_IDLE_TTL_MS);
                // A tool call's record outlives its conversation's last traffic by the
                // same idle TTL as an instance entry.
                m.sweep_idle_tool_uses(now, INSTANCE_IDLE_TTL_MS);
            }
            sweep_lineages.sweep(now);
        }
    });

    let status = Arc::new(StatusView {
        codex_enabled: config.codex.enabled,
        codex_route: codex_slot,
        codex_client: Default::default(),
        credentials: credential_slot,
        upstream_unavailable_reason,
        listen: config.listen.clone(),
        bound_addr,
        // Asked of the SINK, never of the config it was built from. A sink whose
        // directory could not be created degrades to disabled, so reporting the
        // configured path would name somewhere nothing is being written — and an
        // investigator would read an empty directory as an absence of events rather
        // than an absence of capture.
        capture_dir: capture.dir().map(|d| d.display().to_string()),
        catalog_failure,
        decision_log_path: decision_log.path().map(|p| p.display().to_string()),
        decision_log: decision_log.clone(),
        capture: capture.clone(),
        state_path: config.failure_state_path().display().to_string(),
        failure: Arc::clone(&failure),
        boot_started_at_ms,
        failure_count_at_boot,
        transform_configured: config.transform_target.is_some(),
        value_leg: Mutex::new(None),
        value_leg_detail: Mutex::new(None),
        attach_epoch_check: Mutex::new(None),
        guidance_smoke: Mutex::new(None),
        storage: Mutex::new(None),
        store_guard: Mutex::new(None),
        runner_read: Mutex::new(None),
        mid_latency_stats: Mutex::new(None),
        transform_stats: Mutex::new(None),
        deadline_stats: Mutex::new(None),
        ttl_stats: Mutex::new(None),
        step_stats: Mutex::new(None),
        #[cfg(feature = "replay-harness")]
        replay_lane: Mutex::new(None),
        instance_map: instance_map.clone(),
        subagent_parse_miss: Arc::clone(&subagent_parse_miss),
        compaction_seen: Arc::clone(&compaction_seen),
        transcript_reads_before_compaction: Arc::clone(&transcript_reads_before_compaction),
        transcript_reads_after_compaction: Arc::clone(&transcript_reads_after_compaction),
        context_1m_seen: Arc::clone(&context_1m_seen),
        reduce_stats: Arc::clone(&reduce_stats),
        ingress_allocator: Arc::clone(&ingress_allocator),
        command_id_counter: AtomicU64::new(0),
        command_store: Mutex::new(None),
        management: Mutex::new(ManagementCallers::default()),
    });

    let stream = connect_to_subc(&config.connection_file_path).await?;
    let (mut read_half, write_half) = tokio::io::split(stream);
    let (tx, rx) = mpsc::channel::<Frame>(EGRESS_BUFFER);
    let (writer_done_tx, mut writer_done_rx) = oneshot::channel::<Result<(), String>>();
    let writer = tokio::spawn(async move {
        let result = drain_writer(write_half, rx).await;
        let signal = result.as_ref().map(|_| ()).map_err(|e| e.to_string());
        let _ = writer_done_tx.send(signal);
        result
    });

    let loop_result = module_loop(
        &mut read_half,
        tx.clone(),
        &mut writer_done_rx,
        &config,
        launch_nonce.as_ref(),
        Arc::clone(&status),
        &failure,
        &pipeline_slot,
        &guidance_slot,
        &reduce_sink_slot,
        usage_store.clone(),
        response_observations,
        compaction_observations,
    )
    .await;
    drop(tx);
    stop_data_plane_tasks(proxy_task, sweep_task);

    let writer_result = writer
        .await
        .map_err(|e| ModuleError::Message(e.to_string()));
    match (loop_result, writer_result) {
        (Err(loop_err), _) => Err(loop_err),
        (Ok(()), Ok(Ok(()))) => Ok(()),
        (Ok(()), Ok(Err(writer_err))) => Err(ModuleError::Message(writer_err.to_string())),
        (Ok(()), Err(join_err)) => Err(join_err),
    }
}

/// Whether the managed MID state store opened and migrated under its single-writer
/// lease. Reported via `proxy.status` so storage liveness is independently observable.
#[derive(Debug, Clone)]
struct StoreBootReport {
    /// True when the store opened and MID migrations completed.
    ok: bool,
    /// The resolved sqlite path (so a gate can inspect the real database on disk).
    store_path: String,
    /// Whether the descriptor came from the daemon (managed) or a local dev fallback.
    descriptor_source: &'static str,
    /// A readable reason when `ok` is false.
    error: Option<String>,
}

struct BootStores {
    report: StoreBootReport,
    mids: Option<Arc<MidStore>>,
    commands: Option<Arc<DeferredCommandStore>>,
}

/// A read-only snapshot source for `proxy.status`.
/// Why the value leg (the compaction transform plane) is not installed, when a
/// transform IS configured. The token is the FIRST class in the health detail so fleet
/// tooling can key on it without parsing prose. `Installed` means the pipeline is live.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ValueLeg {
    /// The transform pipeline is installed and serving.
    Installed,
    /// The MID state store failed to open or migrate, so no transform can be installed.
    StoreBootFailed,
    /// The transform consumer connection (or its mid-store handle) could not be stood
    /// up — the route to magic-context is not established.
    ConsumerConnectFailed,
    /// The attach-time epoch check found a STRUCTURAL mismatch (magic-context speaks a
    /// render format this build cannot reason about) → transform deliberately disabled.
    AttachEpochMismatch,
    /// No usable operator-selected Claude Code step bundle, so the step lane cannot
    /// compare Magic Context's role descriptions and is not installed.
    StepBundleInvalid,
}

/// A transform-install failure carrying its value-leg CLASS, so the caller records the
/// right health token without string-matching the message.
struct InstallFailure {
    leg: ValueLeg,
    message: String,
    attach_check: Option<AttachCheck>,
}

impl InstallFailure {
    fn structural_attach(reason: &str, check: AttachCheck) -> Self {
        Self {
            leg: ValueLeg::AttachEpochMismatch,
            message: format!(
                "attach epoch check structural mismatch (transform disabled): {reason}"
            ),
            attach_check: Some(check),
        }
    }
}

/// The per-request state the transform shares with the request path: what has been
/// observed about requests already in flight, and what is queued against their
/// conversations.
struct PipelineCommandState {
    commands: Arc<DeferredCommandStore>,
    response_observations: ResponseObservationStore,
    compaction_observations: CompactionObservations,
}

impl ValueLeg {
    /// The stable first-token class for the health detail / status snapshot.
    fn token(&self) -> &'static str {
        match self {
            ValueLeg::Installed => "installed",
            ValueLeg::StoreBootFailed => "store_boot_failed",
            ValueLeg::ConsumerConnectFailed => "consumer_connect_failed",
            ValueLeg::AttachEpochMismatch => "attach_epoch_mismatch",
            ValueLeg::StepBundleInvalid => "step_bundle_invalid",
        }
    }
}

#[derive(Default)]
struct ManagementCallers {
    role_bindings: runner_read::Bindings,
    // The u16 channel key bounds this map to 65,536 entries even if GOODBYE is lost.
    routes: BTreeMap<u16, String>,
    principals: BTreeMap<(u16, u32), Principal>,
    requests: u64,
    callers: BTreeMap<String, BTreeMap<String, u64>>,
}

fn principal_label(principal: Option<&Principal>) -> String {
    match principal {
        Some(Principal::Reserved { module_id }) => format!("reserved:{module_id}"),
        Some(Principal::Direct) => "direct".into(),
        Some(Principal::Unverified) => "unverified".into(),
        None => "unattested".into(),
    }
}

impl ManagementCallers {
    fn record(&mut self, channel: u16, method: Option<&str>) {
        // Count even undecodable requests, which cannot be classified by operation.
        self.requests += 1;
        if let Some(method) = method {
            let label = self
                .routes
                .get(&channel)
                .map(String::as_str)
                .unwrap_or("unbound");
            *self
                .callers
                .entry(method.into())
                .or_default()
                .entry(label.into())
                .or_default() += 1;
        }
    }
}

struct StatusView {
    codex_enabled: bool,
    codex_route: thalamus_core::proxy::codex::CodexRouteSlot,
    codex_client: std::sync::RwLock<Option<Arc<upstream_credential::policy::CodexClient>>>,
    credentials:
        Arc<std::sync::RwLock<Option<Arc<thalamus_core::upstream_credential::GatewayCredentials>>>>,
    /// Missing usable CA certificates in the platform's native store block upstream
    /// TLS. Health names the same cause as turn refusals, without asking supervision
    /// to restart a responsive listener that cannot provision those certificates.
    upstream_unavailable_reason: Option<&'static str>,
    listen: String,
    bound_addr: String,
    capture_dir: Option<String>,
    /// Why the startup write of the backup catalog failed, or `None` when the file
    /// holds the pinned bytes.
    ///
    /// The catalog is the only statement of what a fleet backup contains, and it is
    /// written by a best-effort startup step whose failure changes nothing else this
    /// process does. Without this field the failure would be a log line and nothing
    /// more, and the first sign of trouble would be a backup missing the store.
    catalog_failure: Option<String>,
    /// The decision log's own file, or `None` when the log could not start.
    ///
    /// Reported because the log is the durable per-turn trail an investigation reads
    /// first, and it degrades to silence rather than to an error. Without this, a log
    /// that never opened is indistinguishable from a gateway that served no turns:
    /// both leave nothing on disk and say nothing on the surface.
    decision_log_path: Option<String>,
    /// Held so the counter is read at query time rather than sampled at construction.
    decision_log: DecisionLog,
    /// The capture sink, kept so the surface can report writes that failed after it
    /// opened. Naming a directory is not enough on its own: a sink can hold a valid
    /// directory and fail every write into it, and both leave an empty directory.
    capture: CaptureSink,
    state_path: String,
    failure: Arc<Mutex<FailureSink>>,
    /// Process-start timestamp used to distinguish this boot from the sink's durable
    /// lifetime history without resetting or rewriting that history.
    boot_started_at_ms: u64,
    /// Durable failure count observed immediately after opening the sink. Subtracting
    /// this baseline from the current count gives an exact boot-local count even when
    /// the prior failure timestamp is several boots old.
    failure_count_at_boot: u64,
    /// Whether a transform is configured at all (transform_target set). When false,
    /// there is no value leg to be off — raw passthrough is the whole contract, so a
    /// missing pipeline is NOT degraded.
    transform_configured: bool,
    /// The value-leg (transform plane) liveness, set when the install path resolves
    /// and disabled if a deferred epoch check later finds structural incompatibility.
    /// `Installed` when the pipeline is live; a non-`Installed` value (with a transform
    /// configured) is a DEGRADED condition surfaced with its class token, so a silently
    /// off value leg (store boot fail, consumer connect fail, structural attach mismatch)
    /// is a first-class health signal, not an inference from empty decision logs. `None`
    /// until the install path runs (the brief pre-install window).
    value_leg: Mutex<Option<ValueLeg>>,
    /// The human-readable tail appended after the value-leg class token (e.g. the
    /// underlying error message), or empty. Kept separate from the token so the token
    /// stays a clean machine-keyable class.
    value_leg_detail: Mutex<Option<String>>,
    /// Latest attach-epoch verdict, observation time, and background recheck count.
    /// An unreachable startup probe is temporary: Magic Context may still be opening
    /// its store after a reboot. Rechecks replace it until the first answered verdict;
    /// after that this is a past observation, not continuous peer-health monitoring.
    attach_epoch_check: Mutex<Option<(AttachCheck, u64, u64)>>,
    /// Latest two-variant guidance check, observation time, and retry count.
    /// A failed check disables guidance append until a later check passes.
    guidance_smoke: Mutex<Option<(GuidanceSmoke, u64, u64)>>,
    /// Filled after HELLO_ACK when the MID state store boot completes.
    storage: Mutex<Option<StoreBootReport>>,
    /// Holds the lease-owning store for the module lifetime, even without a transform.
    store_guard: Mutex<Option<Arc<MidStore>>>,
    runner_read: Mutex<Option<Arc<runner_read::RunnerRead>>>,
    /// Shared rolling resolve timings from the MID sidecar, filled when the store boots.
    mid_latency_stats: Mutex<Option<MidLatencyStats>>,
    /// Filled after HELLO_ACK when the transform pipeline installs; the shared
    /// per-outcome counters (rewritten / passthrough / unavailable / raw-only fence)
    /// that let a live drive prove the transform was reached. `None` when no
    /// transform is configured.
    transform_stats: Mutex<Option<Arc<TransformStats>>>,
    /// Filled alongside `transform_stats`: the per-tier transform deadline-trip
    /// counters. `None` when no transform is configured.
    deadline_stats: Mutex<Option<Arc<DeadlineStats>>>,
    ttl_stats: Mutex<Option<Arc<crate::cc_step_lane::TtlStats>>>,
    step_stats: Mutex<Option<Arc<crate::cc_step_lane::StepStats>>>,
    #[cfg(feature = "replay-harness")]
    replay_lane: Mutex<Option<StepLane>>,
    /// The instance-token → conversation-key map (shared with the serve loop), read
    /// by the `session.resolve` management op. `None` when no transform is configured.
    instance_map: Option<InstanceMap>,
    /// Shared with the serve loop: the count of subagent-marked requests whose working
    /// directory could not be parsed (a prompt-format drift tripwire). Surfaced on
    /// `proxy.status`.
    subagent_parse_miss: Arc<AtomicU64>,
    compaction_seen: Arc<AtomicU64>,
    transcript_reads_before_compaction: Arc<AtomicU64>,
    transcript_reads_after_compaction: Arc<AtomicU64>,
    /// Shared with the serve loop: the count of requests carrying the `context-1m` beta.
    /// Non-zero means a 1M-window session appeared and is running on the conservative
    /// nominal-window denominator (the cue to derive its true ceiling from live data).
    context_1m_seen: Arc<AtomicU64>,
    /// End-to-end response-tee and Magic Context enqueue counters.
    reduce_stats: Arc<ReduceStats>,
    ingress_allocator: Arc<IngressAllocator>,
    command_id_counter: AtomicU64,
    command_store: Mutex<Option<Arc<DeferredCommandStore>>>,
    management: Mutex<ManagementCallers>,
}

impl StatusView {
    /// The management caller counters. These are diagnostic counts, so a guard poisoned
    /// by a panic elsewhere is recovered rather than allowed to take the frame loop down
    /// with it.
    fn management_callers(&self) -> std::sync::MutexGuard<'_, ManagementCallers> {
        self.management
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Health verdict for the daemon's `health.check` supervision poll.
    ///
    /// Reported as `Degraded` rather than `Failing` because the process is healthy and
    /// answering: what is wrong is the value leg, and restarting the module would cut off
    /// in-flight requests without repairing it. It is NOT a claim that requests are still
    /// served normally -- a gateway configured to manage context and unable to now refuses
    /// the turns it cannot manage, so `Degraded` can mean every turn is being refused. The
    /// verdict describes the supervision action, not the service level.
    /// It is reported as `Degraded`
    /// (whose default supervision action is Report), never `Failing` — a `Failing`
    /// verdict can drive the `on_failing` policy to restart or disable the module,
    /// which would take the listener down and cut the harness off from a proxy that
    /// was still serving. The proxy never reports `Failing` while it can answer the
    /// probe, because answering means it can still serve. Full detail rides the
    /// `metrics` snapshot regardless of status.
    /// Record the value-leg (transform plane) liveness. `detail` is an optional
    /// human-readable tail appended after the class token in the health string.
    fn set_value_leg(&self, leg: ValueLeg, detail: Option<String>) {
        if let Ok(mut slot) = self.value_leg.lock() {
            *slot = Some(leg);
        }
        if let Ok(mut slot) = self.value_leg_detail.lock() {
            *slot = detail.map(|d| format!(" ({d})"));
        }
    }

    fn set_attach_epoch_check(&self, check: AttachCheck) {
        if let Ok(mut slot) = self.attach_epoch_check.lock() {
            let rechecks = slot.as_ref().map_or(0, |(_, _, rechecks)| *rechecks);
            *slot = Some((check, now_ms_i64().max(0) as u64, rechecks));
        }
    }

    fn count_attach_recheck(&self) {
        if let Ok(mut slot) = self.attach_epoch_check.lock() {
            if let Some((_, _, rechecks)) = slot.as_mut() {
                *rechecks += 1;
            }
        }
    }

    fn set_guidance_smoke(&self, check: GuidanceSmoke) {
        let mut slot = self
            .guidance_smoke
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let enabled = matches!(check, GuidanceSmoke::Pass);
        let was_enabled = slot
            .as_ref()
            .map(|(check, _, _)| matches!(check, GuidanceSmoke::Pass));
        let retries = slot.as_ref().map_or(0, |(_, _, retries)| *retries);
        if was_enabled != Some(enabled) {
            tracing::warn!(target: "thalamus.guidance", enabled, ?check,
                "guidance append state changed; unavailable reduce surfaces are refused");
        }
        *slot = Some((check, now_ms_i64().max(0) as u64, retries));
    }

    fn count_guidance_retry(&self) {
        if let Some((_, _, retries)) = self
            .guidance_smoke
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_mut()
        {
            *retries += 1;
        }
    }

    fn record_install_failure(&self, failure: InstallFailure) {
        if let Some(check) = failure.attach_check {
            self.set_attach_epoch_check(check);
        }
        if let Ok(mut sink) = self.failure.lock() {
            sink.fail(format!("transform install failed: {}", failure.message));
        }
        self.set_value_leg(failure.leg, Some(failure.message));
    }

    fn health(&self) -> (HealthStatus, Option<String>) {
        if let Some(reason) = self.upstream_unavailable_reason {
            return (HealthStatus::Degraded, Some(reason.into()));
        }
        // Failed context-management installation should not make supervision restart
        // a responsive listener and cut off in-flight streams. Put the failure class
        // first so fleet tooling can identify it without parsing the explanation.
        if self.transform_configured {
            match self.value_leg.lock().ok().and_then(|g| *g) {
                Some(ValueLeg::Installed) => {}
                Some(off) => {
                    let detail = self
                        .value_leg_detail
                        .lock()
                        .ok()
                        .and_then(|g| g.clone())
                        .unwrap_or_default();
                    return (
                        HealthStatus::Degraded,
                        Some(format!("value leg off: {}{}", off.token(), detail)),
                    );
                }
                // Pre-install window (or a lock error): fall through to the store check.
                None => {}
            }
        }
        if self.transform_configured
            && self
                .guidance_smoke
                .lock()
                .ok()
                .and_then(|g| g.clone())
                .is_some_and(|(check, _, _)| matches!(check, GuidanceSmoke::Fail(_)))
        {
            return (
                HealthStatus::Degraded,
                Some("guidance off: smoke pending recovery".into()),
            );
        }
        // No transform configured (raw passthrough is the whole contract), or the value
        // leg is not yet resolved: a dead managed state store is still Degraded.
        match self.storage.lock().ok().and_then(|g| g.clone()) {
            Some(report) if !report.ok => (
                HealthStatus::Degraded,
                Some(
                    report
                        .error
                        .unwrap_or_else(|| "state store unhealthy".into()),
                ),
            ),
            _ => {
                let reduce = self.reduce_stats.snapshot();
                if self.transform_configured
                    && self.value_leg.lock().ok().and_then(|g| *g) == Some(ValueLeg::Installed)
                    && reduce.tool_refused_now
                {
                    return (
                        HealthStatus::Degraded,
                        Some(format!(
                            "reduce tool refused: the advertised ctx_reduce schema doesn't match the pinned shape; context reduction is off ({} refused turns)",
                            reduce.tool_unauthorized
                        )),
                    );
                }
                (HealthStatus::Ok, None)
            }
        }
    }

    fn snapshot(&self) -> serde_json::Value {
        let failure = self
            .failure
            .lock()
            .ok()
            .map(|sink| sink.state().clone())
            .unwrap_or_default();
        let current_boot_failure_count = failure
            .failure_count
            .saturating_sub(self.failure_count_at_boot);
        // The count baseline, not wall-clock ordering, proves that the latest failure
        // belongs to this boot. System clocks may move backwards after process start.
        let current_boot_last_failure_at_ms = (current_boot_failure_count > 0)
            .then_some(failure.last_failure_at_ms)
            .flatten();
        let current_boot_last_error =
            current_boot_last_failure_at_ms.and_then(|_| failure.last_error.clone());
        let current_boot_last_ok_at_ms = failure
            .last_ok_at_ms
            .filter(|timestamp| *timestamp >= self.boot_started_at_ms);
        let storage = self.storage.lock().ok().and_then(|g| g.clone());
        let reduce = self.reduce_stats.snapshot();
        let cc_step = self
            .step_stats
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
            .map(|stats| {
                let mids = self.store_guard.lock().ok().and_then(|slot| slot.clone());
                match mids
                    .as_deref()
                    .ok_or_else(|| "step store unavailable".to_string())
                    .and_then(|mids| crate::cc_step_lane::status::snapshot(mids, &stats))
                {
                    Ok(snapshot) => snapshot,
                    Err(error) => json!({"lineages": null, "snapshot_error": error}),
                }
            });
        let mid_latency = self
            .mid_latency_stats
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
            .map(|stats| serde_json::to_value(stats.snapshot()).unwrap_or_else(|_| json!({})));
        let ctx_commands = self
            .command_store
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
            .map(|store| {
                let durable = store.snapshot(now_ms_i64());
                let current_boot = store.stats().snapshot();
                match durable {
                    Ok(durable) => json!({
                        "durable": durable,
                        "current_boot": current_boot,
                        "snapshot_error": null,
                    }),
                    Err(error) => json!({
                        "durable": null,
                        "current_boot": current_boot,
                        "snapshot_error": format!("{error:?}"),
                    }),
                }
            });
        // The first answered verdict ends probing. The timestamp therefore describes
        // an observation, while rechecks distinguishes an immediate answer from a
        // startup race that was resolved later (or is still being retried).
        let attach_epoch_check = self
            .attach_epoch_check
            .lock()
            .ok()
            .and_then(|check| check.clone())
            .map(|(check, observed_at_ms, rechecks)| {
                let (status, detail) = match check {
                    AttachCheck::Ok => ("ok", None),
                    AttachCheck::ValueSkew(detail) => ("value_skew", Some(detail)),
                    AttachCheck::Unreachable(detail) => ("unreachable", Some(detail)),
                    AttachCheck::Structural(detail) => ("structural", Some(detail)),
                };
                json!({
                    "status": status,
                    "detail": detail,
                    "observed_at_ms": observed_at_ms,
                    "rechecks": rechecks,
                })
            });
        let guidance_smoke = self.guidance_smoke.lock().ok().and_then(|g| g.clone())
            .map(|(check, observed_at_ms, retries)| {
                let (enabled, detail) = match check {
                    GuidanceSmoke::Pass => (true, None),
                    GuidanceSmoke::Fail(reason) => (false, Some(reason)),
                };
                json!({"enabled": enabled, "detail": detail, "observed_at_ms": observed_at_ms, "retries": retries})
            });
        let management = self.management_callers();
        json!({
            "upstream_credentials": if self.credentials.read().is_ok_and(|slot| slot.is_some()) { "verified_native_shape" } else { "disabled_or_unavailable" },
            "codex": {"enabled": self.codex_enabled},
            "management_requests": management.requests,
            "management_callers": management.callers,
            "listen": self.listen,
            "bound_addr": self.bound_addr,
            "capture_dir": self.capture_dir,
            "capture_write_failures": self.capture.write_failures(),
            "decision_log_path": self.decision_log_path,
            // Two ways the trail loses rows, kept apart because they mean different
            // things: the channel refusing rows is load, and the writer failing to place
            // them is the file no longer being writable. Neither surfaces anywhere else,
            // and a log that writes nothing reads exactly like a gateway serving nothing.
            "decision_log_dropped_rows": self.decision_log.dropped_rows(),
            "decision_log_write_failures": self.decision_log.write_failures(),
            "state_path": self.state_path,
            // The backup catalog is written once at startup by a step that never fails
            // the launch, so without this key a catalog that could not be written reads
            // exactly like one that was: the store is in no backup either way, and the
            // only difference is whether anyone can find out before a restore.
            "engram_catalog": {
                "ok": self.catalog_failure.is_none(),
                "reason": self.catalog_failure,
            },
            // Legacy lifetime fields remain for compatibility. The structured blocks
            // below make their persistence scope explicit and expose exact boot-local state.
            "failure_count": failure.failure_count,
            "last_error": failure.last_error.clone(),
            "last_failure_at_ms": failure.last_failure_at_ms,
            "last_ok_at_ms": failure.last_ok_at_ms,
            "failure_history": {
                "scope": "lifetime_persisted",
                "failure_count": failure.failure_count,
                "last_error": failure.last_error,
                "last_failure_at_ms": failure.last_failure_at_ms,
                "last_ok_at_ms": failure.last_ok_at_ms,
            },
            "current_boot": {
                "started_at_ms": self.boot_started_at_ms,
                "failure_count": current_boot_failure_count,
                "last_error": current_boot_last_error,
                "last_failure_at_ms": current_boot_last_failure_at_ms,
                "last_ok_at_ms": current_boot_last_ok_at_ms,
            },
            "storage": storage.map(|r| json!({
                "ok": r.ok,
                "store_path": r.store_path,
                "descriptor_source": r.descriptor_source,
                "error": r.error,
            })),
            "mid_latency": mid_latency,
            "cc_step": cc_step,
            // First-class value-leg (transform plane) liveness.
            "transform_configured": self.transform_configured,
            "transform_installed": self.value_leg.lock().ok().and_then(|g| *g)
                .map(|v| v == ValueLeg::Installed),
            "value_leg": self.value_leg.lock().ok().and_then(|g| *g).map(|v| v.token()),
            "attach_epoch_check": attach_epoch_check,
            "guidance_smoke": guidance_smoke,
            "transform": self.transform_stats.lock().ok().and_then(|g| g.clone()).map(|s| {
                let (rewritten, passthrough, unavailable, raw_only_fence) = s.snapshot();
                json!({
                    "rewritten": rewritten,
                    "passthrough": passthrough,
                    "unavailable": unavailable,
                    "raw_only_fence": raw_only_fence,
                    "peer_refused": s.peer_refused.load(Ordering::Relaxed),
                    "last_unavailable_reason": s.last_unavailable_reason(),
                    "last_raw_only_fence_reason": s.last_raw_only_fence_reason(),
                    "slow_passes": s.slow_passes(),
                    "last_slow_pass": s.last_slow_pass().map(|p| json!({
                        "wall_ms": p.wall_ms,
                        "outcome": p.outcome,
                    })),
                    "raw_retries": s.raw_retries(),
                    "last_raw_retry_status": s.last_raw_retry_status(),
                    "turns_observed": s.turns_observed(),
                    "refusals": s.refusals(),
                    "upstream_429": s.upstream_429(),
                    "binding_controls_set": s.binding_controls_set(),
                    "binding_controls_preserved": s.binding_controls_preserved(),
                    "binding_controls_failed": s.binding_controls_failed(),
                })
            }),
            "deadline_trips": self.deadline_stats.lock().ok().and_then(|g| g.clone()).map(|s| {
                let (nonemergency, emergency) = s.snapshot();
                json!({
                    "nonemergency": nonemergency,
                    "emergency": emergency,
                })
            }),
            // What became of the compaction module's cache-lifetime policy. `rejected`
            // is the one to watch: it means the module asked for a lifetime this gateway
            // could not place, which leaves the leg on the harness's own policy -- the
            // same observable state as a module that sent nothing at all.
            "cache_ttl": self.ttl_stats.lock().ok().and_then(|g| g.clone()).map(|s| {
                json!({
                    "authored": s.authored.load(Ordering::Relaxed),
                    "provider_default": s.provider_default.load(Ordering::Relaxed),
                    "inherited": s.inherited.load(Ordering::Relaxed),
                    "rejected": s.rejected.load(Ordering::Relaxed),
                    "last_rejected": s.last_rejected(),
                    "last_authored": s.last_authored(),
                })
            }),
            "subagent_parse_miss": self.subagent_parse_miss.load(Ordering::Relaxed),
            "compaction_seen": self.compaction_seen.load(Ordering::Relaxed),
            // Split rather than summed: a read after compaction is the model restoring
            // history the served context replaced, which is the rate worth knowing. A read
            // before it is odd but harmless, and one total would hide the first in the second.
            "transcript_reads": {
                "before_compaction": self
                    .transcript_reads_before_compaction
                    .load(Ordering::Relaxed),
                "after_compaction": self
                    .transcript_reads_after_compaction
                    .load(Ordering::Relaxed),
            },
            "context_1m_seen": self.context_1m_seen.load(Ordering::Relaxed),
            "ctx_commands": ctx_commands,
            "ctx_reduce": {
                "armed": reduce.armed,
                "intercepted": reduce.intercepted,
                "queued": reduce.queued,
                "queue_dropped": reduce.queue_dropped,
                "parse_failed": reduce.parse_failed,
                "last_parse_error": self.reduce_stats.last_parse_error(),
                "server_queued": reduce.server_queued,
                "server_unknown": reduce.server_unknown,
                "server_unknown_after_retry": reduce.server_unknown_after_retry,
                "step_tags_acknowledged": reduce.step_tags_acknowledged,
                "step_delivered": reduce.step_delivered,
                "step_duplicate": reduce.step_duplicate,
                "server_noop": reduce.server_noop,
                "server_duplicate": reduce.server_duplicate,
                "enqueue_failed": reduce.enqueue_failed,
                "resolved": reduce.resolved,
                "tool_unauthorized": reduce.tool_unauthorized,
                "tool_refused_now": reduce.tool_refused_now,
            },
        })
    }
}

fn record_and_wrap(failure: &Arc<Mutex<FailureSink>>, reason: String) -> ModuleError {
    if let Ok(mut sink) = failure.lock() {
        sink.fail(reason.clone());
    }
    ModuleError::Message(reason)
}

async fn connect_to_subc(connection_file_path: &PathBuf) -> Result<TcpStream, ModuleError> {
    let conn = connection_file::read(connection_file_path)
        .map_err(|e| ModuleError::Message(format!("reading connection file: {e}")))?;
    let endpoint = conn
        .endpoints
        .first()
        .ok_or_else(|| ModuleError::Message("connection file has no endpoints".into()))?;
    let addr = format!("{}:{}", endpoint.host, endpoint.port);
    let mut stream = TcpStream::connect(&addr)
        .await
        .map_err(|e| ModuleError::Message(format!("connect {addr}: {e}")))?;
    authenticate_client(&mut stream, &conn, std::time::Duration::from_secs(2))
        .await
        .map_err(|e| ModuleError::Message(format!("authenticate: {e}")))?;
    Ok(stream)
}

#[allow(clippy::too_many_arguments)]
async fn module_loop<R>(
    read_half: &mut R,
    writer: mpsc::Sender<Frame>,
    writer_done: &mut oneshot::Receiver<Result<(), String>>,
    config: &ModuleConfig,
    launch_nonce: Option<&subc_os::LaunchNonce>,
    status: Arc<StatusView>,
    failure: &Arc<Mutex<FailureSink>>,
    pipeline_slot: &PipelineSlot,
    guidance_slot: &GuidanceSlot,
    reduce_sink_slot: &ReduceSinkSlot,
    usage_store: Option<UsageStore>,
    response_observations: ResponseObservationStore,
    compaction_observations: CompactionObservations,
) -> Result<(), ModuleError>
where
    R: AsyncRead + Unpin,
{
    send_hello(&writer, config, launch_nonce)
        .await
        .map_err(|e| record_and_wrap(failure, format!("HELLO send: {e}")))?;
    let ack = expect_hello_ack_bounded(read_half, writer_done, HELLO_ACK_TIMEOUT)
        .await
        .map_err(|e| record_and_wrap(failure, format!("HELLO_ACK handshake: {e}")))?;

    if config.upstream_credentials {
        let timeout = thalamus_core::proxy::configured_upstream_header_timeout_ms();
        let client_config = upstream_credential::ClientConfig {
            connection_file: config.connection_file_path.clone(),
            project_root: config.state_dir.clone(),
            binding_file: config.state_dir.join("credential-bindings.json"),
            allow_anthropic_platform: false,
            header_timeout_ms: timeout,
        };
        match upstream_credential::gateway::connect(client_config).await {
            Ok((gateway, codex)) => {
                if config.codex.enabled {
                    *status.codex_route.write().unwrap() =
                        Some(Arc::new(thalamus_core::proxy::codex::CodexRoute::new(
                            config.codex.upstream.clone(),
                            Some(codex.clone()),
                        )));
                    *status.codex_client.write().unwrap() = Some(codex);
                }
                *status.credentials.write().unwrap() = Some(gateway);
            }
            Err(_) => {
                tracing::warn!("upstream credential clients unavailable; module launches refused")
            }
        }
    }

    // The HELLO_ACK carries the managed storage descriptor. Open and migrate the MID
    // sidecar under the daemon-issued single-writer lease. A failure disables only the
    // transform plane; the loopback listener stays up but refuses managed turns
    // instead of forwarding a conversation it could not manage.
    let BootStores {
        report: boot,
        mids: mid_store,
        commands: command_store,
    } = boot_mid_store(&ack, config);
    if !boot.ok {
        if let Some(error) = &boot.error {
            if let Ok(mut sink) = failure.lock() {
                sink.fail(format!("state store boot: {error}"));
            }
        }
    }
    if let Ok(mut slot) = status.storage.lock() {
        *slot = Some(boot.clone());
    }
    if !boot.ok && config.transform_target.is_some() {
        status.set_value_leg(ValueLeg::StoreBootFailed, boot.error.clone());
    }
    if let Ok(mut slot) = status.store_guard.lock() {
        *slot = mid_store.clone();
    }
    if let Some(mids) = &mid_store {
        match runner_read::RunnerRead::from_mids(mids) {
            Ok(runner) => {
                *status
                    .runner_read
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::new(runner))
            }
            Err(error) => tracing::warn!(%error, "runner transcript reader unavailable"),
        }
    }
    if let Ok(mut slot) = status.mid_latency_stats.lock() {
        *slot = mid_store.as_ref().map(|store| store.latency_stats());
    }
    if let Ok(mut slot) = status.command_store.lock() {
        *slot = command_store.clone();
    }
    // Owned by this single module loop, so shutdown also cancels a deferred probe.
    let mut _attach_recheck = AttachRecheckTask(None);
    let mut _guidance_recheck = AttachRecheckTask(None);
    if let (Some(mids), Some(commands), Some(target)) =
        (mid_store, command_store, config.transform_target.as_deref())
    {
        let usage_for_transform = usage_store.as_ref().cloned().unwrap_or_default();
        match install_pipeline(
            config,
            target,
            mids,
            usage_for_transform,
            Arc::clone(&status.reduce_stats),
            PipelineCommandState {
                commands,
                response_observations: response_observations.clone(),
                compaction_observations: compaction_observations.clone(),
            },
            #[cfg(feature = "replay-harness")]
            &status.replay_lane,
        )
        .await
        {
            Ok((
                pipeline,
                deadline_stats,
                ttl_stats,
                step_stats,
                guidance,
                smoke,
                reduce_sink,
                attach,
                consumer,
            )) => {
                status.set_attach_epoch_check(attach.clone());
                // Record every attach-epoch result, including a clean match, so that empty
                // output means the check did not run rather than the check agreeing.
                // Recording only a mismatch collapses those two into the same silence, and
                // a reader cannot separate them without another source. The healthy line is
                // `info` for that reason: at `warn` it would not be written, and its absence
                // is exactly what it exists to make meaningful.
                // `Structural` cannot reach this point: install_pipeline records it as a
                // failure and returns. `Unreachable` has already reported there.
                log_attach_check(&attach);
                if let Ok(mut slot) = status.transform_stats.lock() {
                    *slot = Some(pipeline.stats());
                }
                if let Ok(mut slot) = status.ttl_stats.lock() {
                    *slot = Some(ttl_stats);
                }
                if let Ok(mut slot) = status.step_stats.lock() {
                    *slot = Some(step_stats);
                }
                if let Ok(mut slot) = status.deadline_stats.lock() {
                    *slot = Some(deadline_stats);
                }
                // Guidance and the response-effect sink are published before the pipeline.
                // The pipeline slot is the activation commit for request handling.
                if matches!(smoke, GuidanceSmoke::Pass) {
                    *guidance_slot
                        .write()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) =
                        Some(Arc::clone(&guidance) as Arc<dyn GuidanceProvider>);
                }
                status.set_guidance_smoke(smoke.clone());
                let retry_cache = Arc::clone(&guidance);
                _guidance_recheck = spawn_guidance_recheck(
                    &smoke,
                    Arc::clone(&status),
                    Arc::clone(guidance_slot),
                    guidance as Arc<dyn GuidanceProvider>,
                    move || {
                        let cache = Arc::clone(&retry_cache);
                        async move { run_guidance_smoke(&cache).await }
                    },
                );
                if let Ok(mut slot) = reduce_sink_slot.write() {
                    *slot = Some(reduce_sink as Arc<dyn ReduceSink>);
                }
                if let Ok(mut slot) = pipeline_slot.write() {
                    *slot = Some(Arc::new(pipeline));
                }
                status.set_value_leg(ValueLeg::Installed, None);
                let target = target.to_string();
                let probe_root = config.state_dir.clone();
                _attach_recheck = spawn_attach_recheck(
                    &attach,
                    Arc::clone(&status),
                    Arc::clone(pipeline_slot),
                    move || {
                        let consumer = Arc::clone(&consumer);
                        let target = target.clone();
                        let probe_root = probe_root.clone();
                        async move { fetch_and_classify_status(&consumer, &target, &probe_root).await }
                    },
                );
            }
            Err(failure) => status.record_install_failure(failure),
        }
    }

    loop {
        let Some(frame) = read_frame(read_half)
            .await
            .map_err(|e| ModuleError::Message(e.to_string()))?
        else {
            return Ok(()); // clean EOF: subc closed the connection.
        };
        if !handle_frame(frame, &writer, &status).await? {
            return Ok(());
        }
    }
}

fn boot_mid_store(ack: &ModuleHelloAckBody, config: &ModuleConfig) -> BootStores {
    let (descriptor, source) = match resolve_descriptor(ack, config) {
        Ok(resolved) => resolved,
        Err(error) => {
            return BootStores {
                report: StoreBootReport {
                    ok: false,
                    store_path: "<invalid daemon descriptor>".into(),
                    descriptor_source: "daemon",
                    error: Some(error),
                },
                mids: None,
                commands: None,
            };
        }
    };
    let store_path = match &descriptor.backend {
        StorageBackend::Sqlite { path } => path.clone(),
        other => format!("<non-sqlite backend: {}>", other.label()),
    };
    let mids = match MidStore::open(&descriptor) {
        Ok(mids) => Arc::new(mids),
        Err(error) => {
            return BootStores {
                report: StoreBootReport {
                    ok: false,
                    store_path,
                    descriptor_source: source,
                    error: Some(format!("open MID store: {error:?}")),
                },
                mids: None,
                commands: None,
            };
        }
    };
    let commands = match DeferredCommandStore::from_shared(mids.shared_store()) {
        Ok(commands) => Arc::new(commands),
        Err(error) => {
            return BootStores {
                report: StoreBootReport {
                    ok: false,
                    store_path,
                    descriptor_source: source,
                    error: Some(format!("open deferred command store: {error:?}")),
                },
                mids: None,
                commands: None,
            };
        }
    };
    if let Err(error) = commands.promote_waiting_on_boot(now_ms_i64()) {
        return BootStores {
            report: StoreBootReport {
                ok: false,
                store_path,
                descriptor_source: source,
                error: Some(format!("promote deferred commands: {error:?}")),
            },
            mids: None,
            commands: None,
        };
    }
    BootStores {
        report: StoreBootReport {
            ok: true,
            store_path,
            descriptor_source: source,
            error: None,
        },
        mids: Some(mids),
        commands: Some(commands),
    }
}

/// Resolve the durable state descriptor. A genuinely absent daemon descriptor uses the
/// local dev fallback, but a present descriptor must deserialize successfully; an
/// invalid managed descriptor is a boot failure, not permission to open a different
/// storage namespace.
fn resolve_descriptor(
    ack: &ModuleHelloAckBody,
    config: &ModuleConfig,
) -> Result<(StorageDescriptor, &'static str), String> {
    match ack.storage.as_ref() {
        Some(value) => serde_json::from_value::<StorageDescriptor>(value.clone())
            .map(|descriptor| (descriptor, "daemon"))
            .map_err(|e| format!("daemon storage descriptor invalid: {e}")),
        None => Ok((dev_descriptor(config), "dev-fallback")),
    }
}

/// A local dev descriptor placing the store under the state dir. Used standalone
/// or when the daemon delivers no managed storage.
fn dev_descriptor(config: &ModuleConfig) -> StorageDescriptor {
    let path = config.state_dir.join("store.db");
    StorageDescriptor {
        module_id: config.module_id.clone(),
        storage_namespace: "thalamus".to_string(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.to_string_lossy().into_owned(),
        },
    }
}

fn now_ms_i64() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Open the consumer connection and build the transform pipeline for `target`. The
/// supplied MID sidecar owns the module's leased SQLite handle.
async fn install_pipeline(
    config: &ModuleConfig,
    target: &str,
    mids: Arc<MidStore>,
    usage_store: UsageStore,
    reduce_stats: Arc<ReduceStats>,
    command_state: PipelineCommandState,
    #[cfg(feature = "replay-harness")] replay_lane: &Mutex<Option<StepLane>>,
) -> Result<
    (
        TransformPipeline,
        Arc<DeadlineStats>,
        Arc<crate::cc_step_lane::TtlStats>,
        Arc<crate::cc_step_lane::StepStats>,
        Arc<GuidanceCache>,
        GuidanceSmoke,
        Arc<ReduceEnqueueSink>,
        AttachCheck,
        Arc<SubcConsumer>,
    ),
    InstallFailure,
> {
    let PipelineCommandState {
        commands,
        response_observations,
        compaction_observations,
    } = command_state;
    let consumer = Arc::new(
        SubcConsumer::connect(&config.connection_file_path, ConsumerOptions::default())
            .await
            .map_err(|e| InstallFailure {
                leg: ValueLeg::ConsumerConnectFailed,
                message: format!("consumer connect: {e}"),
                attach_check: None,
            })?,
    );
    let command_wake = spawn_command_worker(
        Arc::clone(&consumer),
        target.to_string(),
        Arc::clone(&commands),
    );
    // Attach-time compatibility check: read magic-context's `status` epochs and
    // classify them against this build's pins. A STRUCTURAL response (an absent or
    // unparseable required epoch) means the two binaries disagree on the render format,
    // so the transform is not installed. A pure VALUE skew is surfaced but the transform
    // still installs because magic-context self-folds the content transition. An
    // UNREACHABLE status op proceeds with the check deferred: required transform calls
    // refuse turns until the target becomes reachable, and the background recheck
    // completes the check without requiring a gateway restart.
    // The attach probe + guidance smoke bind throwaway sessions on the transform route.
    // magic-context's route.open REJECTS a nonexistent project_root, so the probes bind
    // to the module's state_dir (always present) rather than an empty path — an empty
    // project_root makes route.open fail `invalid_project_root`, which would silently
    // leave the epoch check deferred and guidance OFF. The real per-session guidance
    // freeze uses the actual request's project_root and is unaffected.
    let probe_root = config.state_dir.clone();
    let attach = fetch_and_classify_status(&consumer, target, &probe_root).await;
    match &attach {
        // STRUCTURAL: magic-context answered but with a format this build cannot reason
        // about (unparseable / incomplete epochs) — the binaries disagree on the
        // vocabulary. Do not install the transform: transform_required refuses turns
        // rather than forwarding unmanaged history.
        AttachCheck::Structural(reason) => {
            return Err(InstallFailure::structural_attach(reason, attach.clone()));
        }
        // UNREACHABLE: no terminal response was observed (magic-context not up yet /
        // transport down) — the NORMAL boot condition under lazy route binding +
        // supervision start-order skew, NOT an incompatibility. PROCEED (install the
        // transform); if magic-context never comes up the transform's own calls refuse
        // turns, and the deferred check disables the pipeline on incompatibility.
        AttachCheck::Unreachable(reason) => {
            tracing::info!(
                target: "attach",
                "status unreachable at boot (transform ENABLED, epoch check deferred): {reason}"
            );
        }
        AttachCheck::Ok | AttachCheck::ValueSkew(_) => {}
    }
    // One guidance cache, shared: the transform reads its frozen `g` member when it
    // builds the render_config, and the proxy forward path reads the SAME frozen block
    // to append. One request-local resolve supplies both, or the render identity and
    // provider-bound bytes could disagree and bust the cache.
    // The guidance cache binds every guidance.get to a STABLE existing root (the
    // module's state_dir) rather than the wire request's transient project_root — see
    // GuidanceCache::bind_root. magic-context confirmed guidance.get is purely
    // (session_id, variant) keyed and a state_dir-rooted bind mints no durable state on
    // its side.
    let guidance_freezes = thalamus_core::guidance::GuidanceFreezes::from_shared(
        mids.shared_store(),
    )
    .map_err(|error| InstallFailure {
        leg: ValueLeg::StoreBootFailed,
        message: format!("open guidance freeze store: {error:?}"),
        attach_check: None,
    })?;
    let guidance_cache = Arc::new(GuidanceCache::new(
        Arc::clone(&consumer),
        target.to_string(),
        HARNESS_CLAUDE_CODE,
        config.state_dir.to_string_lossy().to_string(),
        guidance_freezes,
    ));
    // Deploy-gate smoke: guidance append activates only when magic-context honors the
    // `variant` field (the two variants differ) AND the reduce-less variant is coherent
    // (contains neither `ctx_reduce` nor the section-sign `§` marker). On a smoke
    // failure, neither the transform's guidance hash nor the provider-bound request
    // may claim to carry guidance. The module loop retries the smoke; configured
    // turns advertising ctx_reduce are refused until full guidance is usable.
    let smoke = run_guidance_smoke(&guidance_cache).await;
    let reduce_sink = spawn_reduce_sink(
        Arc::clone(&consumer),
        target.to_string(),
        HARNESS_CLAUDE_CODE.to_string(),
        config.state_dir.clone(),
        Arc::clone(&reduce_stats),
    );

    // The transform reads token-pressure under the resolved conversation key, so it
    // shares the same usage store the proxy records responses into. The proxy resolves
    // one guidance hash-and-block pair and passes the hash through TransformInput.
    // Descent reporting shares the module's leased handle, so a replacement and the
    // record of it live in one database and one lease. A store that will not open leaves
    // descent off entirely rather than half-armed: the far side then starts each replaced
    // conversation fresh, which loses history but never carries it across a replacement
    // nobody explained.
    let descent_edges = match DescentEdgeStore::from_shared(mids.shared_store()) {
        Ok(edges) => Some(Arc::new(edges)),
        Err(error) => {
            tracing::warn!(
                target: "transform",
                "descent edge store unavailable (lineage descent OFF, value leg intact): {error:?}"
            );
            None
        }
    };
    // Messages sent into running Claude Code conversations wait in the same leased store,
    // and the plugin collects them through the pipeline the cut endpoint is served from. A
    // ledger that will not open leaves steering off: the steer endpoints then answer that
    // it is not installed, and the transform runs as before.
    let steer_ledger = match thalamus_core::SteerLedger::from_shared(mids.shared_store()) {
        Ok(ledger) => Some(Arc::new(ledger)),
        Err(error) => {
            tracing::warn!(
                target: "transform",
                "steer ledger unavailable (steering OFF, value leg intact): {error:?}"
            );
            None
        }
    };
    let expected_bundle = read_step_bundle(config).map_err(|message| InstallFailure {
        leg: ValueLeg::StepBundleInvalid,
        message,
        attach_check: Some(attach.clone()),
    })?;
    let lane = StepLane::new(cc_step_lane::StepLaneConfig {
        reduce_stats,
        transport: Arc::clone(&consumer) as Arc<dyn step_contract::StepTransport>,
        module_id: target.to_string(),
        mids,
        usage_store,
        commands: CommandIntegration {
            commands,
            wake: command_wake,
            response_observations,
        },
        expected_bundle,
        budgets: cc_step_lane::Budgets::default(),
    })
    .map_err(|message| InstallFailure {
        leg: ValueLeg::StoreBootFailed,
        message: format!("open the step ledger: {message}"),
        attach_check: Some(attach.clone()),
    })?;
    let mut transform = lane;
    if let Some(edges) = descent_edges {
        transform = transform.with_descent(compaction_observations, edges);
    }
    // Capture the deadline-trip counters before boxing the transform behind
    // `dyn Transform` (proxy.status surfaces them alongside the pipeline stats).
    let deadline_stats = transform.deadline_stats();
    let ttl_stats = transform.ttl_stats();
    let step_stats = transform.step_stats();
    #[cfg(feature = "replay-harness")]
    {
        *replay_lane.lock().unwrap() = Some(transform.clone());
    }
    let mut pipeline = TransformPipeline::new(Box::new(transform));
    if let Some(ledger) = steer_ledger {
        pipeline = pipeline.with_steer_ledger(ledger);
    }
    Ok((
        pipeline,
        deadline_stats,
        ttl_stats,
        step_stats,
        guidance_cache,
        smoke,
        reduce_sink,
        attach,
        consumer,
    ))
}

/// Read the operator-selected capability bundle named by `AIPROXY_CC_STEP_BUNDLE`.
/// It is configuration, not a value this build invents: attachment compares the whole
/// bundle with both role descriptions and refuses any difference.
fn read_step_bundle(
    config: &ModuleConfig,
) -> Result<cortexkit_role_step_transform_provider::claude_code::ClaudeCodeCapabilities, String> {
    let path = config
        .step_bundle
        .as_ref()
        .ok_or("AIPROXY_CC_STEP_BUNDLE is not set; the step lane cannot attach")?;
    let bytes = std::fs::read(path)
        .map_err(|error| format!("read step bundle {}: {error}", path.display()))?;
    let bundle: cortexkit_role_step_transform_provider::claude_code::ClaudeCodeCapabilities =
        serde_json::from_slice(&bytes)
            .map_err(|error| format!("parse step bundle {}: {error}", path.display()))?;
    bundle
        .validate()
        .map_err(|error| format!("step bundle {}: invalid {}", path.display(), error.field))?;
    Ok(bundle)
}

fn log_attach_check(check: &AttachCheck) {
    match check {
        AttachCheck::ValueSkew(diffs) => tracing::warn!(
            target: "attach",
            "epoch value-skew (transform ENABLED, rebuild due): {diffs}"
        ),
        AttachCheck::Ok => tracing::info!(
            target: "attach",
            "epoch check ok (profile={} tagger={} memory_render={} compartment_render={})",
            attach_check::PROFILE_EPOCH,
            attach_check::EXPECTED_TAGGER_EPOCH,
            attach_check::MEMORY_RENDER_EPOCH,
            attach_check::COMPARTMENT_RENDER_EPOCH,
        ),
        AttachCheck::Unreachable(_) | AttachCheck::Structural(_) => {}
    }
}

/// Owns a deferred startup probe; dropping the module loop cancels it even
/// while a status call is in flight. This is a task handle, not a health latch.
struct AttachRecheckTask(Option<tokio::task::JoinHandle<()>>);

impl Drop for AttachRecheckTask {
    fn drop(&mut self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}

/// Finish the compatibility check when Magic Context outlives the startup retry
/// budget (notably while opening its store after a reboot). Only an unreachable
/// startup result spawns a task, and that single task retries sequentially until
/// the first answer; an outage must not become an unchecked process-lifetime verdict.
/// `rechecks` counts these probe batches, not the bounded RPC retries inside each.
/// A late structural answer revokes the shared pipeline before publishing the
/// verdict. Already-admitted requests own an Arc and may finish, but subsequent
/// turns see no pipeline and transform_required refuses them without raw forwarding.
fn spawn_attach_recheck<F, Fut>(
    initial: &AttachCheck,
    status: Arc<StatusView>,
    pipeline_slot: PipelineSlot,
    mut fetch: F,
) -> AttachRecheckTask
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = AttachCheck> + Send,
{
    if !matches!(initial, AttachCheck::Unreachable(_)) {
        return AttachRecheckTask(None);
    }
    AttachRecheckTask(Some(tokio::spawn(async move {
        let started = tokio::time::Instant::now();
        loop {
            tokio::time::sleep(startup_recheck_delay(started)).await;
            status.count_attach_recheck();
            let check = fetch().await;
            if let AttachCheck::Structural(reason) = &check {
                // Readers only clone the Arc under this lock; removing the published
                // handle does not destroy a pipeline still owned by an in-flight turn.
                *pipeline_slot
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                status.record_install_failure(InstallFailure::structural_attach(
                    reason,
                    check.clone(),
                ));
            } else {
                status.set_attach_epoch_check(check.clone());
                log_attach_check(&check);
            }
            if !matches!(check, AttachCheck::Unreachable(_)) {
                break;
            }
        }
    })))
}

fn startup_recheck_delay(started: tokio::time::Instant) -> std::time::Duration {
    if started.elapsed() < std::time::Duration::from_secs(60) {
        std::time::Duration::from_secs(5)
    } else {
        std::time::Duration::from_secs(30)
    }
}

/// Retry the two-variant guidance check every 5 seconds for the first minute, then
/// every 30 seconds, like the epoch check. The module loop owns and cancels the task.
/// The smoke exposes no explicit terminal error code, so every failure is retried.
/// Turns advertising ctx_reduce remain refused until usable guidance is published.
fn spawn_guidance_recheck<F, Fut>(
    initial: &GuidanceSmoke,
    status: Arc<StatusView>,
    guidance_slot: GuidanceSlot,
    provider: Arc<dyn GuidanceProvider>,
    mut fetch: F,
) -> AttachRecheckTask
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = GuidanceSmoke> + Send,
{
    if matches!(initial, GuidanceSmoke::Pass) {
        return AttachRecheckTask(None);
    }
    AttachRecheckTask(Some(tokio::spawn(async move {
        let started = tokio::time::Instant::now();
        loop {
            tokio::time::sleep(startup_recheck_delay(started)).await;
            status.count_guidance_retry();
            let check = fetch().await;
            if matches!(check, GuidanceSmoke::Pass) {
                *guidance_slot
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(provider);
                status.set_guidance_smoke(check);
                break;
            }
            status.set_guidance_smoke(check);
        }
    })))
}

/// Run the deploy-gate guidance smoke: fetch BOTH the `full` and `no_reduce` variants
/// and classify them (the variants must differ; the reduce-less variant must contain
/// neither `ctx_reduce` nor the section-sign `§` marker). A fetch failure on either
/// variant keeps guidance off until a retry passes. Configured turns needing full
/// guidance are refused meanwhile. Uses a fixed probe session — the content is profile-level, not
/// session-specific.
async fn run_guidance_smoke(guidance: &GuidanceCache) -> GuidanceSmoke {
    // The smoke uses a fixed probe session and the cache's own stable bind_root (set at
    // construction to state_dir), so it exercises the EXACT bind params the real freeze
    // uses — making smoke-pass genuinely predictive of freeze-success.
    let session = "thalamus-guidance-smoke";
    let full = guidance.fetch_variant_raw(session, "full").await;
    let no_reduce = guidance
        .fetch_variant_raw(session, guidance_client::DEFAULT_VARIANT)
        .await;
    match (full, no_reduce) {
        (Some(f), Some(nr)) => guidance_client::classify_guidance_smoke(&f, &nr),
        _ => GuidanceSmoke::Fail("a guidance variant fetch failed".to_string()),
    }
}

/// The error codes that mean magic-context cannot understand this build's request at all.
///
/// Enumerated from its source rather than guessed: these are the answers it gives when the
/// REQUEST SHAPE is unusable, which no amount of waiting changes. Every other code it can
/// return describes a condition that clears -- a store still opening, a resolver not warm,
/// a route needing a rebind, contention on a commit.
const STRUCTURAL_ATTACH_CODES: &[&str] = &[
    "unrecognized_request_shape",
    "facade_envelope_not_supported",
    "unknown_serializer_profile",
    "invalid_params",
    "bad_request",
];

/// Decide whether an error answering the status op means the two builds are incompatible.
///
/// The distinction is not "did the target answer" but "CAN THIS CONDITION CLEAR". An
/// answered ERROR frame is usually the module speaking fluently about something temporary:
/// at boot it says its store is not open yet, and that resolves in seconds. Treating any
/// answered error as incompatibility disables the transform for the whole process over a
/// startup race -- which happened here, and cost a boot that would have forwarded every
/// turn unmanaged.
///
/// Unknown codes are deliberately NOT structural. A code added on the far side later must
/// not silently become process-lifetime raw forwarding; and the two mistakes are not
/// symmetric. Calling a real incompatibility temporary produces refused turns on every
/// pass, which is loud and recoverable. Calling a temporary condition permanent produces a
/// gateway that looks healthy and quietly stops managing context.
fn structural_attach_call_error(error: &CallError) -> Option<String> {
    match error {
        CallError::Module(body) if STRUCTURAL_ATTACH_CODES.contains(&body.code.as_str()) => {
            Some(format!(
                "status op returned ERROR frame {}: {}",
                body.code, body.message
            ))
        }
        CallError::Module(_)
        | CallError::NotSent(_)
        | CallError::OutcomeUnknown(_)
        | CallError::SubscriptionBackpressure(_)
        | CallError::StaleRouteHandle(_) => None,
        // Capability-resolution failures come only from the SDK's provider resolver,
        // which this probe does not use: it names its target module directly. Should one
        // ever arrive it says nothing about whether this build can talk to the peer, so it
        // stays clearable like every other code this classifier does not recognise.
        CallError::CapabilityUnprovided { .. }
        | CallError::CapabilityAmbiguous { .. }
        | CallError::InvalidCapabilityIdentifier { .. } => None,
    }
}

/// Fetch magic-context's `status` op on the bound ToolProvider route and classify its
/// epochs against this build's pins. A transport failure (magic-context not up yet) is
/// UNREACHABLE (proceed, don't disable — the normal boot condition), distinct from a
/// STRUCTURAL answer (magic-context replied with a format we cannot parse → disable).
/// The probe is retried a bounded number of times so the epoch check still runs when
/// magic-context is reachable-but-slow at boot, without blocking startup indefinitely.
/// The bind identity is a compatibility probe, not a real conversation, so it uses a
/// fixed sentinel session — the status op does not consult the binding.
async fn fetch_and_classify_status(
    consumer: &Arc<SubcConsumer>,
    target: &str,
    probe_root: &std::path::Path,
) -> AttachCheck {
    const ATTACH_STATUS_RETRIES: usize = 5;
    const ATTACH_STATUS_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(500);
    let body = match serde_json::to_vec(&json!({ "kind": "status" })) {
        Ok(b) => b,
        // An encode failure is a local bug, not a magic-context outage → structural.
        Err(e) => return AttachCheck::Structural(format!("encode status request: {e}")),
    };
    let route_target = RouteTarget::ToolProvider {
        module_id: target.to_string(),
    };
    let mut last_err = String::new();
    for attempt in 0..ATTACH_STATUS_RETRIES {
        let identity = BindIdentity::new(
            probe_root.to_path_buf(),
            HARNESS_CLAUDE_CODE.to_string(),
            "thalamus-attach-probe".to_string(),
        );
        match consumer
            .call(
                route_target.clone(),
                identity,
                body.clone(),
                CallOptions::default(),
            )
            .await
        {
            // magic-context ANSWERED → classify the epochs (Ok / ValueSkew / Structural).
            Ok(resp) => return attach_check::classify_status(&resp),
            Err(e) => {
                if let Some(reason) = structural_attach_call_error(&e) {
                    return AttachCheck::Structural(reason);
                }
                last_err = e.to_string();
                if attempt + 1 < ATTACH_STATUS_RETRIES {
                    tokio::time::sleep(ATTACH_STATUS_RETRY_DELAY).await;
                }
            }
        }
    }
    // Never answered within the retry budget → treat as not-up-yet, PROCEED.
    AttachCheck::Unreachable(format!(
        "status op unreachable after {ATTACH_STATUS_RETRIES} attempts: {last_err}"
    ))
}

async fn drain_writer<W>(write_half: W, mut rx: mpsc::Receiver<Frame>) -> Result<(), ModuleError>
where
    W: AsyncWrite + Unpin,
{
    let mut writer = BufWriter::new(write_half);
    while let Some(frame) = rx.recv().await {
        write_frame(&mut writer, &frame)
            .await
            .map_err(|e| ModuleError::Message(e.to_string()))?;
        while let Ok(frame) = rx.try_recv() {
            write_frame(&mut writer, &frame)
                .await
                .map_err(|e| ModuleError::Message(e.to_string()))?;
        }
        writer
            .flush()
            .await
            .map_err(|e| ModuleError::Message(e.to_string()))?;
    }
    writer
        .flush()
        .await
        .map_err(|e| ModuleError::Message(e.to_string()))?;
    Ok(())
}

async fn send_hello(
    writer: &mpsc::Sender<Frame>,
    config: &ModuleConfig,
    launch_nonce: Option<&subc_os::LaunchNonce>,
) -> Result<(), ModuleError> {
    let body = serde_json::to_vec(&ModuleHelloBody {
        manifest: manifest(&config.module_id, launch_nonce.map(|nonce| nonce.source())),
        protocol_ver: PROTOCOL_VERSION,
        // Advertise the health.check op so the daemon supervises this module's
        // liveness; the handler reports durable state health (see StatusView::health).
        control_ops: Some(vec![
            subc_protocol::session::MODULE_CONTROL_OP_HEALTH_CHECK.to_string()
        ]),
        launch_nonce: launch_nonce.map(|nonce| nonce.value().to_owned()),
    })
    .map_err(ModuleError::Json)?;
    // Channel-0 control frames carry the reserved epoch 0 (wire v2 §3.1).
    let frame = Frame::build(FrameType::Hello, control_flags(), 0, 0, HELLO_CORR, body)
        .map_err(|e| ModuleError::Message(e.to_string()))?;
    send(writer, frame).await
}

async fn expect_hello_ack_bounded<R>(
    reader: &mut R,
    writer_done: &mut oneshot::Receiver<Result<(), String>>,
    timeout: std::time::Duration,
) -> Result<ModuleHelloAckBody, ModuleError>
where
    R: AsyncRead + Unpin,
{
    tokio::select! {
        result = tokio::time::timeout(timeout, expect_hello_ack(reader)) => match result {
            Ok(ack) => ack,
            Err(_) => Err(ModuleError::Message(format!(
                "timed out waiting for HELLO_ACK after {}s",
                timeout.as_secs()
            ))),
        },
        writer_result = &mut *writer_done => match writer_result {
            Ok(Ok(())) => Err(ModuleError::Message("writer stopped before HELLO_ACK".into())),
            Ok(Err(err)) => Err(ModuleError::Message(format!(
                "writer failed before HELLO_ACK: {err}"
            ))),
            Err(_) => Err(ModuleError::Message(
                "writer completion signal closed before HELLO_ACK".into(),
            )),
        },
    }
}

async fn expect_hello_ack<R>(reader: &mut R) -> Result<ModuleHelloAckBody, ModuleError>
where
    R: AsyncRead + Unpin,
{
    let frame = read_frame(reader)
        .await
        .map_err(|e| ModuleError::Message(e.to_string()))?
        .ok_or_else(|| ModuleError::Message("connection closed before HELLO_ACK".into()))?;
    match frame.header.ty {
        FrameType::HelloAck => serde_json::from_slice(&frame.body).map_err(ModuleError::Json),
        FrameType::Error => {
            let body =
                serde_json::from_slice::<ErrorBody>(&frame.body).map_err(ModuleError::Json)?;
            Err(ModuleError::Message(format!(
                "subc rejected HELLO: {} — {}",
                body.code, body.message
            )))
        }
        ty => Err(ModuleError::Message(format!(
            "unexpected frame {ty:?} awaiting HELLO_ACK"
        ))),
    }
}

/// Returns `Ok(false)` to stop the loop (graceful goodbye / EOF).
async fn handle_frame(
    frame: Frame,
    writer: &mpsc::Sender<Frame>,
    status: &Arc<StatusView>,
) -> Result<bool, ModuleError> {
    match frame.header.ty {
        FrameType::Ping if frame.header.channel == 0 => {
            let pong = Frame::build_with_version(
                frame.header.ver,
                FrameType::Pong,
                frame.header.flags,
                0,
                frame.header.epoch,
                frame.header.corr,
                Vec::new(),
            )
            .map_err(|e| ModuleError::Message(e.to_string()))?;
            send(writer, pong).await?;
            Ok(true)
        }
        FrameType::Goodbye if frame.header.channel == 0 => Ok(false),
        FrameType::Goodbye => {
            runner_read::unbind(
                &mut status.management_callers().role_bindings,
                frame.header.channel,
            );
            status
                .management_callers()
                .principals
                .retain(|(channel, _), _| *channel != frame.header.channel);
            status
                .management_callers()
                .routes
                .remove(&frame.header.channel);
            Ok(true)
        }
        FrameType::Request if frame.header.channel == 0 => {
            handle_control_request(frame, writer, status).await?;
            Ok(true)
        }
        FrameType::Request => {
            let binding = status
                .management_callers()
                .role_bindings
                .get(frame.header.channel, frame.header.epoch);
            if let Some(binding) = binding {
                let runner = status
                    .runner_read
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                let writer = writer.clone();
                tokio::task::spawn_blocking(move || {
                    if let Ok(reply) = runner_read::handle(&binding, runner.as_deref(), &frame) {
                        let _ = writer.blocking_send(reply);
                    }
                });
                return Ok(true);
            }
            // Attribute before spawning so a later rebind or GOODBYE cannot relabel it.
            let body = serde_json::from_slice::<serde_json::Value>(&frame.body).ok();
            let method = body
                .as_ref()
                .and_then(|body| body.get("method"))
                .and_then(serde_json::Value::as_str);
            status
                .management_callers()
                .record(frame.header.channel, method);
            let principal = status
                .management_callers()
                .principals
                .get(&(frame.header.channel, frame.header.epoch))
                .cloned();
            let writer = writer.clone();
            let status = Arc::clone(status);
            tokio::spawn(async move {
                let _ =
                    handle_status_request_with_principal(frame, &writer, &status, principal).await;
            });
            Ok(true)
        }
        _ => Ok(true),
    }
}

async fn handle_control_request(
    frame: Frame,
    writer: &mpsc::Sender<Frame>,
    status: &Arc<StatusView>,
) -> Result<(), ModuleError> {
    let request = serde_json::from_slice::<serde_json::Value>(&frame.body).and_then(|mut body| {
        if body.get("op").and_then(serde_json::Value::as_str) == Some("route.bind") {
            // This machine-global surface grants no authority from a scope stamp.
            // Ignore only that opaque metadata so newer scope attributes cannot
            // reject a bind; all other bind fields retain protocol validation.
            if let Some(object) = body.as_object_mut() {
                object.remove("scope");
            }
        }
        serde_json::from_value::<ModuleControlRequest>(body)
    });
    let request = match request {
        Ok(request) => request,
        Err(error) => {
            return send_route_error(
                writer,
                frame.header.ver,
                frame.header.channel,
                frame.header.epoch,
                frame.header.corr,
                "invalid_request",
                &format!("cannot decode control request: {error}"),
            )
            .await;
        }
    };
    runner_read::bind(&mut status.management_callers().role_bindings, &request);
    let body = match request {
        ModuleControlRequest::RouteBind {
            route_channel,
            principal,
            epoch,
            ..
        } => {
            let mut callers = status.management_callers();
            callers
                .principals
                .retain(|(channel, _), _| *channel != route_channel);
            if let Some(principal) = principal.clone() {
                callers.principals.insert((route_channel, epoch), principal);
            }
            drop(callers);
            status
                .management_callers()
                .routes
                .insert(route_channel, principal_label(principal.as_ref()));
            // The proxy status surface is machine-global: accept every bind.
            serde_json::to_vec(&ModuleControlResponse::RouteBindAck {})
                .map_err(ModuleError::Json)?
        }
        ModuleControlRequest::HealthCheck {} => {
            // The daemon polls this to supervise liveness. StatusView::health maps a
            // dead MID store to Degraded (never Failing, so supervision never takes
            // the still-serving proxy down); the full snapshot rides `metrics`.
            let (health, detail) = status.health();
            serde_json::to_vec(&ModuleControlResponse::HealthCheck {
                status: health,
                detail,
                metrics: Some(status.snapshot()),
            })
            .map_err(ModuleError::Json)?
        }
    };
    let response = Frame::build_with_version(
        frame.header.ver,
        FrameType::Response,
        control_flags(),
        0,
        frame.header.epoch,
        frame.header.corr,
        body,
    )
    .map_err(|e| ModuleError::Message(e.to_string()))?;
    send(writer, response).await
}

/// A management request body: `{ "method": "<op>", "params"?: { ... } }`. Covers both
/// `proxy.status` (no params) and `session.resolve` (`{ instance_token, tool_use_id? }`).
#[derive(Debug, Deserialize)]
struct StatusRequest {
    method: String,
    #[serde(default)]
    params: serde_json::Value,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EnqueueParams {
    instance_token: String,
    command: String,
    #[serde(default)]
    keep: Option<i64>,
}

#[derive(Debug)]
struct ManagementError {
    code: &'static str,
    message: String,
}

fn enqueue_session_command(
    status: &StatusView,
    params: serde_json::Value,
) -> Result<serde_json::Value, ManagementError> {
    let params: EnqueueParams =
        serde_json::from_value(params).map_err(|error| ManagementError {
            code: "invalid_request",
            message: format!("invalid session.command.enqueue params: {error}"),
        })?;
    if !thalamus_core::is_valid_instance_token(&params.instance_token) {
        return Err(ManagementError {
            code: "invalid_request",
            message: "instance_token is invalid".into(),
        });
    }
    if params.command != "wrapup" {
        return Err(ManagementError {
            code: "invalid_request",
            message: "command must be 'wrapup'".into(),
        });
    }
    let requested_keep = params.keep.unwrap_or(20);
    let keep = requested_keep.clamp(5, 100);
    let clamped = keep != requested_keep;
    let counter = thalamus_core::atomic_try_update(
        &status.command_id_counter,
        Ordering::SeqCst,
        Ordering::SeqCst,
        |value| value.checked_add(1),
    )
    .map_err(|_| ManagementError {
        code: "store_unavailable",
        message: "command identifier space exhausted".into(),
    })?;
    let command_id = format!("cmd-{}-{counter}", status.ingress_allocator.boot_id());
    debug_assert!(thalamus_core::is_valid_instance_token(&command_id));

    let store = status
        .command_store
        .lock()
        .ok()
        .and_then(|slot| slot.clone())
        .ok_or_else(|| ManagementError {
            code: "store_unavailable",
            message: "deferred command store is unavailable".into(),
        })?;
    let result = store
        .enqueue(EnqueueCommand {
            instance_token: params.instance_token,
            command_id,
            keep,
            clamped,
            created_at_ms: now_ms_i64(),
            enqueue_boot_id: status.ingress_allocator.boot_id().to_string(),
            min_request_sequence: status
                .ingress_allocator
                .next_sequence()
                .unwrap_or(MAX_REQUEST_SEQUENCE),
        })
        .map_err(|error| match error {
            CommandStoreError::QueueFull => ManagementError {
                code: "command_queue_full",
                message: "deferred command queue is full".into(),
            },
            _ => ManagementError {
                code: "store_unavailable",
                message: "deferred command store is unavailable".into(),
            },
        })?;
    Ok(json!({
        "status": if result.queued { "queued" } else { "already_queued" },
        "command_id": result.command_id,
        "command": "wrapup",
        "keep": result.keep,
        "clamped": result.clamped,
        "expires_at_ms": result.expires_at_ms,
    }))
}

async fn handle_status_request_with_principal(
    frame: Frame,
    writer: &mpsc::Sender<Frame>,
    status: &Arc<StatusView>,
    principal: Option<Principal>,
) -> Result<(), ModuleError> {
    let channel = frame.header.channel;
    // Replies ride the SAME binding as the request: echo the request frame's
    // epoch so the daemon's per-slot validation forwards them (wire v2 §3.3).
    let epoch = frame.header.epoch;
    let corr = frame.header.corr;
    let ver = frame.header.ver;

    let request: StatusRequest = match serde_json::from_slice(&frame.body) {
        Ok(r) => r,
        Err(e) => {
            return send_route_error(
                writer,
                ver,
                channel,
                epoch,
                corr,
                "invalid_request",
                &format!("status request body not decodable: {e}"),
            )
            .await;
        }
    };

    let result = match request.method.as_str() {
        #[cfg(feature = "replay-harness")]
        "replay.mc_session_status" => {
            let lineage_id = match request.params.get("lineage_id").and_then(|v| v.as_str()) {
                Some(id) if !id.is_empty() => id,
                _ => {
                    return send_route_error(
                        writer,
                        ver,
                        channel,
                        epoch,
                        corr,
                        "invalid_request",
                        "replay.mc_session_status requires a string 'lineage_id' param",
                    )
                    .await;
                }
            };
            let lane = status.replay_lane.lock().unwrap().clone();
            let reply = match lane {
                Some(lane) => lane.replay_mc_session_status(lineage_id).await,
                None => Err(ManagementError {
                    code: "lineage_unknown",
                    message: "step lane is not installed".into(),
                }),
            };
            let (provider_session, mc) = match reply {
                Ok(reply) => reply,
                Err(error) => {
                    return send_route_error(
                        writer,
                        ver,
                        channel,
                        epoch,
                        corr,
                        error.code,
                        &error.message,
                    )
                    .await
                }
            };
            // Preserve MC's JSON bytes inside the envelope, including whitespace.
            let mut body = b"{\"provider_session\":".to_vec();
            body.extend(serde_json::to_vec(&provider_session).map_err(ModuleError::Json)?);
            body.extend_from_slice(b",\"mc\":");
            body.extend(mc);
            body.push(b'}');
            let response = Frame::build_with_version(
                ver,
                FrameType::Response,
                Flags::new(false, Priority::Interactive, false),
                channel,
                epoch,
                corr,
                body,
            )
            .map_err(|e| ModuleError::Message(e.to_string()))?;
            return send(writer, response).await;
        }
        method if upstream_credential::gateway::OPS.contains(&method) => {
            let gateway = status.credentials.read().ok().and_then(|slot| slot.clone());
            match upstream_credential::gateway::manage(
                gateway,
                principal.as_ref(),
                method,
                request.params,
            )
            .await
            {
                Ok(value) => value,
                Err(code) => {
                    return send_route_error(writer, ver, channel, epoch, corr, code, code).await
                }
            }
        }
        PROXY_STATUS_OP => {
            let mut snapshot = status.snapshot();
            let client = status
                .codex_client
                .read()
                .ok()
                .and_then(|slot| slot.clone());
            snapshot["codex"]["status"] = match client {
                Some(client) => client.status().await,
                None => serde_json::Value::Null,
            };
            snapshot
        }
        SESSION_RESOLVE_OP => {
            // Only a request that names a tool call gets the new answer shape; every
            // other caller keeps the original `session_id` answer unchanged.
            let reply = match request.params.get("tool_use_id") {
                None | Some(serde_json::Value::Null) => resolve_session(status, &request.params),
                Some(_) => {
                    resolve_tool_use_session(status, &request.params, TOOL_USE_RESOLVE_WAIT).await
                }
            };
            match reply {
                Ok(v) => v,
                Err(msg) => {
                    return send_route_error(
                        writer,
                        ver,
                        channel,
                        epoch,
                        corr,
                        "invalid_request",
                        &msg,
                    )
                    .await;
                }
            }
        }
        SESSION_COMMAND_ENQUEUE_OP => match enqueue_session_command(status, request.params) {
            Ok(value) => value,
            Err(error) => {
                return send_route_error(
                    writer,
                    ver,
                    channel,
                    epoch,
                    corr,
                    error.code,
                    &error.message,
                )
                .await;
            }
        },
        other => {
            return send_route_error(
                writer,
                ver,
                channel,
                epoch,
                corr,
                "unknown_method",
                &format!(
                    "unknown method '{other}', expected '{PROXY_STATUS_OP}', '{SESSION_RESOLVE_OP}', or '{SESSION_COMMAND_ENQUEUE_OP}'"
                ),
            )
            .await;
        }
    };

    let body = serde_json::to_vec(&json!({ "result": result })).map_err(ModuleError::Json)?;
    let response = Frame::build_with_version(
        ver,
        FrameType::Response,
        Flags::new(false, Priority::Interactive, false),
        channel,
        epoch,
        corr,
        body,
    )
    .map_err(|e| ModuleError::Message(e.to_string()))?;
    send(writer, response).await
}

/// Handle `session.resolve { instance_token } → { session_id, last_traffic_ms } |
/// { session_id: null }`. Exact-match, read-only: returns the parent conversation key
/// the instance token's traffic binds under (the value magic-context scopes `ctx_*`
/// on), or a null session for an unknown token (magic-context then surfaces "launch
/// via the ck wrapper"). `session_id` is the field name magic-context expects; its
/// value is the full composite conversation key.
fn resolve_session(
    status: &StatusView,
    params: &serde_json::Value,
) -> Result<serde_json::Value, String> {
    let token = params
        .get("instance_token")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "session.resolve requires a string 'instance_token' param".to_string())?;

    let resolved = status
        .instance_map
        .as_ref()
        .and_then(|map| map.resolve(token));

    Ok(match resolved {
        Some(entry) => json!({
            "session_id": entry.conversation_key,
            "last_traffic_ms": entry.last_traffic_ms,
        }),
        // Unknown token (or no instance map at all) → explicit null, never a guess.
        None => json!({ "session_id": null }),
    })
}

/// Handle `session.resolve { instance_token, tool_use_id } → { session } |
/// { unresolved: true, reason }`. Names the conversation whose provider response asked
/// for the tool call: Claude Code's session id for the head, `<session_id>/<agent_id>`
/// for a subagent (built by `thalamus_core::conversation_session`). The key is
/// `session`, never `session_id`: subc-mcp tells this answer from the instance answer
/// by that key. `reason` is `unknown_tool_use` or `unknown_instance`.
async fn resolve_tool_use_session(
    status: &StatusView,
    params: &serde_json::Value,
    wait: std::time::Duration,
) -> Result<serde_json::Value, String> {
    let token = params
        .get("instance_token")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "session.resolve requires a string 'instance_token' param".to_string())?;
    let tool_use_id = params
        .get("tool_use_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "session.resolve 'tool_use_id' must be a string".to_string())?;
    let resolution = match status.instance_map.as_ref() {
        Some(map) => map.resolve_tool_use(token, tool_use_id, wait).await,
        // No instance map means no Claude Code traffic is tracked at all.
        None => ToolUseResolution::Unresolved(UnresolvedReason::UnknownInstance),
    };
    Ok(match resolution {
        ToolUseResolution::Session(session) => json!({ "session": session }),
        ToolUseResolution::Unresolved(reason) => {
            json!({ "unresolved": true, "reason": reason.as_str() })
        }
    })
}

async fn send_route_error(
    writer: &mpsc::Sender<Frame>,
    ver: u8,
    channel: u16,
    epoch: u32,
    corr: u64,
    code: &str,
    message: &str,
) -> Result<(), ModuleError> {
    let body = serde_json::to_vec(&ErrorBody {
        code: code.to_string(),
        message: message.to_string(),
        detail: None,
    })
    .map_err(ModuleError::Json)?;
    let frame = Frame::build_with_version(
        ver,
        FrameType::Error,
        Flags::new(false, Priority::Interactive, false),
        channel,
        epoch,
        corr,
        body,
    )
    .map_err(|e| ModuleError::Message(e.to_string()))?;
    send(writer, frame).await
}

async fn send(writer: &mpsc::Sender<Frame>, frame: Frame) -> Result<(), ModuleError> {
    writer
        .send(frame)
        .await
        .map_err(|_| ModuleError::Message("egress channel closed".into()))
}

fn control_flags() -> Flags {
    Flags::new(false, Priority::Passive, false)
}

/// The module's capability manifest: a ManagementSurface exposing `proxy.status`.
///
/// Scoped per project and session for route identity. Storage `owns_schema: true`
/// because the module owns its MID and lineage tables in the managed SQLite store.
fn manifest(module_id: &str, nonce_source: Option<subc_os::LaunchNonceSource>) -> ModuleManifest {
    ModuleManifest::builder(module_id, env!("CARGO_PKG_VERSION"))
        .trust_tier(Some(TrustTier::FirstParty))
        .capabilities(Some(subc_protocol::manifest::CapabilityDeclarations {
            provides: vec![cortexkit_role_llm_runner::PROVIDES.into()],
            requires: vec![],
            must_never_reach: vec![],
        }))
        .provides(vec![ProviderRole::ManagementSurface {
            operations: vec![
                ManagementOperation {
                    name: PROXY_STATUS_OP.to_string(),
                    kind: ManagementOperationKind::Query,
                    description: None,
                },
                ManagementOperation {
                    name: SESSION_RESOLVE_OP.to_string(),
                    kind: ManagementOperationKind::Query,
                    description: None,
                },
                ManagementOperation {
                    name: SESSION_COMMAND_ENQUEUE_OP.to_string(),
                    kind: ManagementOperationKind::Mutate,
                    description: None,
                },
                ManagementOperation {
                    name: "instance.register".into(),
                    kind: ManagementOperationKind::Mutate,
                    description: None,
                },
                ManagementOperation {
                    name: "instance.renew".into(),
                    kind: ManagementOperationKind::Mutate,
                    description: None,
                },
                ManagementOperation {
                    name: "instance.admission".into(),
                    kind: ManagementOperationKind::Mutate,
                    description: None,
                },
                ManagementOperation {
                    name: "instance.unregister".into(),
                    kind: ManagementOperationKind::Mutate,
                    description: None,
                },
            ],
            config_schema: json!({ "type": "object" }),
            observability: Vec::new(),
            identity_scope: vec![IdentityScope::Project, IdentityScope::Session],
            // Stated rather than defaulted. This is the delivery every management surface
            // received before the field existed, and the one this module was written for:
            // concurrent requests across channels, FIFO within a channel.
            concurrency: Concurrency::ModuleManaged,
        }])
        .bindings(Some(Bindings {
            storage: StorageBinding {
                kind: StorageKind::Sqlite,
                scope: StorageScope::Project,
                owns_schema: true,
            },
            vault_grants: Vec::new(),
            identity: IdentityBinding {
                requires: Vec::new(),
                optional: Vec::new(),
            },
        }))
        .provenance(Some(manifest_provenance(nonce_source)))
        .build()
}

/// The provenance source for the tree state `build.rs` recorded. A state this code
/// does not know maps to an absent commit, never to a claimed one, and never fails
/// startup.
fn build_git_sha_source(revision: &'static str, state: &str) -> BuildGitShaSource<'static> {
    match state {
        "clean" => BuildGitShaSource::Git {
            revision,
            tree_state: subc_protocol::manifest::GitTreeState::Clean,
        },
        "dirty" => BuildGitShaSource::Git {
            revision,
            tree_state: subc_protocol::manifest::GitTreeState::Dirty,
        },
        "no_git_dir" => BuildGitShaSource::NoGitDir,
        _ => BuildGitShaSource::NeverDerived,
    }
}

/// The single `--version` line. Only a clean tree names a commit; a dirty one says so
/// instead, because its bytes match no commit.
fn version_line(version: &str, revision: &str, state: &str) -> String {
    match state {
        "clean" if revision.len() == 40 => format!("ck-thalamus {version} (commit {revision})"),
        "dirty" => format!("ck-thalamus {version} (dirty)"),
        _ => format!("ck-thalamus {version} (commit unknown)"),
    }
}

/// Build facts this binary declares in its manifest.
///
/// The helper fills `wire_crate_version` from the subc-protocol crate actually linked
/// in, so the version the daemon's census reads cannot drift from the code that speaks
/// the wire. The commit comes from `build.rs`: a clean tree declares it; a dirty tree
/// omits it with the absence reason `declined_dirty`; and when git could not report the
/// tree state, it is omitted with the reason `tree_state_unknown`, because the commit was
/// read but whether the bytes match it was not established.
fn manifest_provenance(nonce_source: Option<subc_os::LaunchNonceSource>) -> ManifestProvenance {
    let source = build_git_sha_source(
        env!("CK_THALAMUS_BUILD_GIT_SHA"),
        env!("CK_THALAMUS_BUILD_TREE_STATE"),
    );
    let mut provenance = build_provenance_from_source(source, None, None)
        .expect("build script emits a valid revision");
    if env!("CK_THALAMUS_BUILD_TREE_STATE") == "unknown" {
        provenance.build_git_sha_absence_reason = Some(
            subc_protocol::manifest::BuildGitShaAbsenceReason::ForwardCompatibleUnknown(
                "tree_state_unknown".to_string(),
            ),
        );
    }
    provenance.with_launch_nonce_source(
        nonce_source.map(|source| {
            subc_protocol::manifest::LaunchNonceSource::from_wire_name(source.as_str())
        }),
    )
}

/// The connection file, or an error naming what was wrong with the arguments.
///
/// Anything unrecognised is refused rather than ignored. This binary takes exactly one
/// argument, so a second one means the invocation is not what its author thought: a typo,
/// a flag carried over from a different tool, an option that used to exist. Skipping it
/// silently would let all three start a gateway — claiming the listener and serving live
/// traffic — while the operator believes they asked for something else entirely.
///
/// Everything is read before the caller opens anything, so a mistaken invocation cannot
/// reach the connection file or the network. Preserve that: it is what makes running this
/// wrongly a safe way to discover how to run it rightly.
fn parse_subc_arg(args: impl IntoIterator<Item = OsString>) -> Result<PathBuf, ModuleError> {
    let mut args = args.into_iter();
    let mut found: Option<PathBuf> = None;
    while let Some(arg) = args.next() {
        if arg == "--subc" {
            let value = args
                .next()
                .ok_or_else(|| ModuleError::Message("--subc requires a value".into()))?;
            found = Some(PathBuf::from(value));
            continue;
        }
        if let Some(raw) = arg.to_str().and_then(|a| a.strip_prefix("--subc=")) {
            if raw.is_empty() {
                return Err(ModuleError::Message("--subc= requires a value".into()));
            }
            found = Some(PathBuf::from(raw));
            continue;
        }
        return Err(ModuleError::Message(format!(
            "unrecognised argument {:?}; this binary takes only --subc <connection-file>. \
             Run with --help for the usage.",
            arg.to_string_lossy()
        )));
    }
    found.ok_or_else(|| ModuleError::Message("--subc <connection-file> is required".into()))
}

#[derive(Debug)]
enum ModuleError {
    Message(String),
    Json(serde_json::Error),
}

impl fmt::Display for ModuleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message(m) => write!(f, "{m}"),
            Self::Json(e) => write!(f, "json: {e}"),
        }
    }
}

impl Error for ModuleError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_git_source_and_version_line_cover_all_recorded_states() {
        const SHA: &str = "0123456789abcdef0123456789abcdef01234567";
        assert!(matches!(
            build_git_sha_source(SHA, "clean"),
            BuildGitShaSource::Git {
                tree_state: subc_protocol::manifest::GitTreeState::Clean,
                ..
            }
        ));
        assert!(matches!(
            build_git_sha_source(SHA, "dirty"),
            BuildGitShaSource::Git {
                tree_state: subc_protocol::manifest::GitTreeState::Dirty,
                ..
            }
        ));
        assert_eq!(
            build_git_sha_source("", "no_git_dir"),
            BuildGitShaSource::NoGitDir
        );
        assert_eq!(
            build_git_sha_source("", "unknown"),
            BuildGitShaSource::NeverDerived
        );
        assert_eq!(
            version_line("0.1.0", SHA, "clean"),
            format!("ck-thalamus 0.1.0 (commit {SHA})")
        );
        assert_eq!(
            version_line("0.1.0", SHA, "dirty"),
            "ck-thalamus 0.1.0 (dirty)"
        );
        assert_eq!(
            version_line("0.1.0", "", "no_git_dir"),
            "ck-thalamus 0.1.0 (commit unknown)"
        );
        assert_eq!(
            version_line("0.1.0", "", "unknown"),
            "ck-thalamus 0.1.0 (commit unknown)"
        );
    }

    /// One raw wire frame: the 21-byte header written out byte by byte, then the body.
    ///
    /// Built by hand rather than through `Frame::build` so the encoder cannot normalise
    /// the flags byte on the way out. The question is what the reader does with the byte
    /// a peer actually sends.
    fn raw_frame(frame_type: FrameType, flags: u8, body: &[u8]) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(body.len() as u32).to_le_bytes());
        bytes.push(PROTOCOL_VERSION);
        bytes.push(frame_type as u8);
        bytes.push(flags);
        bytes.extend_from_slice(&7u16.to_le_bytes()); // channel
        bytes.extend_from_slice(&1u32.to_le_bytes()); // epoch
        bytes.extend_from_slice(&42u64.to_le_bytes()); // correlation id
        bytes.extend_from_slice(body);
        bytes
    }

    /// Bit 7 of the flags byte marks a request as a held-open subscription. Peers set it
    /// on subscribe streams, and this module reads every frame from the daemon through
    /// `read_frame`. A reader that still treats the bit as reserved refuses the frame,
    /// and since one refused frame fails the whole connection read, a single subscriber
    /// anywhere would take the gateway's daemon connection down.
    #[tokio::test]
    async fn frame_reader_accepts_the_subscription_flag() {
        const SUBSCRIPTION_BIT: u8 = 0b1000_0000;
        let bytes = raw_frame(FrameType::Request, SUBSCRIPTION_BIT, b"{}");
        let frame = read_frame(&mut bytes.as_slice())
            .await
            .expect("a subscription-flagged frame must decode")
            .expect("one whole frame was supplied");
        assert_eq!(frame.header.flags.0, SUBSCRIPTION_BIT);
        assert!(frame.header.flags.is_subscription());
        assert_eq!(frame.header.corr, 42);
        assert_eq!(frame.body, b"{}");
    }

    /// The flags byte still has values the protocol reserves: priority bits 1-2 set to
    /// `0b11`. Accepting the subscription bit must not have turned the reader into one
    /// that accepts any flags byte at all.
    #[tokio::test]
    async fn frame_reader_still_refuses_a_reserved_priority() {
        const RESERVED_PRIORITY: u8 = 0b0000_0110;
        let bytes = raw_frame(FrameType::Request, RESERVED_PRIORITY, b"{}");
        let error = read_frame(&mut bytes.as_slice())
            .await
            .expect_err("a reserved priority value must be refused");
        assert!(
            matches!(
                error,
                subc_transport::FrameIoError::DecodeHeader(
                    subc_protocol::DecodeError::ReservedPriorityBits {
                        flags: RESERVED_PRIORITY
                    }
                )
            ),
            "unexpected refusal: {error:?}"
        );
    }

    pub(super) fn status_with_storage(storage: Option<StoreBootReport>) -> StatusView {
        let dir = thalamus_core::test_scratch_dir("health");
        StatusView {
            codex_enabled: false,
            codex_route: thalamus_core::proxy::empty_codex_route_slot(),
            codex_client: Default::default(),
            credentials: Arc::new(std::sync::RwLock::new(None)),
            upstream_unavailable_reason: None,
            listen: "127.0.0.1:0".into(),
            bound_addr: "127.0.0.1:0".into(),
            capture_dir: None,
            catalog_failure: None,
            decision_log_path: None,
            decision_log: DecisionLog::disabled(),
            capture: CaptureSink::disabled(),
            state_path: dir.join("failure.json").display().to_string(),
            failure: Arc::new(Mutex::new(FailureSink::open(dir.join("failure.json")))),
            boot_started_at_ms: 0,
            failure_count_at_boot: 0,
            transform_configured: false,
            value_leg: Mutex::new(None),
            value_leg_detail: Mutex::new(None),
            attach_epoch_check: Mutex::new(None),
            guidance_smoke: Mutex::new(None),
            storage: Mutex::new(storage),
            store_guard: Mutex::new(None),
            runner_read: Mutex::new(None),
            mid_latency_stats: Mutex::new(None),
            transform_stats: Mutex::new(None),
            deadline_stats: Mutex::new(None),
            ttl_stats: Mutex::new(None),
            step_stats: Mutex::new(None),
            #[cfg(feature = "replay-harness")]
            replay_lane: Mutex::new(None),
            instance_map: None,
            subagent_parse_miss: Arc::new(AtomicU64::new(0)),
            compaction_seen: Arc::new(AtomicU64::new(0)),
            transcript_reads_before_compaction: Arc::new(AtomicU64::new(0)),
            transcript_reads_after_compaction: Arc::new(AtomicU64::new(0)),
            context_1m_seen: Arc::new(AtomicU64::new(0)),
            reduce_stats: Arc::new(ReduceStats::default()),
            ingress_allocator: Arc::new(IngressAllocator::with_boot_id("test-boot")),
            command_id_counter: AtomicU64::new(0),
            command_store: Mutex::new(None),
            management: Mutex::new(ManagementCallers::default()),
        }
    }

    #[test]
    fn management_principal_labels() {
        assert_eq!(
            principal_label(Some(&Principal::Reserved {
                module_id: "magic-context".into()
            })),
            "reserved:magic-context"
        );
        assert_eq!(
            principal_label(Some(&Principal::Reserved {
                module_id: "prefrontal".into()
            })),
            "reserved:prefrontal"
        );
        assert_eq!(principal_label(Some(&Principal::Direct)), "direct");
        assert_eq!(principal_label(Some(&Principal::Unverified)), "unverified");
        assert_eq!(principal_label(None), "unattested");
    }

    pub(super) async fn management_frame(
        status: &Arc<StatusView>,
        channel: u16,
        body: serde_json::Value,
    ) -> Frame {
        let (writer, mut replies) = mpsc::channel(4);
        let frame = Frame::build_with_version(
            PROTOCOL_VERSION,
            FrameType::Request,
            control_flags(),
            channel,
            17,
            123,
            serde_json::to_vec(&body).unwrap(),
        )
        .unwrap();
        assert!(handle_frame(frame, &writer, status).await.unwrap());
        replies.recv().await.unwrap()
    }

    #[tokio::test]
    async fn codex_proxy_status_includes_only_sanitized_client_metadata() {
        const SENTINEL: &str = "synthetic-g1b-secret-never-record-this";
        struct Listing;
        impl cortexkit_claustrum_client::CredentialGetTarget for Listing {
            fn credential_get<'a>(
                &'a self,
                _: &'a str,
                _: Option<u64>,
                _: bool,
            ) -> cortexkit_claustrum_client::CredentialResolverFuture<
                'a,
                Result<serde_json::Value, cortexkit_claustrum_client::CredentialResolverError>,
            > {
                Box::pin(async { panic!("status must not read secrets") })
            }
            fn credential_list_scoped(
                &self,
            ) -> cortexkit_claustrum_client::CredentialResolverFuture<
                '_,
                Result<serde_json::Value, cortexkit_claustrum_client::CredentialResolverError>,
            > {
                Box::pin(async {
                    Ok(
                        json!({"result":{"credentials":[{"id":"chatgpt-a","account_id":"a","categories":["openai-native"],"type":"oauth","serves":["openai"],"provider_ids":["openai"],"auth_method":"chatgpt","plan_tier":"pro","plan_tier_source":"detected","state":"active","record_version":1,"operations":["read"],"secret_extra":SENTINEL,"refresh_token":SENTINEL}],"view":"test"}}),
                    )
                })
            }
        }
        #[async_trait::async_trait]
        impl upstream_credential::routing::RoutingTransport for Listing {
            async fn call(
                &self,
                _: Vec<u8>,
            ) -> Result<serde_json::Value, thalamus_core::upstream_credential::CredentialError>
            {
                panic!("status must not call routing")
            }
        }
        let root = thalamus_core::test_scratch_dir("codex-status-sanitized");
        let clock = Arc::new(upstream_credential::WallClock);
        let vault = Arc::new(upstream_credential::vault::VaultClient::new(
            Arc::new(
                cortexkit_claustrum_client::ClaustrumCredentialResolver::with_target(
                    Arc::new(Listing),
                    0,
                ),
            ),
            clock.clone(),
            false,
            120000,
        ));
        let routing = Arc::new(
            upstream_credential::routing::RoutingClient::new(
                Arc::new(Listing),
                vault.clone(),
                clock.clone(),
                root.join("bindings.json"),
            )
            .unwrap(),
        );
        let mut view = status_with_storage(None);
        view.codex_enabled = true;
        *view.codex_client.write().unwrap() = Some(Arc::new(
            upstream_credential::policy::CodexClient::new(vault, routing, clock, 120000),
        ));
        let reply = management_frame(&Arc::new(view), 3, json!({"method":"proxy.status"})).await;
        let snapshot: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(snapshot["result"]["codex"]["enabled"], true);
        assert_eq!(snapshot["result"]["codex"]["status"]["roster_size"], 1);
        assert_eq!(
            snapshot["result"]["codex"]["status"]["accounts"][0]["plan_tier"],
            "pro"
        );
        assert!(!String::from_utf8_lossy(&reply.body).contains(SENTINEL));
    }

    #[cfg(not(feature = "replay-harness"))]
    #[tokio::test]
    async fn replay_mc_session_status_is_unknown_without_replay_feature() {
        let status = Arc::new(status_with_storage(None));
        let reply = management_frame(
            &status,
            3,
            json!({
                "method": "replay.mc_session_status", "params": {"lineage_id": "unknown"}
            }),
        )
        .await;
        assert_eq!(reply.header.ty, FrameType::Error);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["code"], "unknown_method");
    }

    #[tokio::test]
    async fn management_counts_bound_unbound_and_unknown_operations() {
        let status = Arc::new(status_with_storage(None));
        for (channel, principal) in [
            (3, json!({"kind": "reserved", "module_id": "magic-context"})),
            (4, json!({"kind": "direct"})),
        ] {
            let reply = management_frame(&status, 0, json!({
                "op": "route.bind", "route_channel": channel, "epoch": 17,
                "target": {"kind": "management_surface", "module_id": "thalamus"},
                "identity": {"project_root": "/tmp/project", "harness": "spoofed", "session": "test"},
                "principal": principal
            })).await;
            assert_eq!(reply.header.ty, FrameType::Response);
        }
        for channel in [3, 3, 4, 5] {
            management_frame(&status, channel, json!({"method": "proxy.status"})).await;
        }
        management_frame(&status, 4, json!({"method": "future.op"})).await;
        let snapshot = status.snapshot();
        assert_eq!(
            snapshot["management_callers"],
            json!({
                "proxy.status": {"reserved:magic-context": 2, "direct": 1, "unbound": 1},
                "future.op": {"direct": 1}
            })
        );
        let sum: u64 = snapshot["management_callers"]
            .as_object()
            .unwrap()
            .values()
            .flat_map(|counts| counts.as_object().unwrap().values())
            .map(|count| count.as_u64().unwrap())
            .sum();
        assert_eq!(snapshot["management_requests"], sum);
        assert_eq!(sum, 5);
        let (writer, _) = mpsc::channel(4);
        let goodbye = Frame::build_with_version(
            PROTOCOL_VERSION,
            FrameType::Goodbye,
            control_flags(),
            3,
            17,
            124,
            vec![],
        )
        .unwrap();
        assert!(handle_frame(goodbye, &writer, &status).await.unwrap());
        management_frame(&status, 3, json!({"method": "proxy.status"})).await;
        assert_eq!(
            status.snapshot()["management_callers"]["proxy.status"]["unbound"],
            2
        );
    }

    #[tokio::test]
    async fn management_denominator_includes_unclassifiable_requests() {
        let status = Arc::new(status_with_storage(None));
        let reply = management_frame(&status, 7, json!({"params": {}})).await;
        assert_eq!(reply.header.ty, FrameType::Error);
        assert_eq!(status.snapshot()["management_requests"], 1);
        assert_eq!(status.snapshot()["management_callers"], json!({}));
    }

    async fn control_reply(body: Vec<u8>) -> Frame {
        let status = Arc::new(status_with_storage(None));
        let (writer, mut replies) = mpsc::channel(4);
        let frame = Frame::build_with_version(
            PROTOCOL_VERSION,
            FrameType::Request,
            control_flags(),
            0,
            17,
            123,
            body,
        )
        .unwrap();
        assert!(handle_frame(frame, &writer, &status).await.unwrap());
        let reply = replies
            .try_recv()
            .expect("control request must receive a reply");
        assert_eq!(reply.header.channel, 0);
        assert_eq!(reply.header.corr, 123);
        assert_eq!(reply.header.epoch, 17);
        assert_eq!(reply.header.ver, PROTOCOL_VERSION);
        reply
    }

    #[tokio::test]
    async fn control_bind_with_unknown_scope_attribute_is_acked() {
        let body = json!({
            "op": "route.bind", "route_channel": 3, "epoch": 17,
            "target": {"kind": "management_surface", "module_id": "thalamus"},
            "identity": {"project_root": "/tmp/project", "harness": "test", "session": "test"},
            "scope": {
                "owner": {"kind": "reserved", "module_id": "prefrontal"},
                "ref": "scope-test", "scope_epoch": 1, "kind": "head",
                "owner_authorized": true,
                "attributes": {"flow_id": "flow-test", "future_attribute": "opaque"}
            }
        });
        let mut known_scope = body.clone();
        known_scope["scope"]["attributes"]
            .as_object_mut()
            .unwrap()
            .remove("future_attribute");
        assert!(serde_json::from_value::<ModuleControlRequest>(known_scope.clone()).is_ok());
        assert!(serde_json::from_value::<ModuleControlRequest>(body.clone()).is_err());
        for bind in [known_scope, body] {
            let reply = control_reply(serde_json::to_vec(&bind).unwrap()).await;
            assert_eq!(reply.header.ty, FrameType::Response);
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&reply.body).unwrap(),
                json!({"op": "route.bind"})
            );
        }
    }

    #[tokio::test]
    async fn control_invalid_json_returns_correlated_error_and_continues() {
        let reply = control_reply(b"not JSON".to_vec()).await;
        assert_eq!(reply.header.ty, FrameType::Error);
        let error: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(error.code, "invalid_request");
        assert!(error.message.starts_with("cannot decode control request:"));
    }

    #[tokio::test]
    async fn control_bind_invalid_checked_field_is_refused() {
        let reply = control_reply(
            serde_json::to_vec(&json!({
                "op": "route.bind", "route_channel": "not a channel", "epoch": 17,
                "target": {"kind": "management_surface", "module_id": "thalamus"},
                "identity": {"project_root": "/tmp/project", "harness": "test", "session": "test"},
                "scope": {"attributes": {"future_attribute": "opaque"}}
            }))
            .unwrap(),
        )
        .await;
        assert_eq!(reply.header.ty, FrameType::Error);
        let error: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(error.code, "invalid_request");
    }

    fn test_config(label: &str) -> ModuleConfig {
        let state_dir = thalamus_core::test_scratch_dir(&format!("config-{label}"));
        ModuleConfig {
            codex: Default::default(),
            upstream_credentials: false,
            connection_file_path: PathBuf::from("/tmp/subc.json"),
            module_id: "thalamus".into(),
            listen: "127.0.0.1:0".into(),
            capture_dir: None,
            step_bundle: None,
            state_dir,
            upstream_override: None,
            transform_target: None,
            context_limit_tokens: thalamus_core::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS,
        }
    }

    fn ack_with_storage(storage: Option<serde_json::Value>) -> ModuleHelloAckBody {
        ModuleHelloAckBody {
            negotiated_ver: PROTOCOL_VERSION,
            subc_ops: Vec::new(),
            subc_capabilities: Vec::new(),
            storage,
            machine_id: None,
        }
    }

    fn boot(ok: bool, error: Option<&str>) -> StoreBootReport {
        StoreBootReport {
            ok,
            store_path: "/tmp/state.db".into(),
            descriptor_source: "test",
            error: error.map(str::to_string),
        }
    }

    /// The unconfigured default lands under the data home, not the temp directory.
    ///
    /// macOS resolves the temp directory to a path the OS cleans on a schedule, including
    /// underneath a running process. The sinks that write there create their directory
    /// once and never retry, so a cleanup mid-session silently ends the diagnostic trail
    /// for the life of the gateway. Every shipped config sets AIPROXY_STATE_DIR, which is
    /// why this default is only reached by an unconfigured instance -- the case least
    /// likely to be watched.
    ///
    /// Asserts the temp path is NOT chosen as well as where it goes: an assertion on the
    /// data home alone would pass for a default that also happened to sit under a home
    /// inside a temp directory, which is exactly the shape a test harness produces.
    #[test]
    fn the_unconfigured_state_directory_avoids_the_self_cleaning_temp_path() {
        let home = thalamus_core::test_scratch_dir("home");
        let previous_xdg = std::env::var_os("XDG_DATA_HOME");
        std::env::set_var("XDG_DATA_HOME", &home);

        let chosen = super::default_state_dir("thalamus");
        assert!(
            chosen.starts_with(&home),
            "the data home must win when it is set: {chosen:?}"
        );
        assert_ne!(
            chosen,
            std::env::temp_dir().join("thalamus-state-thalamus"),
            "the old self-cleaning default must not be reachable while a home exists"
        );

        match previous_xdg {
            Some(value) => std::env::set_var("XDG_DATA_HOME", value),
            None => std::env::remove_var("XDG_DATA_HOME"),
        }
    }

    #[test]
    fn version_probe_accepts_long_and_short_flags_only() {
        assert!(version_requested([OsString::from("--version")]));
        assert!(version_requested([OsString::from("-V")]));
        assert!(!version_requested([OsString::from("--subc")]));
    }

    #[test]
    fn declared_provenance_carries_launch_nonce_source() {
        for (source, expected) in [
            (subc_os::LaunchNonceSource::Fd, "fd"),
            (subc_os::LaunchNonceSource::Env, "env"),
        ] {
            let declared = serde_json::to_value(manifest("thalamus", Some(source))).unwrap();
            assert_eq!(declared["provenance"]["launch_nonce_source"], expected);
        }
        let declared = serde_json::to_value(manifest("thalamus", None)).unwrap();
        assert!(declared["provenance"].get("launch_nonce_source").is_none());
    }

    /// The deploy check parses this output, so its shape is the contract: one JSON object
    /// of namespace to highest version, holding every chain the build applies.
    #[test]
    fn migration_chains_flag_prints_every_chain_as_json() {
        assert!(migration_chains_requested([OsString::from(
            "--migration-chains"
        )]));
        assert!(!migration_chains_requested([OsString::from("--subc")]));

        let printed: serde_json::Value = serde_json::from_str(&migration_chains_json()).unwrap();
        let object = printed.as_object().expect("a JSON object");
        let expected = thalamus_core::migration_chains();
        assert_eq!(object.len(), expected.len() + 1);
        assert_eq!(
            object[thalamus_runner_core::NAMESPACE],
            thalamus_runner_core::MIGRATIONS.last().unwrap().version
        );
        for (namespace, version) in expected {
            assert_eq!(object[namespace], serde_json::json!(version), "{namespace}");
        }
        assert_eq!(object["mid"], serde_json::json!(4));
    }

    /// Help is recognised wherever it appears, including after a satisfied argument.
    ///
    /// The position matters: a probe that only inspects the first argument misses
    /// `--subc <file> --help`, which is the shape someone types when they have a real
    /// invocation in front of them and want to know what else it takes. That request
    /// would then fall through and start the gateway.
    #[test]
    fn help_is_recognised_after_an_earlier_argument() {
        assert!(help_requested([OsString::from("--help")]));
        assert!(help_requested([OsString::from("-h")]));
        assert!(help_requested([
            OsString::from("--subc"),
            OsString::from("/some/connection.json"),
            OsString::from("--help"),
        ]));
        // The known-positive for the negative below: an ordinary start must be
        // untouched, or "not help" would be satisfied by the probe never matching.
        assert!(!help_requested([
            OsString::from("--subc"),
            OsString::from("/some/connection.json"),
        ]));
        // A value that merely contains the word is not a request for help.
        assert!(!help_requested([
            OsString::from("--subc"),
            OsString::from("/tmp/--help.json"),
        ]));
    }

    /// An argument this binary does not take is refused, not ignored.
    ///
    /// Ignoring it would let a typo, a flag from a different tool, or an option that no
    /// longer exists start a gateway that binds the listener and serves live traffic,
    /// while the operator believes they asked for something else. The refusal has to
    /// happen here, before any caller opens a file or a socket.
    #[test]
    fn an_argument_this_binary_does_not_take_is_refused() {
        let both = |v: &[&str]| parse_subc_arg(v.iter().map(OsString::from));

        // Known-positive on the same apparatus: the real invocation must still parse, or
        // the refusals below would be satisfied by the parser rejecting everything.
        assert_eq!(
            both(&["--subc", "/c.json"]).expect("the real invocation must parse"),
            PathBuf::from("/c.json")
        );
        assert_eq!(
            both(&["--subc=/c.json"]).expect("the joined form must parse"),
            PathBuf::from("/c.json")
        );

        // Unrecognised alone, and — the shape that falls through — alongside a valid one.
        for argv in [
            vec!["--halp"],
            vec!["--subc", "/c.json", "--dry-run"],
            vec!["--dry-run", "--subc", "/c.json"],
        ] {
            let err = both(&argv).expect_err(&format!("{argv:?} must be refused"));
            let text = format!("{err:?}");
            assert!(
                text.contains("unrecognised argument"),
                "{argv:?} failed for the wrong reason: {text}"
            );
        }
    }

    #[test]
    fn absent_storage_descriptor_uses_dev_fallback() {
        let config = test_config("dev-fallback");
        let ack = ack_with_storage(None);
        let (descriptor, source) = resolve_descriptor(&ack, &config).expect("absent uses dev");
        assert_eq!(source, "dev-fallback");
        match descriptor.backend {
            StorageBackend::Sqlite { path } => {
                assert!(path.ends_with("store.db"), "unexpected dev path: {path}");
            }
            other => panic!("dev fallback must be sqlite, got {}", other.label()),
        }
    }

    #[cfg(unix)]
    #[test]
    fn hello_ack_store_open_narrows_existing_directory_to_0700() {
        use std::os::unix::fs::PermissionsExt;

        let config = test_config("store-directory-permissions");
        let store_dir = config.state_dir.join("daemon-store");
        std::fs::create_dir_all(&store_dir).unwrap();
        std::fs::set_permissions(&store_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            std::fs::metadata(&store_dir).unwrap().permissions().mode() & 0o777,
            0o755
        );
        let descriptor = StorageDescriptor {
            module_id: config.module_id.clone(),
            storage_namespace: "thalamus".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: store_dir.join("store.db").to_string_lossy().into_owned(),
            },
        };
        let ack = ack_with_storage(Some(serde_json::to_value(descriptor).unwrap()));

        // The gateway normally tightens its local state directory before boot.
        // Skip that preparation here: the store opener must change the daemon's
        // store directory permissions from 0755 to 0700 without that assistance.
        let stores = boot_mid_store(&ack, &config);
        assert!(
            stores.report.ok,
            "store boot failed: {:?}",
            stores.report.error
        );
        assert_eq!(stores.report.descriptor_source, "daemon");
        assert!(stores.mids.is_some());
        assert!(stores.commands.is_some());
        assert_eq!(
            std::fs::metadata(&store_dir).unwrap().permissions().mode() & 0o777,
            0o700,
            "opening the daemon's store must make its directory private"
        );
        drop(stores);
        std::fs::remove_dir_all(&config.state_dir).unwrap();
    }

    #[test]
    fn malformed_storage_descriptor_does_not_fallback_to_dev() {
        let config = test_config("malformed-storage");
        let ack = ack_with_storage(Some(json!({
            "module_id": "thalamus",
            "storage_namespace": "thalamus",
            "isolation": "module",
            "backend": {"kind": "not-a-real-backend"}
        })));
        let err = match resolve_descriptor(&ack, &config) {
            Ok((descriptor, source)) => panic!(
                "malformed daemon descriptor resolved to {source} at {:?}",
                descriptor.backend
            ),
            Err(err) => err,
        };
        assert!(
            err.contains("daemon storage descriptor invalid"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn hello_ack_bounded_accepts_successful_ack() {
        let (mut client, mut server) = tokio::io::duplex(4096);
        let (_writer_done_tx, mut writer_done_rx) = oneshot::channel::<Result<(), String>>();
        tokio::spawn(async move {
            let body = serde_json::to_vec(&ModuleHelloAckBody {
                negotiated_ver: PROTOCOL_VERSION,
                subc_ops: Vec::new(),
                subc_capabilities: Vec::new(),
                storage: None,
                machine_id: None,
            })
            .unwrap();
            let frame =
                Frame::build(FrameType::HelloAck, control_flags(), 0, 0, HELLO_CORR, body).unwrap();
            write_frame(&mut server, &frame).await.unwrap();
        });

        let ack = expect_hello_ack_bounded(
            &mut client,
            &mut writer_done_rx,
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(ack.negotiated_ver, PROTOCOL_VERSION);
    }

    #[tokio::test]
    async fn hello_ack_bounded_times_out_when_daemon_stalls() {
        let (mut client, _server) = tokio::io::duplex(64);
        let (_writer_done_tx, mut writer_done_rx) = oneshot::channel::<Result<(), String>>();
        let err = expect_hello_ack_bounded(
            &mut client,
            &mut writer_done_rx,
            std::time::Duration::from_millis(5),
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("timed out waiting for HELLO_ACK"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn hello_ack_bounded_reports_writer_failure() {
        let (mut client, _server) = tokio::io::duplex(64);
        let (writer_done_tx, mut writer_done_rx) = oneshot::channel::<Result<(), String>>();
        writer_done_tx
            .send(Err("write frame failed".to_string()))
            .unwrap();
        let err = expect_hello_ack_bounded(
            &mut client,
            &mut writer_done_rx,
            std::time::Duration::from_secs(30),
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("writer failed before HELLO_ACK"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn health_degraded_when_native_tls_roots_missing() {
        use thalamus_core::proxy::{
            build_upstream_client_with_root_loader, MISSING_NATIVE_TLS_ROOTS,
        };

        let client = build_upstream_client_with_root_loader(
            &Upstream::default(),
            rustls::RootCertStore::empty,
        );
        let mut status = status_with_storage(Some(boot(true, None)));
        status.upstream_unavailable_reason = client.unavailable_reason();
        assert_eq!(
            status.health(),
            (
                HealthStatus::Degraded,
                Some(MISSING_NATIVE_TLS_ROOTS.into())
            )
        );
        status.transform_configured = true;
        status.set_value_leg(ValueLeg::StoreBootFailed, None);
        assert_eq!(
            status.health(),
            (
                HealthStatus::Degraded,
                Some(MISSING_NATIVE_TLS_ROOTS.into())
            )
        );
    }

    #[test]
    fn health_ok_when_store_healthy() {
        let (status, detail) = status_with_storage(Some(boot(true, None))).health();
        assert_eq!(status, HealthStatus::Ok);
        assert!(detail.is_none());
    }

    #[test]
    fn health_ok_when_store_not_yet_booted() {
        // Before HELLO_ACK the store boot has not run; the proxy still serves, so
        // an unfilled storage report is Ok, not Unknown/Failing.
        let (status, _) = status_with_storage(None).health();
        assert_eq!(status, HealthStatus::Ok);
    }

    #[test]
    fn health_degraded_never_failing_when_store_down() {
        // The load-bearing invariant: a dead MID store is Degraded (Report action),
        // never Failing — a Failing verdict can drive the daemon's on_failing policy
        // to restart or disable the module, cutting the harness off from a proxy that
        // still serves every request via raw passthrough.
        let (status, detail) =
            status_with_storage(Some(boot(false, Some("lease contended")))).health();
        assert_eq!(status, HealthStatus::Degraded);
        assert_eq!(detail.as_deref(), Some("lease contended"));
    }

    #[test]
    fn health_degraded_when_value_leg_off_despite_store_ok() {
        // The transform plane can be off while durable state is healthy (for example,
        // a consumer-connect failure or a structural attach-epoch mismatch), and
        // the old health() reflected only the store → OK while the value leg was silently
        // dead. Now a configured-but-not-installed transform is Degraded with the class
        // token FIRST (machine-keyable), never Failing.
        for (leg, tok) in [
            (ValueLeg::ConsumerConnectFailed, "consumer_connect_failed"),
            (ValueLeg::AttachEpochMismatch, "attach_epoch_mismatch"),
            (ValueLeg::StoreBootFailed, "store_boot_failed"),
        ] {
            let mut s = status_with_storage(Some(boot(true, None)));
            s.transform_configured = true;
            s.set_value_leg(leg, Some("why".into()));
            let (status, detail) = s.health();
            assert_eq!(status, HealthStatus::Degraded, "{tok} must be Degraded");
            let d = detail.expect("detail present");
            assert!(
                d.starts_with(&format!("value leg off: {tok}")),
                "class token first, got {d:?}"
            );
        }
    }

    #[test]
    fn health_degraded_when_reduce_tool_refused_and_recovers() {
        use thalamus_core::tool_surface::{ReduceToolSurface, CTX_REDUCE_TOOL_NAME};
        let mut s = status_with_storage(Some(boot(true, None)));
        s.transform_configured = true;
        s.set_value_leg(ValueLeg::Installed, None);
        s.reduce_stats.record_tool_unauthorized();
        let (status, detail) = s.health();
        assert_eq!(status, HealthStatus::Degraded);
        let detail = detail.unwrap();
        assert!(detail.starts_with("reduce tool refused:"));
        assert!(detail.contains("1 refused turns"));
        assert_eq!(s.snapshot()["ctx_reduce"]["tool_refused_now"], true);
        s.reduce_stats
            .record_tool_surface(ReduceToolSurface::Authorized(CTX_REDUCE_TOOL_NAME));
        assert_eq!(s.health(), (HealthStatus::Ok, None));
        assert_eq!(s.snapshot()["ctx_reduce"]["tool_refused_now"], false);
    }

    #[test]
    fn health_value_leg_off_wins_over_reduce_refusal() {
        let mut s = status_with_storage(Some(boot(true, None)));
        s.transform_configured = true;
        s.set_value_leg(ValueLeg::ConsumerConnectFailed, None);
        s.reduce_stats.record_tool_unauthorized();
        let (status, detail) = s.health();
        assert_eq!(status, HealthStatus::Degraded);
        assert!(detail.unwrap().starts_with("value leg off:"));
    }

    #[test]
    fn health_store_down_wins_over_reduce_refusal() {
        let mut s = status_with_storage(Some(boot(false, Some("lease contended"))));
        s.transform_configured = true;
        s.set_value_leg(ValueLeg::Installed, None);
        s.reduce_stats.record_tool_unauthorized();
        assert_eq!(
            s.health(),
            (HealthStatus::Degraded, Some("lease contended".into()))
        );
    }

    #[test]
    fn health_ok_when_value_leg_installed() {
        let mut s = status_with_storage(Some(boot(true, None)));
        s.transform_configured = true;
        s.set_value_leg(ValueLeg::Installed, None);
        let (status, detail) = s.health();
        assert_eq!(status, HealthStatus::Ok);
        assert!(detail.is_none());
    }

    /// The exact boot-order race that disabled context management on this box: the peer is
    /// up and answering, but its store has not opened yet.
    ///
    /// That is a condition which clears in seconds, so it must never latch the transform
    /// off for the process lifetime. The structural arm is asserted beside it, or this
    /// would pass equally against a classifier that simply never returns structural.
    #[test]
    fn a_peer_that_is_up_but_not_ready_is_not_treated_as_incompatible() {
        let not_ready = CallError::Module(ErrorBody {
            code: "store_unavailable".to_string(),
            message: "store not opened (no HELLO_ACK storage seam yet)".to_string(),
            detail: None,
        });
        assert!(
            structural_attach_call_error(&not_ready).is_none(),
            "a store that has not opened yet WILL open; latching the transform off over it \
             leaves the gateway unable to manage context for its whole life"
        );

        let cannot_parse = CallError::Module(ErrorBody {
            code: "unrecognized_request_shape".to_string(),
            message: "this build cannot read that request".to_string(),
            detail: None,
        });
        assert!(
            structural_attach_call_error(&cannot_parse).is_some(),
            "a request shape the peer cannot read does not become readable by waiting"
        );
    }

    /// A code neither build has seen before is treated as clearable.
    ///
    /// The two errors are not symmetric: guessing "temporary" about a real incompatibility
    /// refuses turns loudly and can be corrected, while guessing "permanent" about a
    /// transient silently stops context management for the process. New codes therefore
    /// default to the direction that stays visible.
    #[test]
    fn an_unfamiliar_error_code_defaults_to_clearable() {
        let unfamiliar = CallError::Module(ErrorBody {
            code: "some_code_added_later".to_string(),
            message: "a condition this build has never heard of".to_string(),
            detail: None,
        });
        assert!(
            structural_attach_call_error(&unfamiliar).is_none(),
            "an unknown code must not latch the transform off"
        );
    }

    #[test]
    fn health_ok_when_no_transform_configured_and_pipeline_absent() {
        // A pure passthrough deployment (no transform_target) has no value leg to be
        // off — a missing pipeline is the whole contract, not degraded.
        let s = status_with_storage(Some(boot(true, None))); // transform_configured = false
        let (status, _) = s.health();
        assert_eq!(status, HealthStatus::Ok);
    }

    #[test]
    fn status_error_frame_is_structural() {
        // A shape the peer cannot read stays unreadable however long we wait.
        let error = CallError::Module(ErrorBody {
            code: "unrecognized_request_shape".into(),
            message: "status is not implemented".into(),
            detail: None,
        });
        let reason = structural_attach_call_error(&error).expect("ERROR frame is structural");
        assert!(reason.contains("unrecognized_request_shape"));
        assert!(reason.contains("status is not implemented"));

        let unavailable = CallError::NotSent(Box::new(std::io::Error::other("route not up")));
        assert!(structural_attach_call_error(&unavailable).is_none());

        // The daemon mints its own codes for a peer that is not routable, and they arrive
        // as error frames like any other. These are the likeliest errors an attach ever
        // sees -- treating them as incompatibility meant any peer bounce overlapping our
        // startup silently ended context management for this process.
        //
        // module_disabled is the awkward member: it does NOT clear on its own, only an
        // operator clears it. It is grouped here anyway because the question is which
        // mistake is survivable. Refusing turns under a disabled peer is loud, and it is
        // a state someone is already looking at; latching the transform off would instead
        // outlast the operator re-enabling it.
        for code in ["target_unavailable", "module_reloading", "module_disabled"] {
            let not_routable = CallError::Module(ErrorBody {
                code: code.into(),
                message: "peer is not routable yet".into(),
                detail: None,
            });
            assert!(
                structural_attach_call_error(&not_routable).is_none(),
                "{code} is a peer we cannot reach right now, not a build we cannot talk to"
            );
        }
    }

    #[test]
    fn status_snapshot_separates_lifetime_history_from_current_boot() {
        let dir = thalamus_core::test_scratch_dir("failure-scope");
        let path = dir.join("failure.json");
        let mut sink = FailureSink::open(&path);
        sink.fail("failure from a prior boot");
        let persisted_count = sink.state().failure_count;

        let mut status = status_with_storage(None);
        status.state_path = path.display().to_string();
        status.failure = Arc::new(Mutex::new(sink));
        status.boot_started_at_ms = now_ms_i64().max(0) as u64;
        status.failure_count_at_boot = persisted_count;

        let snapshot = status.snapshot();
        assert_eq!(snapshot["failure_history"]["scope"], "lifetime_persisted");
        assert_eq!(snapshot["failure_history"]["failure_count"], 1);
        assert_eq!(snapshot["current_boot"]["failure_count"], 0);
        assert!(snapshot["current_boot"]["last_error"].is_null());
        assert_eq!(
            snapshot["failure_count"], 1,
            "legacy field remains lifetime-scoped"
        );

        status
            .failure
            .lock()
            .unwrap()
            .fail("failure from this boot");
        let snapshot = status.snapshot();
        assert_eq!(snapshot["failure_history"]["failure_count"], 2);
        assert_eq!(snapshot["current_boot"]["failure_count"], 1);
        assert_eq!(
            snapshot["current_boot"]["last_error"],
            "failure from this boot"
        );
    }

    #[test]
    fn status_snapshot_exposes_attach_epoch_result() {
        let s = status_with_storage(Some(boot(true, None)));
        s.set_attach_epoch_check(AttachCheck::Ok);
        assert_eq!(s.snapshot()["attach_epoch_check"]["status"], "ok");

        s.set_attach_epoch_check(AttachCheck::ValueSkew("memory_render_epoch 1 != 2".into()));
        let snapshot = s.snapshot();
        assert_eq!(snapshot["attach_epoch_check"]["status"], "value_skew");
        assert_eq!(
            snapshot["attach_epoch_check"]["detail"],
            "memory_render_epoch 1 != 2"
        );

        s.set_attach_epoch_check(AttachCheck::Structural("missing compartment epoch".into()));
        let snapshot = s.snapshot();
        assert_eq!(snapshot["attach_epoch_check"]["status"], "structural");
        assert_eq!(
            snapshot["attach_epoch_check"]["detail"],
            "missing compartment epoch"
        );
    }

    /// The first answered verdict ends probing, so a reader needs to
    /// know when it was taken to judge whether it still describes the peer. Without the
    /// timestamp the field reads as a present-tense claim about state nobody is currently
    /// observing.
    #[test]
    fn attach_epoch_result_reports_when_it_was_observed() {
        let before = now_ms_i64().max(0) as u64;
        let s = status_with_storage(Some(boot(true, None)));
        s.set_attach_epoch_check(AttachCheck::ValueSkew(
            "profile_epoch mine=1 theirs=2".into(),
        ));
        let observed = s.snapshot()["attach_epoch_check"]["observed_at_ms"]
            .as_u64()
            .expect("the verdict must carry the moment it was taken");
        assert!(
            observed >= before,
            "observed_at_ms {observed} predates the observation itself ({before})"
        );

        // A later verdict must carry its own moment rather than the first one's, or the
        // field would describe the wrong observation entirely.
        std::thread::sleep(std::time::Duration::from_millis(2));
        s.set_attach_epoch_check(AttachCheck::Ok);
        let second = s.snapshot()["attach_epoch_check"]["observed_at_ms"]
            .as_u64()
            .expect("every verdict carries its own moment");
        assert!(
            second > observed,
            "re-observation kept the earlier timestamp ({second} <= {observed})"
        );
    }

    fn recheck_fixture() -> (Arc<StatusView>, PipelineSlot) {
        let mut status = status_with_storage(Some(boot(true, None)));
        status.transform_configured = true;
        status.set_value_leg(ValueLeg::Installed, None);
        status.set_attach_epoch_check(AttachCheck::Unreachable("store_opening".into()));
        let pipeline = empty_pipeline_slot();
        *pipeline.write().unwrap() = Some(Arc::new(TransformPipeline::new(Box::new(
            thalamus_core::IdentityTransform,
        ))));
        (Arc::new(status), pipeline)
    }

    /// A fake status endpoint fails N probe batches, then answers actual status bytes.
    fn flaky_status(
        failures: u64,
        response: Vec<u8>,
        calls: Arc<AtomicU64>,
    ) -> impl FnMut() -> std::future::Ready<AttachCheck> + Send + 'static {
        move || {
            let call = calls.fetch_add(1, Ordering::SeqCst);
            std::future::ready(if call < failures {
                AttachCheck::Unreachable("module error store_opening: still opening".into())
            } else {
                attach_check::classify_status(&response)
            })
        }
    }

    fn matching_status() -> Vec<u8> {
        serde_json::to_vec(&json!({"epochs": {
            "profile_epoch": attach_check::PROFILE_EPOCH,
            "tagger_epoch": attach_check::EXPECTED_TAGGER_EPOCH,
            "memory_render_epoch": attach_check::MEMORY_RENDER_EPOCH,
            "compartment_render_epoch": attach_check::COMPARTMENT_RENDER_EPOCH,
        }}))
        .unwrap()
    }

    struct TestGuidance;
    #[async_trait::async_trait]
    impl GuidanceProvider for TestGuidance {
        async fn resolve_guidance(
            &self,
            _: &str,
            _: Option<&str>,
            _: thalamus_core::GuidanceVariant,
        ) -> thalamus_core::GuidanceMaterial {
            thalamus_core::GuidanceMaterial::none()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn guidance_smoke_retries_until_success_and_publishes_without_restart() {
        let (status, _) = recheck_fixture();
        let initial = GuidanceSmoke::Fail("store_opening".into());
        status.set_guidance_smoke(initial.clone());
        assert_eq!(status.health().0, HealthStatus::Degraded);
        let slot = empty_guidance_slot();
        let calls = Arc::new(AtomicU64::new(0));
        let count = Arc::clone(&calls);
        let mut task = spawn_guidance_recheck(
            &initial,
            Arc::clone(&status),
            Arc::clone(&slot),
            Arc::new(TestGuidance),
            move || {
                let n = count.fetch_add(1, Ordering::SeqCst);
                std::future::ready(if n < 2 {
                    GuidanceSmoke::Fail("store_opening".into())
                } else {
                    GuidanceSmoke::Pass
                })
            },
        );
        assert!(task.0.is_some(), "failed guidance smoke must start retries");
        tokio::time::timeout(std::time::Duration::from_secs(120), task.0.take().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert!(
            slot.read().unwrap().is_some(),
            "passing retry must publish guidance"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert_eq!(status.snapshot()["guidance_smoke"]["enabled"], true);
        assert_eq!(status.snapshot()["guidance_smoke"]["retries"], 3);
        assert_eq!(status.health().0, HealthStatus::Ok);
        tokio::time::advance(std::time::Duration::from_secs(120)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            3,
            "passing smoke must end retries"
        );
        let task = spawn_guidance_recheck(
            &GuidanceSmoke::Pass,
            status,
            slot,
            Arc::new(TestGuidance),
            || std::future::ready(GuidanceSmoke::Pass),
        );
        assert!(task.0.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn guidance_recheck_backs_off_and_cancels_with_owner() {
        let (status, _) = recheck_fixture();
        let initial = GuidanceSmoke::Fail("transport down".into());
        status.set_guidance_smoke(initial.clone());
        let calls = Arc::new(AtomicU64::new(0));
        let count = Arc::clone(&calls);
        let task = spawn_guidance_recheck(
            &initial,
            status,
            empty_guidance_slot(),
            Arc::new(TestGuidance),
            move || {
                count.fetch_add(1, Ordering::SeqCst);
                std::future::ready(GuidanceSmoke::Fail("transport down".into()))
            },
        );
        tokio::task::yield_now().await;
        for n in 1..=12 {
            tokio::time::advance(std::time::Duration::from_secs(5)).await;
            tokio::task::yield_now().await;
            assert_eq!(calls.load(Ordering::SeqCst), n);
        }
        tokio::time::advance(std::time::Duration::from_secs(29)).await;
        tokio::task::yield_now().await;
        assert_eq!(calls.load(Ordering::SeqCst), 12);
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(calls.load(Ordering::SeqCst), 13);
        drop(task);
        tokio::time::advance(std::time::Duration::from_secs(120)).await;
        tokio::task::yield_now().await;
        assert_eq!(calls.load(Ordering::SeqCst), 13);
    }

    #[tokio::test(start_paused = true)]
    async fn deferred_epoch_recheck_recovers_after_multiple_unreachable_probes() {
        let (status, pipeline) = recheck_fixture();
        let first = status.snapshot()["attach_epoch_check"]["observed_at_ms"]
            .as_u64()
            .unwrap();
        // Paused Tokio time does not advance SystemTime, used by the status surface.
        std::thread::sleep(std::time::Duration::from_millis(2));
        let calls = Arc::new(AtomicU64::new(0));
        let mut task = spawn_attach_recheck(
            &AttachCheck::Unreachable("store_opening".into()),
            Arc::clone(&status),
            Arc::clone(&pipeline),
            flaky_status(2, matching_status(), Arc::clone(&calls)),
        );
        tokio::time::timeout(
            std::time::Duration::from_secs(120),
            task.0.take().expect("must start one recheck task"),
        )
        .await
        .expect("rechecks must stop after the answer")
        .unwrap();
        let check = status.snapshot()["attach_epoch_check"].clone();
        assert_eq!(check["status"], "ok");
        assert!(check["observed_at_ms"].as_u64().unwrap() > first);
        assert_eq!(check["rechecks"], 3);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert!(pipeline.read().unwrap().is_some());
        tokio::time::advance(std::time::Duration::from_secs(120)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            3,
            "first answer must end probing"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn deferred_epoch_value_skew_keeps_pipeline_installed() {
        let (status, pipeline) = recheck_fixture();
        let mut response: serde_json::Value = serde_json::from_slice(&matching_status()).unwrap();
        response["epochs"]["profile_epoch"] = json!(attach_check::PROFILE_EPOCH + 1);
        let mut task = spawn_attach_recheck(
            &AttachCheck::Unreachable("store_opening".into()),
            Arc::clone(&status),
            Arc::clone(&pipeline),
            flaky_status(
                0,
                serde_json::to_vec(&response).unwrap(),
                Arc::new(AtomicU64::new(0)),
            ),
        );
        task.0.take().unwrap().await.unwrap();
        assert_eq!(
            status.snapshot()["attach_epoch_check"]["status"],
            "value_skew"
        );
        assert_eq!(status.snapshot()["attach_epoch_check"]["rechecks"], 1);
        assert!(pipeline.read().unwrap().is_some());
        assert_eq!(*status.value_leg.lock().unwrap(), Some(ValueLeg::Installed));
        assert_eq!(status.snapshot()["failure_count"], 0);
    }

    #[tokio::test(start_paused = true)]
    async fn answered_startup_epoch_check_starts_no_recheck_task() {
        for initial in [
            AttachCheck::Ok,
            AttachCheck::ValueSkew("skew".into()),
            AttachCheck::Structural("missing".into()),
        ] {
            let (status, pipeline) = recheck_fixture();
            status.set_attach_epoch_check(initial.clone());
            let calls = Arc::new(AtomicU64::new(0));
            let task = spawn_attach_recheck(
                &initial,
                Arc::clone(&status),
                pipeline,
                flaky_status(0, matching_status(), Arc::clone(&calls)),
            );
            assert!(task.0.is_none());
            tokio::time::advance(std::time::Duration::from_secs(120)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert_eq!(status.snapshot()["attach_epoch_check"]["rechecks"], 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn deferred_epoch_recheck_backs_off_and_cancels_with_owner() {
        let (status, pipeline) = recheck_fixture();
        let calls = Arc::new(AtomicU64::new(0));
        let task = spawn_attach_recheck(
            &AttachCheck::Unreachable("store_opening".into()),
            status,
            pipeline,
            flaky_status(u64::MAX, matching_status(), Arc::clone(&calls)),
        );
        tokio::task::yield_now().await;
        for n in 1..=12 {
            tokio::time::advance(std::time::Duration::from_secs(5)).await;
            tokio::task::yield_now().await;
            assert_eq!(calls.load(Ordering::SeqCst), n);
        }
        tokio::time::advance(std::time::Duration::from_secs(29)).await;
        tokio::task::yield_now().await;
        assert_eq!(calls.load(Ordering::SeqCst), 12);
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(calls.load(Ordering::SeqCst), 13);
        drop(task);
        tokio::time::advance(std::time::Duration::from_secs(120)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            13,
            "owner drop must cancel retries"
        );
    }

    #[tokio::test]
    async fn deferred_epoch_structural_refuses_subsequent_turn_without_upstream_bytes() {
        use tokio::io::AsyncReadExt;
        let (status, pipeline) = recheck_fixture();
        // Only the timer-driven probe runs under virtual time; the HTTP proof below
        // uses real loopback IO so a paused clock cannot race socket readiness.
        tokio::time::pause();
        let mut task = spawn_attach_recheck(
            &AttachCheck::Unreachable("store_opening".into()),
            Arc::clone(&status),
            Arc::clone(&pipeline),
            flaky_status(0, b"{}".to_vec(), Arc::new(AtomicU64::new(0))),
        );
        task.0.take().unwrap().await.unwrap();
        tokio::time::resume();
        let snapshot = status.snapshot();
        assert_eq!(snapshot["attach_epoch_check"]["status"], "structural");

        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = Upstream::http_loopback(upstream_listener.local_addr().unwrap().port());
        let bytes_seen = Arc::new(AtomicU64::new(0));
        let seen = Arc::clone(&bytes_seen);
        let upstream_task = tokio::spawn(async move {
            let (mut stream, _) = upstream_listener.accept().await.unwrap();
            let mut buf = [0; 8192];
            let n = stream.read(&mut buf).await.unwrap();
            seen.fetch_add(n as u64, Ordering::SeqCst);
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                .await
                .unwrap();
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let proxy_task = tokio::spawn(run_listener(
            listener,
            ProxyState {
                plugin_auth: thalamus_core::plugin_auth::PluginAuth::create(
                    &thalamus_core::test_scratch_dir("module-plugin-auth"),
                )
                .unwrap(),
                credentials: Arc::new(std::sync::RwLock::new(None)),
                client: build_upstream_client(&upstream),
                upstream,
                capture: CaptureSink::disabled(),
                failure: Arc::clone(&status.failure),
                pipeline: Arc::clone(&pipeline),
                transform_required: true,
                usage_store: None,
                instance_map: None,
                channel2_ledger: Default::default(),
                context_limit_tokens: 200_000,
                subagent_parse_miss: Arc::new(AtomicU64::new(0)),
                compaction_seen: Arc::new(AtomicU64::new(0)),
                compaction_observations: CompactionObservations::new(),
                transcript_reads_before_compaction: Arc::new(AtomicU64::new(0)),
                transcript_reads_after_compaction: Arc::new(AtomicU64::new(0)),
                decision_log: DecisionLog::disabled(),
                context_1m_seen: Arc::new(AtomicU64::new(0)),
                connection_semaphore: thalamus_core::default_connection_semaphore(),
                guidance: empty_guidance_slot(),
                reduce_sink: empty_reduce_sink_slot(),
                reduce_stats: Arc::new(ReduceStats::default()),
                ingress_allocator: Arc::new(IngressAllocator::new()),
                codex: thalamus_core::proxy::empty_codex_route_slot(),
            },
        ));
        let body = br#"{"model":"m","system":[{"type":"text","text":"Primary working directory: /w/p"}],"messages":[{"role":"user","content":"hello"}]}"#;
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(format!("POST /v1/messages HTTP/1.1\r\nHost: api.anthropic.com\r\nX-Claude-Code-Session-Id: sess-late\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            client.read_to_end(&mut response),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            response.starts_with(b"HTTP/1.1 503"),
            "{}",
            String::from_utf8_lossy(&response)
        );
        assert_eq!(
            bytes_seen.load(Ordering::SeqCst),
            0,
            "refused turn sent bytes upstream"
        );
        assert!(pipeline.read().unwrap().is_none());
        assert_eq!(snapshot["failure_count"], 1);
        assert!(snapshot["last_error"]
            .as_str()
            .unwrap()
            .contains("transform install failed: attach epoch check structural mismatch"));
        assert_eq!(
            *status.value_leg.lock().unwrap(),
            Some(ValueLeg::AttachEpochMismatch)
        );
        assert_eq!(status.health().0, HealthStatus::Degraded);
        assert_eq!(status.snapshot()["failure_count"], 2);
        assert!(status.snapshot()["last_error"]
            .as_str()
            .unwrap()
            .contains("context management is configured but not installed"));
        proxy_task.abort();
        upstream_task.abort();
    }

    fn status_with_instances(map: Option<InstanceMap>) -> StatusView {
        let mut s = status_with_storage(None);
        s.instance_map = map;
        s
    }

    #[test]
    fn session_resolve_returns_parent_key_for_known_token() {
        let map = InstanceMap::new();
        // A parent request under instance "tok-1" resolved to conversation key "sid".
        map.upsert_parent("tok-1", "sid\u{241f}1783420000000", 1, 4242);
        let status = status_with_instances(Some(map));

        let out = resolve_session(&status, &json!({ "instance_token": "tok-1" })).unwrap();
        assert_eq!(out["session_id"], "sid\u{241f}1783420000000");
        assert_eq!(out["last_traffic_ms"], 4242);
    }

    #[test]
    fn session_resolve_returns_null_for_unknown_token() {
        let status = status_with_instances(Some(InstanceMap::new()));
        let out = resolve_session(&status, &json!({ "instance_token": "nope" })).unwrap();
        assert!(out["session_id"].is_null());
    }

    #[test]
    fn session_resolve_rejects_missing_token_param() {
        let status = status_with_instances(Some(InstanceMap::new()));
        assert!(resolve_session(&status, &json!({})).is_err());
    }

    async fn session_resolve_reply(status: &Arc<StatusView>, params: serde_json::Value) -> Frame {
        management_frame(
            status,
            7,
            json!({ "method": SESSION_RESOLVE_OP, "params": params }),
        )
        .await
    }

    /// Without `tool_use_id` the answer is byte for byte what it was before tool calls
    /// could be resolved, even when tool calls are recorded under the same token: the
    /// status and prompt paths read this exact shape.
    #[tokio::test]
    async fn session_resolve_without_tool_use_id_keeps_the_original_answer() {
        let map = InstanceMap::new();
        map.upsert_parent("tok-1", "sid", 1, 4242);
        map.tool_use_recorder("tok-1", "sid", 4242)
            .record("toolu_1", 4242);
        let status = Arc::new(status_with_instances(Some(map)));

        let known = br#"{"result":{"last_traffic_ms":4242,"session_id":"sid"}}"#;
        let reply = session_resolve_reply(&status, json!({ "instance_token": "tok-1" })).await;
        assert_eq!(reply.header.ty, FrameType::Response);
        assert_eq!(reply.body, known);
        let reply = session_resolve_reply(
            &status,
            json!({ "instance_token": "tok-1", "tool_use_id": null }),
        )
        .await;
        assert_eq!(reply.body, known, "a null tool_use_id is an absent one");
        let reply = session_resolve_reply(&status, json!({ "instance_token": "nope" })).await;
        assert_eq!(reply.body, br#"{"result":{"session_id":null}}"#);
    }

    /// With `tool_use_id` the answer names the conversation under `session`, never
    /// `session_id`: subc-mcp tells the two answers apart by that key.
    #[tokio::test]
    async fn session_resolve_with_tool_use_id_answers_session_key() {
        let map = InstanceMap::new();
        map.tool_use_recorder("tok-1", "sess-1/a1b2", 1)
            .record("toolu_sub", 1);
        let status = Arc::new(status_with_instances(Some(map)));

        let reply = session_resolve_reply(
            &status,
            json!({ "instance_token": "tok-1", "tool_use_id": "toolu_sub" }),
        )
        .await;
        assert_eq!(reply.header.ty, FrameType::Response);
        assert_eq!(
            String::from_utf8_lossy(&reply.body),
            r#"{"result":{"session":"sess-1/a1b2"}}"#,
            "the conversation was answered under the wrong key"
        );

        let reply = session_resolve_reply(
            &status,
            json!({ "instance_token": "tok-unknown", "tool_use_id": "toolu_sub" }),
        )
        .await;
        assert_eq!(
            reply.body,
            br#"{"result":{"reason":"unknown_instance","unresolved":true}}"#
        );

        // A gateway with no instance map tracks no instance at all.
        let status = Arc::new(status_with_instances(None));
        let reply = session_resolve_reply(
            &status,
            json!({ "instance_token": "tok-1", "tool_use_id": "toolu_sub" }),
        )
        .await;
        assert_eq!(
            reply.body,
            br#"{"result":{"reason":"unknown_instance","unresolved":true}}"#
        );
    }

    /// An id not seen yet is waited for exactly the named bound, then answered
    /// unresolved, which is within the 8 seconds subc-mcp waits for the answer.
    #[tokio::test(start_paused = true)]
    async fn session_resolve_waits_the_named_bound_for_an_unseen_tool_call() {
        assert!(TOOL_USE_RESOLVE_WAIT < std::time::Duration::from_secs(8));
        let map = InstanceMap::new();
        map.tool_use_recorder("tok-1", "sess-1", 1);
        let status = Arc::new(status_with_instances(Some(map)));
        let started = tokio::time::Instant::now();
        let reply = session_resolve_reply(
            &status,
            json!({ "instance_token": "tok-1", "tool_use_id": "toolu_unseen" }),
        )
        .await;
        assert_eq!(started.elapsed(), TOOL_USE_RESOLVE_WAIT);
        assert_eq!(
            reply.body,
            br#"{"result":{"reason":"unknown_tool_use","unresolved":true}}"#
        );
    }

    #[tokio::test]
    async fn session_resolve_rejects_a_non_string_tool_use_id() {
        let status = Arc::new(status_with_instances(Some(InstanceMap::new())));
        let reply = session_resolve_reply(
            &status,
            json!({ "instance_token": "tok-1", "tool_use_id": 7 }),
        )
        .await;
        assert_eq!(reply.header.ty, FrameType::Error);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["code"], "invalid_request");
    }

    fn status_with_commands(label: &str) -> StatusView {
        let config = test_config(label);
        let descriptor = dev_descriptor(&config);
        let mids = Arc::new(MidStore::open(&descriptor).unwrap());
        let commands = Arc::new(DeferredCommandStore::from_shared(mids.shared_store()).unwrap());
        let status = status_with_storage(Some(boot(true, None)));
        *status.mid_latency_stats.lock().unwrap() = Some(mids.latency_stats());
        *status.store_guard.lock().unwrap() = Some(mids);
        *status.command_store.lock().unwrap() = Some(commands);
        status
    }

    #[test]
    fn command_enqueue_defaults_clamps_and_keeps_first_pending_args() {
        let status = status_with_commands("command-enqueue");
        let minted = enqueue_session_command(
            &status,
            json!({
                "instance_token": "token-minted",
                "command": "wrapup"
            }),
        )
        .unwrap();
        assert!(thalamus_core::is_valid_instance_token(
            minted["command_id"].as_str().unwrap()
        ));

        let first = enqueue_session_command(
            &status,
            json!({
                "instance_token": "token-a",
                "command": "wrapup"
            }),
        )
        .unwrap();
        assert_eq!(first["status"], "queued");
        assert_eq!(first.as_object().unwrap().len(), 6);
        assert!(first.get("ok").is_none());
        assert!(first.get("state").is_none());
        assert_eq!(first["keep"], 20);
        assert_eq!(first["clamped"], false);

        let clamped = enqueue_session_command(
            &status,
            json!({
                "instance_token": "token-b",
                "command": "wrapup",
                "keep": -99
            }),
        )
        .unwrap();
        assert_eq!(clamped["keep"], 5);
        assert_eq!(clamped["clamped"], true);
        let duplicate = enqueue_session_command(
            &status,
            json!({
                "instance_token": "token-b",
                "command": "wrapup",
                "keep": 100
            }),
        )
        .unwrap();
        assert_eq!(duplicate["status"], "already_queued");
        assert_eq!(duplicate["command_id"], clamped["command_id"]);
        assert_eq!(duplicate["keep"], 5);
        assert_eq!(duplicate["clamped"], true);
    }

    #[test]
    fn command_enqueue_validation_is_strict() {
        let status = status_with_commands("command-validation");
        for params in [
            json!({"instance_token":"bad token","command":"wrapup"}),
            json!({"instance_token":"token","command":"other"}),
            json!({"instance_token":"token","command":"wrapup","keep":1.5}),
            json!({"instance_token":"token","command":"wrapup","extra":true}),
            json!({"instance_token":"token","command":"wrapup","command_id":"bad id"}),
        ] {
            let error = enqueue_session_command(&status, params).unwrap_err();
            assert_eq!(error.code, "invalid_request");
        }
    }

    #[test]
    fn deleted_command_id_is_never_reused_by_a_later_enqueue() {
        let status = status_with_commands("command-id-aba");
        let commands = status.command_store.lock().unwrap().clone().unwrap();
        let mids = status.store_guard.lock().unwrap().clone().unwrap();
        let enqueue = |status: &StatusView| {
            enqueue_session_command(
                status,
                json!({
                    "instance_token": "token-aba",
                    "command": "wrapup"
                }),
            )
            .unwrap()
        };
        let fps = [thalamus_core::MessageFps {
            content_fp: "content".into(),
            identity_fp: Some("identity".into()),
        }];
        let bind = |now_ms| thalamus_core::AtomicCommandBind {
            instance_token: "token-aba",
            request_boot_id: "test-boot",
            request_sequence: 1,
            project_root: "/tmp",
            harness: HARNESS_CLAUDE_CODE,
            now_ms,
        };

        let first = enqueue(&status);
        let first_id = first["command_id"].as_str().unwrap().to_string();
        let now = now_ms_i64();
        let (_, first_bound) = mids
            .resolve_and_assign_fps_with_command(
                "session-aba",
                None,
                &fps,
                now,
                Some((&commands, bind(now))),
                None,
            )
            .unwrap();
        assert_eq!(first_bound.unwrap().command_id, first_id);
        commands.publish_ready(&first_id, now + 1).unwrap();
        let first_claim = commands.claim(&first_id, now + 1).unwrap().unwrap();
        assert!(commands
            .finish_attempt(
                &first_id,
                first_claim.attempt_count,
                thalamus_core::AttemptResult::Completed,
                now + 2,
                None,
            )
            .unwrap());

        let second = enqueue(&status);
        let second_id = second["command_id"].as_str().unwrap().to_string();
        assert_ne!(first_id, second_id);
        let (_, second_bound) = mids
            .resolve_and_assign_fps_with_command(
                "session-aba",
                None,
                &fps,
                now + 3,
                Some((&commands, bind(now + 3))),
                None,
            )
            .unwrap();
        assert_eq!(second_bound.unwrap().command_id, second_id);
        commands.publish_ready(&second_id, now + 4).unwrap();
        let second_claim = commands.claim(&second_id, now + 4).unwrap().unwrap();

        assert!(!commands
            .finish_attempt(
                &first_id,
                first_claim.attempt_count,
                thalamus_core::AttemptResult::Failed,
                now + 5,
                Some("late old result"),
            )
            .unwrap());
        assert!(commands
            .finish_attempt(
                &second_id,
                second_claim.attempt_count,
                thalamus_core::AttemptResult::Completed,
                now + 6,
                None,
            )
            .unwrap());
    }

    #[test]
    fn command_status_uses_one_durable_and_one_boot_snapshot() {
        let status = status_with_commands("command-status");
        enqueue_session_command(
            &status,
            json!({
                "instance_token": "token",
                "command": "wrapup"
            }),
        )
        .unwrap();
        let snapshot = status.snapshot();
        assert_eq!(
            snapshot["ctx_commands"]["durable"]["awaiting_trigger"]["count"],
            1
        );
        assert_eq!(snapshot["ctx_commands"]["current_boot"]["queued"], 1);
        // The denominator has to reach the page, not just the struct. A field added to a
        // serialized type is published by derive and therefore easy to assume rather than
        // check -- and a counter nobody can read is the same as one that was never kept.
        assert_eq!(
            snapshot["ctx_commands"]["current_boot"]["enqueue_attempts"], 1,
            "the enqueue denominator must be visible on the status surface"
        );
        assert!(snapshot["ctx_commands"]["snapshot_error"].is_null());
    }

    #[test]
    fn status_snapshot_exposes_mid_latency_measurements() {
        let status = status_with_commands("mid-latency-status");
        let stats = status
            .mid_latency_stats
            .lock()
            .unwrap()
            .clone()
            .expect("MID stats are wired when the store boots");
        for sample in 1..=100 {
            stats.record(
                std::time::Duration::from_micros(sample),
                std::time::Duration::from_micros(sample * 2),
            );
        }

        let snapshot = status.snapshot();
        assert_eq!(
            snapshot["mid_latency"]["resolve_lock_wait_us"]["p50_us"],
            50
        );
        assert_eq!(
            snapshot["mid_latency"]["resolve_lock_wait_us"]["p99_us"],
            99
        );
        assert_eq!(
            snapshot["mid_latency"]["resolve_lock_wait_us"]["max_us"],
            100
        );
        assert_eq!(
            snapshot["mid_latency"]["resolve_lock_wait_us"]["count"],
            100
        );
        assert_eq!(snapshot["mid_latency"]["fence_us"]["p50_us"], 100);
    }

    #[test]
    fn session_resolve_null_when_no_instance_map() {
        // No transform configured → no map → an unknown token, resolved to null (not
        // an error): the op is advertised but simply resolves nothing.
        let status = status_with_instances(None);
        let out = resolve_session(&status, &json!({ "instance_token": "tok" })).unwrap();
        assert!(out["session_id"].is_null());
    }

    /// The reported capture directory is the one the sink is writing to, not the one
    /// it was asked for.
    ///
    /// A sink that cannot create its directory degrades to disabled rather than
    /// failing the gateway, so the two answers diverge exactly when it matters. An
    /// investigator reading the configured path would look somewhere nothing is
    /// written and take the empty directory for an absence of events.
    #[test]
    fn a_capture_sink_that_could_not_open_reports_no_directory() {
        // A path under a FILE cannot be created as a directory, which is the failure
        // the sink swallows.
        let file = thalamus_core::test_scratch_dir("cap");
        std::fs::write(&file, b"x").unwrap();
        let refused = CaptureSink::to_dir(file.join("dump"));
        assert!(!refused.is_enabled());
        assert!(
            refused.dir().is_none(),
            "a disabled sink must not name a directory it is not writing to"
        );

        // The positive half: a sink that DID open names its directory, so the check
        // above is about the failure rather than about `dir()` always being None.
        let good = thalamus_core::test_scratch_dir("cap-ok");
        let opened = CaptureSink::to_dir(&good);
        assert!(opened.is_enabled());
        assert_eq!(opened.dir(), Some(good.as_path()));

        let _ = std::fs::remove_file(&file);
        let _ = std::fs::remove_dir_all(&good);
    }
}
