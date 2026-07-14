#![forbid(unsafe_code)]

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
//!   AIPROXY_RESPONSE_DUMP_DIR  opt-in: raw magic-context TransformResponse bytes +
//!                        parsed coverage_ordinal per pass (a boundary-diagnostic)
//!   AIPROXY_STATE_DIR    dir for the durable failure-state file; default a temp
//!                        subdir keyed by module id
//!
//! The daemon owns this process's stdio, so stderr is invisible; every failure
//! path instead writes a readable reason into the durable failure state
//! (thalamus-core::failure).

use std::{
    error::Error,
    ffi::OsString,
    fmt,
    path::PathBuf,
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
    build_upstream_client, empty_guidance_slot, empty_pipeline_slot, empty_reduce_sink_slot,
    parse_listen_addr,
    proxy::{GuidanceSlot, ProxyState, ReduceSinkSlot},
    run_listener, CaptureSink, FailureSink, GuidanceProvider, InstanceMap, LkgStats, LkgStore,
    MidStore, PipelineSlot, ReduceSink, ReduceStats, TransformPipeline, TransformStats, Upstream,
    UsageStore,
};

mod attach_check;
mod ck_map;
mod guidance_client;
mod reduce_client;
mod subc_transform;
use attach_check::AttachCheck;
use guidance_client::{GuidanceCache, GuidanceSmoke};
use reduce_client::{spawn_reduce_sink, ReduceEnqueueSink};
use subc_client_rs::CallOptions;
use subc_protocol::{
    manifest::{
        Bindings, IdentityBinding, IdentityScope, ManagementOperation, ManagementOperationKind,
        ModuleManifest, ProviderRole, StorageBinding, StorageKind, StorageScope, TrustTier,
    },
    session::{HealthStatus, ModuleControlRequest, ModuleControlResponse},
    ErrorBody, Flags, Frame, FrameType, ModuleHelloAckBody, ModuleHelloBody, Priority,
    PROTOCOL_VERSION, SUBC_MODULE_ID_ENV,
};
use subc_protocol::{BindIdentity, RouteTarget};
use subc_transform::{DeadlineStats, SubcTransform, HARNESS_CLAUDE_CODE};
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

/// How often the in-memory maps (usage + instance) are swept for idle entries.
const MAP_SWEEP_INTERVAL: std::time::Duration = std::time::Duration::from_secs(300);
/// Evict a usage entry after this long with no new response recorded under its key.
const USAGE_IDLE_TTL_MS: i64 = 30 * 60 * 1000;
/// Evict an instance entry after this long with no parent traffic. A ctx_* tool call
/// is always downstream of a same-turn request that refreshes the entry, so idle
/// eviction only reaps dead launches, never a live one.
const INSTANCE_IDLE_TTL_MS: i64 = 30 * 60 * 1000;

/// The `session.resolve` management op: `{ instance_token } → { session_id,
/// last_traffic_ms } | { session_id: null }`. Resolves a per-launch instance token
/// (carried on CC traffic as `x-ck-instance`) to the human's active PARENT
/// conversation key, so magic-context's `ctx_*` tool handlers can scope to the live
/// conversation. Exact-match, read-only.
const SESSION_RESOLVE_OP: &str = "session.resolve";
const HELLO_CORR: u64 = 1;
const HELLO_ACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
const EGRESS_BUFFER: usize = 64;

#[tokio::main]
async fn main() -> Result<(), ModuleError> {
    if version_requested(std::env::args_os().skip(1)) {
        println!("ck-thalamus {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    let config = ModuleConfig::from_env()?;
    run(config).await
}

fn version_requested(args: impl IntoIterator<Item = OsString>) -> bool {
    args.into_iter()
        .any(|arg| arg == "--version" || arg == "-V")
}

struct ModuleConfig {
    connection_file_path: PathBuf,
    module_id: String,
    listen: String,
    capture_dir: Option<PathBuf>,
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
        let state_dir = std::env::var_os("AIPROXY_STATE_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::temp_dir().join(format!("thalamus-state-{module_id}")));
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
            connection_file_path,
            module_id,
            listen,
            capture_dir,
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
fn should_abort_proxy_on_control_exit(loop_result: &Result<(), ModuleError>) -> bool {
    loop_result.is_err()
}

async fn run(config: ModuleConfig) -> Result<(), ModuleError> {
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
    let launch_id = now_ms_i64().to_string();
    let decision_log = DecisionLog::to_dir(config.state_dir.join("decisions"), &launch_id);
    let failure = Arc::new(Mutex::new(FailureSink::open(config.failure_state_path())));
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
    let proxy_state = ProxyState {
        client: build_upstream_client(&upstream),
        upstream,
        capture: capture.clone(),
        failure: Arc::clone(&failure),
        pipeline: Arc::clone(&pipeline_slot),
        usage_store: usage_store.clone(),
        instance_map: instance_map.clone(),
        context_limit_tokens: config.context_limit_tokens,
        subagent_parse_miss: Arc::clone(&subagent_parse_miss),
        decision_log: decision_log.clone(),
        context_1m_seen: Arc::clone(&context_1m_seen),
        connection_semaphore: thalamus_core::default_connection_semaphore(),
        guidance: Arc::clone(&guidance_slot),
        reduce_sink: Arc::clone(&reduce_sink_slot),
        reduce_stats: Arc::clone(&reduce_stats),
    };
    let proxy_task = tokio::spawn(async move {
        if let Err(e) = run_listener(listener, proxy_state).await {
            // The accept loop only returns on a fatal listener error.
            eprintln!("thalamus listener stopped: {e}");
        }
    });

    // Periodic idle sweep of the two in-memory maps. They SHARE this one loop but
    // evict on INDEPENDENT clocks (usage on last-record, instance on last-traffic), so
    // a future change to one TTL/policy cannot silently move the other.
    let sweep_usage = usage_store.clone();
    let sweep_instances = instance_map.clone();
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
            }
        }
    });

    let status = Arc::new(StatusView {
        listen: config.listen.clone(),
        bound_addr,
        capture_dir: config.capture_dir.as_ref().map(|d| d.display().to_string()),
        state_path: config.failure_state_path().display().to_string(),
        failure: Arc::clone(&failure),
        transform_configured: config.transform_target.is_some(),
        value_leg: Mutex::new(None),
        value_leg_detail: Mutex::new(None),
        attach_epoch_check: Mutex::new(None),
        lkg: Mutex::new(None),
        transform_stats: Mutex::new(None),
        lkg_stats: Mutex::new(None),
        deadline_stats: Mutex::new(None),
        instance_map: instance_map.clone(),
        subagent_parse_miss: Arc::clone(&subagent_parse_miss),
        context_1m_seen: Arc::clone(&context_1m_seen),
        reduce_stats: Arc::clone(&reduce_stats),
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
        status,
        &failure,
        &pipeline_slot,
        &guidance_slot,
        &reduce_sink_slot,
        usage_store.clone(),
    )
    .await;
    drop(tx);
    // A clean control-plane shutdown must not tear down a healthy data plane: the
    // listener keeps serving (raw pass-through when the pipeline slot is empty).
    if should_abort_proxy_on_control_exit(&loop_result) {
        proxy_task.abort();
    }
    sweep_task.abort();

    if loop_result.is_ok() {
        let _ = proxy_task.await;
    }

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

/// The result of the LKG store boot: whether the managed store opened under the
/// single-writer lease and the self-check round-trip passed. Reported via
/// `proxy.status` so a consumer can independently verify managed storage is live.
#[derive(Debug, Clone)]
struct LkgBootReport {
    /// True when the store opened + migrated + a write/read self-check round-tripped.
    ok: bool,
    /// The resolved sqlite path (so a gate can inspect the real database on disk).
    store_path: String,
    /// Whether the descriptor came from the daemon (managed) or a local dev fallback.
    descriptor_source: &'static str,
    /// A readable reason when `ok` is false.
    error: Option<String>,
}

/// A read-only snapshot source for `proxy.status`.
/// Why the value leg (the compaction transform plane) is not installed, when a
/// transform IS configured. The token is the FIRST class in the health detail so fleet
/// tooling can key on it without parsing prose. `Installed` means the pipeline is live.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ValueLeg {
    /// The transform pipeline is installed and serving.
    Installed,
    /// The LKG store boot self-check failed → no store → no pipeline (the transform's
    /// mid sidecar shares the leased store, so a dead store means no compaction).
    LkgBootFailed,
    /// The transform consumer connection (or its mid-store handle) could not be stood
    /// up — the route to magic-context is not established.
    ConsumerConnectFailed,
    /// The attach-time epoch check found a STRUCTURAL mismatch (magic-context speaks a
    /// render format this build cannot reason about) → transform deliberately disabled.
    AttachEpochMismatch,
}

/// A transform-install failure carrying its value-leg CLASS, so the caller records the
/// right health token without string-matching the message.
struct InstallFailure {
    leg: ValueLeg,
    message: String,
    attach_check: Option<AttachCheck>,
}

impl ValueLeg {
    /// The stable first-token class for the health detail / status snapshot.
    fn token(&self) -> &'static str {
        match self {
            ValueLeg::Installed => "installed",
            ValueLeg::LkgBootFailed => "lkg_boot_failed",
            ValueLeg::ConsumerConnectFailed => "consumer_connect_failed",
            ValueLeg::AttachEpochMismatch => "attach_epoch_mismatch",
        }
    }
}

struct StatusView {
    listen: String,
    bound_addr: String,
    capture_dir: Option<String>,
    state_path: String,
    failure: Arc<Mutex<FailureSink>>,
    /// Whether a transform is configured at all (transform_target set). When false,
    /// there is no value leg to be off — raw passthrough is the whole contract, so a
    /// missing pipeline is NOT degraded.
    transform_configured: bool,
    /// The value-leg (transform plane) liveness, set once the install path resolves.
    /// `Installed` when the pipeline is live; a non-`Installed` value (with a transform
    /// configured) is a DEGRADED condition surfaced with its class token, so a silently
    /// off value leg (LKG boot fail, consumer connect fail, structural attach mismatch)
    /// is a first-class health signal, not an inference from empty decision logs. `None`
    /// until the install path runs (the brief pre-install window).
    value_leg: Mutex<Option<ValueLeg>>,
    /// The human-readable tail appended after the value-leg class token (e.g. the
    /// underlying error message), or empty. Kept separate from the token so the token
    /// stays a clean machine-keyable class.
    value_leg_detail: Mutex<Option<String>>,
    /// Result of the attach-time epoch probe for an installed pipeline. This makes a
    /// clean match distinguishable from a value skew without scraping supervised stderr.
    attach_epoch_check: Mutex<Option<AttachCheck>>,
    /// Filled after HELLO_ACK when the LKG store boot completes.
    lkg: Mutex<Option<LkgBootReport>>,
    /// Filled after HELLO_ACK when the transform pipeline installs; the shared
    /// per-outcome counters (rewritten / passthrough / unavailable / raw-only fence)
    /// that let a live drive prove the transform was reached. `None` when no
    /// transform is configured.
    transform_stats: Mutex<Option<Arc<TransformStats>>>,
    /// Filled alongside `transform_stats`: the LKG store hit/miss/get-fail/put-fail
    /// counters (the degrade-health monitor). `None` when no transform is configured.
    lkg_stats: Mutex<Option<Arc<LkgStats>>>,
    /// Filled alongside `transform_stats`: the per-tier transform deadline-trip
    /// counters. `None` when no transform is configured.
    deadline_stats: Mutex<Option<Arc<DeadlineStats>>>,
    /// The instance-token → conversation-key map (shared with the serve loop), read
    /// by the `session.resolve` management op. `None` when no transform is configured.
    instance_map: Option<InstanceMap>,
    /// Shared with the serve loop: the count of subagent-marked requests whose working
    /// directory could not be parsed (a prompt-format drift tripwire). Surfaced on
    /// `proxy.status`.
    subagent_parse_miss: Arc<AtomicU64>,
    /// Shared with the serve loop: the count of requests carrying the `context-1m` beta.
    /// Non-zero means a 1M-window session appeared and is running on the conservative
    /// nominal-window denominator (the cue to derive its true ceiling from live data).
    context_1m_seen: Arc<AtomicU64>,
    /// End-to-end response-tee and Magic Context enqueue counters.
    reduce_stats: Arc<ReduceStats>,
}

impl StatusView {
    /// Health verdict for the daemon's `health.check` supervision poll.
    ///
    /// The proxy's contract is to never fail the harness: every request path
    /// degrades safely to raw passthrough, and the LKG store is consulted only on
    /// that degrade path. So a failed LKG boot reduces capability (no replay) but
    /// the proxy still serves every request. It is therefore reported as `Degraded`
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
            *slot = Some(check);
        }
    }

    fn health(&self) -> (HealthStatus, Option<String>) {
        // The value leg (transform plane) is the primary health axis when a transform is
        // configured: it can be OFF while the LKG store is fine (a consumer-connect
        // failure or a structural attach-epoch mismatch), and the old health() reflected
        // only the store, so those cases surfaced as OK while the value leg was silently
        // dead. Report Degraded (never Failing — the listener still serves raw, and an
        // auto-restart would kill in-flight streams to heal an off-wire plane) with the
        // class token FIRST so fleet tooling keys on it without parsing prose.
        if self.transform_configured {
            match self.value_leg.lock().ok().and_then(|g| *g) {
                Some(ValueLeg::Installed) => return (HealthStatus::Ok, None),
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
        // No transform configured (raw passthrough is the whole contract), or the value
        // leg is not yet resolved: a dead LKG store is still Degraded on its own.
        match self.lkg.lock().ok().and_then(|g| g.clone()) {
            Some(report) if !report.ok => (
                HealthStatus::Degraded,
                Some(report.error.unwrap_or_else(|| "LKG store unhealthy".into())),
            ),
            _ => (HealthStatus::Ok, None),
        }
    }

    fn snapshot(&self) -> serde_json::Value {
        let failure = self
            .failure
            .lock()
            .ok()
            .map(|sink| sink.state().clone())
            .unwrap_or_default();
        let lkg = self.lkg.lock().ok().and_then(|g| g.clone());
        let reduce = self.reduce_stats.snapshot();
        let attach_epoch_check = self
            .attach_epoch_check
            .lock()
            .ok()
            .and_then(|check| check.clone())
            .map(|check| match check {
                AttachCheck::Ok => json!({"status": "ok", "detail": null}),
                AttachCheck::ValueSkew(detail) => {
                    json!({"status": "value_skew", "detail": detail})
                }
                AttachCheck::Unreachable(detail) => {
                    json!({"status": "unreachable", "detail": detail})
                }
                AttachCheck::Structural(detail) => {
                    json!({"status": "structural", "detail": detail})
                }
            });
        json!({
            "listen": self.listen,
            "bound_addr": self.bound_addr,
            "capture_dir": self.capture_dir,
            "state_path": self.state_path,
            "failure_count": failure.failure_count,
            "last_error": failure.last_error,
            "last_failure_at_ms": failure.last_failure_at_ms,
            "last_ok_at_ms": failure.last_ok_at_ms,
            "lkg": lkg.map(|r| json!({
                "ok": r.ok,
                "store_path": r.store_path,
                "descriptor_source": r.descriptor_source,
                "error": r.error,
            })),
            // First-class value-leg (transform plane) liveness — a transform can be OFF
            // while lkg.ok=true, so this is not inferable from the lkg block alone.
            "transform_configured": self.transform_configured,
            "transform_installed": self.value_leg.lock().ok().and_then(|g| *g)
                .map(|v| v == ValueLeg::Installed),
            "value_leg": self.value_leg.lock().ok().and_then(|g| *g).map(|v| v.token()),
            "attach_epoch_check": attach_epoch_check,
            "transform": self.transform_stats.lock().ok().and_then(|g| g.clone()).map(|s| {
                let (rewritten, passthrough, unavailable, raw_only_fence) = s.snapshot();
                json!({
                    "rewritten": rewritten,
                    "passthrough": passthrough,
                    "unavailable": unavailable,
                    "raw_only_fence": raw_only_fence,
                    "last_unavailable_reason": s.last_unavailable_reason(),
                    "last_raw_only_fence_reason": s.last_raw_only_fence_reason(),
                })
            }),
            "lkg_ops": self.lkg_stats.lock().ok().and_then(|g| g.clone()).map(|s| {
                let (hit, miss, get_fail, put_fail) = s.snapshot();
                json!({
                    "hit": hit,
                    "miss": miss,
                    "get_fail": get_fail,
                    "put_fail": put_fail,
                })
            }),
            "deadline_trips": self.deadline_stats.lock().ok().and_then(|g| g.clone()).map(|s| {
                let (nonemergency, emergency) = s.snapshot();
                json!({
                    "nonemergency": nonemergency,
                    "emergency": emergency,
                })
            }),
            "subagent_parse_miss": self.subagent_parse_miss.load(Ordering::Relaxed),
            "context_1m_seen": self.context_1m_seen.load(Ordering::Relaxed),
            "ctx_reduce": {
                "intercepted": reduce.intercepted,
                "queued": reduce.queued,
                "queue_dropped": reduce.queue_dropped,
                "parse_failed": reduce.parse_failed,
                "last_parse_error": self.reduce_stats.last_parse_error(),
                "server_queued": reduce.server_queued,
                "server_noop": reduce.server_noop,
                "server_duplicate": reduce.server_duplicate,
                "enqueue_failed": reduce.enqueue_failed,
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
    status: Arc<StatusView>,
    failure: &Arc<Mutex<FailureSink>>,
    pipeline_slot: &PipelineSlot,
    guidance_slot: &GuidanceSlot,
    reduce_sink_slot: &ReduceSinkSlot,
    usage_store: Option<UsageStore>,
) -> Result<(), ModuleError>
where
    R: AsyncRead + Unpin,
{
    send_hello(&writer, config)
        .await
        .map_err(|e| record_and_wrap(failure, format!("HELLO send: {e}")))?;
    let ack = expect_hello_ack_bounded(read_half, writer_done, HELLO_ACK_TIMEOUT)
        .await
        .map_err(|e| record_and_wrap(failure, format!("HELLO_ACK handshake: {e}")))?;

    // The HELLO_ACK carries the resolved storage descriptor (when the daemon
    // configures managed storage). Open the LKG store under the single-writer
    // lease and self-check it; record the outcome in the durable failure state
    // and the status surface. A store failure is a startup failure — the proxy
    // cannot degrade correctly without its last-known-good store.
    //
    // The opened store is HELD in `_lkg_store` for the whole serve loop: it owns
    // the single-writer lease, which must stay held for the module's lifetime (a
    // dropped store releases the lease and would let a second writer in).
    let (boot, lkg_store) = boot_lkg_store(&ack, config);
    if !boot.ok {
        if let Some(err) = &boot.error {
            if let Ok(mut sink) = failure.lock() {
                sink.fail(format!("lkg store boot: {err}"));
            }
        }
    }
    if let Ok(mut slot) = status.lkg.lock() {
        *slot = Some(boot.clone());
    }
    // A failed LKG boot means no store → no transform pipeline (the mid sidecar shares
    // the leased store). Mark the value leg off with its class so health surfaces it,
    // rather than only the lkg block reflecting it. Only meaningful when a transform is
    // configured (else raw passthrough is the whole contract).
    if !boot.ok && config.transform_target.is_some() {
        status.set_value_leg(ValueLeg::LkgBootFailed, boot.error.clone());
    }

    // LKG boot failure is NOT fatal. The proxy's core function is forwarding, and
    // raw passthrough still serves it; aborting here would cut the harness off from
    // a proxy that can still forward every request (the never-fail-harness contract,
    // and why StatusView::health reports Degraded — not Failing — for a dead store).
    // The transform's mid sidecar shares this same store, so a dead store means no
    // compaction either: on failure we keep the listener alive with NO transform
    // pipeline installed (pure raw passthrough), already reported Degraded above.
    //
    // The opened store is HELD in `_lkg_store` for the whole serve loop: it owns the
    // single-writer lease, which must stay held for the module's lifetime (a dropped
    // store releases the lease and would let a second writer in). It is `None` when
    // boot failed — there is no lease to hold in that case.
    let _lkg_store = match lkg_store {
        Some(store) => {
            // Install the transform pipeline into the running proxy: open a SECOND
            // subc connection as a CONSUMER, build a SubcTransform routing to the
            // configured transform target, and wire it with the (shared) leased
            // store. When no transform target is configured, the proxy stays a pure
            // pass-through. A consumer-connect failure is NOT fatal — the proxy
            // degrades to pass-through (better an uncompacted turn than a dead
            // proxy), recorded in the failure state.
            if let Some(target) = config.transform_target.as_deref() {
                // usage_store is Some whenever a transform target is configured (both
                // are gated on transform_target), so the transform and the proxy share
                // the one instance.
                let usage_for_transform = usage_store.as_ref().cloned().unwrap_or_default();
                match install_pipeline(
                    config,
                    target,
                    Arc::clone(&store),
                    usage_for_transform,
                    Arc::clone(&status.reduce_stats),
                )
                .await
                {
                    Ok((pipeline, deadline_stats, guidance, reduce_sink, attach)) => {
                        status.set_attach_epoch_check(attach.clone());
                        // A pure value skew installed the transform (magic-context
                        // self-folds the content transition), but it means this build's
                        // epoch expectations are stale — surface it loudly so a rebuild
                        // is scheduled. Not a failure_count bump: the leg is healthy.
                        if let AttachCheck::ValueSkew(diffs) = &attach {
                            // Loud, but NOT a failure_count bump: the leg is healthy
                            // (magic-context self-folds the content transition), the
                            // skew only means this build's expectations are stale.
                            // stderr is captured by subc supervision.
                            eprintln!(
                                "thalamus attach epoch value-skew (transform ENABLED, rebuild due): {diffs}"
                            );
                        }
                        if let Ok(mut slot) = status.transform_stats.lock() {
                            *slot = Some(pipeline.stats());
                        }
                        if let Ok(mut slot) = status.lkg_stats.lock() {
                            *slot = Some(pipeline.lkg_stats());
                        }
                        if let Ok(mut slot) = status.deadline_stats.lock() {
                            *slot = Some(deadline_stats);
                        }
                        // Fill the guidance slot BEFORE the pipeline slot. The pipeline
                        // slot is the activation commit: once a request sees the
                        // pipeline it can submit `g<hash>` to MC, so the guidance
                        // provider it reads for the wire append must already be
                        // published, or a request could submit `g<hash>` while the
                        // append finds an empty slot (a desync). Only filled when the
                        // smoke passed (else the transform was built without guidance
                        // too, so `g` stays `"0"` and this stays empty — both off).
                        if let Some(g) = guidance {
                            if let Ok(mut slot) = guidance_slot.write() {
                                *slot = Some(g as Arc<dyn GuidanceProvider>);
                            }
                        }
                        if let Ok(mut slot) = reduce_sink_slot.write() {
                            *slot = Some(reduce_sink as Arc<dyn ReduceSink>);
                        }
                        if let Ok(mut slot) = pipeline_slot.write() {
                            *slot = Some(Arc::new(pipeline));
                        }
                        // The value leg is live — record it so health() reports Ok on the
                        // transform axis (a ValueSkew still installs, so it is Installed).
                        status.set_value_leg(ValueLeg::Installed, None);
                    }
                    Err(InstallFailure {
                        leg,
                        message,
                        attach_check,
                    }) => {
                        // The transform did not install — record the CLASS so health()
                        // surfaces the value leg as Degraded with a machine-keyable token,
                        // instead of it being silently off with health reading Ok.
                        if let Some(check) = attach_check {
                            status.set_attach_epoch_check(check);
                        }
                        if let Ok(mut sink) = failure.lock() {
                            sink.fail(format!("transform install failed: {message}"));
                        }
                        status.set_value_leg(leg, Some(message));
                    }
                }
            }
            Some(store)
        }
        None => None,
    };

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

/// Resolve the storage descriptor (daemon-provided, else a local dev fallback),
/// open the LKG store under the single-writer lease, migrate it, and run a
/// write/read self-check round-trip. Returns the boot report AND the opened store
/// (which the caller must HOLD to keep the single-writer lease). On failure the
/// store handle is `None`. Never panics.
fn boot_lkg_store(
    ack: &ModuleHelloAckBody,
    config: &ModuleConfig,
) -> (LkgBootReport, Option<Arc<LkgStore>>) {
    let (descriptor, source) = match resolve_descriptor(ack, config) {
        Ok(resolved) => resolved,
        Err(e) => {
            return (
                LkgBootReport {
                    ok: false,
                    store_path: "<invalid daemon descriptor>".into(),
                    descriptor_source: "daemon",
                    error: Some(e),
                },
                None,
            );
        }
    };
    // The proxy's LKG store is sqlite (the module opens a bundled-sqlite store);
    // a non-sqlite descriptor is reported as such and LkgStore::open rejects it.
    let store_path = match &descriptor.backend {
        StorageBackend::Sqlite { path } => path.clone(),
        other => format!("<non-sqlite backend: {}>", other.label()),
    };
    match LkgStore::open(&descriptor) {
        Ok(store) => {
            // Self-check: write then read a sentinel under a reserved boot session,
            // proving the migrated table + single-writer lease are live end-to-end.
            //
            // The sentinel key is UNIQUE PER BOOT (`__self_check__:<now_ms>`), NOT a
            // fixed key. A fixed key persists across restarts, and `put`'s upsert does
            // NOT refresh `created_at_ms`, so on any restart >SERVE_RETRY_TTL_MS after
            // the first boot the immediate read-back would hit the serve-age bound in
            // `get` (which deletes + returns None for an aged entry) and fail the
            // self-check spuriously — a liveness probe must not be subject to the
            // serve-retry TTL. A fresh per-boot key is always inserted with
            // `created_at_ms == now`, so the read-back is always age ~0. Old per-boot
            // sentinels are bounded by the existing per-session LRU cap + 24h TTL.
            let now = now_ms_i64();
            let check_key = format!("__self_check__:{now}");
            let check = store
                .put("__thalamus_boot__", &check_key, b"ok", 200, now)
                .and_then(|_| store.get("__thalamus_boot__", &check_key, now));
            match check {
                Ok(Some(entry)) if entry.transformed == b"ok" => (
                    LkgBootReport {
                        ok: true,
                        store_path,
                        descriptor_source: source,
                        error: None,
                    },
                    Some(Arc::new(store)),
                ),
                Ok(_) => (
                    LkgBootReport {
                        ok: false,
                        store_path,
                        descriptor_source: source,
                        error: Some("lkg self-check read did not match write".into()),
                    },
                    None,
                ),
                Err(e) => (
                    LkgBootReport {
                        ok: false,
                        store_path,
                        descriptor_source: source,
                        error: Some(format!("lkg self-check: {e:?}")),
                    },
                    None,
                ),
            }
        }
        Err(e) => (
            LkgBootReport {
                ok: false,
                store_path,
                descriptor_source: source,
                error: Some(format!("open store: {e:?}")),
            },
            None,
        ),
    }
}

/// Resolve the LKG store descriptor. A genuinely absent daemon descriptor uses the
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

/// Open the consumer connection to the daemon and build the transform pipeline
/// routing to `target` (a ToolProvider module id). The mid sidecar and the LKG
/// table SHARE the one leased sqlite store (via the LKG store's Arc), so a second
/// open never contends the single-writer lease.
async fn install_pipeline(
    config: &ModuleConfig,
    target: &str,
    lkg: Arc<LkgStore>,
    usage_store: UsageStore,
    reduce_stats: Arc<ReduceStats>,
) -> Result<
    (
        TransformPipeline,
        Arc<DeadlineStats>,
        Option<Arc<GuidanceCache>>,
        Arc<ReduceEnqueueSink>,
        AttachCheck,
    ),
    InstallFailure,
> {
    let consumer = Arc::new(
        SubcConsumer::connect(&config.connection_file_path, ConsumerOptions::default())
            .await
            .map_err(|e| InstallFailure {
                leg: ValueLeg::ConsumerConnectFailed,
                message: format!("consumer connect: {e}"),
                attach_check: None,
            })?,
    );
    // Attach-time compatibility belt: read magic-context's `status` epochs and
    // classify them against this build's pins. A STRUCTURAL response (an absent or
    // unparseable required epoch) means the two binaries disagree on the render format,
    // so the transform is not installed. A pure VALUE skew is surfaced but the transform
    // still installs because magic-context self-folds the content transition. An
    // UNREACHABLE status op proceeds with the belt deferred: transform calls remain
    // fail-open to raw until the target becomes reachable, and final validation still
    // fences invalid provider bytes.
    // The attach probe + guidance smoke bind throwaway sessions on the transform route.
    // magic-context's route.open REJECTS a nonexistent project_root, so the probes bind
    // to the module's state_dir (always present) rather than an empty path — an empty
    // project_root makes route.open fail `invalid_project_root`, which would silently
    // leave the epoch belt deferred and guidance OFF. The real per-session guidance
    // freeze uses the actual request's project_root and is unaffected.
    let probe_root = config.state_dir.clone();
    let attach = fetch_and_classify_status(&consumer, target, &probe_root).await;
    match &attach {
        // STRUCTURAL: magic-context answered but with a format this build cannot reason
        // about (unparseable / incomplete epochs) — the binaries disagree on the
        // vocabulary. Disable the transform (raw passthrough) rather than risk a
        // mis-rendered fold.
        AttachCheck::Structural(reason) => {
            return Err(InstallFailure {
                leg: ValueLeg::AttachEpochMismatch,
                message: format!(
                    "attach epoch check structural mismatch (transform disabled): {reason}"
                ),
                attach_check: Some(attach.clone()),
            });
        }
        // UNREACHABLE: no terminal response was observed (magic-context not up yet /
        // transport down) — the NORMAL boot condition under lazy route binding +
        // supervision start-order skew, NOT an incompatibility. PROCEED (install the
        // transform); if magic-context never comes up the transform's own calls degrade
        // to raw, and if it comes up incompatible `validate_rewritten` fences bad wire.
        AttachCheck::Unreachable(reason) => {
            eprintln!(
                "thalamus attach status unreachable at boot (transform ENABLED, status belt unavailable): {reason}"
            );
        }
        AttachCheck::Ok | AttachCheck::ValueSkew(_) => {}
    }
    let mids = MidStore::from_shared(lkg.shared_store()).map_err(|e| InstallFailure {
        leg: ValueLeg::ConsumerConnectFailed,
        message: format!("mid store open: {e:?}"),
        attach_check: None,
    })?;
    // One guidance cache, shared: the transform reads its frozen `g` member when it
    // builds the render_config, and the proxy forward path reads the SAME frozen block
    // to append. One request-local resolve supplies both, or the render identity and
    // provider-bound bytes could disagree and bust the cache.
    // The guidance cache binds every guidance.get to a STABLE existing root (the
    // module's state_dir) rather than the wire request's transient project_root — see
    // GuidanceCache::bind_root. magic-context confirmed guidance.get is purely
    // (session_id, variant) keyed and a state_dir-rooted bind mints no durable state on
    // its side.
    let guidance_cache = Arc::new(GuidanceCache::new(
        Arc::clone(&consumer),
        target.to_string(),
        HARNESS_CLAUDE_CODE,
        config.state_dir.to_string_lossy().to_string(),
    ));
    // Deploy-gate smoke: guidance append activates only when magic-context honors the
    // `variant` field (the two variants differ) AND the reduce-less variant is coherent
    // (contains neither `ctx_reduce` nor the section-sign `§` marker). On a smoke
    // failure, guidance stays OFF — both the render_config `g` member (frozen `"0"`)
    // and the wire append together, so the two never disagree. The transform itself
    // still runs because guidance is additive and its absence is safe.
    // A smoke that cannot fetch is treated as fail-safe OFF.
    let guidance = match run_guidance_smoke(&guidance_cache).await {
        GuidanceSmoke::Pass => Some(Arc::clone(&guidance_cache)),
        GuidanceSmoke::Fail(reason) => {
            eprintln!(
                "thalamus guidance smoke FAILED (guidance append OFF, value leg intact): {reason}"
            );
            None
        }
    };
    let reduce_sink = spawn_reduce_sink(
        Arc::clone(&consumer),
        target.to_string(),
        HARNESS_CLAUDE_CODE.to_string(),
        config.state_dir.clone(),
        reduce_stats,
    );

    // The transform reads token-pressure under the resolved conversation key, so it
    // shares the same usage store the proxy records responses into. The proxy resolves
    // one guidance hash-and-block pair and passes the hash through TransformInput.
    let mut transform = SubcTransform::new(
        Arc::clone(&consumer),
        target.to_string(),
        Arc::new(mids),
        usage_store,
    );
    // Opt-in raw TransformResponse capture (the coverage_ordinal MC returns per pass),
    // enabled by AIPROXY_RESPONSE_DUMP_DIR. Separate knob from AIPROXY_CAPTURE_DIR so a
    // diagnostic drive can capture responses without turning on full wire capture.
    if let Some(dir) = std::env::var_os("AIPROXY_RESPONSE_DUMP_DIR") {
        transform = transform.with_response_dump(std::path::PathBuf::from(dir));
    }
    // Capture the deadline-trip counters before boxing the transform behind
    // `dyn Transform` (proxy.status surfaces them alongside the pipeline stats).
    let deadline_stats = transform.deadline_stats();
    Ok((
        TransformPipeline::new(Box::new(transform), Some(lkg)),
        deadline_stats,
        guidance,
        reduce_sink,
        attach,
    ))
}

/// Run the deploy-gate guidance smoke: fetch BOTH the `full` and `no_reduce` variants
/// and classify them (the variants must differ; the reduce-less variant must contain
/// neither `ctx_reduce` nor the section-sign `§` marker). A fetch failure on either
/// variant is a fail-safe smoke FAIL (guidance stays off; the transform still runs
/// without it). Uses a fixed probe session — the guidance content is profile-level, not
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

fn structural_attach_call_error(error: &CallError) -> Option<String> {
    match error {
        // A terminal ERROR frame means the target answered but did not provide the
        // status vocabulary required by this build. It is not an availability miss.
        CallError::Module(body) => Some(format!(
            "status op returned ERROR frame {}: {}",
            body.code, body.message
        )),
        CallError::NotSent(_)
        | CallError::OutcomeUnknown(_)
        | CallError::SubscriptionBackpressure(_)
        | CallError::StaleRouteHandle(_) => None,
    }
}

/// Fetch magic-context's `status` op on the bound ToolProvider route and classify its
/// epochs against this build's pins. A transport failure (magic-context not up yet) is
/// UNREACHABLE (proceed, don't disable — the normal boot condition), distinct from a
/// STRUCTURAL answer (magic-context replied with a format we cannot parse → disable).
/// The probe is retried a bounded number of times so the epoch belt still fires when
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
        let identity = BindIdentity {
            project_root: probe_root.to_path_buf(),
            harness: HARNESS_CLAUDE_CODE.to_string(),
            session: "thalamus-attach-probe".to_string(),
        };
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
) -> Result<(), ModuleError> {
    let body = serde_json::to_vec(&ModuleHelloBody {
        manifest: manifest(&config.module_id),
        protocol_ver: PROTOCOL_VERSION,
        // Advertise the health.check op so the daemon supervises this module's
        // liveness; the handler reports LKG-store health (see StatusView::health).
        control_ops: Some(vec![
            subc_protocol::session::MODULE_CONTROL_OP_HEALTH_CHECK.to_string()
        ]),
        launch_nonce: std::env::var(subc_protocol::SUBC_LAUNCH_NONCE_ENV)
            .ok()
            .filter(|value| !value.is_empty()),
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
        FrameType::Goodbye => Ok(true), // route goodbye: no per-route state to tear down.
        FrameType::Request if frame.header.channel == 0 => {
            handle_control_request(frame, writer, status).await?;
            Ok(true)
        }
        FrameType::Request => {
            let writer = writer.clone();
            let status = Arc::clone(status);
            tokio::spawn(async move {
                let _ = handle_status_request(frame, &writer, &status).await;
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
    let request =
        serde_json::from_slice::<ModuleControlRequest>(&frame.body).map_err(ModuleError::Json)?;
    let body = match request {
        ModuleControlRequest::RouteBind { .. } => {
            // The proxy status surface is machine-global: accept every bind.
            serde_json::to_vec(&ModuleControlResponse::RouteBindAck {})
                .map_err(ModuleError::Json)?
        }
        ModuleControlRequest::HealthCheck {} => {
            // The daemon polls this to supervise liveness. StatusView::health maps a
            // dead LKG store to Degraded (never Failing, so supervision never takes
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
/// `proxy.status` (no params) and `session.resolve` (`{ instance_token }`).
#[derive(Debug, Deserialize)]
struct StatusRequest {
    method: String,
    #[serde(default)]
    params: serde_json::Value,
}

async fn handle_status_request(
    frame: Frame,
    writer: &mpsc::Sender<Frame>,
    status: &Arc<StatusView>,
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
        PROXY_STATUS_OP => status.snapshot(),
        SESSION_RESOLVE_OP => match resolve_session(status, &request.params) {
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
                    "unknown method '{other}', expected '{PROXY_STATUS_OP}' or '{SESSION_RESOLVE_OP}'"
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
/// Scoped per project + per session because the proxy's compaction identity is
/// `{project_root, harness, session}` (the session-id key model). Storage
/// `owns_schema: true` — the module owns the LKG table schema in its managed
/// sqlite store (opened from the daemon-delivered descriptor).
fn manifest(module_id: &str) -> ModuleManifest {
    ModuleManifest {
        module_id: module_id.to_string(),
        module_version: env!("CARGO_PKG_VERSION").to_string(),
        protocol_ver: PROTOCOL_VERSION,
        trust_tier: TrustTier::FirstParty,
        provides: vec![ProviderRole::ManagementSurface {
            operations: vec![
                ManagementOperation {
                    name: PROXY_STATUS_OP.to_string(),
                    kind: ManagementOperationKind::Query,
                },
                ManagementOperation {
                    name: SESSION_RESOLVE_OP.to_string(),
                    kind: ManagementOperationKind::Query,
                },
            ],
            config_schema: json!({ "type": "object" }),
            observability: Vec::new(),
            identity_scope: vec![IdentityScope::Project, IdentityScope::Session],
        }],
        consumes: Vec::new(),
        scheduled_tasks: Vec::new(),
        bindings: Bindings {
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
        },
    }
}

fn parse_subc_arg(args: impl IntoIterator<Item = OsString>) -> Result<PathBuf, ModuleError> {
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        if arg == "--subc" {
            let value = args
                .next()
                .ok_or_else(|| ModuleError::Message("--subc requires a value".into()))?;
            return Ok(PathBuf::from(value));
        }
        if let Some(raw) = arg.to_str().and_then(|a| a.strip_prefix("--subc=")) {
            if raw.is_empty() {
                return Err(ModuleError::Message("--subc= requires a value".into()));
            }
            return Ok(PathBuf::from(raw));
        }
    }
    Err(ModuleError::Message(
        "--subc <connection-file> is required".into(),
    ))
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

    fn status_with_lkg(lkg: Option<LkgBootReport>) -> StatusView {
        let dir = std::env::temp_dir().join(format!("thalamus-health-{}", std::process::id()));
        StatusView {
            listen: "127.0.0.1:0".into(),
            bound_addr: "127.0.0.1:0".into(),
            capture_dir: None,
            state_path: dir.join("failure.json").display().to_string(),
            failure: Arc::new(Mutex::new(FailureSink::open(dir.join("failure.json")))),
            transform_configured: false,
            value_leg: Mutex::new(None),
            value_leg_detail: Mutex::new(None),
            attach_epoch_check: Mutex::new(None),
            lkg: Mutex::new(lkg),
            transform_stats: Mutex::new(None),
            lkg_stats: Mutex::new(None),
            deadline_stats: Mutex::new(None),
            instance_map: None,
            subagent_parse_miss: Arc::new(AtomicU64::new(0)),
            context_1m_seen: Arc::new(AtomicU64::new(0)),
            reduce_stats: Arc::new(ReduceStats::default()),
        }
    }

    fn test_config(label: &str) -> ModuleConfig {
        let state_dir =
            std::env::temp_dir().join(format!("ck-thalamus-test-{label}-{}", std::process::id()));
        ModuleConfig {
            connection_file_path: PathBuf::from("/tmp/subc.json"),
            module_id: "thalamus".into(),
            listen: "127.0.0.1:0".into(),
            capture_dir: None,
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
        }
    }

    fn boot(ok: bool, error: Option<&str>) -> LkgBootReport {
        LkgBootReport {
            ok,
            store_path: "/tmp/lkg.db".into(),
            descriptor_source: "test",
            error: error.map(str::to_string),
        }
    }

    #[test]
    fn version_probe_accepts_long_and_short_flags_only() {
        assert!(version_requested([OsString::from("--version")]));
        assert!(version_requested([OsString::from("-V")]));
        assert!(!version_requested([OsString::from("--subc")]));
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
    fn clean_control_exit_does_not_abort_proxy_listener() {
        assert!(!should_abort_proxy_on_control_exit(&Ok(())));
    }

    #[test]
    fn control_error_still_aborts_proxy_listener() {
        assert!(should_abort_proxy_on_control_exit(&Err(
            ModuleError::Message("read error".into())
        )));
    }

    #[test]
    fn health_ok_when_lkg_healthy() {
        let (status, detail) = status_with_lkg(Some(boot(true, None))).health();
        assert_eq!(status, HealthStatus::Ok);
        assert!(detail.is_none());
    }

    #[test]
    fn health_ok_when_lkg_not_yet_booted() {
        // Before HELLO_ACK the store boot has not run; the proxy still serves, so
        // an unfilled LKG report is Ok, not Unknown/Failing.
        let (status, _) = status_with_lkg(None).health();
        assert_eq!(status, HealthStatus::Ok);
    }

    #[test]
    fn health_degraded_never_failing_when_lkg_down() {
        // The load-bearing invariant: a dead LKG store is Degraded (Report action),
        // never Failing — a Failing verdict can drive the daemon's on_failing policy
        // to restart or disable the module, cutting the harness off from a proxy that
        // still serves every request via raw passthrough.
        let (status, detail) = status_with_lkg(Some(boot(false, Some("lease contended")))).health();
        assert_eq!(status, HealthStatus::Degraded);
        assert_eq!(detail.as_deref(), Some("lease contended"));
    }

    #[test]
    fn health_degraded_when_value_leg_off_despite_lkg_ok() {
        // The gap this fix closes: the transform plane can be OFF while the LKG store is
        // fine (a consumer-connect failure or a structural attach-epoch mismatch), and
        // the old health() reflected only the store → OK while the value leg was silently
        // dead. Now a configured-but-not-installed transform is Degraded with the class
        // token FIRST (machine-keyable), never Failing.
        for (leg, tok) in [
            (ValueLeg::ConsumerConnectFailed, "consumer_connect_failed"),
            (ValueLeg::AttachEpochMismatch, "attach_epoch_mismatch"),
            (ValueLeg::LkgBootFailed, "lkg_boot_failed"),
        ] {
            let mut s = status_with_lkg(Some(boot(true, None))); // LKG healthy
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
    fn health_ok_when_value_leg_installed() {
        let mut s = status_with_lkg(Some(boot(true, None)));
        s.transform_configured = true;
        s.set_value_leg(ValueLeg::Installed, None);
        let (status, detail) = s.health();
        assert_eq!(status, HealthStatus::Ok);
        assert!(detail.is_none());
    }

    #[test]
    fn health_ok_when_no_transform_configured_and_pipeline_absent() {
        // A pure passthrough deployment (no transform_target) has no value leg to be
        // off — a missing pipeline is the whole contract, not degraded.
        let s = status_with_lkg(Some(boot(true, None))); // transform_configured = false
        let (status, _) = s.health();
        assert_eq!(status, HealthStatus::Ok);
    }

    #[test]
    fn status_error_frame_is_structural() {
        let error = CallError::Module(ErrorBody {
            code: "unsupported_operation".into(),
            message: "status is not implemented".into(),
        });
        let reason = structural_attach_call_error(&error).expect("ERROR frame is structural");
        assert!(reason.contains("unsupported_operation"));
        assert!(reason.contains("status is not implemented"));

        let unavailable = CallError::NotSent(Box::new(std::io::Error::other("route not up")));
        assert!(structural_attach_call_error(&unavailable).is_none());
    }

    #[test]
    fn status_snapshot_exposes_attach_epoch_result() {
        let s = status_with_lkg(Some(boot(true, None)));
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

    fn status_with_instances(map: Option<InstanceMap>) -> StatusView {
        let mut s = status_with_lkg(None);
        s.instance_map = map;
        s
    }

    #[test]
    fn session_resolve_returns_parent_key_for_known_token() {
        let map = InstanceMap::new();
        // A parent request under instance "tok-1" resolved to conversation key "sid".
        map.upsert_parent("tok-1", "sid\u{241f}1783420000000", 4242);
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

    #[test]
    fn session_resolve_null_when_no_instance_map() {
        // No transform configured → no map → an unknown token, resolved to null (not
        // an error): the op is advertised but simply resolves nothing.
        let status = status_with_instances(None);
        let out = resolve_session(&status, &json!({ "instance_token": "tok" })).unwrap();
        assert!(out["session_id"].is_null());
    }
}
