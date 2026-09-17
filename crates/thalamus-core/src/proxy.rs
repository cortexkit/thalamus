//! The byte-honest context gateway engine.
//!
//! Accept a Claude Code request on a plain-HTTP loopback listener, capture the
//! inbound bytes, apply an optional complete-array context transform, append frozen
//! guidance, forward over TLS, and stream the response unchanged while teeing a
//! bounded side copy for diagnostics and response-tool interception plus an incremental,
//! bounded usage-event collector.
//!
//! Two classes of request skip the transform entirely and are forwarded unchanged.
//! Anything that is not a `POST` to `/v1/messages` is not a conversational turn, so it
//! is forwarded without being planned. A request in which Claude Code asks the model to
//! summarise the conversation so far leaves even earlier, before its session identity is
//! resolved: the transform is where this crate writes everything that outlives a single
//! request, so planning a summary request would advance that stored state as though a
//! turn had been taken. Both decisions read the body that has already been parsed, and
//! both happen before the point where an outcome could be recorded, so neither leaves a
//! row in [`crate::decision_log::DecisionLog`].
//!
//! Byte-honesty rules:
//!   - The request body is forwarded verbatim; only hop-by-hop headers and the
//!     Host (which the upstream requires) are recomputed. Content-Length is
//!     restated from the exact bytes we send.
//!   - The response is STREAMED, not buffered: SSE token-by-token delivery is a
//!     behavior we must preserve, so we pass frames through as they arrive and
//!     capture a copy, rather than collecting-then-replaying.
//!
//! The request body IS fully read before forwarding. Anthropic's Messages API is
//! self-contained (no chunked upload), and later work must rewrite the prefix,
//! which requires the whole array in hand — so buffering the request is correct,
//! not a shortcut. The RESPONSE is what must never be buffered.

use std::{
    convert::Infallible,
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{
    body::{Body, Frame, Incoming},
    header::{HeaderMap, HeaderName, HeaderValue, HOST},
    Request, Response, StatusCode,
};
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::{TokioExecutor, TokioIo},
};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

use crate::{
    cache_probe::decode_body,
    capture::{now_ms, CaptureSink, RequestMeta, ResponseMeta},
    decision_log::{DecisionLog, DecisionRow},
    failure::FailureSink,
    guidance::{
        append_system_block, consolidate_system_anchor, AppendOutcome, GuidanceMaterial,
        GuidanceProvider,
    },
    identity::{
        exact_instance_token_from_headers, extract_identity, AgentClass, INSTANCE_TOKEN_HEADER,
    },
    ingress::{IngressAllocator, RequestStamp},
    instance_map::InstanceMap,
    lineage_cohort::LineageRequest,
    outbound::validate_anthropic_outbound,
    pipeline::{ForwardPlan, TransformPipeline},
    reduce_intercept::{parse_reduce_calls, ReduceSink, ReduceStats},
    tool_surface::{classify_ctx_reduce_tool, ReduceToolSurface},
    transform::TransformGeometry,
    usage_facts::UsageFactSlot,
    usage_store::{ObservedPass, UsageRecordCausality, UsageStore},
    usage_stream::{EncodedUsageStream, StreamStatus, UsageFactStats},
};

/// The default fill denominator for the transform's usage signal
/// (`current_total_input_tokens / context_limit`) on a 200k-window model.
///
/// This is NOT the raw 200k window. Claude Code reserves roughly a 33k buffer against
/// the model window, so the effective input ceiling for a 200k model is
/// `round(0.835 * 200_000) = 167_000` — measured on a live drive whose last successful
/// request was 163,654 tokens. Using the raw 200k here made magic-context's
/// emergency-fold trigger (>=95% = 190k) structurally unreachable, so a low-substance
/// session climbed past the point of no return without ever folding. At 167k the normal
/// ~80% trigger lands at ~133k, which is real headroom.
///
/// The buffer is what the harness spends on compacting itself. It used to be denied that
/// chance (the wrapper disabled native compaction), and then the ceiling was a wall: a
/// session that reached it refused to send anything further. Compaction is enabled now,
/// so the same number is the point where the harness compacts rather than where it dies.
/// The denominator is unchanged either way — it describes when this gateway should fold,
/// and folding before the harness has to is still the outcome worth having.
///
/// Overridable via `ProxyState.context_limit_tokens` (env `AIPROXY_CONTEXT_LIMIT_TOKENS`)
/// so a bounded fold-demonstration drive can scale the DENOMINATOR down (the measured
/// token COUNT stays real) to reach the execute band in a few turns.
///
/// 1M-window models are handled separately: the 0.835 fraction is verified for 200k
/// ONLY (CC's buffer fraction differs for large-output models and is not derivable
/// without decompiling), so a `context-1m` request uses its nominal window with NO
/// haircut — see [`context_limit_for_request`]. That biases to UNDER-trigger (safe:
/// fail-open to raw), never over-trigger (harm: premature fold).
pub const DEFAULT_CONTEXT_LIMIT_TOKENS: u64 = 167_000;

/// The nominal denominator for a `context-1m` request: the raw 1M window with NO
/// 0.835 haircut. The haircut is verified for 200k only; CC's reserved buffer for
/// large-output models is a different fraction we cannot derive without decompiling,
/// so we deliberately use the FULL window here. Consequence: a 1M session reads a
/// conservatively-LOW fill% (e.g. 300k reads 30%, not ~36%), biasing to under-trigger.
/// That is the safe direction — under-trigger fails open to raw; over-trigger would
/// fold a barely-full session and destroy real context. When a real 1M session
/// appears its true ceiling is derived empirically from the decision log's
/// last-success fill (the same method that pinned 167k), then promoted to a constant.
pub const CONTEXT_WINDOW_1M_NOMINAL: u64 = 1_000_000;

/// The provider's actual window for a standard Claude Code request: where a turn stops
/// being assemblable at all.
///
/// Distinct from [`DEFAULT_CONTEXT_LIMIT_TOKENS`], which is where this gateway starts
/// folding. Both were needed to explain two real forwards: 176,132 tokens recovered on
/// the next pass, 191,354 ended its session permanently and `--continue` refused it.
/// Both were past the fold denominator, so that number cannot tell them apart -- what
/// separates them is whether the headroom left under this one fits another turn.
pub const PROVIDER_WINDOW_TOKENS: u64 = 200_000;

/// The `anthropic-beta` capability token Claude Code negotiates for a 1,000,000-token
/// context window. Its PRESENCE (not its exact value beyond the family) switches the
/// fill denominator onto the 1M-nominal path.
const CONTEXT_1M_BETA: &str = "context-1m";

/// The `anthropic-beta` token that makes a one-hour cache marker legal.
///
/// The provider's marker vocabulary is `5m` and `1h`, but `1h` is gated: without this
/// token an hour-long ttl is refused, and a refused rewritten body costs the turn. Claude
/// Code sends the token on every request today, which is the only reason this leg holds
/// hour-long caches at all -- so it is read per request rather than assumed, and a release
/// that stopped sending it degrades the ttl instead of breaking the session.
const EXTENDED_CACHE_TTL_BETA: &str = "extended-cache-ttl";

/// Whether this request may carry a marker with an extended (one hour) ttl.
pub fn extended_cache_ttl_offered(headers: &[(String, String)]) -> bool {
    headers.iter().any(|(k, v)| {
        k.eq_ignore_ascii_case("anthropic-beta")
            && v.split(',')
                .any(|tok| tok.trim().starts_with(EXTENDED_CACHE_TTL_BETA))
    })
}

/// Resolve the fill denominator for a single request from the configured limit and
/// the request headers. Returns `(denominator, is_1m)`.
///
/// A request carrying a `context-1m` `anthropic-beta` token uses
/// [`CONTEXT_WINDOW_1M_NOMINAL`] (no haircut, under-trigger-biased). Otherwise it uses
/// `configured` (the 167k default, or the `AIPROXY_CONTEXT_LIMIT_TOKENS` override for a
/// bounded fold-demonstration). The override and the 1M path do not co-occur in
/// practice (a demo drives a 200k model; a real 1M session runs unoverridden prod), and
/// if they ever did the 1M-nominal wins — the safe (under-trigger) direction.
///
/// Pure. The DURABLE latch (a lineage that ever saw 1M keeps the larger denominator for
/// life, so a hypothetical mid-session beta drop cannot briefly shrink the denominator
/// and false-trigger) is enforced in `UsageStore::record` via a monotonic max, not here.
/// Resolve both ceilings for one request: where folding should start, and where the
/// provider stops accepting another turn at all.
///
/// The soft number keeps honouring the configured override, so lowering it still makes
/// this gateway fold sooner exactly as before. The override does NOT move the hard
/// number, which describes the provider rather than this gateway's choices.
///
/// An override above the provider window is reported as-is rather than clamped. Both
/// numbers stay true, and the effect is that the hard limit is reached before folding
/// would have started -- the safe direction, since acting early costs a fold and acting
/// late costs the session.
///
/// The 1M path reports the two as equal because no lower provider limit has ever been
/// measured for that window. Equal says there is only one known number; inventing a gap
/// would claim a limit nobody here has observed.
pub fn geometry_for_request(configured: u64, headers: &[(String, String)]) -> TransformGeometry {
    let (usable_soft, is_1m) = context_limit_for_request(configured, headers);
    if is_1m {
        return TransformGeometry {
            usable_soft,
            usable_hard: usable_soft,
            derivation: format!(
                "claude-code/context-1m beta present; soft = hard = nominal {usable_soft} window, \
                 no harness-buffer haircut verified for this window"
            ),
        };
    }
    TransformGeometry {
        usable_soft,
        usable_hard: PROVIDER_WINDOW_TOKENS,
        derivation: format!(
            "claude-code/{PROVIDER_WINDOW_TOKENS} window; soft = {usable_soft} \
             (harness compaction buffer held back from the window)"
        ),
    }
}

pub fn context_limit_for_request(configured: u64, headers: &[(String, String)]) -> (u64, bool) {
    let is_1m = headers.iter().any(|(k, v)| {
        k.eq_ignore_ascii_case("anthropic-beta")
            && v.split(',')
                .any(|tok| tok.trim().starts_with(CONTEXT_1M_BETA))
    });
    if is_1m {
        (CONTEXT_WINDOW_1M_NOMINAL, true)
    } else {
        (configured, false)
    }
}

/// Default cap for one buffered local request body (64 MiB). Claude Code's real
/// `/v1/messages` payloads are far smaller; this only trips on a malformed or
/// hostile loopback client. Set `AIPROXY_MAX_REQUEST_BODY_BYTES` to raise or
/// lower the ceiling without recompiling.
const DEFAULT_MAX_REQUEST_BODY_BYTES: usize = 64 * 1024 * 1024;
const REQUEST_BODY_BYTES_ENV: &str = "AIPROXY_MAX_REQUEST_BODY_BYTES";

/// Bound the TOTAL time spent reading one local request body so a never-ending
/// chunked upload cannot pin the proxy forever.
const REQUEST_BODY_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Max wait for upstream response headers (not total stream duration). A hung
/// upstream must not pin the harness indefinitely.
const DEFAULT_UPSTREAM_RESPONSE_HEADER_TIMEOUT: Duration = Duration::from_secs(120);
const UPSTREAM_RESPONSE_HEADER_TIMEOUT_ENV: &str = "AIPROXY_UPSTREAM_RESPONSE_HEADER_TIMEOUT_SECS";

fn upstream_response_header_timeout() -> Duration {
    std::env::var(UPSTREAM_RESPONSE_HEADER_TIMEOUT_ENV)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_UPSTREAM_RESPONSE_HEADER_TIMEOUT)
}

/// Hop-by-hop headers that must not be forwarded (RFC 9110 §7.6.1), the two we
/// always recompute (`host`, `content-length`), and the proxy-internal instance
/// token (`x-ck-instance`) which is read for session tracking and must never reach
/// the provider.
const STRIP_HEADERS: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length",
    INSTANCE_TOKEN_HEADER,
];

/// The decision-log label for an agent class.
fn agent_class_label(agent: &AgentClass) -> &'static str {
    match agent {
        AgentClass::Parent => "parent",
        AgentClass::Subagent(_) => "subagent",
        AgentClass::Untrusted => "untrusted",
    }
}

/// Count the wire `messages` array length and how many carry `role: "system"` — the
/// escalating mid-array-system shape, visible in the decision log without re-reading
/// the body. A malformed/absent array reports `(0, 0)`.
fn message_shape(body_json: &serde_json::Value) -> (usize, usize) {
    let Some(msgs) = body_json.get("messages").and_then(|m| m.as_array()) else {
        return (0, 0);
    };
    let sys = msgs
        .iter()
        .filter(|m| m.get("role").and_then(|r| r.as_str()) == Some("system"))
        .count();
    (msgs.len(), sys)
}

/// Collect the lowercased header names nominated by any `Connection` header. Per
/// RFC 9110 §7.6.1 these are hop-by-hop for this connection and must be stripped
/// before forwarding, in addition to the fixed [`STRIP_HEADERS`] set. Returns a set
/// of owned lowercased names (`Connection: keep-alive, X-Foo` → {"keep-alive",
/// "x-foo"}). The `connection` header itself is already in `STRIP_HEADERS`.
fn connection_nominated_headers(headers: &HeaderMap) -> std::collections::HashSet<String> {
    let mut nominated = std::collections::HashSet::new();
    for value in headers.get_all(hyper::header::CONNECTION).iter() {
        if let Ok(s) = value.to_str() {
            for token in s.split(',') {
                let token = token.trim();
                if !token.is_empty() {
                    nominated.insert(token.to_ascii_lowercase());
                }
            }
        }
    }
    nominated
}

/// Upstream target for forwarding.
#[derive(Debug, Clone)]
pub struct Upstream {
    /// URL scheme, `https` for the real Anthropic path, `http` only for hermetic
    /// tests against a loopback mock upstream.
    pub scheme: String,
    /// Host header + TLS SNI, e.g. `api.anthropic.com`.
    pub host: String,
    /// Upstream port (443 for Anthropic).
    pub port: u16,
}

impl Default for Upstream {
    fn default() -> Self {
        Self {
            scheme: "https".to_string(),
            host: "api.anthropic.com".to_string(),
            port: 443,
        }
    }
}

impl Upstream {
    /// A plain-HTTP loopback upstream, for hermetic proxy tests only.
    pub fn http_loopback(port: u16) -> Self {
        Self {
            scheme: "http".to_string(),
            host: format!("127.0.0.1:{port}"),
            port,
        }
    }

    /// A plain-HTTP upstream from a `host:port` string, for hermetic e2e where the
    /// module forwards to a loopback mock (via AIPROXY_UPSTREAM_HTTP). The port is
    /// parsed for completeness; the host string (with port) drives forwarding.
    pub fn http_from_hostport(hostport: &str) -> Self {
        let port = hostport
            .rsplit_once(':')
            .and_then(|(_, p)| p.parse::<u16>().ok())
            .unwrap_or(80);
        Self {
            scheme: "http".to_string(),
            host: hostport.to_string(),
            port,
        }
    }

    /// The Host header value to send upstream. For the real HTTPS path this is the
    /// bare host; for a `host:port` loopback it carries the port (mocks bind an
    /// ephemeral one).
    fn host_header(&self) -> &str {
        &self.host
    }
}

/// The HTTPS client used to forward to the upstream. Built once, cloned per
/// request (cheap: it wraps an Arc'd connection pool).
pub type UpstreamClient = Client<hyper_rustls::HttpsConnector<HttpConnector>, Full<Bytes>>;

/// Build the rustls-backed client for upstream forwarding. Allows both `https`
/// (the real Anthropic path) and `http` (loopback mock upstreams in hermetic
/// tests); the real config always points at an `https` upstream.
pub fn build_upstream_client(upstream: &Upstream) -> UpstreamClient {
    let builder = hyper_rustls::HttpsConnectorBuilder::new();
    let builder = if upstream.scheme == "http" {
        let tls = rustls::ClientConfig::builder()
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth();
        builder.with_tls_config(tls)
    } else {
        builder
            .with_native_roots()
            .expect("native root certificates must load for upstream TLS")
    };
    let https = builder.https_or_http().enable_http1().build();
    Client::builder(TokioExecutor::new()).build(https)
}

/// Shared per-proxy state handed to each connection.
#[derive(Clone)]
pub struct ProxyState {
    pub upstream: Upstream,
    pub client: UpstreamClient,
    pub capture: CaptureSink,
    pub failure: Arc<Mutex<FailureSink>>,
    /// The transform-or-current-raw pipeline, behind a
    /// shared slot filled AFTER the module's HELLO_ACK (the pipeline needs the
    /// leased store + the consumer connection, both available only post-handshake).
    /// While empty — and always, when no transform is configured — the proxy is a
    /// pure byte-honest pass-through (P0/P1 behavior). The listener binds before
    /// the handshake, so an early request simply forwards raw.
    pub pipeline: PipelineSlot,
    /// Whether this gateway is configured to manage context at all.
    ///
    /// Distinct from whether a pipeline is currently installed. A gateway with no
    /// transform configured is a plain forwarder and forwards raw, which is a legitimate
    /// deployment. A gateway that was CONFIGURED to manage context and has no pipeline
    /// has failed at something it was asked to do, and forwarding raw there hands the
    /// provider a conversation the agent has not been working in.
    pub transform_required: bool,
    /// Per-session latest-usage tracker (the transform's fold pressure signal),
    /// updated from each response's `message_start` usage. `None` when no transform
    /// is configured (usage is only meaningful for the fold decision).
    pub usage_store: Option<UsageStore>,
    /// Durable provider-usage ledger, filled after the daemon supplies the shared leased
    /// database. Accounting reads the slot only at response termination so a stream that
    /// began during handshake can still be written after storage becomes available.
    pub usage_facts: UsageFactSlot,
    /// Outcomes reported by the response collectors themselves.
    pub usage_fact_stats: Arc<UsageFactStats>,
    /// The instance-token → conversation-key map backing `session.resolve`. Upserted
    /// on each PARENT request carrying a valid `x-ck-instance`, so a magic-context
    /// `ctx_*` tool call can resolve the human's active conversation. `None` when no
    /// transform is configured (the facade is only meaningful with compaction).
    pub instance_map: Option<InstanceMap>,
    /// Where a delivered pressure notice waits until the next request reports it.
    pub channel2_ledger: crate::Channel2Ledger,
    /// The context-window denominator for the usage fill signal. Defaults to
    /// [`DEFAULT_CONTEXT_LIMIT_TOKENS`]; set lower for a bounded fold-demonstration
    /// drive (scales the denominator, never the measured token count).
    pub context_limit_tokens: u64,
    /// Counts SUBAGENT-marked requests that yielded NO `project_root` — i.e. we
    /// recognized the turn as a subagent (via `cc_is_subagent`) but could not parse
    /// its working directory, so it fell through to raw pass-through instead of being
    /// compacted. A subagent always runs inside the project directory, so a miss here
    /// is definitionally a prompt-format drift (exactly the class that made subagents
    /// silently non-compactable once). Surfaced on `proxy.status` so the next CC
    /// format change shows up as a metric, not as silently-raw subagents. Parents are
    /// deliberately NOT counted: a parent's first small-prompt turn legitimately
    /// carries no working-directory line, which would false-positive the tripwire.
    pub subagent_parse_miss: Arc<AtomicU64>,
    /// Requests recognised as the harness asking for a summary of its own conversation.
    ///
    /// Such a request is set aside rather than transformed, which leaves no trace in the
    /// per-turn decision record. Counting it is what makes the skip observable at all, and
    /// a count that stays flat while conversations are visibly being compacted means the
    /// instruction text has moved and the requests are being treated as turns again.
    pub compaction_seen: Arc<AtomicU64>,
    pub compaction_answered: Arc<AtomicU64>,
    /// Summary requests recognised here, waiting for the turn that follows them.
    ///
    /// The request that replaces a conversation's history arrives AFTER the one asking
    /// for the summary, so the two halves are separate requests and only the second one
    /// reaches the transform. Noting the first here is what lets the second say whether a
    /// compaction caused it, rather than a rewind or a resumed session — a distinction
    /// that decides whether the earlier conversation's history is carried forward or
    /// deliberately left behind.
    ///
    /// Empty when nothing consumes it, in which case every replacement reports as
    /// unexplained, which is the safe direction.
    pub compaction_observations: crate::compaction_observation::CompactionObservations,
    /// Reads by the model of the harness's own conversation transcript, split by whether
    /// the conversation had already been compacted.
    ///
    /// The harness stores its summary alongside an instruction naming a transcript file
    /// for anything the summary does not carry, and that file holds the conversation
    /// verbatim. A read after compaction is therefore the model restoring the raw history
    /// the served context replaced; a read before it is odd but harmless. The reads look
    /// like ordinary file access everywhere else, so these counts are the only place the
    /// rate is visible, and the guidance against it is otherwise unmeasurable.
    pub transcript_reads_before_compaction: Arc<AtomicU64>,
    pub transcript_reads_after_compaction: Arc<AtomicU64>,
    /// The durable per-turn decision log: one JSONL row per compaction-candidate
    /// turn, written off the hot path to a restart-surviving per-launch file. Disabled
    /// (a no-op) when no log directory is configured.
    pub decision_log: DecisionLog,
    /// Count of requests seen carrying the `context-1m` beta (a 1M-window session). The
    /// 1M fill denominator is nominal-window-with-no-haircut (its true ceiling is not yet
    /// empirically derived), so this counter makes a 1M session observable the instant it
    /// appears — the signal to derive and promote its real ceiling from live data.
    pub context_1m_seen: Arc<AtomicU64>,
    /// Limits concurrent in-flight connection handlers (defense in depth on loopback).
    pub connection_semaphore: Arc<Semaphore>,
    /// The guidance provider, filled after the handshake like `pipeline`. When present,
    /// its frozen per-session block is appended to the outbound `system` array on every
    /// forwarding path (transformed, raw passthrough, or degrade) because the block is a
    /// property of the outbound wire, not transform health. Toggling its presence with
    /// transform health would change `system` bytes and bust the prompt cache. Empty means
    /// the request body is forwarded without a guidance append.
    pub guidance: GuidanceSlot,
    /// Late-filled nonblocking bridge from completed model-response tool calls to the
    /// module-owned worker that persistently queues the requested context removals.
    /// Empty until the transform implementation installs.
    pub reduce_sink: ReduceSinkSlot,
    /// Shared interception/enqueue counters surfaced on `proxy.status`.
    pub reduce_stats: Arc<ReduceStats>,
    /// Allocates request ordering numbers and arrival timestamps before body collection.
    pub ingress_allocator: Arc<IngressAllocator>,
}

/// A shared, late-filled holder for the transform pipeline. The listener starts
/// before the handshake completes; this lets the module install the pipeline once
/// the store + consumer exist without restarting the listener.
pub type PipelineSlot = Arc<std::sync::RwLock<Option<Arc<TransformPipeline>>>>;

/// An empty pipeline slot (no transform installed yet / ever).
pub fn empty_pipeline_slot() -> PipelineSlot {
    Arc::new(std::sync::RwLock::new(None))
}

/// A shared, late-filled holder for the guidance provider. Like [`PipelineSlot`],
/// it is filled after the handshake (the guidance fetch needs the consumer). While
/// empty, and always when no transform is configured, no guidance is appended.
pub type GuidanceSlot = Arc<std::sync::RwLock<Option<Arc<dyn GuidanceProvider>>>>;

/// An empty guidance slot (no guidance provider installed yet / ever).
pub fn empty_guidance_slot() -> GuidanceSlot {
    Arc::new(std::sync::RwLock::new(None))
}

/// A shared, late-filled nonblocking sink for intercepted `ctx_reduce` calls.
pub type ReduceSinkSlot = Arc<std::sync::RwLock<Option<Arc<dyn ReduceSink>>>>;

/// An empty reduce sink slot (no transform implementation installed yet or ever).
pub fn empty_reduce_sink_slot() -> ReduceSinkSlot {
    Arc::new(std::sync::RwLock::new(None))
}

const DEFAULT_MAX_CONCURRENT_CONNECTIONS: usize = 256;
const MAX_CONCURRENT_CONNECTIONS_ENV: &str = "AIPROXY_MAX_CONCURRENT_CONNECTIONS";

/// Default bounded concurrency for accepted TCP connections.
pub fn default_connection_semaphore() -> Arc<Semaphore> {
    Arc::new(Semaphore::new(max_concurrent_connections()))
}

/// A distinct job pool bound to the same validated connection-limit configuration.
pub fn default_durable_job_gate() -> crate::d5_admission::DurableJobGate {
    crate::d5_admission::DurableJobGate::new(
        std::num::NonZeroUsize::new(max_concurrent_connections())
            .expect("connection limit is positive"),
    )
}

fn max_concurrent_connections() -> usize {
    std::env::var(MAX_CONCURRENT_CONNECTIONS_ENV)
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_MAX_CONCURRENT_CONNECTIONS)
}

/// Run the proxy accept loop on `listener` until it errors. Each accepted
/// connection is served concurrently; a per-connection error is recorded to the
/// failure sink and does not stop the listener.
pub async fn run_listener(listener: TcpListener, state: ProxyState) -> std::io::Result<()> {
    let mut accept_backoff = Duration::from_millis(50);
    const ACCEPT_BACKOFF_CAP: Duration = Duration::from_secs(1);
    loop {
        match listener.accept().await {
            Ok((stream, _peer)) => {
                accept_backoff = Duration::from_millis(50);
                let state = state.clone();
                let permit = state
                    .connection_semaphore
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("connection semaphore closed");
                tokio::spawn(async move {
                    let _permit = permit;
                    serve_connection(stream, state).await;
                });
            }
            Err(e) => {
                if e.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                if let Ok(mut sink) = state.failure.lock() {
                    sink.fail(format!("listener accept: {e}"));
                }
                tokio::time::sleep(accept_backoff).await;
                accept_backoff = (accept_backoff * 2).min(ACCEPT_BACKOFF_CAP);
            }
        }
    }
}

async fn serve_connection(stream: TcpStream, state: ProxyState) {
    let io = TokioIo::new(stream);
    let service = hyper::service::service_fn(move |req: Request<Incoming>| {
        let state = state.clone();
        async move { Ok::<_, Infallible>(handle(req, state).await) }
    });
    if let Err(err) = hyper::server::conn::http1::Builder::new()
        .serve_connection(io, service)
        .await
    {
        // A connection-level protocol error (client hangup mid-stream, etc.) is
        // expected churn, not a proxy failure; we don't pollute the failure file
        // with it.
        let _ = err;
    }
}

/// Handle one gateway request end-to-end: capture, forward, stream back.
///
/// Never returns `Err`: upstream/proxy failures become a recorded 502, while a
/// malformed local request body is rejected with a local 4xx response. A panic or
/// propagated `Err` here would tear down the connection with no visible reason.
pub async fn handle(req: Request<Incoming>, state: ProxyState) -> Response<ProxyBody> {
    match forward(req, &state).await {
        Ok(resp) => resp,
        Err(ForwardError::Local(resp)) => *resp,
        Err(ForwardError::Upstream(reason)) => {
            if let Ok(mut sink) = state.failure.lock() {
                sink.fail(reason.clone());
            }
            if reason.contains("timed out") {
                gateway_timeout(&reason)
            } else {
                bad_gateway(&reason)
            }
        }
    }
}

enum ForwardError {
    Local(Box<Response<ProxyBody>>),
    Upstream(String),
}

enum RequestBodyError {
    TooLarge { limit_bytes: usize },
    Timeout { timeout: Duration },
    Read(String),
}

/// Assemble the exact bytes bound for the provider: guidance, anchor, and any notice.
///
/// One function so the validity gate and the send can never be handed different bodies.
/// The notice goes last because it is the only part whose absence is acceptable: if it
/// cannot be placed the request is still correct, merely quieter.
fn assemble_outbound(
    body: &[u8],
    guidance_block: Option<&[u8]>,
    notice: Option<&crate::Channel2Directive>,
) -> Vec<u8> {
    let with_guidance = append_guidance_to_body(body, guidance_block);
    let Some(notice) = notice else {
        return with_guidance;
    };
    match crate::channel2::append_pressure_notice(&with_guidance, &notice.text) {
        AppendOutcome::Appended(bytes) => bytes,
        AppendOutcome::Skipped => with_guidance,
    }
}

fn append_guidance_to_body(body: &[u8], guidance_block: Option<&[u8]>) -> Vec<u8> {
    let body = match guidance_block {
        Some(block) => match append_system_block(body, block) {
            AppendOutcome::Appended(bytes) => bytes,
            AppendOutcome::Skipped => body.to_vec(),
        },
        None => body.to_vec(),
    };
    // After the append, so the anchor lands on the guidance block rather than on whatever
    // was last before it. The guidance is part of the stable prefix and belongs inside the
    // span the anchor covers.
    //
    // This frees one of the provider's four breakpoints for a message anchor. The
    // transform budgets for that with `consolidated_system_marker_count`, so the two must
    // agree about the resulting layout: if this stops running, the budget over-reserves
    // and the newest message anchor is the one that goes missing.
    match consolidate_system_anchor(&body) {
        AppendOutcome::Appended(bytes) => bytes,
        AppendOutcome::Skipped => body,
    }
}

fn usage_exchange_id(
    capture: &CaptureSink,
    capture_id: Option<u64>,
    request_stamp: Option<&RequestStamp>,
) -> Option<u64> {
    if capture.is_enabled() {
        // A boot that started in the capture-id namespace must never switch to ingress
        // ids: an exhausted capture counter could otherwise collide with a fact already
        // written under a small capture id and INSERT OR IGNORE would hide the loss.
        capture_id
    } else {
        request_stamp.map(|stamp| stamp.request_sequence)
    }
}

async fn forward(
    req: Request<Incoming>,
    state: &ProxyState,
) -> Result<Response<ProxyBody>, ForwardError> {
    let mut ordinary_phase = None;
    let request_stamp = state.ingress_allocator.allocate();
    let exchange_id = state.capture.next_exchange();
    let usage_exchange_id = usage_exchange_id(&state.capture, exchange_id, request_stamp.as_ref());

    let (parts, body) = req.into_parts();
    let method = parts.method.clone();
    let path = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| parts.uri.path().to_string());

    // Buffer the request body verbatim (self-contained Anthropic request), but
    // bound the local upload by size and total read time so a loopback client
    // cannot OOM or stall the proxy.
    let body_bytes = collect_request_body_with_limits(
        body,
        request_body_limit_bytes(),
        REQUEST_BODY_READ_TIMEOUT,
    )
    .await
    .map_err(|err| ForwardError::Local(Box::new(rejected_request(err))))?;

    // Capture the inbound request (headers in wire order). Sensitive values are
    // redacted in the capture copy only; forwarding uses `parts.headers` verbatim.
    let req_headers = header_pairs(&parts.headers);
    let exact_instance_token = exact_instance_token_from_headers(
        req_headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str())),
    );
    let capture_req_headers = header_pairs_for_capture(&parts.headers);
    if let Some(id) = exchange_id {
        state.capture.write_request(
            &RequestMeta {
                exchange_id: id,
                method: method.as_str(),
                path: &path,
                headers: &capture_req_headers,
                body_len: body_bytes.len(),
                received_at_ms: now_ms(),
            },
            &body_bytes,
        );
    }

    // Compactable Anthropic requests use the configured transform. A wrapper-managed
    // conversation with no safe scope is refused below; unrelated or explicit side requests
    // remain raw, while transform failures and fences are refused on the planned path.
    let mut forward_plan = None;

    let mut d5_send_scope = None;
    let mut d5_proof_required = false;
    let mut forward_bytes = body_bytes.clone();
    // `no_reduce` is the safe wire fallback for every raw, degraded, fenced, or
    // provider-retried path. `full` is request-local and can be selected only after a
    // healthy active transform response authorizes the destructive surface.
    let mut no_reduce_guidance = GuidanceMaterial::none();
    let mut requested_full_guidance = GuidanceMaterial::none();
    let mut primary_guidance = GuidanceMaterial::none();
    // Only the Messages API owns conversation transformation and guidance. Other
    // endpoints can carry the same JSON shape but must remain byte-verbatim and stateless.
    let is_messages_request = method == hyper::Method::POST && parts.uri.path() == "/v1/messages";
    // Parsed once here and shared by everything below that needs it. Both readers want the
    // same bytes, and a second parse of a request body that reaches megabytes is a cost
    // paid on every turn.
    let messages_body = is_messages_request
        .then(|| serde_json::from_slice::<serde_json::Value>(&body_bytes).ok())
        .flatten();
    // Counted for every conversational request, not only those the transform handles:
    // this measures what the MODEL does, and a model reads the transcript for the same
    // reasons whether the transform is installed, degraded, or absent. Reading it only on
    // the transform path would report zero for exactly the periods worth measuring.
    if let Some(body_json) = messages_body.as_ref() {
        let reads = crate::transcript_read::count_transcript_reads(body_json);
        if reads.before_compaction > 0 {
            state
                .transcript_reads_before_compaction
                .fetch_add(reads.before_compaction, Ordering::Relaxed);
        }
        if reads.after_compaction > 0 {
            state
                .transcript_reads_after_compaction
                .fetch_add(reads.after_compaction, Ordering::Relaxed);
        }
    }

    let pipeline = if is_messages_request {
        state.pipeline.read().ok().and_then(|g| g.clone())
    } else {
        None
    };
    let request_identity = messages_body.as_ref().and_then(|body_json| {
        extract_identity(
            req_headers.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            body_json,
        )
    });
    // Opaque or malformed managed bodies cannot fall through merely because the
    // ordinary JSON view could not classify a hidden compaction instruction.
    if state.transform_required && is_messages_request && messages_body.is_none() {
        return Ok(d5_preservation_unavailable());
    }
    // An invalid native agent cannot be associated with parent custody. This
    // boundary precedes both the ordinary transform and local summary selection.
    if state.transform_required
        && request_identity
            .as_ref()
            .is_some_and(|identity| matches!(identity.agent, AgentClass::Untrusted))
    {
        return Ok(d5_preservation_unavailable());
    }
    let is_summary_request = messages_body
        .as_ref()
        .is_some_and(crate::compaction::is_compaction_request);
    // The native resolver does not produce a distinct subagent successor. Refuse
    // before preservation work rather than emit a marker that cannot be redeemed.
    if state.transform_required
        && is_summary_request
        && request_identity
            .as_ref()
            .is_some_and(|identity| matches!(identity.agent, AgentClass::Subagent(_)))
    {
        state.compaction_seen.fetch_add(1, Ordering::Relaxed);
        return Ok(d5_preservation_unavailable());
    }
    if state.transform_required && is_summary_request && pipeline.is_none() {
        state.compaction_seen.fetch_add(1, Ordering::Relaxed);
        return Ok(d5_preservation_unavailable());
    }
    // Multi-message turns on a configured context route need a native scope even
    // without wrapper correlation. Unscoped one-message side requests remain separate;
    // a one-message request that actually enters the scoped transform is finalized below.
    let is_managed_conversation_turn = (state.transform_required || pipeline.is_some())
        && messages_body.as_ref().is_some_and(|body_json| {
            body_json
                .get("messages")
                .and_then(serde_json::Value::as_array)
                .is_some_and(|messages| messages.len() >= 2)
        })
        && !is_summary_request;

    // A required multi-message turn without a native scope cannot be routed safely.
    // Optional instance correlation cannot turn missing scope into a raw-send permission.
    if is_managed_conversation_turn
        && request_identity
            .as_ref()
            .is_none_or(|identity| identity.project_root.is_none())
    {
        if request_identity
            .as_ref()
            .is_some_and(|identity| matches!(&identity.agent, AgentClass::Subagent(_)))
        {
            state.subagent_parse_miss.fetch_add(1, Ordering::Relaxed);
        }
        let reason = if request_identity.is_none() {
            "session scope missing or invalid"
        } else {
            "project scope missing or ambiguous"
        };
        if let Ok(mut sink) = state.failure.lock() {
            sink.fail(format!("refused a managed turn: {reason}"));
        }
        return Ok(transform_unavailable(reason));
    }

    // A gateway asked to manage context, with nothing installed to do it, refuses the
    // turns it cannot manage.
    //
    // Without this the request simply falls past the block below and forwards the
    // harness's own array -- which is the substitution every fence in this file exists to
    // prevent, reached by the one route none of them watch. Those fences all live INSIDE
    // the pipeline, so when the pipeline is absent there is nothing left to fence, and the
    // failure is silent: the provider gets a conversation the agent has not been working
    // in, and the only trace is a health status nobody is reading.
    //
    // Summary requests and invalid agents have their preservation guards above.
    // This remaining guard covers ordinary compactable turns without a pipeline;
    // endpoints outside the Messages API never enter this path.
    if pipeline.is_none() && state.transform_required && messages_body.is_some() {
        let is_turn = !is_summary_request
            && request_identity
                .as_ref()
                .is_some_and(|id| id.project_root.is_some() && id.agent.is_compactable());
        if is_turn {
            if let Ok(mut sink) = state.failure.lock() {
                sink.fail(
                    "refused a turn: context management is configured but not installed"
                        .to_string(),
                );
            }
            return Ok(transform_unavailable("context management is not installed"));
        }
    }

    if let Some(pipeline) = pipeline.as_ref() {
        if let Some(body_json) = messages_body.as_ref() {
            // `body_json` was parsed directly from `body_bytes`, and the downstream decoder
            // receives that same buffer, so the count and decoded messages describe identical
            // bytes without another JSON parse. A missing array uses `usize::MAX` so the
            // transform's checked subtraction fails if decoding unexpectedly succeeds.
            let wire_message_count = body_json
                .get("messages")
                .and_then(serde_json::Value::as_array)
                .map_or(usize::MAX, Vec::len);
            // The harness's request to summarise its own conversation arrives on this
            // endpoint and carries this conversation, but it is not a turn in it: nobody
            // said anything, and the reply is consumed by the harness rather than shown to
            // anyone.
            //
            // It bypasses the transform for reasons of state rather than etiquette. The
            // instruction rides as an extra part on the last message, so treating it as a
            // turn changes that message's identity and reissues its stable id; and
            // rewriting the request would have the summary built from our projection of
            // the conversation instead of the harness's own history, leaving a turn in the
            // record nobody ever took. Both are silent, so the request is set aside before
            // the transform can run rather than compensated for afterwards.
            if is_summary_request {
                state.compaction_seen.fetch_add(1, Ordering::Relaxed);
                if state.transform_required {
                    let Some(runtime) = pipeline.d5_runtime() else {
                        return Ok(d5_preservation_unavailable());
                    };
                    if runtime.client().is_none() {
                        return Ok(d5_preservation_unavailable());
                    }
                    let Some(identity) = request_identity.as_ref() else {
                        return Ok(d5_preservation_unavailable());
                    };
                    let Some(stamp) = request_stamp.clone() else {
                        return Ok(d5_preservation_unavailable());
                    };
                    let Some(wire_model) =
                        body_json.get("model").and_then(serde_json::Value::as_str)
                    else {
                        return Ok(d5_preservation_unavailable());
                    };
                    let Some(model) = crate::transform::anthropic_model_key(wire_model)
                        .and_then(|model| crate::d5_protocol::ModelId::new(model).ok())
                    else {
                        return Ok(d5_preservation_unavailable());
                    };
                    let deadline = crate::d5_admission::PreparationDeadline::start();
                    return deadline
                        .wait(async {
                            let material = match pipeline
                                .capture_compaction(&body_bytes, identity, runtime.jobs())
                                .await
                            {
                                Ok(material) => material,
                                Err(_) => return Ok(d5_preservation_unavailable()),
                            };
                            let discovery = match runtime
                                .native_predecessor(
                                    material.predecessor_key.clone(),
                                    material.agent.clone(),
                                    identity.agent.agent_id().map(str::to_owned),
                                )
                                .await
                            {
                                Ok(discovery) => discovery,
                                Err(_) => return Ok(d5_preservation_unavailable()),
                            };
                            if let Some(prior) = discovery {
                                let Some(native) =
                                    crate::compaction::strip_compaction_addition(body_json)
                                else {
                                    return Ok(d5_preservation_unavailable());
                                };
                                let assigned = material
                                    .positions
                                    .iter()
                                    .map(|position| crate::AssignedMid {
                                        mid: position.mid.clone(),
                                        ordinal: position.ordinal,
                                    })
                                    .collect::<Vec<_>>();
                                let scan =
                                    crate::d5_recognition::scan_receipt_markers(&native, &assigned);
                                let continuation =
                                    crate::d5_admission::native_continuation_identity(
                                        &native, &assigned,
                                    );
                                if runtime
                                    .observe_native(
                                        prior,
                                        material.predecessor_key.clone(),
                                        scan,
                                        continuation,
                                    )
                                    .await
                                    .is_err()
                                {
                                    return Ok(d5_preservation_unavailable());
                                }
                            }
                            let measured =
                                geometry_for_request(state.context_limit_tokens, &req_headers);
                            let geometry = crate::d5_protocol::GeometryV1 {
                                usable_soft: measured.usable_soft,
                                usable_hard: measured.usable_hard,
                                absolute_wall: None,
                                derivation: measured.derivation,
                                reserve_accounting:
                                    crate::d5_protocol::ReserveAccounting::NoneDeclared,
                            };
                            let prepared = match runtime
                                .prepare_compaction(
                                    material,
                                    stamp.clone(),
                                    model,
                                    geometry,
                                    deadline,
                                )
                                .await
                            {
                                Ok(prepared) => prepared,
                                Err(error) => {
                                    if let Ok(mut failure) = state.failure.lock() {
                                        failure.fail(format!(
                                            "preservation preparation refused: {error:?}"
                                        ));
                                    }
                                    return Ok(d5_preservation_unavailable());
                                }
                            };
                            let permission = match runtime.authorize_summary(prepared, &stamp).await
                            {
                                Ok(permission) => permission,
                                Err(_) => return Ok(d5_preservation_unavailable()),
                            };
                            Ok(answer_compaction_locally(
                                state,
                                wire_model,
                                wire_message_count,
                                permission,
                            ))
                        })
                        .await
                        .unwrap_or_else(|_| Ok(d5_preservation_unavailable()));
                }
                // Noted against the conversation rather than the request, because what
                // consumes it is the NEXT request: the one whose history the harness has
                // rebuilt. Identity has not been resolved at this point and cannot be —
                // resolving it is inside the transform this request is bypassing — so the
                // session and agent are read from the headers, which is what the claim on
                // the far side is keyed on too. A subagent's turn cannot consume the
                // parent's note, and vice versa.
                if let (Some(identity), Some(stamp)) =
                    (request_identity.as_ref(), request_stamp.as_ref())
                {
                    state.compaction_observations.record(
                        &identity.session_id,
                        identity.agent.agent_id(),
                        stamp.request_sequence,
                        stamp.request_observed_at_ms as i64,
                    );
                }
                // Answering it here rather than forwarding it is what lifts the harness's
                // own history limit: it truncates to whatever comes back, while the
                // conversation it will actually see keeps arriving in the messages
                // forwarded on later turns. Off until a real harness has been watched
                // accepting a locally built reply.
            } else if let Some(identity) = request_identity.as_ref() {
                let reduce_surface = classify_ctx_reduce_tool(body_json);
                // A refused definition is correct but otherwise silent: the tool is
                // advertised to the model, reduction never arms, and nothing surfaces.
                // Counting it separates "the harness is not offering the tool" from
                // "the harness and this build disagree about its shape".
                if matches!(reduce_surface, ReduceToolSurface::Unauthorized) {
                    state.reduce_stats.record_tool_unauthorized();
                }
                let request_reduce_tool_name = match reduce_surface {
                    ReduceToolSurface::Authorized(name) => Some(name),
                    ReduceToolSurface::Absent | ReduceToolSurface::Unauthorized => None,
                };
                // Unscoped side requests (for example, title generation) do not enter
                // the conversation transform. Required multi-message scope failures
                // and untrusted native agents have already been refused above.
                // Drift tripwire for a subagent outside the required-turn refusal above:
                // if its working directory could not be parsed, count the raw bypass so the
                // miss remains observable (never a parent — see `subagent_parse_miss`).
                if identity.project_root.is_none()
                    && matches!(&identity.agent, AgentClass::Subagent(_))
                {
                    state.subagent_parse_miss.fetch_add(1, Ordering::Relaxed);
                }
                // Tool presence is immutable wire evidence. If this request exposes the
                // canonical tool but cannot carry usable full guidance, it cannot
                // transform consistently. A required context route must refuse rather
                // than silently send that conversational request raw.
                let can_append_guidance = crate::guidance::has_appendable_system(&body_bytes);
                let guidance = state.guidance.read().ok().and_then(|slot| slot.clone());
                if let Some(provider) = guidance {
                    no_reduce_guidance = provider
                        .resolve_guidance(
                            &identity.session_id,
                            identity.project_root.as_deref(),
                            crate::GuidanceVariant::NoReduce,
                        )
                        .await;
                    if request_reduce_tool_name.is_some() && can_append_guidance {
                        requested_full_guidance = provider
                            .resolve_guidance(
                                &identity.session_id,
                                identity.project_root.as_deref(),
                                crate::GuidanceVariant::Full,
                            )
                            .await;
                    }
                }
                primary_guidance = no_reduce_guidance.clone();
                let transform_surface_ready = reduce_surface_transform_ready(
                    request_reduce_tool_name.is_some(),
                    can_append_guidance,
                    &requested_full_guidance,
                );
                let requested_guidance = if request_reduce_tool_name.is_some() {
                    &requested_full_guidance
                } else {
                    &no_reduce_guidance
                };

                if state.transform_required
                    && identity.project_root.is_some()
                    && identity.agent.is_compactable()
                    && !transform_surface_ready
                {
                    return Ok(transform_unavailable(
                        "required transform guidance surface is unavailable",
                    ));
                }
                if identity.project_root.is_some()
                    && identity.agent.is_compactable()
                    && transform_surface_ready
                {
                    // The transform resolves the conversation lineage and reads the
                    // token-pressure signal under that key itself (a subagent and a
                    // post-`/clear` lineage each read their OWN fill), so usage is no
                    // longer looked up here.
                    let plan_start = std::time::Instant::now();
                    let mut plan = pipeline
                        .plan(
                            &body_bytes,
                            wire_message_count,
                            body_json
                                .get("messages")
                                .and_then(serde_json::Value::as_array)
                                .is_some_and(|messages| {
                                    crate::turn_phase::is_tool_continuation(messages)
                                }),
                            identity,
                            &requested_guidance.hash16,
                            request_reduce_tool_name,
                            extended_cache_ttl_offered(&req_headers),
                            request_stamp.clone(),
                            exact_instance_token.clone(),
                            state.instance_map.clone(),
                            Some(state.channel2_ledger.clone()),
                            geometry_for_request(state.context_limit_tokens, &req_headers),
                        )
                        .await;
                    // MC transformation retains its own low/emergency budgets. Only
                    // now does the non-resetting ordinary preservation phase begin,
                    // before any returned-proof query or final request assembly.
                    let phase_deadline = crate::d5_admission::PreparationDeadline::start();
                    ordinary_phase = Some(phase_deadline);
                    let wall_ms = plan_start.elapsed().as_millis() as u64;
                    pipeline.stats().record_wall(wall_ms, plan.outcome_label);

                    // The exact provider-bound body includes the guidance variant selected
                    // by the accepted surface state. A late failure becomes RawOnlyFence
                    // before metrics, decision log, or response effects are finalized.
                    primary_guidance = if plan.uses_full_guidance() {
                        requested_full_guidance.clone()
                    } else {
                        no_reduce_guidance.clone()
                    };
                    if plan.is_rewritten() {
                        let candidate = assemble_outbound(
                            &plan.bytes,
                            primary_guidance.block.as_deref(),
                            plan.channel2_directive.as_ref(),
                        );
                        if let Err(error) = validate_anthropic_outbound(&candidate) {
                            plan.fence_to_raw(
                                &body_bytes,
                                format!("final outbound gate after guidance: {error}"),
                            );
                            primary_guidance = no_reduce_guidance.clone();
                        }
                    }
                    pipeline.record_final_plan(&plan);

                    // Durable per-turn decision row (off the hot path via a bounded
                    // channel; a full channel drops the row, never blocks the request).
                    // The step reached is encoded in the reason string; the fill is read
                    // under the SAME resolved key the transform decided against.
                    if state.decision_log.is_enabled() {
                        let (nmsgs, role_system_count) = message_shape(body_json);
                        let fill = state
                            .usage_store
                            .as_ref()
                            .and_then(|s| s.latest(&plan.scope_key));
                        let (fill_total, fill_limit, fill_pct) = match fill {
                            Some(u) => (
                                Some(u.current_total_input_tokens),
                                Some(u.context_limit_tokens),
                                (u.context_limit_tokens > 0).then(|| {
                                    100.0 * u.current_total_input_tokens as f64
                                        / u.context_limit_tokens as f64
                                }),
                            ),
                            None => (None, None, None),
                        };
                        let consecutive_degrades = state
                            .decision_log
                            .bump_streak(&plan.scope_key, plan.degraded);
                        state.decision_log.record(DecisionRow {
                            ts_ms: now_ms(),
                            exchange_id: exchange_id.unwrap_or(0),
                            session_id: identity.session_id.clone(),
                            resolved_key: plan.scope_key.clone(),
                            agent_class: agent_class_label(&identity.agent),
                            nmsgs,
                            role_system_count,
                            fill_total,
                            fill_limit,
                            fill_pct,
                            outcome: plan.outcome_label,
                            reason: plan.outcome_reason.clone(),
                            wall_ms,
                            consecutive_degrades,
                            dropped_rows: state.decision_log.dropped_rows(),
                        });
                    }

                    if let Some(runtime) = pipeline
                        .d5_runtime()
                        .filter(|runtime| runtime.client().is_some())
                    {
                        if let Some(failure) = plan.d5_failure {
                            return Ok(d5_refusal(failure));
                        }
                        let Some(key) = plan
                            .resolved_scope_key
                            .as_ref()
                            .and_then(|key| crate::d5_protocol::SessionKey::new(key.clone()).ok())
                        else {
                            return Ok(d5_preservation_unavailable());
                        };
                        let Some(agent) = identity.agent.d5_agent() else {
                            return Ok(d5_preservation_unavailable());
                        };
                        let required = match phase_deadline
                            .wait(runtime.custody_requirements(key, agent))
                            .await
                        {
                            Ok(Ok(required)) => required,
                            _ => return Ok(d5_preservation_unavailable()),
                        };
                        let outstanding = match required {
                            crate::d5_local_transfer::CustodyRequirements::None => false,
                            crate::d5_local_transfer::CustodyRequirements::CurrentProof {
                                ..
                            } => true,
                            crate::d5_local_transfer::CustodyRequirements::Unavailable {
                                reason,
                            } => {
                                if let Ok(mut sink) = state.failure.lock() {
                                    sink.fail(reason);
                                }
                                return Ok(d5_preservation_unavailable());
                            }
                        };
                        if outstanding && plan.d5_carry.is_none() {
                            return Ok(d5_refusal(crate::d5_carry::D5Failure::CarryMissing));
                        }
                        if outstanding
                            && (plan.degraded
                                || plan.d5_returned.is_none()
                                || plan.d5_carry.as_ref().is_some_and(|proof| {
                                    plan.row_version != Some(proof.row_version)
                                }))
                        {
                            return Ok(d5_refusal(crate::d5_carry::D5Failure::CarryMismatch));
                        }
                        d5_proof_required = outstanding;
                    }

                    // A degrade means no folded array was produced for a turn that needs
                    // one. Forwarding the harness's own array here is what this refuses:
                    // it is a different conversation, not a larger one.
                    if plan.degraded {
                        pipeline.stats().record_refusal();
                        let detail = plan
                            .outcome_reason
                            .clone()
                            .unwrap_or_else(|| plan.outcome_label.to_string());
                        if let Ok(mut sink) = state.failure.lock() {
                            sink.fail(format!("refused turn: {detail}"));
                        }
                        return Ok(transform_unavailable(plan.outcome_label));
                    }

                    forward_bytes = Bytes::from(plan.bytes.clone());
                    forward_plan = Some(plan);
                }
            }
        }
    }

    // Finalize the primary with its accepted request-local surface. Raw retry always
    // returns to no-reduce guidance, so a rejected rewrite cannot ask the model to call
    // a destructive tool whose response will not be intercepted.
    forward_bytes = Bytes::from(assemble_outbound(
        &forward_bytes,
        primary_guidance.block.as_deref(),
        forward_plan
            .as_ref()
            .and_then(|plan| plan.channel2_directive.as_ref()),
    ));
    if d5_proof_required {
        let Some(plan) = forward_plan.as_ref() else {
            return Ok(d5_preservation_unavailable());
        };
        let Some(returned) = plan.d5_returned.as_ref() else {
            return Ok(d5_refusal(crate::d5_carry::D5Failure::CarryMismatch));
        };
        if let Err(failure) = crate::d5_carry::validate_rendered_body(
            returned,
            &forward_bytes,
            plan.channel2_directive.as_ref(),
        ) {
            return Ok(d5_refusal(failure));
        }
    }
    let mut normal_commit = None;
    let mut no_client_check = None;
    if let Some(runtime) = pipeline.as_ref().and_then(|pipeline| pipeline.d5_runtime()) {
        // An actual ordinary transform plan, not an optional wrapper token or
        // message-count heuristic, creates the obligation to finalize this send.
        if forward_plan.is_some() {
            let Some(ordinary_deadline) = ordinary_phase else {
                return Ok(d5_preservation_unavailable());
            };
            let Some(key) = forward_plan
                .as_ref()
                .and_then(|plan| plan.resolved_scope_key.as_ref())
                .and_then(|key| crate::d5_protocol::SessionKey::new(key.clone()).ok())
            else {
                return Ok(d5_preservation_unavailable());
            };
            let Some(agent) = request_identity
                .as_ref()
                .and_then(|identity| identity.agent.d5_agent())
            else {
                return Ok(d5_preservation_unavailable());
            };
            let owner = crate::d5_protocol::ScopeRequest {
                predecessor_key: key,
                agent,
            };
            if runtime.client().is_some() {
                if d5_send_scope.is_none() {
                    let opened = match ordinary_deadline
                        .wait(runtime.open_and_reconcile(owner.clone()))
                        .await
                    {
                        Ok(Ok(opened)) => opened,
                        _ => return Ok(d5_preservation_unavailable()),
                    };
                    d5_send_scope = match ordinary_deadline
                        .wait(runtime.release_unreplied(opened))
                        .await
                    {
                        Ok(Ok(opened))
                            if opened.fence.p_fence == Some(crate::d5_protocol::PFence::None) =>
                        {
                            Some(opened)
                        }
                        _ => return Ok(d5_preservation_unavailable()),
                    };
                }
                let Some(stamp) = request_stamp.clone() else {
                    return Ok(d5_preservation_unavailable());
                };
                let measured = geometry_for_request(state.context_limit_tokens, &req_headers);
                let geometry = crate::d5_protocol::GeometryV1 {
                    usable_soft: measured.usable_soft,
                    usable_hard: measured.usable_hard,
                    absolute_wall: None,
                    derivation: measured.derivation,
                    reserve_accounting: crate::d5_protocol::ReserveAccounting::NoneDeclared,
                };
                let Some(session_id) = request_identity.as_ref().and_then(|identity| {
                    crate::d5_protocol::SessionId::new(identity.session_id.clone()).ok()
                }) else {
                    return Ok(d5_preservation_unavailable());
                };
                let prepared = match ordinary_deadline
                    .wait(runtime.prepare_normal_send(
                        d5_send_scope.as_ref().expect("opened above"),
                        stamp,
                        forward_bytes.clone(),
                        geometry,
                        primary_guidance.block.clone(),
                        session_id,
                    ))
                    .await
                {
                    Ok(Ok(prepared)) => prepared,
                    Ok(Err(error)) => return Ok(d5_refusal(error)),
                    Err(_) => return Ok(d5_preservation_unavailable()),
                };
                let Some(client) = runtime.client() else {
                    return Ok(d5_preservation_unavailable());
                };
                let checked = match ordinary_deadline
                    .wait(crate::d5_carry::check_final_body(
                        client.as_ref(),
                        &prepared.record,
                        forward_bytes.clone(),
                    ))
                    .await
                {
                    Ok(Ok(checked)) => checked,
                    Ok(Err(failure)) => return Ok(d5_refusal(failure)),
                    Err(_) => return Ok(d5_preservation_unavailable()),
                };
                normal_commit = Some((Arc::clone(runtime), prepared, checked, ordinary_deadline));
            } else {
                no_client_check = Some((Arc::clone(runtime), owner, ordinary_deadline));
            }
        }
    }
    // Build the upstream request: forward body (raw or transformed), headers minus
    // hop-by-hop, Host recomputed for the upstream. Content-Length is restated from
    // the exact bytes we send (a transform changes the length).
    // RFC 9110 §7.6.1: headers named in the `Connection` header are themselves
    // hop-by-hop and must not be forwarded, on top of the fixed hop-by-hop set.
    let connection_nominated = connection_nominated_headers(&parts.headers);
    let build_upstream = |body: Bytes| -> Result<Request<Full<Bytes>>, ForwardError> {
        // Capture the exact bytes going upstream (post-transform, post-guidance) when
        // capture is enabled — the only on-disk view of the outbound wire.
        //
        // One send per turn: a body the provider rejects is no longer re-sent, so this
        // runs once and the file keeps its ordinary name. What marks a rejected body is
        // written where the refusal is decided, since only there is the verdict known.
        if let Some(id) = exchange_id {
            state.capture.write_forwarded(id, &body);
        }
        let mut builder = Request::builder().method(method.clone()).uri(format!(
            "{}://{}{}",
            state.upstream.scheme, state.upstream.host, path
        ));
        for (name, value) in parts.headers.iter() {
            if should_strip_request_header(name.as_str(), &connection_nominated) {
                continue;
            }
            builder = builder.header(name, value);
        }
        builder = builder.header(
            HOST,
            HeaderValue::from_str(state.upstream.host_header())
                .map_err(|e| ForwardError::Upstream(format!("build host header: {e}")))?,
        );
        builder
            .body(Full::new(body))
            .map_err(|e| ForwardError::Upstream(format!("build upstream request: {e}")))
    };

    // Local rendering and final outbound validation completed while the permit remained
    // inside the plan. Hold it separately through response headers and any raw retry.
    let lineage_send_permit = forward_plan
        .as_mut()
        .and_then(ForwardPlan::take_send_permit);
    let timeout = upstream_response_header_timeout();
    // Which body reached the provider, in bytes. One send per turn now that a refused
    // rewrite is not re-sent, so this always describes the bytes a later token estimate
    // is anchored on.
    let forwarded_bytes_len = forward_bytes.len() as u64;
    let upstream_request = build_upstream(forward_bytes.clone())?;
    let (upstream_request, authorized) =
        if let Some((runtime, envelope, checked, ordinary_deadline)) = normal_commit {
            let (metadata, _) = upstream_request.into_parts();
            let carry = if d5_proof_required {
                let Some(plan) = forward_plan.as_mut() else {
                    return Ok(d5_preservation_unavailable());
                };
                match (plan.d5_carry.take(), plan.d5_returned.take()) {
                    (Some(proof), Some(returned)) => Some((proof, returned)),
                    (None, _) => return Ok(d5_refusal(crate::d5_carry::D5Failure::CarryMissing)),
                    _ => return Ok(d5_refusal(crate::d5_carry::D5Failure::CarryMismatch)),
                }
            } else {
                None
            };
            let input = crate::d5_admission::FinalOrdinary {
                envelope,
                checked,
                request: Request::from_parts(metadata, ()),
                carry,
                deadline: ordinary_deadline,
                max_body_bytes: request_body_limit_bytes(),
            };
            match runtime.authorize_ordinary(input).await {
                Ok(token) => (None, Some(token)),
                Err(error) => {
                    let failure = match &error {
                        crate::d5_admission::RuntimeError::Store(
                            crate::mid::d5_store::D5StoreError::CarryProofMissing,
                        ) => crate::d5_carry::D5Failure::CarryMissing,
                        crate::d5_admission::RuntimeError::Store(
                            crate::mid::d5_store::D5StoreError::SealMaterialMismatch,
                        ) => crate::d5_carry::D5Failure::CarryMismatch,
                        _ => crate::d5_carry::D5Failure::Unavailable,
                    };
                    if let Ok(mut sink) = state.failure.lock() {
                        sink.fail(format!("ordinary authorization refused: {error:?}"));
                    }
                    return Ok(d5_refusal(failure));
                }
            }
        } else {
            (Some(upstream_request), None)
        };
    let no_client_permit = if let Some((runtime, owner, ordinary_deadline)) = no_client_check {
        match runtime
            .final_no_client_check(owner, ordinary_deadline)
            .await
        {
            Ok(permit) => Some(permit),
            Err(_) => return Ok(d5_preservation_unavailable()),
        }
    } else {
        None
    };
    let upstream_resp = match tokio::time::timeout(timeout, async {
        if let Some(token) = authorized {
            token.send(&state.client).await
        } else {
            state
                .client
                .request(upstream_request.expect("non-D5 ordinary request"))
                .await
                .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
        }
    })
    .await
    {
        Ok(Ok(resp)) => resp,
        Ok(Err(e)) => {
            return Err(ForwardError::Upstream(format!(
                "upstream request to {}: {e}",
                state.upstream.host
            )));
        }
        Err(_) => {
            return Err(ForwardError::Upstream(format!(
                "upstream response headers timed out after {}s waiting on {}",
                timeout.as_secs(),
                state.upstream.host
            )));
        }
    };

    let accepted_plan = forward_plan.as_ref();
    let status = upstream_resp.status().as_u16();
    // The provider refusing our array was previously recovered by re-sending the
    // harness's own. That recovery is the same substitution refused above, reached from
    // the other direction, and it is worst where it was most tempting: the array it falls
    // back to is the one the transform existed to shrink, so on a conversation near the
    // window the retry succeeds and leaves the harness holding a size it cannot come back
    // from. Refusing keeps the damage to a single turn.
    let rewrite_refused = forward_plan
        .as_ref()
        .is_some_and(|p| p.outcome_label == "rewritten" && matches!(status, 400 | 422));
    if rewrite_refused {
        if let Some(pipeline) = pipeline.as_ref() {
            pipeline.stats().record_raw_retry(status);
            pipeline.stats().record_refusal();
        }
        // Mark the captured body as the one the provider refused.
        //
        // Every other durable record of this pass says it succeeded: the decision row is
        // written before the send and still reads "rewritten", and the forwarded capture
        // carries the ordinary name. Without this the only trace is a counter, and a
        // refusal found the next morning has no bytes attached to explain it -- which is
        // exactly the pass whose bytes are worth having, since the provider rejected them
        // and nothing else on disk holds a copy.
        if let Some(id) = exchange_id {
            state.capture.mark_forwarded_rejected(id, status);
        }
        if let Ok(mut sink) = state.failure.lock() {
            sink.fail(format!(
                "upstream rejected rewritten body with {status}; refused the turn"
            ));
        }
        return Ok(provider_rejected_rewrite(status));
    }

    // Counted rather than acted on: a 429 is the provider's answer to give the harness,
    // and it is also how a request gets refused for the shape of its system blocks, which
    // this gateway rewrites. Neither the headers nor the error body separate those two
    // causes here, so the count is the whole signal -- read next to a deploy, not alone.
    if status == 429 {
        if let Some(pipeline) = pipeline.as_ref() {
            pipeline.stats().record_upstream_429();
        }
    }

    // The one point where a notice is known to have been delivered: the provider has the
    // request. Recorded here rather than where the notice was written, because everything
    // between those two points can still refuse the pass -- and a notice reported delivered
    // on a refused pass stops being re-served, which is the only way it can be lost.
    if let Some(plan) = forward_plan.as_ref() {
        if let (Some(directive), Some(key)) = (
            plan.channel2_directive.as_ref(),
            plan.resolved_scope_key.as_ref(),
        ) {
            state
                .channel2_ledger
                .record_delivered(key, &directive.directive_id);
        }
    }

    // The provider has accepted request headers (and any required raw retry) in the
    // same order as row-version admission. Response bodies stream without the gate.
    drop(lineage_send_permit);

    let (resp_parts, resp_body) = upstream_resp.into_parts();
    let resp_headers = header_pairs(&resp_parts.headers);

    // Mark this exchange OK now that the upstream accepted it and headers are in
    // hand; the body streams afterward.
    if let Ok(mut sink) = state.failure.lock() {
        sink.ok();
    }

    // Stream the response back through a tee that captures the verbatim bytes and
    // flushes the response capture (and records the session's usage) at end-of-stream.
    // Usage is recorded under the plan's resolved scope key (the same lineage the
    // request bound to), so a subagent's / a post-`/clear` lineage's fill is tracked
    // separately, never folded into the parent's.
    // Resolve the fill denominator for THIS request: the configured 167k default (or
    // the AIPROXY_CONTEXT_LIMIT_TOKENS override), except a `context-1m` request uses the
    // 1M nominal window (no haircut, under-trigger-biased). The per-key monotonic latch
    // in UsageStore::record keeps a lineage that ever saw 1M on the larger denominator.
    let (request_context_limit, is_1m) =
        context_limit_for_request(state.context_limit_tokens, &req_headers);
    if is_1m {
        state.context_1m_seen.fetch_add(1, Ordering::Relaxed);
    }
    let usage_record = state.usage_store.as_ref().and_then(|store| {
        forward_plan.as_ref().and_then(|plan| {
            let resolved_key = plan.resolved_scope_key.as_ref()?;
            let lineage = plan.lineage_request()?;
            Some(UsageRecord {
                store: store.clone(),
                scope_key: resolved_key.clone(),
                context_limit: request_context_limit,
                sequence: lineage.sequence(),
                idle_at_begin: lineage.ticket().idle_at_begin,
                forwarded_bytes: forwarded_bytes_len,
            })
        })
    });
    let reduce_record = accepted_plan.and_then(|plan| {
        if !plan.is_active_rewrite() {
            return None;
        }
        let resolved_key = plan.resolved_scope_key.as_ref()?;
        let expected_tool_name = plan.authorized_reduce_tool_name.as_ref()?;
        state.reduce_stats.record_armed();
        state
            .reduce_sink
            .read()
            .ok()
            .and_then(|slot| slot.clone())
            .map(|sink| {
                (
                    sink,
                    Arc::clone(&state.reduce_stats),
                    resolved_key.clone(),
                    expected_tool_name.clone(),
                )
            })
    });
    // Move terminal ownership into the streaming body. Any error before this point
    // drops the plan-held guard dirty; every stream outcome is finalized by TeeBody.
    let lineage_request = forward_plan
        .as_mut()
        .and_then(ForwardPlan::take_lineage_request);
    let vendor_request_id = resp_headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("request-id"))
        .map(|(_, value)| value.clone());
    let mut tee = TeeBody::new(
        resp_body,
        state.capture.clone(),
        exchange_id,
        resp_parts.status.as_u16(),
        resp_headers,
        ResponseRecords {
            usage: usage_record,
            fact: is_messages_request.then(|| UsageFactRecord {
                ledger: Arc::clone(&state.usage_facts),
                stats: Arc::clone(&state.usage_fact_stats),
                exchange_id: usage_exchange_id,
                occurred_at_ms: request_stamp
                    .as_ref()
                    .and_then(|stamp| i64::try_from(stamp.request_observed_at_ms).ok()),
                vendor_request_id,
            }),
            reduce: reduce_record,
            lineage: lineage_request,
        },
    );

    tee._d5_scope = d5_send_scope;
    tee._no_client_permit = no_client_permit;
    let mut response = Response::builder().status(resp_parts.status);
    let response_connection_nominated = connection_nominated_headers(&resp_parts.headers);
    for (name, value) in resp_parts.headers.iter() {
        // Preserve upstream headers verbatim except hop-by-hop framing, because
        // the client's own connection dictates framing and hyper recomputes
        // content-length / transfer-encoding from the body we hand it. Also drop
        // any headers named by the response's `Connection` header, since they are
        // hop-by-hop too.
        if should_strip_response_header(name.as_str(), &response_connection_nominated) {
            continue;
        }
        response = response.header(name, value);
    }
    response
        .body(ProxyBody::Tee(Box::new(tee)))
        .map_err(|e| ForwardError::Upstream(format!("build client response: {e}")))
}

fn reduce_surface_transform_ready(
    tool_present: bool,
    can_append_guidance: bool,
    full_guidance: &GuidanceMaterial,
) -> bool {
    !tool_present
        || (can_append_guidance && full_guidance.block.is_some() && full_guidance.hash16 != "0")
}

fn request_body_limit_bytes() -> usize {
    std::env::var(REQUEST_BODY_BYTES_ENV)
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_MAX_REQUEST_BODY_BYTES)
}

fn request_body_initial_capacity(hint: hyper::body::SizeHint, max_bytes: usize) -> Option<usize> {
    let hinted_bytes = hint.exact().unwrap_or_else(|| hint.lower());
    usize::try_from(hinted_bytes)
        .ok()
        .map(|capacity| capacity.min(max_bytes))
        .filter(|capacity| *capacity > 0)
}

async fn collect_request_body_with_limits<B>(
    mut body: B,
    max_bytes: usize,
    read_timeout: Duration,
) -> Result<Bytes, RequestBodyError>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    tokio::time::timeout(read_timeout, async move {
        let mut collected = request_body_initial_capacity(body.size_hint(), max_bytes)
            .map(Vec::with_capacity)
            .unwrap_or_default();
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(|e| RequestBodyError::Read(format!("{e}")))?;
            if let Some(data) = frame.data_ref() {
                let next_len =
                    collected
                        .len()
                        .checked_add(data.len())
                        .ok_or(RequestBodyError::TooLarge {
                            limit_bytes: max_bytes,
                        })?;
                if next_len > max_bytes {
                    return Err(RequestBodyError::TooLarge {
                        limit_bytes: max_bytes,
                    });
                }
                collected.extend_from_slice(data);
            }
        }
        Ok(Bytes::from(collected))
    })
    .await
    .map_err(|_| RequestBodyError::Timeout {
        timeout: read_timeout,
    })?
}

fn rejected_request(err: RequestBodyError) -> Response<ProxyBody> {
    let (status, reason) = match err {
        RequestBodyError::TooLarge { limit_bytes } => (
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("thalamus rejected request body larger than {limit_bytes} bytes"),
        ),
        RequestBodyError::Timeout { timeout } => (
            StatusCode::REQUEST_TIMEOUT,
            format!(
                "thalamus timed out reading the request body after {}s",
                timeout.as_secs()
            ),
        ),
        RequestBodyError::Read(reason) => (
            StatusCode::BAD_REQUEST,
            format!("thalamus could not read the request body: {reason}"),
        ),
    };
    Response::builder()
        .status(status)
        .header(HeaderName::from_static("content-type"), "text/plain")
        .body(ProxyBody::Fixed(Full::new(Bytes::from(reason))))
        .expect("static request-rejection response is always valid")
}

fn should_strip_request_header(
    name: &str,
    connection_nominated: &std::collections::HashSet<String>,
) -> bool {
    STRIP_HEADERS.contains(&name) || connection_nominated.contains(name)
}

fn should_strip_response_header(
    name: &str,
    connection_nominated: &std::collections::HashSet<String>,
) -> bool {
    is_hop_by_hop(name) || connection_nominated.contains(name)
}

fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "content-length"
    )
}

const CAPTURE_REDACTED: &str = "<redacted>";

/// Header names whose values must not be written to disk capture (live credentials
/// and proxy-internal tokens). Matching is case-insensitive on the name only.
fn is_capture_sensitive_header(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "authorization"
            | "x-api-key"
            | "proxy-authorization"
            | "cookie"
            | "set-cookie"
            | "x-ck-instance"
    )
}

fn header_pairs(headers: &hyper::HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .map(|(name, value)| {
            (
                name.as_str().to_string(),
                String::from_utf8_lossy(value.as_bytes()).into_owned(),
            )
        })
        .collect()
}

/// Like [`header_pairs`], but replaces sensitive header values with a fixed
/// placeholder for capture sidecars only. The upstream forward path uses the raw
/// [`hyper::HeaderMap`], so wire bytes to Anthropic stay unchanged.
fn header_pairs_for_capture(headers: &hyper::HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .map(|(name, value)| {
            let name_str = name.as_str().to_string();
            let value_str = if is_capture_sensitive_header(name.as_str()) {
                CAPTURE_REDACTED.to_string()
            } else {
                String::from_utf8_lossy(value.as_bytes()).into_owned()
            };
            (name_str, value_str)
        })
        .collect()
}

/// Render only an already authorized receipt-bound reply. The response body owns
/// its permission, so returning headers cannot end the request's send lifetime.
fn answer_compaction_locally(
    state: &ProxyState,
    model: &str,
    wire_message_count: usize,
    permission: crate::d5_admission::SummaryPermission,
) -> Response<ProxyBody> {
    let message_id = crate::compaction_response::synthetic_message_id(
        permission.authority.receipt.predecessor_key.as_str(),
        permission.authority.retry_id.as_str().as_bytes(),
        wire_message_count,
    );
    let bytes = crate::compaction_response::synthesize(model, &message_id, &permission.authority);
    state.compaction_answered.fetch_add(1, Ordering::Relaxed);
    let mut builder = Response::builder().status(StatusCode::OK);
    for (name, value) in crate::compaction_response::response_headers() {
        builder = builder.header(name, value);
    }
    builder
        .body(ProxyBody::Summary(Box::new(SummaryBody {
            body: Full::new(Bytes::from(bytes)),
            _permission: permission,
        })))
        .expect("constant summary headers are valid")
}

fn gateway_timeout(reason: &str) -> Response<ProxyBody> {
    let body = format!("thalamus upstream timeout: {reason}");
    Response::builder()
        .status(StatusCode::GATEWAY_TIMEOUT)
        .header(HeaderName::from_static("content-type"), "text/plain")
        .body(ProxyBody::Fixed(Full::new(Bytes::from(body))))
        .expect("static gateway-timeout response is always valid")
}

fn bad_gateway(reason: &str) -> Response<ProxyBody> {
    let body = format!("thalamus upstream error: {reason}");
    Response::builder()
        .status(StatusCode::BAD_GATEWAY)
        .header(HeaderName::from_static("content-type"), "text/plain")
        .body(ProxyBody::Fixed(Full::new(Bytes::from(body))))
        .expect("static bad-gateway response is always valid")
}

/// Refuse a turn the context transform could not produce an array for.
///
/// The alternative is forwarding the harness's own array, which is not the same
/// conversation: content the agent removed comes back, the overlay tags and history
/// block are absent, and the system prompt carries a different guidance variant. Serving
/// that silently substitutes a different conversation for the one the agent has been
/// working in, so the turn is refused instead.
///
/// The measured client renders this overload response and may retry with backoff.
/// That delay has a cost; neither a retry nor conversation integrity is guaranteed.
/// This constructor is reserved for failures before provider dispatch.
fn transform_unavailable(detail: &str) -> Response<ProxyBody> {
    let message = format!(
        "Context management is unavailable, so this turn was not sent. \
         Retry later. ({detail})"
    );
    overloaded_response(message)
}

fn provider_rejected_rewrite(status: u16) -> Response<ProxyBody> {
    overloaded_response(format!("The provider received this turn and rejected the transformed request (HTTP {status}). The original request was not resent."))
}

fn overloaded_response(message: String) -> Response<ProxyBody> {
    let body = serde_json::json!({
        "type": "error",
        "error": { "type": "overloaded_error", "message": message },
    })
    .to_string();
    Response::builder()
        .status(StatusCode::SERVICE_UNAVAILABLE)
        .header(HeaderName::from_static("content-type"), "application/json")
        .body(ProxyBody::Fixed(Full::new(Bytes::from(body))))
        .expect("static service-unavailable response is always valid")
}

fn d5_preservation_unavailable() -> Response<ProxyBody> {
    d5_refusal(crate::d5_carry::D5Failure::Unavailable)
}

fn d5_refusal(failure: crate::d5_carry::D5Failure) -> Response<ProxyBody> {
    let body = serde_json::json!({
        "type": "error",
        "error": {
            "type": "overloaded_error",
            "code": failure.code(),
            "message": failure.message(),
        },
    })
    .to_string();
    Response::builder()
        .status(StatusCode::SERVICE_UNAVAILABLE)
        .header("content-type", "application/json")
        .body(ProxyBody::Fixed(Full::new(Bytes::from(body))))
        .expect("static preservation refusal is valid")
}

/// The response body type the proxy returns: either a streaming tee of the
/// upstream body, or a fixed error body.
pub enum ProxyBody {
    Tee(Box<TeeBody<Incoming>>),
    Summary(Box<SummaryBody>),
    Fixed(Full<Bytes>),
}

pub struct SummaryBody {
    body: Full<Bytes>,
    _permission: crate::d5_admission::SummaryPermission,
}

impl Body for ProxyBody {
    type Data = Bytes;
    type Error = String;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        // All variants are Unpin; the owned summary permission follows the body's
        // lifetime rather than the handler's return or its first successful poll.
        match self.get_mut() {
            ProxyBody::Tee(tee) => Pin::new(tee.as_mut()).poll_frame(cx),
            ProxyBody::Summary(summary) => Pin::new(&mut summary.body)
                .poll_frame(cx)
                .map_err(|never| match never {}),
            ProxyBody::Fixed(full) => Pin::new(full)
                .poll_frame(cx)
                .map_err(|never| match never {}),
        }
    }
}

/// The cap on the in-RAM verbatim copy the tee retains (16 MiB). The tee streams
/// every byte to the client untouched; this only bounds the side copy kept for the
/// disk capture and complete response-tool parsing, so a pathological or hostile
/// upstream (a gzip bomb, an endless body) cannot OOM the proxy. Usage accounting has
/// its own incremental collector because terminal output can arrive after this prefix.
/// Only the diagnostic capture of an unusually large body is truncated (its true length
/// is still recorded).
const TEE_ACCUMULATE_CAP: usize = 16 * 1024 * 1024;
/// Maximum encoded bytes synchronously parsed in one body poll. A compressed slice can
/// expand, but bounding its input also bounds the decoder work before the task yields.
const USAGE_FRAME_SLICE_BYTES: usize = 4 * 1024;
/// Delivered bytes allowed before forcing a cooperative scheduler turn.
const USAGE_DELIVERY_BUDGET_BYTES: usize = 64 * 1024;

/// A response body that passes upstream frames through to the client while
/// accumulating a bounded verbatim copy, flushing the response capture on
/// end-of-stream.
type ReduceRecord = (Arc<dyn ReduceSink>, Arc<ReduceStats>, String, String);

pub struct TeeBody<B = Incoming> {
    /// Retain exact D5 ingress ownership through response completion or cancellation.
    _d5_scope: Option<crate::d5_admission::OpenedScope>,
    _no_client_permit: Option<Arc<crate::d5_admission::ScopePermit>>,
    upstream: B,
    /// The bounded side copy (front of the body up to `TEE_ACCUMULATE_CAP`), used
    /// for disk capture and complete response-tool interception, never for delivery.
    accumulated: Vec<u8>,
    /// The TRUE total body length streamed to the client, counted even past the cap
    /// so the capture metadata stays honest about the real size.
    body_len: usize,
    capture: CaptureSink,
    exchange_id: Option<u64>,
    status: u16,
    resp_headers: Vec<(String, String)>,
    flushed: bool,
    /// When set, the token usage the provider reports for this turn is recorded at
    /// end-of-stream. That figure is how the transform knows a conversation's pressure
    /// and therefore when to fold, so it is read from the response rather than estimated.
    ///
    /// Recorded under the resolved scope key, which identifies one lineage rather than
    /// one session: a subagent and a conversation resumed after `/clear` each carry their
    /// own pressure, and keying on the bare session id would pool them with the parent's.
    usage_record: Option<UsageRecord>,
    /// Incremental accounting is independent of the bounded capture side copy. It sees
    /// every upstream byte, including terminal usage beyond the capture cap.
    usage_collector: Option<EncodedUsageStream>,
    usage_fact: Option<UsageFactRecord>,
    /// A data frame already received from upstream. Accounting finishes for the whole
    /// frame before its first delivery slice is exposed, so client Drop cannot discard
    /// provider bytes that were already received.
    pending_data: Option<Bytes>,
    /// Bounds consecutive `Ready` delivery even when the downstream collector repeatedly
    /// polls without yielding.
    delivered_since_yield: usize,
    accounting_task: Option<tokio::task::JoinHandle<(EncodedUsageStream, Bytes)>>,
    /// Exact lineage and nonblocking sink for `ctx_reduce` calls recovered at clean
    /// EOF. The module worker performs all daemon IPC asynchronously.
    reduce_record: Option<ReduceRecord>,
    /// Exactly-once terminal ownership for requests that resolved a lineage.
    lineage_request: Option<LineageRequest>,
}

#[derive(Clone, Copy)]
enum StreamOutcome {
    CleanEof,
    UpstreamError,
}

struct ResponseRecords {
    usage: Option<UsageRecord>,
    fact: Option<UsageFactRecord>,
    reduce: Option<ReduceRecord>,
    lineage: Option<LineageRequest>,
}

#[derive(Clone)]
struct UsageFactRecord {
    ledger: UsageFactSlot,
    stats: Arc<UsageFactStats>,
    exchange_id: Option<u64>,
    occurred_at_ms: Option<i64>,
    vendor_request_id: Option<String>,
}

/// What is needed at end-of-stream to record a turn's usage against its conversation.
///
/// Named rather than a tuple because `forwarded_bytes` has to travel beside the tokens
/// it was measured with: the two together are what let a later pass estimate a body's
/// cost from this conversation's own history, and a positional field silently attaching
/// to the wrong neighbour is exactly how that pairing would break.
#[derive(Clone)]
struct UsageRecord {
    store: UsageStore,
    scope_key: String,
    context_limit: u64,
    sequence: u64,
    idle_at_begin: bool,
    /// Bytes actually forwarded upstream for this turn, including any raw retry.
    forwarded_bytes: u64,
}

async fn account_received_frame(
    mut collector: EncodedUsageStream,
    data: Bytes,
) -> (EncodedUsageStream, Bytes) {
    let mut offset = 0;
    while offset < data.len() || collector.has_pending_work() {
        let step = collector.push_step(&data[offset..]);
        if !step.made_progress() {
            break;
        }
        offset += step.consumed;
        // One decoder step is the work quantum. Yielding after each step makes the bound
        // effective on a current-thread runtime rather than merely splitting a tight loop.
        tokio::task::yield_now().await;
    }
    (collector, data)
}

impl<B> TeeBody<B> {
    fn new(
        upstream: B,
        capture: CaptureSink,
        exchange_id: Option<u64>,
        status: u16,
        resp_headers: Vec<(String, String)>,
        records: ResponseRecords,
    ) -> Self {
        let usage_collector = records
            .fact
            .as_ref()
            .map(|_| EncodedUsageStream::new(Self::content_encoding_from(&resp_headers)));
        Self {
            _d5_scope: None,
            _no_client_permit: None,
            upstream,
            accumulated: Vec::new(),
            body_len: 0,
            capture,
            exchange_id,
            status,
            resp_headers,
            flushed: false,
            usage_record: records.usage,
            usage_collector,
            usage_fact: records.fact,
            pending_data: None,
            delivered_since_yield: 0,
            accounting_task: None,
            reduce_record: records.reduce,
            lineage_request: records.lineage,
        }
    }

    /// Append a streamed frame to the bounded side copy: always count the true
    /// length, but stop growing the in-RAM buffer once it reaches the cap (the
    /// front, which holds the `message_start` usage event, is what we keep).
    /// Record bytes as they are delivered to the client. Capture length and content keep
    /// their historical delivered-byte meaning; accounting separately covers a whole frame
    /// as soon as upstream supplies it.
    fn record_delivery(&mut self, data: &[u8]) {
        self.body_len = self.body_len.saturating_add(data.len());
        append_capped(&mut self.accumulated, data, TEE_ACCUMULATE_CAP);
    }

    fn content_encoding_from(headers: &[(String, String)]) -> Option<&str> {
        headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("content-encoding"))
            .map(|(_, v)| v.as_str())
    }

    fn content_encoding(&self) -> Option<&str> {
        Self::content_encoding_from(&self.resp_headers)
    }

    fn next_pending_frame(&mut self) -> Option<Frame<Bytes>> {
        let pending = self.pending_data.as_mut()?;
        let take = pending.len().min(USAGE_FRAME_SLICE_BYTES);
        let data = pending.split_to(take);
        if pending.is_empty() {
            self.pending_data = None;
        }
        self.record_delivery(&data);
        Some(Frame::data(data))
    }

    fn persist_usage_fact(
        record: UsageFactRecord,
        collector: EncodedUsageStream,
        status: u16,
        outcome: StreamOutcome,
        terminal_ms: u64,
    ) {
        let mut usage = collector.finish(matches!(outcome, StreamOutcome::CleanEof));
        if status != 200 {
            usage.status = StreamStatus::Invalid;
        }
        record.stats.record_status(usage.status);

        let (Some(exchange_id), Ok(emitted_at_ms)) =
            (record.exchange_id, i64::try_from(terminal_ms))
        else {
            record.stats.record_collection_failure();
            return;
        };
        let fact = usage.into_fact(
            exchange_id,
            record.occurred_at_ms,
            emitted_at_ms,
            "unknown".to_string(),
            record.vendor_request_id,
        );
        let ledger = record
            .ledger
            .read()
            .ok()
            .and_then(|slot| slot.as_ref().cloned());
        let Some(ledger) = ledger else {
            record.stats.record_collection_failure();
            return;
        };
        if ledger.record(&fact).is_ok() {
            record.stats.record_persisted();
        }
    }

    fn finish_usage_fact(&mut self, outcome: StreamOutcome, terminal_ms: u64) {
        let Some(record) = self.usage_fact.take() else {
            return;
        };
        if let Some(task) = self.accounting_task.take() {
            let status = self.status;
            let stats = Arc::clone(&record.stats);
            let Ok(runtime) = tokio::runtime::Handle::try_current() else {
                task.abort();
                stats.record_collection_failure();
                return;
            };
            // Drop cannot await accounting already in flight. Transfer terminal ownership
            // to one finalizer that awaits the bounded cooperative parser and persists the
            // incomplete fact; no received frame bytes are abandoned.
            runtime.spawn(async move {
                match task.await {
                    Ok((collector, _received)) => {
                        Self::persist_usage_fact(record, collector, status, outcome, terminal_ms)
                    }
                    Err(_) => stats.record_collection_failure(),
                }
            });
            return;
        }
        let Some(collector) = self.usage_collector.take() else {
            record.stats.record_collection_failure();
            return;
        };
        Self::persist_usage_fact(record, collector, self.status, outcome, terminal_ms);
    }

    fn schedule_reduce_interception(&self) {
        let Some((sink, stats, conversation_key, expected_tool_name)) = &self.reduce_record else {
            return;
        };
        if self.body_len != self.accumulated.len() {
            stats.record_parse_failure(format!(
                "response side copy truncated: retained {} of {} bytes",
                self.accumulated.len(),
                self.body_len
            ));
            return;
        }
        let body = self.accumulated.clone();
        let encoding = self.content_encoding().map(str::to_string);
        let sink = Arc::clone(sink);
        let stats = Arc::clone(stats);
        let conversation_key = conversation_key.clone();
        let expected_tool_name = expected_tool_name.clone();
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            stats.record_parse_failure("Tokio runtime unavailable at response EOF");
            return;
        };
        runtime.spawn_blocking(move || {
            let decoded = match decode_body(&body, encoding.as_deref()) {
                Ok(bytes) => bytes,
                Err(error) => {
                    stats.record_parse_failure(format!("response decode: {error}"));
                    return;
                }
            };
            let sse = match std::str::from_utf8(&decoded) {
                Ok(sse) => sse,
                Err(error) => {
                    stats.record_parse_failure(format!("decoded response is not UTF-8: {error}"));
                    return;
                }
            };
            let calls = match parse_reduce_calls(sse, &expected_tool_name) {
                Ok(calls) => calls,
                Err(error) => {
                    stats.record_parse_failure(format!("Anthropic SSE parse: {error}"));
                    return;
                }
            };
            if calls.is_empty() {
                return;
            }
            let call_count = calls.len();
            stats.record_intercepted(call_count);
            match sink.try_enqueue(conversation_key, calls) {
                Ok(()) => stats.record_queued(call_count),
                Err(_) => stats.record_queue_drop(call_count),
            }
        });
    }

    fn flush_capture(&mut self, outcome: StreamOutcome) {
        if self.flushed {
            return;
        }
        self.flushed = true;
        let terminal_ms = now_ms();
        if let Some(id) = self.exchange_id {
            self.capture.write_response(
                &ResponseMeta {
                    exchange_id: id,
                    status: self.status,
                    headers: &self.resp_headers,
                    body_len: self.body_len,
                    completed_at_ms: terminal_ms,
                },
                &self.accumulated,
            );
        }
        self.finish_usage_fact(outcome, terminal_ms);
        let clean = self.status == 200 && matches!(outcome, StreamOutcome::CleanEof);
        // Record usage before removing cohort membership. Otherwise a successor could
        // begin from an idle lineage and read the previous turn's stale pressure value.
        if clean {
            if let Some(record) = &self.usage_record {
                let enc = self.content_encoding().map(str::to_string);
                record.store.record_from_response(
                    &record.scope_key,
                    &self.accumulated,
                    enc.as_deref(),
                    i64::try_from(terminal_ms).unwrap_or(i64::MAX),
                    ObservedPass {
                        context_limit_tokens: record.context_limit,
                        forwarded_bytes: Some(record.forwarded_bytes),
                        causality: UsageRecordCausality {
                            sequence: record.sequence,
                            idle_at_begin: record.idle_at_begin,
                        },
                    },
                );
            }
            self.schedule_reduce_interception();
        }
        // This is the single explicit terminal. Drop is the fallback for every panic,
        // cancellation, response-build failure, or body drop before this point.
        if let Some(request) = self.lineage_request.as_mut() {
            request.finish(clean, i64::try_from(terminal_ms).unwrap_or(i64::MAX));
        }
    }
}

impl<B> Drop for TeeBody<B> {
    fn drop(&mut self) {
        if !self.flushed {
            self.flush_capture(StreamOutcome::UpstreamError);
        }
    }
}

impl<B> Body for TeeBody<B>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    type Data = Bytes;
    type Error = String;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if let Some(task) = this.accounting_task.as_mut() {
            match Pin::new(task).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => {
                    this.accounting_task = None;
                    match result {
                        Ok((collector, received)) => {
                            this.usage_collector = Some(collector);
                            this.pending_data = Some(received);
                        }
                        Err(error) => {
                            if let Some(record) = this.usage_fact.take() {
                                record.stats.record_collection_failure();
                            }
                            return Poll::Ready(Some(Err(format!(
                                "usage accounting task failed before response delivery: {error}"
                            ))));
                        }
                    }
                }
            }
        }
        if this.delivered_since_yield >= USAGE_DELIVERY_BUDGET_BYTES {
            this.delivered_since_yield = 0;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        if this.pending_data.is_some() {
            let frame = this.next_pending_frame();
            if let Some(data) = frame.as_ref().and_then(Frame::data_ref) {
                this.delivered_since_yield = this.delivered_since_yield.saturating_add(data.len());
            }
            return Poll::Ready(frame.map(Ok));
        }
        match Pin::new(&mut this.upstream).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if this.usage_collector.is_some() {
                    match frame.into_data() {
                        Ok(data) if !data.is_empty() => {
                            // The accounting task owns the frame until parsing catches up, then
                            // returns the same `Bytes` allocation for byte-identical delivery.
                            // No body copy or queue is created.
                            let collector = this.usage_collector.take().expect("checked above");
                            match tokio::runtime::Handle::try_current() {
                                Ok(runtime) => {
                                    this.accounting_task = Some(
                                        runtime.spawn(account_received_frame(collector, data)),
                                    );
                                }
                                Err(_) => {
                                    if let Some(record) = this.usage_fact.take() {
                                        record.stats.record_collection_failure();
                                    }
                                    this.record_delivery(&data);
                                    return Poll::Ready(Some(Ok(Frame::data(data))));
                                }
                            }
                            cx.waker().wake_by_ref();
                            Poll::Pending
                        }
                        Ok(data) => {
                            this.record_delivery(&data);
                            Poll::Ready(Some(Ok(Frame::data(data))))
                        }
                        Err(frame) => Poll::Ready(Some(Ok(frame))),
                    }
                } else {
                    if let Some(data) = frame.data_ref() {
                        this.record_delivery(data);
                    }
                    Poll::Ready(Some(Ok(frame)))
                }
            }
            Poll::Ready(Some(Err(e))) => {
                // Upstream stream error: flush what we captured, surface the error.
                this.flush_capture(StreamOutcome::UpstreamError);
                Poll::Ready(Some(Err(format!("upstream body stream: {e}"))))
            }
            Poll::Ready(None) => {
                this.flush_capture(StreamOutcome::CleanEof);
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Append `data` to `buf` but never let `buf` grow past `cap` bytes: keep the
/// FRONT of the stream (where SSE's first `message_start` usage event lives) and
/// drop the overflow tail. Pure so the cap arithmetic is testable without a live
/// upstream body.
fn append_capped(buf: &mut Vec<u8>, data: &[u8], cap: usize) {
    let remaining = cap.saturating_sub(buf.len());
    if remaining > 0 {
        let take = remaining.min(data.len());
        buf.extend_from_slice(&data[..take]);
    }
}

/// Parse a `host:port` or bare-port listen spec into a loopback SocketAddr.
///
/// Accepts a bare port (e.g. `8377`, bound on `127.0.0.1`) or a full `host:port`.
/// A full address MUST be a loopback host: the proxy forwards the harness's
/// authenticated upstream traffic with no auth of its own, so binding a routable
/// interface would expose it to every host that can reach that interface. A
/// non-loopback spec is rejected rather than silently honored.
pub fn parse_listen_addr(spec: &str) -> Result<SocketAddr, String> {
    if let Ok(port) = spec.parse::<u16>() {
        return Ok(SocketAddr::from(([127, 0, 0, 1], port)));
    }
    let addr = spec
        .parse::<SocketAddr>()
        .map_err(|e| format!("invalid listen spec '{spec}': {e}"))?;
    if !addr.ip().is_loopback() {
        return Err(format!(
            "refusing to bind non-loopback address '{spec}': the proxy must listen on \
             loopback only (it forwards the harness's authenticated traffic with no auth \
             of its own)"
        ));
    }
    Ok(addr)
}

#[cfg(test)]
mod tests {

    /// Guidance is appended and the anchor follows it, still inside the provider's budget.
    ///
    /// The transform consolidates the system side to free a breakpoint for the delta, then
    /// this path appends guidance as a new last system block. Consolidating again is what
    /// moves the anchor onto that block: guidance is part of the stable prefix, so an
    /// anchor sitting behind it would leave it outside the cached span.
    ///
    /// Asserts the marker total too, because the transform planned its message anchors
    /// against a budget that assumed exactly one system marker survives this step. If the
    /// two ever disagree the request reaches five and the gate refuses a body that was
    /// correct when it was planned -- which is the shape that fenced the first live turn.
    #[test]
    fn appending_guidance_moves_the_anchor_onto_it_and_stays_within_budget() {
        let marker = serde_json::json!({ "type": "ephemeral" });
        let transform_output = serde_json::to_vec(&serde_json::json!({
            "system": [
                { "type": "text", "text": "billing" },
                { "type": "text", "text": "identity" },
                { "type": "text", "text": "prompt", "cache_control": marker },
            ],
            "messages": [
                { "role": "user",
                  "content": [{ "type": "text", "text": "m0", "cache_control": marker }] },
                { "role": "user",
                  "content": [{ "type": "text", "text": "m1", "cache_control": marker }] },
                { "role": "user",
                  "content": [{ "type": "text", "text": "tail", "cache_control": marker }] },
            ],
        }))
        .unwrap();
        let guidance =
            serde_json::to_vec(&serde_json::json!({ "type": "text", "text": "guidance" })).unwrap();

        let sent = append_guidance_to_body(&transform_output, Some(&guidance));
        let value: serde_json::Value = serde_json::from_slice(&sent).unwrap();
        let system = value["system"].as_array().unwrap();

        assert_eq!(system.len(), 4, "guidance must be appended");
        assert_eq!(
            system.last().unwrap()["text"].as_str(),
            Some("guidance"),
            "guidance belongs last"
        );
        let anchored: Vec<usize> = system
            .iter()
            .enumerate()
            .filter(|(_, block)| block.get("cache_control").is_some())
            .map(|(index, _)| index)
            .collect();
        assert_eq!(
            anchored,
            vec![3],
            "the single system anchor must sit on the guidance block"
        );

        let message_markers = value["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|message| message["content"].as_array().unwrap())
            .filter(|block| block.get("cache_control").is_some())
            .count();
        assert_eq!(
            anchored.len() + message_markers,
            4,
            "the provider allows four breakpoints and the plan spends exactly four"
        );
        crate::outbound::validate_anthropic_outbound(&sent)
            .expect("the exact bytes sent upstream must pass the gate");
    }
    use super::*;
    use http_body_util::StreamBody;
    use std::{fs, io};
    use tokio_stream::iter;

    fn hdr(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn usage_ledger(label: &str) -> (UsageFactSlot, Arc<crate::UsageFactStore>) {
        use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};

        let dir = temp_capture_dir(label);
        fs::create_dir_all(&dir).unwrap();
        let descriptor = StorageDescriptor {
            module_id: "thalamus".into(),
            storage_namespace: label.into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: dir.join("store.db").to_string_lossy().into_owned(),
            },
        };
        let shared = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
        let ledger = Arc::new(crate::UsageFactStore::from_shared(shared, 5_000).unwrap());
        let slot = crate::empty_usage_fact_slot();
        *slot.write().unwrap() = Some(Arc::clone(&ledger));
        (slot, ledger)
    }

    fn usage_record(
        ledger: UsageFactSlot,
        stats: Arc<UsageFactStats>,
        exchange_id: u64,
    ) -> UsageFactRecord {
        UsageFactRecord {
            ledger,
            stats,
            exchange_id: Some(exchange_id),
            occurred_at_ms: Some(4_900),
            vendor_request_id: Some(format!("req-{exchange_id}")),
        }
    }

    struct HintedBody {
        inner: Full<Bytes>,
        hint: hyper::body::SizeHint,
    }

    impl HintedBody {
        fn with_exact(data: Bytes, exact: u64) -> Self {
            let mut hint = hyper::body::SizeHint::new();
            hint.set_exact(exact);
            Self {
                inner: Full::new(data),
                hint,
            }
        }
    }

    impl Body for HintedBody {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            Pin::new(&mut self.inner).poll_frame(cx)
        }

        fn is_end_stream(&self) -> bool {
            self.inner.is_end_stream()
        }

        fn size_hint(&self) -> hyper::body::SizeHint {
            self.hint.clone()
        }
    }

    #[test]
    fn advertised_reduce_tool_is_not_transform_ready_without_full_guidance() {
        let absent = GuidanceMaterial::none();
        let full = GuidanceMaterial {
            hash16: "0123456789abcdef".to_string(),
            block: Some(br#"{"type":"text","text":"full"}"#.to_vec()),
        };

        assert!(reduce_surface_transform_ready(false, false, &absent));
        assert!(!reduce_surface_transform_ready(true, true, &absent));
        assert!(!reduce_surface_transform_ready(true, false, &full));
        assert!(reduce_surface_transform_ready(true, true, &full));
    }

    #[test]
    fn raw_retry_body_is_built_only_inside_retry_branch() {
        let source = include_str!("proxy.rs");
        let retry_branch = source.find("if should_raw_retry {").unwrap();
        let construction = source
            .find("let raw_retry_bytes = Bytes::from(append_guidance_to_body(")
            .unwrap();
        let retry_request = source
            .find(".request(build_upstream(raw_retry_bytes.clone())?)")
            .unwrap();

        assert!(retry_branch < construction);
        assert!(construction < retry_request);
    }

    /// The two ceilings answer different questions, so a standard request must report
    /// two different numbers: fold here, and stop being sendable there.
    /// The bytes the validity gate checks are the bytes that get sent, notice included.
    ///
    /// Two call sites build the outbound body -- one to check it, one to send it -- and a
    /// notice added to only one of them would mean the gate passed a body the provider
    /// never saw, or refused one it never got. Asserting they agree is the cheap way to
    /// keep that impossible.
    #[test]
    fn the_checked_body_and_the_sent_body_are_assembled_the_same_way() {
        let body = serde_json::to_vec(&serde_json::json!({
            "system": [{ "type": "text", "text": "sys" }],
            "messages": [{ "role": "user", "content": [{ "type": "text", "text": "hi" }] }],
        }))
        .unwrap();
        let notice = crate::Channel2Directive {
            text: "reclaim some history".to_string(),
            directive_id: "d-1".to_string(),
        };

        let with_notice = assemble_outbound(&body, None, Some(&notice));
        let without = assemble_outbound(&body, None, None);

        assert!(
            String::from_utf8_lossy(&with_notice).contains("reclaim some history"),
            "the notice must reach the assembled body"
        );
        assert!(
            String::from_utf8_lossy(&with_notice).contains("<system-reminder>"),
            "and must arrive dressed as the harness dresses its own"
        );
        assert!(
            !String::from_utf8_lossy(&without).contains("reclaim some history"),
            "a pass with no notice must be untouched, or the check above proves nothing"
        );
        validate_anthropic_outbound(&with_notice)
            .expect("a delivered notice must leave the request valid");
    }

    #[test]
    fn geometry_reports_the_fold_denominator_and_the_provider_wall_separately() {
        let g = geometry_for_request(DEFAULT_CONTEXT_LIMIT_TOKENS, &[]);
        assert_eq!(g.usable_soft, 167_000);
        assert_eq!(g.usable_hard, 200_000);
        assert!(
            g.usable_soft < g.usable_hard,
            "a standard request must leave the harness room between them"
        );
        assert!(
            g.derivation.contains("200000") && g.derivation.contains("167000"),
            "the derivation must name both numbers it produced: {}",
            g.derivation
        );
    }

    /// Lowering the configured limit makes this gateway fold after a few turns instead of
    /// many, which is how a short test reaches a fold at all. It must not move the
    /// provider's limit: when to fold is this gateway's choice, when the harness can no
    /// longer assemble a turn is not. Scaling both would report a session as past saving
    /// while it still had most of its window left.
    #[test]
    fn a_scaled_down_drive_denominator_leaves_the_provider_wall_where_it_is() {
        let g = geometry_for_request(30_000, &[]);
        assert_eq!(g.usable_soft, 30_000, "the override drives the soft number");
        assert_eq!(
            g.usable_hard, 200_000,
            "the wall is a fact about the provider, not a setting"
        );
    }

    /// No provider limit below the nominal 1M window has ever been measured here, so
    /// there is no second number to give. Reporting the two as equal says exactly that.
    #[test]
    fn the_1m_window_reports_no_independent_wall() {
        let headers = hdr(&[("anthropic-beta", "context-1m-2025-08-07")]);
        let g = geometry_for_request(DEFAULT_CONTEXT_LIMIT_TOKENS, &headers);
        assert_eq!(g.usable_soft, CONTEXT_WINDOW_1M_NOMINAL);
        assert_eq!(
            g.usable_hard, g.usable_soft,
            "equal is the honest report when only one number is known"
        );
    }

    #[test]
    fn context_limit_uses_configured_default_without_1m_beta() {
        // A normal 200k session: the configured (167k) denominator, not 1M.
        let betas = "claude-code-20250219,oauth-2025-04-20,mid-conversation-system-2026-04-07";
        let (limit, is_1m) = context_limit_for_request(167_000, &hdr(&[("anthropic-beta", betas)]));
        assert_eq!(limit, 167_000);
        assert!(!is_1m);
        // No anthropic-beta header at all → still the configured default.
        let (limit, is_1m) = context_limit_for_request(167_000, &hdr(&[("x-other", "v")]));
        assert_eq!(limit, 167_000);
        assert!(!is_1m);
    }

    /// The extended-ttl beta is read from the request, not assumed.
    ///
    /// An hour-long cache marker is legal only when the harness offers this token, and a
    /// marker the provider refuses costs the turn under the refusal posture. So the
    /// negative case is the one that matters: a request without the token must report
    /// false even though every other Claude Code beta is present.
    #[test]
    fn the_extended_ttl_beta_is_detected_only_when_the_request_offers_it() {
        let with = "claude-code-20250219,oauth-2025-04-20,extended-cache-ttl-2025-04-11";
        assert!(extended_cache_ttl_offered(&hdr(&[(
            "anthropic-beta",
            with
        )])));
        assert!(extended_cache_ttl_offered(&hdr(&[(
            "Anthropic-Beta",
            "extended-cache-ttl-2025-04-11"
        )])));

        let without = "claude-code-20250219,oauth-2025-04-20,context-management-2025-06-27";
        assert!(!extended_cache_ttl_offered(&hdr(&[(
            "anthropic-beta",
            without
        )])));
        assert!(!extended_cache_ttl_offered(&hdr(&[("x-other", "v")])));
        assert!(!extended_cache_ttl_offered(&[]));
    }

    #[test]
    fn context_1m_beta_switches_to_nominal_window() {
        // A context-1m session uses the full 1M window (no 0.835 haircut) → under-trigger.
        let betas = "oauth-2025-04-20,context-1m-2025-08-07,effort-2025-11-24";
        let (limit, is_1m) = context_limit_for_request(167_000, &hdr(&[("anthropic-beta", betas)]));
        assert_eq!(limit, CONTEXT_WINDOW_1M_NOMINAL);
        assert!(is_1m);
        // Header name match is case-insensitive; token detected among many.
        let (limit, is_1m) = context_limit_for_request(
            167_000,
            &hdr(&[("Anthropic-Beta", "context-1m-2025-08-07")]),
        );
        assert_eq!(limit, CONTEXT_WINDOW_1M_NOMINAL);
        assert!(is_1m);
    }

    fn temp_capture_dir(label: &str) -> std::path::PathBuf {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "thalamus-proxy-tests-{label}-{}-{now}",
            std::process::id()
        ))
    }

    #[test]
    fn parse_listen_accepts_bare_port() {
        let addr = parse_listen_addr("8377").unwrap();
        assert_eq!(addr.port(), 8377);
        assert!(addr.ip().is_loopback());
    }

    #[test]
    fn append_capped_keeps_front_and_stops_at_cap() {
        let mut buf = Vec::new();
        // Under the cap: appended whole.
        append_capped(&mut buf, b"hello", 8);
        assert_eq!(buf, b"hello");
        // Crossing the cap: only the bytes that fit (the front) are kept.
        append_capped(&mut buf, b"world", 8);
        assert_eq!(buf, b"hellowor", "keeps the front up to the cap");
        // Already at the cap: further data is dropped, no growth, no panic.
        append_capped(&mut buf, b"XXXX", 8);
        assert_eq!(buf.len(), 8);
        assert_eq!(buf, b"hellowor");
    }

    #[test]
    fn parse_listen_accepts_full_addr() {
        let addr = parse_listen_addr("127.0.0.1:9001").unwrap();
        assert_eq!(addr.port(), 9001);
    }

    #[test]
    fn parse_listen_rejects_garbage() {
        assert!(parse_listen_addr("not-an-addr").is_err());
    }

    #[test]
    fn parse_listen_rejects_non_loopback() {
        // A routable bind would expose the unauthenticated proxy to the network.
        assert!(parse_listen_addr("0.0.0.0:8377").is_err());
        assert!(parse_listen_addr("192.168.1.10:8377").is_err());
        // Loopback in either form is accepted.
        assert!(parse_listen_addr("127.0.0.1:8377").is_ok());
        assert!(parse_listen_addr("[::1]:8377").is_ok());
    }

    #[test]
    fn capture_header_pairs_redact_credentials_not_plain_pairs() {
        let mut headers = HeaderMap::new();
        headers.insert(
            hyper::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer sk-live-secret"),
        );
        headers.insert(
            HeaderName::from_static("x-api-key"),
            HeaderValue::from_static("key-live-secret"),
        );
        headers.insert(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        );
        let plain = header_pairs(&headers);
        let capture = header_pairs_for_capture(&headers);
        assert_eq!(
            plain.iter().find(|(k, _)| k == "authorization").unwrap().1,
            "Bearer sk-live-secret"
        );
        assert_eq!(
            capture
                .iter()
                .find(|(k, _)| k == "authorization")
                .unwrap()
                .1,
            CAPTURE_REDACTED
        );
        assert_eq!(
            capture.iter().find(|(k, _)| k == "x-api-key").unwrap().1,
            CAPTURE_REDACTED
        );
        assert_eq!(
            capture.iter().find(|(k, _)| k == "content-type").unwrap().1,
            "application/json"
        );
    }

    #[tokio::test]
    async fn capture_redacts_authorization_while_upstream_receives_real_value() {
        use hyper::body::Incoming;
        use std::sync::Mutex as StdMutex;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        #[derive(Clone, Default)]
        struct UpstreamAuth(Arc<StdMutex<Option<String>>>);
        let auth_sink = UpstreamAuth::default();

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let upstream_port = listener.local_addr().unwrap().port();
        let auth_for_server = auth_sink.clone();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let io = TokioIo::new(stream);
            let auth = auth_for_server.clone();
            let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                let auth = auth.clone();
                async move {
                    let token = req
                        .headers()
                        .get(hyper::header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .map(|s| s.to_string());
                    *auth.0.lock().unwrap() = token;
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(200)
                            .header("content-type", "text/plain")
                            .body(Full::new(Bytes::from_static(b"ok")))
                            .unwrap(),
                    )
                }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, service)
                .await;
        });

        let capture_dir = temp_capture_dir("auth-redact");
        let proxy_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let state = ProxyState {
            transform_required: false,
            channel2_ledger: Default::default(),
            upstream: Upstream::http_loopback(upstream_port),
            client: build_upstream_client(&Upstream::http_loopback(upstream_port)),
            capture: CaptureSink::to_dir(&capture_dir),
            failure: Arc::new(Mutex::new(FailureSink::open(capture_dir.join("f.json")))),
            pipeline: empty_pipeline_slot(),
            usage_store: None,
            usage_facts: crate::usage_facts::empty_usage_fact_slot(),
            usage_fact_stats: Arc::new(UsageFactStats::default()),
            instance_map: None,
            context_limit_tokens: DEFAULT_CONTEXT_LIMIT_TOKENS,
            subagent_parse_miss: Arc::new(AtomicU64::new(0)),
            compaction_seen: Arc::new(AtomicU64::new(0)),
            compaction_observations: Default::default(),
            compaction_answered: Arc::new(AtomicU64::new(0)),
            transcript_reads_before_compaction: Arc::new(AtomicU64::new(0)),
            transcript_reads_after_compaction: Arc::new(AtomicU64::new(0)),
            decision_log: DecisionLog::disabled(),
            context_1m_seen: Arc::new(AtomicU64::new(0)),
            connection_semaphore: default_connection_semaphore(),
            guidance: empty_guidance_slot(),
            reduce_sink: empty_reduce_sink_slot(),
            reduce_stats: Arc::new(ReduceStats::default()),
            ingress_allocator: Arc::new(IngressAllocator::with_boot_id("test-boot")),
        };
        tokio::spawn(async move {
            let _ = run_listener(proxy_listener, state).await;
        });

        let secret = "Bearer sk-ant-test-credential";
        let body = br#"{"model":"x","messages":[]}"#;
        let mut client = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
        let request = format!(
            "POST /v1/messages HTTP/1.1\r\n\
             Host: api.anthropic.com\r\n\
             Authorization: {secret}\r\n\
             Content-Type: application/json\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\
             \r\n",
            body.len()
        );
        client.write_all(request.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let mut discard = [0u8; 4096];
        let _ = client.read(&mut discard).await;

        let meta_json = fs::read_to_string(capture_dir.join("000-req-meta.json")).unwrap();
        assert!(
            meta_json.contains(CAPTURE_REDACTED),
            "capture meta must not contain the live credential: {meta_json}"
        );
        assert!(
            !meta_json.contains("sk-ant-test-credential"),
            "capture meta leaked credential"
        );
        assert_eq!(
            auth_sink.0.lock().unwrap().as_deref(),
            Some(secret),
            "upstream must receive the real Authorization value"
        );
        let _ = fs::remove_dir_all(capture_dir);
    }

    #[tokio::test]
    async fn upstream_header_timeout_returns_gateway_timeout_not_hang() {
        use hyper::body::Incoming;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        struct TrackingTransform(crate::ResponseObservationStore);

        #[async_trait::async_trait]
        impl crate::Transform for TrackingTransform {
            async fn apply(&self, input: &crate::TransformInput) -> crate::TransformResult {
                let lineage_request = input.request_stamp.as_ref().and_then(|stamp| {
                    self.0.begin_request(
                        "sess-timeout",
                        stamp.request_sequence,
                        i64::try_from(now_ms()).unwrap_or(i64::MAX),
                    )
                });
                crate::TransformResult {
                    d5_failure: None,
                    d5_carry: None,
                    d5_returned: None,
                    channel2_directive: None,
                    outcome: crate::TransformOutcome::Passthrough,
                    conversation_key: Some("sess-timeout".into()),
                    resolved_conversation_key: Some("sess-timeout".into()),
                    surface_state: crate::TransformSurfaceState::Inactive,
                    row_version: None,
                    send_permit: None,
                    lineage_request,
                }
            }
        }

        let _timeout_setting = EnvSetting::set(UPSTREAM_RESPONSE_HEADER_TIMEOUT_ENV, "1");

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let upstream_port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let io = TokioIo::new(stream);
            let service = hyper::service::service_fn(|_req: Request<Incoming>| async {
                std::future::pending::<()>().await;
                #[allow(unreachable_code)]
                Ok::<_, Infallible>(Response::new(Full::new(Bytes::new())))
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, service)
                .await;
        });

        let observations = crate::ResponseObservationStore::new();
        let pipeline = Arc::new(crate::TransformPipeline::new(Box::new(TrackingTransform(
            observations.clone(),
        ))));
        let pipeline_slot = empty_pipeline_slot();
        *pipeline_slot.write().unwrap() = Some(pipeline);

        let capture_dir = temp_capture_dir("upstream-timeout");
        let proxy_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let state = ProxyState {
            transform_required: false,
            channel2_ledger: Default::default(),
            upstream: Upstream::http_loopback(upstream_port),
            client: build_upstream_client(&Upstream::http_loopback(upstream_port)),
            capture: CaptureSink::to_dir(&capture_dir),
            failure: Arc::new(Mutex::new(FailureSink::open(capture_dir.join("f.json")))),
            pipeline: pipeline_slot,
            usage_store: None,
            usage_facts: crate::usage_facts::empty_usage_fact_slot(),
            usage_fact_stats: Arc::new(UsageFactStats::default()),
            instance_map: None,
            context_limit_tokens: DEFAULT_CONTEXT_LIMIT_TOKENS,
            subagent_parse_miss: Arc::new(AtomicU64::new(0)),
            compaction_seen: Arc::new(AtomicU64::new(0)),
            compaction_observations: Default::default(),
            compaction_answered: Arc::new(AtomicU64::new(0)),
            transcript_reads_before_compaction: Arc::new(AtomicU64::new(0)),
            transcript_reads_after_compaction: Arc::new(AtomicU64::new(0)),
            decision_log: DecisionLog::disabled(),
            context_1m_seen: Arc::new(AtomicU64::new(0)),
            connection_semaphore: default_connection_semaphore(),
            guidance: empty_guidance_slot(),
            reduce_sink: empty_reduce_sink_slot(),
            reduce_stats: Arc::new(ReduceStats::default()),
            ingress_allocator: Arc::new(IngressAllocator::with_boot_id("test-boot")),
        };
        tokio::spawn(async move {
            let _ = run_listener(proxy_listener, state).await;
        });

        let body = br#"{"model":"m","system":[{"type":"text","text":"Primary working directory: /w/p"}],"messages":[{"role":"user","content":"hi"}]}"#;
        let started = std::time::Instant::now();
        let mut client = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
        let request = format!(
            "POST /v1/messages HTTP/1.1\r\n\
             Host: api.anthropic.com\r\n\
             X-Claude-Code-Session-Id: sess-timeout\r\n\
             Content-Type: application/json\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\
             \r\n",
            body.len()
        );
        client.write_all(request.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 512];
        while let Ok(n) = client.read(&mut tmp).await {
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(5),
            "handler hung instead of timing out: {:?}",
            elapsed
        );
        let head = String::from_utf8_lossy(&buf);
        assert!(
            head.contains("504") || head.to_lowercase().contains("gateway timeout"),
            "expected gateway timeout response, got: {head}"
        );
        let successor = observations
            .begin_request("sess-timeout", 2, i64::MAX)
            .unwrap();
        assert!(successor.ticket().idle_at_begin);
        assert_eq!(successor.ticket().prev_clean_completed_at_ms, None);
        let _ = fs::remove_dir_all(capture_dir);
    }

    #[tokio::test]
    async fn count_tokens_bypasses_transform_guidance_and_forwards_verbatim() {
        use crate::{
            pipeline::TransformPipeline,
            transform::{Transform, TransformInput, TransformOutcome, TransformResult},
        };
        use async_trait::async_trait;
        use hyper::body::Incoming;
        use std::sync::{atomic::AtomicUsize, Mutex as StdMutex};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        /// The upstream path and body bytes captured by the mock server, shared with the
        /// assertions after the exchange completes.
        type RecordedExchange = Arc<StdMutex<Option<(String, Vec<u8>)>>>;

        #[derive(Clone, Default)]
        struct UpstreamRecord(RecordedExchange);

        let upstream_record = UpstreamRecord::default();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let upstream_port = listener.local_addr().unwrap().port();
        let record_for_server = upstream_record.clone();
        let upstream_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let io = TokioIo::new(stream);
            let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                let record = record_for_server.clone();
                async move {
                    let path = req
                        .uri()
                        .path_and_query()
                        .map(|value| value.as_str().to_string())
                        .unwrap();
                    let body = req.into_body().collect().await.unwrap().to_bytes();
                    *record.0.lock().unwrap() = Some((path, body.to_vec()));
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(200)
                            .header("content-type", "application/json")
                            .body(Full::new(Bytes::from_static(br#"{"input_tokens":123}"#)))
                            .unwrap(),
                    )
                }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, service)
                .await;
        });

        struct CountingRewrite(Arc<AtomicUsize>);
        #[async_trait]
        impl Transform for CountingRewrite {
            async fn apply(&self, input: &TransformInput) -> TransformResult {
                self.0.fetch_add(1, Ordering::Relaxed);
                let rewritten = String::from_utf8(input.body.clone())
                    .unwrap()
                    .replace(r#""content":"hi""#, r#""content":"rewritten""#)
                    .into_bytes();
                TransformResult {
                    d5_failure: None,
                    d5_carry: None,
                    d5_returned: None,
                    channel2_directive: None,
                    outcome: TransformOutcome::Rewritten(rewritten),
                    conversation_key: Some("sess-count".to_string()),
                    resolved_conversation_key: Some("sess-count".to_string()),
                    surface_state: crate::transform::TransformSurfaceState::Inactive,
                    row_version: None,
                    send_permit: None,
                    lineage_request: None,
                }
            }
        }

        struct CountingGuidance(Arc<AtomicUsize>);
        #[async_trait]
        impl GuidanceProvider for CountingGuidance {
            async fn resolve_guidance(
                &self,
                _session_id: &str,
                _project_root: Option<&str>,
                _variant: crate::GuidanceVariant,
            ) -> GuidanceMaterial {
                self.0.fetch_add(1, Ordering::Relaxed);
                GuidanceMaterial {
                    hash16: "0123456789abcdef".to_string(),
                    block: Some(br#"{"type":"text","text":"guidance"}"#.to_vec()),
                }
            }
        }

        let transform_calls = Arc::new(AtomicUsize::new(0));
        let pipeline = Arc::new(TransformPipeline::new(Box::new(CountingRewrite(
            Arc::clone(&transform_calls),
        ))));
        let pipeline_slot = empty_pipeline_slot();
        *pipeline_slot.write().unwrap() = Some(pipeline);

        let guidance_calls = Arc::new(AtomicUsize::new(0));
        let guidance_slot = empty_guidance_slot();
        *guidance_slot.write().unwrap() =
            Some(Arc::new(CountingGuidance(Arc::clone(&guidance_calls))));

        let failure_dir = temp_capture_dir("count-tokens-passthrough");
        let upstream = Upstream::http_loopback(upstream_port);
        let state = ProxyState {
            transform_required: false,
            channel2_ledger: Default::default(),
            upstream: upstream.clone(),
            client: build_upstream_client(&upstream),
            capture: CaptureSink::disabled(),
            failure: Arc::new(Mutex::new(FailureSink::open(failure_dir.join("f.json")))),
            pipeline: pipeline_slot,
            usage_store: Some(UsageStore::new()),
            usage_facts: crate::usage_facts::empty_usage_fact_slot(),
            usage_fact_stats: Arc::new(UsageFactStats::default()),
            instance_map: None,
            context_limit_tokens: DEFAULT_CONTEXT_LIMIT_TOKENS,
            subagent_parse_miss: Arc::new(AtomicU64::new(0)),
            compaction_seen: Arc::new(AtomicU64::new(0)),
            compaction_observations: Default::default(),
            compaction_answered: Arc::new(AtomicU64::new(0)),
            transcript_reads_before_compaction: Arc::new(AtomicU64::new(0)),
            transcript_reads_after_compaction: Arc::new(AtomicU64::new(0)),
            decision_log: DecisionLog::disabled(),
            context_1m_seen: Arc::new(AtomicU64::new(0)),
            connection_semaphore: default_connection_semaphore(),
            guidance: guidance_slot,
            reduce_sink: empty_reduce_sink_slot(),
            reduce_stats: Arc::new(ReduceStats::default()),
            ingress_allocator: Arc::new(IngressAllocator::with_boot_id("test-boot")),
        };

        let proxy_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let proxy_task = tokio::spawn(async move {
            let _ = run_listener(proxy_listener, state).await;
        });

        let raw_body = br#"{"model":"m","system":[{"type":"text","text":"Primary working directory: /w/p"}],"messages":[{"role":"user","content":"hi"}]}"#;
        let mut client = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
        let request = format!(
            "POST /v1/messages/count_tokens?beta=true HTTP/1.1\r\n\
             Host: api.anthropic.com\r\n\
             X-Claude-Code-Session-Id: sess-count\r\n\
             Content-Type: application/json\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\
             \r\n",
            raw_body.len()
        );
        client.write_all(request.as_bytes()).await.unwrap();
        client.write_all(raw_body).await.unwrap();
        let mut response = Vec::new();
        client.read_to_end(&mut response).await.unwrap();

        assert!(
            String::from_utf8_lossy(&response).contains("input_tokens"),
            "the upstream response must reach the client"
        );
        assert_eq!(transform_calls.load(Ordering::Relaxed), 0);
        assert_eq!(guidance_calls.load(Ordering::Relaxed), 0);
        let (upstream_path, upstream_body) = upstream_record
            .0
            .lock()
            .unwrap()
            .clone()
            .expect("upstream received count_tokens request");
        assert_eq!(upstream_path, "/v1/messages/count_tokens?beta=true");
        assert_eq!(upstream_body, raw_body);

        proxy_task.abort();
        let _ = proxy_task.await;
        let _ = upstream_task.await;
        let _ = fs::remove_dir_all(failure_dir);
    }

    /// A rewrite the provider would reject reaches nobody: not the provider, and not the
    /// harness as its own array.
    ///
    /// Asserting only that the pass is labelled as fenced leaves the sending unchecked --
    /// an implementation that reported the fence and forwarded anyway would satisfy that,
    /// and the record would claim a refusal that did not happen. So this reads what the
    /// provider actually received, and that it received nothing at all.
    #[tokio::test]
    async fn a_rewrite_the_provider_would_reject_is_not_sent_to_the_provider() {
        use crate::{
            pipeline::TransformPipeline,
            transform::{Transform, TransformInput, TransformOutcome, TransformResult},
        };
        use async_trait::async_trait;
        use hyper::body::Incoming;
        use std::sync::Mutex as StdMutex;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let upstream_record: Arc<StdMutex<Option<Vec<u8>>>> = Arc::new(StdMutex::new(None));
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let upstream_port = listener.local_addr().unwrap().port();
        let record_for_server = Arc::clone(&upstream_record);
        let upstream_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let io = TokioIo::new(stream);
            let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                let record = Arc::clone(&record_for_server);
                async move {
                    let body = req.into_body().collect().await.unwrap().to_bytes();
                    *record.lock().unwrap() = Some(body.to_vec());
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(200)
                            .body(Full::new(Bytes::from_static(br#"{"ok":true}"#)))
                            .unwrap(),
                    )
                }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, service)
                .await;
        });

        /// Produces a body the provider rejects: an in-array system message followed by a
        /// user message, which its placement rule forbids.
        ///
        /// Carries a send permit, as every real rewrite does. That is what makes this the
        /// leak-prone shape rather than a simpler degrade: the permit is acquired before
        /// the body is judged, so a rewrite fenced by the outbound gate reaches the
        /// refusal still holding one, and the refusal returns early.
        struct InvalidRewrite(crate::RowVersionTracker);
        #[async_trait]
        impl Transform for InvalidRewrite {
            async fn apply(&self, _input: &TransformInput) -> TransformResult {
                let (_, send_permit) = self.0.admit("sess-invalid", 1).await;
                let invalid = br#"{"model":"m","messages":[{"role":"system","content":"x"},{"role":"user","content":"y"}]}"#.to_vec();
                TransformResult {
                    d5_failure: None,
                    d5_carry: None,
                    d5_returned: None,
                    channel2_directive: None,
                    outcome: TransformOutcome::Rewritten(invalid),
                    conversation_key: Some("sess-invalid".to_string()),
                    resolved_conversation_key: Some("sess-invalid".to_string()),
                    surface_state: crate::transform::TransformSurfaceState::Inactive,
                    row_version: Some(1),
                    send_permit: Some(send_permit),
                    lineage_request: None,
                }
            }
        }

        let row_versions = crate::RowVersionTracker::default();
        let pipeline_slot = empty_pipeline_slot();
        *pipeline_slot.write().unwrap() = Some(Arc::new(TransformPipeline::new(Box::new(
            InvalidRewrite(row_versions.clone()),
        ))));

        let failure_dir = temp_capture_dir("invalid-rewrite-withheld");
        let upstream = Upstream::http_loopback(upstream_port);
        let state = ProxyState {
            transform_required: false,
            channel2_ledger: Default::default(),
            upstream: upstream.clone(),
            client: build_upstream_client(&upstream),
            capture: CaptureSink::disabled(),
            failure: Arc::new(Mutex::new(FailureSink::open(failure_dir.join("f.json")))),
            pipeline: pipeline_slot,
            usage_store: Some(UsageStore::new()),
            usage_facts: crate::usage_facts::empty_usage_fact_slot(),
            usage_fact_stats: Arc::new(UsageFactStats::default()),
            instance_map: None,
            context_limit_tokens: DEFAULT_CONTEXT_LIMIT_TOKENS,
            subagent_parse_miss: Arc::new(AtomicU64::new(0)),
            compaction_seen: Arc::new(AtomicU64::new(0)),
            compaction_observations: Default::default(),
            compaction_answered: Arc::new(AtomicU64::new(0)),
            transcript_reads_before_compaction: Arc::new(AtomicU64::new(0)),
            transcript_reads_after_compaction: Arc::new(AtomicU64::new(0)),
            decision_log: DecisionLog::disabled(),
            context_1m_seen: Arc::new(AtomicU64::new(0)),
            connection_semaphore: default_connection_semaphore(),
            guidance: empty_guidance_slot(),
            reduce_sink: empty_reduce_sink_slot(),
            reduce_stats: Arc::new(ReduceStats::default()),
            ingress_allocator: Arc::new(IngressAllocator::with_boot_id("test-boot")),
        };

        let proxy_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let proxy_task = tokio::spawn(async move {
            let _ = run_listener(proxy_listener, state).await;
        });

        let raw_body = br#"{"model":"m","system":[{"type":"text","text":"Primary working directory: /w/p"}],"messages":[{"role":"user","content":"hi"}]}"#;
        let mut client = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
        let request = format!(
            "POST /v1/messages HTTP/1.1\r\n\
             Host: api.anthropic.com\r\n\
             X-Claude-Code-Session-Id: sess-invalid\r\n\
             Content-Type: application/json\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\
             \r\n",
            raw_body.len()
        );
        client.write_all(request.as_bytes()).await.unwrap();
        client.write_all(raw_body).await.unwrap();
        let mut response = Vec::new();
        client.read_to_end(&mut response).await.unwrap();

        assert!(
            String::from_utf8_lossy(&response).starts_with("HTTP/1.1 503"),
            "a turn with no valid array must be refused: {}",
            String::from_utf8_lossy(&response)
                .lines()
                .next()
                .unwrap_or("")
        );
        assert!(
            upstream_record.lock().unwrap().is_none(),
            "something was forwarded for a turn the transform could not produce an array \
             for; whether it was the invalid rewrite or the harness's own array, the \
             conversation the provider saw is not the one the agent is working in"
        );
        // The lineage gate is free again, so the harness's retries can proceed.
        //
        // This is the shape that can actually leak: the permit is taken before the body is
        // judged, so a rewrite the outbound gate rejects arrives at the refusal still
        // holding one. A permit left behind would not fail the retries, it would HANG
        // them, and refusing is precisely what causes a run of retries on this lineage.
        assert!(
            row_versions
                .send_gate("sess-invalid")
                .try_lock_owned()
                .is_ok(),
            "the send permit outlived the refused turn, so every retry the refusal \
             provokes would block on a gate nothing will release"
        );

        proxy_task.abort();
        let _ = proxy_task.await;
        // Aborted rather than awaited: the upstream is still blocked on accept, because
        // nothing was sent to it. That is the result this test asserts, so awaiting the
        // task here would hang on success.
        upstream_task.abort();
        let _ = upstream_task.await;
        let _ = fs::remove_dir_all(failure_dir);
    }

    /// With the capability off, a summary request still reaches the provider.
    ///
    /// The default has to be the old behaviour, because a reply the harness cannot read
    /// leaves it unable to compact at all. This asserts the provider received the request
    /// rather than that the code took some branch, since taking the branch and forwarding
    /// anyway would satisfy the weaker check.
    #[tokio::test]
    async fn a_summary_request_is_forwarded_while_answering_is_disabled() {
        let _capability = AnswerCapability::disabled();

        let (received, upstream_task, port) = recording_upstream().await;
        let mut state = compaction_test_state(port);
        install_passthrough_transform(&mut state);
        let (proxy_task, proxy_port) = spawn_proxy(state).await;

        send_compaction_request(proxy_port).await;

        assert!(
            received.lock().unwrap().is_some(),
            "the provider received nothing; with answering disabled the request must be \
             forwarded exactly as before"
        );

        proxy_task.abort();
        let _ = proxy_task.await;
        let _ = upstream_task.await;
    }

    /// The former environment switch cannot authorize an unpreserved local reply.
    /// Unconfigured forwarding stays intact; configured custody is tested through
    /// the real preservation client and durable store in the HTTP target.
    #[tokio::test]
    async fn unconfigured_summary_environment_cannot_mint_local_authority() {
        let _capability = AnswerCapability::enabled();
        let (received, upstream_task, port) = recording_upstream().await;
        let mut state = compaction_test_state(port);
        install_passthrough_transform(&mut state);
        let answered = Arc::clone(&state.compaction_answered);
        let (proxy_task, proxy_port) = spawn_proxy(state).await;
        let response = send_compaction_request(proxy_port).await;
        assert!(received.lock().unwrap().is_some());
        assert_eq!(answered.load(Ordering::Relaxed), 0);
        assert!(response.contains("data: {}"));
        assert!(!response.contains("mc-d5:"));
        proxy_task.abort();
        upstream_task.abort();
        let _ = proxy_task.await;
    }

    /// With nothing managing the conversation, the request is forwarded even when
    /// answering is enabled.
    ///
    /// Answering tells the harness its earlier turns are preserved and will be supplied
    /// again. That is true only while something is actually managing them; if the
    /// transform is not installed, nothing is, and the harness would discard its own
    /// history on the strength of a promise no one can keep. Forwarding instead costs a
    /// provider round-trip and keeps the conversation intact.
    #[tokio::test]
    async fn a_summary_request_is_forwarded_when_no_transform_is_managing_the_conversation() {
        let _capability = AnswerCapability::enabled();

        let (received, upstream_task, port) = recording_upstream().await;
        // Deliberately no transform installed.
        let state = compaction_test_state(port);
        let answered = Arc::clone(&state.compaction_answered);
        let (proxy_task, proxy_port) = spawn_proxy(state).await;

        send_compaction_request(proxy_port).await;

        assert!(
            received.lock().unwrap().is_some(),
            "the request was withheld from the provider while nothing was managing the \
             conversation, so the harness would truncate history that is genuinely gone"
        );
        assert_eq!(answered.load(Ordering::Relaxed), 0);

        proxy_task.abort();
        upstream_task.abort();
        let _ = proxy_task.await;
    }

    /// A relayed request carrying a shape we would refuse to produce is not recorded as
    /// our own fence.
    ///
    /// The provider-validity gate exists to stop US sending an invalid array, and it runs
    /// only where a rewrite was planned. The harness composes its own requests and is
    /// entitled to shapes this gateway would never emit, so a request we merely relay is
    /// not ours to judge.
    ///
    /// What judging it would cost is worth stating precisely, because the obvious guess is
    /// wrong: the request would still reach the provider. Fencing sets the forwarded bytes
    /// to the raw request, and on a relayed pass those are the bytes already being sent, so
    /// nothing is blocked. The damage is to the record and the reply — the pass is counted
    /// as an integrity failure of OUR making, and the guidance is downgraded. A fence
    /// counter that also counts the client's own shapes cannot answer the question it
    /// exists for, which is whether this gateway is producing bad arrays.
    ///
    /// Pinned because the gate reads like a check that belongs on every outbound body, so
    /// hoisting it out of the rewrite branch looks like a tidy-up and costs nothing
    /// visible at the wire.
    #[tokio::test]
    async fn a_relayed_request_carrying_a_refused_shape_is_not_counted_as_our_fence() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (received, upstream_task, port) = recording_upstream().await;
        let mut state = compaction_test_state(port);
        install_declining_transform(&mut state);
        let stats = state
            .pipeline
            .read()
            .unwrap()
            .as_ref()
            .expect("the transform must be installed for this pass to be judged at all")
            .clone();
        // snapshot() is (rewritten, passthrough, unavailable, raw_only_fence).
        let fence_count = move || stats.stats().snapshot().3;
        let (proxy_task, proxy_port) = spawn_proxy(state).await;

        // Carries a working-directory line so the request is treated as compactable and
        // actually reaches the gate. Without it the pass takes the not-compactable bypass
        // and the assertions below hold for a reason unrelated to what they claim.
        //
        // The tool_use nothing answers is the shape under test: refused by the gate, and
        // legal for a client to send.
        let body = r#"{"model":"claude-sonnet-5","system":[{"type":"text","text":"- Primary working directory: /tmp/relay"}],"messages":[{"role":"user","content":[{"type":"text","text":"go"}]},{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"n","input":{}}]}]}"#;
        assert!(
            validate_anthropic_outbound(body.as_bytes()).is_err(),
            "this body no longer carries a shape the gate refuses, so relaying it proves \
             nothing about the gate's scope"
        );

        let mut client = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
        let request = format!(
            "POST /v1/messages HTTP/1.1\r\nHost: api.anthropic.com\r\n\
             X-Claude-Code-Session-Id: sess-relay\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        client.write_all(request.as_bytes()).await.unwrap();
        client.write_all(body.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        let _ =
            tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut response)).await;

        let forwarded = received
            .lock()
            .unwrap()
            .clone()
            .expect("the provider received nothing; a relayed request must still be sent");
        assert_eq!(
            forwarded,
            body.as_bytes(),
            "the client's own bytes were altered or withheld; the gate judges what this \
             gateway produces, not what the harness composes"
        );
        assert_eq!(
            fence_count(),
            0,
            "relaying the client's own shape was counted as an integrity fence of ours, \
             which is what makes the counter unable to answer whether THIS gateway is \
             producing bad arrays"
        );

        proxy_task.abort();
        let _ = proxy_task.await;
        let _ = upstream_task.await;
    }

    /// A healthy transform that declines to change the request, as on an ordinary
    /// no-fold pass.
    fn install_declining_transform(state: &mut ProxyState) {
        use crate::transform::{Transform, TransformInput, TransformOutcome, TransformResult};
        struct Declines;
        #[async_trait::async_trait]
        impl Transform for Declines {
            async fn apply(&self, _input: &TransformInput) -> TransformResult {
                TransformResult {
                    d5_failure: None,
                    d5_carry: None,
                    d5_returned: None,
                    channel2_directive: None,
                    outcome: TransformOutcome::Passthrough,
                    conversation_key: Some("sess-relay".to_string()),
                    resolved_conversation_key: Some("sess-relay".to_string()),
                    surface_state: crate::transform::TransformSurfaceState::Inactive,
                    row_version: None,
                    send_permit: None,
                    lineage_request: None,
                }
            }
        }
        *state.pipeline.write().unwrap() =
            Some(Arc::new(TransformPipeline::new(Box::new(Declines))));
    }

    /// A transform that changes nothing, so the request reaches the recognition path.
    fn install_passthrough_transform(state: &mut ProxyState) {
        use crate::transform::{Transform, TransformInput, TransformOutcome, TransformResult};
        struct Passthrough;
        #[async_trait::async_trait]
        impl Transform for Passthrough {
            async fn apply(&self, input: &TransformInput) -> TransformResult {
                TransformResult {
                    d5_failure: None,
                    d5_carry: None,
                    d5_returned: None,
                    channel2_directive: None,
                    outcome: TransformOutcome::Rewritten(input.body.clone()),
                    conversation_key: Some("sess-compaction".to_string()),
                    resolved_conversation_key: Some("sess-compaction".to_string()),
                    surface_state: crate::transform::TransformSurfaceState::Inactive,
                    row_version: None,
                    send_permit: None,
                    lineage_request: None,
                }
            }
        }
        let slot = empty_pipeline_slot();
        *slot.write().unwrap() = Some(Arc::new(crate::pipeline::TransformPipeline::new(Box::new(
            Passthrough,
        ))));
        state.pipeline = slot;
    }

    static ANSWER_ENV_LOCK: Mutex<()> = Mutex::new(());

    const ANSWER_COMPACTION_ENV: &str = "AIPROXY_ANSWER_COMPACTION";

    /// Sets a process-wide setting for one test, restoring whatever was there before.
    ///
    /// Every such setting is shared by the whole process while tests run in parallel, so a
    /// test that writes one without holding a lock can change the premise of a test running
    /// beside it. The failure surfaces in the OTHER test, describing a mechanism that did
    /// not break, and it appears only in the combinations that happen to overlap.
    ///
    /// One lock covers all of them rather than one lock each. These settings are rare and
    /// the tests using them are few, so the contention costs nothing measurable, and a
    /// single guard is one decision to make correctly instead of one per setting.
    struct EnvSetting {
        name: &'static str,
        previous: Option<String>,
        _lock: std::sync::MutexGuard<'static, ()>,
    }

    impl EnvSetting {
        fn set(name: &'static str, value: &str) -> Self {
            Self::apply(name, Some(value))
        }

        /// Holds a setting UNSET for the duration, which is not the same as leaving it
        /// alone: a test asserting default behaviour needs the default to actually be in
        /// force, whatever the surrounding run happened to leave behind.
        fn cleared(name: &'static str) -> Self {
            Self::apply(name, None)
        }

        fn apply(name: &'static str, value: Option<&str>) -> Self {
            let lock = ANSWER_ENV_LOCK
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let previous = std::env::var(name).ok();
            match value {
                Some(value) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
            Self {
                name,
                previous,
                _lock: lock,
            }
        }
    }

    impl Drop for EnvSetting {
        fn drop(&mut self) {
            // Restoring the prior value rather than clearing, so a test cannot silently
            // erase a setting the surrounding run depends on.
            match self.previous.take() {
                Some(value) => std::env::set_var(self.name, value),
                None => std::env::remove_var(self.name),
            }
        }
    }

    /// Sets the answer-locally capability for one test and restores it on drop.
    ///
    /// The capability is read from the environment, which is process-wide, so tests that
    /// touch it must serialise. Restoring on drop rather than at the end of the test is
    /// what keeps a FAILING test from leaking the setting into the next one and making a
    /// single defect look like three.
    struct AnswerCapability {
        _setting: EnvSetting,
    }

    impl AnswerCapability {
        fn enabled() -> Self {
            Self {
                _setting: EnvSetting::set(ANSWER_COMPACTION_ENV, "1"),
            }
        }

        fn disabled() -> Self {
            Self {
                _setting: EnvSetting::cleared(ANSWER_COMPACTION_ENV),
            }
        }
    }

    /// The guard puts back what it found, rather than clearing.
    ///
    /// Restoring is the whole reason it exists, and nothing else in the suite would notice
    /// if it stopped: a test that clears on the way out still passes, and so does every
    /// test around it, until one of them is run in an environment where the setting was
    /// deliberately set and silently loses it.
    ///
    /// Both directions are checked, because they fail differently. A value that was there
    /// must come back, and a value that was NOT there must not be invented.
    #[test]
    fn a_held_setting_is_put_back_as_it_was() {
        const NAME: &str = "AIPROXY_TEST_ENV_GUARD";

        std::env::set_var(NAME, "original");
        {
            let _held = EnvSetting::set(NAME, "borrowed");
            assert_eq!(
                std::env::var(NAME).as_deref(),
                Ok("borrowed"),
                "the guard did not take effect, so restoring it proves nothing"
            );
        }
        assert_eq!(
            std::env::var(NAME).as_deref(),
            Ok("original"),
            "a setting that was already present was not put back"
        );

        std::env::remove_var(NAME);
        {
            let _held = EnvSetting::set(NAME, "borrowed");
        }
        assert!(
            std::env::var(NAME).is_err(),
            "a setting that was absent before was left behind afterwards"
        );

        std::env::set_var(NAME, "original");
        {
            let _held = EnvSetting::cleared(NAME);
            assert!(
                std::env::var(NAME).is_err(),
                "clearing did not take effect, so the default was never actually in force"
            );
        }
        assert_eq!(
            std::env::var(NAME).as_deref(),
            Ok("original"),
            "a setting held cleared was not put back afterwards"
        );
        std::env::remove_var(NAME);
    }

    /// An upstream that records whether it was called at all.
    async fn recording_upstream() -> (
        Arc<Mutex<Option<Vec<u8>>>>,
        tokio::task::JoinHandle<()>,
        u16,
    ) {
        use hyper::body::Incoming;
        let record: Arc<Mutex<Option<Vec<u8>>>> = Arc::new(Mutex::new(None));
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let for_server = Arc::clone(&record);
        let task = tokio::spawn(async move {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let io = TokioIo::new(stream);
            let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                let record = Arc::clone(&for_server);
                async move {
                    let body = req.into_body().collect().await.unwrap().to_bytes();
                    *record.lock().unwrap() = Some(body.to_vec());
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(200)
                            .body(Full::new(Bytes::from_static(b"data: {}\n\n")))
                            .unwrap(),
                    )
                }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, service)
                .await;
        });
        (record, task, port)
    }

    fn compaction_test_state(upstream_port: u16) -> ProxyState {
        let upstream = Upstream::http_loopback(upstream_port);
        ProxyState {
            transform_required: false,
            channel2_ledger: Default::default(),
            upstream: upstream.clone(),
            client: build_upstream_client(&upstream),
            capture: CaptureSink::disabled(),
            failure: Arc::new(Mutex::new(FailureSink::open(
                temp_capture_dir("compaction-answer").join("f.json"),
            ))),
            pipeline: empty_pipeline_slot(),
            usage_store: Some(UsageStore::new()),
            usage_facts: crate::usage_facts::empty_usage_fact_slot(),
            usage_fact_stats: Arc::new(UsageFactStats::default()),
            instance_map: None,
            context_limit_tokens: DEFAULT_CONTEXT_LIMIT_TOKENS,
            subagent_parse_miss: Arc::new(AtomicU64::new(0)),
            compaction_seen: Arc::new(AtomicU64::new(0)),
            compaction_observations: Default::default(),
            compaction_answered: Arc::new(AtomicU64::new(0)),
            transcript_reads_before_compaction: Arc::new(AtomicU64::new(0)),
            transcript_reads_after_compaction: Arc::new(AtomicU64::new(0)),
            decision_log: DecisionLog::disabled(),
            context_1m_seen: Arc::new(AtomicU64::new(0)),
            connection_semaphore: default_connection_semaphore(),
            guidance: empty_guidance_slot(),
            reduce_sink: empty_reduce_sink_slot(),
            reduce_stats: Arc::new(ReduceStats::default()),
            ingress_allocator: Arc::new(IngressAllocator::with_boot_id("test-boot")),
        }
    }

    async fn spawn_proxy(state: ProxyState) -> (tokio::task::JoinHandle<()>, u16) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            let _ = run_listener(listener, state).await;
        });
        (task, port)
    }

    /// Sends a request carrying the summary instruction, in the shape the harness sends it:
    /// appended as a further part on the message the conversation already ended with.
    async fn send_compaction_request(proxy_port: u16) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let body = format!(
            r#"{{"model":"claude-sonnet-5","messages":[{{"role":"user","content":[{{"type":"text","text":"earlier"}},{{"type":"text","text":"{}"}}]}}]}}"#,
            "CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. Summarise the conversation. REMINDER: Do NOT call any tools."
        );
        let mut client = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
        let request = format!(
            "POST /v1/messages HTTP/1.1\r\n\
             Host: api.anthropic.com\r\n\
             X-Claude-Code-Session-Id: sess-compaction\r\n\
             Content-Type: application/json\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\
             \r\n",
            body.len()
        );
        client.write_all(request.as_bytes()).await.unwrap();
        client.write_all(body.as_bytes()).await.unwrap();
        // Bounded: a reply that never ends the connection would otherwise hang here, and
        // a hang is the symptom the harness would see rather than a test artefact.
        let mut response = Vec::new();
        let read =
            tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut response)).await;
        assert!(
            read.is_ok(),
            "the reply never ended: read {} bytes and the connection stayed open, which \
             is what the harness would experience as a hang",
            response.len()
        );
        String::from_utf8_lossy(&response).into_owned()
    }

    /// A read of the harness's own transcript is counted where the request arrives.
    ///
    /// The counting is wired into the request path rather than performed by whatever
    /// happens to look at a body later, so this drives a real request through the
    /// listener and reads the counter the status surface publishes. A unit test of the
    /// counting function alone would still pass if nothing ever called it.
    #[tokio::test]
    async fn a_read_of_the_conversation_transcript_is_counted_on_the_request_path() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let upstream_port = listener.local_addr().unwrap().port();
        let upstream_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let io = TokioIo::new(stream);
            let service =
                hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| async move {
                    let _ = req.into_body().collect().await;
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(200)
                            .body(Full::new(Bytes::from_static(br#"{"ok":true}"#)))
                            .unwrap(),
                    )
                });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, service)
                .await;
        });

        let before = Arc::new(AtomicU64::new(0));
        let after = Arc::new(AtomicU64::new(0));
        let failure_dir = temp_capture_dir("transcript-read-count");
        let upstream = Upstream::http_loopback(upstream_port);
        let state = ProxyState {
            transform_required: false,
            channel2_ledger: Default::default(),
            upstream: upstream.clone(),
            client: build_upstream_client(&upstream),
            capture: CaptureSink::disabled(),
            failure: Arc::new(Mutex::new(FailureSink::open(failure_dir.join("f.json")))),
            pipeline: empty_pipeline_slot(),
            usage_store: Some(UsageStore::new()),
            usage_facts: crate::usage_facts::empty_usage_fact_slot(),
            usage_fact_stats: Arc::new(UsageFactStats::default()),
            instance_map: None,
            context_limit_tokens: DEFAULT_CONTEXT_LIMIT_TOKENS,
            subagent_parse_miss: Arc::new(AtomicU64::new(0)),
            compaction_seen: Arc::new(AtomicU64::new(0)),
            compaction_observations: Default::default(),
            compaction_answered: Arc::new(AtomicU64::new(0)),
            transcript_reads_before_compaction: Arc::clone(&before),
            transcript_reads_after_compaction: Arc::clone(&after),
            decision_log: DecisionLog::disabled(),
            context_1m_seen: Arc::new(AtomicU64::new(0)),
            connection_semaphore: default_connection_semaphore(),
            guidance: empty_guidance_slot(),
            reduce_sink: empty_reduce_sink_slot(),
            reduce_stats: Arc::new(ReduceStats::default()),
            ingress_allocator: Arc::new(IngressAllocator::with_boot_id("test-boot")),
        };

        let proxy_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let proxy_task = tokio::spawn(async move {
            let _ = run_listener(proxy_listener, state).await;
        });

        // A compacted conversation whose newest exchange reads the transcript the harness
        // named, plus an ordinary file read that must not be counted.
        let raw_body = br#"{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"This session is being continued from a previous conversation.\n\nSummary:\nshort."}]},{"role":"assistant","content":[{"type":"tool_use","name":"Read","input":{"file_path":"/Users/x/.claude/projects/-p/abc.jsonl"}},{"type":"tool_use","name":"Read","input":{"file_path":"/Users/x/project/notes.txt"}}]}]}"#;
        let mut client = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
        let request = format!(
            "POST /v1/messages HTTP/1.1\r\n\
             Host: api.anthropic.com\r\n\
             X-Claude-Code-Session-Id: sess-transcript\r\n\
             Content-Type: application/json\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\
             \r\n",
            raw_body.len()
        );
        client.write_all(request.as_bytes()).await.unwrap();
        client.write_all(raw_body).await.unwrap();
        let mut response = Vec::new();
        client.read_to_end(&mut response).await.unwrap();

        assert_eq!(
            after.load(Ordering::Relaxed),
            1,
            "the transcript read was not counted, so the rate the guidance against it is \
             judged by would read zero however often models did it"
        );
        assert_eq!(
            before.load(Ordering::Relaxed),
            0,
            "a read in a compacted conversation was counted on the wrong side of the split"
        );

        proxy_task.abort();
        let _ = proxy_task.await;
        let _ = upstream_task.await;
        let _ = fs::remove_dir_all(failure_dir);
    }

    /// Configured context management cannot delegate destructive compaction to the
    /// provider when preservation is unavailable. Both refusal paths must precede
    /// provider dispatch, not merely report an error after forwarding the input.
    #[tokio::test]
    async fn a_configured_gateway_with_nothing_installed_refuses_turns_and_summaries() {
        use hyper::body::Incoming;
        use std::sync::Mutex as StdMutex;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let _capability = AnswerCapability::disabled();

        let seen: Arc<StdMutex<Vec<Vec<u8>>>> = Arc::new(StdMutex::new(Vec::new()));
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let upstream_port = listener.local_addr().unwrap().port();
        let seen_for_server = Arc::clone(&seen);
        let upstream_task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let seen = Arc::clone(&seen_for_server);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                        let seen = Arc::clone(&seen);
                        async move {
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            seen.lock().unwrap().push(body.to_vec());
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(200)
                                    .body(Full::new(Bytes::from_static(br#"{"ok":true}"#)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, service)
                        .await;
                });
            }
        });

        // Configured to manage context, and nothing installed to do it: the state a
        // failed attach leaves behind.
        let mut state = compaction_test_state(upstream_port);
        state.transform_required = true;
        *state.pipeline.write().unwrap() = None;

        let proxy_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let proxy_task = tokio::spawn(async move {
            let _ = run_listener(proxy_listener, state).await;
        });

        async fn send(port: u16, body: &[u8]) -> String {
            let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let head = format!(
                "POST /v1/messages HTTP/1.1\r\n\
                 Host: api.anthropic.com\r\n\
                 X-Claude-Code-Session-Id: sess-nopipe\r\n\
                 Content-Type: application/json\r\n\
                 Content-Length: {}\r\n\
                 Connection: close\r\n\
                 \r\n",
                body.len()
            );
            client.write_all(head.as_bytes()).await.unwrap();
            client.write_all(body).await.unwrap();
            let mut response = Vec::new();
            client.read_to_end(&mut response).await.unwrap();
            String::from_utf8_lossy(&response).to_string()
        }

        let turn = br#"{"model":"m","system":[{"type":"text","text":"Primary working directory: /w/p"}],"messages":[{"role":"user","content":[{"type":"text","text":"hello"}]}]}"#;
        let turn_response = send(proxy_port, turn).await;

        assert!(
            turn_response.starts_with("HTTP/1.1 503"),
            "a turn must be refused: {}",
            turn_response.lines().next().unwrap_or("")
        );
        assert!(
            seen.lock().unwrap().is_empty(),
            "THE REFUSED TURN REACHED THE PROVIDER ANYWAY -- reporting a refusal while \
             forwarding is the defect this test exists for"
        );

        // Summary recognition still runs without an installed pipeline.
        let summary = br#"{"model":"m","system":[{"type":"text","text":"Primary working directory: /w/p"}],"messages":[{"role":"user","content":[{"type":"text","text":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools.\n\nsummarise please\n\nREMINDER: Do NOT call any tools."}]}]}"#;
        let summary_response = send(proxy_port, summary).await;

        assert!(
            summary_response.starts_with("HTTP/1.1 503"),
            "configured compaction requires preservation before success: {}",
            summary_response.lines().next().unwrap_or("")
        );
        assert_eq!(
            seen.lock().unwrap().len(),
            0,
            "neither unavailable request may reach the provider"
        );

        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn native_tool_pairing_reaches_the_real_proxy_transform_call() {
        use async_trait::async_trait;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        struct Observe(Arc<std::sync::Mutex<Vec<bool>>>);
        #[async_trait]
        impl crate::Transform for Observe {
            async fn apply(&self, input: &crate::TransformInput) -> crate::TransformResult {
                self.0.lock().unwrap().push(input.mid_turn);
                let mut result = crate::IdentityTransform.apply(input).await;
                result.outcome =
                    crate::TransformOutcome::Unavailable("test stops before upstream".into());
                result
            }
        }
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let state = compaction_test_state(1);
        *state.pipeline.write().unwrap() = Some(Arc::new(crate::TransformPipeline::new(Box::new(
            Observe(Arc::clone(&seen)),
        ))));
        let (task, port) = spawn_proxy(state).await;
        for continuation in [true, false] {
            let mut messages = serde_json::json!([
                {"role":"user","content":"work"},
                {"role":"assistant","content":[{"type":"tool_use","id":"a","name":"read","input":{}}]},
                {"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"done"}]}
            ]);
            if !continuation {
                messages
                    .as_array_mut()
                    .unwrap()
                    .push(serde_json::json!({"role":"user","content":"new task"}));
            }
            let body = serde_json::to_vec(&serde_json::json!({"model":"m","system":[{"type":"text","text":"Primary working directory: /w/p"}],"messages":messages})).unwrap();
            let mut socket = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            socket.write_all(format!("POST /v1/messages HTTP/1.1\r\nHost: localhost\r\nX-Claude-Code-Session-Id: phase-test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).as_bytes()).await.unwrap();
            socket.write_all(&body).await.unwrap();
            let mut response = Vec::new();
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                socket.read_to_end(&mut response),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(response.starts_with(b"HTTP/1.1 503"));
        }
        task.abort();
        let _ = task.await;
        assert_eq!(*seen.lock().unwrap(), vec![true, false]);
    }

    #[tokio::test]
    async fn native_message_system_scope_reaches_transform_and_upstream() {
        use async_trait::async_trait;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        struct ObserveRoot(Arc<std::sync::Mutex<Vec<Option<String>>>>);
        #[async_trait]
        impl crate::Transform for ObserveRoot {
            async fn apply(&self, input: &crate::TransformInput) -> crate::TransformResult {
                self.0.lock().unwrap().push(input.project_root.clone());
                crate::IdentityTransform.apply(input).await
            }
        }

        let (received, upstream_task, upstream_port) = recording_upstream().await;
        let roots = Arc::new(std::sync::Mutex::new(Vec::new()));
        let state = compaction_test_state(upstream_port);
        *state.pipeline.write().unwrap() = Some(Arc::new(crate::TransformPipeline::new(Box::new(
            ObserveRoot(Arc::clone(&roots)),
        ))));
        let (proxy_task, proxy_port) = spawn_proxy(state).await;
        let body = include_bytes!("../tests/fixtures/native_in_array_scope.json");
        let mut socket = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
        socket
            .write_all(
                format!(
                    "POST /v1/messages HTTP/1.1\r\nHost: localhost\r\n\
                     X-Claude-Code-Session-Id: native-scope\r\n\
                     X-Ck-Instance: fixture-instance\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        socket.write_all(body).await.unwrap();
        let mut response = Vec::new();
        socket.read_to_end(&mut response).await.unwrap();

        assert!(response.starts_with(b"HTTP/1.1 200"));
        assert_eq!(
            roots.lock().unwrap().as_slice(),
            [Some("/workspace/native-project".to_string())],
            "the in-array native system scope must reach the transform input"
        );
        assert_eq!(
            received.lock().unwrap().as_deref(),
            Some(body.as_slice()),
            "a passthrough transform must preserve the fixture bytes"
        );

        proxy_task.abort();
        let _ = proxy_task.await;
        let _ = upstream_task.await;
    }

    #[tokio::test]
    async fn managed_scope_miss_sends_zero_upstream_bytes_while_side_requests_bypass() {
        use async_trait::async_trait;
        use hyper::body::Incoming;
        use std::sync::atomic::AtomicUsize;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let _capability = AnswerCapability::disabled();

        struct ObserveCalls(Arc<AtomicUsize>);
        #[async_trait]
        impl crate::Transform for ObserveCalls {
            async fn apply(&self, input: &crate::TransformInput) -> crate::TransformResult {
                self.0.fetch_add(1, Ordering::SeqCst);
                crate::IdentityTransform.apply(input).await
            }
        }

        let seen: Arc<std::sync::Mutex<Vec<Vec<u8>>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let upstream_port = listener.local_addr().unwrap().port();
        let seen_for_server = Arc::clone(&seen);
        let upstream_task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let seen = Arc::clone(&seen_for_server);
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                        let seen = Arc::clone(&seen);
                        async move {
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            seen.lock().unwrap().push(body.to_vec());
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(200)
                                    .body(Full::new(Bytes::from_static(br#"{"ok":true}"#)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });

        let calls = Arc::new(AtomicUsize::new(0));
        let state = compaction_test_state(upstream_port);
        *state.pipeline.write().unwrap() = Some(Arc::new(crate::TransformPipeline::new(Box::new(
            ObserveCalls(Arc::clone(&calls)),
        ))));
        let (proxy_task, proxy_port) = spawn_proxy(state).await;

        async fn send(proxy_port: u16, body: &[u8]) -> Vec<u8> {
            let mut socket = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
            socket
                .write_all(
                    format!(
                        "POST /v1/messages HTTP/1.1\r\nHost: localhost\r\n\
                         X-Claude-Code-Session-Id: managed-scope\r\n\
                         X-Ck-Instance: fixture-instance\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            socket.write_all(body).await.unwrap();
            let mut response = Vec::new();
            socket.read_to_end(&mut response).await.unwrap();
            response
        }

        let missing = include_bytes!("../tests/fixtures/missing_scope_with_spoofs.json");
        let refused = send(proxy_port, missing).await;
        assert!(
            refused.starts_with(b"HTTP/1.1 503"),
            "a recognized managed turn without scope must be refused"
        );
        assert!(
            seen.lock().unwrap().is_empty(),
            "the refused managed turn sent bytes upstream"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "scope refusal belongs before the transform call"
        );

        let single = br#"{"model":"m","system":"title request","messages":[{"role":"user","content":"title"}]}"#;
        let single_response = send(proxy_port, single).await;
        assert!(single_response.starts_with(b"HTTP/1.1 200"));

        let summary = br#"{"model":"m","system":"summary request","messages":[{"role":"user","content":"earlier"},{"role":"user","content":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools.\n\nsummarise\n\nREMINDER: Do NOT call any tools."}]}"#;
        let summary_response = send(proxy_port, summary).await;
        assert!(summary_response.starts_with(b"HTTP/1.1 200"));
        assert_eq!(
            *seen.lock().unwrap(),
            vec![single.to_vec(), summary.to_vec()],
            "single-message side requests and summaries must remain byte-honest bypasses"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        proxy_task.abort();
        upstream_task.abort();
        let _ = proxy_task.await;
        let _ = upstream_task.await;
    }

    #[tokio::test]
    async fn a_request_to_summarise_the_conversation_bypasses_the_transform() {
        use crate::{
            pipeline::TransformPipeline,
            transform::{Transform, TransformInput, TransformOutcome, TransformResult},
        };
        use async_trait::async_trait;
        use hyper::body::Incoming;
        use std::sync::{atomic::AtomicUsize, Mutex as StdMutex};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let _capability = AnswerCapability::disabled();

        type RecordedExchange = Arc<StdMutex<Option<Vec<u8>>>>;

        let upstream_record: RecordedExchange = Arc::new(StdMutex::new(None));
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let upstream_port = listener.local_addr().unwrap().port();
        let record_for_server = Arc::clone(&upstream_record);
        let upstream_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let io = TokioIo::new(stream);
            let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                let record = Arc::clone(&record_for_server);
                async move {
                    let body = req.into_body().collect().await.unwrap().to_bytes();
                    *record.lock().unwrap() = Some(body.to_vec());
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(200)
                            .body(Full::new(Bytes::from_static(br#"{"ok":true}"#)))
                            .unwrap(),
                    )
                }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, service)
                .await;
        });

        struct CountingTransform(Arc<AtomicUsize>);
        #[async_trait]
        impl Transform for CountingTransform {
            async fn apply(&self, input: &TransformInput) -> TransformResult {
                self.0.fetch_add(1, Ordering::Relaxed);
                TransformResult {
                    d5_failure: None,
                    d5_carry: None,
                    d5_returned: None,
                    channel2_directive: None,
                    outcome: TransformOutcome::Rewritten(input.body.clone()),
                    conversation_key: Some("sess-compact".to_string()),
                    resolved_conversation_key: Some("sess-compact".to_string()),
                    surface_state: crate::transform::TransformSurfaceState::Inactive,
                    row_version: None,
                    send_permit: None,
                    lineage_request: None,
                }
            }
        }

        let transform_calls = Arc::new(AtomicUsize::new(0));
        let pipeline_slot = empty_pipeline_slot();
        *pipeline_slot.write().unwrap() = Some(Arc::new(TransformPipeline::new(Box::new(
            CountingTransform(Arc::clone(&transform_calls)),
        ))));

        let compaction_seen = Arc::new(AtomicU64::new(0));
        let state_observations = crate::compaction_observation::CompactionObservations::new();
        let failure_dir = temp_capture_dir("compaction-bypass");
        let upstream = Upstream::http_loopback(upstream_port);
        let state = ProxyState {
            transform_required: false,
            channel2_ledger: Default::default(),
            upstream: upstream.clone(),
            client: build_upstream_client(&upstream),
            capture: CaptureSink::disabled(),
            failure: Arc::new(Mutex::new(FailureSink::open(failure_dir.join("f.json")))),
            pipeline: pipeline_slot,
            usage_store: Some(UsageStore::new()),
            usage_facts: crate::usage_facts::empty_usage_fact_slot(),
            usage_fact_stats: Arc::new(UsageFactStats::default()),
            instance_map: None,
            context_limit_tokens: DEFAULT_CONTEXT_LIMIT_TOKENS,
            subagent_parse_miss: Arc::new(AtomicU64::new(0)),
            compaction_seen: Arc::clone(&compaction_seen),
            compaction_answered: Arc::new(AtomicU64::new(0)),
            compaction_observations: state_observations.clone(),
            transcript_reads_before_compaction: Arc::new(AtomicU64::new(0)),
            transcript_reads_after_compaction: Arc::new(AtomicU64::new(0)),
            decision_log: DecisionLog::disabled(),
            context_1m_seen: Arc::new(AtomicU64::new(0)),
            connection_semaphore: default_connection_semaphore(),
            guidance: empty_guidance_slot(),
            reduce_sink: empty_reduce_sink_slot(),
            reduce_stats: Arc::new(ReduceStats::default()),
            ingress_allocator: Arc::new(IngressAllocator::with_boot_id("test-boot")),
        };

        let proxy_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let proxy_task = tokio::spawn(async move {
            let _ = run_listener(proxy_listener, state).await;
        });

        // The instruction appended to a message that already held a tool result, which is
        // where it arrives: as a later part, never the first.
        let raw_body = br#"{"model":"m","system":[{"type":"text","text":"Primary working directory: /w/p"}],"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"out"},{"type":"text","text":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools.\n\nsummarise please\n\nREMINDER: Do NOT call any tools."}]}]}"#;
        let mut client = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
        let request = format!(
            "POST /v1/messages HTTP/1.1\r\n\
             Host: api.anthropic.com\r\n\
             X-Claude-Code-Session-Id: sess-compact\r\n\
             Content-Type: application/json\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\
             \r\n",
            raw_body.len()
        );
        client.write_all(request.as_bytes()).await.unwrap();
        client.write_all(raw_body).await.unwrap();
        let mut response = Vec::new();
        client.read_to_end(&mut response).await.unwrap();

        assert_eq!(
            transform_calls.load(Ordering::Relaxed),
            0,
            "the transform ran on a summary request; every durable effect it has \
             (reissuing the last message's identity, folding our projection into the \
             conversation the summary is built from) happens before anything else can \
             intervene"
        );
        assert_eq!(
            compaction_seen.load(Ordering::Relaxed),
            1,
            "the request was skipped but not counted, leaving the skip unobservable"
        );
        assert!(
            state_observations.would_claim("sess-compact", None, u64::MAX),
            "the summary request left no note, so the turn that follows it cannot tell a \
             compaction from a rewind and will decline to carry the history forward"
        );
        let forwarded = upstream_record
            .lock()
            .unwrap()
            .clone()
            .expect("the provider must still receive the request");
        assert_eq!(
            forwarded, raw_body,
            "a bypassed request must reach the provider exactly as it arrived"
        );

        proxy_task.abort();
        let _ = proxy_task.await;
        let _ = upstream_task.await;
        let _ = fs::remove_dir_all(failure_dir);
    }

    /// A rewrite the provider rejects is refused, not re-sent as the harness's own array.
    ///
    /// Re-sending looks like free recovery and is the opposite: the array it falls back to
    /// is the one the transform existed to shrink, and it is a different conversation --
    /// no overlay tags, no history block, content the agent dropped restored, and a
    /// different guidance variant in the system prompt.
    #[tokio::test]
    async fn rewritten_upstream_400_refuses_rather_than_resending_the_harness_array() {
        assert_rewritten_rejection(400).await;
    }

    #[tokio::test]
    async fn rewritten_upstream_422_refuses_rather_than_resending_the_harness_array() {
        assert_rewritten_rejection(422).await;
    }

    async fn assert_rewritten_rejection(rejected_status: u16) {
        use crate::{
            pipeline::TransformPipeline,
            transform::{Transform, TransformInput, TransformOutcome, TransformResult},
        };
        use async_trait::async_trait;
        use hyper::body::Incoming;
        use std::sync::{atomic::AtomicUsize, Mutex as StdMutex};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        #[derive(Clone)]
        struct UpstreamCalls(Arc<AtomicUsize>, Arc<StdMutex<Vec<Vec<u8>>>>);

        let calls = UpstreamCalls(
            Arc::new(AtomicUsize::new(0)),
            Arc::new(StdMutex::new(Vec::new())),
        );
        let row_versions = crate::RowVersionTracker::default();
        let gate_was_held = Arc::new(StdMutex::new(Vec::new()));
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let upstream_port = listener.local_addr().unwrap().port();
        let calls_server = calls.clone();
        let rows_server = row_versions.clone();
        let gate_checks_server = Arc::clone(&gate_was_held);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let calls = calls_server.clone();
                let rows = rows_server.clone();
                let gate_checks = Arc::clone(&gate_checks_server);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                        let calls = calls.clone();
                        let rows = rows.clone();
                        let gate_checks = Arc::clone(&gate_checks);
                        async move {
                            let n = calls.0.fetch_add(1, Ordering::Relaxed);
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            calls.1.lock().unwrap().push(body.to_vec());
                            gate_checks
                                .lock()
                                .unwrap()
                                .push(rows.send_gate("sess-retry").try_lock_owned().is_err());
                            let (status, content_type, response_body) = if n == 0 {
                                (
                                    rejected_status,
                                    "text/plain",
                                    Bytes::from_static(b"rejected"),
                                )
                            } else {
                                (
                                    200,
                                    "text/event-stream",
                                    Bytes::from_static(
                                        br#"data: {"type":"message_start","message":{"usage":{"input_tokens":11,"cache_read_input_tokens":22000,"cache_creation_input_tokens":9}}}

data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_retry_reduce","name":"mcp__subc__magic-context_ctx_reduce"}}

data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"drop\":\"3-5\"}"}}

data: {"type":"content_block_stop","index":0}

data: {"type":"message_stop"}

"#,
                                    ),
                                )
                            };
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(status)
                                    .header("content-type", content_type)
                                    .body(Full::new(response_body))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, service)
                        .await;
                });
            }
        });

        struct FixedGuidance;
        #[async_trait]
        impl GuidanceProvider for FixedGuidance {
            async fn resolve_guidance(
                &self,
                _session_id: &str,
                _project_root: Option<&str>,
                _variant: crate::GuidanceVariant,
            ) -> GuidanceMaterial {
                GuidanceMaterial {
                    hash16: "0123456789abcdef".to_string(),
                    block: Some(br#"{"type":"text","text":"no reduce"}"#.to_vec()),
                }
            }
        }

        let response_observations = crate::ResponseObservationStore::new();

        struct RewriteOnce(crate::RowVersionTracker, crate::ResponseObservationStore);
        #[async_trait]
        impl Transform for RewriteOnce {
            async fn apply(&self, input: &TransformInput) -> TransformResult {
                let (_, send_permit) = self.0.admit("sess-retry", 1).await;
                let lineage_request = input.request_stamp.as_ref().and_then(|stamp| {
                    self.1.begin_request(
                        "sess-retry",
                        stamp.request_sequence,
                        i64::try_from(now_ms()).unwrap_or(i64::MAX),
                    )
                });
                let rewritten = String::from_utf8(input.body.clone())
                    .unwrap()
                    .replace(r#""content":"hi""#, r#""content":"rewritten""#)
                    .into_bytes();
                TransformResult {
                    d5_failure: None,
                    d5_carry: None,
                    d5_returned: None,
                    channel2_directive: None,
                    outcome: TransformOutcome::Rewritten(rewritten),
                    conversation_key: Some("sess-retry".to_string()),
                    resolved_conversation_key: Some("sess-retry".to_string()),
                    surface_state: crate::transform::TransformSurfaceState::Active,
                    row_version: Some(1),
                    send_permit: Some(send_permit),
                    lineage_request,
                }
            }
        }

        let pipeline = Arc::new(TransformPipeline::new(Box::new(RewriteOnce(
            row_versions.clone(),
            response_observations.clone(),
        ))));
        let slot = empty_pipeline_slot();
        *slot.write().unwrap() = Some(pipeline.clone());

        let capture_dir = temp_capture_dir(&format!("retry-proxy-{rejected_status}"));
        let raw_body = br#"{"model":"m","system":[{"type":"text","text":"Primary working directory: /w/p"}],"tools":[{"name":"mcp__subc__magic-context_ctx_reduce","description":"reduce","input_schema":{"type":"object","properties":{"drop":{"type":"string"}},"required":["drop"],"additionalProperties":false}}],"messages":[{"role":"user","content":"hi"}]}"#;
        let no_reduce_block = br#"{"type":"text","text":"no reduce"}"#;
        let expected_raw_retry = append_guidance_to_body(raw_body, Some(no_reduce_block));
        let usage_store = UsageStore::new();
        let reduce_sink = Arc::new(RecordingReduceSink::default());
        let reduce_sink_slot = empty_reduce_sink_slot();
        *reduce_sink_slot.write().unwrap() = Some(reduce_sink.clone());
        let reduce_stats = Arc::new(ReduceStats::default());
        let guidance = empty_guidance_slot();
        *guidance.write().unwrap() = Some(Arc::new(FixedGuidance));
        let state = ProxyState {
            transform_required: false,
            channel2_ledger: Default::default(),
            upstream: Upstream::http_loopback(upstream_port),
            client: build_upstream_client(&Upstream::http_loopback(upstream_port)),
            capture: CaptureSink::to_dir(&capture_dir),
            failure: Arc::new(Mutex::new(FailureSink::open(capture_dir.join("f.json")))),
            pipeline: slot,
            usage_store: Some(usage_store.clone()),
            usage_facts: crate::usage_facts::empty_usage_fact_slot(),
            usage_fact_stats: Arc::new(UsageFactStats::default()),
            instance_map: None,
            context_limit_tokens: DEFAULT_CONTEXT_LIMIT_TOKENS,
            subagent_parse_miss: Arc::new(AtomicU64::new(0)),
            compaction_seen: Arc::new(AtomicU64::new(0)),
            compaction_observations: Default::default(),
            compaction_answered: Arc::new(AtomicU64::new(0)),
            transcript_reads_before_compaction: Arc::new(AtomicU64::new(0)),
            transcript_reads_after_compaction: Arc::new(AtomicU64::new(0)),
            decision_log: DecisionLog::disabled(),
            context_1m_seen: Arc::new(AtomicU64::new(0)),
            connection_semaphore: default_connection_semaphore(),
            guidance,
            reduce_sink: reduce_sink_slot,
            reduce_stats: Arc::clone(&reduce_stats),
            ingress_allocator: Arc::new(IngressAllocator::with_boot_id("test-boot")),
        };

        let proxy_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let _ = run_listener(proxy_listener, state).await;
        });

        let mut client = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
        let request = format!(
            "POST /v1/messages?beta=true HTTP/1.1\r\n\
             Host: api.anthropic.com\r\n\
             X-Claude-Code-Session-Id: sess-retry\r\n\
             Content-Type: application/json\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\
             \r\n",
            raw_body.len()
        );
        client.write_all(request.as_bytes()).await.unwrap();
        client.write_all(raw_body).await.unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 512];
        while let Ok(n) = client.read(&mut tmp).await {
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let head = String::from_utf8_lossy(&buf);
        assert!(
            head.starts_with("HTTP/1.1 503"),
            "a turn whose array the provider rejected must be refused, not served: {head}"
        );
        assert!(head.contains("The provider received this turn"));
        assert!(head.contains(&format!("HTTP {rejected_status}")));
        assert!(head.contains("The original request was not resent"));
        assert!(!head.contains("this turn was not sent"));
        assert!(!head.contains("conversation is intact"));
        let bodies = calls.1.lock().unwrap().clone();
        assert_eq!(
            bodies.len(),
            1,
            "the harness's own array was re-sent after the rewrite was rejected"
        );
        assert!(
            String::from_utf8_lossy(&bodies[0]).contains(r#""content":"rewritten""#),
            "a query string must not prevent /v1/messages transformation"
        );
        assert!(
            !bodies.contains(&expected_raw_retry),
            "the exact bytes the transform existed to replace reached the provider"
        );
        assert_eq!(
            *gate_was_held.lock().unwrap(),
            vec![true],
            "the exact-lineage gate must cover the rejected rewrite"
        );
        // The property that makes refusing safe at any conversation size: the harness
        // records its context size from the usage in a successful response, so a refused
        // turn teaches it nothing. Serving the oversized array instead is what leaves a
        // conversation believing a size it cannot come back from.
        assert!(
            usage_store.latest("sess-retry").is_none(),
            "a refused turn recorded usage, so refusing can still advance what the \
             harness believes about this conversation"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            reduce_sink.0.lock().unwrap().is_empty(),
            "a refused turn must not enqueue ctx_reduce"
        );
        assert_eq!(reduce_stats.snapshot().intercepted, 0);
        // Both counters move, and they answer different questions: one says the provider
        // refused our array, the other says a user was told. A gap between them would mean
        // a rejected rewrite reached someone by a path that does not refuse.
        assert_eq!(
            pipeline.stats().raw_retries(),
            1,
            "a rejected rewrite must still be counted as one"
        );
        assert_eq!(
            pipeline.stats().last_raw_retry_status(),
            Some(rejected_status)
        );
        assert_eq!(
            pipeline.stats().refusals(),
            1,
            "the refusal is invisible on the status surface"
        );
        // The lineage gate is free again once the turn is refused.
        //
        // Load-bearing because of what refusing causes: the harness answers a refusal by
        // retrying, about twelve times, and every one of those arrives on this lineage. A
        // permit left behind would not fail them, it would HANG them -- the retry blocks
        // on a gate nobody will release, and an outage that should resolve itself becomes
        // a wedged conversation. Both guards release through Drop, which is exactly the
        // kind of correctness that survives until someone adds an early return.
        assert!(
            row_versions
                .send_gate("sess-retry")
                .try_lock_owned()
                .is_ok(),
            "the send permit outlived the refused turn, so the harness's retries would \
             block on a gate nothing will release"
        );
        // The refused bytes must survive under a name that says they were refused.
        //
        // This is the only durable record that disagrees with the others: the decision row
        // is written before the send and still reads "rewritten", and the counters give a
        // number without a body. Whoever reads this the next morning needs the array the
        // provider rejected, and nothing else on disk holds a copy of it.
        let rejected = fs::read(capture_dir.join("000-fwd-body-rejected"))
            .expect("the refused body was not kept under the rejected name");
        let rejected = String::from_utf8(rejected).expect("kept body is not utf-8");
        assert!(
            rejected.contains(r#""content":"rewritten""#),
            "the kept bytes are not the rewritten array the provider refused"
        );
        assert!(
            !capture_dir.join("000-fwd-body").exists(),
            "the refused body is still under the ordinary name, so a reader cannot tell \
             it apart from a pass that succeeded"
        );
        let refusal = fs::read_to_string(capture_dir.join("000-fwd-refusal.json"))
            .expect("no refusal record was written beside the kept body");
        assert!(
            refusal.contains(&format!("\"upstream_status\":{rejected_status}")),
            "the refusal record does not name the status: {refusal}"
        );
        let _ = fs::remove_dir_all(capture_dir);
    }

    #[tokio::test]
    async fn listener_survives_transient_accept_error() {
        use std::sync::atomic::AtomicBool;

        struct FlakyListener {
            fail_once: AtomicBool,
            inner: TcpListener,
        }

        impl FlakyListener {
            async fn accept(&self) -> std::io::Result<(TcpStream, std::net::SocketAddr)> {
                if self
                    .fail_once
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    return Err(std::io::Error::from(std::io::ErrorKind::Other));
                }
                self.inner.accept().await
            }
        }

        let inner = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = inner.local_addr().unwrap().port();
        let flaky = Arc::new(FlakyListener {
            fail_once: AtomicBool::new(false),
            inner,
        });
        let capture_dir = temp_capture_dir("accept-retry");
        let state = ProxyState {
            transform_required: false,
            channel2_ledger: Default::default(),
            upstream: Upstream::http_loopback(1),
            client: build_upstream_client(&Upstream::http_loopback(1)),
            capture: CaptureSink::to_dir(&capture_dir),
            failure: Arc::new(Mutex::new(FailureSink::open(capture_dir.join("f.json")))),
            pipeline: empty_pipeline_slot(),
            usage_store: None,
            usage_facts: crate::usage_facts::empty_usage_fact_slot(),
            usage_fact_stats: Arc::new(UsageFactStats::default()),
            instance_map: None,
            context_limit_tokens: DEFAULT_CONTEXT_LIMIT_TOKENS,
            subagent_parse_miss: Arc::new(AtomicU64::new(0)),
            compaction_seen: Arc::new(AtomicU64::new(0)),
            compaction_observations: Default::default(),
            compaction_answered: Arc::new(AtomicU64::new(0)),
            transcript_reads_before_compaction: Arc::new(AtomicU64::new(0)),
            transcript_reads_after_compaction: Arc::new(AtomicU64::new(0)),
            decision_log: DecisionLog::disabled(),
            context_1m_seen: Arc::new(AtomicU64::new(0)),
            connection_semaphore: default_connection_semaphore(),
            guidance: empty_guidance_slot(),
            reduce_sink: empty_reduce_sink_slot(),
            reduce_stats: Arc::new(ReduceStats::default()),
            ingress_allocator: Arc::new(IngressAllocator::with_boot_id("test-boot")),
        };
        let flaky_run = Arc::clone(&flaky);
        let state_run = state.clone();
        let serve = tokio::spawn(async move {
            let mut backoff = Duration::from_millis(50);
            loop {
                match flaky_run.accept().await {
                    Ok((stream, _)) => {
                        backoff = Duration::from_millis(50);
                        let state = state_run.clone();
                        let permit = state
                            .connection_semaphore
                            .clone()
                            .acquire_owned()
                            .await
                            .unwrap();
                        tokio::spawn(async move {
                            let _permit = permit;
                            serve_connection(stream, state).await;
                        });
                    }
                    Err(_) => {
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(Duration::from_secs(1));
                    }
                }
            }
        });

        tokio::time::sleep(Duration::from_millis(120)).await;
        let _ = TcpStream::connect(("127.0.0.1", port)).await;
        serve.abort();
        let _ = fs::remove_dir_all(capture_dir);
    }

    #[tokio::test]
    async fn connection_semaphore_limits_concurrent_handlers() {
        let _connections_setting = EnvSetting::set(MAX_CONCURRENT_CONNECTIONS_ENV, "1");
        let sem = default_connection_semaphore();
        let permit1 = sem.clone().acquire_owned().await.unwrap();
        let wait =
            tokio::time::timeout(Duration::from_millis(200), sem.clone().acquire_owned()).await;
        assert!(
            wait.is_err(),
            "second connection should wait on the semaphore"
        );
        drop(permit1);
    }

    #[derive(Default)]
    struct RecordingReduceSink(Mutex<Vec<(String, Vec<crate::reduce_intercept::ReduceCall>, u64)>>);

    impl ReduceSink for RecordingReduceSink {
        fn try_enqueue(
            &self,
            conversation_key: String,
            calls: Vec<crate::reduce_intercept::ReduceCall>,
        ) -> Result<(), crate::reduce_intercept::ReduceQueueError> {
            self.0
                .lock()
                .unwrap()
                .push((conversation_key, calls, now_ms()));
            Ok(())
        }
    }

    fn reduce_sse() -> Vec<u8> {
        br#"data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_reduce","name":"mcp__subc__magic-context_ctx_reduce"}}

data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"drop\":\"3-5,9\"}"}}

data: {"type":"content_block_stop","index":0}

data: {"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null}}

data: {"type":"message_stop"}

"#
        .to_vec()
    }

    /// A tool declaration this build does not recognise must not arm the destructive path.
    ///
    /// The authorizer refuses anything that is not the exact agreed schema, because a
    /// declaration permitting arguments this build has never agreed to could direct a
    /// deletion it did not intend. Refusing is only half the job: what matters is that the
    /// response interception never arms, so a reduction call in the reply is ignored
    /// rather than carried out.
    ///
    /// Asserting the classifier returns its refusal would leave that unchecked — an
    /// implementation that refused and armed anyway satisfies it, and the destructive
    /// effect is the one that cannot be undone afterwards. So this drives a request whose
    /// declaration has drifted, answers it with a well-formed reduction call, and asserts
    /// that nothing was queued.
    #[tokio::test]
    async fn a_declaration_this_build_refuses_cannot_arm_the_destructive_path() {
        use hyper::body::Incoming;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let upstream_port = listener.local_addr().unwrap().port();
        let upstream_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let io = TokioIo::new(stream);
            let service = hyper::service::service_fn(move |req: Request<Incoming>| async move {
                let _ = req.into_body().collect().await;
                Ok::<_, Infallible>(
                    Response::builder()
                        .status(200)
                        .header("content-type", "text/event-stream")
                        .body(Full::new(Bytes::from(reduce_sse())))
                        .unwrap(),
                )
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, service)
                .await;
        });

        let sink = Arc::new(RecordingReduceSink::default());
        let sink_slot = empty_reduce_sink_slot();
        *sink_slot.write().unwrap() = Some(sink.clone() as Arc<dyn ReduceSink>);
        let stats = Arc::new(ReduceStats::default());

        // A transform must be installed for the request to be classified at all, which is
        // the shape this runs in; without one the declaration is never examined.
        struct Passthrough;
        #[async_trait::async_trait]
        impl crate::transform::Transform for Passthrough {
            async fn apply(
                &self,
                input: &crate::transform::TransformInput,
            ) -> crate::transform::TransformResult {
                crate::transform::TransformResult {
                    d5_failure: None,
                    d5_carry: None,
                    d5_returned: None,
                    channel2_directive: None,
                    outcome: crate::transform::TransformOutcome::Rewritten(input.body.clone()),
                    conversation_key: Some("sess-drift".to_string()),
                    resolved_conversation_key: Some("sess-drift".to_string()),
                    // Active, so everything except the declaration itself permits arming
                    // and the authorizer is the only thing standing in the way.
                    surface_state: crate::transform::TransformSurfaceState::Active,
                    row_version: None,
                    send_permit: None,
                    lineage_request: None,
                }
            }
        }
        let pipeline_slot = empty_pipeline_slot();
        *pipeline_slot.write().unwrap() = Some(Arc::new(crate::pipeline::TransformPipeline::new(
            Box::new(Passthrough),
        )));

        // Usable guidance, for the same reason: without it the request bypasses before the
        // declaration is consulted and the test would pass whatever the authorizer did.
        struct UsableGuidance;
        #[async_trait::async_trait]
        impl GuidanceProvider for UsableGuidance {
            async fn resolve_guidance(
                &self,
                _session_id: &str,
                _project_root: Option<&str>,
                _variant: crate::GuidanceVariant,
            ) -> GuidanceMaterial {
                GuidanceMaterial {
                    hash16: "0123456789abcdef".to_string(),
                    block: Some(br#"{"type":"text","text":"guidance"}"#.to_vec()),
                }
            }
        }
        let guidance_slot = empty_guidance_slot();
        *guidance_slot.write().unwrap() = Some(Arc::new(UsableGuidance));

        let failure_dir = temp_capture_dir("unauthorized-cannot-arm");
        let upstream = Upstream::http_loopback(upstream_port);
        let state = ProxyState {
            transform_required: false,
            channel2_ledger: Default::default(),
            upstream: upstream.clone(),
            client: build_upstream_client(&upstream),
            capture: CaptureSink::disabled(),
            failure: Arc::new(Mutex::new(FailureSink::open(failure_dir.join("f.json")))),
            pipeline: pipeline_slot,
            usage_store: Some(UsageStore::new()),
            usage_facts: crate::usage_facts::empty_usage_fact_slot(),
            usage_fact_stats: Arc::new(UsageFactStats::default()),
            instance_map: None,
            context_limit_tokens: DEFAULT_CONTEXT_LIMIT_TOKENS,
            subagent_parse_miss: Arc::new(AtomicU64::new(0)),
            compaction_seen: Arc::new(AtomicU64::new(0)),
            compaction_observations: Default::default(),
            compaction_answered: Arc::new(AtomicU64::new(0)),
            transcript_reads_before_compaction: Arc::new(AtomicU64::new(0)),
            transcript_reads_after_compaction: Arc::new(AtomicU64::new(0)),
            decision_log: DecisionLog::disabled(),
            context_1m_seen: Arc::new(AtomicU64::new(0)),
            connection_semaphore: default_connection_semaphore(),
            guidance: guidance_slot,
            reduce_sink: sink_slot,
            reduce_stats: Arc::clone(&stats),
            ingress_allocator: Arc::new(IngressAllocator::with_boot_id("test-boot")),
        };

        let proxy_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let proxy_task = tokio::spawn(async move {
            let _ = run_listener(proxy_listener, state).await;
        });

        // The agreed schema with one field loosened: it now permits arguments beyond the
        // single one this build knows how to act on.
        let drifted = br#"{"model":"m","system":[{"type":"text","text":"Primary working directory: /w/p"}],"tools":[{"name":"mcp__subc__magic-context_ctx_reduce","input_schema":{"type":"object","properties":{"drop":{"type":"string"}},"required":["drop"],"additionalProperties":true}}],"messages":[{"role":"user","content":"hi"}]}"#;
        let mut client = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
        let request = format!(
            "POST /v1/messages HTTP/1.1\r\n\
             Host: api.anthropic.com\r\n\
             X-Claude-Code-Session-Id: sess-drift\r\n\
             Content-Type: application/json\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\
             \r\n",
            drifted.len()
        );
        client.write_all(request.as_bytes()).await.unwrap();
        client.write_all(drifted).await.unwrap();
        let mut response = Vec::new();
        client.read_to_end(&mut response).await.unwrap();

        // The parser runs off the hot path after the response completes, so allow it to
        // finish before concluding it produced nothing.
        tokio::time::sleep(Duration::from_millis(250)).await;

        assert!(
            sink.0.lock().unwrap().is_empty(),
            "a reduction was queued from a declaration this build refuses; refusing while \
             still arming is the failure this guards, and the effect is irreversible"
        );
        assert_eq!(
            stats.snapshot().intercepted,
            0,
            "interception must never arm for an unrecognised declaration"
        );
        assert_eq!(
            stats.snapshot().tool_unauthorized,
            1,
            "the refusal must still be counted, so a drifted declaration is visible"
        );
        // Nothing may report itself watched here. A counter that never counts anything
        // would satisfy that on its own, so this is only meaningful alongside the daemon
        // test that drives an accepted declaration and requires the same counter to rise;
        // no test in this file can do that, because the counter is incremented while
        // forwarding a request rather than while handling a response.
        assert_eq!(
            stats.snapshot().armed,
            0,
            "no pass may report itself watched when the declaration was refused"
        );

        proxy_task.abort();
        let _ = proxy_task.await;
        let _ = upstream_task.await;
        let _ = fs::remove_dir_all(failure_dir);
    }

    #[tokio::test]
    async fn clean_gzip_response_queues_reduce_once_under_exact_scope() {
        use flate2::{write::GzEncoder, Compression};
        use http_body_util::BodyExt;
        use std::io::Write;

        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&reduce_sse()).unwrap();
        let compressed = Bytes::from(encoder.finish().unwrap());
        let upstream = StreamBody::new(iter(vec![Ok::<Frame<Bytes>, io::Error>(Frame::data(
            compressed,
        ))]));
        let sink = Arc::new(RecordingReduceSink::default());
        let stats = Arc::new(ReduceStats::default());
        let tee = TeeBody::new(
            upstream,
            CaptureSink::disabled(),
            None,
            200,
            vec![("content-encoding".to_string(), "gzip".to_string())],
            ResponseRecords {
                usage: None,
                fact: None,
                reduce: Some((
                    sink.clone(),
                    Arc::clone(&stats),
                    "parent␟agent␟7".to_string(),
                    crate::tool_surface::CTX_REDUCE_TOOL_NAME.to_string(),
                )),
                lineage: None,
            },
        );
        tee.collect().await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        while stats.snapshot().queued == 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "off-hot-path reduce parser did not finish"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let queued = sink.0.lock().unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].0, "parent␟agent␟7");
        assert_eq!(queued[0].1.len(), 1);
        assert_eq!(queued[0].1[0].tool_use_id, "toolu_reduce");
        assert_eq!(queued[0].1[0].drop_ranges_raw, "3-5,9");
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.intercepted, 1);
        assert_eq!(snapshot.queued, 1);
        assert_eq!(snapshot.queue_dropped, 0);
    }

    #[tokio::test]
    async fn clean_http_eof_without_message_stop_never_queues_reduce() {
        use http_body_util::BodyExt;

        let mut incomplete = reduce_sse();
        let terminal = b"data: {\"type\":\"message_stop\"}\n\n";
        let position = incomplete
            .windows(terminal.len())
            .position(|window| window == terminal)
            .expect("test SSE has message_stop");
        incomplete.truncate(position);
        let upstream = StreamBody::new(iter(vec![Ok::<Frame<Bytes>, io::Error>(Frame::data(
            Bytes::from(incomplete),
        ))]));
        let sink = Arc::new(RecordingReduceSink::default());
        let stats = Arc::new(ReduceStats::default());
        let tee = TeeBody::new(
            upstream,
            CaptureSink::disabled(),
            None,
            200,
            vec![("content-type".to_string(), "text/event-stream".to_string())],
            ResponseRecords {
                usage: None,
                fact: None,
                reduce: Some((
                    sink.clone(),
                    Arc::clone(&stats),
                    "scope".to_string(),
                    crate::tool_surface::CTX_REDUCE_TOOL_NAME.to_string(),
                )),
                lineage: None,
            },
        );
        tee.collect().await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        while stats.snapshot().parse_failed == 0 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(sink.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn partial_response_never_queues_reduce_even_when_call_completed() {
        use http_body_util::BodyExt;

        let upstream = StreamBody::new(iter(vec![
            Ok(Frame::data(Bytes::from(reduce_sse()))),
            Err(io::Error::new(io::ErrorKind::UnexpectedEof, "truncated")),
        ]));
        let sink = Arc::new(RecordingReduceSink::default());
        let stats = Arc::new(ReduceStats::default());
        let tee = TeeBody::new(
            upstream,
            CaptureSink::disabled(),
            None,
            200,
            vec![("content-type".to_string(), "text/event-stream".to_string())],
            ResponseRecords {
                usage: None,
                fact: None,
                reduce: Some((
                    sink.clone(),
                    Arc::clone(&stats),
                    "scope".to_string(),
                    crate::tool_surface::CTX_REDUCE_TOOL_NAME.to_string(),
                )),
                lineage: None,
            },
        );
        assert!(tee.collect().await.is_err());
        assert!(sink.0.lock().unwrap().is_empty());
        assert_eq!(stats.snapshot().intercepted, 0);
    }

    #[tokio::test]
    async fn side_copy_overflow_never_enqueues_from_incomplete_response() {
        use http_body_util::BodyExt;

        let upstream = StreamBody::new(iter(vec![
            Ok::<Frame<Bytes>, io::Error>(Frame::data(Bytes::from(reduce_sse()))),
            Ok(Frame::data(Bytes::from(vec![b'x'; TEE_ACCUMULATE_CAP]))),
        ]));
        let sink = Arc::new(RecordingReduceSink::default());
        let stats = Arc::new(ReduceStats::default());
        let tee = TeeBody::new(
            upstream,
            CaptureSink::disabled(),
            None,
            200,
            vec![("content-type".to_string(), "text/event-stream".to_string())],
            ResponseRecords {
                usage: None,
                fact: None,
                reduce: Some((
                    sink.clone(),
                    Arc::clone(&stats),
                    "scope".to_string(),
                    crate::tool_surface::CTX_REDUCE_TOOL_NAME.to_string(),
                )),
                lineage: None,
            },
        );
        tee.collect().await.unwrap();

        assert!(sink.0.lock().unwrap().is_empty());
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.intercepted, 0);
        assert_eq!(snapshot.parse_failed, 1);
    }

    #[tokio::test]
    async fn response_observation_requires_http_200_clean_eof() {
        use http_body_util::BodyExt;

        let clean_store = crate::ResponseObservationStore::new();
        let clean_request = clean_store.begin_request("clean", 1, 10).unwrap();
        let clean = StreamBody::new(iter(vec![Ok::<Frame<Bytes>, io::Error>(Frame::data(
            Bytes::from_static(b"ok"),
        ))]));
        TeeBody::new(
            clean,
            CaptureSink::disabled(),
            None,
            200,
            Vec::new(),
            ResponseRecords {
                usage: None,
                fact: None,
                reduce: None,
                lineage: Some(clean_request),
            },
        )
        .collect()
        .await
        .unwrap();
        let clean_successor = clean_store.begin_request("clean", 2, i64::MAX).unwrap();
        assert!(clean_successor
            .ticket()
            .prev_clean_completed_at_ms
            .is_some());

        let error_store = crate::ResponseObservationStore::new();
        let error_request = error_store.begin_request("error", 3, 10).unwrap();
        let error = StreamBody::new(iter(vec![Ok::<Frame<Bytes>, io::Error>(Frame::data(
            Bytes::from_static(b"error"),
        ))]));
        TeeBody::new(
            error,
            CaptureSink::disabled(),
            None,
            500,
            Vec::new(),
            ResponseRecords {
                usage: None,
                fact: None,
                reduce: None,
                lineage: Some(error_request),
            },
        )
        .collect()
        .await
        .unwrap();
        let error_successor = error_store.begin_request("error", 4, i64::MAX).unwrap();
        assert_eq!(error_successor.ticket().prev_clean_completed_at_ms, None);
    }

    #[tokio::test]
    async fn tee_body_drop_flushes_partial_capture() {
        use http_body_util::BodyExt;

        let dir = temp_capture_dir("tee-drop");
        let capture = CaptureSink::to_dir(&dir);
        let exchange_id = capture.next_exchange().unwrap();
        let observations = crate::ResponseObservationStore::new();
        let lineage_request = observations.begin_request("dropped", 1, 10).unwrap();
        let data = Bytes::from_static(b"partial-bytes");
        let upstream = StreamBody::new(iter(vec![Ok::<Frame<Bytes>, io::Error>(Frame::data(
            data.clone(),
        ))]));
        let mut tee = TeeBody::new(
            upstream,
            capture.clone(),
            Some(exchange_id),
            200,
            vec![("content-type".to_string(), "text/plain".to_string())],
            ResponseRecords {
                usage: None,
                fact: None,
                reduce: None,
                lineage: Some(lineage_request),
            },
        );
        let _ = tee.frame().await.unwrap().unwrap();
        drop(tee);
        let successor = observations.begin_request("dropped", 2, i64::MAX).unwrap();
        assert!(successor.ticket().idle_at_begin);
        assert_eq!(successor.ticket().prev_clean_completed_at_ms, None);
        let captured = fs::read(dir.join("000-resp-body")).unwrap();
        assert_eq!(captured, data.as_ref());
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn duplicate_instance_headers_survive_collection_and_are_ineligible() {
        let mut headers = HeaderMap::new();
        headers.append(
            HeaderName::from_static(INSTANCE_TOKEN_HEADER),
            HeaderValue::from_static("same"),
        );
        headers.append(
            HeaderName::from_static(INSTANCE_TOKEN_HEADER),
            HeaderValue::from_static("same"),
        );
        let pairs = header_pairs(&headers);
        assert_eq!(
            pairs
                .iter()
                .filter(|(name, _)| name == INSTANCE_TOKEN_HEADER)
                .count(),
            2
        );
        assert!(exact_instance_token_from_headers(
            pairs
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_str()))
        )
        .is_none());
    }

    #[test]
    fn strip_headers_covers_host_and_content_length() {
        assert!(STRIP_HEADERS.contains(&"host"));
        assert!(STRIP_HEADERS.contains(&"content-length"));
        assert!(STRIP_HEADERS.contains(&"transfer-encoding"));
    }

    #[test]
    fn connection_nominated_headers_are_collected_lowercased() {
        let mut headers = HeaderMap::new();
        headers.append(
            hyper::header::CONNECTION,
            HeaderValue::from_static("keep-alive, X-Custom-Hop"),
        );
        let nominated = connection_nominated_headers(&headers);
        assert!(nominated.contains("keep-alive"));
        assert!(
            nominated.contains("x-custom-hop"),
            "a Connection-nominated header is stripped case-insensitively"
        );
        assert!(!nominated.contains("content-type"));
    }

    #[tokio::test]
    async fn request_body_size_hint_presizes_and_clamps_without_changing_bytes() {
        let expected = Bytes::from_static(b"known-length-body");
        let exact_body = Full::new(expected.clone());
        assert_eq!(
            request_body_initial_capacity(exact_body.size_hint(), 64),
            Some(expected.len())
        );
        let collected = collect_request_body_with_limits(exact_body, 64, Duration::from_secs(1))
            .await
            .ok()
            .expect("known-length body should collect successfully");
        assert_eq!(collected, expected);

        let empty =
            collect_request_body_with_limits(Full::new(Bytes::new()), 64, Duration::from_secs(1))
                .await
                .ok()
                .expect("empty body should collect successfully");
        assert!(empty.is_empty());

        let mut lower_only = hyper::body::SizeHint::new();
        lower_only.set_lower(5);
        assert_eq!(request_body_initial_capacity(lower_only, 64), Some(5));
        assert_eq!(
            request_body_initial_capacity(hyper::body::SizeHint::new(), 64),
            None
        );

        let max_bytes = 8;
        let oversized_hint = HintedBody::with_exact(Bytes::from_static(b"ok"), 1_000_000);
        assert_eq!(
            request_body_initial_capacity(oversized_hint.size_hint(), max_bytes),
            Some(max_bytes)
        );
        let collected =
            collect_request_body_with_limits(oversized_hint, max_bytes, Duration::from_secs(1))
                .await
                .ok()
                .expect("clamped oversized hint should not reject an in-limit body");
        assert_eq!(collected, Bytes::from_static(b"ok"));
    }

    #[tokio::test]
    async fn request_body_over_cap_is_rejected() {
        let err = collect_request_body_with_limits(
            Full::new(Bytes::from(vec![b'x'; 9])),
            8,
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        match err {
            RequestBodyError::TooLarge { limit_bytes } => assert_eq!(limit_bytes, 8),
            RequestBodyError::Timeout { .. } | RequestBodyError::Read(_) => {
                panic!("expected an over-cap rejection")
            }
        }
    }

    #[tokio::test]
    async fn request_body_over_cap_is_rejected_despite_small_hint() {
        let err = collect_request_body_with_limits(
            HintedBody::with_exact(Bytes::from(vec![b'x'; 9]), 1),
            8,
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        match err {
            RequestBodyError::TooLarge { limit_bytes } => assert_eq!(limit_bytes, 8),
            RequestBodyError::Timeout { .. } | RequestBodyError::Read(_) => {
                panic!("expected the incremental over-cap rejection")
            }
        }
    }

    fn large_usage_sse(minimum_bytes: usize) -> Vec<u8> {
        let mut body = b"data: {\"type\":\"message_start\",\"message\":{\"model\":\"claude-test\",\"usage\":{\"input_tokens\":0,\"cache_read_input_tokens\":0}}}\n\n".to_vec();
        let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let mut state = 0x9e3779b97f4a7c15_u64;
        while body.len() < minimum_bytes {
            let mut text = Vec::with_capacity(16 * 1024);
            for _ in 0..text.capacity() {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                text.push(alphabet[(state as usize) % alphabet.len()]);
            }
            body.extend_from_slice(
                b"data: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"",
            );
            body.extend_from_slice(&text);
            body.extend_from_slice(b"\"}}\n\n");
        }
        body.extend_from_slice(b"data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":496}}\n\ndata: {\"type\":\"message_stop\"}\n\n");
        body
    }

    #[tokio::test]
    async fn terminal_usage_beyond_capture_cap_is_persisted_for_plain_and_gzip_streams() {
        use flate2::{write::GzEncoder, Compression};
        use http_body_util::BodyExt;
        use std::io::Write;

        let decoded = large_usage_sse(24 * 1024 * 1024);
        for (label, encoding, wire) in [
            ("large-plain", None, decoded.clone()),
            ("large-gzip", Some("gzip"), {
                let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
                encoder.write_all(&decoded).unwrap();
                encoder.finish().unwrap()
            }),
        ] {
            assert!(
                wire.len() > TEE_ACCUMULATE_CAP,
                "{label} fixture must put terminal usage beyond the capture prefix ({} bytes)",
                wire.len()
            );
            let (slot, ledger) = usage_ledger(label);
            let stats = Arc::new(UsageFactStats::default());
            let upstream = StreamBody::new(iter(vec![Ok::<Frame<Bytes>, io::Error>(Frame::data(
                Bytes::from(wire.clone()),
            ))]));
            let headers = encoding
                .map(|value| vec![("content-encoding".to_string(), value.to_string())])
                .unwrap_or_default();
            let returned = TeeBody::new(
                upstream,
                CaptureSink::disabled(),
                None,
                200,
                headers,
                ResponseRecords {
                    usage: None,
                    fact: Some(usage_record(slot, Arc::clone(&stats), 1)),
                    reduce: None,
                    lineage: None,
                },
            )
            .collect()
            .await
            .unwrap()
            .to_bytes();
            assert_eq!(returned.as_ref(), wire.as_slice());

            let page = ledger.export(None, 10).unwrap();
            assert_eq!(page.events.len(), 1);
            assert_eq!(page.events[0].terminal_status.as_deref(), Some("completed"));
            let measurements = &page.events[0].measurements;
            assert!(measurements.iter().any(|measurement| {
                measurement.role == "input" && measurement.quantity_units == 0
            }));
            assert!(measurements.iter().any(|measurement| {
                measurement.role == "cache_read" && measurement.quantity_units == 0
            }));
            assert!(measurements.iter().any(|measurement| {
                measurement.role == "output" && measurement.quantity_units == 496
            }));
            assert!(
                !measurements
                    .iter()
                    .any(|measurement| measurement.role == "cache_write"),
                "an omitted cache-write quantity must not become a zero measurement"
            );
            assert_eq!(stats.snapshot().recorded, 1);
            assert_eq!(stats.snapshot().completed, 1);
        }
    }

    #[tokio::test]
    async fn malformed_usage_is_invalid_and_drop_after_eof_does_not_duplicate_row() {
        use http_body_util::BodyExt;

        let sse = Bytes::from_static(b"data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":8}}}\n\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":-1}}\n\ndata: {\"type\":\"message_stop\"}\n\n");
        let upstream = StreamBody::new(iter(vec![Ok::<Frame<Bytes>, io::Error>(Frame::data(sse))]));
        let (slot, ledger) = usage_ledger("malformed-terminal");
        let stats = Arc::new(UsageFactStats::default());
        TeeBody::new(
            upstream,
            CaptureSink::disabled(),
            None,
            200,
            Vec::new(),
            ResponseRecords {
                usage: None,
                fact: Some(usage_record(slot, Arc::clone(&stats), 7)),
                reduce: None,
                lineage: None,
            },
        )
        .collect()
        .await
        .unwrap();
        // EOF flushes first and Drop runs afterward; terminal ownership must not insert twice.
        let page = ledger.export(None, 10).unwrap();
        assert_eq!(page.events.len(), 1);
        assert_eq!(page.events[0].terminal_status.as_deref(), Some("invalid"));
        assert_eq!(page.events[0].measurements.len(), 1);
        assert_eq!(page.events[0].measurements[0].role, "input");
        assert_eq!(stats.snapshot().recorded, 1);
        assert_eq!(stats.snapshot().invalid, 1);
    }

    #[tokio::test]
    async fn drop_after_one_slice_keeps_usage_from_the_whole_received_frame() {
        use http_body_util::BodyExt;

        let padding = "x".repeat(6 * 1024);
        let received = Bytes::from(format!(
            "data: {{\"type\":\"message_start\",\"message\":{{\"padding\":\"{padding}\",\"usage\":{{\"input_tokens\":12}}}}}}\n\ndata: {{\"type\":\"message_delta\",\"usage\":{{\"output_tokens\":34}}}}\n\ndata: {{\"type\":\"message_stop\"}}\n\n"
        ));
        assert!(received.len() > USAGE_FRAME_SLICE_BYTES);
        let upstream = StreamBody::new(iter(vec![Ok::<Frame<Bytes>, io::Error>(Frame::data(
            received.clone(),
        ))]));
        let capture_dir = temp_capture_dir("received-before-drop");
        let capture = CaptureSink::to_dir(&capture_dir);
        let exchange_id = capture.next_exchange().unwrap();
        let (slot, ledger) = usage_ledger("received-before-drop-ledger");
        let stats = Arc::new(UsageFactStats::default());
        let mut tee = TeeBody::new(
            upstream,
            capture,
            Some(exchange_id),
            200,
            Vec::new(),
            ResponseRecords {
                usage: None,
                fact: Some(usage_record(slot, Arc::clone(&stats), exchange_id)),
                reduce: None,
                lineage: None,
            },
        );
        let first = tee.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(first, received.slice(..USAGE_FRAME_SLICE_BYTES));
        drop(tee);

        let page = ledger.export(None, 10).unwrap();
        assert_eq!(page.events.len(), 1);
        assert_eq!(
            page.events[0].terminal_status.as_deref(),
            Some("incomplete")
        );
        assert!(page.events[0]
            .measurements
            .iter()
            .any(|measurement| measurement.role == "input" && measurement.quantity_units == 12));
        assert!(page.events[0]
            .measurements
            .iter()
            .any(|measurement| measurement.role == "output" && measurement.quantity_units == 34));

        let captured = fs::read(capture_dir.join("000-resp-body")).unwrap();
        assert_eq!(captured, first.as_ref());
        let meta: serde_json::Value =
            serde_json::from_slice(&fs::read(capture_dir.join("000-resp-meta.json")).unwrap())
                .unwrap();
        assert_eq!(meta["body_len"], USAGE_FRAME_SLICE_BYTES);
        assert_eq!(
            stats.snapshot().incomplete,
            1,
            "accounting covers received bytes while capture retains delivered-byte semantics"
        );
        let _ = fs::remove_dir_all(capture_dir);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn drop_while_accounting_is_in_flight_preserves_received_usage() {
        let received = Bytes::from(large_usage_sse(256 * 1024));
        let upstream = StreamBody::new(iter(vec![Ok::<Frame<Bytes>, io::Error>(Frame::data(
            received,
        ))]));
        let (slot, ledger) = usage_ledger("in-flight-drop");
        let stats = Arc::new(UsageFactStats::default());
        let mut tee = TeeBody::new(
            upstream,
            CaptureSink::disabled(),
            None,
            200,
            Vec::new(),
            ResponseRecords {
                usage: None,
                fact: Some(usage_record(slot, Arc::clone(&stats), 1)),
                reduce: None,
                lineage: None,
            },
        );
        std::future::poll_fn(|cx| {
            assert!(Pin::new(&mut tee).poll_frame(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert!(tee.accounting_task.is_some());
        assert!(ledger.export(None, 10).unwrap().events.is_empty());
        drop(tee);
        tokio::time::timeout(Duration::from_secs(5), async {
            while stats.snapshot().recorded == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("received-frame finalizer did not persist");
        let page = ledger.export(None, 10).unwrap();
        assert_eq!(page.events.len(), 1);
        assert_eq!(
            page.events[0].terminal_status.as_deref(),
            Some("incomplete")
        );
        assert!(page.events[0]
            .measurements
            .iter()
            .any(|m| m.role == "output" && m.quantity_units == 496));
        assert_eq!(stats.snapshot().recorded, 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn accounting_and_delivery_budgets_allow_a_sibling_task_to_progress() {
        use http_body_util::BodyExt;
        use std::sync::atomic::AtomicBool;

        let received = Bytes::from(large_usage_sse(512 * 1024));
        let upstream = StreamBody::new(iter(vec![Ok::<Frame<Bytes>, io::Error>(Frame::data(
            received.clone(),
        ))]));
        let (slot, _ledger) = usage_ledger("cooperative-accounting");
        let stats = Arc::new(UsageFactStats::default());
        let tee = TeeBody::new(
            upstream,
            CaptureSink::disabled(),
            None,
            200,
            Vec::new(),
            ResponseRecords {
                usage: None,
                fact: Some(usage_record(slot, stats, 1)),
                reduce: None,
                lineage: None,
            },
        );
        let sibling_progressed = Arc::new(AtomicBool::new(false));
        let sibling_flag = Arc::clone(&sibling_progressed);
        tokio::spawn(async move {
            sibling_flag.store(true, Ordering::SeqCst);
        });
        let started = std::time::Instant::now();
        let returned = tee.collect().await.unwrap().to_bytes();
        let elapsed = started.elapsed();
        assert_eq!(returned, received);
        assert!(
            sibling_progressed.load(Ordering::SeqCst),
            "a continuously Ready response body monopolized the current-thread executor"
        );
        eprintln!(
            "ordinary usage parse: bytes={} elapsed_us={}",
            returned.len(),
            elapsed.as_micros()
        );
    }

    #[tokio::test]
    async fn exhausted_capture_ids_do_not_fall_back_or_collide_with_ingress_ids() {
        use http_body_util::BodyExt;

        let capture_dir = temp_capture_dir("exhausted-capture-id");
        let capture = CaptureSink::to_dir(&capture_dir);
        capture.exhaust_counter_for_test();
        let stamp = IngressAllocator::with_boot_id("collision-control")
            .allocate()
            .unwrap();
        let selected = usage_exchange_id(&capture, capture.next_exchange(), Some(&stamp));
        assert_eq!(selected, None);

        let (slot, ledger) = usage_ledger("exhausted-capture-ledger");
        ledger
            .record(&crate::usage_facts::UsageFact {
                exchange_id: stamp.request_sequence,
                occurred_at_ms: None,
                emitted_at_ms: 1,
                charge_basis: "unknown".into(),
                model: None,
                vendor_request_id: None,
                terminal_status: Some("completed".into()),
                tokens: Default::default(),
            })
            .unwrap();
        let stats = Arc::new(UsageFactStats::default());
        let sse = Bytes::from_static(b"data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":9}}}\n\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":2}}\n\ndata: {\"type\":\"message_stop\"}\n\n");
        let upstream = StreamBody::new(iter(vec![Ok::<Frame<Bytes>, io::Error>(Frame::data(sse))]));
        TeeBody::new(
            upstream,
            capture,
            None,
            200,
            Vec::new(),
            ResponseRecords {
                usage: None,
                fact: Some(UsageFactRecord {
                    ledger: slot,
                    stats: Arc::clone(&stats),
                    exchange_id: selected,
                    occurred_at_ms: None,
                    vendor_request_id: None,
                }),
                reduce: None,
                lineage: None,
            },
        )
        .collect()
        .await
        .unwrap();

        let page = ledger.export(None, 10).unwrap();
        assert_eq!(page.events.len(), 1);
        assert_eq!(page.events[0].producer_ref, "1");
        assert_eq!(stats.snapshot().recorded, 0);
        assert_eq!(stats.snapshot().collection_failures, 1);
        let _ = fs::remove_dir_all(capture_dir);
    }

    #[tokio::test]
    async fn provider_error_without_usage_is_stored_as_invalid_not_free() {
        use http_body_util::BodyExt;

        let upstream = StreamBody::new(iter(vec![Ok::<Frame<Bytes>, io::Error>(Frame::data(
            Bytes::from_static(b"{\"type\":\"error\",\"error\":{\"message\":\"rate limited\"}}"),
        ))]));
        let (slot, ledger) = usage_ledger("provider-error");
        let stats = Arc::new(UsageFactStats::default());
        TeeBody::new(
            upstream,
            CaptureSink::disabled(),
            None,
            429,
            vec![("content-type".to_string(), "application/json".to_string())],
            ResponseRecords {
                usage: None,
                fact: Some(usage_record(slot, Arc::clone(&stats), 9)),
                reduce: None,
                lineage: None,
            },
        )
        .collect()
        .await
        .unwrap();

        let page = ledger.export(None, 10).unwrap();
        assert_eq!(page.events.len(), 1);
        assert_eq!(page.events[0].terminal_status.as_deref(), Some("invalid"));
        assert!(
            page.events[0].measurements.is_empty(),
            "an error with no usage remains visible without fabricated zero measurements"
        );
        assert_eq!(stats.snapshot().invalid, 1);
        assert_eq!(stats.snapshot().recorded, 1);
    }

    #[tokio::test]
    async fn partial_200_stream_keeps_input_fact_but_not_transform_pressure() {
        let dir = temp_capture_dir("partial-200");
        let capture = CaptureSink::to_dir(&dir);
        let exchange_id = capture.next_exchange().unwrap();
        let (ledger_slot, ledger) = usage_ledger("partial-fact");
        let usage_stats = Arc::new(UsageFactStats::default());
        let scope_key = "scope-key";
        let usage_store = UsageStore::new();
        let observations = crate::ResponseObservationStore::new();
        let lineage_request = observations.begin_request(scope_key, 1, 10).unwrap();
        let data = Bytes::from_static(
            b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":7,\"cache_read_input_tokens\":0,\"cache_creation_input_tokens\":0}}}\n\n",
        );
        let upstream = StreamBody::new(iter(vec![
            Ok(Frame::data(data.clone())),
            Err(io::Error::new(io::ErrorKind::UnexpectedEof, "truncated")),
        ]));
        let mut tee = TeeBody::new(
            upstream,
            capture.clone(),
            Some(exchange_id),
            200,
            vec![("content-type".to_string(), "text/event-stream".to_string())],
            ResponseRecords {
                usage: Some(UsageRecord {
                    store: usage_store.clone(),
                    scope_key: scope_key.to_string(),
                    context_limit: DEFAULT_CONTEXT_LIMIT_TOKENS,
                    sequence: 1,
                    idle_at_begin: true,
                    forwarded_bytes: 1_000,
                }),
                fact: Some(usage_record(
                    ledger_slot,
                    Arc::clone(&usage_stats),
                    exchange_id,
                )),
                reduce: None,
                lineage: Some(lineage_request),
            },
        );

        let first = tee.frame().await.unwrap().unwrap();
        assert_eq!(first.into_data().unwrap(), data);
        let second = tee.frame().await.unwrap();
        assert!(
            second.is_err(),
            "the client still sees the upstream body error"
        );

        assert_eq!(usage_store.latest(scope_key), None);
        let page = ledger.export(None, 10).unwrap();
        assert_eq!(page.events.len(), 1);
        assert_eq!(
            page.events[0].terminal_status.as_deref(),
            Some("incomplete")
        );
        assert!(page.events[0]
            .measurements
            .iter()
            .any(|measurement| measurement.role == "input" && measurement.quantity_units == 7));
        assert!(!page.events[0]
            .measurements
            .iter()
            .any(|measurement| measurement.role == "output"));
        assert_eq!(usage_stats.snapshot().incomplete, 1);
        let successor = observations.begin_request(scope_key, 2, i64::MAX).unwrap();
        assert!(successor.ticket().idle_at_begin);
        assert_eq!(successor.ticket().prev_clean_completed_at_ms, None);
        let captured = fs::read(dir.join("000-resp-body")).unwrap();
        assert_eq!(captured, data.as_ref());
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn response_connection_nominated_headers_are_not_forwarded() {
        let mut headers = HeaderMap::new();
        headers.insert(hyper::header::CONNECTION, HeaderValue::from_static("X-Foo"));
        headers.insert(
            HeaderName::from_static("x-foo"),
            HeaderValue::from_static("remove-me"),
        );
        headers.insert(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("text/event-stream"),
        );

        let nominated = connection_nominated_headers(&headers);
        let forwarded: Vec<&str> = headers
            .iter()
            .filter_map(|(name, _)| {
                (!should_strip_response_header(name.as_str(), &nominated)).then_some(name.as_str())
            })
            .collect();

        assert!(
            !forwarded.contains(&"x-foo"),
            "a response header named by Connection must be stripped"
        );
        assert!(forwarded.contains(&"content-type"));
    }
}
