//! The byte-honest context gateway engine.
//!
//! Accept a Claude Code request on a plain-HTTP loopback listener, capture the
//! inbound bytes, apply an optional context transform, append frozen
//! guidance, forward over TLS, and stream the response unchanged while teeing a
//! bounded side copy for diagnostics and response-tool interception plus an incremental,
//! bounded usage-event collector.
//!
//! Anything that is not a `POST` to `/v1/messages` is not a conversational turn, so it
//! skips the transform and is forwarded unchanged. A request in which Claude Code asks
//! the model to summarise the conversation so far never reaches the provider on a
//! gateway that manages context: Claude Code compacts through the Thalamus hook, which
//! installs Magic Context's exact replacement instead of a provider summary, so a summary
//! request means the session runs without that hook and is refused with a retryable 503
//! (see [`managed_summary_refused`]). Both decisions read the body that has already been parsed,
//! and both happen before the point where an outcome could be recorded, so neither leaves
//! a row in [`crate::decision_log::DecisionLog`].
//!
//! A few paths are answered by the gateway itself and never forwarded:
//! `POST /thalamus/v1/compaction-cut`, the loopback endpoint the compaction hook calls
//! (see [`crate::hook_cut`]), and `POST /thalamus/v1/steers/take`, `.../report` and
//! `.../unreported`, through which the Thalamus plugin collects and reports messages
//! sent into a running conversation (see [`crate::steer_ledger`]).
//!
//! Paths under `/codex/` belong to the Codex lane ([`codex`]), which is chosen before
//! every decision above and forwards only to the ChatGPT backend, never to Anthropic.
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

use crate::transform::CompletionUncleanReason;

pub mod codex;
pub use codex::{empty_codex_route_slot, CodexRoute, CodexRouteSlot, CodexUpstream};

use std::{
    collections::VecDeque,
    convert::Infallible,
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
        exact_instance_token_from_headers, extract_identity, AgentClass, ProjectScope,
        INSTANCE_TOKEN_HEADER,
    },
    ingress::IngressAllocator,
    instance_map::InstanceMap,
    lineage_cohort::LineageRequest,
    outbound::validate_anthropic_outbound,
    pipeline::{ForwardPlan, TransformPipeline},
    reduce_intercept::{parse_reduce_calls, ReduceSink, ReduceStats},
    tool_surface::{classify_ctx_reduce_tool, ReduceToolSurface},
    transform::TransformGeometry,
    usage_store::{ObservedPass, UsageRecordCausality, UsageStore},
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
const ERROR_BODY_CAP: usize = 64 * 1024;
const UPSTREAM_RESPONSE_HEADER_TIMEOUT_ENV: &str = "AIPROXY_UPSTREAM_RESPONSE_HEADER_TIMEOUT_SECS";

fn upstream_response_header_timeout() -> Duration {
    std::env::var(UPSTREAM_RESPONSE_HEADER_TIMEOUT_ENV)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_UPSTREAM_RESPONSE_HEADER_TIMEOUT)
}

fn first_byte_remaining(stamp: Option<&crate::RequestStamp>) -> Duration {
    let age = stamp.map_or(0, |stamp| {
        now_ms().saturating_sub(stamp.request_observed_at_ms)
    });
    // Leave a second for the gateway's refusal to reach Claude Code before its
    // 360-second first-byte timer expires, including time spent reading the upload.
    Duration::from_millis(359_000u64.saturating_sub(age))
}
pub fn configured_upstream_header_timeout_ms() -> u64 {
    upstream_response_header_timeout()
        .as_millis()
        .min(u64::MAX as u128) as u64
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
    crate::plugin_auth::PLUGIN_SECRET_HEADER,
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

/// Fixed health/refusal reason for an empty or unusable native CA store.
pub const MISSING_NATIVE_TLS_ROOTS: &str = "upstream TLS unavailable: no usable native CA roots";

/// The HTTPS client used to forward to the upstream. Built once, cloned per
/// request (cheap: it wraps an Arc'd connection pool).
#[derive(Clone)]
pub struct UpstreamClient {
    inner: Client<hyper_rustls::HttpsConnector<HttpConnector>, Full<Bytes>>,
    unavailable_reason: Option<&'static str>,
}

impl UpstreamClient {
    pub fn unavailable_reason(&self) -> Option<&'static str> {
        self.unavailable_reason
    }

    pub async fn request(
        &self,
        request: Request<Full<Bytes>>,
    ) -> Result<Response<Incoming>, hyper_util::client::legacy::Error> {
        self.inner.request(request).await
    }
}

/// Build the rustls-backed client for upstream forwarding. Allows both `https`
/// (the real Anthropic path) and `http` (loopback mock upstreams in hermetic
/// tests); the real config always points at an `https` upstream.
pub fn build_upstream_client(upstream: &Upstream) -> UpstreamClient {
    build_upstream_client_with_root_loader(upstream, || {
        let native = rustls_native_certs::load_native_certs();
        let mut roots = rustls::RootCertStore::empty();
        roots.add_parsable_certificates(native.certs);
        roots
    })
}

/// Inject native root loading without changing the machine's trust store.
/// An empty store keeps the listener alive but blocks dispatch; substituting bundled
/// roots would silently change which certificate authorities the gateway trusts.
pub fn build_upstream_client_with_root_loader(
    upstream: &Upstream,
    load_roots: impl FnOnce() -> rustls::RootCertStore,
) -> UpstreamClient {
    let roots = if upstream.scheme == "http" {
        rustls::RootCertStore::empty()
    } else {
        load_roots()
    };
    let unavailable_reason =
        (upstream.scheme != "http" && roots.is_empty()).then_some(MISSING_NATIVE_TLS_ROOTS);
    let tls = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let https = hyper_rustls::HttpsConnectorBuilder::new()
        .with_tls_config(tls)
        .https_or_http()
        .enable_http1()
        .build();
    UpstreamClient {
        inner: Client::builder(TokioExecutor::new()).build(https),
        unavailable_reason,
    }
}

/// Shared per-proxy state handed to each connection.
#[derive(Clone)]
pub struct ProxyState {
    /// Owner-only credential and provider-observed session/launch bindings.
    pub plugin_auth: crate::plugin_auth::PluginAuth,
    pub upstream: Upstream,
    pub client: UpstreamClient,
    pub capture: CaptureSink,
    /// Gateway-owned authentication for module-launched Claude Code sessions.
    /// Empty unless credential substitution is explicitly enabled in module config;
    /// installation does not depend on the Magic Context transform being available.
    pub credentials:
        Arc<std::sync::RwLock<Option<Arc<crate::upstream_credential::GatewayCredentials>>>>,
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
    /// On a gateway that manages context such a request is refused, which leaves no trace
    /// in the per-turn decision record, so this count is the only sign that a session is
    /// running without the compaction hook. On a plain forwarder it is forwarded and
    /// counted the same way.
    pub compaction_seen: Arc<AtomicU64>,
    /// Summary requests recognised here, waiting for the turn that follows them.
    ///
    /// The request that replaces a conversation's history arrives AFTER the one asking
    /// for the summary, so the two halves are separate requests and only the second one
    /// reaches the transform. Noting the first here is what lets the second say whether a
    /// compaction caused it, rather than a rewind or a resumed session — a distinction
    /// that decides whether the earlier conversation's history is carried forward or
    /// deliberately left behind.
    ///
    /// The request path no longer records into it: a gateway that manages context refuses
    /// summary requests, so no replacement follows one, and a plain forwarder has no
    /// transform to consume a note. It therefore stays empty, and every replacement
    /// reports as unexplained, which is the safe direction.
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
    /// The Codex lane (see [`codex`]) for `/codex/` requests from harness-launched Codex
    /// sessions. With a `CodexRoute` installed, admitted requests are forwarded to the
    /// ChatGPT backend and nowhere else. While the slot is empty, which is the default,
    /// every `/codex/` request is refused with 503 and forwarded nowhere.
    pub codex: CodexRouteSlot,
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
    // The Codex lane is decided first and owns its whole prefix, so no later decision
    // can send a `/codex/` request to the Anthropic upstream.
    if codex::is_codex_path(req.uri().path()) {
        let outcome = codex::forward(req, &state).await;
        return forward_outcome(outcome, &state);
    }
    // Read refused uploads so the client receives the response, without consulting the
    // pipeline or writing any capture.
    if req.uri().path().starts_with("/thalamus/v1/")
        && !state.plugin_auth.accepts_secret(req.headers())
    {
        return plugin_unauthorized_after_body(req.into_body()).await;
    }
    if req.method() == hyper::Method::POST && req.uri().path() == COMPACTION_CUT_PATH {
        return compaction_cut(req, &state).await;
    }
    if req.method() == hyper::Method::POST {
        if let Some(endpoint) = SteerEndpoint::for_path(req.uri().path()) {
            return steers(endpoint, req, &state).await;
        }
    }
    if req.uri().path().starts_with("/thalamus/v1/") {
        return json_response(
            StatusCode::NOT_FOUND,
            serde_json::json!({ "error": "not found" }),
        );
    }
    let outcome = forward(req, &state).await;
    forward_outcome(outcome, &state)
}

/// The client's answer for a forwarding outcome: upstream failures are recorded and
/// become a 504 for a header timeout or a 502 otherwise.
fn forward_outcome(
    outcome: Result<Response<ProxyBody>, ForwardError>,
    state: &ProxyState,
) -> Response<ProxyBody> {
    match outcome {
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

/// The loopback endpoint the Thalamus plugin calls to collect the sends waiting for a
/// conversation. See [`crate::steer_ledger`].
pub const STEERS_TAKE_PATH: &str = "/thalamus/v1/steers/take";
/// The loopback endpoint the plugin reports a collected send's outcome to.
pub const STEERS_REPORT_PATH: &str = "/thalamus/v1/steers/report";
/// The loopback endpoint the plugin asks, after a restart, for the sends it collected and
/// never reported.
pub const STEERS_UNREPORTED_PATH: &str = "/thalamus/v1/steers/unreported";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SteerEndpoint {
    Take,
    Report,
    Unreported,
}

impl SteerEndpoint {
    fn for_path(path: &str) -> Option<Self> {
        match path {
            STEERS_TAKE_PATH => Some(SteerEndpoint::Take),
            STEERS_REPORT_PATH => Some(SteerEndpoint::Report),
            STEERS_UNREPORTED_PATH => Some(SteerEndpoint::Unreported),
            _ => None,
        }
    }
}

/// The conversation a take or an unreported query is about. `agent_id` null or absent is
/// the main conversation. `delivery` limits a take to one mode, so a step boundary can
/// take steers and leave queued sends for the end of the turn; absent takes both.
#[derive(Debug, serde::Deserialize)]
struct SteerConversationRequest {
    session_id: String,
    #[serde(default)]
    agent_id: Option<String>,
    #[serde(default)]
    delivery: Option<crate::steer_ledger::SendDelivery>,
}

#[derive(Debug, serde::Deserialize)]
struct SteerReportRequest {
    session_id: String,
    #[serde(default)]
    agent_id: Option<String>,
    send_id: String,
    outcome: serde_json::Value,
}

/// What the plugin says happened to a send it collected.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SteerOutcome {
    /// `{as: "step" | "turn", ref?}`: it reached the conversation.
    Delivered(crate::steer_ledger::DeliveredAs, Option<String>),
    /// `{as: "unknown"}`: the plugin cannot tell whether it did.
    Unknown,
    /// `{release: true}`: Claude Code refused it and stored nothing; hand it out again.
    Release,
}

fn parse_steer_outcome(outcome: &serde_json::Value) -> Result<SteerOutcome, String> {
    let unreadable = || format!("unreadable outcome {outcome}");
    let object = outcome.as_object().ok_or_else(unreadable)?;
    if object.get("release").is_some() {
        return if object.len() == 1 && object["release"] == serde_json::Value::Bool(true) {
            Ok(SteerOutcome::Release)
        } else {
            Err(unreadable())
        };
    }
    let row_ref = match object.get("ref") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(row_ref)) => Some(row_ref.clone()),
        Some(_) => return Err(unreadable()),
    };
    match object.get("as").and_then(serde_json::Value::as_str) {
        Some("step") => Ok(SteerOutcome::Delivered(
            crate::steer_ledger::DeliveredAs::Step,
            row_ref,
        )),
        Some("turn") => Ok(SteerOutcome::Delivered(
            crate::steer_ledger::DeliveredAs::Turn,
            row_ref,
        )),
        Some("unknown") if row_ref.is_none() => Ok(SteerOutcome::Unknown),
        _ => Err(unreadable()),
    }
}

fn json_response(status: StatusCode, body: serde_json::Value) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .header(HeaderName::from_static("content-type"), "application/json")
        .body(ProxyBody::Fixed(Full::new(Bytes::from(body.to_string()))))
        .expect("static steer response is always valid")
}

fn plugin_unauthorized() -> Response<ProxyBody> {
    json_response(
        StatusCode::UNAUTHORIZED,
        serde_json::json!({ "error": "unauthorized" }),
    )
}

async fn plugin_unauthorized_after_body(body: Incoming) -> Response<ProxyBody> {
    // Read errors must not reveal body-limit or timeout details to an unauthenticated caller.
    let _ = collect_request_body_with_limits(
        body,
        request_body_limit_bytes(),
        REQUEST_BODY_READ_TIMEOUT,
    )
    .await;
    plugin_unauthorized()
}

fn steer_bad_request(reason: String) -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::BAD_REQUEST)
        .header(HeaderName::from_static("content-type"), "text/plain")
        .body(ProxyBody::Fixed(Full::new(Bytes::from(format!(
            "thalamus could not read the steer request: {reason}"
        )))))
        .expect("static bad-request response is always valid")
}

/// The work one steer request asks of the ledger, read from its body before the ledger is
/// looked up so an unreadable body is a 400 whether or not steering is installed.
enum SteerCall {
    Take(SteerConversationRequest),
    Unreported(SteerConversationRequest),
    Report(SteerReportRequest, SteerOutcome),
}

/// Answer the Thalamus plugin's steer endpoints from the steer ledger.
///
/// Served here and never forwarded, like the compaction-cut endpoint. A take or an
/// unreported query answers `{steers: [{send_id, delivery, text}]}`; a report answers
/// `{ok: true}`, or a 409 with the reason when the ledger refuses it (which changes
/// nothing, so the plugin stops retrying it). A body the gateway cannot read is a 400, and
/// a gateway with no ledger installed answers 503 so the plugin keeps what it holds and
/// tries again later.
async fn steers(
    endpoint: SteerEndpoint,
    req: Request<Incoming>,
    state: &ProxyState,
) -> Response<ProxyBody> {
    use crate::steer_ledger::SteerLedgerError;
    let token = crate::identity::exact_instance_token_from_headers(
        header_pairs(req.headers())
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str())),
    );
    if token.is_none() {
        return plugin_unauthorized_after_body(req.into_body()).await;
    }
    let body = match collect_request_body_with_limits(
        req.into_body(),
        request_body_limit_bytes(),
        REQUEST_BODY_READ_TIMEOUT,
    )
    .await
    {
        Ok(body) => body,
        Err(err) => return rejected_request(err),
    };
    let call = match endpoint {
        SteerEndpoint::Take => serde_json::from_slice(&body)
            .map(SteerCall::Take)
            .map_err(|e| e.to_string()),
        SteerEndpoint::Unreported => serde_json::from_slice(&body)
            .map(SteerCall::Unreported)
            .map_err(|e| e.to_string()),
        SteerEndpoint::Report => serde_json::from_slice::<SteerReportRequest>(&body)
            .map_err(|e| e.to_string())
            .and_then(|report| {
                let outcome = parse_steer_outcome(&report.outcome)?;
                Ok(SteerCall::Report(report, outcome))
            }),
    };
    let call = match call {
        Ok(call) => call,
        Err(reason) => return steer_bad_request(reason),
    };
    let session = match &call {
        SteerCall::Take(request) | SteerCall::Unreported(request) => &request.session_id,
        SteerCall::Report(request, _) => &request.session_id,
    };
    if !state.plugin_auth.accepts_launch(session, token.as_deref()) {
        return plugin_unauthorized();
    }
    let ledger = state
        .pipeline
        .read()
        .ok()
        .and_then(|slot| slot.clone())
        .and_then(|pipeline| pipeline.steer_ledger());
    let Some(ledger) = ledger else {
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            serde_json::json!({ "error": "steering is not installed on this gateway" }),
        );
    };
    // The ledger is a SQLite store behind a mutex; its calls block, so they run off the
    // threads serving connections.
    let answer = tokio::task::spawn_blocking(move || match call {
        SteerCall::Take(request) => ledger
            .take(
                &request.session_id,
                request.agent_id.as_deref(),
                request.delivery,
            )
            .map(|steers| serde_json::json!({ "steers": steers })),
        SteerCall::Unreported(request) => ledger
            .unreported(&request.session_id, request.agent_id.as_deref())
            .map(|steers| serde_json::json!({ "steers": steers }))
            .map_err(SteerLedgerError::Store),
        SteerCall::Report(report, outcome) => {
            let (session, agent, send_id) = (
                report.session_id.as_str(),
                report.agent_id.as_deref(),
                report.send_id.as_str(),
            );
            match outcome {
                SteerOutcome::Delivered(delivered_as, row_ref) => ledger.report_delivered(
                    session,
                    agent,
                    send_id,
                    delivered_as,
                    row_ref.as_deref(),
                ),
                SteerOutcome::Unknown => ledger.report_unknown(session, agent, send_id),
                SteerOutcome::Release => ledger.release(session, agent, send_id),
            }
            .map(|()| serde_json::json!({ "ok": true }))
        }
    })
    .await;
    match answer {
        Ok(Ok(body)) => json_response(StatusCode::OK, body),
        Ok(Err(SteerLedgerError::Refused(refusal))) => json_response(
            StatusCode::CONFLICT,
            serde_json::json!({ "ok": false, "reason": refusal.to_string() }),
        ),
        Ok(Err(SteerLedgerError::Store(error))) => json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            serde_json::json!({ "error": format!("steer ledger store: {error:?}") }),
        ),
        Err(join) => json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            serde_json::json!({ "error": format!("steer ledger call failed: {join}") }),
        ),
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

/// The loopback endpoint the paired Claude Code compaction hook calls.
pub const COMPACTION_CUT_PATH: &str = "/thalamus/v1/compaction-cut";

/// Answer the compaction hook with Magic Context's exact replacement, or decline.
///
/// Served here and never forwarded. The dispatcher authenticates the owner-only plugin
/// credential before this handler binds the body to the recorded conversation.
/// Every answer the hook can act on is a 200 with a JSON body. A
/// body it cannot read is a 400, which the hook treats like any failure: it skips the
/// compaction and keeps the host's history.
async fn compaction_cut(req: Request<Incoming>, state: &ProxyState) -> Response<ProxyBody> {
    let body = match collect_request_body_with_limits(
        req.into_body(),
        request_body_limit_bytes(),
        REQUEST_BODY_READ_TIMEOUT,
    )
    .await
    {
        Ok(body) => body,
        Err(err) => return rejected_request(err),
    };
    let request: crate::hook_cut::CutRequest = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(error) => {
            return Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .header(HeaderName::from_static("content-type"), "text/plain")
                .body(ProxyBody::Fixed(Full::new(Bytes::from(format!(
                    "thalamus could not read the compaction-cut request: {error}"
                )))))
                .expect("static bad-request response is always valid")
        }
    };
    let endpoint = state
        .pipeline
        .read()
        .ok()
        .and_then(|slot| slot.clone())
        .and_then(|pipeline| pipeline.compaction_cut());
    let session_id = request.session_id.clone();
    let agent_class = if request.agent_id.is_some() {
        "subagent"
    } else {
        "parent"
    };
    let nmsgs = request.messages.len();
    let system_count = request
        .messages
        .iter()
        .filter(|m| m.role == "system")
        .count();
    let start = std::time::Instant::now();
    let (answer, timing) = crate::decision_log::timing::capture(async {
        crate::decision_log::timing::activate();
        match endpoint {
            Some(endpoint) => endpoint.cut(request).await,
            None => crate::hook_cut::CutResponse::decline(
                "context management is not installed on this gateway",
            ),
        }
    })
    .await;
    let (outcome, reason) = match &answer {
        crate::hook_cut::CutResponse::Replacement { .. } => ("native_cut_applied", None),
        crate::hook_cut::CutResponse::Decline { decline } => {
            ("native_cut_declined", Some(decline.clone()))
        }
    };
    state.decision_log.record(DecisionRow {
        ts_ms: now_ms(),
        exchange_id: 0,
        session_id: session_id.clone(),
        resolved_key: session_id,
        agent_class,
        nmsgs,
        role_system_count: system_count,
        fill_total: None,
        fill_limit: None,
        fill_pct: None,
        outcome,
        reason,
        wall_ms: start.elapsed().as_millis() as u64,
        step_timing: timing,
        consecutive_degrades: 0,
        dropped_rows: state.decision_log.dropped_rows(),
    });
    let body = serde_json::to_vec(&answer)
        .unwrap_or_else(|_| br#"{"decline":"the gateway could not encode its answer"}"#.to_vec());
    Response::builder()
        .status(StatusCode::OK)
        .header(HeaderName::from_static("content-type"), "application/json")
        .body(ProxyBody::Fixed(Full::new(Bytes::from(body))))
        .expect("static compaction-cut response is always valid")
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

async fn forward(
    req: Request<Incoming>,
    state: &ProxyState,
) -> Result<Response<ProxyBody>, ForwardError> {
    let request_stamp = state.ingress_allocator.allocate();
    let (parts, body) = req.into_parts();
    // Read even a refused upload before returning its response. Dropping Incoming
    // with unread TCP data can reset the connection and hide the refusal from the
    // client. The same size cap and total read timeout bound every upload.
    let body_bytes = collect_request_body_with_limits(
        body,
        request_body_limit_bytes(),
        REQUEST_BODY_READ_TIMEOUT,
    )
    .await
    .map_err(|err| ForwardError::Local(Box::new(rejected_request(err))))?;

    if let Some(reason) = state.client.unavailable_reason() {
        return Ok(overloaded_response(format!(
            "This turn was not sent. Retry later. ({reason})"
        )));
    }
    let credentials = state.credentials.read().ok().and_then(|slot| slot.clone());
    let registered = if let Some(credentials) = &credentials {
        match credentials.registry.await_admission(&parts.headers).await {
            Ok(registered) => registered,
            Err(error) => return Ok(credential_refused(error)),
        }
    } else {
        if crate::upstream_credential::has_harness_dummy(&parts.headers) {
            return Ok(credential_refused(
                crate::upstream_credential::CredentialError::DummyWithoutRegistration,
            ));
        }
        false
    };
    // Select before write_request and retain this sink through retries and streaming.
    // Registered responses can echo provider secrets in either headers or bodies.
    let capture = if registered {
        CaptureSink::disabled()
    } else {
        state.capture.clone()
    };
    let exchange_id = capture.next_exchange();
    let method = parts.method.clone();
    let path = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| parts.uri.path().to_string());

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
        capture.write_request(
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
    let request_identity = match messages_body.as_ref().and_then(|body_json| {
        extract_identity(
            req_headers.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            body_json,
        )
    }) {
        // The one place the gateway turns the working-directory directive into the root
        // it keys sessions by: the daemon's canonical spelling, the same one every Magic
        // Context bind carries.
        Some(identity) => Some(
            identity
                .canonicalize_project_root(crate::identity::ProjectRootCanonicalizer::shared())
                .await,
        ),
        None => None,
    };
    if let (Some(identity), Some(token)) = (&request_identity, &exact_instance_token) {
        if matches!(identity.agent, crate::identity::AgentClass::Parent) {
            state
                .plugin_auth
                .observe_parent(&identity.session_id, token, now_ms());
        }
    }
    // The head conversation and its subagents share one MCP connection, so a tool call
    // reaching a module cannot say which of them made it. The response to this request
    // can: every tool call it asks for belongs to this request's conversation. The tee
    // records those ids so `session.resolve` can bind each call to its conversation.
    let tool_use_recorder = match (
        &state.instance_map,
        &exact_instance_token,
        &request_identity,
    ) {
        (Some(map), Some(token), Some(identity)) => crate::identity::conversation_session(
            &identity.session_id,
            &identity.agent,
        )
        .map(|session| {
            map.tool_use_recorder(token, &session, i64::try_from(now_ms()).unwrap_or(i64::MAX))
        }),
        _ => None,
    };
    let is_summary_request = messages_body
        .as_ref()
        .is_some_and(crate::compaction::is_compaction_request);
    // A wrapper token identifies traffic launched for context management. Requiring a
    // valid session and at least two wire messages separates conversation turns from
    // one-message title/liveness side requests without guessing from model names or text.
    let is_managed_conversation_turn = exact_instance_token.is_some()
        && request_identity.is_some()
        && messages_body.as_ref().is_some_and(|body_json| {
            body_json
                .get("messages")
                .and_then(serde_json::Value::as_array)
                .is_some_and(|messages| messages.len() >= 2)
        })
        && !is_summary_request;

    // A configured or installed context manager owns the history even when this
    // request has no usable project scope. A native summary would discard that
    // history without the paired hook's exact replacement, so refuse before any
    // identity or transform work and let the harness keep its transcript.
    if is_summary_request && (state.transform_required || pipeline.is_some()) {
        state.compaction_seen.fetch_add(1, Ordering::Relaxed);
        if let Some(pipeline) = pipeline.as_ref() {
            pipeline.stats().record_refusal();
        }
        let managed = request_identity.as_ref().is_some_and(|id| {
            matches!(id.project_root, ProjectScope::Root(_)) && id.agent.is_compactable()
        });
        if let Some(refusal) = crate::hook_cut::managed_summary_refusal(managed, true) {
            return Ok(managed_summary_refused(refusal.code));
        }
        return Ok(summary_refused());
    }

    // A turn that carried a working-directory directive whose root could not be
    // canonicalized (a stalled filesystem or a path with no canonical form) is a real
    // conversation turn. It has no root the session can be keyed under, so it cannot be
    // managed, and forwarding it raw would send the provider a conversation without its
    // context management. It is refused with the retryable 503 instead: the client
    // retries, and by then the resolution has usually finished and filled the cache.
    //
    // Refused whenever context management applies to it: a token-launched turn on any
    // gateway (as the missing-scope refusal below does), and any compactable turn on a
    // gateway that manages context. A plain forwarder keeps forwarding untokened turns,
    // since it would forward them raw with a resolved root too.
    let unresolved = request_identity
        .as_ref()
        .and_then(|identity| match identity.project_root {
            ProjectScope::Unresolved(reason) => Some((identity, reason)),
            ProjectScope::Absent | ProjectScope::Root(_) => None,
        });
    if let Some((identity, reason)) = unresolved {
        let managing = state.transform_required || pipeline.is_some();
        if is_managed_conversation_turn || (managing && identity.agent.is_compactable()) {
            let reason = format!("project root unresolved: {}", reason.as_str());
            tracing::warn!(target: "thalamus.proxy",
                agent = agent_class_label(&identity.agent),
                managed_launch = is_managed_conversation_turn,
                "refused a turn: {reason}");
            if let Some(pipeline) = pipeline.as_ref() {
                pipeline.stats().record_unavailable_before_plan(&reason);
            }
            if let Ok(mut sink) = state.failure.lock() {
                sink.fail(format!("refused a turn: {reason}"));
            }
            return Ok(transform_unavailable(&reason));
        }
    }

    // A managed turn with no unambiguous native system scope cannot be routed safely.
    // Forwarding it raw would also skip lineage resolution and instance-map publication,
    // making the wrapper's session.resolve fail even though the turn reached the gateway.
    // An unresolved root was refused above with its own reason; matching every scope
    // that is not a root keeps this refusal standing even if that one is reordered.
    if is_managed_conversation_turn
        && request_identity
            .as_ref()
            .is_some_and(|identity| !matches!(identity.project_root, ProjectScope::Root(_)))
    {
        if request_identity
            .as_ref()
            .is_some_and(|identity| matches!(&identity.agent, AgentClass::Subagent(_)))
        {
            state.subagent_parse_miss.fetch_add(1, Ordering::Relaxed);
        }
        if let Ok(mut sink) = state.failure.lock() {
            sink.fail("refused a managed turn: project scope missing or ambiguous".to_string());
        }
        return Ok(transform_unavailable("project scope missing or ambiguous"));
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
    // Scoped to what context management would actually have handled. A summary request
    // was refused above; single-message side requests and untrusted agents are outside
    // this pipeline guard, and anything outside the Messages API was never in scope. A
    // turn whose directive's root is unresolved counts as a turn here, not as a side
    // request; the refusal above already caught it, and this keeps it caught.
    if pipeline.is_none() && state.transform_required && messages_body.is_some() {
        let is_turn = request_identity.as_ref().is_some_and(|id| {
            !matches!(id.project_root, ProjectScope::Absent) && id.agent.is_compactable()
        });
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
            // A summary request never gets here: it was refused above, before identity.
            // It is therefore never noted as explaining the replacement that follows it,
            // which is right, because a refused summary replaces nothing; a note left
            // behind would misdescribe a later `/clear` as a compaction.
            if let Some(identity) = request_identity.as_ref() {
                let reduce_surface = classify_ctx_reduce_tool(body_json);
                if !pipeline.owns_guidance()
                    && state.reduce_stats.record_tool_surface(reduce_surface)
                {
                    // Inspect every matching declaration, including duplicates, but never
                    // log schema values: descriptions may contain private context.
                    let schema_keys: Vec<_> = body_json["tools"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|tool| {
                            tool["name"].as_str() == Some(crate::tool_surface::CTX_REDUCE_TOOL_NAME)
                        })
                        .map(|tool| {
                            let schema = &tool["input_schema"];
                            let keys = |value: &serde_json::Value| -> Vec<String> {
                                value
                                    .as_object()
                                    .map(|obj| obj.keys().cloned().collect())
                                    .unwrap_or_default()
                            };
                            (keys(schema), keys(&schema["properties"]["drop"]))
                        })
                        .collect();
                    tracing::warn!(target: "thalamus.reduce", ?schema_keys,
                        "reduce tool refused: schema top-level and drop keys; context reduction is off");
                }
                let request_reduce_tool_name = match reduce_surface {
                    ReduceToolSurface::Authorized(name) => Some(name),
                    ReduceToolSurface::Absent | ReduceToolSurface::Unauthorized => None,
                };
                // Forward raw (no compaction) when the request is not a compaction
                // candidate: a sub-request without a directive (e.g. title-gen), or
                // an `Untrusted` agent classification (a subagent-marked turn whose id
                // we cannot trust — it must never key onto the parent lineage). A
                // compactable turn whose root is unresolved never gets here: it was
                // refused before the pipeline, because a pipeline is installed.
                // Drift tripwire for a subagent outside the wrapper-managed refusal above:
                // if its working directory could not be parsed, count the raw bypass so the
                // miss remains observable (never a parent — see `subagent_parse_miss`).
                if matches!(identity.project_root, ProjectScope::Absent)
                    && matches!(&identity.agent, AgentClass::Subagent(_))
                {
                    state.subagent_parse_miss.fetch_add(1, Ordering::Relaxed);
                }
                // Advertising ctx_reduce promises a usable reduction tool. Without
                // full guidance, the transform would call that tool inactive even
                // though the request still exposes it to the model. Configured
                // gateways refuse rather than send that inconsistent request raw.
                let can_append_guidance = crate::guidance::has_appendable_system(&body_bytes);
                let guidance = if pipeline.owns_guidance() {
                    None
                } else {
                    state.guidance.read().ok().and_then(|slot| slot.clone())
                };
                if let Some(provider) = guidance {
                    no_reduce_guidance = provider
                        .resolve_guidance(
                            &identity.session_id,
                            identity.project_root.root(),
                            crate::GuidanceVariant::NoReduce,
                        )
                        .await;
                    if request_reduce_tool_name.is_some() && can_append_guidance {
                        requested_full_guidance = provider
                            .resolve_guidance(
                                &identity.session_id,
                                identity.project_root.root(),
                                crate::GuidanceVariant::Full,
                            )
                            .await;
                    }
                }
                primary_guidance = no_reduce_guidance.clone();
                let transform_surface_ready = pipeline.owns_guidance()
                    || reduce_surface_transform_ready(
                        request_reduce_tool_name.is_some(),
                        can_append_guidance,
                        &requested_full_guidance,
                    );
                if state.transform_required
                    && matches!(identity.project_root, ProjectScope::Root(_))
                    && identity.agent.is_compactable()
                    && !transform_surface_ready
                {
                    let reason = "guidance unavailable for the advertised ctx_reduce surface";
                    pipeline.stats().record_guidance_unavailable(reason);
                    if let Ok(mut sink) = state.failure.lock() {
                        sink.fail(format!("refused turn: {reason}"));
                    }
                    return Ok(transform_unavailable(reason));
                }
                let requested_guidance = if request_reduce_tool_name.is_some() {
                    &requested_full_guidance
                } else {
                    &no_reduce_guidance
                };

                if matches!(identity.project_root, ProjectScope::Root(_))
                    && identity.agent.is_compactable()
                    && transform_surface_ready
                {
                    // The transform resolves the conversation lineage and reads the
                    // token-pressure signal under that key itself (a subagent and a
                    // post-`/clear` lineage each read their OWN fill), so usage is no
                    // longer looked up here.
                    let plan_start = std::time::Instant::now();
                    let (mut plan, step_timing) = crate::decision_log::timing::capture(
                        pipeline.plan(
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
                        ),
                    )
                    .await;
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
                            step_timing,
                            consecutive_degrades,
                            dropped_rows: state.decision_log.dropped_rows(),
                        });
                    }

                    // A user configuration refusal is logged and counted, but does not
                    // change gateway health or the failure sink: the peer answered correctly.
                    if let Some((_, message)) = &plan.peer_refusal {
                        return Ok(peer_refused_response(message));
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
                        return Ok(match &plan.unavailable_message {
                            Some(message) => overloaded_response(message.clone()),
                            None => transform_unavailable(plan.outcome_label),
                        });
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
    // On models that bind signed thinking to its prefix, a managed turn replaying such
    // thinking asks the provider to drop blocks whose prefix changed rather than refuse
    // the request: this gateway's rewrites are exactly such a change. The body member
    // and its `anthropic-beta` token are applied together or not at all. Only turns the
    // transform handled qualify; side requests and anything forwarded without rewriting
    // never reach here with a plan.
    let mut anthropic_beta_override: Option<HeaderValue> = None;
    let binding_candidate = is_managed_conversation_turn
        && forward_plan.is_some()
        && messages_body
            .as_ref()
            .and_then(|body_json| body_json.get("model"))
            .and_then(serde_json::Value::as_str)
            .is_some_and(crate::thinking_binding::is_prefix_bound_thinking_model);
    if binding_candidate {
        let stats = pipeline.as_ref().map(|pipeline| pipeline.stats());
        let betas: Result<Vec<&str>, _> = parts
            .headers
            .get_all("anthropic-beta")
            .iter()
            .map(HeaderValue::to_str)
            .collect();
        let control = match betas {
            Ok(betas) => {
                crate::thinking_binding::plan_thinking_binding_control(&forward_bytes, &betas)
            }
            Err(_) => crate::thinking_binding::BindingControl::Failed(
                "an anthropic-beta header value is not visible ASCII".to_string(),
            ),
        };
        // A header value that cannot be built turns the whole control into a failure, so
        // the body is never changed without the header that makes it legal.
        let control = match control {
            crate::thinking_binding::BindingControl::Set {
                body,
                anthropic_beta: Some(beta),
            } => match HeaderValue::from_str(&beta) {
                Ok(value) => {
                    anthropic_beta_override = Some(value);
                    crate::thinking_binding::BindingControl::Set {
                        body,
                        anthropic_beta: Some(beta),
                    }
                }
                Err(error) => crate::thinking_binding::BindingControl::Failed(format!(
                    "the merged anthropic-beta value is not a valid header: {error}"
                )),
            },
            other => other,
        };
        match control {
            crate::thinking_binding::BindingControl::NotApplicable => {}
            crate::thinking_binding::BindingControl::Preserved => {
                if let Some(stats) = stats.as_ref() {
                    stats.record_binding_controls_preserved();
                }
            }
            crate::thinking_binding::BindingControl::Set { body, .. } => {
                tracing::debug!(
                    target: "thalamus.proxy",
                    added_bytes = body.len() - forward_bytes.len(),
                    header_changed = anthropic_beta_override.is_some(),
                    "set thinking block_binding drop_block on a managed turn"
                );
                forward_bytes = Bytes::from(body);
                if let Some(stats) = stats.as_ref() {
                    stats.record_binding_controls_set();
                }
            }
            crate::thinking_binding::BindingControl::Failed(reason) => {
                tracing::debug!(
                    target: "thalamus.proxy",
                    "thinking block_binding control not applied: {reason}"
                );
                if let Some(stats) = stats.as_ref() {
                    stats.record_binding_controls_failed();
                }
            }
        }
    }
    // A transform with durable publication state records the exact final bytes before
    // they leave. If it cannot, the turn is refused here: nothing has been sent, and a
    // send it could not record could never be reconciled or acknowledged.
    let dispatch_observer = forward_plan
        .as_mut()
        .and_then(ForwardPlan::take_dispatch_observer);
    let mut completion = forward_plan.as_mut().and_then(|plan| {
        let key = plan
            .resolved_scope_key
            .as_ref()
            .unwrap_or(&plan.scope_key)
            .clone();
        plan.take_completion()
            .map(|inner| DetectedCompletion::wrap(inner, key))
    });
    let delivery_observed = dispatch_observer.is_some();
    if let Some(observer) = dispatch_observer.as_ref() {
        if let Err(reason) = observer.0.before_dispatch(&forward_bytes) {
            if let Some(pipeline) = pipeline.as_ref() {
                pipeline.stats().record_refusal();
            }
            if let Ok(mut sink) = state.failure.lock() {
                sink.fail(format!("refused turn: publication intent: {reason}"));
            }
            return Ok(transform_unavailable(
                "publication intent could not be recorded",
            ));
        }
    }
    // Build the upstream request: forward body (raw or transformed), headers minus
    // hop-by-hop, Host recomputed for the upstream. Content-Length is restated from
    // the exact bytes we send (a transform changes the length).
    // RFC 9110 §7.6.1: headers named in the `Connection` header are themselves
    // hop-by-hop and must not be forwarded, on top of the fixed hop-by-hop set.
    let connection_nominated = connection_nominated_headers(&parts.headers);
    let mut credential_request = if registered {
        use crate::upstream_credential::{InstanceRegistry, OutboundRequest, RequestPlan};
        let beta = anthropic_beta_override
            .as_ref()
            .and_then(|value| value.to_str().ok());
        let additional: Vec<_> = beta.into_iter().collect();
        match credentials
            .as_ref()
            .expect("registered boundary")
            .registry
            .prepare(OutboundRequest {
                headers: &parts.headers,
                path: &path,
                body: &forward_bytes,
                additional_betas: &additional,
            })
            .await
        {
            RequestPlan::Registered(request) => Some(request),
            RequestPlan::Refused(error) => return Ok(credential_refused(error)),
            RequestPlan::Passthrough(_) => {
                return Ok(credential_refused(
                    crate::upstream_credential::CredentialError::IdentityMismatch,
                ))
            }
        }
    } else {
        None
    };
    let mut credential_dispatch = if let Some(request) = &credential_request {
        let model = messages_body
            .as_ref()
            .and_then(|body| body.get("model"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        match credentials
            .as_ref()
            .expect("registered boundary")
            .dispatch
            .admit(request.binding(), model, forward_bytes.len() as u64)
            .await
        {
            Ok(dispatch) => Some(dispatch),
            Err(error) => return Ok(credential_refused(error)),
        }
    } else {
        None
    };
    let build_upstream = |body: Bytes,
                          registered: Option<&crate::upstream_credential::RegisteredRequest>|
     -> Result<Request<Full<Bytes>>, ForwardError> {
        // Capture the exact bytes going upstream (post-transform, post-guidance) when
        // capture is enabled — the only on-disk view of the outbound wire.
        //
        // One send per turn: a body the provider rejects is no longer re-sent, so this
        // runs once and the file keeps its ordinary name. What marks a rejected body is
        // written where the refusal is decided, since only there is the verdict known.
        if let Some(id) = exchange_id {
            capture.write_forwarded(id, &body);
        }
        let mut builder = Request::builder().method(method.clone()).uri(format!(
            "{}://{}{}",
            state.upstream.scheme, state.upstream.host, path
        ));
        let headers = match registered {
            Some(request) => request
                .headers()
                .map_err(|error| ForwardError::Local(Box::new(credential_refused(error))))?,
            None => &parts.headers,
        };
        for (name, value) in headers.iter() {
            if registered.is_none()
                && should_strip_request_header(name.as_str(), &connection_nominated)
            {
                continue;
            }
            // A replacement value covers every `anthropic-beta` line the client sent.
            if registered.is_none()
                && anthropic_beta_override.is_some()
                && name.as_str().eq_ignore_ascii_case("anthropic-beta")
            {
                continue;
            }
            // A replacement value covers every `anthropic-beta` line the client sent.
            if anthropic_beta_override.is_some()
                && name.as_str().eq_ignore_ascii_case("anthropic-beta")
            {
                continue;
            }
            builder = builder.header(name, value);
        }
        if let Some(beta) = anthropic_beta_override
            .as_ref()
            .filter(|_| registered.is_none())
        {
            builder = builder.header("anthropic-beta", beta.clone());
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
    let timeout =
        upstream_response_header_timeout().min(first_byte_remaining(request_stamp.as_ref()));
    if timeout.is_zero() {
        return Err(ForwardError::Upstream(
            "request first-byte deadline exhausted".into(),
        ));
    }
    // Which body reached the provider, in bytes. One send per turn now that a refused
    // rewrite is not re-sent, so this always describes the bytes a later token estimate
    // is anchored on.
    let counted_request_bytes = crate::counted_request_bytes(&forward_bytes);
    let mut upstream_resp = match tokio::time::timeout(
        timeout,
        state.client.request(build_upstream(
            forward_bytes.clone(),
            credential_request.as_ref(),
        )?),
    )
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
    if let Some(completion) = completion.as_mut() {
        completion.0.after_headers(
            upstream_resp.status().as_u16(),
            &header_pairs(upstream_resp.headers()),
        );
    }
    if let Some(dispatch) = credential_dispatch.as_mut() {
        dispatch.observe(upstream_resp.status().as_u16(), upstream_resp.headers());
    }
    if upstream_resp.status() == StatusCode::UNAUTHORIZED {
        if let Some(request) = credential_request.as_mut() {
            let registry = &credentials.as_ref().expect("registered boundary").registry;
            if let Err(error) = registry
                .reread_after_401(request, &path, &forward_bytes)
                .await
            {
                return Ok(credential_refused(error));
            }
            // The retry uses identical validated body bytes and the same fenced account.
            upstream_resp = match tokio::time::timeout(
                timeout,
                state
                    .client
                    .request(build_upstream(forward_bytes.clone(), Some(request))?),
            )
            .await
            {
                Ok(Ok(response)) => response,
                Ok(Err(error)) => {
                    return Err(ForwardError::Upstream(format!(
                        "upstream request to {}: {error}",
                        state.upstream.host
                    )))
                }
                Err(_) => {
                    return Err(ForwardError::Upstream(format!(
                        "upstream response headers timed out after {}s waiting on {}",
                        timeout.as_secs(),
                        state.upstream.host
                    )))
                }
            };
            if let Some(completion) = completion.as_mut() {
                completion.0.after_headers(
                    upstream_resp.status().as_u16(),
                    &header_pairs(upstream_resp.headers()),
                );
            }
            if let Some(dispatch) = credential_dispatch.as_mut() {
                dispatch.observe(upstream_resp.status().as_u16(), upstream_resp.headers());
            }
            if upstream_resp.status() == StatusCode::UNAUTHORIZED {
                let error = registry
                    .reread_after_401(request, &path, &forward_bytes)
                    .await
                    .err()
                    .unwrap_or(crate::upstream_credential::CredentialError::AuthRetryExhausted);
                return Ok(credential_refused(error));
            }
        }
    }

    let accepted_plan = forward_plan.as_ref();
    let status = upstream_resp.status().as_u16();
    // Headers arrived, so the request reached the provider. The observer records that
    // dispatch and records the context-pressure notice as delivered only for a 2xx.
    // It holds the conversation lineage's lock through the send; dropping it releases
    // the next turn or compaction hook waiting on that lineage.
    let error_body_observer = dispatch_observer
        .as_ref()
        .and_then(|observer| observer.0.error_body_observer());
    let records_usage = dispatch_observer
        .as_ref()
        .is_none_or(|observer| observer.0.records_usage());
    if let Some(observer) = dispatch_observer {
        observer.0.after_headers(status);
        drop(observer);
    }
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
            capture.mark_forwarded_rejected(id, status);
        }
        if let Ok(mut sink) = state.failure.lock() {
            sink.fail(format!(
                "upstream rejected rewritten body with {status}; refused the turn"
            ));
        }
        if capture.is_enabled() || error_body_observer.is_some() {
            // Claude still receives the same 503, but diagnostics need the provider's
            // actual error. TeeBody retains bounded raw response bytes and uses the
            // private capture writer. Do not record usage or enqueue ctx_reduce calls
            // from a rejected reply, and bound the diagnostic read's time as well.
            let (parts, body) = upstream_resp.into_parts();
            let headers = header_pairs_for_capture(&parts.headers);
            let mut tee = TeeBody::new(
                body,
                capture,
                exchange_id,
                status,
                headers,
                ResponseRecords {
                    usage: None,
                    reduce: None,
                    lineage: None,
                    completion: None,
                },
            );
            tee.error_body_observer = error_body_observer;
            let cap = if tee.capture.is_enabled() {
                TEE_ACCUMULATE_CAP
            } else {
                ERROR_BODY_CAP
            };
            let read_timeout =
                Duration::from_secs(180).min(first_byte_remaining(request_stamp.as_ref()));
            let _ = tokio::time::timeout(read_timeout, async {
                while let Some(Ok(_)) = tee.frame().await {
                    if tee.body_len >= cap {
                        break;
                    }
                }
            })
            .await;
            // TeeBody::drop writes the retained response bytes and status even when
            // the diagnostic read stopped at the byte cap, failed, or timed out.
            drop(tee);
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

    // A 2xx response header is the line at which the provider accepted the request.
    // A transport error or any 4xx/5xx (529 included) means the model never read it, so
    // leave the notice pending to be re-served on retry. Reporting delivery on a refused
    // pass stops re-serving the notice and is the only way it can be lost.
    if (200..300).contains(&status) {
        if let Some(plan) = forward_plan.as_ref().filter(|_| !delivery_observed) {
            if let (Some(directive), Some(key)) = (
                plan.channel2_directive.as_ref(),
                plan.resolved_scope_key.as_ref(),
            ) {
                state
                    .channel2_ledger
                    .record_delivered(key, &directive.directive_id);
            }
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
    let usage_record = state
        .usage_store
        .as_ref()
        .filter(|_| records_usage)
        .and_then(|store| {
            forward_plan.as_ref().and_then(|plan| {
                let resolved_key = plan.resolved_scope_key.as_ref()?;
                let lineage = plan.lineage_request()?;
                Some(UsageRecord {
                    store: store.clone(),
                    scope_key: resolved_key.clone(),
                    context_limit: request_context_limit,
                    sequence: lineage.sequence(),
                    idle_at_begin: lineage.ticket().idle_at_begin,
                    counted_bytes: counted_request_bytes,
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
        plan.response_reduce_sink
            .as_ref()
            .map(|sink| Arc::clone(&sink.0))
            .or_else(|| state.reduce_sink.read().ok().and_then(|slot| slot.clone()))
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
    let tee = TeeBody::new(
        resp_body,
        capture,
        exchange_id,
        resp_parts.status.as_u16(),
        resp_headers,
        ResponseRecords {
            usage: usage_record,
            reduce: reduce_record,
            lineage: lineage_request,
            completion,
        },
    );
    let mut tee = tee;
    tee.error_body_observer = error_body_observer.filter(|_| !(200..300).contains(&status));
    tee.credential_request = credential_request;
    tee.credential_dispatch = credential_dispatch;
    if let Some(recorder) = tool_use_recorder {
        tee.record_tool_uses(recorder);
    }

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
            | "x-thalamus-plugin-secret"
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

fn credential_refused(error: crate::upstream_credential::CredentialError) -> Response<ProxyBody> {
    overloaded_response(format!(
        "This turn was not sent. Retry later. ({})",
        error.public_reason()
    ))
}

/// Serve a terminal configuration refusal without changing the peer's message.
fn peer_refused_response(message: &str) -> Response<ProxyBody> {
    let body = serde_json::json!({
        "type": "error",
        "error": { "type": "invalid_request_error", "message": message },
    })
    .to_string();
    Response::builder()
        .status(StatusCode::BAD_REQUEST)
        .header(HeaderName::from_static("content-type"), "application/json")
        .body(ProxyBody::Fixed(Full::new(Bytes::from(body))))
        .expect("static peer-refusal response is always valid")
}
/// Refuse a managed conversation's native summary request (retryable 503). The code
/// names the missing piece so an operator can tell it from a transform outage.
fn managed_summary_refused(code: &str) -> Response<ProxyBody> {
    overloaded_response(format!(
        "This conversation's context is managed, so Claude Code's own summary was not sent; \
         compaction needs the Thalamus compaction hook. ({code})"
    ))
}

/// Refuse a request in which Claude Code asks the provider to summarise the conversation.
///
/// Return a retryable overload response so Claude Code reports a failed compaction and
/// keeps its whole history rather than treating the session as broken.
fn summary_refused() -> Response<ProxyBody> {
    overloaded_response(
        "This Claude Code session is running without the Thalamus compaction hook, so its \
         compaction request was not sent. Compaction needs the hook; the conversation is \
         unchanged."
            .to_string(),
    )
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

/// The response body type the proxy returns: either a streaming tee of the
/// upstream body, or a fixed error body.
pub enum ProxyBody {
    Tee(Box<TeeBody<Incoming>>),
    Fixed(Full<Bytes>),
    /// A Codex-lane response, streamed without a capture tee.
    Codex(Box<codex::CodexBody>),
}

impl Body for ProxyBody {
    type Data = Bytes;
    type Error = String;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        // Safety-free projection: both variants are Unpin (Incoming and Full are
        // Unpin), so we can match on the mutable reference directly.
        match self.get_mut() {
            ProxyBody::Tee(tee) => Pin::new(tee.as_mut()).poll_frame(cx),
            ProxyBody::Codex(body) => Pin::new(body.as_mut()).poll_frame(cx),
            ProxyBody::Fixed(full) => Pin::new(full)
                .poll_frame(cx)
                .map_err(|never| match never {}),
        }
    }
}

/// The cap on the in-RAM verbatim copy the tee retains (16 MiB). The tee streams
/// every byte to the client untouched; this only bounds the side copy kept for the
/// disk capture and complete response-tool parsing, so a pathological or hostile
/// upstream (a gzip bomb, an endless body) cannot OOM the proxy.
/// Only the diagnostic capture of an unusually large body is truncated (its true length
/// is still recorded).
const TEE_ACCUMULATE_CAP: usize = 16 * 1024 * 1024;
const TOOL_USE_JSON_BUFFER_CAP: usize = 1024 * 1024;
/// Maximum bytes delivered in one response frame slice.
const DELIVERY_FRAME_SLICE_BYTES: usize = 4 * 1024;
/// Delivered bytes allowed before forcing a cooperative scheduler turn.
const DELIVERY_BUDGET_BYTES: usize = 64 * 1024;

/// Keep log inputs explicit so tests can verify privacy without scoped tracing state.
trait CompletionFailureReporter: Send + Sync {
    fn report(&self, lineage_key: &str, reason: &str);
}

struct TracingCompletionFailureReporter;

impl CompletionFailureReporter for TracingCompletionFailureReporter {
    fn report(&self, lineage_key: &str, reason: &str) {
        tracing::warn!(target: "thalamus.proxy", lineage_key = %lineage_key,
            reason, "unclean provider completion");
    }
}

/// Own the semantic decision beside the durable writer, including pre-header drops.
/// Keeping this independent of capture lets a large stream complete without retaining it.
struct DetectedCompletion {
    inner: crate::transform::CompletionHandle,
    lineage_key: String,
    failure_reporter: Arc<dyn CompletionFailureReporter>,
    detector: Option<ResponseDetector>,
    finished: bool,
    result: Option<Result<(), CompletionUncleanReason>>,
}

/// Attach the proxy's streaming completion classifier to a durable observer.
/// The observer receives the same reason the proxy logs, without decoding the body again.
pub fn observe_completion(
    inner: crate::transform::CompletionHandle,
    lineage_key: String,
) -> crate::transform::CompletionHandle {
    DetectedCompletion::wrap(inner, lineage_key)
}

/// Classify a completion abandoned before the proxy attached its body detector.
/// This also covers an observer dropped on a pre-dispatch refusal.
pub fn completion_without_body(
    clean_eof: bool,
    status: Option<u16>,
    saw_headers: bool,
) -> Result<(), CompletionUncleanReason> {
    match (clean_eof, status, saw_headers) {
        (true, Some(200), _) => Ok(()),
        (_, _, false) => Err(CompletionUncleanReason::FailedBeforeHeaders),
        _ => Err(CompletionUncleanReason::TransportError),
    }
}

impl DetectedCompletion {
    fn wrap(
        inner: crate::transform::CompletionHandle,
        lineage_key: String,
    ) -> crate::transform::CompletionHandle {
        Self::wrap_with_failure_reporter(
            inner,
            lineage_key,
            Arc::new(TracingCompletionFailureReporter),
        )
    }

    fn wrap_with_failure_reporter(
        inner: crate::transform::CompletionHandle,
        lineage_key: String,
        failure_reporter: Arc<dyn CompletionFailureReporter>,
    ) -> crate::transform::CompletionHandle {
        crate::transform::CompletionHandle(Box::new(Self {
            inner,
            lineage_key,
            failure_reporter,
            detector: None,
            finished: false,
            result: None,
        }))
    }

    fn complete(&mut self, clean_eof: bool) -> Result<(), CompletionUncleanReason> {
        self.complete_with_measurement(clean_eof, None)
    }

    fn complete_with_measurement(
        &mut self,
        clean_eof: bool,
        measurement: Option<crate::usage_store::RequestSizeMeasurement>,
    ) -> Result<(), CompletionUncleanReason> {
        if self.finished {
            return self
                .result
                .unwrap_or(Err(CompletionUncleanReason::FailedBeforeHeaders));
        }
        self.finished = true;
        let result = match self.detector.as_mut() {
            Some(detector) => detector.finish(clean_eof),
            None => Err(CompletionUncleanReason::FailedBeforeHeaders),
        };
        self.result = Some(result);
        if let Err(reason) = result {
            self.failure_reporter
                .report(&self.lineage_key, reason.as_str());
        }
        self.inner
            .0
            .finish_with_measurement(result, if result.is_ok() { measurement } else { None });
        result
    }
}

impl crate::transform::CompletionObserver for DetectedCompletion {
    fn after_headers(&mut self, status: u16, headers: &[(String, String)]) {
        // Credential refresh can replace an initial 401 before any body is delivered.
        self.detector = Some(ResponseDetector::new(status, headers));
        self.inner.0.after_headers(status, headers);
    }

    fn record_delivery(&mut self, data: &[u8]) {
        if let Some(detector) = self.detector.as_mut() {
            detector.feed(data);
        }
        self.inner.0.record_delivery(data);
    }

    fn finish(&mut self, clean_eof: bool) {
        let _ = self.complete(clean_eof);
    }
    fn finish_outcome(&mut self, clean_eof: bool) -> Result<(), CompletionUncleanReason> {
        self.complete(clean_eof)
    }
    fn finish_outcome_with_measurement(
        &mut self,
        clean_eof: bool,
        measurement: Option<crate::usage_store::RequestSizeMeasurement>,
    ) -> Result<(), CompletionUncleanReason> {
        self.complete_with_measurement(clean_eof, measurement)
    }
}

impl Drop for DetectedCompletion {
    fn drop(&mut self) {
        let _ = self.complete(false);
    }
}

struct ResponseDetector {
    status: u16,
    decoder: ResponseDecoder,
    decode_failed: bool,
    /// Push every decoded byte through to the scanner before `feed` returns. A gzip
    /// decoder otherwise holds the tail of each chunk's output until the next chunk
    /// arrives, which is harmless for a verdict read at end of stream but too late for
    /// a scanner that must act before the chunk it read is forwarded.
    flush_each_feed: bool,
}

enum ResponseDecoder {
    Identity(DecodedResponse),
    Gzip(Box<flate2::write::GzDecoder<DecodedResponse>>),
    Unsupported,
}

fn header_values<'a>(headers: &'a [(String, String)], name: &str) -> Vec<&'a str> {
    headers
        .iter()
        .filter(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
        .collect()
}

/// Whether the response is exactly one `text/event-stream` body.
fn is_event_stream(headers: &[(String, String)]) -> bool {
    matches!(
        header_values(headers, "content-type").as_slice(),
        [value] if value
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .eq_ignore_ascii_case("text/event-stream")
    )
}

fn is_json_response(headers: &[(String, String)]) -> bool {
    matches!(
        header_values(headers, "content-type").as_slice(),
        [value] if value
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .eq_ignore_ascii_case("application/json")
    )
}

impl ResponseDetector {
    fn new(status: u16, headers: &[(String, String)]) -> Self {
        let media = header_values(headers, "content-type");
        let payload = match media.as_slice() {
            [value] => match value.split(';').next().unwrap_or("").trim() {
                value if value.eq_ignore_ascii_case("text/event-stream") => {
                    ResponsePayload::Sse(SseCompletion::default())
                }
                value if value.eq_ignore_ascii_case("application/json") => {
                    ResponsePayload::Json(Vec::new())
                }
                _ => ResponsePayload::Unknown,
            },
            _ => ResponsePayload::Unknown,
        };
        Self::with_payload(status, headers, payload, false)
    }

    /// A detector for `tool_use` blocks in a successful event stream, recording each
    /// one before the bytes carrying it are forwarded. Returns the recorder unchanged
    /// for other responses; successful JSON replies use the bounded whole-body parser.
    fn recording_tool_uses(
        status: u16,
        headers: &[(String, String)],
        recorder: crate::instance_map::ToolUseRecorder,
    ) -> Result<Self, crate::instance_map::ToolUseRecorder> {
        if !(200..300).contains(&status) || !is_event_stream(headers) {
            return Err(recorder);
        }
        let payload = ResponsePayload::Sse(SseCompletion {
            tool_uses: Some(ToolUseScan::new(recorder)),
            ..SseCompletion::default()
        });
        Ok(Self::with_payload(status, headers, payload, true))
    }

    fn with_payload(
        status: u16,
        headers: &[(String, String)],
        payload: ResponsePayload,
        flush_each_feed: bool,
    ) -> Self {
        let decoded = DecodedResponse { payload, length: 0 };
        let encoding = header_values(headers, "content-encoding");
        let decoder = match encoding.as_slice() {
            [] => ResponseDecoder::Identity(decoded),
            [value] if value.trim().eq_ignore_ascii_case("identity") => {
                ResponseDecoder::Identity(decoded)
            }
            [value] if value.trim().eq_ignore_ascii_case("gzip") => {
                ResponseDecoder::Gzip(Box::new(flate2::write::GzDecoder::new(decoded)))
            }
            _ => ResponseDecoder::Unsupported,
        };
        Self {
            status,
            decoder,
            decode_failed: false,
            flush_each_feed,
        }
    }

    fn feed(&mut self, bytes: &[u8]) {
        use std::io::Write;
        if self.decode_failed {
            return;
        }
        let flush_each_feed = self.flush_each_feed;
        let result = match &mut self.decoder {
            ResponseDecoder::Identity(decoded) => decoded.write_all(bytes),
            ResponseDecoder::Gzip(decoder) => decoder.write_all(bytes).and_then(|()| {
                if flush_each_feed {
                    decoder.flush()
                } else {
                    Ok(())
                }
            }),
            ResponseDecoder::Unsupported => return,
        };
        self.decode_failed = result.is_err();
    }

    fn finish(&mut self, clean_eof: bool) -> Result<(), CompletionUncleanReason> {
        if self.status != 200 {
            return Err(CompletionUncleanReason::HttpStatus);
        }
        if !clean_eof {
            return Err(CompletionUncleanReason::TransportError);
        }
        let decoded = match &mut self.decoder {
            ResponseDecoder::Unsupported => {
                return Err(CompletionUncleanReason::UnsupportedEncoding)
            }
            ResponseDecoder::Identity(decoded) => decoded,
            ResponseDecoder::Gzip(decoder) => {
                // EOF alone is not enough: finishing validates the gzip trailer too.
                self.decode_failed |= decoder.try_finish().is_err();
                decoder.get_mut()
            }
        };
        if self.decode_failed {
            return Err(CompletionUncleanReason::DecodeFailure);
        }
        if matches!(decoded.payload, ResponsePayload::Unknown) {
            return Err(CompletionUncleanReason::UnsupportedMediaType);
        }
        if decoded.length == 0 {
            return Err(CompletionUncleanReason::EmptyBody);
        }
        match &decoded.payload {
            ResponsePayload::Sse(scanner) => scanner.finish(),
            ResponsePayload::Json(bytes) => {
                let message = serde_json::from_slice::<serde_json::Value>(bytes);
                if message.as_ref().is_ok_and(|value| {
                    value.is_object()
                        && value.get("type").and_then(|v| v.as_str()) == Some("message")
                }) {
                    Ok(())
                } else {
                    Err(CompletionUncleanReason::InvalidJsonMessage)
                }
            }
            ResponsePayload::Unknown => unreachable!(),
        }
    }
}

struct DecodedResponse {
    payload: ResponsePayload,
    length: usize,
}

enum ResponsePayload {
    Sse(SseCompletion),
    // Non-streamed replies need their JSON document validated, not an SSE terminator.
    Json(Vec<u8>),
    Unknown,
}

impl std::io::Write for DecodedResponse {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.length = self.length.saturating_add(bytes.len());
        match &mut self.payload {
            ResponsePayload::Sse(scanner) => scanner.feed(bytes),
            ResponsePayload::Json(body) => body.extend_from_slice(bytes),
            ResponsePayload::Unknown => {}
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum SseEventName {
    MessageStop,
    Error,
    #[default]
    Other,
}

#[derive(Default)]
struct SseCompletion {
    // Only event names and field prefixes matter; data lines can be arbitrarily large.
    line: [u8; 32],
    line_len: usize,
    after_cr: bool,
    event: Option<SseEventName>,
    has_data: bool,
    last_event: Option<SseEventName>,
    saw_error: bool,
    /// Present when this stream's tool calls are being recorded for `session.resolve`.
    tool_uses: Option<ToolUseScan>,
}

/// The longest SSE line, and the longest event payload, kept whole while looking for
/// tool calls. The start event of a `tool_use` block carries only an id, a name and an
/// empty input, far below this; longer events, such as large text deltas, are skipped
/// rather than buffered, so a hostile stream cannot grow memory through this scan.
const TOOL_USE_EVENT_CAP: usize = 16 * 1024;

/// Finds each `tool_use` block's id as its `content_block_start` event completes, and
/// records it against the conversation that sent the request. It rides the completion
/// scanner's line splitting, so it sees exactly the lines and event boundaries that
/// scanner sees.
struct ToolUseScan {
    recorder: crate::instance_map::ToolUseRecorder,
    line: Vec<u8>,
    line_overflow: bool,
    data: Vec<u8>,
    data_overflow: bool,
}

impl ToolUseScan {
    fn new(recorder: crate::instance_map::ToolUseRecorder) -> Self {
        Self {
            recorder,
            line: Vec::new(),
            line_overflow: false,
            data: Vec::new(),
            data_overflow: false,
        }
    }

    fn push(&mut self, byte: u8) {
        if self.line.len() < TOOL_USE_EVENT_CAP {
            self.line.push(byte);
        } else {
            self.line_overflow = true;
        }
    }

    /// A line ended. A blank line completes the event; a `data` line adds to it, joined
    /// by a newline as the SSE format specifies; any other field is irrelevant here.
    fn end_line(&mut self, blank: bool) {
        if blank {
            if !self.data_overflow && !self.data.is_empty() {
                self.observe_event();
            }
            self.data.clear();
            self.data_overflow = false;
        } else if self.line == b"data" || self.line.starts_with(b"data:") {
            if self.line_overflow {
                self.data_overflow = true;
            } else if !self.data_overflow {
                let value = self.line.get(5..).unwrap_or_default();
                let value = value.strip_prefix(b" ").unwrap_or(value);
                let joiner = usize::from(!self.data.is_empty());
                if self.data.len() + joiner + value.len() > TOOL_USE_EVENT_CAP {
                    self.data_overflow = true;
                } else {
                    if joiner == 1 {
                        self.data.push(b'\n');
                    }
                    self.data.extend_from_slice(value);
                }
            }
        }
        self.line.clear();
        self.line_overflow = false;
    }

    fn observe_event(&self) {
        #[derive(serde::Deserialize)]
        struct BlockStart {
            #[serde(rename = "type")]
            kind: String,
            content_block: Option<Block>,
        }
        #[derive(serde::Deserialize)]
        struct Block {
            #[serde(rename = "type")]
            kind: String,
            id: Option<String>,
        }
        // Most events are deltas; skip the JSON parse for anything that cannot be a
        // block start.
        const NEEDLE: &[u8] = b"content_block_start";
        if !self
            .data
            .windows(NEEDLE.len())
            .any(|window| window == NEEDLE)
        {
            return;
        }
        let Ok(start) = serde_json::from_slice::<BlockStart>(&self.data) else {
            return;
        };
        if start.kind != "content_block_start" {
            return;
        }
        if let Some(Block { kind, id: Some(id) }) = start.content_block {
            if kind == "tool_use" {
                self.recorder
                    .record(&id, i64::try_from(now_ms()).unwrap_or(i64::MAX));
            }
        }
    }
}

impl SseCompletion {
    fn feed(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            if byte == b'\n' && self.after_cr {
                self.after_cr = false;
                continue;
            }
            self.after_cr = byte == b'\r';
            if byte == b'\r' || byte == b'\n' {
                self.end_line();
            } else {
                if self.line_len < self.line.len() {
                    self.line[self.line_len] = byte;
                }
                self.line_len = self.line_len.saturating_add(1);
                if let Some(scan) = self.tool_uses.as_mut() {
                    scan.push(byte);
                }
            }
        }
    }

    fn end_line(&mut self) {
        if let Some(scan) = self.tool_uses.as_mut() {
            scan.end_line(self.line_len == 0);
        }
        if self.line_len == 0 {
            if self.event.is_some() || self.has_data {
                let event = self.event.take().unwrap_or_default();
                self.last_event = Some(event);
                self.saw_error |= event == SseEventName::Error;
            }
            self.has_data = false;
        } else {
            let line = &self.line[..self.line_len.min(self.line.len())];
            if let Some(value) = line.strip_prefix(b"event:") {
                let value = value.strip_prefix(b" ").unwrap_or(value);
                self.event = Some(if self.line_len > self.line.len() {
                    SseEventName::Other
                } else {
                    match value {
                        b"message_stop" => SseEventName::MessageStop,
                        b"error" => SseEventName::Error,
                        _ => SseEventName::Other,
                    }
                });
            } else if line == b"data" || line.starts_with(b"data:") {
                self.has_data = true;
            }
        }
        self.line_len = 0;
    }

    fn finish(&self) -> Result<(), CompletionUncleanReason> {
        if self.saw_error {
            Err(CompletionUncleanReason::ErrorEvent)
        } else if self.last_event != Some(SseEventName::MessageStop) {
            Err(CompletionUncleanReason::MissingMessageStop)
        } else {
            Ok(())
        }
    }
}

/// A response body that passes upstream frames through to the client while
/// accumulating a bounded verbatim copy, flushing the response capture on
/// end-of-stream.
type ReduceRecord = (Arc<dyn ReduceSink>, Arc<ReduceStats>, String, String);

pub struct TeeBody<B = Incoming> {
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
    /// Undelivered remainder of a received frame, sliced to bound each poll.
    pending_data: Option<Bytes>,
    /// Frames held until a successful JSON reply is complete and can be parsed.
    pending_frames: VecDeque<Frame<Bytes>>,
    upstream_done: bool,
    deferred_error: Option<String>,
    /// Bounds consecutive `Ready` delivery even when the downstream collector repeatedly
    /// polls without yielding.
    delivered_since_yield: usize,
    /// Exact lineage and nonblocking sink for `ctx_reduce` calls recovered at clean
    /// EOF. The module worker performs all daemon IPC asynchronously.
    reduce_record: Option<ReduceRecord>,
    /// Exactly-once terminal ownership for requests that resolved a lineage.
    lineage_request: Option<LineageRequest>,
    completion: Option<crate::transform::CompletionHandle>,
    usage_detector: Option<ResponseDetector>,
    credential_request: Option<crate::upstream_credential::RegisteredRequest>,
    credential_dispatch: Option<Box<dyn crate::upstream_credential::CredentialDispatch>>,
    /// Records the tool calls this response asks for, for `session.resolve`. Event
    /// streams are scanned before delivery; JSON replies are held until their complete
    /// bounded body can be parsed.
    tool_use_scan: Option<ResponseDetector>,
    tool_use_json: Option<ToolUseJsonBuffer>,
    error_body_observer: Option<Arc<dyn crate::transform::ErrorBodyObserver>>,
}

#[derive(Clone, Copy)]
enum StreamOutcome {
    CleanEof,
    UpstreamError,
}

struct ResponseRecords {
    usage: Option<UsageRecord>,
    reduce: Option<ReduceRecord>,
    lineage: Option<LineageRequest>,
    completion: Option<crate::transform::CompletionHandle>,
}

/// What is needed at end-of-stream to record a turn's usage against its conversation.
///
/// Named rather than a tuple because `counted_bytes` has to travel beside the tokens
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
    counted_bytes: u64,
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
        let usage_detector = if records.usage.is_some() && records.completion.is_none() {
            Some(ResponseDetector::new(status, &resp_headers))
        } else {
            None
        };
        Self {
            upstream,
            accumulated: Vec::new(),
            body_len: 0,
            capture,
            exchange_id,
            status,
            resp_headers,
            flushed: false,
            usage_record: records.usage,
            pending_data: None,
            pending_frames: VecDeque::new(),
            upstream_done: false,
            deferred_error: None,
            delivered_since_yield: 0,
            reduce_record: records.reduce,
            lineage_request: records.lineage,
            completion: records.completion,
            usage_detector,
            credential_request: None,
            credential_dispatch: None,
            tool_use_scan: None,
            tool_use_json: None,
            error_body_observer: None,
        }
    }

    /// Record the tool calls this response asks for against `recorder`'s conversation.
    fn record_tool_uses(&mut self, recorder: crate::instance_map::ToolUseRecorder) {
        match ResponseDetector::recording_tool_uses(self.status, &self.resp_headers, recorder) {
            Ok(scanner) => self.tool_use_scan = Some(scanner),
            Err(recorder)
                if (200..300).contains(&self.status) && is_json_response(&self.resp_headers) =>
            {
                self.tool_use_json = Some(ToolUseJsonBuffer {
                    recorder,
                    bytes: Vec::new(),
                });
            }
            Err(_) => {}
        }
    }

    /// Append a streamed frame to the bounded side copy: always count the true
    /// length, but stop growing the in-RAM buffer once it reaches the cap (the
    /// front, which holds the `message_start` usage event, is what we keep).
    /// Record bytes as they are delivered to the client. Capture length and content keep
    /// their historical delivered-byte meaning.
    fn record_delivery(&mut self, data: &[u8]) {
        if let Some(scan) = self.tool_use_scan.as_mut() {
            scan.feed(data);
        }
        self.body_len = self.body_len.saturating_add(data.len());
        append_capped(&mut self.accumulated, data, TEE_ACCUMULATE_CAP);
        if let Some(completion) = self.completion.as_mut() {
            completion.0.record_delivery(data);
        }
        if let Some(detector) = self.usage_detector.as_mut() {
            detector.feed(data);
        }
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
        while self.pending_data.is_none() {
            let frame = self.pending_frames.pop_front()?;
            match frame.into_data() {
                Ok(data) if !data.is_empty() => self.pending_data = Some(data),
                Ok(data) => return Some(Frame::data(data)),
                Err(frame) => return Some(frame),
            }
        }
        let pending = self.pending_data.as_mut()?;
        let take = pending.len().min(DELIVERY_FRAME_SLICE_BYTES);
        let data = pending.split_to(take);
        if pending.is_empty() {
            self.pending_data = None;
        }
        self.record_delivery(&data);
        Some(Frame::data(data))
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
        if !(200..300).contains(&self.status) {
            if let Some(observer) = self.error_body_observer.take() {
                let raw = &self.accumulated[..self.accumulated.len().min(ERROR_BODY_CAP)];
                if let Ok(decoded) = crate::cache_probe::decode_body_with_limit(
                    raw,
                    self.content_encoding(),
                    ERROR_BODY_CAP,
                ) {
                    observer.observe(self.status, &self.resp_headers, &decoded);
                }
            }
        }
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
        let transport_clean = self.status == 200 && matches!(outcome, StreamOutcome::CleanEof);
        let request_measurement = self.usage_record.as_ref().and_then(|record| {
            record.store.request_measurement_from_response(
                &self.accumulated,
                self.content_encoding(),
                record.counted_bytes,
                i64::try_from(terminal_ms).unwrap_or(i64::MAX),
            )
        });
        let clean = if let Some(completion) = self.completion.as_mut() {
            completion
                .0
                .finish_outcome_with_measurement(transport_clean, request_measurement)
                .is_ok()
        } else if let Some(detector) = self.usage_detector.as_mut() {
            detector.finish(transport_clean).is_ok()
        } else {
            transport_clean
        };
        // Record usage before removing cohort membership. Otherwise a successor could
        // begin from an idle lineage and read the previous turn's stale pressure value.
        if clean {
            if let Some(record) = &self.usage_record {
                let enc = self.content_encoding().map(str::to_string);
                record.store.record_from_response_in_turn(
                    &record.scope_key,
                    &self.accumulated,
                    enc.as_deref(),
                    i64::try_from(terminal_ms).unwrap_or(i64::MAX),
                    ObservedPass {
                        context_limit_tokens: record.context_limit,
                        counted_bytes: Some(record.counted_bytes),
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

/// Holds a small non-streamed reply until its complete message envelope and tool IDs
/// can be checked before any bytes that could trigger a Claude Code tool invocation leave.
#[derive(Clone)]
struct ToolUseJsonBuffer {
    recorder: crate::instance_map::ToolUseRecorder,
    bytes: Vec<u8>,
}

impl ToolUseJsonBuffer {
    fn into_bytes(self) -> Bytes {
        Bytes::from(self.bytes)
    }

    fn record_ids(&self, headers: &[(String, String)]) {
        let encodings = header_values(headers, "content-encoding");
        let encoding = match encodings.as_slice() {
            [] => None,
            [encoding] => Some(*encoding),
            _ => return,
        };
        let Ok(decoded) = crate::cache_probe::decode_body_with_limit(
            &self.bytes,
            encoding,
            TOOL_USE_JSON_BUFFER_CAP,
        ) else {
            return;
        };
        let Ok(message) = serde_json::from_slice::<serde_json::Value>(&decoded) else {
            return;
        };
        if message.get("type").and_then(serde_json::Value::as_str) != Some("message") {
            return;
        }
        let Some(content) = message.get("content").and_then(serde_json::Value::as_array) else {
            return;
        };
        let now_ms = i64::try_from(now_ms()).unwrap_or(i64::MAX);
        for block in content {
            if block.get("type").and_then(serde_json::Value::as_str) == Some("tool_use") {
                if let Some(id) = block.get("id").and_then(serde_json::Value::as_str) {
                    self.recorder.record(id, now_ms);
                }
            }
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
        // Keep event-stream and other ordinary response paths on their original
        // frame-by-frame route; only successful JSON replies enter the buffer loop.
        if this.tool_use_json.is_none() && this.pending_frames.is_empty() && !this.upstream_done {
            if this.delivered_since_yield >= DELIVERY_BUDGET_BYTES {
                this.delivered_since_yield = 0;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            if this.pending_data.is_some() {
                let frame = this.next_pending_frame();
                if let Some(data) = frame.as_ref().and_then(Frame::data_ref) {
                    this.delivered_since_yield =
                        this.delivered_since_yield.saturating_add(data.len());
                }
                return Poll::Ready(frame.map(Ok));
            }
            return match Pin::new(&mut this.upstream).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(data) if !data.is_empty() => {
                        this.pending_data = Some(data);
                        let frame = this.next_pending_frame();
                        if let Some(data) = frame.as_ref().and_then(Frame::data_ref) {
                            this.delivered_since_yield += data.len();
                        }
                        Poll::Ready(frame.map(Ok))
                    }
                    Ok(data) => Poll::Ready(Some(Ok(Frame::data(data)))),
                    Err(frame) => Poll::Ready(Some(Ok(frame))),
                },
                Poll::Ready(Some(Err(error))) => {
                    // Upstream stream error: flush what we captured, surface the error.
                    this.flush_capture(StreamOutcome::UpstreamError);
                    Poll::Ready(Some(Err(format!("upstream body stream: {error}"))))
                }
                Poll::Ready(None) => {
                    this.flush_capture(StreamOutcome::CleanEof);
                    Poll::Ready(None)
                }
                Poll::Pending => Poll::Pending,
            };
        }
        loop {
            if this.delivered_since_yield >= DELIVERY_BUDGET_BYTES {
                this.delivered_since_yield = 0;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            if this.pending_data.is_some() || !this.pending_frames.is_empty() {
                let frame = this.next_pending_frame();
                if let Some(data) = frame.as_ref().and_then(Frame::data_ref) {
                    this.delivered_since_yield =
                        this.delivered_since_yield.saturating_add(data.len());
                }
                return Poll::Ready(frame.map(Ok));
            }
            if this.upstream_done {
                if let Some(error) = this.deferred_error.take() {
                    this.flush_capture(StreamOutcome::UpstreamError);
                    return Poll::Ready(Some(Err(error)));
                }
                this.flush_capture(StreamOutcome::CleanEof);
                return Poll::Ready(None);
            }
            match Pin::new(&mut this.upstream).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(data) if !data.is_empty() => {
                        if let Some(json) = this.tool_use_json.as_mut() {
                            if json.bytes.len().saturating_add(data.len())
                                <= TOOL_USE_JSON_BUFFER_CAP
                            {
                                json.bytes.extend_from_slice(&data);
                                continue;
                            }
                            // An oversized reply cannot be safely inspected within the
                            // memory bound. Its IDs stay unresolved, so session.resolve
                            // refuses them rather than attributing them to the wrong conversation.
                            let buffered = this.tool_use_json.take().unwrap().bytes;
                            this.pending_frames.push_front(Frame::data(data));
                            if !buffered.is_empty() {
                                this.pending_frames
                                    .push_front(Frame::data(Bytes::from(buffered)));
                            }
                            continue;
                        }
                        this.pending_data = Some(data);
                        continue;
                    }
                    Ok(data) => {
                        if this.tool_use_json.is_some() {
                            this.pending_frames.push_back(Frame::data(data));
                            continue;
                        }
                        return Poll::Ready(Some(Ok(Frame::data(data))));
                    }
                    Err(frame) => {
                        if this.tool_use_json.is_some() {
                            this.pending_frames.push_back(frame);
                            continue;
                        }
                        return Poll::Ready(Some(Ok(frame)));
                    }
                },
                Poll::Ready(Some(Err(error))) => {
                    if let Some(json) = this.tool_use_json.take() {
                        if !json.bytes.is_empty() {
                            this.pending_frames
                                .push_front(Frame::data(json.into_bytes()));
                        }
                        this.upstream_done = true;
                        this.deferred_error = Some(format!("upstream body stream: {error}"));
                        continue;
                    }
                    this.flush_capture(StreamOutcome::UpstreamError);
                    return Poll::Ready(Some(Err(format!("upstream body stream: {error}"))));
                }
                Poll::Ready(None) => {
                    this.upstream_done = true;
                    if let Some(json) = this.tool_use_json.take() {
                        json.record_ids(&this.resp_headers);
                        if !json.bytes.is_empty() {
                            this.pending_frames
                                .push_front(Frame::data(json.into_bytes()));
                        }
                    }
                }
                Poll::Pending => return Poll::Pending,
            }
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
    static UPSTREAM_HEADER_TIMEOUT_TEST_LOCK: tokio::sync::Mutex<()> =
        tokio::sync::Mutex::const_new(());

    mod credential_tests {
        include!("proxy/credential_tests.rs");
    }

    mod codex_route_tests {
        include!("proxy/codex_route_tests.rs");
    }

    mod unresolved_root_tests {
        include!("proxy/unresolved_root_tests.rs");
    }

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
    fn advertised_reduce_tool_bypasses_transform_until_full_guidance_is_usable() {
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
        crate::test_scratch_dir(&format!("proxy-tests-{label}"))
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

    #[derive(Default)]
    struct CompletionTrace {
        delivered: std::sync::atomic::AtomicUsize,
        terminals: std::sync::Mutex<Vec<bool>>,
    }

    struct TestCompletion(Arc<CompletionTrace>);

    impl crate::transform::CompletionObserver for TestCompletion {
        fn after_headers(&mut self, _status: u16, _headers: &[(String, String)]) {}

        fn record_delivery(&mut self, data: &[u8]) {
            self.0.delivered.fetch_add(data.len(), Ordering::Relaxed);
        }

        fn finish(&mut self, clean_eof: bool) {
            self.0.terminals.lock().unwrap().push(clean_eof);
        }
    }

    #[tokio::test]
    async fn completion_tee_observes_bytes_past_capture_cap_and_finishes_once() {
        use http_body_util::Full;
        let trace = Arc::new(CompletionTrace::default());
        let length = TEE_ACCUMULATE_CAP + 100;
        let tee = TeeBody::new(
            Full::new(Bytes::from(vec![b'x'; length])),
            CaptureSink::disabled(),
            None,
            200,
            vec![],
            ResponseRecords {
                usage: None,
                reduce: None,
                lineage: None,
                completion: Some(crate::transform::CompletionHandle(Box::new(
                    TestCompletion(Arc::clone(&trace)),
                ))),
            },
        );
        assert_eq!(tee.collect().await.unwrap().to_bytes().len(), length);
        assert_eq!(trace.delivered.load(Ordering::Relaxed), length);
        assert_eq!(*trace.terminals.lock().unwrap(), vec![true]);
    }

    #[tokio::test]
    async fn completion_tee_drop_and_non_200_finish_unclean() {
        use http_body_util::Full;
        for status in [200, 500] {
            let trace = Arc::new(CompletionTrace::default());
            let mut tee = TeeBody::new(
                Full::new(Bytes::from_static(b"partial")),
                CaptureSink::disabled(),
                None,
                status,
                vec![],
                ResponseRecords {
                    usage: None,
                    reduce: None,
                    lineage: None,
                    completion: Some(crate::transform::CompletionHandle(Box::new(
                        TestCompletion(Arc::clone(&trace)),
                    ))),
                },
            );
            if status == 200 {
                assert!(tee.frame().await.unwrap().is_ok());
                drop(tee);
            } else {
                tee.collect().await.unwrap();
            }
            assert_eq!(*trace.terminals.lock().unwrap(), vec![false]);
        }
    }

    struct CompletionRowWriter {
        ledger: Arc<crate::mid::cc_step_state::StepLedger>,
        scope: crate::mid::cc_step_state::Scope,
        trace: Arc<CompletionTrace>,
        saw_headers: bool,
    }

    impl crate::transform::CompletionObserver for CompletionRowWriter {
        fn after_headers(&mut self, _status: u16, _headers: &[(String, String)]) {
            self.saw_headers = true;
        }

        fn record_delivery(&mut self, data: &[u8]) {
            self.trace
                .delivered
                .fetch_add(data.len(), Ordering::Relaxed);
        }

        fn finish(&mut self, succeeded: bool) {
            use crate::mid::cc_step_state::CompletionOutcome;
            self.trace.terminals.lock().unwrap().push(succeeded);
            assert!(self
                .ledger
                .finish_completion(
                    &self.scope,
                    "response",
                    if succeeded {
                        CompletionOutcome::Clean
                    } else {
                        CompletionOutcome::Unclean {
                            failed_before_headers: !self.saw_headers,
                        }
                    },
                )
                .unwrap());
        }
    }

    struct CompletionFixture {
        _dir: tempfile::TempDir,
        ledger: Arc<crate::mid::cc_step_state::StepLedger>,
        scope: crate::mid::cc_step_state::Scope,
        trace: Arc<CompletionTrace>,
    }

    impl CompletionFixture {
        async fn new() -> Self {
            use crate::mid::cc_step_state::{CompletionOutcome, StepLedger};
            use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
            let dir = tempfile::tempdir().unwrap();
            let ledger = Arc::new(
                StepLedger::open(&StorageDescriptor {
                    module_id: "thalamus".into(),
                    storage_namespace: "thalamus".into(),
                    isolation: Isolation::Module,
                    backend: StorageBackend::Sqlite {
                        path: dir.path().join("store.db").to_string_lossy().into_owned(),
                    },
                })
                .unwrap(),
            );
            let scope = ledger.current_scope("/response", "lineage").unwrap();
            let held = ledger.hold(scope.clone()).await.unwrap();
            held.actor().open_completion("earlier", "boot", 2).unwrap();
            ledger
                .finish_completion(&scope, "earlier", CompletionOutcome::Clean)
                .unwrap();
            held.actor().open_completion("response", "boot", 5).unwrap();
            drop(held);
            Self {
                _dir: dir,
                ledger,
                scope,
                trace: Arc::new(CompletionTrace::default()),
            }
        }

        fn writer(&self) -> crate::transform::CompletionHandle {
            crate::transform::CompletionHandle(Box::new(CompletionRowWriter {
                ledger: Arc::clone(&self.ledger),
                scope: self.scope.clone(),
                trace: Arc::clone(&self.trace),
                saw_headers: false,
            }))
        }

        fn observed_with_reporter(
            &self,
            failure_reporter: Arc<dyn CompletionFailureReporter>,
        ) -> crate::transform::CompletionHandle {
            DetectedCompletion::wrap_with_failure_reporter(
                self.writer(),
                self.scope.conversation_key.clone(),
                failure_reporter,
            )
        }

        async fn assert_terminal(&self, succeeded: bool, before_headers: bool) {
            use crate::mid::cc_step_state::CompletionState;
            let held = self.ledger.hold(self.scope.clone()).await.unwrap();
            let rows = held.actor().completions().unwrap();
            let row = rows
                .iter()
                .find(|row| row.request_id == "response")
                .unwrap();
            assert_eq!(
                row.state,
                if succeeded {
                    CompletionState::Clean
                } else {
                    CompletionState::Unclean
                }
            );
            assert_eq!(row.failed_before_headers, before_headers);
            assert_eq!(
                held.actor().service().unwrap().served_through_ordinal,
                Some(if succeeded { 5 } else { 2 })
            );
            assert_eq!(*self.trace.terminals.lock().unwrap(), vec![succeeded]);
        }
    }

    const COMPLETION_STOP: &[u8] = b"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";

    #[derive(Clone, Default)]
    struct CompletionLogs(Arc<Mutex<Vec<std::collections::BTreeMap<String, String>>>>);

    impl CompletionFailureReporter for CompletionLogs {
        fn report(&self, lineage_key: &str, reason: &str) {
            self.0
                .lock()
                .unwrap()
                .push(std::collections::BTreeMap::from([
                    ("lineage_key".into(), lineage_key.into()),
                    ("reason".into(), reason.into()),
                    ("message".into(), "unclean provider completion".into()),
                ]));
        }
    }

    impl CompletionLogs {
        fn assert_reason(&self, key: &str, reason: Option<CompletionUncleanReason>) {
            let logs = self.0.lock().unwrap();
            if let Some(reason) = reason {
                assert_eq!(logs.len(), 1, "one warning per request");
                assert_eq!(logs[0]["lineage_key"], key);
                assert_eq!(logs[0]["reason"], reason.as_str());
                assert_eq!(logs[0].len(), 3, "no response content in diagnostic fields");
            } else {
                assert!(logs.is_empty());
            }
        }
    }

    async fn check_completion_body(
        status: u16,
        headers: Vec<(String, String)>,
        chunks: Vec<Vec<u8>>,
        expected: Result<(), CompletionUncleanReason>,
    ) {
        let fixture = CompletionFixture::new().await;
        let logs = CompletionLogs::default();
        let mut observer = fixture.observed_with_reporter(Arc::new(logs.clone()));
        observer.0.after_headers(status, &headers);
        let mut detector = ResponseDetector::new(status, &headers);
        for chunk in &chunks {
            detector.feed(chunk);
        }
        assert_eq!(detector.finish(true), expected);
        let length: usize = chunks.iter().map(Vec::len).sum();
        let stream = tokio_stream::iter(
            chunks
                .into_iter()
                .map(|chunk| Ok::<_, Infallible>(Frame::data(Bytes::from(chunk)))),
        );
        let mut tee = TeeBody::new(
            http_body_util::StreamBody::new(stream),
            CaptureSink::disabled(),
            None,
            status,
            headers,
            ResponseRecords {
                usage: None,
                reduce: None,
                lineage: None,
                completion: Some(observer),
            },
        );
        async {
            let mut delivered = 0;
            while let Some(frame) = tee.frame().await {
                delivered += frame.unwrap().into_data().unwrap().len();
            }
            assert_eq!(delivered, length);
            assert_eq!(tee.accumulated.len(), length.min(TEE_ACCUMULATE_CAP));
            drop(tee);
        }
        .await;
        logs.assert_reason(&fixture.scope.conversation_key, expected.err());
        assert_eq!(fixture.trace.delivered.load(Ordering::Relaxed), length);
        fixture.assert_terminal(expected.is_ok(), false).await;
    }

    #[tokio::test]
    async fn completion_detector_midstream_error_is_unclean() {
        let mut bytes = b"event: error\ndata: {}\n\n".to_vec();
        bytes.extend_from_slice(COMPLETION_STOP);
        check_completion_body(
            200,
            hdr(&[("content-type", "text/event-stream")]),
            vec![bytes],
            Err(CompletionUncleanReason::ErrorEvent),
        )
        .await;
    }

    #[tokio::test]
    async fn completion_detector_requires_complete_message_stop() {
        for bytes in [
            b"event: message_start\ndata: {}\n\n".as_slice(),
            b"event: message_stop\ndata: {}\n",
            b"data: message_stop\n\n",
            b"event: message_stop_suffix_that_is_not_a_stop\ndata: {}\n\n",
        ] {
            check_completion_body(
                200,
                hdr(&[("content-type", "text/event-stream")]),
                vec![bytes.to_vec()],
                Err(CompletionUncleanReason::MissingMessageStop),
            )
            .await;
        }
        let mut bytes = COMPLETION_STOP.to_vec();
        bytes.extend_from_slice(b"data: another event\n\n");
        check_completion_body(
            200,
            hdr(&[("content-type", "text/event-stream")]),
            vec![bytes],
            Err(CompletionUncleanReason::MissingMessageStop),
        )
        .await;
    }

    #[tokio::test]
    async fn completion_detector_disconnect_and_body_error_are_unclean() {
        for disconnect in [true, false] {
            let fixture = CompletionFixture::new().await;
            let logs = CompletionLogs::default();
            let headers = hdr(&[("content-type", "text/event-stream")]);
            let mut observer = fixture.observed_with_reporter(Arc::new(logs.clone()));
            observer.0.after_headers(200, &headers);
            let mut detector = ResponseDetector::new(200, &headers);
            detector.feed(COMPLETION_STOP);
            assert_eq!(
                detector.finish(false),
                Err(CompletionUncleanReason::TransportError)
            );
            let stream = tokio_stream::iter(vec![
                Ok(Frame::data(Bytes::from_static(COMPLETION_STOP))),
                Err("body stream failed"),
            ]);
            let mut tee = TeeBody::new(
                http_body_util::StreamBody::new(stream),
                CaptureSink::disabled(),
                None,
                200,
                headers,
                ResponseRecords {
                    usage: None,
                    reduce: None,
                    lineage: None,
                    completion: Some(observer),
                },
            );
            async {
                assert!(tee.frame().await.unwrap().is_ok());
                if !disconnect {
                    assert!(tee.frame().await.unwrap().is_err());
                }
                drop(tee);
            }
            .await;
            logs.assert_reason(
                &fixture.scope.conversation_key,
                Some(CompletionUncleanReason::TransportError),
            );
            fixture.assert_terminal(false, false).await;
        }
    }

    #[tokio::test]
    async fn completion_detector_send_failure_is_unclean_before_headers() {
        let fixture = CompletionFixture::new().await;
        let logs = CompletionLogs::default();
        drop(fixture.observed_with_reporter(Arc::new(logs.clone())));
        logs.assert_reason(
            &fixture.scope.conversation_key,
            Some(CompletionUncleanReason::FailedBeforeHeaders),
        );
        fixture.assert_terminal(false, true).await;
    }

    #[test]
    fn completion_detector_reason_labels_are_stable() {
        use CompletionUncleanReason::*;
        for (reason, label) in [
            (FailedBeforeHeaders, "failed_before_headers"),
            (TransportError, "transport_error"),
            (HttpStatus, "http_status"),
            (UnsupportedEncoding, "unsupported_encoding"),
            (DecodeFailure, "decode_failure"),
            (UnsupportedMediaType, "unsupported_media_type"),
            (EmptyBody, "empty_body"),
            (ErrorEvent, "error_event"),
            (MissingMessageStop, "missing_message_stop"),
            (InvalidJsonMessage, "invalid_json_message"),
        ] {
            assert_eq!(reason.as_str(), label);
        }
    }

    #[tokio::test]
    async fn completion_detector_forwarding_owns_semantic_writer() {
        use crate::transform::{
            CompletionHandle, DispatchHandle, DispatchObserver, Transform, TransformInput,
            TransformOutcome, TransformResult, TransformSurfaceState,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        struct Dispatch(Option<CompletionHandle>);
        impl DispatchObserver for Dispatch {
            fn before_dispatch(&self, _: &[u8]) -> Result<(), String> {
                Ok(())
            }
            fn after_headers(&self, _: u16) {}
            fn take_completion(&mut self) -> Option<CompletionHandle> {
                self.0.take()
            }
        }
        struct CompletionTransform(Mutex<Option<CompletionHandle>>, String);
        #[async_trait::async_trait]
        impl Transform for CompletionTransform {
            async fn apply(&self, input: &TransformInput) -> TransformResult {
                TransformResult {
                    outcome: TransformOutcome::Rewritten(input.body.clone()),
                    conversation_key: Some(self.1.clone()),
                    resolved_conversation_key: Some(self.1.clone()),
                    surface_state: TransformSurfaceState::Inactive,
                    row_version: None,
                    send_permit: None,
                    lineage_request: None,
                    channel2_directive: None,
                    dispatch_observer: Some(DispatchHandle(Box::new(Dispatch(
                        self.0.lock().unwrap().take(),
                    )))),
                    response_reduce_sink: None,
                }
            }
        }
        tokio::time::timeout(Duration::from_secs(30), async {
            for response in [Some(COMPLETION_STOP), Some(b"event: error\ndata: {}\n\n".as_slice()), None] {
                let fixture = CompletionFixture::new().await;
                let (upstream_port, upstream_task) = if let Some(body) = response {
                    let (port, task, _) = mock_upstream(false, move |_| async move {
                        Ok(Response::builder().status(200).header("content-type", "text/event-stream")
                            .body(Full::new(Bytes::from_static(body))).unwrap())
                    }).await;
                    (port, Some(task))
                } else {
                    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
                    (listener.local_addr().unwrap().port(), None)
                };
                let state = test_proxy_state(upstream_port);
                *state.pipeline.write().unwrap() = Some(Arc::new(TransformPipeline::new(Box::new(
                    CompletionTransform(Mutex::new(Some(fixture.writer())), fixture.scope.conversation_key.clone())
                ))));
                let (proxy_task, port) = spawn_proxy(state).await;
                let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                let body = r#"{"model":"claude-sonnet-5","system":[{"type":"text","text":"Primary working directory: /response"}],"messages":[{"role":"user","content":"hello"}]}"#;
                client.write_all(format!("POST /v1/messages HTTP/1.1\r\nHost: api.anthropic.com\r\nX-Claude-Code-Session-Id: lineage\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
                let mut reply = Vec::new();
                client.read_to_end(&mut reply).await.unwrap();
                assert!(reply.starts_with(if response.is_some() { b"HTTP/1.1 200" } else { b"HTTP/1.1 502" }));
                fixture.assert_terminal(response == Some(COMPLETION_STOP), response.is_none()).await;
                proxy_task.abort();
                if let Some(task) = upstream_task { task.abort(); }
            }
        }).await.expect("proxy completion finished");
    }

    #[tokio::test]
    async fn completion_detector_only_status_200_is_clean() {
        for status in [201, 204, 500] {
            check_completion_body(
                status,
                hdr(&[("content-type", "text/event-stream")]),
                vec![COMPLETION_STOP.to_vec()],
                Err(CompletionUncleanReason::HttpStatus),
            )
            .await;
        }
    }

    #[tokio::test]
    async fn completion_detector_unsupported_encoding_is_unclean() {
        for encoding in ["br", "gzip, identity", ""] {
            check_completion_body(
                200,
                hdr(&[
                    ("content-type", "text/event-stream"),
                    ("content-encoding", encoding),
                ]),
                vec![COMPLETION_STOP.to_vec()],
                Err(CompletionUncleanReason::UnsupportedEncoding),
            )
            .await;
        }
    }

    #[tokio::test]
    async fn completion_detector_empty_body_is_unclean() {
        for media in ["text/event-stream", "application/json"] {
            check_completion_body(
                200,
                hdr(&[("content-type", media)]),
                vec![],
                Err(CompletionUncleanReason::EmptyBody),
            )
            .await;
        }
    }

    #[tokio::test]
    async fn completion_detector_unknown_media_is_unclean() {
        for headers in [
            vec![],
            hdr(&[("content-type", "text/plain")]),
            hdr(&[
                ("content-type", "application/json"),
                ("content-type", "text/event-stream"),
            ]),
        ] {
            check_completion_body(
                200,
                headers,
                vec![COMPLETION_STOP.to_vec()],
                Err(CompletionUncleanReason::UnsupportedMediaType),
            )
            .await;
        }
    }

    #[tokio::test]
    async fn completion_detector_split_stop_and_line_endings_are_clean() {
        for ending in ["\n", "\r\n", "\r"] {
            let body = format!("event: message_stop{ending}data: {{}}{ending}{ending}");
            for split in 1..body.len() {
                check_completion_body(
                    200,
                    hdr(&[
                        ("Content-Type", "Text/Event-Stream; charset=utf-8"),
                        ("Content-Encoding", "Identity"),
                    ]),
                    vec![
                        body.as_bytes()[..split].to_vec(),
                        body.as_bytes()[split..].to_vec(),
                    ],
                    Ok(()),
                )
                .await;
            }
        }
    }

    fn completion_gzip(bytes: &[u8]) -> Vec<u8> {
        use std::io::Write;
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(bytes).unwrap();
        encoder.finish().unwrap()
    }

    #[tokio::test]
    async fn completion_detector_gzip_is_incremental_and_validates_trailer() {
        let body = completion_gzip(COMPLETION_STOP);
        let headers = hdr(&[
            ("content-type", "text/event-stream"),
            ("content-encoding", "gzip"),
        ]);
        check_completion_body(
            200,
            headers.clone(),
            body.iter().map(|b| vec![*b]).collect(),
            Ok(()),
        )
        .await;
        for cut in [1, 4, 8] {
            check_completion_body(
                200,
                headers.clone(),
                vec![body[..body.len() - cut].to_vec()],
                Err(CompletionUncleanReason::DecodeFailure),
            )
            .await;
        }
        let mut corrupted = body;
        let len = corrupted.len();
        corrupted[len - 8] ^= 1;
        check_completion_body(
            200,
            headers,
            vec![corrupted],
            Err(CompletionUncleanReason::DecodeFailure),
        )
        .await;
    }

    #[tokio::test]
    async fn completion_detector_stream_past_side_copy_cap_is_clean() {
        let mut bytes = b"event: content_block_delta\ndata: ".to_vec();
        bytes.resize(TEE_ACCUMULATE_CAP + 100, b'x');
        bytes.extend_from_slice(b"\n\n");
        bytes.extend_from_slice(COMPLETION_STOP);
        for gzip in [false, true] {
            let mut headers = hdr(&[("content-type", "text/event-stream")]);
            let body = if gzip {
                headers.push(("content-encoding".into(), "gzip".into()));
                completion_gzip(&bytes)
            } else {
                bytes.clone()
            };
            check_completion_body(200, headers, vec![body], Ok(())).await;
        }
    }

    #[tokio::test]
    async fn completion_detector_json_requires_a_message_object() {
        for body in [
            br#"{"type":"message","content":[]}"#.as_slice(),
            br#" {"content":[{"type":"text","text":"event: error"}],"type":"message"} "#,
        ] {
            for gzip in [false, true] {
                let mut headers = hdr(&[("content-type", "application/json; charset=utf-8")]);
                let body = if gzip {
                    headers.push(("content-encoding".into(), "gzip".into()));
                    completion_gzip(body)
                } else {
                    body.to_vec()
                };
                check_completion_body(200, headers, vec![body], Ok(())).await;
            }
        }
        for body in [
            br#"{"type":"error"}"#.as_slice(),
            b"[]",
            br#""message""#,
            br#"{"content":[]}"#,
            br#"{"type":"message""#,
            br#"{"type":"message"} junk"#,
        ] {
            check_completion_body(
                200,
                hdr(&[("content-type", "application/json")]),
                vec![body.to_vec()],
                Err(CompletionUncleanReason::InvalidJsonMessage),
            )
            .await;
        }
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
        use std::sync::Mutex as StdMutex;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        #[derive(Clone, Default)]
        struct UpstreamAuth(Arc<StdMutex<Option<String>>>);
        let auth_sink = UpstreamAuth::default();

        let auth = auth_sink.clone();
        let (upstream_port, _upstream_task, _requests) =
            mock_upstream(false, move |req: Request<Full<Bytes>>| {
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
            })
            .await;

        let capture_dir = temp_capture_dir("auth-redact");
        let mut state = test_proxy_state(upstream_port);
        state.capture = CaptureSink::to_dir(&capture_dir);
        state.failure = Arc::new(Mutex::new(FailureSink::open(capture_dir.join("f.json"))));
        state.usage_store = None;
        let (proxy_task, proxy_port) = spawn_proxy(state).await;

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
        proxy_task.abort();
        let _ = fs::remove_dir_all(capture_dir);
    }

    #[tokio::test]
    async fn upstream_header_timeout_returns_gateway_timeout_not_hang() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let _timeout_lock = UPSTREAM_HEADER_TIMEOUT_TEST_LOCK.lock().await;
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
                    channel2_directive: None,
                    dispatch_observer: None,
                    response_reduce_sink: None,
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

        let (upstream_port, _upstream_task, _requests) =
            mock_upstream(false, |_req: Request<Full<Bytes>>| async {
                std::future::pending::<()>().await;
                #[allow(unreachable_code)]
                Ok::<_, Infallible>(Response::new(Full::new(Bytes::new())))
            })
            .await;

        let observations = crate::ResponseObservationStore::new();
        let pipeline = Arc::new(crate::TransformPipeline::new(Box::new(TrackingTransform(
            observations.clone(),
        ))));
        let pipeline_slot = empty_pipeline_slot();
        *pipeline_slot.write().unwrap() = Some(pipeline);

        let capture_dir = temp_capture_dir("upstream-timeout");
        let mut state = test_proxy_state(upstream_port);
        state.capture = CaptureSink::to_dir(&capture_dir);
        state.failure = Arc::new(Mutex::new(FailureSink::open(capture_dir.join("f.json"))));
        state.pipeline = pipeline_slot;
        state.usage_store = None;
        let (_proxy_task, proxy_port) = spawn_proxy(state).await;

        let body = br#"{"model":"m","system":[{"type":"text","text":"Primary working directory: /w/p"}],"messages":[{"role":"user","content":"hi"}]}"#;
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
        // The upstream never answers, so only the header timeout can end this exchange.
        // The deadline below just stops a hang so the test fails by name; the 504 is what
        // proves the timeout fired, which a loaded host can't change.
        let mut buf = Vec::new();
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut tmp = [0u8; 512];
            while let Ok(n) = client.read(&mut tmp).await {
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
            }
        })
        .await
        .expect("handler hung instead of timing out");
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
        use std::sync::{atomic::AtomicUsize, Mutex as StdMutex};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        /// The upstream path and body bytes captured by the mock server, shared with the
        /// assertions after the exchange completes.
        type RecordedExchange = Arc<StdMutex<Option<(String, Vec<u8>)>>>;

        #[derive(Clone, Default)]
        struct UpstreamRecord(RecordedExchange);

        let upstream_record = UpstreamRecord::default();
        let record_for_server = upstream_record.clone();
        let (upstream_port, upstream_task, _requests) =
            mock_upstream(false, move |req: Request<Full<Bytes>>| {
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
            })
            .await;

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
                    channel2_directive: None,
                    dispatch_observer: None,
                    response_reduce_sink: None,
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
        let mut state = test_proxy_state(upstream_port);
        state.failure = Arc::new(Mutex::new(FailureSink::open(failure_dir.join("f.json"))));
        state.pipeline = pipeline_slot;
        state.guidance = guidance_slot;

        let (proxy_task, proxy_port) = spawn_proxy(state).await;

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
        use std::sync::Mutex as StdMutex;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let upstream_record: Arc<StdMutex<Option<Vec<u8>>>> = Arc::new(StdMutex::new(None));
        let record_for_server = Arc::clone(&upstream_record);
        let (upstream_port, upstream_task, _requests) =
            mock_upstream(false, move |req: Request<Full<Bytes>>| {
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
            })
            .await;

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
                    channel2_directive: None,
                    dispatch_observer: None,
                    response_reduce_sink: None,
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
        let mut state = test_proxy_state(upstream_port);
        state.failure = Arc::new(Mutex::new(FailureSink::open(failure_dir.join("f.json"))));
        state.pipeline = pipeline_slot;

        let (proxy_task, proxy_port) = spawn_proxy(state).await;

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

    /// A summary request on a gateway that manages context is refused with the retryable
    /// 503, and the provider receives zero bytes.
    ///
    /// Claude Code compacts through the Thalamus hook, which installs Magic Context's exact
    /// replacement; a summary request means the session runs without it. Forwarding would
    /// discard source history without the context manager's replacement evidence. The
    /// upstream recorder must see no requests, not just a refusal at the client.
    #[tokio::test]
    async fn a_summary_request_is_refused_and_the_provider_receives_nothing() {
        // Raw TCP counts connections and bytes even when no complete HTTP request arrives.
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let upstream_bytes = Arc::new(AtomicU64::new(0));
        let upstream_connections = Arc::new(AtomicU64::new(0));
        let (bytes_seen, connections_seen) = (
            Arc::clone(&upstream_bytes),
            Arc::clone(&upstream_connections),
        );
        let upstream_task = tokio::spawn(async move {
            use tokio::io::AsyncReadExt;
            while let Ok((mut stream, _)) = listener.accept().await {
                connections_seen.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 4096];
                while let Ok(n) = stream.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    bytes_seen.fetch_add(n as u64, Ordering::SeqCst);
                }
            }
        });
        let mut state = compaction_test_state(port);
        install_passthrough_transform(&mut state);
        let seen = Arc::clone(&state.compaction_seen);
        let (proxy_task, proxy_port) = spawn_proxy(state).await;

        let response = send_compaction_request(proxy_port).await;

        assert!(
            response.starts_with("HTTP/1.1 503"),
            "a summary request must be refused: {}",
            response.lines().next().unwrap_or("")
        );
        assert!(
            response.contains("overloaded_error")
                && response.contains("without the Thalamus compaction hook"),
            "the refusal must be the retryable shape and say why: {response}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            upstream_connections.load(Ordering::SeqCst),
            0,
            "the gateway opened a connection to the provider for a refused request"
        );
        assert_eq!(upstream_bytes.load(Ordering::SeqCst), 0);
        assert_eq!(
            seen.load(Ordering::Relaxed),
            1,
            "the refusal is the only sign of a session without the hook; it must be counted"
        );

        proxy_task.abort();
        let _ = proxy_task.await;
        upstream_task.abort();
        let _ = upstream_task.await;
    }

    /// A summary of a managed conversation is refused before the transform runs, with the
    /// code that names the missing compaction hook, and nothing reaches the provider.
    #[tokio::test]
    async fn a_managed_summary_request_is_refused_without_reaching_the_provider() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (received, upstream_task, port) = recording_upstream().await;
        let mut state = compaction_test_state(port);
        state.transform_required = true;
        install_passthrough_transform(&mut state);
        let (proxy_task, proxy_port) = spawn_proxy(state).await;

        let body = r#"{"model":"claude-sonnet-5","system":[{"type":"text","text":"Primary working directory: /w/p"}],"messages":[{"role":"user","content":[{"type":"text","text":"earlier"},{"type":"text","text":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. Summarise the conversation. REMINDER: Do NOT call any tools."}]}]}"#;
        let mut client = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
        let head = format!(
            "POST /v1/messages HTTP/1.1\r\nHost: api.anthropic.com\r\n\
             X-Claude-Code-Session-Id: sess-compaction\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        client.write_all(head.as_bytes()).await.unwrap();
        client.write_all(body.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        let response = String::from_utf8_lossy(&response);
        assert!(
            response.starts_with("HTTP/1.1 503")
                && response.contains("managed_summary_requires_compaction_hook"),
            "a managed summary must be refused with the hook code: {response}"
        );
        assert!(
            received.lock().unwrap().is_none(),
            "a refused managed summary reached the provider"
        );

        proxy_task.abort();
        let _ = proxy_task.await;
        upstream_task.abort();
        let _ = upstream_task.await;
    }

    /// The compaction-hook endpoint is served locally and never forwarded; with no step
    /// lane installed it declines, which the hook turns into a skip.
    #[tokio::test]
    async fn the_compaction_cut_endpoint_declines_without_a_lane_and_sends_nothing_upstream() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (received, upstream_task, port) = recording_upstream().await;
        let state = compaction_test_state(port);
        let (proxy_task, proxy_port) = spawn_proxy(state).await;
        let body = r#"{"protocol_version":2,"session_id":"s","agent_id":null,"trigger":"auto","messages":[]}"#;
        let mut client = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
        let head = format!(
            "POST {COMPACTION_CUT_PATH} HTTP/1.1\r\nHost: 127.0.0.1\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let head = head.replace(
            "Content-Type:",
            &format!(
                "x-thalamus-plugin-secret: {}\r\nContent-Type:",
                test_plugin_credential().1
            ),
        );
        client.write_all(head.as_bytes()).await.unwrap();
        client.write_all(body.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        let response = String::from_utf8_lossy(&response);
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.contains(r#"{"decline":"#), "{response}");
        assert!(received.lock().unwrap().is_none());

        proxy_task.abort();
        let _ = proxy_task.await;
        upstream_task.abort();
        let _ = upstream_task.await;
    }

    /// POST `body` to one of the gateway's own endpoints and return the status code and
    /// the JSON body, or `Value::Null` when the body is not JSON.
    async fn post_local(port: u16, path: &str, body: &str) -> (u16, serde_json::Value) {
        post_local_headers(
            port,
            path,
            body,
            &format!(
                "x-thalamus-plugin-secret: {}\r\nx-ck-instance: test-launch\r\n",
                test_plugin_credential().1
            ),
        )
        .await
    }

    async fn post_local_headers(
        port: u16,
        path: &str,
        body: &str,
        headers: &str,
    ) -> (u16, serde_json::Value) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let head = format!(
            "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\n\
             {headers}Connection: close\r\n\r\n",
            body.len()
        );
        client.write_all(head.as_bytes()).await.unwrap();
        client.write_all(body.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        client.read_to_end(&mut response).await.unwrap();
        let text = String::from_utf8_lossy(&response).into_owned();
        let status: u16 = text[9..12].parse().unwrap();
        let json = match (text.find('{'), text.rfind('}')) {
            (Some(start), Some(end)) => {
                serde_json::from_str(&text[start..=end]).unwrap_or(serde_json::Value::Null)
            }
            _ => serde_json::Value::Null,
        };
        (status, json)
    }

    fn steer_test_ledger(label: &str) -> Arc<crate::steer_ledger::SteerLedger> {
        use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
        let dir = crate::test_scratch_dir(&format!("proxy-steers-{label}"));
        fs::create_dir_all(&dir).unwrap();
        let descriptor = StorageDescriptor {
            module_id: "thalamus".to_string(),
            storage_namespace: "thalamus".to_string(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: dir.join("store.db").to_string_lossy().into_owned(),
            },
        };
        let store = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
        Arc::new(crate::steer_ledger::SteerLedger::from_shared(store).unwrap())
    }

    /// This upstream responds to any request, so a request that leaked to it would be
    /// recorded rather than fail before the count is read.
    async fn steer_test_upstream() -> (u16, tokio::task::JoinHandle<()>, UpstreamRequests) {
        mock_upstream(true, |_req: Request<Full<Bytes>>| async {
            Ok::<_, Infallible>(
                Response::builder()
                    .status(200)
                    .body(Full::new(Bytes::from_static(b"{}")))
                    .unwrap(),
            )
        })
        .await
    }

    #[tokio::test]
    async fn plugin_credentials_never_enter_provider_or_capture() {
        let (upstream_port, upstream_task, requests) = steer_test_upstream().await;
        let mut state = test_proxy_state(upstream_port);
        let capture_dir = temp_capture_dir("plugin-secret-capture");
        state.capture = CaptureSink::to_dir(&capture_dir);
        let secret = &test_plugin_credential().1;
        let (proxy_task, port) = spawn_proxy(state).await;
        let headers = format!("x-thalamus-plugin-secret: {secret}\r\n");
        assert_eq!(
            post_local_headers(port, "/thalamus/v1/unknown", "{}", "")
                .await
                .0,
            401
        );
        assert_eq!(
            post_local_headers(port, "/thalamus/v1/unknown", "{}", &headers)
                .await
                .0,
            404
        );
        assert_eq!(
            fs::read_dir(&capture_dir).unwrap().count(),
            0,
            "local routes are not captured"
        );
        assert_eq!(
            post_local_headers(port, "/v1/messages", "{}", &headers)
                .await
                .0,
            200
        );
        assert!(requests.lock().unwrap()[0]
            .headers()
            .get(crate::plugin_auth::PLUGIN_SECRET_HEADER)
            .is_none());
        let mut files = 0;
        for entry in fs::read_dir(&capture_dir).unwrap() {
            let bytes = fs::read(entry.unwrap().path()).unwrap();
            assert!(!String::from_utf8_lossy(&bytes).contains(secret.as_str()));
            files += 1;
        }
        assert!(files > 0, "provider capture was not exercised");
        proxy_task.abort();
        upstream_task.abort();
    }

    async fn plugin_secret_refusal(path: &str) {
        use crate::steer_ledger::{SendDelivery, SendStatus};
        use serde_json::json;
        let (upstream_port, upstream_task, upstream_requests) = steer_test_upstream().await;
        let ledger = steer_test_ledger(path.rsplit('/').next().unwrap());
        ledger
            .accept(
                "auth-session",
                None,
                "taken",
                SendDelivery::Steer,
                "taken words",
            )
            .unwrap();
        ledger.take("auth-session", None, None).unwrap();
        ledger
            .accept(
                "auth-session",
                None,
                "waiting",
                SendDelivery::Steer,
                "waiting words",
            )
            .unwrap();
        let mut state = test_proxy_state(upstream_port);
        let dir = temp_capture_dir("route-auth");
        state.plugin_auth = crate::plugin_auth::PluginAuth::create(&dir).unwrap();
        state
            .plugin_auth
            .observe_parent("auth-session", "launch-a", 0);
        let secret = fs::read_to_string(dir.join(crate::plugin_auth::PLUGIN_SECRET_FILE)).unwrap();
        *state.pipeline.write().unwrap() = Some(Arc::new(
            TransformPipeline::new(Box::new(crate::transform::IdentityTransform))
                .with_steer_ledger(ledger.clone()),
        ));
        let (proxy_task, port) = spawn_proxy(state).await;
        let body = if path == COMPACTION_CUT_PATH {
            json!({ "protocol_version": 2, "session_id": "auth-session", "agent_id": null, "trigger": "auto", "messages": [] })
        } else {
            json!({ "session_id": "auth-session", "agent_id": null, "send_id": "taken", "outcome": { "as": "unknown" } })
        }.to_string();
        let before =
            serde_json::to_value(ledger.unreported("auth-session", None).unwrap()).unwrap();
        for headers in [
            "x-ck-instance: launch-a\r\n".to_owned(),
            format!("x-ck-instance: launch-a\r\nx-thalamus-plugin-secret: {}\r\n", "0".repeat(64)),
            format!("x-ck-instance: launch-a\r\nx-thalamus-plugin-secret: {secret}\r\nx-thalamus-plugin-secret: {secret}\r\n"),
        ] {
            assert_eq!(post_local_headers(port, path, &body, &headers).await, (401, json!({"error":"unauthorized"})), "{path}");
            assert_eq!(ledger.status("auth-session", None, "waiting").unwrap(), Some(SendStatus::Pending));
            assert_eq!(serde_json::to_value(ledger.unreported("auth-session", None).unwrap()).unwrap(), before);
        }
        let headers = format!("x-ck-instance: launch-a\r\nx-thalamus-plugin-secret: {secret}\r\n");
        assert_eq!(
            post_local_headers(port, path, &body, &headers).await.0,
            200,
            "right credential"
        );
        assert_eq!(upstream_requests.lock().unwrap().len(), 0);
        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn plugin_unauthorized_refusals_wait_for_upload_and_never_forward() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (upstream_port, upstream_task, upstream_requests) = steer_test_upstream().await;
        let state = test_proxy_state(upstream_port);
        let (proxy_task, port) = spawn_proxy(state).await;
        let secret = &test_plugin_credential().1;
        let cases = [
            ("missing secret", COMPACTION_CUT_PATH, String::new()),
            (
                "wrong secret",
                COMPACTION_CUT_PATH,
                "x-thalamus-plugin-secret: wrong\r\n".to_owned(),
            ),
            (
                "missing launch token",
                STEERS_TAKE_PATH,
                format!("x-thalamus-plugin-secret: {secret}\r\n"),
            ),
        ];
        let body = format!(
            r#"{{"session_id":"sess-steer","agent_id":null}}{}"#,
            " ".repeat(64 * 1024)
        );

        for (name, path, headers) in cases {
            let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let head = format!(
                "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: {}\r\n{headers}Connection: close\r\n\r\n",
                body.len()
            );
            client.write_all(head.as_bytes()).await.unwrap();
            client.write_all(&body.as_bytes()[..1]).await.unwrap();

            // A long window, so a gateway that answers early is caught even on a loaded
            // runner; the correct gateway stays silent until the upload completes.
            assert!(
                tokio::time::timeout(Duration::from_secs(5), client.read_u8())
                    .await
                    .is_err(),
                "{name} refusal was sent before upload completed"
            );

            client.write_all(&body.as_bytes()[1..]).await.unwrap();
            let mut response = Vec::new();
            tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut response))
                .await
                .expect("unauthorized upload did not finish")
                .expect("unauthorized upload must not reset the connection");
            assert!(
                response.starts_with(b"HTTP/1.1 401"),
                "{name}: {}",
                String::from_utf8_lossy(&response)
            );
            assert!(
                String::from_utf8_lossy(&response).contains(r#"{"error":"unauthorized"}"#),
                "{name} changed the fixed unauthorized response"
            );
        }

        assert!(
            upstream_requests.lock().unwrap().is_empty(),
            "unauthenticated plugin calls reached upstream"
        );
        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn plugin_compaction_requires_owner_secret() {
        plugin_secret_refusal(COMPACTION_CUT_PATH).await;
    }
    #[tokio::test]
    async fn plugin_take_requires_owner_secret() {
        plugin_secret_refusal(STEERS_TAKE_PATH).await;
    }
    #[tokio::test]
    async fn plugin_report_requires_owner_secret() {
        plugin_secret_refusal(STEERS_REPORT_PATH).await;
    }
    #[tokio::test]
    async fn plugin_unreported_requires_owner_secret() {
        plugin_secret_refusal(STEERS_UNREPORTED_PATH).await;
    }

    #[tokio::test]
    async fn plugin_steers_require_the_sessions_provider_observed_launch() {
        use crate::steer_ledger::{SendDelivery, SendStatus};
        use serde_json::json;
        let (upstream_port, upstream_task, upstream_requests) = steer_test_upstream().await;
        let ledger = steer_test_ledger("launch-binding");
        ledger
            .accept("session-a", None, "waiting", SendDelivery::Steer, "words")
            .unwrap();
        ledger
            .accept("session-a", None, "taken", SendDelivery::Steer, "old")
            .unwrap();
        ledger.take("session-a", None, None).unwrap();
        ledger.release("session-a", None, "waiting").unwrap();
        let mut state = test_proxy_state(upstream_port);
        let dir = temp_capture_dir("launch-auth");
        state.plugin_auth = crate::plugin_auth::PluginAuth::create(&dir).unwrap();
        let secret = fs::read_to_string(dir.join(crate::plugin_auth::PLUGIN_SECRET_FILE)).unwrap();
        *state.pipeline.write().unwrap() = Some(Arc::new(
            TransformPipeline::new(Box::new(crate::transform::IdentityTransform))
                .with_steer_ledger(ledger.clone()),
        ));
        let (proxy_task, port) = spawn_proxy(state).await;
        for (session, token) in [("session-a", "launch-a"), ("session-b", "launch-b")] {
            let headers =
                format!("x-claude-code-session-id: {session}\r\nx-ck-instance: {token}\r\n");
            assert_eq!(
                post_local_headers(
                    port,
                    "/v1/messages",
                    r#"{"model":"m","messages":[{"role":"user","content":"hello"}]}"#,
                    &headers
                )
                .await
                .0,
                200
            );
        }
        let taken_before =
            serde_json::to_value(ledger.unreported("session-a", None).unwrap()).unwrap();
        for path in [STEERS_TAKE_PATH, STEERS_REPORT_PATH, STEERS_UNREPORTED_PATH] {
            let body =
                json!({"session_id":"session-a","send_id":"taken","outcome":{"as":"unknown"}})
                    .to_string();
            for launch in [
                "",
                "x-ck-instance: launch-b\r\n",
                "x-ck-instance: launch-a\r\nx-ck-instance: launch-a\r\n",
            ] {
                let headers = format!("x-thalamus-plugin-secret: {secret}\r\n{launch}");
                assert_eq!(
                    post_local_headers(port, path, &body, &headers).await,
                    (401, json!({"error":"unauthorized"})),
                    "{path}"
                );
                assert_eq!(
                    ledger.status("session-a", None, "waiting").unwrap(),
                    Some(SendStatus::Pending)
                );
                assert_eq!(
                    ledger.status("session-a", None, "taken").unwrap(),
                    Some(SendStatus::Pending)
                );
                assert_eq!(
                    serde_json::to_value(ledger.unreported("session-a", None).unwrap()).unwrap(),
                    taken_before
                );
            }
        }
        for path in [STEERS_TAKE_PATH, STEERS_REPORT_PATH, STEERS_UNREPORTED_PATH] {
            let body =
                json!({"session_id":"session-a","send_id":"taken","outcome":{"as":"unknown"}})
                    .to_string();
            let headers =
                format!("x-thalamus-plugin-secret: {secret}\r\nx-ck-instance: launch-a\r\n");
            assert_eq!(
                post_local_headers(port, path, &body, &headers).await.0,
                200,
                "{path}"
            );
        }
        assert_eq!(upstream_requests.lock().unwrap().len(), 2);
        proxy_task.abort();
        upstream_task.abort();
    }

    /// The plugin's whole conversation with the steer endpoints, through the real
    /// listener: take (steers alone, then the rest), unreported, the three report
    /// outcomes, a repeated and a conflicting report. None of it reaches the provider.
    #[tokio::test]
    async fn the_steer_endpoints_round_trip_through_the_listener_and_are_never_forwarded() {
        use crate::steer_ledger::{DeliveredAs, SendDelivery, SendStatus};
        use serde_json::json;
        let (upstream_port, upstream_task, upstream_requests) = steer_test_upstream().await;
        let ledger = steer_test_ledger("round-trip");
        let session = "sess-steer";
        ledger
            .accept(session, None, "q1", SendDelivery::Queue, "queued words")
            .unwrap();
        ledger
            .accept(session, None, "s1", SendDelivery::Steer, "steer words")
            .unwrap();
        ledger
            .accept(
                session,
                Some("agent-1"),
                "a1",
                SendDelivery::Steer,
                "for the agent",
            )
            .unwrap();
        let state = test_proxy_state(upstream_port);
        *state.pipeline.write().unwrap() = Some(Arc::new(
            TransformPipeline::new(Box::new(crate::transform::IdentityTransform))
                .with_steer_ledger(Arc::clone(&ledger)),
        ));
        let (proxy_task, port) = spawn_proxy(state).await;
        let main = |extra: serde_json::Value| {
            let mut body = json!({ "session_id": session, "agent_id": null });
            body.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            body.to_string()
        };

        // A step boundary takes the steer and leaves the queued send for the turn's end.
        let steers = post_local(
            port,
            STEERS_TAKE_PATH,
            &main(json!({ "delivery": "steer" })),
        )
        .await;
        assert_eq!(
            steers,
            (
                200,
                json!({ "steers": [{ "send_id": "s1", "delivery": "steer", "text": "steer words" }] })
            )
        );
        let rest = post_local(port, STEERS_TAKE_PATH, &main(json!({}))).await;
        assert_eq!(
            rest,
            (
                200,
                json!({ "steers": [{ "send_id": "q1", "delivery": "queue", "text": "queued words" }] })
            )
        );
        assert_eq!(
            post_local(port, STEERS_TAKE_PATH, &main(json!({}))).await,
            (200, json!({ "steers": [] }))
        );
        let unreported = post_local(port, STEERS_UNREPORTED_PATH, &main(json!({}))).await;
        assert_eq!(unreported.0, 200);
        let unreported_ids: Vec<&str> = unreported.1["steers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["send_id"].as_str().unwrap())
            .collect();
        assert_eq!(unreported_ids, vec!["q1", "s1"]);

        let step = main(json!({ "send_id": "s1", "outcome": { "as": "step", "ref": "row-1" } }));
        assert_eq!(
            post_local(port, STEERS_REPORT_PATH, &step).await,
            (200, json!({ "ok": true }))
        );
        assert_eq!(
            post_local(port, STEERS_REPORT_PATH, &step).await,
            (200, json!({ "ok": true })),
            "a repeated report is a no-op success"
        );
        let conflicting = post_local(
            port,
            STEERS_REPORT_PATH,
            &main(json!({ "send_id": "s1", "outcome": { "as": "unknown" } })),
        )
        .await;
        assert_eq!(conflicting.0, 409);
        assert_eq!(conflicting.1["ok"], json!(false));
        assert!(
            conflicting.1["reason"]
                .as_str()
                .is_some_and(|r| r.contains("delivered as step")),
            "{conflicting:?}"
        );
        assert_eq!(
            post_local(
                port,
                STEERS_REPORT_PATH,
                &main(json!({ "send_id": "q1", "outcome": { "as": "turn" } })),
            )
            .await,
            (200, json!({ "ok": true }))
        );
        assert_eq!(
            post_local(port, STEERS_UNREPORTED_PATH, &main(json!({}))).await,
            (200, json!({ "steers": [] }))
        );

        // A subagent's conversation: a refused append is released and handed out again,
        // and then reported unknown.
        let agent = |extra: serde_json::Value| {
            let mut body = json!({ "session_id": session, "agent_id": "agent-1" });
            body.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            body.to_string()
        };
        let taken = post_local(port, STEERS_TAKE_PATH, &agent(json!({}))).await;
        assert_eq!(taken.1["steers"][0]["send_id"], json!("a1"));
        assert_eq!(
            post_local(
                port,
                STEERS_REPORT_PATH,
                &agent(json!({ "send_id": "a1", "outcome": { "release": true } })),
            )
            .await,
            (200, json!({ "ok": true }))
        );
        let again = post_local(port, STEERS_TAKE_PATH, &agent(json!({}))).await;
        assert_eq!(again.1["steers"][0]["text"], json!("for the agent"));
        assert_eq!(
            post_local(
                port,
                STEERS_REPORT_PATH,
                &agent(json!({ "send_id": "a1", "outcome": { "as": "unknown" } })),
            )
            .await,
            (200, json!({ "ok": true }))
        );

        // A report for a send the ledger does not hold is refused, not accepted silently.
        let missing = post_local(
            port,
            STEERS_REPORT_PATH,
            &main(json!({ "send_id": "nope", "outcome": { "as": "turn" } })),
        )
        .await;
        assert_eq!(missing.0, 409);
        // Bodies the gateway cannot read are 400s.
        for (path, body) in [
            (STEERS_TAKE_PATH, "not json".to_string()),
            (STEERS_UNREPORTED_PATH, "{}".to_string()),
            (
                STEERS_REPORT_PATH,
                main(json!({ "send_id": "s1", "outcome": { "as": "sideways" } })),
            ),
            (
                STEERS_REPORT_PATH,
                main(json!({ "send_id": "s1", "outcome": { "release": false } })),
            ),
        ] {
            assert_eq!(post_local(port, path, &body).await.0, 400, "{path} {body}");
        }

        assert_eq!(
            ledger.status(session, None, "s1").unwrap(),
            Some(SendStatus::Delivered {
                delivered_as: DeliveredAs::Step,
                row_ref: Some("row-1".to_string())
            })
        );
        assert_eq!(
            ledger.status(session, None, "q1").unwrap(),
            Some(SendStatus::Delivered {
                delivered_as: DeliveredAs::Turn,
                row_ref: None
            })
        );
        assert_eq!(
            ledger.status(session, Some("agent-1"), "a1").unwrap(),
            Some(SendStatus::Unknown)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            upstream_requests.lock().unwrap().len(),
            0,
            "the steer endpoints must never reach the provider"
        );

        proxy_task.abort();
        let _ = proxy_task.await;
        upstream_task.abort();
        let _ = upstream_task.await;
    }

    /// A gateway with no ledger installed says so with a 503 the plugin retries later,
    /// and still forwards nothing.
    #[tokio::test]
    async fn the_steer_endpoints_answer_unavailable_without_a_ledger() {
        let (upstream_port, upstream_task, upstream_requests) = steer_test_upstream().await;
        let mut state = test_proxy_state(upstream_port);
        install_passthrough_transform(&mut state);
        let (proxy_task, port) = spawn_proxy(state).await;
        for path in [STEERS_TAKE_PATH, STEERS_UNREPORTED_PATH] {
            let (status, body) =
                post_local(port, path, r#"{"session_id":"s","agent_id":null}"#).await;
            assert_eq!(status, 503, "{path}");
            assert_eq!(
                body["error"],
                serde_json::json!("steering is not installed on this gateway")
            );
        }
        let (status, _) = post_local(
            port,
            STEERS_REPORT_PATH,
            r#"{"session_id":"s","agent_id":null,"send_id":"x","outcome":{"as":"turn"}}"#,
        )
        .await;
        assert_eq!(status, 503);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(upstream_requests.lock().unwrap().len(), 0);
        proxy_task.abort();
        let _ = proxy_task.await;
        upstream_task.abort();
        let _ = upstream_task.await;
    }

    /// With nothing managing the conversation, a summary request is still forwarded.
    #[tokio::test]
    async fn a_summary_request_is_forwarded_when_no_transform_is_managing_the_conversation() {
        let (received, upstream_task, port) = recording_upstream().await;
        // Deliberately no transform installed.
        let state = compaction_test_state(port);
        let (proxy_task, proxy_port) = spawn_proxy(state).await;

        send_compaction_request(proxy_port).await;

        assert!(
            received.lock().unwrap().is_some(),
            "the request was withheld from the provider while nothing was managing the \
             conversation"
        );

        proxy_task.abort();
        let _ = proxy_task.await;
        let _ = upstream_task.await;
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
                    channel2_directive: None,
                    dispatch_observer: None,
                    response_reduce_sink: None,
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
                    channel2_directive: None,
                    dispatch_observer: None,
                    response_reduce_sink: None,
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

    static ENV_LOCK: Mutex<()> = Mutex::new(());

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
            let lock = ENV_LOCK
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

    type UpstreamRequests = Arc<Mutex<Vec<Request<Bytes>>>>;

    /// Records complete HTTP requests and delegates responses to the test's async handler.
    /// The handler can return any status, headers and body, or delay indefinitely before
    /// headers. One-shot servers finish after their connection; repeating servers accept
    /// concurrent connections until aborted, including retries on a new connection.
    async fn mock_upstream<F, Fut>(
        repeat: bool,
        respond: F,
    ) -> (u16, tokio::task::JoinHandle<()>, UpstreamRequests)
    where
        F: Fn(Request<Full<Bytes>>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Response<Full<Bytes>>, Infallible>>
            + Send
            + 'static,
    {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        let respond = Arc::new(respond);
        let task = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let respond = Arc::clone(&respond);
                let recorded = Arc::clone(&recorded);
                let connection = async move {
                    let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                        let respond = Arc::clone(&respond);
                        let recorded = Arc::clone(&recorded);
                        async move {
                            let (parts, body) = req.into_parts();
                            let bytes = body.collect().await.unwrap().to_bytes();
                            let mut request = Request::new(bytes.clone());
                            *request.method_mut() = parts.method.clone();
                            *request.uri_mut() = parts.uri.clone();
                            *request.headers_mut() = parts.headers.clone();
                            *request.version_mut() = parts.version;
                            recorded.lock().unwrap().push(request);
                            respond(Request::from_parts(parts, Full::new(bytes))).await
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                };
                if !repeat {
                    connection.await;
                    return;
                }
                connections.spawn(connection);
                while connections.try_join_next().is_some() {}
            }
        });
        (port, task, requests)
    }

    /// An upstream that records whether it was called at all.
    async fn recording_upstream() -> (
        Arc<Mutex<Option<Vec<u8>>>>,
        tokio::task::JoinHandle<()>,
        u16,
    ) {
        let record: Arc<Mutex<Option<Vec<u8>>>> = Arc::new(Mutex::new(None));
        let for_server = Arc::clone(&record);
        let (port, task, _requests) = mock_upstream(false, move |req: Request<Full<Bytes>>| {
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
        })
        .await;
        (record, task, port)
    }

    fn test_plugin_credential() -> &'static (crate::plugin_auth::PluginAuth, String) {
        static AUTH: std::sync::OnceLock<(crate::plugin_auth::PluginAuth, String)> =
            std::sync::OnceLock::new();
        AUTH.get_or_init(|| {
            let dir = temp_capture_dir("plugin-auth-state");
            let auth = crate::plugin_auth::PluginAuth::create(&dir).unwrap();
            let secret =
                fs::read_to_string(dir.join(crate::plugin_auth::PLUGIN_SECRET_FILE)).unwrap();
            auth.observe_parent("sess-steer", "test-launch", 0);
            auth.observe_parent("s", "test-launch", 0);
            (auth, secret)
        })
    }

    /// Builds a plain-forwarding state with isolated test sinks and fresh counters.
    fn test_proxy_state(upstream_port: u16) -> ProxyState {
        let upstream = Upstream::http_loopback(upstream_port);
        ProxyState {
            plugin_auth: test_plugin_credential().0.clone(),
            transform_required: false,
            channel2_ledger: Default::default(),
            upstream: upstream.clone(),
            client: build_upstream_client(&upstream),
            capture: CaptureSink::disabled(),
            credentials: Arc::new(std::sync::RwLock::new(None)),
            failure: Arc::new(Mutex::new(FailureSink::open(
                temp_capture_dir("proxy-state").join("f.json"),
            ))),
            pipeline: empty_pipeline_slot(),
            usage_store: Some(UsageStore::new()),
            instance_map: None,
            context_limit_tokens: DEFAULT_CONTEXT_LIMIT_TOKENS,
            subagent_parse_miss: Arc::new(AtomicU64::new(0)),
            compaction_seen: Arc::new(AtomicU64::new(0)),
            compaction_observations: Default::default(),
            transcript_reads_before_compaction: Arc::new(AtomicU64::new(0)),
            transcript_reads_after_compaction: Arc::new(AtomicU64::new(0)),
            decision_log: DecisionLog::disabled(),
            context_1m_seen: Arc::new(AtomicU64::new(0)),
            connection_semaphore: default_connection_semaphore(),
            guidance: empty_guidance_slot(),
            reduce_sink: empty_reduce_sink_slot(),
            reduce_stats: Arc::new(ReduceStats::default()),
            ingress_allocator: Arc::new(IngressAllocator::with_boot_id("test-boot")),
            codex: empty_codex_route_slot(),
        }
    }

    fn compaction_test_state(upstream_port: u16) -> ProxyState {
        test_proxy_state(upstream_port)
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

        let (upstream_port, upstream_task, _requests) =
            mock_upstream(false, move |req: Request<Full<Bytes>>| async move {
                let _ = req.into_body().collect().await;
                Ok::<_, Infallible>(
                    Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::from_static(br#"{"ok":true}"#)))
                        .unwrap(),
                )
            })
            .await;

        let before = Arc::new(AtomicU64::new(0));
        let after = Arc::new(AtomicU64::new(0));
        let failure_dir = temp_capture_dir("transcript-read-count");
        let mut state = test_proxy_state(upstream_port);
        state.failure = Arc::new(Mutex::new(FailureSink::open(failure_dir.join("f.json"))));
        state.transcript_reads_before_compaction = Arc::clone(&before);
        state.transcript_reads_after_compaction = Arc::clone(&after);

        let (proxy_task, proxy_port) = spawn_proxy(state).await;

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

    #[tokio::test]
    async fn configured_guidance_unavailable_refuses_without_upstream_and_counts_turn() {
        use crate::transform::{Transform, TransformInput, TransformOutcome, TransformResult};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        struct Rewrite;
        #[async_trait::async_trait]
        impl Transform for Rewrite {
            async fn apply(&self, input: &TransformInput) -> TransformResult {
                TransformResult {
                    outcome: TransformOutcome::Rewritten(
                        String::from_utf8(input.body.clone())
                            .unwrap()
                            .replace("first-original", "first-transformed")
                            .into_bytes(),
                    ),
                    conversation_key: Some("sess-guidance".into()),
                    resolved_conversation_key: Some("sess-guidance".into()),
                    surface_state: crate::transform::TransformSurfaceState::Active,
                    channel2_directive: None,
                    dispatch_observer: None,
                    response_reduce_sink: None,
                    row_version: None,
                    send_permit: None,
                    lineage_request: None,
                }
            }
        }
        struct Guidance;
        #[async_trait::async_trait]
        impl GuidanceProvider for Guidance {
            async fn resolve_guidance(
                &self,
                _: &str,
                _: Option<&str>,
                _: crate::GuidanceVariant,
            ) -> GuidanceMaterial {
                GuidanceMaterial {
                    hash16: "0123456789abcdef".into(),
                    block: Some(br#"{"type":"text","text":"guidance"}"#.to_vec()),
                }
            }
        }
        let (port, upstream_task, requests) = mock_upstream(true, |_| async {
            Ok(Response::new(Full::new(Bytes::from_static(b"{}"))))
        })
        .await;
        let mut state = test_proxy_state(port);
        state.transform_required = true;
        let pipeline = Arc::new(TransformPipeline::new(Box::new(Rewrite)));
        let stats = pipeline.stats();
        *state.pipeline.write().unwrap() = Some(pipeline);
        let guidance = Arc::clone(&state.guidance);
        let failure = Arc::clone(&state.failure);
        let (proxy_task, port) = spawn_proxy(state).await;
        let body = br#"{"model":"m","system":[{"type":"text","text":"Primary working directory: /w/p"}],"tools":[{"name":"mcp__subc__magic-context_ctx_reduce","input_schema":{"type":"object","properties":{"drop":{"type":"string"}},"required":["drop"],"additionalProperties":false}}],"messages":[{"role":"user","content":"first-original"},{"role":"user","content":"second"}]}"#;
        for available in [false, true] {
            if available {
                *guidance.write().unwrap() = Some(Arc::new(Guidance));
            }
            let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            client.write_all(format!("POST /v1/messages HTTP/1.1\r\nHost: api.anthropic.com\r\nX-Claude-Code-Session-Id: sess-guidance\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await.unwrap();
            client.write_all(body).await.unwrap();
            let mut response = Vec::new();
            tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut response))
                .await
                .unwrap()
                .unwrap();
            if !available {
                assert!(
                    response.starts_with(b"HTTP/1.1 503"),
                    "guidance unavailable must refuse: {}",
                    String::from_utf8_lossy(&response)
                );
                assert!(
                    requests.lock().unwrap().is_empty(),
                    "refused guidance turn reached upstream"
                );
                assert_eq!(
                    stats.turns_observed(),
                    1,
                    "guidance refusal must count an observed turn"
                );
                assert_eq!(
                    stats.snapshot().2,
                    1,
                    "guidance refusal must count unavailable"
                );
                assert_eq!(stats.refusals(), 1);
                assert!(stats
                    .last_unavailable_reason()
                    .unwrap()
                    .contains("guidance"));
                assert!(failure
                    .lock()
                    .unwrap()
                    .state()
                    .last_error
                    .as_ref()
                    .unwrap()
                    .contains("guidance"));
            } else {
                assert!(
                    response.starts_with(b"HTTP/1.1 200"),
                    "{}",
                    String::from_utf8_lossy(&response)
                );
                let requests = requests.lock().unwrap();
                assert_eq!(requests.len(), 1);
                let sent: serde_json::Value = serde_json::from_slice(requests[0].body()).unwrap();
                assert_eq!(sent["messages"][0]["content"], "first-transformed");
                assert_eq!(sent["system"].as_array().unwrap().len(), 2);
                assert_eq!(stats.turns_observed(), 2);
                assert_eq!(stats.snapshot().0, 1);
            }
        }
        proxy_task.abort();
        upstream_task.abort();
    }

    /// A gateway configured to manage context, with nothing installed to do it, refuses
    /// the turn rather than forwarding the harness's own array.
    ///
    /// The assertion that carries this is on the UPSTREAM, not the status code. A 503 with
    /// the request forwarded anyway is the exact defect worth catching. The pipeline's
    /// refusal checks cannot protect a request when no pipeline is installed.
    ///
    /// A summary without usable scope is refused too: lack of scope cannot authorize
    /// replacing the managed harness transcript with a provider summary.
    #[tokio::test]
    async fn a_configured_gateway_with_nothing_installed_refuses_turns_and_managed_summaries() {
        use std::sync::Mutex as StdMutex;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let seen: Arc<StdMutex<Vec<Vec<u8>>>> = Arc::new(StdMutex::new(Vec::new()));
        let seen_for_server = Arc::clone(&seen);
        let (upstream_port, upstream_task, _requests) =
            mock_upstream(true, move |req: Request<Full<Bytes>>| {
                let seen = Arc::clone(&seen_for_server);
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
            })
            .await;

        // Configured to manage context, and nothing installed to do it: the state a
        // failed attach leaves behind.
        let mut state = compaction_test_state(upstream_port);
        state.transform_required = true;
        *state.pipeline.write().unwrap() = None;

        let (proxy_task, proxy_port) = spawn_proxy(state).await;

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

        // A summary of a conversation this gateway manages is refused too: without the
        // paired compaction hook it would replace source history the step ledger keeps.
        let summary = br#"{"model":"m","system":[{"type":"text","text":"Primary working directory: /w/p"}],"messages":[{"role":"user","content":[{"type":"text","text":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools.\n\nsummarise please\n\nREMINDER: Do NOT call any tools."}]}]}"#;
        let summary_response = send(proxy_port, summary).await;
        assert!(
            summary_response.starts_with("HTTP/1.1 503")
                && summary_response.contains("managed_summary_requires_compaction_hook"),
            "a managed summary must be refused with the hook code: {summary_response}"
        );
        assert!(
            seen.lock().unwrap().is_empty(),
            "a refused managed summary must send nothing upstream"
        );

        // Missing project scope does not permit a summary on a configured gateway.
        let unmanaged = br#"{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools.\n\nsummarise please\n\nREMINDER: Do NOT call any tools."}]}]}"#;
        let unmanaged_response = send(proxy_port, unmanaged).await;

        assert!(
            unmanaged_response.starts_with("HTTP/1.1 503"),
            "an unscoped summary on a configured gateway must be refused: {}",
            unmanaged_response.lines().next().unwrap_or("")
        );
        assert_eq!(
            seen.lock().unwrap().len(),
            0,
            "no summary on a configured gateway may reach the provider"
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
        use std::sync::atomic::AtomicUsize;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        struct ObserveCalls(Arc<AtomicUsize>);
        #[async_trait]
        impl crate::Transform for ObserveCalls {
            async fn apply(&self, input: &crate::TransformInput) -> crate::TransformResult {
                self.0.fetch_add(1, Ordering::SeqCst);
                crate::IdentityTransform.apply(input).await
            }
        }

        let seen: Arc<std::sync::Mutex<Vec<Vec<u8>>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_for_server = Arc::clone(&seen);
        let (upstream_port, upstream_task, _requests) =
            mock_upstream(true, move |req: Request<Full<Bytes>>| {
                let seen = Arc::clone(&seen_for_server);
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
            })
            .await;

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
        // The compaction hook must install an exact replacement; a provider summary
        // cannot substitute for it, even when this request lacks project scope.
        let summary_response = send(proxy_port, summary).await;
        assert!(summary_response.starts_with(b"HTTP/1.1 503"));
        assert_eq!(
            *seen.lock().unwrap(),
            vec![single.to_vec()],
            "single-message side requests remain byte-honest bypasses; the summary sends nothing"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        proxy_task.abort();
        upstream_task.abort();
        let _ = proxy_task.await;
        let _ = upstream_task.await;
    }

    /// A request asking for a summary of the conversation is neither treated as a turn nor
    /// forwarded.
    ///
    /// It arrives on the same endpoint carrying the same conversation, so only its content
    /// distinguishes it. Letting it reach the transform would change the last message's
    /// identity and reissue its stable id. With the compaction hook it should never be
    /// sent at all, so the gateway refuses it: the transform is never invoked, nothing
    /// reaches the provider, and no note is left claiming a compaction explains the next
    /// replacement, since a refused summary replaces nothing.
    #[tokio::test]
    async fn a_request_to_summarise_the_conversation_is_refused_without_touching_the_transform() {
        use crate::{
            pipeline::TransformPipeline,
            transform::{Transform, TransformInput, TransformOutcome, TransformResult},
        };
        use async_trait::async_trait;
        use std::sync::{atomic::AtomicUsize, Mutex as StdMutex};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        type RecordedExchange = Arc<StdMutex<Option<Vec<u8>>>>;

        let upstream_record: RecordedExchange = Arc::new(StdMutex::new(None));
        let record_for_server = Arc::clone(&upstream_record);
        let (upstream_port, upstream_task, _requests) =
            mock_upstream(false, move |req: Request<Full<Bytes>>| {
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
            })
            .await;

        struct CountingTransform(Arc<AtomicUsize>);
        #[async_trait]
        impl Transform for CountingTransform {
            async fn apply(&self, input: &TransformInput) -> TransformResult {
                self.0.fetch_add(1, Ordering::Relaxed);
                TransformResult {
                    channel2_directive: None,
                    dispatch_observer: None,
                    response_reduce_sink: None,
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
        let mut state = test_proxy_state(upstream_port);
        state.failure = Arc::new(Mutex::new(FailureSink::open(failure_dir.join("f.json"))));
        state.pipeline = pipeline_slot;
        state.compaction_seen = Arc::clone(&compaction_seen);
        state.compaction_observations = state_observations.clone();
        let (proxy_task, proxy_port) = spawn_proxy(state).await;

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
            "the request was refused but not counted, leaving the refusal unobservable"
        );
        assert!(
            !state_observations.would_claim("sess-compact", None, u64::MAX),
            "a refused summary request left a note claiming it explains the next replacement"
        );
        let response = String::from_utf8_lossy(&response).into_owned();
        assert!(
            response.starts_with("HTTP/1.1 503"),
            "the summary request must be refused: {}",
            response.lines().next().unwrap_or("")
        );
        assert!(
            upstream_record.lock().unwrap().is_none(),
            "a refused summary request reached the provider"
        );

        proxy_task.abort();
        let _ = proxy_task.await;
        upstream_task.abort();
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
        assert_rewritten_rejection(400, true).await;
    }

    #[tokio::test]
    async fn rewritten_upstream_422_refuses_rather_than_resending_the_harness_array() {
        assert_rewritten_rejection(422, true).await;
    }

    #[tokio::test]
    async fn rewritten_refusal_without_capture_writes_no_response_capture() {
        assert_rewritten_rejection(400, false).await;
    }

    #[tokio::test]
    async fn peer_refusal_returns_verbatim_400_without_upstream_or_failure() {
        let message = "The tool results kept by protected_tools are larger than this model's context window, so this turn was not sent. Lower the protected_tools counts.";
        assert_transform_refusal(
            crate::TransformOutcome::PeerRefused {
                code: "protected_tool_results_over_limit".into(),
                message: message.into(),
            },
            400,
            serde_json::json!({
                "type": "error",
                "error": { "type": "invalid_request_error", "message": message },
            }),
            true,
        )
        .await;
    }

    #[tokio::test]
    async fn missing_native_tls_roots_refuses_every_turn_without_upstream_bytes() {
        use tokio::io::AsyncReadExt;

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let upstream_port = listener.local_addr().unwrap().port();
        let upstream_bytes = Arc::new(AtomicU64::new(0));
        let recorded = Arc::clone(&upstream_bytes);
        // Count transport bytes, including a TLS ClientHello: an HTTP request recorder
        // alone would miss an attempted dispatch whose TLS handshake failed.
        let upstream_task = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = [0; 4096];
                let count = stream.read(&mut bytes).await.unwrap();
                recorded.fetch_add(count as u64, Ordering::SeqCst);
            }
        });

        for transform_required in [false, true] {
            let mut state = test_proxy_state(upstream_port);
            state.transform_required = transform_required;
            state.upstream.scheme = "https".into();
            state.client = build_upstream_client_with_root_loader(
                &state.upstream,
                rustls::RootCertStore::empty,
            );
            let (proxy_task, proxy_port) = spawn_proxy(state).await;
            let client = build_upstream_client(&Upstream::http_loopback(proxy_port));
            // A second response proves the missing trust store did not kill the listener.
            for body in [
                r#"{"model":"m","messages":[{"role":"user","content":"next"}]}"#,
                r#"{"model":"m","system":"Working directory: /w/p","messages":[{"role":"user","content":"next"}]}"#,
            ] {
                let request = Request::builder()
                    .method("POST")
                    .uri(format!("http://127.0.0.1:{proxy_port}/v1/messages"))
                    .header("content-type", "application/json")
                    .body(Full::new(Bytes::copy_from_slice(body.as_bytes())))
                    .unwrap();
                let response =
                    tokio::time::timeout(Duration::from_secs(5), client.request(request))
                        .await
                        .expect("missing-roots refusal did not complete")
                        .expect("listener must stay up without native TLS roots");
                assert_eq!(
                    response.status(),
                    StatusCode::SERVICE_UNAVAILABLE,
                    "missing-roots refusal HTTP status"
                );
                let bytes = response.into_body().collect().await.unwrap().to_bytes();
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
                    serde_json::json!({
                        "type": "error",
                        "error": { "type": "overloaded_error", "message": "This turn was not sent. Retry later. (upstream TLS unavailable: no usable native CA roots)" }
                    })
                );
                assert_eq!(
                    upstream_bytes.load(Ordering::SeqCst),
                    0,
                    "refusal emitted upstream transport bytes"
                );
            }
            assert!(!proxy_task.is_finished(), "listener exited after refusal");
            proxy_task.abort();
            let _ = proxy_task.await;
        }
        upstream_task.abort();
        let _ = upstream_task.await;
    }

    #[test]
    fn http_loopback_does_not_require_native_tls_roots() {
        let client = build_upstream_client_with_root_loader(&Upstream::http_loopback(1), || {
            panic!("HTTP loopback must not inspect the platform trust store")
        });
        assert_eq!(client.unavailable_reason(), None);
    }

    #[tokio::test]
    async fn unknown_peer_error_returns_503_without_upstream() {
        assert_transform_refusal(
            crate::TransformOutcome::RawOnlyFence("transform error: some_new_code — unknown".into()),
            503,
            serde_json::json!({
                "type": "error",
                "error": {
                    "type": "overloaded_error",
                    "message": "Context management is unavailable, so this turn was not sent. Retry later. (raw_only_fence)",
                },
            }),
            false,
        ).await;
    }

    #[tokio::test]
    async fn unavailable_transform_returns_503_without_upstream() {
        assert_transform_refusal(
            crate::TransformOutcome::Unavailable("peer is down".into()),
            503,
            serde_json::json!({
                "type": "error",
                "error": { "type": "overloaded_error", "message": "Context management is unavailable, so this turn was not sent. Retry later. (unavailable)" },
            }),
            false,
        ).await;
    }

    /// A degraded turn the transform explains is the same retryable refusal, counted
    /// the same way, but the person reads the transform's message instead of the
    /// generic outage text.
    #[tokio::test]
    async fn unavailable_with_message_is_a_retryable_503_carrying_it() {
        let message = "context_ceiling: This conversation reached its context ceiling (cause: view_timeout, size: 9 tokens, window: 5 tokens).";
        assert_transform_refusal(
            crate::TransformOutcome::UnavailableWithMessage(message.into()),
            503,
            serde_json::json!({
                "type": "error",
                "error": { "type": "overloaded_error", "message": message },
            }),
            false,
        )
        .await;
    }

    async fn assert_transform_refusal(
        outcome: crate::TransformOutcome,
        status: u16,
        expected_body: serde_json::Value,
        peer_refused: bool,
    ) {
        use async_trait::async_trait;

        struct Refuse(crate::TransformOutcome);
        #[async_trait]
        impl crate::Transform for Refuse {
            async fn apply(&self, input: &crate::TransformInput) -> crate::TransformResult {
                let mut result = crate::IdentityTransform.apply(input).await;
                result.outcome = self.0.clone();
                result
            }
        }

        let (upstream_port, upstream_task, requests) = mock_upstream(true, |_| async {
            Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(b"unexpected"))))
        })
        .await;
        let state = test_proxy_state(upstream_port);
        let failure = Arc::clone(&state.failure);
        let before = failure.lock().unwrap().state().clone();
        let unavailable = matches!(
            outcome,
            crate::TransformOutcome::Unavailable(_)
                | crate::TransformOutcome::UnavailableWithMessage(_)
        );
        let pipeline = Arc::new(crate::TransformPipeline::new(Box::new(Refuse(outcome))));
        let stats = pipeline.stats();
        *state.pipeline.write().unwrap() = Some(pipeline);
        let (proxy_task, proxy_port) = spawn_proxy(state).await;
        let body = br#"{"model":"m","system":[{"type":"text","text":"Primary working directory: /w/p"}],"messages":[{"role":"user","content":"earlier"},{"role":"assistant","content":"reply"},{"role":"user","content":"next"}]}"#;
        let client = build_upstream_client(&Upstream::http_loopback(proxy_port));
        let request = Request::builder()
            .method("POST")
            .uri(format!("http://127.0.0.1:{proxy_port}/v1/messages"))
            .header("x-claude-code-session-id", "refusal-session")
            .header("content-type", "application/json")
            .body(Full::new(Bytes::copy_from_slice(body)))
            .unwrap();
        let response = tokio::time::timeout(Duration::from_secs(5), client.request(request))
            .await
            .expect("refusal request did not complete")
            .unwrap();
        assert_eq!(response.status().as_u16(), status, "refusal HTTP status");
        let body = tokio::time::timeout(Duration::from_secs(5), response.into_body().collect())
            .await
            .expect("refusal body did not complete")
            .unwrap()
            .to_bytes();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            expected_body,
            "refusal body must preserve the peer message or name the outage"
        );
        assert_eq!(requests.lock().unwrap().len(), 0);
        assert_eq!(stats.turns_observed(), 1);
        assert_eq!(
            stats.peer_refused.load(Ordering::Relaxed),
            u64::from(peer_refused)
        );
        assert_eq!(
            stats.raw_only_fence.load(Ordering::Relaxed),
            u64::from(!peer_refused && !unavailable)
        );
        assert_eq!(
            stats.unavailable.load(Ordering::Relaxed),
            u64::from(unavailable)
        );
        let after = failure.lock().unwrap().state().clone();
        if peer_refused {
            assert_eq!(after.failure_count, before.failure_count);
            assert_eq!(after.last_error, before.last_error);
            assert_eq!(after.last_failure_at_ms, before.last_failure_at_ms);
            assert_eq!(after.last_ok_at_ms, before.last_ok_at_ms);
        } else {
            assert_eq!(after.failure_count, before.failure_count + 1);
        }
        proxy_task.abort();
        upstream_task.abort();
        let _ = proxy_task.await;
        let _ = upstream_task.await;
    }

    async fn assert_rewritten_rejection(rejected_status: u16, capture_enabled: bool) {
        use crate::{
            pipeline::TransformPipeline,
            transform::{Transform, TransformInput, TransformOutcome, TransformResult},
        };
        use async_trait::async_trait;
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
        let calls_server = calls.clone();
        let rows = row_versions.clone();
        let gate_checks = Arc::clone(&gate_was_held);
        let (upstream_port, _upstream_task, _requests) = mock_upstream(true, move |req: Request<Full<Bytes>>| {
            let calls = calls_server.clone();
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
                        "application/json",
                        Bytes::from_static(br#"{"type":"error","error":{"type":"invalid_request_error","message":"private upstream error"}}"#),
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
        }).await;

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
                    channel2_directive: None,
                    dispatch_observer: None,
                    response_reduce_sink: None,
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
        let mut state = test_proxy_state(upstream_port);
        state.capture = if capture_enabled {
            CaptureSink::to_dir(&capture_dir)
        } else {
            CaptureSink::disabled()
        };
        state.failure = Arc::new(Mutex::new(FailureSink::open(capture_dir.join("f.json"))));
        state.pipeline = slot;
        state.usage_store = Some(usage_store.clone());
        state.guidance = guidance;
        state.reduce_sink = reduce_sink_slot;
        state.reduce_stats = Arc::clone(&reduce_stats);

        let (_proxy_task, proxy_port) = spawn_proxy(state).await;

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
        let (_, response_body) = head.split_once("\r\n\r\n").unwrap();
        let expected_body = format!(
            r#"{{"error":{{"message":"The provider received this turn and rejected the transformed request (HTTP {rejected_status}). The original request was not resent.","type":"overloaded_error"}},"type":"error"}}"#
        );
        let expected_wire = format!(
            "{:X}\r\n{}\r\n0\r\n\r\n",
            expected_body.len(),
            expected_body
        );
        assert_eq!(
            response_body.as_bytes(),
            expected_wire.as_bytes(),
            "capturing the provider error must not change the synthetic refusal bytes"
        );
        if capture_enabled {
            let captured = fs::read(capture_dir.join("000-resp-body")).unwrap();
            assert_eq!(captured, br#"{"type":"error","error":{"type":"invalid_request_error","message":"private upstream error"}}"#);
            let meta: serde_json::Value =
                serde_json::from_slice(&fs::read(capture_dir.join("000-resp-meta.json")).unwrap())
                    .unwrap();
            assert_eq!(meta["status"], rejected_status);
            assert_eq!(meta["body_len"], captured.len());
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                assert_eq!(
                    fs::metadata(&capture_dir).unwrap().permissions().mode() & 0o777,
                    0o700
                );
                for name in ["000-resp-body", "000-resp-meta.json"] {
                    assert_eq!(
                        fs::metadata(capture_dir.join(name))
                            .unwrap()
                            .permissions()
                            .mode()
                            & 0o777,
                        0o600
                    );
                }
            }
        } else {
            assert!(!capture_dir.join("000-resp-body").exists());
            assert!(!capture_dir.join("000-resp-meta.json").exists());
        }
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
        if capture_enabled {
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
        }
        let _ = fs::remove_dir_all(capture_dir);
    }

    async fn assert_channel2_delivery_for_status(first_status: u16, expected_report: Option<&str>) {
        use crate::transform::{Channel2Directive, Transform, TransformInput};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        struct NoticeTransform(Arc<Mutex<Vec<Option<String>>>>);
        #[async_trait::async_trait]
        impl Transform for NoticeTransform {
            async fn apply(&self, input: &TransformInput) -> crate::TransformResult {
                let report = input
                    .channel2_ledger
                    .as_ref()
                    .and_then(|ledger| ledger.take_pending_report("channel2-session"));
                self.0.lock().unwrap().push(report);
                let mut result = crate::IdentityTransform.apply(input).await;
                result.conversation_key = Some("channel2-session".to_string());
                result.resolved_conversation_key = Some("channel2-session".to_string());
                result.channel2_directive = Some(Channel2Directive {
                    text: "channel2 notice text".to_string(),
                    directive_id: "notice-1".to_string(),
                });
                result
            }
        }

        let upstream_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let upstream_port = upstream_listener.local_addr().unwrap().port();
        let upstream_bodies = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
        let bodies_for_server = Arc::clone(&upstream_bodies);
        let call_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_for_server = Arc::clone(&call_count);
        let upstream_task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = upstream_listener.accept().await else {
                    break;
                };
                let bodies = Arc::clone(&bodies_for_server);
                let calls = Arc::clone(&calls_for_server);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                        let bodies = Arc::clone(&bodies);
                        let calls = Arc::clone(&calls);
                        async move {
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            bodies.lock().unwrap().push(body.to_vec());
                            let status = if calls.fetch_add(1, Ordering::Relaxed) == 0 {
                                first_status
                            } else {
                                200
                            };
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(status)
                                    .body(Full::new(Bytes::from_static(b"ok")))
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

        let reports = Arc::new(Mutex::new(Vec::new()));
        let pipeline = Arc::new(TransformPipeline::new(Box::new(NoticeTransform(
            Arc::clone(&reports),
        ))));
        let state = compaction_test_state(upstream_port);
        *state.pipeline.write().unwrap() = Some(pipeline);
        let (proxy_task, proxy_port) = spawn_proxy(state).await;
        let request_body = br#"{"model":"m","system":[{"type":"text","text":"Primary working directory: /w/p"}],"messages":[{"role":"user","content":"earlier"},{"role":"assistant","content":"reply"},{"role":"user","content":"next"}]}"#;

        for expected_status in [first_status, 200] {
            let mut client = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
            let head = format!(
                "POST /v1/messages HTTP/1.1\r\n\
                 Host: api.anthropic.com\r\n\
                 X-Claude-Code-Session-Id: channel2-session\r\n\
                 Content-Type: application/json\r\n\
                 Content-Length: {}\r\n\
                 Connection: close\r\n\
                 \r\n",
                request_body.len()
            );
            client.write_all(head.as_bytes()).await.unwrap();
            client.write_all(request_body).await.unwrap();
            let mut response = Vec::new();
            tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut response))
                .await
                .expect("proxy response timed out")
                .unwrap();
            let response = String::from_utf8_lossy(&response);
            assert!(
                response.starts_with(&format!("HTTP/1.1 {expected_status}")),
                "unexpected proxy response status: {response}"
            );
        }

        assert_eq!(
            *reports.lock().unwrap(),
            vec![None, expected_report.map(str::to_string)],
            "the next transform request reported the wrong Channel-2 delivery id"
        );
        {
            // Scoped so the lock is released before the tasks are awaited below.
            let upstream_bodies = upstream_bodies.lock().unwrap();
            assert_eq!(upstream_bodies.len(), 2);
            assert!(upstream_bodies
                .iter()
                .all(|body| { String::from_utf8_lossy(body).contains("channel2 notice text") }));
        }

        proxy_task.abort();
        upstream_task.abort();
        let _ = proxy_task.await;
        let _ = upstream_task.await;
    }

    #[tokio::test]
    async fn channel2_notice_is_not_reported_after_upstream_529() {
        assert_channel2_delivery_for_status(529, None).await;
    }

    #[tokio::test]
    async fn channel2_notice_is_not_reported_after_upstream_500() {
        assert_channel2_delivery_for_status(500, None).await;
    }

    #[tokio::test]
    async fn channel2_notice_is_not_reported_after_upstream_429() {
        assert_channel2_delivery_for_status(429, None).await;
    }

    #[tokio::test]
    async fn channel2_notice_is_reported_after_upstream_200() {
        assert_channel2_delivery_for_status(200, Some("notice-1")).await;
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

        // A custom accept loop injects the transient error that a real listener cannot supply.
        let inner = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = inner.local_addr().unwrap().port();
        let flaky = Arc::new(FlakyListener {
            fail_once: AtomicBool::new(false),
            inner,
        });
        let capture_dir = temp_capture_dir("accept-retry");
        let mut state = test_proxy_state(1);
        state.capture = CaptureSink::to_dir(&capture_dir);
        state.failure = Arc::new(Mutex::new(FailureSink::open(capture_dir.join("f.json"))));
        state.usage_store = None;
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
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (upstream_port, upstream_task, _requests) =
            mock_upstream(true, move |req: Request<Full<Bytes>>| async move {
                let _ = req.into_body().collect().await;
                Ok::<_, Infallible>(
                    Response::builder()
                        .status(200)
                        .header("content-type", "text/event-stream")
                        .body(Full::new(Bytes::from(reduce_sse())))
                        .unwrap(),
                )
            })
            .await;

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
                    channel2_directive: None,
                    dispatch_observer: None,
                    response_reduce_sink: None,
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
        let mut state = test_proxy_state(upstream_port);
        state.failure = Arc::new(Mutex::new(FailureSink::open(failure_dir.join("f.json"))));
        state.pipeline = pipeline_slot;
        state.guidance = guidance_slot;
        state.reduce_sink = sink_slot;
        state.reduce_stats = Arc::clone(&stats);

        let (proxy_task, proxy_port) = spawn_proxy(state).await;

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

        assert!(stats.snapshot().tool_refused_now);

        // A tool-less turn gives no evidence of recovery; the canonical declaration does.
        let mut canonical: serde_json::Value = serde_json::from_slice(drifted).unwrap();
        canonical["tools"][0]["input_schema"]["additionalProperties"] = false.into();
        let mut absent = canonical.clone();
        absent.as_object_mut().unwrap().remove("tools");
        for (body, expected_refused) in [(absent, true), (canonical, false)] {
            let body = serde_json::to_vec(&body).unwrap();
            let mut client = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
            let request = format!(
                "POST /v1/messages HTTP/1.1\r\nHost: api.anthropic.com\r\n\
                 X-Claude-Code-Session-Id: sess-drift\r\nContent-Type: application/json\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            client.write_all(request.as_bytes()).await.unwrap();
            client.write_all(&body).await.unwrap();
            let mut response = Vec::new();
            client.read_to_end(&mut response).await.unwrap();
            assert!(response.starts_with(b"HTTP/1.1 200"));
            assert_eq!(stats.snapshot().tool_refused_now, expected_refused);
            assert_eq!(stats.snapshot().tool_unauthorized, 1);
        }

        proxy_task.abort();
        let _ = proxy_task.await;
        upstream_task.abort();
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
                reduce: Some((
                    sink.clone(),
                    Arc::clone(&stats),
                    "parent␟agent␟7".to_string(),
                    crate::tool_surface::CTX_REDUCE_TOOL_NAME.to_string(),
                )),
                lineage: None,
                completion: None,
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
                reduce: Some((
                    sink.clone(),
                    Arc::clone(&stats),
                    "scope".to_string(),
                    crate::tool_surface::CTX_REDUCE_TOOL_NAME.to_string(),
                )),
                lineage: None,
                completion: None,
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
                reduce: Some((
                    sink.clone(),
                    Arc::clone(&stats),
                    "scope".to_string(),
                    crate::tool_surface::CTX_REDUCE_TOOL_NAME.to_string(),
                )),
                lineage: None,
                completion: None,
            },
        );
        assert!(tee.collect().await.is_err());
        assert!(sink.0.lock().unwrap().is_empty());
        assert_eq!(stats.snapshot().intercepted, 0);
    }

    /// Dropping the runtime joins the finite side-copy parser tasks, so absence of a
    /// queued call is observed after processing, not before a background task gets CPU.
    #[test]
    fn non_200_response_never_queues_reduce_after_processing_finishes() {
        let sink = Arc::new(RecordingReduceSink::default());
        let stats = Arc::new(ReduceStats::default());
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let upstream = StreamBody::new(iter(vec![Ok::<Frame<Bytes>, io::Error>(Frame::data(
                Bytes::from(reduce_sse()),
            ))]));
            TeeBody::new(
                upstream,
                CaptureSink::disabled(),
                None,
                503,
                Vec::new(),
                ResponseRecords {
                    usage: None,
                    reduce: Some((
                        sink.clone(),
                        Arc::clone(&stats),
                        "scope".into(),
                        crate::tool_surface::CTX_REDUCE_TOOL_NAME.into(),
                    )),
                    lineage: None,
                    completion: None,
                },
            )
            .collect()
            .await
            .unwrap();
        });
        drop(runtime);
        assert!(
            sink.0.lock().unwrap().is_empty(),
            "non-200 response enqueued a destructive call"
        );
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
                reduce: Some((
                    sink.clone(),
                    Arc::clone(&stats),
                    "scope".to_string(),
                    crate::tool_surface::CTX_REDUCE_TOOL_NAME.to_string(),
                )),
                lineage: None,
                completion: None,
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
                reduce: None,
                lineage: Some(clean_request),
                completion: None,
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
                reduce: None,
                lineage: Some(error_request),
                completion: None,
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
                reduce: None,
                lineage: Some(lineage_request),
                completion: None,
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

    async fn drain_tee_bytes<B>(tee: &mut TeeBody<B>) -> Vec<u8>
    where
        B: Body<Data = Bytes> + Unpin,
        B::Error: std::fmt::Display,
    {
        let mut received = Vec::new();
        while let Some(frame) = tee.frame().await {
            if let Ok(bytes) = frame.unwrap().into_data() {
                received.extend_from_slice(&bytes);
            }
        }
        received
    }

    /// Successful JSON replies are parsed before delivery; this test checks that their
    /// bytes remain unchanged and each tool-use ID resolves to its request's session.
    #[tokio::test]
    async fn tee_records_non_streamed_tool_use_ids_before_releasing_exact_json() {
        use crate::instance_map::ToolUseResolution;

        let responses = [
            (
                "head-session",
                "toolu_json_head",
                br#" { "type" : "message", "stop_reason":"tool_use", "content" : [{"type":"tool_use","id":"toolu_json_head","name":"Read","input":{}}] } "#
                    .to_vec(),
                usize::MAX,
            ),
            (
                "subagent-session",
                "toolu_json_subagent",
                br#"{"type":"message","stop_reason":"tool_use","content":[{"type":"tool_use","id":"toolu_json_subagent","name":"Read","input":{}}]}"#.to_vec(),
                11,
            ),
        ];
        let map = InstanceMap::new();
        for (session, tool_use_id, body, chunk_size) in responses {
            let frames = body
                .chunks(chunk_size)
                .map(|chunk| Ok::<_, io::Error>(Frame::data(Bytes::copy_from_slice(chunk))))
                .collect::<Vec<_>>();
            let mut tee = TeeBody::new(
                StreamBody::new(iter(frames)),
                CaptureSink::disabled(),
                None,
                200,
                vec![(
                    "content-type".into(),
                    "application/json; charset=utf-8".into(),
                )],
                ResponseRecords {
                    usage: None,
                    reduce: None,
                    lineage: None,
                    completion: None,
                },
            );
            tee.record_tool_uses(map.tool_use_recorder("token", session, 0));

            let first = tee.frame().await.unwrap().unwrap().into_data().unwrap();
            assert_eq!(
                map.resolve_tool_use("token", tool_use_id, Duration::ZERO)
                    .await,
                ToolUseResolution::Session(session.to_owned()),
                "the complete JSON body must be recorded before its first frame is released"
            );
            let mut received = first.to_vec();
            received.extend_from_slice(&drain_tee_bytes(&mut tee).await);
            assert_eq!(received, body, "JSON body bytes changed for {session}");
        }
        assert_eq!(map.tool_use_count(), 2);
    }

    /// A resolver waiting for a tool-use ID wakes when the non-streamed reply is
    /// recorded, rather than timing out after the caller receives the tool call.
    #[tokio::test]
    async fn tee_records_non_streamed_tool_use_ids_and_wakes_waiting_resolution() {
        use crate::instance_map::ToolUseResolution;

        let map = InstanceMap::new();
        let body = br#"{"type":"message","stop_reason":"tool_use","content":[{"type":"tool_use","id":"toolu_json_wait","name":"Read","input":{}}]}"#;
        let frames = vec![Ok::<_, io::Error>(Frame::data(Bytes::from_static(body)))];
        let mut tee = TeeBody::new(
            StreamBody::new(iter(frames)),
            CaptureSink::disabled(),
            None,
            200,
            vec![("content-type".into(), "application/json".into())],
            ResponseRecords {
                usage: None,
                reduce: None,
                lineage: None,
                completion: None,
            },
        );
        tee.record_tool_uses(map.tool_use_recorder("token", "subagent-session", 0));
        let waiting_map = map.clone();
        let waiting = tokio::spawn(async move {
            waiting_map
                .resolve_tool_use("token", "toolu_json_wait", Duration::from_secs(5))
                .await
        });
        tokio::task::yield_now().await;

        let first = tee.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(first.as_ref(), body);
        assert_eq!(
            waiting.await.unwrap(),
            ToolUseResolution::Session("subagent-session".into())
        );
        assert_eq!(drain_tee_bytes(&mut tee).await, Vec::<u8>::new());
        assert_eq!(map.tool_use_count(), 1);
    }

    /// Malformed JSON, a bounded-buffer overflow, and an HTTP error response all pass
    /// through byte-for-byte without creating a conversation binding.
    #[tokio::test]
    async fn tee_forwards_invalid_oversized_and_error_json_without_recording_ids() {
        use crate::instance_map::ToolUseResolution;

        let malformed = b"{not-json".to_vec();
        let mut oversized = br#"{"type":"message","content":[{"type":"tool_use","id":"toolu_json_oversize","name":"Read","input":{}}],"padding":""#.to_vec();
        oversized.resize(oversized.len() + TOOL_USE_JSON_BUFFER_CAP, b'x');
        oversized.extend_from_slice(b"\"}");
        assert!(oversized.len() > TOOL_USE_JSON_BUFFER_CAP);
        let non_message = br#"{"type":"error","content":[{"type":"tool_use","id":"toolu_json_non_message","name":"Read","input":{}}]}"#.to_vec();
        let failed = br#"{"type":"message","content":[{"type":"tool_use","id":"toolu_json_error","name":"Read","input":{}}]}"#.to_vec();

        let map = InstanceMap::new();
        for (status, tool_use_id, body, chunk_size) in [
            (200, "toolu_json_malformed", malformed, 3),
            (200, "toolu_json_non_message", non_message, 13),
            (200, "toolu_json_oversize", oversized, 32 * 1024),
            (500, "toolu_json_error", failed, 17),
        ] {
            let frames = body
                .chunks(chunk_size)
                .map(|chunk| Ok::<_, io::Error>(Frame::data(Bytes::copy_from_slice(chunk))))
                .collect::<Vec<_>>();
            let mut tee = TeeBody::new(
                StreamBody::new(iter(frames)),
                CaptureSink::disabled(),
                None,
                status,
                vec![("content-type".into(), "application/json".into())],
                ResponseRecords {
                    usage: None,
                    reduce: None,
                    lineage: None,
                    completion: None,
                },
            );
            tee.record_tool_uses(map.tool_use_recorder("token", "session", 0));
            assert_eq!(drain_tee_bytes(&mut tee).await, body);
            assert_eq!(
                map.resolve_tool_use("token", tool_use_id, Duration::ZERO)
                    .await,
                ToolUseResolution::Unresolved(
                    crate::instance_map::UnresolvedReason::UnknownToolUse
                ),
                "HTTP {status} must not record {tool_use_id}"
            );
        }
        assert_eq!(map.tool_use_count(), 0);
    }

    /// Each `tool_use` block's id is recorded by the time the frame completing its start
    /// event is handed to the client, because Claude Code can run the tool as soon as it
    /// has that frame. Checked through gzip as well, whose decoder otherwise keeps the
    /// decoded tail of a chunk until the next chunk arrives. A text block is not a tool
    /// call, and a failed response records nothing.
    #[tokio::test]
    async fn tee_records_tool_use_ids_before_handing_their_frame_to_the_client() {
        use crate::instance_map::ToolUseResolution;
        use std::io::Write;

        let first = concat!(
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_tee\",\"name\":\"Read\",\"input\":{}}}\n\n",
        );
        let second = concat!(
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        );
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(first.as_bytes()).unwrap();
        // A sync flush ends the first chunk exactly where the first event's bytes end.
        encoder.flush().unwrap();
        let gzip_split = encoder.get_ref().len();
        encoder.write_all(second.as_bytes()).unwrap();
        let gzip = encoder.finish().unwrap();
        let plain = [first, second].concat().into_bytes();

        for (status, encoding, body, split, recorded) in [
            (200, None, plain.clone(), first.len(), 1),
            (200, Some("gzip"), gzip, gzip_split, 1),
            (500, None, plain, first.len(), 0),
        ] {
            let map = InstanceMap::new();
            let frames = vec![
                Ok::<Frame<Bytes>, io::Error>(Frame::data(Bytes::copy_from_slice(&body[..split]))),
                Ok(Frame::data(Bytes::copy_from_slice(&body[split..]))),
            ];
            let mut headers = vec![("content-type".to_string(), "text/event-stream".to_string())];
            if let Some(encoding) = encoding {
                headers.push(("content-encoding".to_string(), encoding.to_string()));
            }
            let mut tee = TeeBody::new(
                StreamBody::new(iter(frames)),
                CaptureSink::disabled(),
                None,
                status,
                headers,
                ResponseRecords {
                    usage: None,
                    reduce: None,
                    lineage: None,
                    completion: None,
                },
            );
            tee.record_tool_uses(map.tool_use_recorder("tok", "sess-1", 0));
            let _ = tee.frame().await.unwrap().unwrap();
            if recorded == 1 {
                assert_eq!(
                    map.resolve_tool_use("tok", "toolu_tee", Duration::ZERO)
                        .await,
                    ToolUseResolution::Session("sess-1".into()),
                    "{encoding:?}: the id was not recorded before its frame was handed on"
                );
            }
            while tee.frame().await.is_some() {}
            assert_eq!(map.tool_use_count(), recorded, "{status} {encoding:?}");
        }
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

    #[tokio::test]
    async fn streamed_response_records_context_fill_at_eof() {
        use http_body_util::BodyExt;

        let usage_store = UsageStore::new();
        let response = Bytes::from_static(b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":7,\"cache_read_input_tokens\":3,\"cache_creation_input_tokens\":2}}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
        let upstream = StreamBody::new(iter(vec![Ok::<Frame<Bytes>, io::Error>(Frame::data(
            response.clone(),
        ))]));
        let tee = TeeBody::new(
            upstream,
            CaptureSink::disabled(),
            None,
            200,
            vec![("content-type".into(), "text/event-stream".into())],
            ResponseRecords {
                usage: Some(UsageRecord {
                    store: usage_store.clone(),
                    scope_key: "streamed-scope".into(),
                    context_limit: 100,
                    sequence: 1,
                    idle_at_begin: true,
                    counted_bytes: 1000,
                }),
                reduce: None,
                lineage: None,
                completion: None,
            },
        );
        assert_eq!(tee.collect().await.unwrap().to_bytes(), response);
        let fill = usage_store
            .latest("streamed-scope")
            .expect("streamed response records fill");
        assert_eq!(fill.current_total_input_tokens, 12);
        assert_eq!(fill.context_limit_tokens, 100);
    }

    /// The fold scheduler must not act on pressure from a response that never finished. The
    /// opening event already carries input tokens, so a truncated stream looks measured; and
    /// because the pass did not complete, the lineage must still read as idle for whatever
    /// request comes next rather than as having just finished one.
    #[tokio::test]
    async fn truncated_200_stream_records_no_transform_pressure() {
        let dir = temp_capture_dir("partial-200");
        let capture = CaptureSink::to_dir(&dir);
        let exchange_id = capture.next_exchange().unwrap();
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
                    counted_bytes: 1_000,
                }),
                reduce: None,
                lineage: Some(lineage_request),
                completion: None,
            },
        );

        let first = tee.frame().await.unwrap().unwrap();
        assert_eq!(first.into_data().unwrap(), data);
        let second = tee.frame().await.unwrap();
        assert!(
            second.is_err(),
            "the client still sees the upstream body error"
        );

        assert_eq!(
            usage_store.latest(scope_key),
            None,
            "a truncated stream must not become the fill reading the scheduler folds on"
        );
        let successor = observations.begin_request(scope_key, 2, i64::MAX).unwrap();
        assert!(successor.ticket().idle_at_begin);
        assert_eq!(successor.ticket().prev_clean_completed_at_ms, None);
        let captured = fs::read(dir.join("000-resp-body")).unwrap();
        assert_eq!(captured, data.as_ref());
        let _ = fs::remove_dir_all(dir);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn delivery_budget_allows_a_sibling_task_to_progress() {
        use http_body_util::BodyExt;
        use std::sync::atomic::AtomicBool;

        let received = Bytes::from(vec![b'x'; 512 * 1024]);
        let upstream = StreamBody::new(iter(vec![Ok::<Frame<Bytes>, io::Error>(Frame::data(
            received.clone(),
        ))]));
        let tee = TeeBody::new(
            upstream,
            CaptureSink::disabled(),
            None,
            200,
            Vec::new(),
            ResponseRecords {
                usage: None,
                reduce: None,
                lineage: None,
                completion: None,
            },
        );
        let sibling_progressed = Arc::new(AtomicBool::new(false));
        let sibling_flag = Arc::clone(&sibling_progressed);
        tokio::spawn(async move {
            sibling_flag.store(true, Ordering::SeqCst);
        });
        assert_eq!(tee.collect().await.unwrap().to_bytes(), received);
        assert!(
            sibling_progressed.load(Ordering::SeqCst),
            "a continuously Ready response body monopolized the current-thread executor"
        );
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

    mod thinking_binding_wire_tests {
        use super::*;
        use crate::thinking_binding::THINKING_BINDING_BETA;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        const MEMBER: &str = r#""block_binding":{"prefix_mismatch_behavior":"drop_block"}"#;
        const SIGNED_REPLAY: &str = r#"[{"role":"user","content":"hi"},{"role":"assistant","content":[{"type":"thinking","thinking":"hm","signature":"sig=="},{"type":"text","text":"yo"}]},{"role":"user","content":"next"}]"#;

        /// What the mock provider saw: path, every `anthropic-beta` value, body bytes.
        #[derive(Clone, Debug)]
        struct Received {
            path: String,
            betas: Vec<String>,
            body: Vec<u8>,
        }

        impl Received {
            fn has_member(&self) -> bool {
                String::from_utf8_lossy(&self.body).contains(MEMBER)
            }
            fn has_token(&self) -> bool {
                self.betas
                    .iter()
                    .flat_map(|v| v.split(','))
                    .any(|t| t.trim() == THINKING_BINDING_BETA)
            }
        }

        /// A transform that claims to have rewritten the body while returning it as it
        /// came, so the bytes the provider receives differ from the client's only by
        /// what the proxy itself adds afterwards.
        struct RewriteVerbatim;
        #[async_trait::async_trait]
        impl crate::Transform for RewriteVerbatim {
            async fn apply(&self, input: &crate::TransformInput) -> crate::TransformResult {
                crate::TransformResult {
                    channel2_directive: None,
                    dispatch_observer: None,
                    response_reduce_sink: None,
                    outcome: crate::TransformOutcome::Rewritten(input.body.clone()),
                    conversation_key: Some(input.session_id.clone()),
                    resolved_conversation_key: Some(input.session_id.clone()),
                    surface_state: crate::transform::TransformSurfaceState::Inactive,
                    row_version: None,
                    send_permit: None,
                    lineage_request: None,
                }
            }
        }

        struct Request1<'a> {
            path: &'a str,
            instance: bool,
            betas: &'a [&'a str],
            body: Vec<u8>,
        }

        fn body(model: &str, thinking: Option<&str>, messages: &str) -> Vec<u8> {
            let thinking = thinking
                .map(|t| format!(r#""thinking":{t},"#))
                .unwrap_or_default();
            format!(
                r#"{{"model":"{model}","max_tokens":64000,{thinking}"system":[{{"type":"text","text":"Primary working directory: /w/p"}}],"messages":{messages},"stream":true}}"#
            )
            .into_bytes()
        }

        fn managed(body: Vec<u8>, betas: &'static [&'static str]) -> Request1<'static> {
            Request1 {
                path: "/v1/messages",
                instance: true,
                betas,
                body,
            }
        }

        /// Send one request through a fresh proxy with a verbatim-rewriting pipeline and
        /// return what the provider received plus the pipeline's stats.
        async fn exchange(
            request: Request1<'_>,
        ) -> (Option<Received>, Arc<crate::pipeline::TransformStats>) {
            let record: Arc<Mutex<Option<Received>>> = Arc::new(Mutex::new(None));
            let for_server = Arc::clone(&record);
            let (upstream_port, upstream_task, _requests) =
                mock_upstream(false, move |req: Request<Full<Bytes>>| {
                    let record = Arc::clone(&for_server);
                    async move {
                        let path = req.uri().path_and_query().unwrap().as_str().to_string();
                        let betas = req
                            .headers()
                            .get_all("anthropic-beta")
                            .iter()
                            .map(|v| v.to_str().unwrap().to_string())
                            .collect();
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        *record.lock().unwrap() = Some(Received {
                            path,
                            betas,
                            body: body.to_vec(),
                        });
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(200)
                                .body(Full::new(Bytes::from_static(b"data: {}\n\n")))
                                .unwrap(),
                        )
                    }
                })
                .await;

            let pipeline = Arc::new(crate::TransformPipeline::new(Box::new(RewriteVerbatim)));
            let stats = pipeline.stats();
            let state = compaction_test_state(upstream_port);
            *state.pipeline.write().unwrap() = Some(pipeline);
            let (proxy_task, proxy_port) = spawn_proxy(state).await;

            let mut head = format!(
                "POST {} HTTP/1.1\r\nHost: localhost\r\nX-Claude-Code-Session-Id: binding\r\n",
                request.path
            );
            if request.instance {
                head.push_str("X-Ck-Instance: fixture-instance\r\n");
            }
            for beta in request.betas {
                head.push_str(&format!("anthropic-beta: {beta}\r\n"));
            }
            head.push_str(&format!(
                "Content-Length: {}\r\nConnection: close\r\n\r\n",
                request.body.len()
            ));
            let mut socket = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
            socket.write_all(head.as_bytes()).await.unwrap();
            socket.write_all(&request.body).await.unwrap();
            let mut response = Vec::new();
            tokio::time::timeout(Duration::from_secs(5), socket.read_to_end(&mut response))
                .await
                .unwrap()
                .unwrap();
            assert!(
                response.starts_with(b"HTTP/1.1 200"),
                "the exchange must succeed: {}",
                String::from_utf8_lossy(&response)
            );

            proxy_task.abort();
            let _ = proxy_task.await;
            upstream_task.abort();
            let _ = upstream_task.await;
            let received = record.lock().unwrap().clone();
            (received, stats)
        }

        /// The upstream bytes with the inserted member removed, for a byte comparison
        /// against the client's body.
        fn without_member(spliced: &[u8], inserted: &str) -> Vec<u8> {
            let text = String::from_utf8(spliced.to_vec()).unwrap();
            assert_eq!(text.matches(inserted).count(), 1, "exactly one insertion");
            text.replacen(inserted, "", 1).into_bytes()
        }

        #[tokio::test]
        async fn opus_5_5_managed_turn_reaches_the_provider_with_member_and_appended_token() {
            let raw = body(
                "claude-opus-5-5",
                Some(r#"{"type":"adaptive"}"#),
                SIGNED_REPLAY,
            );
            let (received, stats) = exchange(managed(
                raw.clone(),
                &["claude-code-20250219,oauth-2025-04-20"],
            ))
            .await;
            let received = received.expect("the provider must receive the turn");
            assert_eq!(received.path, "/v1/messages");
            assert!(String::from_utf8_lossy(&received.body)
                .contains(&format!(r#""thinking":{{"type":"adaptive",{MEMBER}}}"#)));
            assert_eq!(
                String::from_utf8_lossy(&without_member(&received.body, &format!(",{MEMBER}"))),
                String::from_utf8_lossy(&raw),
                "every byte outside the inserted member must be the client's"
            );
            assert_eq!(
                received.betas,
                vec![format!(
                    "claude-code-20250219,oauth-2025-04-20,{THINKING_BINDING_BETA}"
                )],
                "the token is appended to the existing value, once"
            );
            assert_eq!(stats.turns_observed(), 1);
            assert_eq!(stats.binding_controls_set(), 1);
            assert_eq!(stats.binding_controls_preserved(), 0);
            assert_eq!(stats.binding_controls_failed(), 0);
        }

        #[tokio::test]
        async fn fable_5_1_managed_turn_gets_the_header_created_when_absent() {
            let raw = body(
                "claude-fable-5-1-20260901",
                Some(r#"{"type":"enabled","budget_tokens":2048}"#),
                SIGNED_REPLAY,
            );
            let (received, stats) = exchange(managed(raw.clone(), &[])).await;
            let received = received.expect("the provider must receive the turn");
            assert_eq!(
                String::from_utf8_lossy(&without_member(&received.body, &format!(",{MEMBER}"))),
                String::from_utf8_lossy(&raw)
            );
            assert_eq!(received.betas, vec![THINKING_BINDING_BETA.to_string()]);
            assert_eq!(stats.binding_controls_set(), 1);
        }

        #[tokio::test]
        async fn a_token_the_client_already_sent_is_not_duplicated() {
            let raw = body(
                "claude-opus-5-5",
                Some(r#"{"type":"adaptive"}"#),
                SIGNED_REPLAY,
            );
            let (received, _) = exchange(managed(
                raw.clone(),
                &[
                    "claude-code-20250219",
                    "thinking-binding-controls-2026-08-01",
                ],
            ))
            .await;
            let received = received.unwrap();
            assert!(received.has_member());
            assert_eq!(
                received.betas,
                vec![
                    "claude-code-20250219".to_string(),
                    THINKING_BINDING_BETA.to_string()
                ],
                "headers already carrying the token go out unchanged"
            );
        }

        #[tokio::test]
        async fn a_client_block_binding_is_forwarded_byte_for_byte_and_counted_preserved() {
            let raw = body(
                "claude-opus-5-5",
                Some(r#"{"type":"adaptive","block_binding":{"prefix_mismatch_behavior":"error"}}"#),
                SIGNED_REPLAY,
            );
            let betas: &[&str] = &["claude-code-20250219,thinking-binding-controls-2026-08-01"];
            let (received, stats) = exchange(managed(raw.clone(), betas)).await;
            let received = received.unwrap();
            assert_eq!(
                String::from_utf8_lossy(&received.body),
                String::from_utf8_lossy(&raw)
            );
            assert_eq!(received.betas, vec![betas[0].to_string()]);
            assert_eq!(stats.turns_observed(), 1);
            assert_eq!(stats.binding_controls_preserved(), 1);
            assert_eq!(stats.binding_controls_set(), 0);
        }

        #[tokio::test]
        async fn thinking_without_a_type_goes_out_unchanged_without_a_control() {
            let raw = body("claude-opus-5-5", Some(r#""adaptive""#), SIGNED_REPLAY);
            let (received, stats) = exchange(managed(raw.clone(), &["claude-code-20250219"])).await;
            let received = received.unwrap();
            assert_eq!(
                String::from_utf8_lossy(&received.body),
                String::from_utf8_lossy(&raw)
            );
            assert_eq!(received.betas, vec!["claude-code-20250219".to_string()]);
            assert_eq!(stats.turns_observed(), 1);
            assert_eq!(stats.binding_controls_failed(), 0);
            assert_eq!(stats.binding_controls_set(), 0);
        }

        #[tokio::test]
        async fn failed_binding_control_forwards_original_bytes_and_headers_and_counts_failure() {
            let raw = body(
                "claude-opus-5-5",
                Some(r#"{"type":"adaptive"}"#),
                SIGNED_REPLAY,
            );
            // Preserve the helper's working-directory system text so the proxy can resolve
            // project scope. The control is spliced into the first thinking object, but the
            // JSON parser uses the second thinking object, making the planner return Failed.
            let raw = String::from_utf8(raw)
                .unwrap()
                .replacen(
                    r#""thinking":{"type":"adaptive"},"#,
                    r#""thinking":{"type":"adaptive"},"thinking":{"type":"adaptive"},"#,
                    1,
                )
                .into_bytes();
            assert!(matches!(
                crate::thinking_binding::plan_thinking_binding_control(
                    &raw,
                    &["claude-code-20250219"]
                ),
                crate::thinking_binding::BindingControl::Failed(_)
            ));
            let (received, stats) = exchange(managed(raw.clone(), &["claude-code-20250219"])).await;
            let received = received.unwrap();
            assert_eq!(
                received.body, raw,
                "a failed splice must never reach upstream"
            );
            assert_eq!(received.betas, vec!["claude-code-20250219".to_string()]);
            assert_eq!(stats.binding_controls_failed(), 1);
            assert_eq!(stats.binding_controls_set(), 0);
            assert_eq!(stats.turns_observed(), 1);
        }

        #[tokio::test]
        async fn turns_outside_the_qualifying_shape_are_forwarded_untouched() {
            let first_turn =
                r#"[{"role":"user","content":"hi"},{"role":"user","content":"again"}]"#;
            let cases: Vec<(&str, Request1<'static>)> = vec![
                (
                    "claude-sonnet-5",
                    managed(
                        body(
                            "claude-sonnet-5",
                            Some(r#"{"type":"adaptive"}"#),
                            SIGNED_REPLAY,
                        ),
                        &["x-1"],
                    ),
                ),
                (
                    "claude-opus-5",
                    managed(
                        body(
                            "claude-opus-5",
                            Some(r#"{"type":"adaptive"}"#),
                            SIGNED_REPLAY,
                        ),
                        &["x-1"],
                    ),
                ),
                (
                    "thinking disabled",
                    managed(
                        body(
                            "claude-opus-5-5",
                            Some(r#"{"type":"disabled"}"#),
                            SIGNED_REPLAY,
                        ),
                        &["x-1"],
                    ),
                ),
                (
                    "no thinking field",
                    managed(body("claude-opus-5-5", None, SIGNED_REPLAY), &["x-1"]),
                ),
                (
                    "no signed thinking replayed",
                    managed(
                        body(
                            "claude-opus-5-5",
                            Some(r#"{"type":"adaptive"}"#),
                            first_turn,
                        ),
                        &["x-1"],
                    ),
                ),
                (
                    "side request without the wrapper's instance token",
                    Request1 {
                        path: "/v1/messages",
                        instance: false,
                        betas: &["x-1"],
                        body: body(
                            "claude-opus-5-5",
                            Some(r#"{"type":"adaptive"}"#),
                            SIGNED_REPLAY,
                        ),
                    },
                ),
                (
                    "count_tokens",
                    Request1 {
                        path: "/v1/messages/count_tokens?beta=true",
                        instance: true,
                        betas: &["x-1"],
                        body: body(
                            "claude-opus-5-5",
                            Some(r#"{"type":"adaptive"}"#),
                            SIGNED_REPLAY,
                        ),
                    },
                ),
            ];
            for (label, request) in cases {
                let raw = request.body.clone();
                let (received, stats) = exchange(request).await;
                let received = received.unwrap_or_else(|| panic!("{label}: nothing forwarded"));
                assert_eq!(
                    String::from_utf8_lossy(&received.body),
                    String::from_utf8_lossy(&raw),
                    "{label}: body must be the client's"
                );
                assert_eq!(
                    received.betas,
                    vec!["x-1".to_string()],
                    "{label}: header untouched"
                );
                assert_eq!(
                    stats.binding_controls_set()
                        + stats.binding_controls_preserved()
                        + stats.binding_controls_failed(),
                    0,
                    "{label}: nothing to count"
                );
            }
        }

        /// The body member is a 400 without its header token, so the provider must never
        /// see one without the other on a turn this gateway changed.
        #[tokio::test]
        async fn field_and_header_are_never_sent_apart() {
            let requests = vec![
                managed(
                    body(
                        "claude-opus-5-5",
                        Some(r#"{"type":"adaptive"}"#),
                        SIGNED_REPLAY,
                    ),
                    &["a-1,b-2"],
                ),
                managed(
                    body(
                        "claude-fable-5-1",
                        Some(r#"{"type":"enabled","budget_tokens":1024}"#),
                        SIGNED_REPLAY,
                    ),
                    &[],
                ),
                managed(
                    body(
                        "claude-sonnet-5",
                        Some(r#"{"type":"adaptive"}"#),
                        SIGNED_REPLAY,
                    ),
                    &["a-1"],
                ),
            ];
            let expect_control = [true, true, false];
            for (request, expected) in requests.into_iter().zip(expect_control) {
                let (received, _) = exchange(request).await;
                let received = received.unwrap();
                assert_eq!(
                    received.has_member(),
                    received.has_token(),
                    "member and token must travel together: member={} token={}",
                    received.has_member(),
                    received.has_token()
                );
                assert_eq!(received.has_member(), expected);
            }
        }
    }
}
