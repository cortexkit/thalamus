//! `SubcTransform` decodes the received Anthropic request into CK, routes it to
//! Magic Context over daemon IPC, and applies the complete returned message array.
//!
//! Flow (see `docs/u0-full-array-apply-design.md`):
//!   decode(raw) → strip leading top-level system → assign per-message mids →
//!   submit v2 `{mid, ordinal, ck}` envelope with fingerprint and usage → validate
//!   the complete response → place bounded provider cache markers → encode the full
//!   CK array through `broca-provider` → replace only the raw top-level `messages`
//!   value → Rewritten. This applies on every healthy pass, including no-fold passes.
//!
//! Degrade never fails the turn and feeds `thalamus-core`'s forwarding decision:
//!   - Decode errors and transport failures → Unavailable.
//!   - Module code `store_unavailable` → Unavailable.
//!   - `transform_failed`, unknown module codes, malformed response envelopes,
//!     encode failures, and provider-invalid output → RawOnlyFence.
//!   - `need_full_sync` → RawOnlyFence.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use broca_ck::{CkMessage, Role};
use broca_provider::families::anthropic_decode;
use serde::{Deserialize, Serialize};
use subc_client_rs::{CallError, CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_core::{
    compaction_observation::CompactionObservations,
    descent_edge::{DescentEdgeStore, WireHop},
    AtomicCommandBind, BoundCommand, CommandWakeSink, DeferredCommandStore, LineageSendPermit,
    MidStore, ResponseObservationStore, RowVersionObservation, RowVersionTracker, Transform,
    TransformInput, TransformOutcome, TransformResult, TransformUsage, UsageStore,
};

use crate::ck_map::{
    apply_cc_cache_markers, content_fingerprint_ck, decide_ttl, identity_fingerprint_ck,
    marker_policy_for, strip_transport_cache_directives, TtlDecision,
};

pub const HARNESS_CLAUDE_CODE: &str = "claude-code";
pub(crate) const SERIALIZER_PROFILE: &str = "claude-code-anthropic";

/// Build the per-model configuration key from the model id in the request body.
///
/// The model id is passed through verbatim apart from case: the consumer resolves a key
/// by stripping dash segments progressively, so a dated id like
/// `claude-sonnet-5-20260101` falls back to `claude-sonnet-5` on its own. Aliasing or
/// trimming here would hide the real id from that walk and from anyone reading a capture.
fn model_key(wire_model_id: &str) -> Option<String> {
    thalamus_core::transform::anthropic_model_key(wire_model_id)
}

/// Compatibility pins for the `claude-code-anthropic` profile, plus one frozen legacy
/// client-prefix member. The expected epochs are checked against Magic Context's status
/// response at attach; the legacy member preserves the opaque client render identity:
///   - `PROFILE_EPOCH`: the message-composition format version asserted at attach. It is
///     NOT a wire member: the render config carries `LEGACY_RENDER_CONFIG_PE` instead, so
///     this pin can track the compaction module's format without changing the bytes that
///     define the client's render identity. Bumping the two together would force a second,
///     redundant hard fold on every live session for a format change that is already
///     self-coordinated on the other side.
///   - `EXPECTED_TAGGER_EPOCH`: the off-wire tagger-feature status assertion.
///   - `LEGACY_RENDER_CONFIG_TF` (`tf`): the frozen client-prefix member.
///   - `MEMORY_RENDER_EPOCH` (`mre`): the m0 memory-block render format version.
///   - `COMPARTMENT_RENDER_EPOCH` (`cre`): the m0/m1 compartment render format version.
///
/// Only `pe` and a frozen legacy `tf` member are sent in the render_config string below.
/// Magic Context folds its current tagger-feature epoch into its own effective identity;
/// changing the opaque client `tf1` prefix during the same epoch rollout would cause a
/// second HARD pass. `mre` and `cre` are also module-owned effective-identity members.
/// This build checks all four current epochs at attach: a STRUCTURAL problem (a field
/// absent or unparseable) means the binaries cannot agree on the format → disable the
/// transform, forward raw; a pure VALUE difference (present, parseable, but != the pin)
/// is logged loudly but does NOT disable — magic-context self-coordinates a
/// content-only recomposition for every version bump, so the served bytes stay correct
/// and a difference only means this build's expectations are stale and it should be
/// rebuilt. Change these ONLY in a deploy coordinated with magic-context.
pub const PROFILE_EPOCH: u32 = 3;
/// Off-wire compatibility assertion for Magic Context's active tagger feature set.
pub const EXPECTED_TAGGER_EPOCH: u32 = 4;
/// Frozen opaque client-prefix member. Do not change this when the status pin changes.
const LEGACY_RENDER_CONFIG_TF: u32 = 1;
/// Frozen opaque client-prefix member, mirroring `LEGACY_RENDER_CONFIG_TF`.
///
/// The wire `pe` member and the off-wire [`PROFILE_EPOCH`] status pin are deliberately
/// separate constants even though they currently hold the same value. `render_config` is
/// an input to Magic Context's fold discipline, so changing any member forces a hard fold;
/// Magic Context ALSO self-coordinates one hard fold internally whenever it bumps its own
/// profile epoch. Were the wire member to track the status pin, raising the pin to match a
/// Magic Context bump would move `pe` on the wire and force a SECOND, redundant fold on
/// every live session. Keeping the wire member frozen means the status pin can be raised
/// to clear an attach-time value skew without emitting a single different request byte.
const LEGACY_RENDER_CONFIG_PE: u32 = 1;
pub const MEMORY_RENDER_EPOCH: u32 = 2;
pub const COMPARTMENT_RENDER_EPOCH: u32 = 2;

/// Build the render_config v2 string: `{profile}␟{harness}␟pe{pe}␟tf{tf}␟g{g16}`,
/// U+241F-joined, no spaces. This string is an input to MC's fold discipline (stored
/// per session as `last_render_config`): any member changing forces one coordinated
/// HARD fold. `g16` is the selected guidance variant's frozen content-hash prefix,
/// or `"0"` when that variant has no guidance. It remains stable within a variant.
/// `tf` is a frozen request-local surface member, not the MC-owned format epoch. A
/// false/true surface transition intentionally changes both `tf` and `g`, forcing the
/// coordinated hard pass.
pub fn build_render_config(guidance_hash16: &str, tool_present: bool) -> String {
    let legacy_surface_tf = if tool_present {
        LEGACY_RENDER_CONFIG_TF
    } else {
        0
    };
    format!(
            "{SERIALIZER_PROFILE}\u{241f}{HARNESS_CLAUDE_CODE}\u{241f}pe{LEGACY_RENDER_CONFIG_PE}\u{241f}tf{legacy_surface_tf}\u{241f}g{guidance_hash16}"
        )
}

/// One submitted message on the transform wire: the `{mid, ordinal, ck}` envelope
/// (mid/ordinal are sidecar fields, never part of the rendered CK).
#[derive(Debug, Clone, Serialize)]
struct WireMessage<'a> {
    mid: String,
    ordinal: u64,
    ck: &'a CkMessage,
}

/// The v2 transform request (mirrors MC's TransformRequest — the fields thalamus
/// sends; MC-owned fields it ignores are omitted). `usage` and
/// `full_array_fingerprint` are sent for request/response correlation.
#[derive(Debug, Clone, Serialize)]
struct TransformRequest<'a> {
    /// Explicit native assistant-turn continuation hint; never inferred from rewritten history.
    mid_turn: bool,
    kind: &'static str,
    v: u32,
    serializer_profile: &'static str,
    session_id: &'a str,
    render_config: String,
    tool_present: bool,
    /// The `provider/model` this turn is bound for, so the consumer can resolve the
    /// user's per-model thresholds and cache TTL instead of falling back to defaults.
    ///
    /// Absent on any request that is not a conversational turn. A harness side request --
    /// naming a conversation, probing a quota -- carries a model field of its own, and
    /// letting one through would re-key the whole session's configuration from a call the
    /// user never made. Absent and null both mean "unknown model, use defaults", which is
    /// the behaviour that predates this field.
    #[serde(skip_serializing_if = "Option::is_none")]
    model_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prev_response_completed_at_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_observed_at_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    full_array_fingerprint: Option<String>,
    messages: Vec<WireMessage<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    usage: Option<WireUsage>,
    /// The two ceilings this request is scheduled against.
    ///
    /// Sent alongside `usage.context_limit_tokens` rather than replacing it: that field
    /// still drives the consumer's bands, and this one only supplies the wall they had
    /// no way to see. Keeping both for a deploy means a wrong derivation here can break
    /// the wall or the bands, never both at once, so a fault points at which side of the
    /// contract produced it.
    #[serde(skip_serializing_if = "Option::is_none")]
    geometry: Option<WireGeometry>,
    /// The notice this gateway delivered on the previous pass for this conversation.
    ///
    /// Sent only after that pass reached the provider, so a refused or fenced pass never
    /// reports a delivery -- the one failure the module's re-serve cannot repair. Absent
    /// means nothing is waiting, and the module keeps serving whatever it holds.
    #[serde(skip_serializing_if = "Option::is_none")]
    channel2_delivered_id: Option<String>,
    /// The conversation this request's history replaced, when it replaced one.
    ///
    /// Flattened so an ordinary turn sends no descent fields at all rather than a nest
    /// of nulls, and so a reader that predates them is unaffected.
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    descent: Option<WireDescent>,
}

/// What the far side needs to carry a replaced conversation's history forward.
#[derive(Debug, Clone, Serialize)]
struct WireDescent {
    /// Always true when present. Sent explicitly because the far side's default for an
    /// absent field is false, and an absent group and an explicit false must mean the
    /// same thing.
    lineage_switched: bool,
    descent_edge_id: u64,
    prior_conversation_key: String,
    prior_epoch: u64,
    new_epoch: u64,
    /// The replacements this link covers, oldest first, bounded. The far side walks
    /// them newest-first for one it already holds work against.
    constituents: Vec<WireHop>,
    /// Whether every replacement in the run followed a summary request. False means at
    /// least one is unexplained, and history must not be carried across it.
    compaction_observed: bool,
}

#[derive(Debug, Clone, Serialize)]
struct WireUsage {
    current_total_input_tokens: u64,
    context_limit_tokens: u64,
}

/// Where this request should be folded, and where it can no longer be sent at all.
///
/// Every host that produces these requests fills this same structure from its own
/// resolution, so the consumer reads one shape no matter which harness sent the request.
/// The values are resolved here because they follow the request's headers rather than
/// its model id.
/// A context-pressure notice on the response, for the gateway to write into the request
/// it is about to forward.
#[derive(Debug, Clone, Deserialize)]
struct WireChannel2Directive {
    text: String,
    directive_id: String,
}

#[derive(Debug, Clone, Serialize)]
struct WireGeometry {
    usable_soft: u64,
    usable_hard: u64,
    derivation: String,
}

/// The v2 transform response (the fields thalamus reads; MC diagnostics are
/// ignored via serde's unknown-field default).
#[derive(Debug, Clone, Deserialize)]
struct TransformResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    d5_carry: Option<Box<serde_json::value::RawValue>>,
    status: String,
    /// A pressure notice for the gateway to deliver, when the module wants one shown.
    #[serde(default)]
    channel2_directive: Option<WireChannel2Directive>,
    #[serde(default)]
    full_array_fingerprint: Option<String>,
    #[serde(default)]
    coverage_ordinal: Option<u64>,
    #[serde(default)]
    boundary_id: Option<String>,
    #[serde(default)]
    ck_messages: Option<Vec<CkMessage>>,
    #[serde(default)]
    surface_state: FieldPresence<WireSurfaceState>,
    #[serde(default)]
    row_version: FieldPresence<u64>,
    /// The descent link the far side finished with, if it finished one.
    ///
    /// Names the exact link, so an answer arriving after a newer replacement retired
    /// that link matches nothing and is discarded rather than clearing work it never
    /// covered.
    #[serde(default)]
    lineage_switch_consumed_id: Option<u64>,
    /// What the far side did with the descent it finished.
    ///
    /// The acknowledgement alone cannot say: a link is retired whether its history was
    /// carried forward or the descent was refused outright, because a refused link must
    /// not be sent forever. So an acknowledgement without this reads identically in both
    /// cases, and the favourable reading is the tempting one.
    ///
    /// Optional because a peer that predates the field sends nothing, and treating
    /// silence as either outcome would be inventing the answer.
    #[serde(default)]
    lineage_descent_disposition: Option<String>,
    /// The last ordinal used by the conversation this one continues, when it continues
    /// one.
    ///
    /// Present exactly when the far side's ordinals are in the continued numbering, so
    /// absence is a statement rather than a gap: a conversation with nothing behind it
    /// counts from the beginning. Without it the two sides can only agree by their
    /// numbers happening to coincide, which is not the same as agreeing about what the
    /// numbers mean.
    #[serde(default)]
    ordinal_continuation_base: Option<u64>,
    /// The cache lifetime the compaction module wants on the markers this gateway places.
    ///
    /// Three states, and the third is why this is not a bare string: ABSENT means the
    /// module expresses no policy and the harness's own authored policy is kept; `""`
    /// means the module explicitly wants the provider default; a value means place it.
    /// Collapsing absent and `""` would let a future module change silently take over a
    /// leg that was deliberately left inheriting.
    #[serde(default)]
    cache_ttl: Option<String>,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum WireSurfaceState {
    Inactive,
    Transition,
    Active,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum FieldPresence<T> {
    #[default]
    Missing,
    Null,
    Value(T),
}

impl<'de, T> Deserialize<'de> for FieldPresence<T>
where
    T: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Ok(match Option::<T>::deserialize(deserializer)? {
            Some(value) => Self::Value(value),
            None => Self::Null,
        })
    }
}

/// Fill-tiered request deadlines for the compaction transform, keyed on the
/// request's context fill. These are CO-OWNED contract constants sourced from
/// `magic-context`'s `mc-module::historian` and consumed VERBATIM (no consumer-side
/// margin arithmetic) — a retune propagates by re-vendoring the value here, never a
/// silent divergence. See the tier logic in [`request_budget`].
///
/// Below the emergency fill the transform NEVER blocks the request on model work
/// (magic-context fires the summarizer async, between passes), so a multi-minute
/// wait there is a wedge, not a working fold: this shorter budget turns a wedge
/// stall from ~22 minutes into 2. It also covers unknown fill (first pass / no usage
/// history), where the session is nearly always small.
const MAX_NONEMERGENCY_REQUEST_BUDGET: Duration = Duration::from_secs(120);

/// The request budget at emergency fill (`>= EMERGENCY_PERCENTAGE`). At emergency,
/// magic-context runs inline compaction that legitimately takes minutes, AND
/// forwarding the raw request would overflow the context — so waiting beats failing.
/// Unchanged from the original single-timeout backstop.
const MAX_EMERGENCY_REQUEST_BUDGET: Duration = Duration::from_secs(1500);

/// The context-fill percentage at or above which magic-context enters emergency
/// (inline) compaction — mirrors `magic-context`'s `scheduler::EMERGENCY_PERCENTAGE`.
/// Computing fill from the same wire `usage` magic-context tiers on means this
/// proxy's tier selection and magic-context's emergency determination agree by
/// construction.
const EMERGENCY_PERCENTAGE: f64 = 95.0;

/// What happened to the compaction module's cache-lifetime policy on each pass.
///
/// `rejected` is the load-bearing one. A module that sends a value this gateway cannot
/// render leaves the leg on the harness's authored policy -- which is exactly what a
/// module sending NOTHING produces, so without this counter a broken policy and an absent
/// one are the same observation. `last_rejected` names the disagreement so it can be
/// fixed rather than merely noticed.
#[derive(Debug, Default)]
pub struct TtlStats {
    pub authored: AtomicU64,
    pub provider_default: AtomicU64,
    pub inherited: AtomicU64,
    pub rejected: AtomicU64,
    last_rejected: std::sync::Mutex<Option<String>>,
    last_authored: std::sync::Mutex<Option<String>>,
}

impl TtlStats {
    fn record(&self, decision: TtlDecision) {
        let counter = match decision {
            // Record which lifetime was placed, not only that one was. A five-minute
            // marker and an hour-long one are the same row otherwise, so a request
            // shortening the cache twelvefold reads exactly like one holding it steady.
            TtlDecision::Authored(ttl) => {
                if let Ok(mut slot) = self.last_authored.lock() {
                    *slot = Some(ttl.to_string());
                }
                &self.authored
            }
            TtlDecision::ProviderDefault => &self.provider_default,
            TtlDecision::Inherit => &self.inherited,
            TtlDecision::Rejected(reason) => {
                if let Ok(mut slot) = self.last_rejected.lock() {
                    *slot = Some(reason.to_string());
                }
                &self.rejected
            }
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// The reason the most recent unrenderable policy was refused, if there was one.
    pub fn last_rejected(&self) -> Option<String> {
        self.last_rejected.lock().ok().and_then(|slot| slot.clone())
    }

    /// The most recent cache lifetime actually placed on a marker.
    pub fn last_authored(&self) -> Option<String> {
        self.last_authored.lock().ok().and_then(|slot| slot.clone())
    }
}

/// Per-tier deadline-trip counters for `proxy.status`. A trip in the NONEMERGENCY
/// tier is a wedge caught (working as designed — a below-emergency request should
/// never take minutes). A trip in the EMERGENCY tier is either a genuinely
/// pathological fold or a wrong budget — the two must be distinguishable at a
/// glance, so they are counted separately rather than as one "timeout" number.
#[derive(Debug, Default)]
pub struct DeadlineStats {
    pub nonemergency_trips: AtomicU64,
    pub emergency_trips: AtomicU64,
}

impl DeadlineStats {
    /// A snapshot `(nonemergency_trips, emergency_trips)` for `proxy.status`.
    pub fn snapshot(&self) -> (u64, u64) {
        (
            self.nonemergency_trips.load(Ordering::Relaxed),
            self.emergency_trips.load(Ordering::Relaxed),
        )
    }
}

/// The request budget for a fill signal: emergency fill gets the long inline budget,
/// everything else (including UNKNOWN fill — no usage yet) gets the short
/// non-emergency budget. Returns the budget and whether it is the emergency tier
/// (for trip attribution).
fn request_budget(usage: Option<TransformUsage>) -> (Duration, bool) {
    let is_emergency = usage
        .filter(|u| u.context_limit_tokens > 0)
        .map(|u| {
            100.0 * u.current_total_input_tokens as f64 / u.context_limit_tokens as f64
                >= EMERGENCY_PERCENTAGE
        })
        .unwrap_or(false);
    if is_emergency {
        (MAX_EMERGENCY_REQUEST_BUDGET, true)
    } else {
        (MAX_NONEMERGENCY_REQUEST_BUDGET, false)
    }
}

fn record_deadline_trip(stats: &DeadlineStats, is_emergency: bool) {
    let counter = if is_emergency {
        &stats.emergency_trips
    } else {
        &stats.nonemergency_trips
    };
    counter.fetch_add(1, Ordering::Relaxed);
}

async fn call_with_budget<F>(
    call: F,
    budget: Duration,
    is_emergency: bool,
    deadline_stats: &DeadlineStats,
) -> Result<Vec<u8>, TransformOutcome>
where
    F: Future<Output = Result<Vec<u8>, CallError>>,
{
    let started = Instant::now();
    match tokio::time::timeout(budget, call).await {
        Ok(Ok(bytes)) => Ok(bytes),
        // A module Error frame can mean either a handler-signaled outage or a
        // correctness rejection. Both refuse the turn, so the choice here decides which
        // counter moves rather than what the caller is served, and the two counters are
        // read for different questions: `raw_only_fence` means the payload was wrong,
        // `unavailable` means the peer could not answer. Filing an outage under the
        // correctness counter costs nothing today and costs a diagnosis later, when it
        // can no longer separate a corrupt response from a peer restart.
        //
        // The four storage codes are named rather than prefix-matched. They are Magic
        // Context's storage-availability family: the store is opening, waiting on its
        // lease, failed to open, or absent. None of them say anything about the response,
        // so all of them are outages. A future `store_`-prefixed code is deliberately not
        // covered: matching a shape would classify a code this build has never seen,
        // where the unknown arm makes someone decide. `transform_failed` is the
        // correctness rejection. Unknown codes stay on the raw-only side because one may
        // be reporting a bad payload, and that is the side where being wrong is safe.
        //
        // Outage does not mean transient. `store_open_failed` is terminal for the peer's
        // process: it stops retrying the open, and a schema or corruption arm needs an
        // operator. The other three clear on their own. That difference decides whether
        // to wait or to escalate, and it survives in the reason text below, surfaced as
        // `last_unavailable_reason`. It is deliberately not branched on here, because
        // the peer's message wording would become a wire contract this build depends on.
        //
        // A module that is down entirely never produces a Module frame — that arrives
        // transport-tier (NotSent / OutcomeUnknown) and stays Unavailable below.
        Ok(Err(CallError::Module(err))) => {
            let reason = format!("transform error: {} — {}", err.code, err.message);
            match err.code.as_str() {
                "store_unavailable" | "store_opening" | "store_lease_wait"
                | "store_open_failed" => Err(TransformOutcome::Unavailable(reason)),
                "transform_failed" => Err(TransformOutcome::RawOnlyFence(reason)),
                _ => Err(TransformOutcome::RawOnlyFence(reason)),
            }
        }
        Ok(Err(other)) => {
            // Attribute a deadline trip to its tier: an error at/after the budget is
            // the deadline firing (nonemergency trip = wedge caught; emergency trip =
            // pathological fold or wrong budget). A faster error is an ordinary
            // transport failure, not a trip.
            if started.elapsed() >= budget {
                record_deadline_trip(deadline_stats, is_emergency);
            }
            Err(TransformOutcome::Unavailable(format!(
                "transform call failed: {other}"
            )))
        }
        Err(_) => {
            record_deadline_trip(deadline_stats, is_emergency);
            Err(TransformOutcome::Unavailable(format!(
                "transform call deadline exceeded after {}ms",
                budget.as_millis()
            )))
        }
    }
}

fn remaining_budget(deadline: Instant) -> Option<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|remaining| !remaining.is_zero())
}

fn absolute_deadline_outcome(
    stage: &str,
    budget: Duration,
    is_emergency: bool,
    deadline_stats: &DeadlineStats,
) -> TransformOutcome {
    record_deadline_trip(deadline_stats, is_emergency);
    TransformOutcome::Unavailable(format!(
        "transform absolute deadline exceeded during {stage} after {}ms",
        budget.as_millis()
    ))
}

async fn admit_with_deadline(
    row_versions: &RowVersionTracker,
    key: &str,
    version: u64,
    deadline: Instant,
    budget: Duration,
    is_emergency: bool,
    deadline_stats: &DeadlineStats,
) -> Result<(RowVersionObservation, LineageSendPermit), TransformOutcome> {
    let remaining = remaining_budget(deadline).ok_or_else(|| {
        absolute_deadline_outcome(
            "row-version admission",
            budget,
            is_emergency,
            deadline_stats,
        )
    })?;
    tokio::time::timeout(remaining, row_versions.admit(key, version))
        .await
        .map_err(|_| {
            absolute_deadline_outcome(
                "row-version admission",
                budget,
                is_emergency,
                deadline_stats,
            )
        })
}

#[async_trait]
trait TransformConsumer: Send + Sync {
    async fn call(
        &self,
        target: RouteTarget,
        bind: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, CallError>;
}

#[async_trait]
impl TransformConsumer for SubcConsumer {
    async fn call(
        &self,
        target: RouteTarget,
        bind: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, CallError> {
        SubcConsumer::call(self, target, bind, body, options).await
    }
}

/// Command state shared with the transform without coupling core to subc transport.
pub struct CommandIntegration {
    pub commands: Arc<DeferredCommandStore>,
    pub wake: Arc<dyn CommandWakeSink>,
    pub response_observations: ResponseObservationStore,
}

/// The transform backed by a subc consumer route to magic-context, plus the mid
/// sidecar it assigns per-message identities with.
#[derive(Clone)]
pub struct SubcTransform {
    consumer: Arc<dyn TransformConsumer>,
    module_id: String,
    call_opts: CallOptions,
    mids: Arc<MidStore>,
    /// The per-conversation token-pressure store, read by the RESOLVED conversation
    /// key (not the bare session-id) so a subagent and a post-`/clear` lineage read
    /// their own fill, never the parent's. The stored `TransformUsage` already
    /// carries its context-limit denominator (baked in at record time), so no
    /// separate limit is needed here.
    usage_store: UsageStore,
    row_versions: RowVersionTracker,
    deadline_stats: Arc<DeadlineStats>,
    /// What became of the compaction module's cache-lifetime policy, for `proxy.status`.
    ttl_stats: Arc<TtlStats>,
    commands: Arc<DeferredCommandStore>,
    command_wake: Arc<dyn CommandWakeSink>,
    response_observations: ResponseObservationStore,
    /// Opt-in diagnostic: when set, the RAW magic-context TransformResponse bytes are
    /// written here per pass (keyed by the array fingerprint so a response file
    /// correlates 1:1 with the submitted module-request). This is the instrument that
    /// makes the coverage_ordinal magic-context RETURNED directly observable, ending
    /// cross-boundary inference about what the transform actually served vs what the
    /// proxy forwarded. Off unless a dump dir is configured.
    response_dump_dir: Option<std::path::PathBuf>,
    /// Summary requests seen but not yet matched to the replacement that followed them.
    /// Absent when nothing populates it, in which case every replacement is reported as
    /// unexplained, which is the safe direction.
    compaction_observations: Option<CompactionObservations>,
    /// Durable record of replacements awaiting acknowledgement. Absent when the store
    /// could not be opened, in which case no descent is ever reported and the far side
    /// starts each replaced conversation fresh.
    descent_edges: Option<Arc<DescentEdgeStore>>,
    #[cfg(test)]
    test_budget: Option<Duration>,
}

impl SubcTransform {
    pub fn new(
        consumer: Arc<SubcConsumer>,
        module_id: impl Into<String>,
        mids: Arc<MidStore>,
        usage_store: UsageStore,
        row_versions: RowVersionTracker,
        commands: CommandIntegration,
    ) -> Self {
        Self {
            consumer,
            module_id: module_id.into(),
            // The per-call timeout is set from the fill-tiered request budget at call
            // time (see request_budget); the value here is a placeholder overwritten
            // before every call, never used as-is.
            call_opts: CallOptions::default(),
            mids,
            usage_store,
            row_versions,
            deadline_stats: Arc::new(DeadlineStats::default()),
            ttl_stats: Arc::new(TtlStats::default()),
            commands: commands.commands,
            command_wake: commands.wake,
            response_observations: commands.response_observations,
            response_dump_dir: None,
            compaction_observations: None,
            descent_edges: None,
            #[cfg(test)]
            test_budget: None,
        }
    }

    /// Supply the two halves of descent reporting: the map of summary requests already
    /// seen, and the durable record of replacements awaiting acknowledgement.
    ///
    /// Both or neither. With only the observations there is nowhere to record what they
    /// explain; with only the store every replacement records as unexplained, which
    /// reaches the far side as "do not carry history across this" and is a worse answer
    /// than not reporting the replacement at all.
    pub fn with_descent(
        mut self,
        observations: CompactionObservations,
        edges: Arc<DescentEdgeStore>,
    ) -> Self {
        self.compaction_observations = Some(observations);
        self.descent_edges = Some(edges);
        self
    }

    /// Record a replacement and compose the link to send, or answer `None` when this
    /// request replaced nothing.
    ///
    /// Subagents read the parent's epoch and never switch, so they never reach the
    /// recording path; the caller's `prior` is already `None` for them.
    fn record_descent(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        prior: &Option<thalamus_core::mid::store::PriorLineage>,
        new_key: &str,
        new_epoch: u64,
        request_sequence: Option<u64>,
    ) -> Option<WireDescent> {
        let edges = self.descent_edges.as_ref()?;
        let now = now_ms();

        if let Some(prior) = prior {
            // Claimed rather than asked about: the hop is being written durably in the
            // same breath, and an observation left unclaimed would be spent by the next
            // replacement in a conversation it did not explain.
            let observed = request_sequence.is_some_and(|sequence| {
                self.compaction_observations
                    .as_ref()
                    .is_some_and(|seen| seen.claim(session_id, agent_id, sequence))
            });
            let hop = thalamus_core::descent_edge::Hop {
                prior_key: prior.conversation_key.clone(),
                prior_epoch: prior.epoch,
                new_key: new_key.to_string(),
                new_epoch,
                compaction_observed: observed,
            };
            if let Err(error) = edges.record_hop(session_id, &hop, now) {
                // The replacement still happened; only the record of it is lost. Reporting
                // no descent starts the conversation fresh, which loses history but never
                // corrupts it.
                eprintln!("thalamus: recording a lineage descent failed: {error:?}");
                return None;
            }
        } else {
            // An ordinary turn ends the adjacency: a replacement arriving later was not
            // caused by a summary request that something else already followed.
            if let Some(seen) = self.compaction_observations.as_ref() {
                seen.clear(session_id, agent_id);
            }
        }

        match edges.compose_for_delivery(session_id, now) {
            Ok(Some(edge)) => Some(WireDescent {
                lineage_switched: true,
                descent_edge_id: edge.edge_id,
                prior_conversation_key: edge.root_key,
                prior_epoch: edge.root_epoch,
                new_epoch: edge.current_epoch,
                constituents: edge.constituents,
                compaction_observed: edge.compaction_observed,
            }),
            Ok(None) => None,
            Err(error) => {
                eprintln!("thalamus: composing a lineage descent failed: {error:?}");
                None
            }
        }
    }

    /// Enable raw TransformResponse capture into `dir` (a diagnostic instrument; see
    /// the field docs). Creates the directory; a create failure leaves capture off
    /// (diagnostics must never fail the transform).
    pub fn with_response_dump(mut self, dir: impl Into<std::path::PathBuf>) -> Self {
        let dir = dir.into();
        if std::fs::create_dir_all(&dir).is_ok() {
            self.response_dump_dir = Some(dir);
        }
        self
    }

    /// Write the exact bytes SENT for a pass, keyed by the array fingerprint so it pairs
    /// with the response written under the same name.
    ///
    /// Without this the only durable record of a pass is what came back, which cannot
    /// answer what was asked. Anything asserting on what this gateway claimed — which
    /// conversation a request said it replaced, whether a summary explained it — has to
    /// read the request, and reconstructing it from the response is not the same
    /// measurement. Best-effort; never blocks or fails the transform.
    fn dump_request(&self, key: &str, fingerprint: &str, req_bytes: &[u8]) {
        let Some(dir) = &self.response_dump_dir else {
            return;
        };
        let fp16 = &fingerprint[..fingerprint.len().min(16)];
        // Deliberately NOT timestamped like the response: a request and its response share
        // the fingerprint, and a second timestamp would make the pair hard to find.
        let path = dir.join(format!("{fp16}.request.json"));
        let _ = std::fs::write(&path, req_bytes);
        let _ = key;
    }

    /// Write the raw response bytes for a pass, keyed by the array fingerprint (so it
    /// pairs with the request written under the same fingerprint). Best-effort; never
    /// blocks or fails the transform. The sidecar carries the conversation key + the
    /// parsed `coverage_ordinal` for a one-look answer to "what boundary did MC return".
    fn dump_response(&self, key: &str, fingerprint: &str, resp_bytes: &[u8]) {
        let Some(dir) = &self.response_dump_dir else {
            return;
        };
        let fp16 = &fingerprint[..fingerprint.len().min(16)];
        let ts = now_ms();
        // Parse coverage_ordinal for the sidecar (best-effort; a shallow/None boundary
        // is exactly the signal we are hunting).
        let coverage = serde_json::from_slice::<serde_json::Value>(resp_bytes)
            .ok()
            .and_then(|v| v.get("coverage_ordinal").cloned())
            .unwrap_or(serde_json::Value::Null);
        let sidecar = serde_json::json!({
            "ts_ms": ts,
            "conversation_key": key,
            "full_array_fingerprint": fingerprint,
            "coverage_ordinal": coverage,
            "response_len": resp_bytes.len(),
        });
        let base = dir.join(format!("{ts}-{fp16}"));
        let _ = std::fs::write(base.with_extension("response.json"), resp_bytes);
        let _ = std::fs::write(
            base.with_extension("meta.json"),
            serde_json::to_vec_pretty(&sidecar).unwrap_or_default(),
        );
    }

    fn attempt_budget(&self, usage: Option<TransformUsage>) -> (Duration, bool) {
        #[cfg(test)]
        if let Some(budget) = self.test_budget {
            return (budget, false);
        }
        request_budget(usage)
    }

    /// The shared per-tier deadline-trip counters (for `proxy.status`).
    pub fn deadline_stats(&self) -> Arc<DeadlineStats> {
        Arc::clone(&self.deadline_stats)
    }

    /// The shared cache-lifetime policy counters (for `proxy.status`).
    pub fn ttl_stats(&self) -> Arc<TtlStats> {
        Arc::clone(&self.ttl_stats)
    }

    fn publish_ready_epilogue(
        &self,
        result: TransformResult,
        bound_command: Option<&BoundCommand>,
    ) -> TransformResult {
        if let Some(bound) = bound_command {
            let now = now_ms();
            match self.commands.publish_ready(&bound.command_id, now) {
                Ok(true) => self.command_wake.wake(&bound.command_id),
                Ok(false) => {}
                Err(error) => self
                    .commands
                    .stats()
                    .record_error(format!("publish ready: {error:?}"), now),
            }
        }
        result
    }

    async fn finish_result(
        &self,
        mut result: TransformResult,
        bound: Option<&BoundCommand>,
        runtime: Option<&Arc<thalamus_core::d5_admission::D5Runtime>>,
    ) -> TransformResult {
        let Some(runtime) = runtime else {
            return self.publish_ready_epilogue(result, bound);
        };
        let Some(bound) = bound else {
            return result;
        };
        let reservation = match runtime.jobs().try_reserve() {
            Ok(reservation) => reservation,
            Err(error) => {
                result.outcome = TransformOutcome::Unavailable(format!(
                    "command publication admission: {error:?}"
                ));
                result.d5_failure = Some(thalamus_core::d5_carry::D5Failure::Unavailable);
                return result;
            }
        };
        let commands = Arc::clone(&self.commands);
        let wake = Arc::clone(&self.command_wake);
        let command_id = bound.command_id.clone();
        match reservation
            .submit(move || {
                let now = now_ms();
                match commands.publish_ready(&command_id, now) {
                    Ok(true) => wake.wake(&command_id),
                    Ok(false) => {}
                    Err(error) => commands
                        .stats()
                        .record_error(format!("publish ready: {error:?}"), now),
                }
                result
            })
            .await
        {
            Ok(result) => result,
            Err(error) => TransformResult {
                d5_failure: Some(thalamus_core::d5_carry::D5Failure::Unavailable),
                d5_carry: None,
                d5_returned: None,
                outcome: TransformOutcome::Unavailable(format!("command publication job: {error}")),
                conversation_key: None,
                resolved_conversation_key: None,
                surface_state: thalamus_core::TransformSurfaceState::Inactive,
                row_version: None,
                send_permit: None,
                lineage_request: None,
                channel2_directive: None,
            },
        }
    }

    async fn descent_for_input(
        &self,
        input: &TransformInput,
        prior: &Option<thalamus_core::mid::store::PriorLineage>,
        key: &str,
        epoch: u64,
    ) -> Result<Option<WireDescent>, String> {
        let sequence = input
            .request_stamp
            .as_ref()
            .map(|stamp| stamp.request_sequence);
        let Some(runtime) = &input.d5_runtime else {
            return Ok(self.record_descent(
                &input.session_id,
                input.agent_id.as_deref(),
                prior,
                key,
                epoch,
                sequence,
            ));
        };
        let reservation = runtime
            .jobs()
            .try_reserve()
            .map_err(|error| format!("descent admission: {error:?}"))?;
        let transform = self.clone();
        let session = input.session_id.clone();
        let agent = input.agent_id.clone();
        let prior = prior.clone();
        let key = key.to_owned();
        reservation
            .submit(move || {
                transform.record_descent(&session, agent.as_deref(), &prior, &key, epoch, sequence)
            })
            .await
            .map_err(|error| format!("descent job: {error}"))
    }

    fn target(&self) -> RouteTarget {
        RouteTarget::ToolProvider {
            module_id: self.module_id.clone(),
        }
    }

    /// Build the magic-context bind identity on the RESOLVED conversation key — the
    /// composite `(session_id, agent_id?, epoch)`, not the bare session-id. This is
    /// the load-bearing propagation: magic-context scopes its per-conversation
    /// boundary/frozen-set on `session`, so binding on the composite is what keeps a
    /// parent, its subagents, and a post-`/clear` lineage as SEPARATE conversations
    /// to magic-context — the piece that closes the silent-truncation path.
    fn bind_identity(&self, key: &str, input: &TransformInput) -> BindIdentity {
        BindIdentity {
            project_root: input
                .project_root
                .as_deref()
                .map(std::path::PathBuf::from)
                .unwrap_or_default(),
            harness: HARNESS_CLAUDE_CODE.to_string(),
            session: key.to_string(),
        }
    }
}

fn take_wire_conversation(
    wire_len: usize,
    mut decoded_messages: Vec<CkMessage>,
) -> Result<Vec<CkMessage>, String> {
    let projection_len = decoded_messages
        .len()
        .checked_sub(wire_len)
        .ok_or_else(|| {
            format!(
                "decoded message count {} is smaller than wire message count {wire_len}",
                decoded_messages.len()
            )
        })?;

    // Broca prepends the top-level system projection, then appends exactly one CK
    // message per wire array element. Count from the raw array so a wire System role
    // can never be mistaken for part of the prepended projection. The prefix must be
    // all-System; otherwise decoder cardinality drift could silently shift every MID.
    if let Some(index) = decoded_messages[..projection_len]
        .iter()
        .position(|message| message.role != Role::System)
    {
        return Err(format!(
            "projection prefix contains a non-system message at index {index}"
        ));
    }
    Ok(decoded_messages.split_off(projection_len))
}

#[async_trait]
impl Transform for SubcTransform {
    /// Name the conversation without resolving it: no identities minted, no lineage moved.
    fn conversation_key(&self, session_id: &str, agent_id: Option<&str>) -> Option<String> {
        self.mids
            .current_conversation_key(session_id, agent_id)
            .ok()
    }

    async fn capture_compaction(
        &self,
        body: &[u8],
        identity: &thalamus_core::RequestIdentity,
        jobs: &thalamus_core::d5_admission::DurableJobGate,
    ) -> Result<thalamus_core::transform::D5SourceMaterial, String> {
        let agent = identity
            .agent
            .d5_agent()
            .ok_or("untrusted preservation agent")?;
        if identity.project_root.is_none() {
            return Err("preservation project scope is missing".to_owned());
        }
        let reservation = jobs
            .try_reserve()
            .map_err(|error| format!("preservation job admission: {error:?}"))?;
        let captured = thalamus_core::d5_admission::capture_compaction_source(body)?;
        let mids = Arc::clone(&self.mids);
        let session_id = identity.session_id.clone();
        let agent_id = identity.agent.agent_id().map(str::to_owned);
        reservation
            .submit(move || {
                let decoded = anthropic_decode::decode(&captured.body)
                    .map_err(|error| format!("decode preservation source: {error}"))?;
                let mut conversation =
                    take_wire_conversation(captured.messages.len(), decoded.messages)?;
                for message in &mut conversation {
                    strip_transport_cache_directives(message);
                }
                let fps = conversation
                    .iter()
                    .map(|message| thalamus_core::MessageFps {
                        content_fp: content_fingerprint_ck(message),
                        identity_fp: Some(identity_fingerprint_ck(message)),
                    })
                    .collect::<Vec<_>>();
                let resolved = mids
                    .resolve_and_assign_fps(&session_id, agent_id.as_deref(), &fps, now_ms())
                    .map_err(|error| format!("resolve preservation source: {error:?}"))?;
                if resolved.assigned.len() != captured.messages.len() {
                    return Err("preservation source assignment cardinality mismatch".to_owned());
                }
                let sources = captured
                    .messages
                    .iter()
                    .zip(&resolved.assigned)
                    .enumerate()
                    .map(|(position, (raw, assigned))| {
                        thalamus_core::d5_normalize::SourceMessage::from_raw(
                            position as u64,
                            assigned.ordinal,
                            raw,
                        )
                        .map_err(|error| error.to_string())
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let messages = thalamus_core::d5_normalize::normalize_messages(&sources)
                    .map_err(|error| error.to_string())?;
                let positions = resolved
                    .assigned
                    .into_iter()
                    .zip(fps)
                    .enumerate()
                    .map(|(position, (assigned, fp))| {
                        Ok(thalamus_core::mid::d5_store::PositionalIdentity {
                            source_position: position as u64,
                            mid: assigned.mid,
                            ordinal: assigned.ordinal,
                            source_digest: fp
                                .identity_fp
                                .ok_or("preservation source identity missing")?,
                        })
                    })
                    .collect::<Result<Vec<_>, String>>()?;
                Ok(thalamus_core::transform::D5SourceMaterial {
                    predecessor_key: thalamus_core::d5_protocol::SessionKey::new(
                        resolved.conversation_key,
                    )
                    .map_err(|error| error.to_string())?,
                    agent,
                    messages,
                    positions,
                })
            })
            .await
            .map_err(|error| format!("preservation source job failed: {error}"))?
    }

    async fn apply(&self, input: &TransformInput) -> TransformResult {
        let agent_id = input.agent_id.as_deref();

        // Step 0: consume the request-local frozen guidance hash resolved by the
        // proxy. The proxy appends the block from the same material, so a transient
        // fetch cannot split render identity from provider-bound bytes. The hash is
        // session-sticky and independent of whether this request's system shape is
        // appendable.
        let guidance_hash16 = &input.guidance_hash16;

        // D5 failures do not perform synchronous diagnostic SQL or invent a scope.
        // Exact effect scope remains absent until the admitted resolver job completes.
        let degrade = |outcome: TransformOutcome| TransformResult {
            d5_failure: None,
            d5_carry: None,
            d5_returned: None,
            channel2_directive: None,
            conversation_key: if input.d5_runtime.is_some() {
                None
            } else {
                self.mids
                    .current_conversation_key(&input.session_id, agent_id)
                    .ok()
            },
            resolved_conversation_key: None,
            surface_state: thalamus_core::TransformSurfaceState::Inactive,
            row_version: None,
            send_permit: None,
            lineage_request: None,
            outcome,
        };

        // 1. decode the received request into CK. Structural garbage → degrade.
        let decoded = match anthropic_decode::decode(&input.body) {
            Ok(d) => d,
            Err(e) => return degrade(TransformOutcome::Unavailable(format!("decode: {e}"))),
        };

        // 2. Remove exactly the top-level system projection the decoder prepends,
        //    leaving a 1:1 copy of the raw wire messages array.
        let mut conversation =
            match take_wire_conversation(input.wire_message_count, decoded.messages) {
                Ok(conversation) => conversation,
                Err(error) => {
                    return degrade(TransformOutcome::RawOnlyFence(format!(
                        "separate top-level system projection: {error}"
                    )))
                }
            };
        if conversation
            .first()
            .is_some_and(|message| message.role == Role::System)
        {
            return degrade(TransformOutcome::RawOnlyFence(
                "wire messages lead with a system message".to_string(),
            ));
        }

        // 2b. Strip transport-layer cache directives before submitting: a directive
        //    like Claude Code's cache_control moves between turns, and magic-context
        //    would read that as a same-id-changed-bytes identity violation under our
        //    (deliberately directive-insensitive) ids. Only the copy Magic Context sees
        //    is normalized here; the full-array renderer plans fresh bounded markers on
        //    its separate provider-facing copy. See strip_transport_cache_directives.
        for msg in &mut conversation {
            strip_transport_cache_directives(msg);
        }

        // 3. Resolve the conversation lineage AND assign mids in one atomic step. For
        //    a parent this runs switch-detection (a `/clear` bumps the epoch and forks
        //    the key BEFORE the bind below); a subagent reads the parent's epoch. The
        //    resolved key is the scope key for the MC bind, usage, and effects.
        //
        //    Each message carries a fingerprint PAIR: the structural fp (prefix match +
        //    switch classification) and the exact identity fp of the normalized bytes
        //    submitted to MC — the guard that lets a displaced-then-returning message
        //    (spinner swap, truncation) recover its ORIGINAL mid only when MC would see
        //    byte-identical content under it.
        let fps: Vec<thalamus_core::MessageFps> = conversation
            .iter()
            .map(|m| thalamus_core::MessageFps {
                content_fp: content_fingerprint_ck(m),
                identity_fp: Some(identity_fingerprint_ck(m)),
            })
            .collect();
        let observed_now = now_ms();
        let atomic_command = atomic_command_bind(input, observed_now);
        let resolved_result = if let Some(runtime) = &input.d5_runtime {
            let reservation = match runtime.jobs().try_reserve() {
                Ok(reservation) => reservation,
                Err(error) => {
                    return degrade(TransformOutcome::Unavailable(format!(
                        "lineage admission: {error:?}"
                    )))
                }
            };
            let mids = Arc::clone(&self.mids);
            let commands = Arc::clone(&self.commands);
            let session = input.session_id.clone();
            let agent = input.agent_id.clone();
            let instance_map = input.instance_map.clone();
            let instance_token = input.instance_token.clone();
            let command = atomic_command.map(|command| {
                (
                    command.instance_token.to_owned(),
                    command.request_boot_id.to_owned(),
                    command.request_sequence,
                    command.project_root.to_owned(),
                    command.harness.to_owned(),
                    command.now_ms,
                )
            });
            reservation
                .submit(move || {
                    let command =
                        command
                            .as_ref()
                            .map(|(token, boot, sequence, root, harness, now)| {
                                thalamus_core::AtomicCommandBind {
                                    instance_token: token,
                                    request_boot_id: boot,
                                    request_sequence: *sequence,
                                    project_root: root,
                                    harness,
                                    now_ms: *now,
                                }
                            });
                    mids.resolve_and_assign_fps_with_command(
                        &session,
                        agent.as_deref(),
                        &fps,
                        observed_now,
                        command.map(|command| (&*commands, command)),
                        instance_map.as_ref().zip(instance_token.as_deref()),
                    )
                })
                .await
                .map_err(|error| format!("lineage job: {error}"))
                .and_then(|result| result.map_err(|error| format!("lineage: {error:?}")))
        } else {
            self.mids
                .resolve_and_assign_fps_with_command(
                    &input.session_id,
                    agent_id,
                    &fps,
                    observed_now,
                    atomic_command.map(|candidate| (&*self.commands, candidate)),
                    input
                        .instance_map
                        .as_ref()
                        .zip(input.instance_token.as_deref()),
                )
                .map_err(|error| format!("lineage: {error:?}"))
        };
        let (resolved, bound_command) = match resolved_result {
            Ok(result) => result,
            Err(error) => return degrade(TransformOutcome::Unavailable(error)),
        };
        let key = resolved.conversation_key;
        let assigned = resolved.assigned;
        let preservation = async {
            let Some(runtime) = &input.d5_runtime else {
                return Ok::<_, String>((false, false));
            };
            let successor = thalamus_core::d5_protocol::SessionKey::new(key.clone())
                .map_err(|error| error.to_string())?;
            let agent = match &input.agent_id {
                Some(agent) => thalamus_core::AgentClass::Subagent(agent.clone()),
                None => thalamus_core::AgentClass::Parent,
            }
            .d5_agent()
            .ok_or("invalid preservation agent")?;
            let discovery = runtime
                .native_predecessor(successor.clone(), agent.clone(), input.agent_id.clone())
                .await
                .map_err(|error| format!("native discovery: {error:?}"))?;
            let handled = if let Some(prior) = discovery {
                let body: serde_json::Value = serde_json::from_slice(&input.body)
                    .map_err(|error| format!("native observation: {error}"))?;
                let messages = body
                    .get("messages")
                    .and_then(serde_json::Value::as_array)
                    .ok_or("native observation has no messages")?;
                let scan = thalamus_core::d5_recognition::scan_receipt_markers(messages, &assigned);
                let continuation =
                    thalamus_core::d5_admission::native_continuation_identity(messages, &assigned);
                runtime
                    .observe_native(prior, successor.clone(), scan, continuation)
                    .await
                    .map_err(|error| format!("native redemption: {error:?}"))?
            } else {
                false
            };
            let required = match runtime
                .custody_requirements(successor.clone(), agent.clone())
                .await
                .map_err(|error| format!("custody requirements lookup: {error:?}"))?
            {
                thalamus_core::d5_local_transfer::CustodyRequirements::None => false,
                thalamus_core::d5_local_transfer::CustodyRequirements::CurrentProof { .. } => true,
                thalamus_core::d5_local_transfer::CustodyRequirements::Unavailable { reason } => {
                    return Err(reason)
                }
            };
            let records = runtime
                .successor_attempts(successor, agent)
                .await
                .map_err(|error| format!("carry discovery: {error:?}"))?;
            Ok((required, handled || !records.is_empty()))
        }
        .await;
        let (carry_required, d5_descent) = match preservation {
            Ok(result) => result,
            Err(reason) => {
                let mut result = degrade(TransformOutcome::RawOnlyFence(reason));
                result.conversation_key = Some(key.clone());
                result.resolved_conversation_key = Some(key);
                result.d5_failure = Some(thalamus_core::d5_carry::D5Failure::Unavailable);
                return self
                    .finish_result(result, bound_command.as_ref(), input.d5_runtime.as_ref())
                    .await;
            }
        };

        // A replacement is only worth carrying history across if a summary request
        // explained it; anything else is a rewind or a resumed session, where inheriting
        // would restore content someone deliberately removed. The observation is claimed
        // here rather than asked about, because the hop is about to be recorded durably
        // and the two must agree.
        let descent = if d5_descent {
            None
        } else {
            match self
                .descent_for_input(input, &resolved.prior, &key, resolved.epoch)
                .await
            {
                Ok(descent) => descent,
                Err(reason) => {
                    let mut result = degrade(TransformOutcome::Unavailable(reason));
                    result.conversation_key = Some(key.clone());
                    result.resolved_conversation_key = Some(key);
                    result.d5_failure = Some(thalamus_core::d5_carry::D5Failure::Unavailable);
                    return self
                        .finish_result(result, bound_command.as_ref(), input.d5_runtime.as_ref())
                        .await;
                }
            }
        };

        // Cohort membership starts at exact-lineage resolution and the guard survives
        // every awaited stage. If this future is cancelled or panics before reaching the
        // proxy, dropping the local guard records a dirty terminal automatically.
        let lineage_request = input.request_stamp.as_ref().and_then(|stamp| {
            self.response_observations
                .begin_request(&key, stamp.request_sequence, now_ms())
        });
        let observed = input
            .request_stamp
            .as_ref()
            .map(|stamp| stamp.request_observed_at_ms);
        let previous = lineage_request
            .as_ref()
            .and_then(|request| request.ticket().prev_clean_completed_at_ms)
            .and_then(|timestamp| u64::try_from(timestamp).ok());
        let (prev_response_completed_at_ms, request_observed_at_ms) =
            wire_observations(previous, observed);

        let mut result = async {
            // 4. Read the token-pressure signal under the RESOLVED key (a fresh lineage
            //    reads no stale fill), and build + send the v2 request keyed on it.
            let usage = self.usage_store.latest(&key);
            let messages: Vec<WireMessage> = conversation
                .iter()
                .zip(&assigned)
                .map(|(ck, a)| WireMessage {
                    mid: a.mid.clone(),
                    ordinal: a.ordinal,
                    ck,
                })
                .collect();
            let fingerprint = array_fingerprint(&conversation);
            let request = TransformRequest {
                mid_turn: input.mid_turn,
                kind: "transform",
                v: 2,
                serializer_profile: SERIALIZER_PROFILE,
                session_id: &key,
                render_config: build_render_config(guidance_hash16, input.tool_present),
                tool_present: input.tool_present,
                // Only a real turn may carry configuration. `conversation` is the wire
                // messages array with the system projection removed, so a single-message
                // side request cannot reach the threshold below.
                model_key: (conversation.len() >= 2)
                    .then(|| model_key(&decoded.wire_model_id))
                    .flatten(),
                prev_response_completed_at_ms,
                request_observed_at_ms,
                full_array_fingerprint: Some(fingerprint.clone()),
                messages,
                usage: usage.map(|u| WireUsage {
                    current_total_input_tokens: u.current_total_input_tokens,
                    context_limit_tokens: u.context_limit_tokens,
                }),
                // Read here rather than at delivery, because delivery is only certain once
                // the pass carrying it has reached the provider -- which happens after this
                // request is built. Taking also clears it, so one delivery is claimed once;
                // if this pass never arrives the module simply re-serves the notice.
                channel2_delivered_id: input
                    .channel2_ledger
                    .as_ref()
                    .and_then(|ledger| ledger.take_pending_report(&key)),
                geometry: Some(WireGeometry {
                    usable_soft: input.geometry.usable_soft,
                    usable_hard: input.geometry.usable_hard,
                    derivation: input.geometry.derivation.clone(),
                }),
                descent: descent.clone(),
            };
            let body = match serde_json::to_vec(&request) {
                Ok(b) => b,
                Err(e) => {
                    return TransformResult {
                        d5_failure: carry_required
                            .then_some(thalamus_core::d5_carry::D5Failure::Unavailable),
                        d5_carry: None,
                        d5_returned: None,
                        channel2_directive: None,
                        outcome: TransformOutcome::RawOnlyFence(format!(
                            "encode transform request envelope: {e}"
                        )),
                        conversation_key: Some(key.clone()),
                        resolved_conversation_key: Some(key),
                        surface_state: thalamus_core::TransformSurfaceState::Inactive,
                        row_version: None,
                        send_permit: None,
                        lineage_request: None,
                    }
                }
            };

            // Written before the call rather than after it, so a pass that never returns
            // still leaves a record of what was asked.
            if let Some(fingerprint) = request.full_array_fingerprint {
                self.dump_request(&key, &fingerprint, &body);
            }

            // Fill-tiered deadline: a wedged transform below emergency fill must fail
            // open fast (raw passthrough is safe there), while the emergency inline fold
            // keeps its long budget (raw would overflow). The budget is both the SDK call
            // timeout and an outer timeout around the entire call future, so queueing or
            // flow-control waits outside the SDK's own timer cannot wedge this request.
            // Response decoding and row admission share this absolute budget, so no
            // later stage can wait longer than the complete transform attempt permits.
            let (budget, is_emergency) = self.attempt_budget(usage);
            let attempt_deadline = Instant::now() + budget;
            let absolute_timeout = |stage| TransformResult {
                d5_failure: carry_required
                    .then_some(thalamus_core::d5_carry::D5Failure::Unavailable),
                d5_carry: None,
                d5_returned: None,
                channel2_directive: None,
                outcome: absolute_deadline_outcome(
                    stage,
                    budget,
                    is_emergency,
                    &self.deadline_stats,
                ),
                conversation_key: Some(key.clone()),
                resolved_conversation_key: Some(key.clone()),
                surface_state: thalamus_core::TransformSurfaceState::Inactive,
                row_version: None,
                send_permit: None,
                lineage_request: None,
            };
            let Some(call_budget) = remaining_budget(attempt_deadline) else {
                return absolute_timeout("module call setup");
            };
            let call_opts = CallOptions {
                timeout: call_budget,
                ..self.call_opts.clone()
            };
            let call = self.consumer.call(
                self.target(),
                self.bind_identity(&key, input),
                body,
                call_opts,
            );
            let resp_bytes =
                match call_with_budget(call, call_budget, is_emergency, &self.deadline_stats).await
                {
                    Ok(bytes) => bytes,
                    Err(outcome) => {
                        return TransformResult {
                            d5_failure: carry_required
                                .then_some(thalamus_core::d5_carry::D5Failure::Unavailable),
                            d5_carry: None,
                            d5_returned: None,
                            channel2_directive: None,
                            outcome,
                            conversation_key: Some(key.clone()),
                            resolved_conversation_key: Some(key),
                            surface_state: thalamus_core::TransformSurfaceState::Inactive,
                            row_version: None,
                            send_permit: None,
                            lineage_request: None,
                        }
                    }
                };
            if remaining_budget(attempt_deadline).is_none() {
                return absolute_timeout("response decode");
            }
            // Capture the raw Magic Context response, including coverage_ordinal, so
            // diagnostics show what the transform returned rather than only forwarded bytes.
            self.dump_response(&key, &fingerprint, &resp_bytes);
            let resp: TransformResponse = match serde_json::from_slice(&resp_bytes) {
                Ok(r) => r,
                Err(e) => {
                    return TransformResult {
                        d5_failure: carry_required
                            .then_some(thalamus_core::d5_carry::D5Failure::CarryMismatch),
                        d5_carry: None,
                        d5_returned: None,
                        channel2_directive: None,
                        outcome: TransformOutcome::RawOnlyFence(format!("decode response: {e}")),
                        conversation_key: Some(key.clone()),
                        resolved_conversation_key: Some(key),
                        surface_state: thalamus_core::TransformSurfaceState::Inactive,
                        row_version: None,
                        send_permit: None,
                        lineage_request: None,
                    }
                }
            };
            if remaining_budget(attempt_deadline).is_none() {
                return absolute_timeout("response decode");
            }

            // The far side finished carrying a replaced conversation's history forward, so
            // the record of it can be retired.
            //
            // Placed here because several later steps abandon the pass and forward the
            // request unchanged instead. Retiring after any of them would leave the record
            // outstanding even though the work was done, and the whole run would be sent
            // again on the next turn. Retiring here is safe in the other direction too: an
            // acknowledgement names one exact link, so if a newer replacement has already
            // retired it, this clears nothing.
            if let (Some(edges), Some(consumed)) =
                (self.descent_edges.as_ref(), resp.lineage_switch_consumed_id)
            {
                // Reported rather than acted on. The link is retired either way — a refused
                // one must not be sent forever — so this changes nothing about the
                // retirement, and exists so a refusal is visible here instead of only in
                // the far side's own records.
                if let Some(disposition) = resp.lineage_descent_disposition.as_deref() {
                    tracing::info!(target: "transform", "lineage descent {consumed} finished as {disposition}");
                }
                let acknowledged = if let Some(runtime) = &input.d5_runtime {
                    let edges = Arc::clone(edges);
                    let session = input.session_id.clone();
                    match runtime
                        .jobs()
                        .submit(move || edges.acknowledge(&session, consumed))
                    {
                        Ok(job) => job
                            .await
                            .map_err(|error| format!("ack job: {error}"))
                            .and_then(|result| {
                                result.map_err(|error| format!("ack store: {error:?}"))
                            }),
                        Err(error) => Err(format!("ack admission: {error:?}")),
                    }
                } else {
                    edges
                        .acknowledge(&input.session_id, consumed)
                        .map_err(|error| format!("ack store: {error:?}"))
                };
                if let Err(error) = acknowledged {
                    // The run stays outstanding and composes again next pass. The far side
                    // recognises a repeat and answers without copying twice, so the cost is
                    // one redundant round trip rather than duplicated work.
                    tracing::warn!(target: "transform", "retiring a lineage descent failed: {error:?}");
                }
            }

            // 5. Admit the durable generation before any local rendering. The owned permit
            // remains attached to the result through provider response headers, preventing an
            // older concurrent response from overtaking a committed newer row.
            let (surface_state, row_version) = if resp.status == "ok" {
                match validate_surface_metadata(input.tool_present, &resp) {
                    Ok(metadata) => metadata,
                    Err(reason) => {
                        return TransformResult {
                            d5_failure: carry_required
                                .then_some(thalamus_core::d5_carry::D5Failure::CarryMismatch),
                            d5_carry: None,
                            d5_returned: None,
                            channel2_directive: None,
                            outcome: TransformOutcome::RawOnlyFence(reason),
                            conversation_key: Some(key.clone()),
                            resolved_conversation_key: Some(key),
                            surface_state: thalamus_core::TransformSurfaceState::Inactive,
                            row_version: None,
                            send_permit: None,
                            lineage_request: None,
                        }
                    }
                }
            } else {
                (thalamus_core::TransformSurfaceState::Inactive, None)
            };
            let send_permit = if let Some(version) = row_version {
                let (observation, permit) = match admit_with_deadline(
                    &self.row_versions,
                    &key,
                    version,
                    attempt_deadline,
                    budget,
                    is_emergency,
                    &self.deadline_stats,
                )
                .await
                {
                    Ok(admission) => admission,
                    Err(outcome) => {
                        return TransformResult {
                            d5_failure: carry_required
                                .then_some(thalamus_core::d5_carry::D5Failure::Unavailable),
                            d5_carry: None,
                            d5_returned: None,
                            channel2_directive: None,
                            outcome,
                            conversation_key: Some(key.clone()),
                            resolved_conversation_key: Some(key),
                            surface_state,
                            row_version: Some(version),
                            send_permit: None,
                            lineage_request: None,
                        }
                    }
                };
                if let RowVersionObservation::Stale { max_seen } = observation {
                    return TransformResult {
                        d5_failure: carry_required
                            .then_some(thalamus_core::d5_carry::D5Failure::CarryMismatch),
                        d5_carry: None,
                        d5_returned: None,
                        channel2_directive: None,
                        outcome: TransformOutcome::RawOnlyFence(format!(
                            "stale transform row_version {version} below process max {max_seen}"
                        )),
                        conversation_key: Some(key.clone()),
                        resolved_conversation_key: Some(key),
                        surface_state,
                        row_version: Some(version),
                        send_permit: Some(permit),
                        lineage_request: None,
                    };
                }
                Some(permit)
            } else {
                None
            };
            if remaining_budget(attempt_deadline).is_none() {
                drop(send_permit);
                return absolute_timeout("row-version admission");
            }

            // Lifted before the response is consumed below. Carried out of the transform
            // rather than acted on here: whether the notice is written into the request
            // depends on the outbound bytes, which this layer does not hold.
            let channel2_directive =
                resp.channel2_directive
                    .as_ref()
                    .map(|d| thalamus_core::Channel2Directive {
                        text: d.text.clone(),
                        directive_id: d.directive_id.clone(),
                    });

            let mut d5_returned = None;
            let (d5_carry, d5_failure, outcome) = match decode_required_carry(&resp, carry_required)
            {
                Ok(proof) => (
                    proof,
                    None,
                    plan_outcome_with_carry(
                        (carry_required, &mut d5_returned),
                        &input.body,
                        &conversation,
                        &assigned,
                        &fingerprint,
                        resp,
                        (input.extended_cache_ttl_offered, &self.ttl_stats),
                    ),
                ),
                Err(reason) => (
                    None,
                    Some(thalamus_core::d5_carry::D5Failure::CarryMismatch),
                    TransformOutcome::RawOnlyFence(reason),
                ),
            };
            if remaining_budget(attempt_deadline).is_none() {
                drop(send_permit);
                return absolute_timeout("local response rendering");
            }
            TransformResult {
                d5_failure,
                d5_carry,
                d5_returned,
                channel2_directive,
                outcome,
                conversation_key: Some(key.clone()),
                resolved_conversation_key: Some(key),
                surface_state,
                row_version,
                send_permit,
                lineage_request: None,
            }
        }
        .await;
        result.lineage_request = lineage_request;
        self.finish_result(result, bound_command.as_ref(), input.d5_runtime.as_ref())
            .await
    }
}

/// A field carried on an ordinary response is not a custody verdict. Only an
/// effective local obligation authorizes parsing it as a current projection.
fn decode_required_carry(
    response: &TransformResponse,
    required: bool,
) -> Result<Option<thalamus_core::d5_protocol::CarryProjectionV1>, String> {
    if !required {
        return Ok(None);
    }
    response
        .d5_carry
        .as_ref()
        .map(|raw| {
            serde_json::from_str(raw.get())
                .map_err(|error| format!("invalid required carry projection: {error}"))
        })
        .transpose()
}

fn validate_surface_metadata(
    tool_present: bool,
    response: &TransformResponse,
) -> Result<(thalamus_core::TransformSurfaceState, Option<u64>), String> {
    use thalamus_core::TransformSurfaceState;

    match (response.surface_state, response.row_version) {
        // Compatibility with an old transform is safe only when both keys are absent
        // and this exact request does not expose the reduce tool.
        (FieldPresence::Missing, FieldPresence::Missing) if !tool_present => {
            Ok((TransformSurfaceState::Inactive, None))
        }
        (FieldPresence::Missing, FieldPresence::Missing) => {
            Err("reduce-active response missing surface_state and row_version".to_string())
        }
        (FieldPresence::Value(WireSurfaceState::Inactive), FieldPresence::Value(version))
            if !tool_present =>
        {
            Ok((TransformSurfaceState::Inactive, Some(version)))
        }
        (FieldPresence::Value(WireSurfaceState::Inactive), FieldPresence::Value(_)) => {
            Err("tool-present request returned inactive surface_state".to_string())
        }
        (FieldPresence::Value(WireSurfaceState::Transition), FieldPresence::Value(version)) => {
            Ok((TransformSurfaceState::Transition, Some(version)))
        }
        (FieldPresence::Value(WireSurfaceState::Active), FieldPresence::Value(version))
            if tool_present =>
        {
            Ok((TransformSurfaceState::Active, Some(version)))
        }
        (FieldPresence::Value(WireSurfaceState::Active), FieldPresence::Value(_)) => {
            Err("tool-absent request returned active surface_state".to_string())
        }
        (FieldPresence::Null, _) | (_, FieldPresence::Null) => {
            Err("surface metadata keys must not be null".to_string())
        }
        (FieldPresence::Missing, FieldPresence::Value(_)) => {
            Err("ok response has row_version without surface_state".to_string())
        }
        (FieldPresence::Value(_), FieldPresence::Missing) => {
            Err("ok response has surface_state without row_version".to_string())
        }
    }
}

fn splice_reencoded_marker_anchors(
    mut marker_free_encoded: Vec<Box<serde_json::value::RawValue>>,
    rendered: &[CkMessage],
    applied_markers: &[(usize, usize)],
) -> Result<
    Vec<Box<serde_json::value::RawValue>>,
    broca_provider::families::anthropic_encode::EncodeError,
> {
    for (position, &(message_index, _)) in applied_markers.iter().enumerate() {
        if applied_markers[..position]
            .iter()
            .any(|(prior_index, _)| *prior_index == message_index)
        {
            continue;
        }

        // The Anthropic encoder maps each message independently; its enumerated index is
        // used only in errors. Marker planning mutates only the reported message indices
        // and never shifts them, so unchanged RawValues remain exact and replacing each
        // distinct anchor with its one-message encoding is byte-identical to re-encoding
        // the complete array.
        let mut encoded_anchor = broca_provider::families::anthropic_encode::encode_messages(
            std::slice::from_ref(&rendered[message_index]),
        )?;
        marker_free_encoded[message_index] = encoded_anchor
            .pop()
            .expect("one input message always produces one encoded message");
    }
    Ok(marker_free_encoded)
}

/// Resolve Magic Context's response into a complete provider-facing messages array.
///
/// Every healthy response carries the full canonical CK output, including no-fold
/// passes. The proxy no longer splices a synthetic prefix into Claude Code's raw
/// tail: it validates the response envelope, plans cache markers on the owned response
/// array, encodes the whole array positionally, and replaces the original top-level
/// `messages` value while preserving every other request byte.
fn plan_outcome_with_carry(
    carry: (
        bool,
        &mut Option<thalamus_core::d5_carry::ReturnedCarryPass>,
    ),
    body: &[u8],
    conversation: &[CkMessage],
    assigned: &[thalamus_core::AssignedMid],
    sent_fingerprint: &str,
    resp: TransformResponse,
    marker_policy: (bool, &TtlStats),
) -> TransformOutcome {
    let (carry_required, returned) = carry;
    let (extended_cache_ttl_offered, ttl_stats) = marker_policy;
    if resp.status != "ok" {
        return TransformOutcome::RawOnlyFence(format!(
            "non-ok transform response status {}",
            resp.status
        ));
    }

    let Some(echo) = resp.full_array_fingerprint.as_deref() else {
        return TransformOutcome::RawOnlyFence(
            "ok response missing full_array_fingerprint".to_string(),
        );
    };
    if echo != sent_fingerprint {
        return TransformOutcome::RawOnlyFence("fingerprint echo mismatch".to_string());
    }

    let Some(mut rendered) = resp.ck_messages else {
        return TransformOutcome::RawOnlyFence("ok response missing ck_messages".to_string());
    };
    if rendered.is_empty() {
        return TransformOutcome::RawOnlyFence(
            "ok response returned an empty ck_messages array".to_string(),
        );
    }

    // Coverage is no longer a splice boundary, but it remains a response-integrity
    // anchor. If present, it must name an ordinal in the submitted array and any
    // returned flat-block boundary id must use that message's mid.
    let boundary_id = resp
        .boundary_id
        .as_deref()
        .filter(|boundary_id| !boundary_id.is_empty());
    if !carry_required {
        match resp.coverage_ordinal {
            None if boundary_id.is_some() => {
                return TransformOutcome::RawOnlyFence(
                    "non-empty boundary_id present without coverage_ordinal".to_string(),
                )
            }
            None => {}
            Some(coverage) => {
                // The far side states which numbering its ordinals are in whenever a
                // conversation continues an earlier one's. Checked before looking the
                // coverage ordinal up, because a disagreement about the numbering makes
                // every later comparison meaningless while still producing a plausible
                // result: the lookup simply fails, and reports a missing message rather
                // than two sides counting differently.
                if let Some(base) = resp.ordinal_continuation_base {
                    let first = assigned.first().map(|assigned| assigned.ordinal);
                    if first.is_some_and(|first| first != base.saturating_add(1)) {
                        return TransformOutcome::RawOnlyFence(format!(
                            "the response continues from ordinal {base} but this conversation \
                         starts at {}; the two are counting in different spaces",
                            first.unwrap_or_default()
                        ));
                    }
                }
                let Some(anchor) = assigned
                    .iter()
                    .find(|assigned| assigned.ordinal == coverage)
                else {
                    return TransformOutcome::RawOnlyFence(format!(
                        "coverage ordinal {coverage} is not present in the submitted assignment"
                    ));
                };
                let Some(boundary_id) = boundary_id else {
                    return TransformOutcome::RawOnlyFence(format!(
                        "coverage ordinal {coverage} has no non-empty boundary_id"
                    ));
                };
                let Some(anchor_position) = assigned
                    .iter()
                    .position(|assigned| assigned.ordinal == coverage)
                else {
                    return TransformOutcome::RawOnlyFence(format!(
                        "coverage ordinal {coverage} has no positional assignment"
                    ));
                };
                let Some(expected_block_index) = conversation
                    .get(anchor_position)
                    .and_then(|message| message.content.len().checked_sub(1))
                else {
                    return TransformOutcome::RawOnlyFence(format!(
                        "coverage ordinal {coverage} names an empty, non-anchorable message"
                    ));
                };
                // MC assigns block ids from original content positions, then selects the
                // last non-synthetic block. The CK type submitted by this leg has no
                // block-synthetic field, so every ingress block is anchorable and the exact
                // expected index is the final content position. If CK gains block-level
                // synthetic metadata, this mirror must preserve original positions while
                // filtering only for anchor selection.
                let expected_boundary_id = format!("{}#{expected_block_index}", anchor.mid);
                if boundary_id != expected_boundary_id {
                    return TransformOutcome::RawOnlyFence(format!(
                    "boundary_id mismatch: returned {boundary_id:?}, expected {expected_boundary_id:?}"
                ));
                }
            }
        }
    } else {
        if resp.d5_carry.is_none() {
            return TransformOutcome::RawOnlyFence("required carry proof is absent".to_owned());
        }
        if let Some(base) = resp.ordinal_continuation_base {
            if assigned
                .first()
                .is_some_and(|first| base.checked_add(1) != Some(first.ordinal))
            {
                return TransformOutcome::RawOnlyFence(
                    "native continuation rebase mismatch".to_owned(),
                );
            }
        }
        let encoded = match broca_provider::families::anthropic_encode::encode_messages(&rendered) {
            Ok(encoded) => encoded,
            Err(error) => {
                return TransformOutcome::RawOnlyFence(format!("encode pre-marker carry: {error}"))
            }
        };
        let identities = rendered
            .iter()
            .map(|message| thalamus_core::d5_carry::ReturnedIdentity {
                harness_id: message.meta.harness_id.clone(),
                ordinal: message.meta.ordinal,
                synthetic: message.meta.synthetic,
            })
            .collect::<Vec<_>>();
        match thalamus_core::d5_carry::capture_returned(&identities, &encoded) {
            Ok(messages) => {
                *returned = Some(thalamus_core::d5_carry::ReturnedCarryPass {
                    messages,
                    folded_frontier: resp.coverage_ordinal,
                })
            }
            Err(error) => {
                return TransformOutcome::RawOnlyFence(format!(
                    "capture pre-marker carry: {error:?}"
                ))
            }
        }
    }

    // Magic Context's canonical output is transport-marker-free. Normalize defensively at the
    // same standard-block boundary as ingress, then apply the CC-specific provider
    // projection markers without touching identity-bearing request state.
    for message in &mut rendered {
        strip_transport_cache_directives(message);
    }
    let (preserved_markers, authored_message_policy) =
        match thalamus_core::preserved_markers_and_message_policy(body) {
            Ok(metadata) => metadata,
            Err(error) if error.starts_with("request body is not valid JSON:") => {
                return TransformOutcome::RawOnlyFence(format!(
                    "count preserved cache markers: {error}"
                ))
            }
            Err(error) => {
                return TransformOutcome::RawOnlyFence(format!(
                    "read authored message cache policy: {error}"
                ))
            }
        };
    // Count the system side as it will be sent, not as it arrived. The proxy consolidates
    // the harness's system markers onto one block on the way out, so budgeting from the
    // arriving count would reserve a slot that no longer exists by the time the request
    // is sent, and the anchor planned into it would be the one dropped.
    let preserved_markers = thalamus_core::consolidated_system_marker_count(body)
        .unwrap_or(preserved_markers)
        .min(preserved_markers);
    let marker_free_encoded =
        match broca_provider::families::anthropic_encode::encode_messages(&rendered) {
            Ok(messages) => messages,
            Err(error) => {
                return TransformOutcome::RawOnlyFence(format!(
                    "encode full CK messages before marker plan: {error}"
                ))
            }
        };
    let opaque_markers =
        match thalamus_core::encoded_messages_cache_control_count(&marker_free_encoded) {
            Ok(count) => count,
            Err(error) => {
                return TransformOutcome::RawOnlyFence(format!(
                    "count encoded message cache markers: {error}"
                ))
            }
        };
    let existing_markers = preserved_markers.saturating_add(opaque_markers);
    // Whose cache policy the markers carry. The module decides the lifetime it wants;
    // this gateway decides whether this request can express it, and records a
    // disagreement rather than resolving it silently -- a value we cannot render is
    // indistinguishable from a value nobody sent unless it is counted.
    let ttl_decision = decide_ttl(resp.cache_ttl.as_deref(), extended_cache_ttl_offered);
    ttl_stats.record(ttl_decision);
    let marker_policy = marker_policy_for(ttl_decision, authored_message_policy.as_ref());
    let applied_markers =
        match apply_cc_cache_markers(&mut rendered, existing_markers, marker_policy.as_ref()) {
            Ok(applied) => applied,
            Err(error) => {
                return TransformOutcome::RawOnlyFence(format!("cache marker plan: {}", error.0))
            }
        };

    let encoded =
        match splice_reencoded_marker_anchors(marker_free_encoded, &rendered, &applied_markers) {
            Ok(messages) => messages,
            Err(error) => {
                return TransformOutcome::RawOnlyFence(format!(
                    "encode full CK messages after marker plan: {error}"
                ))
            }
        };
    let bytes = match thalamus_core::replace_messages_array(body, &encoded) {
        Ok(bytes) => bytes,
        Err(error) => {
            return TransformOutcome::RawOnlyFence(format!(
                "replace complete messages array: {error}"
            ))
        }
    };

    // Consolidate here as well as on the way out, because the marker budget above was
    // computed against the consolidated layout. Validating the arriving layout instead
    // would count the harness's system markers separately, reach five, and fence a body
    // that is valid by the time it is sent.
    //
    // The outbound pass still has work to do: guidance is appended after this point and
    // becomes the last system block, so the anchor has to move onto it there. Running
    // both is what keeps every intermediate body valid on its own terms.
    let bytes = match thalamus_core::consolidate_system_anchor(&bytes) {
        thalamus_core::AppendOutcome::Appended(consolidated) => consolidated,
        thalamus_core::AppendOutcome::Skipped => bytes,
    };

    // The proxy repeats this gate after guidance append on the exact final body.
    // Keeping the pre-guidance check here catches encoder/replacement failures at
    // the transform boundary while the final gate covers all wire mutations.
    match thalamus_core::validate_anthropic_outbound(&bytes) {
        Ok(()) => TransformOutcome::Rewritten(bytes),
        Err(error) => TransformOutcome::RawOnlyFence(format!("post-encode outbound gate: {error}")),
    }
}

/// A stable render-correlation fingerprint over the complete normalized CK array.
/// Magic Context treats this value as caller-owned opaque data and echoes it on every
/// success-shaped response, allowing Thalamus to reject a stale or cross-request array.
///
/// This basis is intentionally stronger than MID identity. It includes message-level
/// provider extras (such as Anthropic scalar-content shape) and full blocks, while
/// excluding request-varying `origin` and harness `meta`. Transport cache directives
/// have already been stripped before this function runs.
#[cfg(test)]
fn plan_outcome(
    body: &[u8],
    conversation: &[CkMessage],
    assigned: &[thalamus_core::AssignedMid],
    sent_fingerprint: &str,
    resp: TransformResponse,
    extended_cache_ttl_offered: bool,
    ttl_stats: &TtlStats,
) -> TransformOutcome {
    plan_outcome_with_carry(
        (false, &mut None),
        body,
        conversation,
        assigned,
        sent_fingerprint,
        resp,
        (extended_cache_ttl_offered, ttl_stats),
    )
}

fn array_fingerprint(conversation: &[CkMessage]) -> String {
    use serde::Serialize;
    use sha2::{Digest, Sha256};

    #[derive(Serialize)]
    struct RenderMessage<'a> {
        role: Role,
        content: &'a [broca_ck::ContentBlock],
        #[serde(skip_serializing_if = "broca_ck::ProviderExtras::is_empty")]
        provider_extras: &'a broca_ck::ProviderExtras,
    }

    let mut h = Sha256::new();
    h.update(b"thalamus-full-array-v2\0");
    for message in conversation {
        let rendered = RenderMessage {
            role: message.role,
            content: &message.content,
            provider_extras: &message.provider_extras,
        };
        let bytes = serde_json::to_vec(&rendered).unwrap_or_default();
        h.update((bytes.len() as u64).to_be_bytes());
        h.update(bytes);
    }
    let digest = h.finalize();
    let mut encoded = String::with_capacity(digest.len() * 2);
    for byte in digest {
        encoded.push_str(&format!("{byte:02x}"));
    }
    encoded
}

fn atomic_command_bind(input: &TransformInput, now_ms: i64) -> Option<AtomicCommandBind<'_>> {
    let project_root = input.project_root.as_deref()?;
    if !std::path::Path::new(project_root).is_absolute() {
        return None;
    }
    let instance_token = input.instance_token.as_deref()?;
    let stamp = input.request_stamp.as_ref()?;
    Some(AtomicCommandBind {
        instance_token,
        request_boot_id: &stamp.boot_id,
        request_sequence: stamp.request_sequence,
        project_root,
        harness: HARNESS_CLAUDE_CODE,
        now_ms,
    })
}

fn wire_observations(previous: Option<u64>, observed: Option<u64>) -> (Option<u64>, Option<u64>) {
    let observed = observed.filter(|timestamp| *timestamp > 0);
    let previous = previous
        .filter(|timestamp| *timestamp > 0)
        .filter(|timestamp| observed.is_some_and(|current| *timestamp <= current));
    (previous, observed)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod replay_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ck_map::tests::text_msg as text;
    use broca_ck::{ContentBlock, ContentKind, HarnessMeta};
    use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
    use std::sync::Mutex;
    use thalamus_core::{AssignedMid, EnqueueCommand};

    #[derive(Default)]
    struct RecordingCommandWake(Mutex<Vec<String>>);

    impl CommandWakeSink for RecordingCommandWake {
        fn wake(&self, command_id: &str) {
            self.0.lock().unwrap().push(command_id.to_string());
        }
    }

    fn command_test_stores(
        label: &str,
    ) -> (
        Arc<MidStore>,
        Arc<DeferredCommandStore>,
        Arc<cortexkit_store::SqliteStore>,
    ) {
        let path = std::env::temp_dir().join(format!(
            "thalamus-transform-{label}-{}-{}.sqlite3",
            std::process::id(),
            now_ms()
        ));
        let descriptor = StorageDescriptor {
            module_id: "thalamus".into(),
            storage_namespace: format!("transform-{label}"),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: path.to_string_lossy().into_owned(),
            },
        };
        let shared = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
        let mids = Arc::new(MidStore::from_shared(Arc::clone(&shared)).unwrap());
        let commands = Arc::new(DeferredCommandStore::from_shared(Arc::clone(&shared)).unwrap());
        (mids, commands, shared)
    }

    #[derive(Debug)]
    enum MockTransformMode {
        Healthy { row_version: u64 },
        UnneededCarry,
        IntegrityFence,
        GarbageResponse,
        Unavailable,
    }

    #[derive(Debug)]
    struct MockTransformConsumer {
        mode: Mutex<Option<MockTransformMode>>,
        /// The request bodies this consumer was actually sent, so a test can assert what
        /// crossed the wire rather than what a struct literal in the test itself said.
        seen: Mutex<Vec<serde_json::Value>>,
    }

    #[async_trait]
    impl TransformConsumer for MockTransformConsumer {
        async fn call(
            &self,
            _target: RouteTarget,
            _bind: BindIdentity,
            body: Vec<u8>,
            _options: CallOptions,
        ) -> Result<Vec<u8>, CallError> {
            let mode = self.mode.lock().unwrap().take().unwrap();
            if matches!(mode, MockTransformMode::Unavailable) {
                return Err(CallError::Module(subc_protocol::ErrorBody {
                    code: "store_unavailable".into(),
                    message: "mock unavailable".into(),
                }));
            }
            if matches!(mode, MockTransformMode::GarbageResponse) {
                return Ok(b"not-json".to_vec());
            }
            let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
            self.seen.lock().unwrap().push(request.clone());
            let ck_messages: Vec<serde_json::Value> = request["messages"]
                .as_array()
                .unwrap()
                .iter()
                .map(|message| message["ck"].clone())
                .collect();
            let row_version = match mode {
                MockTransformMode::Healthy { row_version } => row_version,
                MockTransformMode::IntegrityFence | MockTransformMode::UnneededCarry => 1,
                MockTransformMode::GarbageResponse | MockTransformMode::Unavailable => {
                    unreachable!()
                }
            };
            let mut response = serde_json::json!({
                "status": "ok",
                "served_from": "mock",
                "action": "PASSTHROUGH",
                "boundary_id": "",
                "reconcile_pending": false,
                "version": 1,
                "row_version": row_version,
                "surface_state": "inactive",
                "committed": false,
                "ck_messages": ck_messages,
            });
            if !matches!(mode, MockTransformMode::IntegrityFence) {
                response["full_array_fingerprint"] = request["full_array_fingerprint"].clone();
            }
            if matches!(mode, MockTransformMode::UnneededCarry) {
                response["d5_carry"] =
                    serde_json::json!({"kind":"not-a-current-proof","unrelated":true});
            }
            Ok(serde_json::to_vec(&response).unwrap())
        }
    }

    fn enqueue_apply_command(commands: &DeferredCommandStore, suffix: &str) -> (String, String) {
        let token = format!("token-{suffix}");
        let command_id = format!("command-{suffix}");
        let now = now_ms();
        commands
            .enqueue(EnqueueCommand {
                instance_token: token.clone(),
                command_id: command_id.clone(),
                keep: 20,
                clamped: false,
                created_at_ms: now,
                enqueue_boot_id: "boot".into(),
                min_request_sequence: 1,
            })
            .unwrap();
        (token, command_id)
    }

    fn transform_input(session_id: &str, instance_token: String) -> TransformInput {
        TransformInput {
            d5_runtime: None,
            mid_turn: false,
            body: body_with(2),
            wire_message_count: 2,
            session_id: session_id.into(),
            project_root: Some("/tmp".into()),
            agent_id: None,
            guidance_hash16: "0".into(),
            tool_present: false,
            extended_cache_ttl_offered: true,
            request_stamp: Some(thalamus_core::RequestStamp {
                boot_id: Arc::from("boot"),
                request_sequence: 1,
                request_observed_at_ms: now_ms() as u64,
            }),
            instance_token: Some(instance_token),
            instance_map: None,
            channel2_ledger: None,
            geometry: thalamus_core::proxy::geometry_for_request(
                thalamus_core::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS,
                &[],
            ),
        }
    }

    fn transform_for_apply_test(
        label: &str,
        mode: MockTransformMode,
        row_versions: RowVersionTracker,
        test_budget: Option<Duration>,
    ) -> (
        SubcTransform,
        Arc<DeferredCommandStore>,
        Arc<RecordingCommandWake>,
    ) {
        let (transform, commands, wake, _) =
            transform_and_store_for_apply_test(label, mode, row_versions, test_budget);
        (transform, commands, wake)
    }

    /// Builds a transform over a real store, and also hands back that store, for tests
    /// that need to damage a row underneath it.
    fn transform_and_store_for_apply_test(
        label: &str,
        mode: MockTransformMode,
        row_versions: RowVersionTracker,
        test_budget: Option<Duration>,
    ) -> (
        SubcTransform,
        Arc<DeferredCommandStore>,
        Arc<RecordingCommandWake>,
        Arc<cortexkit_store::SqliteStore>,
    ) {
        let (mids, commands, shared) = command_test_stores(label);
        let wake = Arc::new(RecordingCommandWake::default());
        let consumer: Arc<dyn TransformConsumer> = Arc::new(MockTransformConsumer {
            mode: Mutex::new(Some(mode)),
            seen: Mutex::new(Vec::new()),
        });
        let transform = SubcTransform {
            consumer,
            module_id: "mock-transform".into(),
            call_opts: CallOptions::default(),
            mids,
            usage_store: UsageStore::new(),
            row_versions,
            deadline_stats: Arc::new(DeadlineStats::default()),
            ttl_stats: Arc::new(TtlStats::default()),
            commands: Arc::clone(&commands),
            command_wake: wake.clone(),
            response_observations: ResponseObservationStore::new(),
            response_dump_dir: None,
            compaction_observations: None,
            descent_edges: None,
            test_budget,
        };
        (transform, commands, wake, shared)
    }

    fn assigned(ords: &[u64]) -> Vec<AssignedMid> {
        ords.iter()
            .map(|&o| AssignedMid {
                mid: format!("ccm-{o}"),
                ordinal: o,
            })
            .collect()
    }

    #[test]
    fn d5_returned_view_captures_mc_stamps_before_provider_markers() {
        let body = br#"{"model":"claude","messages":[{"role":"user","content":"request"}]}"#;
        let mut prefix = text(Role::User, "prefix", true);
        prefix.meta.harness_id = Some("mc_m0".to_owned());
        prefix.meta.ordinal = None;
        let mut member = text(Role::User, "kept", false);
        member.meta.harness_id = Some("ccm-10".to_owned());
        member.meta.ordinal = Some(0);
        let mut response = surface_response(None, Some(7));
        response.full_array_fingerprint = Some("fp".to_owned());
        response.ck_messages = Some(vec![prefix, member]);
        // This deliberately incomplete proof only exercises extraction. The core
        // custody validator must still reject it before any provider success.
        response.d5_carry = Some(serde_json::from_str(r#"{"schema_version":1,"receipt_id":"00000000-0000-4000-8000-000000000001","archive_id":"archive","manifest_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","row_version":7,"coverage_identity":null,"native_continuation_identity":{"mid":"ccm-1940","index":0,"ordinal":1940},"members":[],"projection_digest":{"sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","row_version":7,"units":[]},"coverage_proof":[]}"#).unwrap());
        response.coverage_ordinal = Some(99);
        let mut captured = None;
        let outcome = plan_outcome_with_carry(
            (true, &mut captured),
            body,
            &[],
            &[],
            "fp",
            response,
            (true, &TtlStats::default()),
        );
        let TransformOutcome::Rewritten(bytes) = outcome else {
            panic!("returned rendering must remain reachable: {outcome:?}")
        };
        let captured = captured.unwrap();
        assert_eq!(captured.folded_frontier, Some(99));
        assert_eq!(
            captured.messages[0].harness_id.as_ref().unwrap().as_str(),
            "mc_m0"
        );
        assert!(captured.messages[0].synthetic);
        assert_eq!(captured.messages[0].ordinal, None);
        assert_eq!(
            captured.messages[1].harness_id.as_ref().unwrap().as_str(),
            "ccm-10"
        );
        assert_eq!(captured.messages[1].ordinal, Some(0));
        assert_eq!(captured.messages[1].blocks[0].bytes, br#"{"text":"kept"}"#);
        let forwarded: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(forwarded["messages"][1]["content"][0]["cache_control"].is_object());
        assert!(forwarded["messages"][1].get("meta").is_none());
    }

    #[test]
    fn d5_ordinary_render_does_not_construct_a_returned_view() {
        let body = br#"{"messages":[{"role":"user","content":"request"}]}"#;
        let mut response = surface_response(None, None);
        response.full_array_fingerprint = Some("fp".to_owned());
        response.ck_messages = Some(vec![text(Role::User, "unstamped ordinary output", false)]);
        let mut captured = None;
        let outcome = plan_outcome_with_carry(
            (false, &mut captured),
            body,
            &[],
            &[],
            "fp",
            response,
            (true, &TtlStats::default()),
        );
        assert!(matches!(outcome, TransformOutcome::Rewritten(_)));
        assert!(captured.is_none());
    }

    // Frozen single-block custody shared with the HTTP fixture. This establishes
    // local admission/read behavior only; it does not certify real MC storage.
    fn seed_module_carry(
        mids: &thalamus_core::MidStore,
        successor: &str,
    ) -> thalamus_core::d5_protocol::AttemptKey {
        use thalamus_core::d5_protocol as p;
        use thalamus_core::mid::d5_store as s;
        let key = p::AttemptKey {
            predecessor_key: p::SessionKey::new("http-predecessor").unwrap(),
            agent: p::AgentId::new("parent").unwrap(),
            incarnation: 1,
            attempt_id: p::AttemptId::new("http-attempt").unwrap(),
            material_fingerprint: p::MaterialFingerprint {
                digest: p::Digest::new(
                    "2d608f23d3f3405b7d35267cb1ab4cf4fe90bc79e369f6e7235978fcd6cd2d66",
                )
                .unwrap(),
                normalization_version: 1,
                excluded_additions: vec![],
            },
        };
        let scope = s::AttemptScope::from_key(&key);
        s::record_restart_fence(
            mids,
            &scope,
            &p::ResolveResult::Resolved {
                attempt_outcome: None,
                p_fence: p::PFence::None,
                fence_generation: 4,
                resolve_generation: 1,
            },
        )
        .unwrap();
        let boot = s::register_ingress_boot(mids, &scope, "fixture-boot").unwrap();
        s::record_ingress_ownership(
            mids,
            &s::IngressOwnership {
                scope,
                boot_id: boot.boot_id,
                watermark: boot.durable_watermark,
                sequence_seen: 1,
                ownership_id: "fixture-owner".to_owned(),
                fence_generation: 4,
                acquired_at_ms: 1,
            },
        )
        .unwrap();
        let assigned = mids
            .assign_and_persist_fps(
                "http-predecessor",
                &[thalamus_core::MessageFps {
                    content_fp: "kept".to_owned(),
                    identity_fp: Some("fixture-kept".to_owned()),
                }],
                1,
            )
            .unwrap();
        assert_eq!(assigned[0].mid, "ccm-0");
        s::persist_attempt(
            mids,
            &s::D5AttemptRecord {
                key: key.clone(),
                lineage_id: "fixture-lineage".to_owned(),
                ingress_ownership_id: "fixture-owner".to_owned(),
                allocation: s::PositionalAllocation {
                    allocation_id: "module-fixture-allocation".to_owned(),
                    messages: vec![s::PositionalIdentity {
                        source_position: 0,
                        mid: assigned[0].mid.clone(),
                        ordinal: 0,
                        source_digest: "fixture-kept".to_owned(),
                    }],
                    reservation_start: None,
                },
                admission_ticket: None,
                receipt_id: None,
                sealed_receipt: None,
                release_authorization: None,
                outcome: s::LocalAttemptOutcome::Unknown,
                attempt_outcome: None,
                redeemed_edge: None,
                outstanding_carry: None,
                aliases: vec![],
                may_have_replied: false,
                send_state: s::SendState::Open,
                alias_open: true,
                fence_generation: 4,
                created_at_ms: 1,
                updated_at_ms: 1,
            },
            s::AdmissionLimits {
                attempts: std::num::NonZeroU64::new(256).unwrap(),
                bytes: std::num::NonZeroU64::new(4194304).unwrap(),
            },
        )
        .unwrap();
        let ticket = p::AdmissionTicket {
            predecessor_key: key.predecessor_key.clone(),
            agent: key.agent.clone(),
            incarnation: 1,
            resolve_generation: 1,
        };
        s::bind_ticket_cas(mids, &key, &ticket).unwrap();
        let known = |value: serde_json::Value| serde_json::json!({"kind":"known","value":value});
        let budget = serde_json::json!({"schema_version":1,"geometry_wire":{"usable_soft":167000,"usable_hard":200000,"absolute_wall":null,"derivation":"independent HTTP custody fixture","reserve_accounting":"once_carved"},"reserve_accounting":"once_carved","output_reserve_mc":known(serde_json::json!({"model":"anthropic/claude-sonnet-4","tokens":20000,"source":"config","units":"tokens"})),"policy_reserve":known(serde_json::json!({"tokens_estimate":561,"reminder_tokens":100,"recognition_suffix_tokens":20,"recognition_suffix_bytes":64,"recognition_suffix_sha256":"7a677cf4b3833d9718f75e0a5703ef003216b33d675ad8d532ac4526a1ced678","estimator":{"name":"mc-tokenizer","version":"fixture"},"model":"anthropic/claude-sonnet-4","profile":"claude-code-anthropic","fixture_manifest_sha256":"66".repeat(32),"margin":{"numerator":3,"denominator":20},"supported_profiles":["claude-code-anthropic"],"dynamic_field_limits":[{"field":"transcript_path","limit":512}],"source":"fixtures"})),"estimator":known(serde_json::json!({"identity":"mc-tokenizer","version":"fixture","model":"anthropic/claude-sonnet-4","units":"tokens"})),"envelope_id":"fixture-envelope","request_sha256":"77".repeat(32),"budget_evidence":{"kind":"fresh"},"estimates":{"system":known(serde_json::json!(1)),"tools":known(serde_json::json!(1)),"m0":known(serde_json::json!(1)),"m1":known(serde_json::json!(1)),"carry":known(serde_json::json!(2)),"policy":known(serde_json::json!(561)),"total_input_X":known(serde_json::json!(567))},"soft_declared":known(serde_json::json!(167000)),"hard_declared":known(serde_json::json!(200000)),"soft_bounded":known(serde_json::json!(167000)),"fit_soft":known(serde_json::json!(167000)),"hard_required":known(serde_json::json!(20567)),"clamp_applied":known(serde_json::json!(false)),"soft_ok":known(serde_json::json!(true)),"hard_ok":known(serde_json::json!(true)),"encoded_bytes":known(serde_json::json!({"archive":1000,"carry_frame":1000,"gateway_limit":67108864,"mc_frame_page_limit":67108864,"configured_archive_limit":1048576})),"failed_caps":[],"unknown_inputs":[]});
        let receipt:p::ReceiptV1=serde_json::from_value(serde_json::json!({"schema_version":1,"receipt_id":"0f5c2d7e-1234-4abc-8def-0123456789ab","attempt_id":"http-attempt","predecessor_key":"http-predecessor","successor_key":null,"lineage_id":"fixture-lineage","owner_key":"http-predecessor","agent":"parent","incarnation":1,"aliases":[{"attempt_id":"http-attempt","ticket":ticket}],"F":key.material_fingerprint,"recognition_token":"aaisem2ekvthpcezvk5q","admission_ticket":ticket,"sealed_state":{"P_state_version":1,"projection_key":"fixture-projection","applied_state_hash":"33".repeat(32),"epoch_before":0,"epoch_after":1,"fence_generation":5,"resolve_generation":2},"ingress":{"boot_id":"fixture-boot","watermark":0,"sequence_seen":1,"ownership_id":"fixture-owner"},"frontiers":{"folded_frontier":null,"first_inherited_ordinal":0,"source_frontier":0,"lineage_anchor":1,"rebase_base":0,"coverage_identity":null,"native_continuation_identity":{"mid":"ccm-1","index":0,"ordinal":1}},"representation":"carry","budget":budget,"manifest":{"schema_version":1,"normalization_version":1,"encoding_version":1,"messages":[{"ordinal":0,"native_mid":"ccm-0","native_position":0,"role":"user","blocks":[{"index":0,"kind":"text","predecessor_identity":{"mid":"ccm-0","index":0,"ordinal":0},"provenance":{"kind":"native","attempt_id":"http-attempt","predecessor_key":"http-predecessor","message_position":0},"source":{"len":15,"sha256":"f43d087af8af5879cea91356d8faa2722d01d97c7c2a87e3360c5060d88841ba"},"served":{"len":15,"sha256":"b669cfeaebf735597688f9216162d72ac102cd69f76dc1aba4760791e77c3a69"},"applied_unit":null,"tool_links":[]}]}]},"refs":{"archive_id":"88".repeat(32),"manifest_digest":"f6df3bd17a6bdf4de665546931c48373654139d0de71db600df9e835af61f25e","applied_state_hash":"33".repeat(32)},"pending_drops":[],"post_seal_drops":[],"post_redeem":null,"state":"SEALED","refusal":null,"negative":null,"edge":null,"sealed_at":"2026-09-14T00:00:00.000Z","released_at":null,"cancelled_before_delivery":null})).unwrap();
        s::record_prepare_result(
            mids,
            &key,
            &p::PrepareResult {
                attempt_outcome: p::AttemptOutcome::Sealed {
                    receipt: Box::new(receipt.clone()),
                },
                p_fence: p::PFence::Sealed {
                    receipt_id: receipt.receipt_id.clone(),
                },
                fence_generation: 5,
            },
        )
        .unwrap();
        let retry = p::RetryIdentity::new("module-fixture-retry").unwrap();
        s::acquire_send_authority(mids, &key, &ticket, &receipt, &key.attempt_id, &retry).unwrap();
        s::complete_send_retry(mids, &key, &retry).unwrap();
        s::close_alias(mids, &key, &key.attempt_id).unwrap();
        let continuation = p::BlockIdentity {
            mid: p::Mid::new("ccm-1").unwrap(),
            index: 0,
            ordinal: 1,
        };
        let text="<summary>\nConversation history compacted and preserved by Magic Context. Full context continues to be served automatically. mc-d5:0f5c2d7e-1234-4abc-8def-0123456789ab:aaisem2ekvthpcezvk5q\n</summary>";
        let scan = thalamus_core::d5_recognition::scan_receipt_markers(
            &[serde_json::json!({"role":"user","content":text})],
            &[thalamus_core::AssignedMid {
                mid: "ccm-1".to_owned(),
                ordinal: 1,
            }],
        );
        let recognition = p::RecognitionIdentity {
            receipt_id: receipt.receipt_id.clone(),
            recognition_token: receipt.recognition_token.clone(),
        };
        let request = p::RedeemRequest {
            predecessor_key: key.predecessor_key.clone(),
            agent: key.agent.clone(),
            incarnation: 1,
            observation: scan.into_observation(true, None),
            candidate: Some(p::SuccessorCandidate {
                successor_key: p::SessionKey::new(successor).unwrap(),
                native_continuation_identity: continuation.clone(),
                continuation_identity: recognition.clone(),
            }),
        };
        thalamus_core::d5_local_transfer::record_redeem_request(mids, &key, &request).unwrap();
        s::record_redeem_result(
            mids,
            &key,
            &p::RedeemResult::Redeemed {
                receipt_id: receipt.receipt_id,
                edge: Box::new(p::LineageEdge {
                    edge_id: p::EdgeId::new("module-fixture-edge").unwrap(),
                    predecessor_key: key.predecessor_key.clone(),
                    successor_key: p::SessionKey::new(successor).unwrap(),
                    agent: key.agent.clone(),
                    material_fingerprint: key.material_fingerprint.clone(),
                    lineage_id: p::LineageId::new("fixture-lineage").unwrap(),
                    continuation_identity: recognition,
                    native_continuation_identity: continuation,
                }),
                existing: false,
                fence_generation: 6,
                lineage_adopted_from: None,
            },
        )
        .unwrap();
        key
    }

    #[tokio::test]
    async fn d5_module_pending_obligation_requires_actual_current_projection() {
        let (mut transform, _, _, _) = transform_and_store_for_apply_test(
            "d5-current-proof",
            MockTransformMode::Healthy { row_version: 1 },
            Default::default(),
            None,
        );
        let key = seed_module_carry(&transform.mids, "d5-module-required");
        let discharged:thalamus_core::d5_protocol::CarryProjectionV1=serde_json::from_value(serde_json::json!({"schema_version":1,"receipt_id":"0f5c2d7e-1234-4abc-8def-0123456789ab","archive_id":"88".repeat(32),"manifest_digest":"f6df3bd17a6bdf4de665546931c48373654139d0de71db600df9e835af61f25e","row_version":7,"coverage_identity":null,"native_continuation_identity":{"mid":"ccm-1","index":0,"ordinal":1},"members":[{"identity":{"mid":"ccm-0","index":0,"ordinal":0},"validation":{"kind":"projection_digest","unit":"reduction-empty","row_version":7,"sha256":"b77ac23a244e2bd2cf3efd37e3fb39a895e307006f6297b34b04a9b6e1501c46"}}],"projection_digest":{"sha256":"8bd266e82ca0344f38d4f454906b1350df3e53ef61e26f56a13d4cdefb2f569f","row_version":7,"units":[{"unit":"reduction-empty","kind":{"kind":"reduction"},"coverage":{"start":0,"end":0},"locator":null,"sha256":"b77ac23a244e2bd2cf3efd37e3fb39a895e307006f6297b34b04a9b6e1501c46"}]},"coverage_proof":[{"kind":"discharged","by":{"kind":"reduction","units":["reduction-empty"]}}]})).unwrap();
        thalamus_core::mid::d5_store::accept_carry_pass(
            &transform.mids,
            &key,
            &discharged,
            &[],
            None,
        )
        .unwrap();
        assert!(
            thalamus_core::mid::d5_store::load_attempt_by_key(&transform.mids, &key)
                .unwrap()
                .unwrap()
                .outstanding_carry
                .unwrap()
                .discharged
        );
        let peer = Arc::new(MockTransformConsumer {
            mode: Mutex::new(Some(MockTransformMode::Healthy { row_version: 1 })),
            seen: Mutex::new(Vec::new()),
        });
        transform.consumer = peer.clone();
        let runtime = Arc::new(thalamus_core::d5_admission::D5Runtime::new(
            thalamus_core::d5_admission::D5Config {
                profile: thalamus_core::d5_protocol::ProfileId::new(SERIALIZER_PROFILE).unwrap(),
                store: Arc::clone(&transform.mids),
                client: None,
                durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
            },
        ));
        assert!(matches!(
            runtime
                .custody_requirements(
                    thalamus_core::d5_protocol::SessionKey::new("d5-module-required").unwrap(),
                    thalamus_core::d5_protocol::AgentId::new("parent").unwrap()
                )
                .await
                .unwrap(),
            thalamus_core::d5_local_transfer::CustodyRequirements::CurrentProof {
                pending: true,
                ..
            }
        ));
        let mut input = transform_input("d5-module-required", String::new());
        input.instance_token = None;
        input.d5_runtime = Some(runtime);
        let result = transform.apply(&input).await;
        assert_eq!(peer.seen.lock().unwrap().len(), 1);
        assert!(
            matches!(result.outcome,TransformOutcome::RawOnlyFence(ref reason) if reason.contains("required carry proof is absent"))
        );
        assert!(result.d5_returned.is_none());
        assert!(result.d5_carry.is_none());
        drop(result);
        *peer.mode.lock().unwrap() = Some(MockTransformMode::UnneededCarry);
        let malformed = transform.apply(&input).await;
        assert_eq!(
            malformed.d5_failure,
            Some(thalamus_core::d5_carry::D5Failure::CarryMismatch)
        );
        assert!(malformed.d5_returned.is_none());
        assert!(malformed.d5_carry.is_none());
        assert_eq!(peer.seen.lock().unwrap().len(), 2);
        assert_eq!(
            thalamus_core::mid::d5_store::load_accepted_carry(&transform.mids, &key)
                .unwrap()
                .unwrap()
                .proof,
            discharged
        );
    }

    #[tokio::test]
    async fn d5_module_none_has_no_view_or_carry_verdict_but_unavailable_store_refuses() {
        for corrupt in [false, true] {
            let (mut transform, _, _, shared) = transform_and_store_for_apply_test(
                "d5-module-requirements",
                MockTransformMode::UnneededCarry,
                Default::default(),
                None,
            );
            let peer = Arc::new(MockTransformConsumer {
                mode: Mutex::new(Some(MockTransformMode::UnneededCarry)),
                seen: Mutex::new(Vec::new()),
            });
            transform.consumer = peer.clone();
            let runtime = Arc::new(thalamus_core::d5_admission::D5Runtime::new(
                thalamus_core::d5_admission::D5Config {
                    profile: thalamus_core::d5_protocol::ProfileId::new(SERIALIZER_PROFILE)
                        .unwrap(),
                    store: Arc::clone(&transform.mids),
                    client: None,
                    durable_jobs: thalamus_core::proxy::default_durable_job_gate(),
                },
            ));
            let mut input = transform_input("d5-module-scope", String::new());
            input.instance_token = None;
            input.d5_runtime = Some(runtime);
            if corrupt {
                shared
                    .with_conn_fenced(|conn| conn.execute_batch("DROP TABLE d5_allocations"))
                    .unwrap();
            }
            let result = transform.apply(&input).await;
            assert!(result.d5_returned.is_none());
            assert!(result.d5_carry.is_none());
            if corrupt {
                assert_eq!(
                    result.d5_failure,
                    Some(thalamus_core::d5_carry::D5Failure::Unavailable)
                );
                assert!(peer.seen.lock().unwrap().is_empty());
            } else {
                assert!(matches!(result.outcome, TransformOutcome::Rewritten(_)));
                assert!(result.d5_failure.is_none());
                assert_eq!(peer.seen.lock().unwrap().len(), 1);
            }
        }
    }

    #[test]
    fn d5_required_projection_decode_is_strict_while_none_is_not_a_verdict() {
        let mut response = surface_response(None, Some(1));
        response.d5_carry = Some(
            serde_json::value::to_raw_value(&serde_json::json!({"kind":"not-a-current-proof"}))
                .unwrap(),
        );
        assert!(decode_required_carry(&response, false).unwrap().is_none());
        assert!(decode_required_carry(&response, true).is_err());
        response.d5_carry = None;
        assert!(decode_required_carry(&response, true).unwrap().is_none());
    }

    #[tokio::test]
    async fn d5_capture_uses_real_mid_history_without_transform_peer_calls() {
        let (mut transform, _, _, _) = transform_and_store_for_apply_test(
            "d5-capture",
            MockTransformMode::Unavailable,
            RowVersionTracker::default(),
            None,
        );
        let peer = Arc::new(MockTransformConsumer {
            mode: Mutex::new(Some(MockTransformMode::Unavailable)),
            seen: Mutex::new(Vec::new()),
        });
        transform.consumer = peer.clone();
        let identity = thalamus_core::RequestIdentity {
            session_id: "d5-capture-session".to_owned(),
            agent: thalamus_core::AgentClass::Parent,
            project_root: Some("/tmp/project".to_owned()),
        };
        let jobs = thalamus_core::d5_admission::DurableJobGate::new(
            std::num::NonZeroUsize::new(2).unwrap(),
        );
        let occupied_a = jobs.try_reserve().unwrap();
        let occupied_b = jobs.try_reserve().unwrap();
        let error = transform
            .capture_compaction(b"not JSON", &identity, &jobs)
            .await
            .err()
            .expect("saturated capture must refuse");
        assert!(
            error.starts_with("preservation job admission:"),
            "admission must precede source parsing: {error}"
        );
        drop(occupied_a);
        drop(occupied_b);
        let first = br#"{"model":"claude-sonnet-4","messages":[{"role":"user","content":"first"},{"role":"user","content":[{"type":"text","text":"spinner"},{"type":"text","text":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. summarize REMINDER: Do NOT call any tools."}]}]}"#;
        let second = br#"{"model":"claude-sonnet-4","messages":[{"role":"user","content":"first"},{"role":"user","content":[{"type":"text","text":"replacement"},{"type":"text","text":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. summarize REMINDER: Do NOT call any tools."}]}]}"#;
        let initial = transform
            .capture_compaction(first, &identity, &jobs)
            .await
            .unwrap();
        let changed = transform
            .capture_compaction(second, &identity, &jobs)
            .await
            .unwrap();
        let retry = transform
            .capture_compaction(second, &identity, &jobs)
            .await
            .unwrap();
        assert_eq!(initial.predecessor_key, changed.predecessor_key);
        assert_eq!(changed.predecessor_key, retry.predecessor_key);
        assert_eq!(changed.agent.as_str(), "parent");
        assert_eq!(initial.positions[1].ordinal, 1);
        assert_eq!(changed.positions[1].source_position, 1);
        assert_eq!(changed.positions[1].ordinal, 2);
        assert_eq!(changed.messages[1].ordinal, 2);
        assert_eq!(
            changed.messages[1].blocks[0].bytes,
            br#"{"text":"replacement"}"#
        );
        assert_eq!(changed.positions, retry.positions);
        assert_eq!(changed.messages, retry.messages);
        assert!(peer.seen.lock().unwrap().is_empty());
        assert!(peer.mode.lock().unwrap().is_some());
    }

    #[test]
    fn relative_project_root_cannot_create_a_command_bind() {
        let input = TransformInput {
            d5_runtime: None,
            mid_turn: false,
            body: Vec::new(),
            wire_message_count: 0,
            session_id: "session".into(),
            agent_id: None,
            project_root: Some("relative/project".into()),
            guidance_hash16: "0".into(),
            tool_present: false,
            extended_cache_ttl_offered: true,
            request_stamp: Some(thalamus_core::RequestStamp {
                boot_id: Arc::from("boot"),
                request_sequence: 1,
                request_observed_at_ms: 1,
            }),
            instance_token: Some("instance".into()),
            instance_map: None,
            channel2_ledger: None,
            geometry: thalamus_core::proxy::geometry_for_request(
                thalamus_core::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS,
                &[],
            ),
        };
        assert!(atomic_command_bind(&input, 1).is_none());

        let absolute = TransformInput {
            d5_runtime: None,
            mid_turn: false,
            project_root: Some("/absolute/project".into()),
            ..input
        };
        assert_eq!(
            atomic_command_bind(&absolute, 2).unwrap().project_root,
            "/absolute/project"
        );
    }

    /// A damaged lineage row degrades the request, and does not bring down the gateway.
    ///
    /// This process sits on every request, and each connection is served by its own task,
    /// so an unwinding panic here costs one request. That containment is the reason the
    /// store's refusals are safe to be strict about -- but it only holds while the refusal
    /// arrives as a value. A panic on this path is a request the harness never gets an
    /// answer to, and a refusal that stops describing itself.
    ///
    /// The store cannot be asked to demonstrate this, because the property belongs to its
    /// caller: it is not "the row was refused" but "the refusal was carried". So this
    /// damages a row underneath a real transform and requires the pass to come back as a
    /// value that forwards the request unchanged.
    #[tokio::test]
    async fn a_damaged_lineage_row_degrades_rather_than_bringing_down_the_gateway() {
        let (transform, commands, _wake, shared) = transform_and_store_for_apply_test(
            "damaged-lineage",
            MockTransformMode::Healthy { row_version: 1 },
            RowVersionTracker::default(),
            None,
        );
        let (token, _command_id) = enqueue_apply_command(&commands, "damaged-lineage");

        // A first pass, so there is a row to damage.
        let healthy = transform
            .apply(&transform_input("session-damaged", token.clone()))
            .await;
        assert!(
            healthy.resolved_conversation_key.is_some(),
            "the first pass did not resolve, so the row damaged below may not exist"
        );

        // Two messages given the same identity: impossible to write, so it means the row
        // was damaged from outside.
        shared
            .with_conn(|conn| {
                let pins: String = conn.query_row(
                    "SELECT pins_json FROM mid_sidecar WHERE session_id = ?1",
                    ("session-damaged",),
                    |r| r.get(0),
                )?;
                let mut rows: Vec<serde_json::Value> = serde_json::from_str(&pins).unwrap();
                assert!(
                    rows.len() >= 2,
                    "too few pins to create a duplicate, so this proves nothing: {pins}"
                );
                rows[1]["ordinal"] = rows[0]["ordinal"].clone();
                let forged = serde_json::to_string(&rows).unwrap();
                let affected = conn.execute(
                    "UPDATE mid_sidecar SET pins_json = ?2 WHERE session_id = ?1",
                    ("session-damaged", &forged),
                )?;
                assert_eq!(
                    affected, 1,
                    "the damage did not apply, so this proves nothing"
                );
                Ok(())
            })
            .unwrap();

        // The pass must return. Were the caller to panic instead, this await would unwind
        // the test rather than yield a result.
        let degraded = transform
            .apply(&transform_input("session-damaged", token))
            .await;

        assert!(
            matches!(degraded.outcome, TransformOutcome::Unavailable(_)),
            "a damaged row did not degrade the pass: {:?}",
            degraded.outcome
        );
        assert!(
            degraded.resolved_conversation_key.is_none(),
            "a damaged row resolved a lineage anyway, so later state would key off it"
        );
    }

    /// A turn carries the model key; a side request does not.
    ///
    /// The guard is what matters here rather than the field. The consumer stores the key
    /// and resolves the user's thresholds from it, so a harness side request -- naming a
    /// conversation, probing a quota, none of which the user asked for -- must not be able
    /// to re-key a whole session's configuration by carrying a model of its own. Both
    /// halves are asserted against what actually reached the consumer, because a field
    /// that is built correctly and never sent looks identical here to one that is sent.
    #[tokio::test]
    async fn only_a_conversational_turn_carries_the_model_key() {
        for (label, messages, expected) in [
            ("turn", 2usize, Some("anthropic/claude-sonnet-5")),
            ("side-request", 1usize, None),
        ] {
            let (mids, commands, _shared) = command_test_stores(&format!("model-key-{label}"));
            let consumer = Arc::new(MockTransformConsumer {
                mode: Mutex::new(Some(MockTransformMode::Healthy { row_version: 1 })),
                seen: Mutex::new(Vec::new()),
            });
            let transform = SubcTransform {
                consumer: Arc::clone(&consumer) as Arc<dyn TransformConsumer>,
                module_id: "mock-transform".into(),
                call_opts: CallOptions::default(),
                mids,
                usage_store: UsageStore::new(),
                row_versions: RowVersionTracker::default(),
                deadline_stats: Arc::new(DeadlineStats::default()),
                ttl_stats: Arc::new(TtlStats::default()),
                commands,
                command_wake: Arc::new(RecordingCommandWake::default()),
                response_observations: ResponseObservationStore::new(),
                response_dump_dir: None,
                compaction_observations: None,
                descent_edges: None,
                test_budget: None,
            };

            let mut input = transform_input(&format!("session-{label}"), format!("tok-{label}"));
            input.body = body_with_model(messages, "claude-sonnet-5");
            input.wire_message_count = messages;
            input.mid_turn = label == "turn";
            let _ = transform.apply(&input).await;

            let sent = consumer.seen.lock().unwrap();
            let request = sent.first().expect("the consumer was never called");
            assert_eq!(
                request.get("model_key").and_then(|v| v.as_str()),
                expected,
                "{label} sent the wrong model key"
            );
            assert_eq!(
                request.get("mid_turn").and_then(|v| v.as_bool()),
                Some(input.mid_turn),
                "the consumer must receive the native turn hint, including explicit false"
            );
        }
    }

    #[tokio::test]
    async fn real_apply_branches_publish_bound_commands_once() {
        let cases = [
            (
                "rewrite",
                MockTransformMode::Healthy { row_version: 1 },
                "rewritten",
            ),
            (
                "integrity-fence",
                MockTransformMode::IntegrityFence,
                "fence",
            ),
            ("unavailable", MockTransformMode::Unavailable, "unavailable"),
            (
                "decode-failure",
                MockTransformMode::GarbageResponse,
                "decode",
            ),
        ];
        for (label, mode, expected) in cases {
            let (transform, commands, wake) = transform_for_apply_test(
                &format!("real-apply-{label}"),
                mode,
                RowVersionTracker::default(),
                None,
            );
            let (token, command_id) = enqueue_apply_command(&commands, label);
            let result = transform
                .apply(&transform_input(&format!("session-{label}"), token))
                .await;
            match expected {
                "rewritten" => assert!(matches!(result.outcome, TransformOutcome::Rewritten(_))),
                "fence" => assert!(matches!(result.outcome, TransformOutcome::RawOnlyFence(_))),
                "unavailable" => {
                    assert!(matches!(result.outcome, TransformOutcome::Unavailable(_)))
                }
                "decode" => assert!(matches!(
                    result.outcome,
                    TransformOutcome::RawOnlyFence(ref reason) if reason.contains("decode response")
                )),
                _ => unreachable!(),
            }
            let snapshot = commands.snapshot(now_ms()).unwrap();
            assert_eq!(snapshot.retry_pending.count, 1, "case {label}");
            assert_eq!(snapshot.bound_waiting_current.count, 0, "case {label}");
            assert_eq!(wake.0.lock().unwrap().as_slice(), [command_id]);
        }
    }

    #[tokio::test]
    async fn parent_publish_survives_a_later_transform_upstream_failure() {
        let (transform, _, _) = transform_for_apply_test(
            "publish-before-failure",
            MockTransformMode::Unavailable,
            RowVersionTracker::default(),
            None,
        );
        let instance_map = thalamus_core::InstanceMap::new();
        let mut input = transform_input("session-publish", "instance-publish".into());
        input.instance_map = Some(instance_map.clone());

        let result = transform.apply(&input).await;
        assert!(matches!(result.outcome, TransformOutcome::Unavailable(_)));
        let entry = instance_map.resolve("instance-publish").unwrap();
        assert_eq!(entry.conversation_key, "session-publish");
        assert_eq!(entry.epoch, 0);
    }

    /// A request that cannot be understood must leave no trace in durable state.
    ///
    /// When a request cannot be decoded there is nothing to compact, and the safe answer is
    /// to forward it untouched. What matters beyond the answer is that the attempt does not
    /// mint message identities or move the conversation's epoch: those persist, and a
    /// conversation that gained identities from a request nobody could read would carry
    /// them forward into every later turn.
    ///
    /// Asserting only that the outcome is unavailable would leave that unchecked. But
    /// asserting an absence proves nothing on its own -- if the storage were never reached
    /// at all, "no identities were written" would hold for the wrong reason. So this first
    /// establishes on the SAME store that a readable request DOES write them, and only then
    /// asserts that an unreadable one does not.
    #[tokio::test]
    async fn an_unreadable_request_writes_no_durable_identities() {
        let (transform, commands, _wake) = transform_for_apply_test(
            "real-apply-undecodable",
            MockTransformMode::Healthy { row_version: 1 },
            RowVersionTracker::default(),
            None,
        );

        // The known-positive, on this exact store: a readable request writes identities.
        let (readable_token, _) = enqueue_apply_command(&commands, "readable");
        let readable = transform
            .apply(&transform_input("session-readable", readable_token))
            .await;
        let readable_key = readable
            .resolved_conversation_key
            .clone()
            .expect("a readable request resolves its lineage");
        let written = transform.mids.pins(&readable_key).unwrap();
        assert!(
            !written.is_empty(),
            "the apparatus never wrote identities even for a readable request, so the \
             absence checked below would prove nothing"
        );

        // Now the property itself, on that same store: an unreadable request must mint no
        // identities and leave the epoch where it was.
        let (unreadable_token, _) = enqueue_apply_command(&commands, "unreadable");
        let mut input = transform_input("session-unreadable", unreadable_token);
        input.body =
            br#"{"messages":[{"role":"conductor","content":"who?"}],"system":"s"}"#.to_vec();
        input.wire_message_count = 1;
        let result = transform.apply(&input).await;

        assert!(
            matches!(&result.outcome, TransformOutcome::Unavailable(reason) if reason.starts_with("decode:")),
            "expected the undecodable request to degrade, got {:?}",
            result.outcome
        );
        let key = transform
            .mids
            .current_conversation_key("session-unreadable", None)
            .unwrap();
        assert!(
            transform.mids.pins(&key).unwrap().is_empty(),
            "an unreadable request minted durable identities; the conversation would carry \
             them into every later turn"
        );
    }

    /// An older generation must be WITHHELD, not merely reported as stale.
    ///
    /// Generations are admitted in order so a newer projection of a conversation can never
    /// be overtaken by an older one on its way to the provider. The tracker's own tests
    /// prove it RECOGNISES an older generation; that says nothing about whether the caller
    /// acts on the recognition. An implementation that noticed the staleness and forwarded
    /// the old projection regardless would satisfy every test naming the stale case, while
    /// the provider silently received a conversation that had already moved on.
    ///
    /// So this asserts the outcome carries no rewrite.
    #[tokio::test]
    async fn a_stale_generation_is_withheld_and_not_merely_reported() {
        let row_versions = RowVersionTracker::default();
        // A newer generation has already been admitted for this lineage, so the response
        // below arrives out of order.
        let (_, permit) = row_versions.admit("session-stale-gen", 9).await;
        drop(permit);

        let (transform, commands, _wake) = transform_for_apply_test(
            "real-apply-stale-gen",
            MockTransformMode::Healthy { row_version: 3 },
            row_versions,
            None,
        );
        let (token, _command_id) = enqueue_apply_command(&commands, "stale-gen");
        let result = transform
            .apply(&transform_input("session-stale-gen", token))
            .await;

        match &result.outcome {
            TransformOutcome::RawOnlyFence(reason) => {
                assert!(
                    reason.contains("stale"),
                    "fenced for an unrelated reason, so this proves nothing about \
                     generation ordering: {reason}"
                );
            }
            TransformOutcome::Rewritten(_) => panic!(
                "the stale generation was carried into a rewrite; recognising it while \
                 still forwarding it is the failure this guards, and the provider would \
                 receive a conversation that had already moved on"
            ),
            other => panic!("expected a fence for the stale generation, got {other:?}"),
        }
        assert_eq!(
            result.row_version,
            Some(3),
            "the rejected generation should still be reported for diagnostics"
        );
    }

    #[tokio::test]
    async fn real_apply_row_gate_timeout_publishes_before_backstop() {
        let row_versions = RowVersionTracker::default();
        let (_, held_permit) = row_versions.admit("session-row-timeout", 1).await;
        let (transform, commands, wake) = transform_for_apply_test(
            "real-apply-row-timeout",
            MockTransformMode::Healthy { row_version: 2 },
            row_versions,
            Some(Duration::from_millis(15)),
        );
        let (token, command_id) = enqueue_apply_command(&commands, "row-timeout");
        let started = Instant::now();
        let result = transform
            .apply(&transform_input("session-row-timeout", token))
            .await;
        assert!(matches!(
            &result.outcome,
            TransformOutcome::Unavailable(reason)
                if reason.contains("row-version admission")
        ));
        // The permit above is held for the whole test, so an admission wait that ignored
        // its budget would never return at all. What this bound actually separates is the
        // 15ms budget being honoured from one of the real tiers being used instead -- 120s
        // ordinary, 1500s emergency. Those candidates are four orders of magnitude apart,
        // so the bound only has to sit between them, and a bound close to either end buys
        // no discrimination while inheriting every scheduler delay on a shared host.
        assert!(started.elapsed() < Duration::from_secs(5));
        let snapshot = commands.snapshot(now_ms()).unwrap();
        assert_eq!(snapshot.retry_pending.count, 1);
        assert_eq!(snapshot.bound_waiting_current.count, 0);
        assert_eq!(wake.0.lock().unwrap().as_slice(), [command_id]);
        drop(held_permit);
    }

    #[test]
    fn wire_observations_omit_zero_and_future_values() {
        assert_eq!(
            wire_observations(Some(99), Some(100)),
            (Some(99), Some(100))
        );
        assert_eq!(wire_observations(Some(0), Some(100)), (None, Some(100)));
        assert_eq!(wire_observations(Some(101), Some(100)), (None, Some(100)));
        assert_eq!(wire_observations(Some(99), Some(0)), (None, None));
        assert_eq!(wire_observations(None, None), (None, None));
    }

    fn body_with(n: usize) -> Vec<u8> {
        body_with_model(n, "claude-sonnet-5")
    }

    /// A body shaped like the harness's: a `system` ARRAY whose blocks carry the two
    /// markers it places, rather than the marker-free scalar the other fixtures use.
    ///
    /// That difference decides how many of the provider's four breakpoints are left for
    /// message anchors, so a fixture without it exercises marker planning at a budget the
    /// harness never actually sends.
    fn body_with_harness_system(n: usize) -> Vec<u8> {
        let msgs: Vec<serde_json::Value> = (0..n)
            .map(|i| serde_json::json!({ "role": "user", "content": format!("m{i}") }))
            .collect();
        let marker = serde_json::json!({ "type": "ephemeral" });
        serde_json::to_vec(&serde_json::json!({
            "model": "claude-sonnet-5",
            "messages": msgs,
            "system": [
                { "type": "text", "text": "billing" },
                { "type": "text", "text": "identity", "cache_control": marker },
                { "type": "text", "text": "prompt", "cache_control": marker },
            ],
        }))
        .unwrap()
    }

    fn body_with_model(n: usize, model: &str) -> Vec<u8> {
        let msgs: Vec<String> = (0..n)
            .map(|i| format!(r#"{{"role":"user","content":"m{i}"}}"#))
            .collect();
        format!(
            r#"{{"model":"{model}","messages":[{}],"system":"s"}}"#,
            msgs.join(",")
        )
        .into_bytes()
    }

    #[test]
    fn marker_anchor_splice_matches_full_array_encode_byte_for_byte() {
        let mut rendered = vec![
            text(Role::User, "m0", true),
            text(Role::Assistant, "unchanged scalar", false),
            text(Role::User, "newest user tail", false),
        ];
        rendered[1]
            .provider_extras
            .entry("anthropic".to_string())
            .or_default()
            .insert("content_form".to_string(), serde_json::json!("scalar"));

        let marker_free_encoded =
            broca_provider::families::anthropic_encode::encode_messages(&rendered).unwrap();
        let applied_markers = apply_cc_cache_markers(&mut rendered, 2, None).unwrap();
        assert_eq!(applied_markers, vec![(2, 0), (0, 0)]);

        let full_reencode =
            broca_provider::families::anthropic_encode::encode_messages(&rendered).unwrap();
        let spliced =
            splice_reencoded_marker_anchors(marker_free_encoded, &rendered, &applied_markers)
                .unwrap();
        let full_bytes: Vec<&[u8]> = full_reencode
            .iter()
            .map(|message| message.get().as_bytes())
            .collect();
        let spliced_bytes: Vec<&[u8]> = spliced
            .iter()
            .map(|message| message.get().as_bytes())
            .collect();
        assert_eq!(spliced_bytes, full_bytes);
    }

    #[test]
    fn empty_marker_plan_returns_original_encoded_messages() {
        let mut rendered = vec![text(Role::User, "no marker budget", false)];
        let marker_free_encoded =
            broca_provider::families::anthropic_encode::encode_messages(&rendered).unwrap();
        let original_ptrs: Vec<*const serde_json::value::RawValue> = marker_free_encoded
            .iter()
            .map(|message| message.as_ref() as *const _)
            .collect();
        let applied_markers = apply_cc_cache_markers(&mut rendered, 4, None).unwrap();
        assert!(applied_markers.is_empty());

        let encoded =
            splice_reencoded_marker_anchors(marker_free_encoded, &rendered, &applied_markers)
                .unwrap();
        assert!(original_ptrs
            .iter()
            .zip(&encoded)
            .all(|(original, message)| std::ptr::eq(*original, message.as_ref())));
    }

    fn surface_response(
        surface_state: Option<WireSurfaceState>,
        row_version: Option<u64>,
    ) -> TransformResponse {
        TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".to_string(),
            full_array_fingerprint: None,
            coverage_ordinal: None,
            boundary_id: None,
            ck_messages: None,
            surface_state: surface_state.map_or(FieldPresence::Missing, FieldPresence::Value),
            row_version: row_version.map_or(FieldPresence::Missing, FieldPresence::Value),
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        }
    }

    /// The geometry reaches the wire as its own object, alongside the usage denominator
    /// rather than in place of it.
    ///
    /// Both are asserted because they are consumed by different rules on the far side --
    /// the bands still read the usage number, only the wall reads these. A change that
    /// moved the denominator into geometry would leave the bands with nothing, and would
    /// look correct in a test that only checked the new field arrived.
    #[test]
    fn the_request_carries_both_ceilings_without_disturbing_the_band_denominator() {
        let request = TransformRequest {
            mid_turn: false,
            channel2_delivered_id: None,
            kind: "transform",
            v: 2,
            serializer_profile: SERIALIZER_PROFILE,
            session_id: "s1",
            render_config: "rc".into(),
            tool_present: false,
            model_key: None,
            prev_response_completed_at_ms: None,
            request_observed_at_ms: None,
            full_array_fingerprint: None,
            messages: Vec::new(),
            usage: Some(WireUsage {
                current_total_input_tokens: 120_000,
                context_limit_tokens: 167_000,
            }),
            geometry: Some(WireGeometry {
                usable_soft: 167_000,
                usable_hard: 200_000,
                derivation: "test".into(),
            }),
            descent: None,
        };
        let wire = serde_json::to_value(&request).unwrap();

        assert_eq!(
            wire["mid_turn"], false,
            "a boundary must be explicit, not omitted"
        );
        let continued = TransformRequest {
            mid_turn: true,
            ..request
        };
        assert_eq!(serde_json::to_value(&continued).unwrap()["mid_turn"], true);
        assert_eq!(wire["geometry"]["usable_soft"], 167_000);
        assert_eq!(wire["geometry"]["usable_hard"], 200_000);
        assert_eq!(
            wire["usage"]["context_limit_tokens"], 167_000,
            "the band denominator must still be where the consumer reads it"
        );
    }

    /// A request that resolves no geometry omits the key rather than sending nulls, so a
    /// consumer that predates the field reads exactly what it read before.
    #[test]
    fn a_request_without_geometry_omits_the_key_entirely() {
        let wire = descent_request(None);
        assert!(
            wire.get("geometry").is_none(),
            "absent geometry must not appear at all: {wire}"
        );
    }

    fn descent_request(descent: Option<WireDescent>) -> serde_json::Value {
        let request = TransformRequest {
            mid_turn: false,
            channel2_delivered_id: None,
            kind: "transform",
            v: 2,
            serializer_profile: SERIALIZER_PROFILE,
            session_id: "s1",
            render_config: "rc".into(),
            tool_present: false,
            model_key: None,
            prev_response_completed_at_ms: None,
            request_observed_at_ms: None,
            full_array_fingerprint: None,
            messages: Vec::new(),
            usage: None,
            geometry: None,
            descent,
        };
        serde_json::to_value(&request).unwrap()
    }

    /// A model key names the provider that bills for the model, and passes the id through
    /// otherwise. The consumer resolves a key by stripping dash segments, so a dated id
    /// must arrive whole for that walk to fall back correctly.
    #[test]
    fn a_model_key_names_the_billing_provider_and_keeps_the_id_whole() {
        assert_eq!(
            model_key("claude-sonnet-5").as_deref(),
            Some("anthropic/claude-sonnet-5")
        );
        assert_eq!(
            model_key("Claude-Sonnet-5-20260101").as_deref(),
            Some("anthropic/claude-sonnet-5-20260101"),
            "a dated id must survive whole, so the consumer's own fallback can shorten it"
        );
        // A body with no model is not a model named "": absent means "use defaults", and
        // sending a key with an empty id would ask the consumer to resolve a model that
        // does not exist.
        assert_eq!(model_key(""), None);
        assert_eq!(model_key("   "), None);
    }

    /// An ordinary turn must carry no descent keys at all. The far side reads an absent
    /// group as "nothing was replaced", so a group of nulls on every turn would be a
    /// different statement from silence and would have to be interpreted rather than
    /// ignored.
    #[test]
    fn an_ordinary_turn_sends_no_descent_fields() {
        let value = descent_request(None);
        let object = value.as_object().unwrap();
        for field in [
            "lineage_switched",
            "descent_edge_id",
            "prior_conversation_key",
            "prior_epoch",
            "new_epoch",
            "constituents",
            "compaction_observed",
        ] {
            assert!(
                !object.contains_key(field),
                "an unreplaced conversation sent {field}"
            );
        }
        assert!(
            object.contains_key("session_id"),
            "the rest still serializes"
        );
    }

    /// The descent group sits alongside the request's own fields rather than nested
    /// under a key, and every field the far side reads is present under the exact name
    /// it expects.
    #[test]
    fn a_replaced_conversation_sends_the_whole_descent_group_inline() {
        let value = descent_request(Some(WireDescent {
            lineage_switched: true,
            descent_edge_id: 7,
            prior_conversation_key: "k-old".into(),
            prior_epoch: 11,
            new_epoch: 12,
            constituents: vec![WireHop("k-old".into(), "k-new".into(), 12)],
            compaction_observed: true,
        }));

        assert_eq!(value["lineage_switched"], serde_json::json!(true));
        assert_eq!(value["descent_edge_id"], serde_json::json!(7));
        assert_eq!(value["prior_conversation_key"], serde_json::json!("k-old"));
        assert_eq!(value["prior_epoch"], serde_json::json!(11));
        assert_eq!(value["new_epoch"], serde_json::json!(12));
        assert_eq!(value["compaction_observed"], serde_json::json!(true));
        // Hops travel as positional triples, so a reader indexes them rather than
        // looking up names. Asserted as exact JSON because the shape is the contract.
        assert_eq!(
            value["constituents"],
            serde_json::json!([["k-old", "k-new", 12]])
        );
        assert!(
            value.get("descent").is_none(),
            "the group is inline, not nested under its own key"
        );
    }

    /// An unexplained replacement must say so explicitly rather than by omission: the
    /// far side reads false as "do not carry history across this", and a missing field
    /// would read the same as an absent group.
    #[test]
    fn an_unexplained_replacement_says_so_rather_than_omitting_the_field() {
        let value = descent_request(Some(WireDescent {
            lineage_switched: true,
            descent_edge_id: 1,
            prior_conversation_key: "k-old".into(),
            prior_epoch: 1,
            new_epoch: 2,
            constituents: vec![WireHop("k-old".into(), "k-new".into(), 2)],
            compaction_observed: false,
        }));
        assert_eq!(value["compaction_observed"], serde_json::json!(false));
    }

    /// An acknowledgement retires a link whether the history was carried forward or the
    /// descent was refused, so the two outcomes are indistinguishable without the
    /// disposition. Reading a refusal as a success is the tempting direction, and the
    /// only defence is that the field decodes when present and stays absent when not,
    /// rather than defaulting to either meaning.
    #[test]
    fn a_finished_descent_reports_what_became_of_it() {
        let refused: TransformResponse = serde_json::from_value(serde_json::json!({
            "status": "ok",
            "lineage_switch_consumed_id": 6,
            "lineage_descent_disposition": "cycle_detected",
        }))
        .unwrap();
        assert_eq!(refused.lineage_switch_consumed_id, Some(6));
        assert_eq!(
            refused.lineage_descent_disposition.as_deref(),
            Some("cycle_detected"),
            "a refusal must be readable here, not only in the far side's records"
        );

        let carried: TransformResponse = serde_json::from_value(serde_json::json!({
            "status": "ok",
            "lineage_switch_consumed_id": 6,
            "lineage_descent_disposition": "descended",
        }))
        .unwrap();
        assert_eq!(
            carried.lineage_descent_disposition.as_deref(),
            Some("descended")
        );

        // A peer that predates the field sends nothing. Absent must stay absent: reading
        // it as either outcome would invent an answer the peer never gave.
        let silent: TransformResponse = serde_json::from_value(serde_json::json!({
            "status": "ok",
            "lineage_switch_consumed_id": 6,
        }))
        .unwrap();
        assert_eq!(silent.lineage_descent_disposition, None);
    }

    /// The acknowledgement is optional on the wire, so a far side that never carries
    /// history forward is decodable by this build.
    #[test]
    fn a_response_without_an_acknowledgement_decodes() {
        let response: TransformResponse =
            serde_json::from_value(serde_json::json!({"status": "ok"})).unwrap();
        assert_eq!(response.lineage_switch_consumed_id, None);

        let acked: TransformResponse = serde_json::from_value(
            serde_json::json!({"status": "ok", "lineage_switch_consumed_id": 4}),
        )
        .unwrap();
        assert_eq!(acked.lineage_switch_consumed_id, Some(4));
    }

    #[test]
    fn status_repin_cannot_change_frozen_request_local_tagger_member() {
        assert_eq!(EXPECTED_TAGGER_EPOCH, 4);
        assert_eq!(LEGACY_RENDER_CONFIG_TF, 1);
        assert_eq!(
            build_render_config("abc", false),
            "claude-code-anthropic␟claude-code␟pe1␟tf0␟gabc"
        );
        assert_eq!(
            build_render_config("abc", true),
            "claude-code-anthropic␟claude-code␟pe1␟tf1␟gabc"
        );
    }

    /// The `pe` value on the wire must stay frozen even when [`PROFILE_EPOCH`], which is
    /// only an off-wire compatibility assertion, is raised to match a newer Magic Context.
    ///
    /// Magic Context already performs one coordinated hard fold internally whenever it
    /// bumps its own profile epoch. `render_config` is an input to that same fold
    /// discipline, so if the wire value tracked the assertion, raising the assertion would
    /// change the emitted bytes and force a second, redundant fold on every live session.
    /// Pinning the exact bytes here means the assertion can be raised without altering any
    /// request; re-coupling the two constants makes these literals disagree.
    #[test]
    fn status_repin_cannot_change_frozen_request_local_profile_member() {
        assert_eq!(LEGACY_RENDER_CONFIG_PE, 1);
        assert_eq!(
            build_render_config("abc", true),
            "claude-code-anthropic␟claude-code␟pe1␟tf1␟gabc"
        );
        assert_eq!(
            build_render_config("abc", false),
            "claude-code-anthropic␟claude-code␟pe1␟tf0␟gabc"
        );
    }

    #[test]
    fn surface_metadata_is_fail_closed_and_request_coherent() {
        use thalamus_core::TransformSurfaceState;

        assert_eq!(
            validate_surface_metadata(false, &surface_response(None, None)),
            Ok((TransformSurfaceState::Inactive, None))
        );
        assert!(validate_surface_metadata(true, &surface_response(None, None)).is_err());
        assert_eq!(
            validate_surface_metadata(
                false,
                &surface_response(Some(WireSurfaceState::Inactive), Some(7))
            ),
            Ok((TransformSurfaceState::Inactive, Some(7)))
        );
        assert!(validate_surface_metadata(
            true,
            &surface_response(Some(WireSurfaceState::Inactive), Some(7))
        )
        .is_err());
        for tool_present in [false, true] {
            assert_eq!(
                validate_surface_metadata(
                    tool_present,
                    &surface_response(Some(WireSurfaceState::Transition), Some(8))
                ),
                Ok((TransformSurfaceState::Transition, Some(8)))
            );
        }
        assert_eq!(
            validate_surface_metadata(
                true,
                &surface_response(Some(WireSurfaceState::Active), Some(9))
            ),
            Ok((TransformSurfaceState::Active, Some(9)))
        );
        assert!(validate_surface_metadata(
            false,
            &surface_response(Some(WireSurfaceState::Active), Some(9))
        )
        .is_err());
        assert!(validate_surface_metadata(
            false,
            &surface_response(Some(WireSurfaceState::Inactive), None)
        )
        .is_err());
        assert!(validate_surface_metadata(false, &surface_response(None, Some(1))).is_err());
    }

    #[test]
    fn unknown_surface_state_is_rejected_during_decode() {
        assert!(
            serde_json::from_value::<TransformResponse>(serde_json::json!({
                "status": "ok",
                "surface_state": "future",
                "row_version": 1
            }))
            .is_err()
        );
    }

    #[test]
    fn null_or_duplicate_surface_metadata_cannot_enter_legacy_mode() {
        let nulls: TransformResponse = serde_json::from_value(serde_json::json!({
            "status": "ok",
            "surface_state": null,
            "row_version": null
        }))
        .unwrap();
        assert!(validate_surface_metadata(false, &nulls).is_err());
        assert!(serde_json::from_str::<TransformResponse>(
            r#"{"status":"ok","surface_state":"inactive","surface_state":"active","row_version":1}"#
        )
        .is_err());
    }

    #[test]
    fn full_array_fingerprint_tracks_render_provenance_not_request_annotations() {
        let plain = text(Role::System, "same", false);
        let mut scalar = plain.clone();
        scalar.provider_extras.insert(
            "anthropic".into(),
            std::collections::BTreeMap::from([(
                broca_provider::families::anthropic_decode::CONTENT_FORM_EXTRA.into(),
                serde_json::Value::String(
                    broca_provider::families::anthropic_decode::CONTENT_FORM_SCALAR.into(),
                ),
            )]),
        );
        assert_ne!(
            array_fingerprint(std::slice::from_ref(&plain)),
            array_fingerprint(std::slice::from_ref(&scalar)),
        );

        let mut annotated = plain.clone();
        annotated.origin = Some(broca_ck::MessageOrigin {
            provider: "anthropic".into(),
            model: "different-request-model".into(),
            api: "messages".into(),
        });
        annotated.meta = HarnessMeta {
            synthetic: true,
            ordinal: Some(99),
            ..HarnessMeta::default()
        };
        assert_eq!(array_fingerprint(&[plain]), array_fingerprint(&[annotated]));
    }

    #[test]
    fn server_tool_use_opaque_round_trips_through_submit_serialization() {
        // The decoder maps server-executed tool blocks (server_tool_use /
        // web_search_tool_result) to Opaque CK blocks, whereas ordinary text and
        // client tool_use/tool_result map to typed CK kinds. Before submitting to the
        // compaction service the whole message array is reserialized to JSON, so any
        // Opaque block a request contains must serialize and parse back cleanly. This
        // test pins that round-trip for an Opaque block (it would have failed on an
        // earlier, unserializable form of the Opaque source field).
        let wire = br#"{
            "model": "claude-sonnet-4-5",
            "system": "s",
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": "search please"}]},
                {"role": "assistant", "content": [
                    {"type": "server_tool_use", "id": "srvtu_1",
                     "name": "web_search", "input": {"query": "rust 1.83"}}
                ]}
            ]
        }"#;
        let decoded = anthropic_decode::decode(wire).expect("decode server_tool_use");
        let conversation: Vec<CkMessage> = decoded
            .messages
            .into_iter()
            .skip_while(|m| m.role == Role::System)
            .collect();

        // The server_tool_use block must have decoded to Opaque (not a typed kind).
        let assistant = conversation
            .iter()
            .find(|m| m.role == Role::Assistant)
            .expect("assistant message");
        assert!(
            assistant
                .content
                .iter()
                .any(|b| matches!(b.kind, ContentKind::Opaque(_))),
            "server_tool_use must decode to Opaque"
        );

        // Serialize through the EXACT submit path (WireMessage -> TransformRequest)
        // and parse the Opaque block back — this is the round-trip that would have
        // crashed on the old (unserializable) OpaqueSource newtype.
        let assigned = assign_seq(&conversation);
        let messages: Vec<WireMessage> = conversation
            .iter()
            .zip(&assigned)
            .map(|(ck, a)| WireMessage {
                mid: a.mid.clone(),
                ordinal: a.ordinal,
                ck,
            })
            .collect();
        let request = TransformRequest {
            mid_turn: false,
            channel2_delivered_id: None,
            kind: "transform",
            v: 2,
            serializer_profile: SERIALIZER_PROFILE,
            session_id: "s1",
            render_config: "p\u{241f}claude-code".into(),
            tool_present: false,
            model_key: None,
            prev_response_completed_at_ms: None,
            request_observed_at_ms: None,
            full_array_fingerprint: None,
            messages,
            usage: None,
            geometry: None,
            descent: None,
        };
        let bytes = serde_json::to_vec(&request).expect("submit serialization must not fail");
        let wire: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(wire.get("prev_response_completed_at_ms").is_none());
        assert!(wire.get("request_observed_at_ms").is_none());
        let timed = TransformRequest {
            mid_turn: false,
            channel2_delivered_id: None,
            prev_response_completed_at_ms: Some(99),
            request_observed_at_ms: Some(100),
            ..request.clone()
        };
        let timed_wire = serde_json::to_value(timed).unwrap();
        assert_eq!(timed_wire["prev_response_completed_at_ms"], 99);
        assert_eq!(timed_wire["request_observed_at_ms"], 100);

        // Round-trips back to an equal CK array (Opaque block byte-identical).
        #[derive(serde::Deserialize)]
        struct EchoReq {
            messages: Vec<EchoMsg>,
        }
        #[derive(serde::Deserialize)]
        struct EchoMsg {
            ck: CkMessage,
        }
        let echoed: EchoReq = serde_json::from_slice(&bytes).expect("submit bytes must parse back");
        let echoed_conv: Vec<CkMessage> = echoed.messages.into_iter().map(|m| m.ck).collect();
        assert_eq!(
            echoed_conv, conversation,
            "the Opaque block must survive the submit round-trip byte-identically"
        );
    }

    fn assign_seq(conv: &[CkMessage]) -> Vec<AssignedMid> {
        (0..conv.len() as u64)
            .map(|o| AssignedMid {
                mid: format!("ccm-{o}"),
                ordinal: o,
            })
            .collect()
    }

    /// Feed magic-context's REAL returned TransformResponse bytes through the proxy's
    /// `plan_outcome` pure function for a captured pass and report whether the full-array
    /// renderer accepts the deep-collapse response. Inputs (all files):
    ///   - AIPROXY_REPLAY_DIR/<NNN>-req-body     : the original CC request bytes.
    ///   - AIPROXY_REPLAY_DIR/<NNN>-module-req.json : the {mid,ordinal,ck} array the proxy
    ///     submitted (gives conversation + assigned + fingerprint, exactly as sent).
    ///   - AIPROXY_MC_RESPONSE_FILE              : magic-context's raw response bytes.
    ///
    /// Run:
    ///   AIPROXY_REPLAY_DIR=~/.local/share/cortexkit/thalamus/thalamus-dump \
    ///   AIPROXY_REPLAY_CAP=185 \
    ///   AIPROXY_MC_RESPONSE_FILE=/tmp/mc-replay-out/185-module-req.json.response.json \
    ///   cargo test -p thalamus-module plan_outcome_over_real_mc_response -- --ignored --nocapture
    #[test]
    #[ignore]
    fn plan_outcome_over_real_mc_response() {
        use std::path::PathBuf;
        let dir = PathBuf::from(std::env::var("AIPROXY_REPLAY_DIR").expect("AIPROXY_REPLAY_DIR"));
        let cap = std::env::var("AIPROXY_REPLAY_CAP").expect("AIPROXY_REPLAY_CAP");
        let resp_file = PathBuf::from(
            std::env::var("AIPROXY_MC_RESPONSE_FILE").expect("AIPROXY_MC_RESPONSE_FILE"),
        );

        let body = std::fs::read(dir.join(format!("{cap}-req-body"))).expect("req-body");
        let modreq: serde_json::Value = serde_json::from_slice(
            &std::fs::read(dir.join(format!("{cap}-module-req.json"))).unwrap(),
        )
        .unwrap();
        let resp_bytes = std::fs::read(&resp_file).expect("mc response bytes");

        // Reconstruct conversation + assigned from the submitted module-request (exactly
        // what plan_outcome saw live).
        let msgs = modreq["messages"].as_array().unwrap();
        let mut conversation: Vec<CkMessage> = Vec::with_capacity(msgs.len());
        let mut assigned: Vec<thalamus_core::AssignedMid> = Vec::with_capacity(msgs.len());
        for m in msgs {
            conversation.push(serde_json::from_value(m["ck"].clone()).expect("ck decode"));
            assigned.push(thalamus_core::AssignedMid {
                mid: m["mid"].as_str().unwrap().to_string(),
                ordinal: m["ordinal"].as_u64().unwrap(),
            });
        }
        let fingerprint = modreq["full_array_fingerprint"]
            .as_str()
            .unwrap_or("")
            .to_string();

        let resp: TransformResponse =
            serde_json::from_slice(&resp_bytes).expect("MC response parse");
        println!(
            "MC response: status={} coverage_ordinal={:?} ck_messages_len={:?}",
            resp.status,
            resp.coverage_ordinal,
            resp.ck_messages.as_ref().map(|m| m.len())
        );
        println!(
            "submitted: {} messages, fingerprint={}",
            conversation.len(),
            &fingerprint[..fingerprint.len().min(16)]
        );

        let outcome = plan_outcome(
            &body,
            &conversation,
            &assigned,
            &fingerprint,
            resp,
            true,
            &TtlStats::default(),
        );
        match &outcome {
            TransformOutcome::Rewritten(bytes) => {
                let v: serde_json::Value = serde_json::from_slice(bytes).unwrap();
                let arr = v["messages"].as_array().cloned().unwrap_or_default();
                let n = arr.len();
                let big = arr
                    .iter()
                    .filter(|m| serde_json::to_vec(m).unwrap().len() > 20000)
                    .count();
                println!(
                    "\n==> REWRITTEN: forwarded {} messages, {} KB, {} file-reads(>20KB) surviving",
                    n,
                    bytes.len() / 1024,
                    big
                );
                // Role sequence — the 400 was "messages.1: role system must precede an
                // assistant or end the array", so print each message's role to see the
                // system placement.
                let roles: Vec<String> = arr
                    .iter()
                    .map(|m| m["role"].as_str().unwrap_or("?").to_string())
                    .collect();
                println!("    role sequence: {roles:?}");
                for (i, w) in roles.windows(2).enumerate() {
                    if w[0] == "system" && w[1] != "assistant" {
                        println!(
                            "    !! INVALID: system at messages[{i}] is followed by '{}' (not assistant, not end) -> Anthropic 400",
                            w[1]
                        );
                    }
                }
                if roles.last().map(|r| r == "system").unwrap_or(false) {
                    println!("    (a trailing system is valid: ends the array)");
                }
                let _ = std::fs::write("/tmp/thalamus-u0-rewritten.json", bytes);
                println!("    wrote forwarded body -> /tmp/thalamus-u0-rewritten.json");
            }
            other => {
                println!("\n==> {other:?}");
                println!("    => the full-array renderer fenced the captured response.");
            }
        }
    }

    /// The compaction module's cache lifetime reaches the markers, and a lifetime this
    /// request cannot carry changes nothing.
    ///
    /// Asserted on the FORWARDED BYTES rather than on the decision, because the whole
    /// failure this defends against is a policy that is resolved correctly and never
    /// applied. The rejection case is the same assertion from the other side: an hour-long
    /// marker on a request whose harness did not offer the extended-ttl beta is a body the
    /// provider refuses, and a refused rewrite costs the turn.
    #[test]
    fn the_modules_cache_lifetime_reaches_the_markers_or_is_refused() {
        // The harness authors a 30-minute marker in this fixture, and that is what makes
        // the table discriminating. With no authored policy, "the module has no opinion"
        // and "the module wants the provider default" both produce a marker with no ttl --
        // so a fixture without one cannot distinguish the two states the wire encoding
        // exists to keep apart, and every mutation collapsing them passes.
        let authored = br#"{"model":"claude-sonnet-5","messages":[{"role":"user","content":[{"type":"text","text":"m0","cache_control":{"type":"ephemeral","ttl":"30m"}}]}],"system":"s"}"#;
        for (label, requested, extended_offered, expect_ttl, expect_rejected) in [
            ("authored 1h", Some("1h"), true, Some("\"ttl\":\"1h\""), 0),
            ("authored 5m", Some("5m"), true, Some("\"ttl\":\"5m\""), 0),
            // Explicitly the provider default: the harness's 30m must be DROPPED.
            ("provider default", Some(""), true, None, 0),
            // No opinion: the harness's own 30m must SURVIVE untouched.
            ("no opinion", None, true, Some("\"ttl\":\"30m\""), 0),
            // Refused values leave the leg exactly as it was, which is the harness's 30m.
            (
                "1h without the beta",
                Some("1h"),
                false,
                Some("\"ttl\":\"30m\""),
                1,
            ),
            (
                "unrenderable",
                Some("300m"),
                true,
                Some("\"ttl\":\"30m\""),
                1,
            ),
        ] {
            let conversation = vec![text(Role::User, "raw", false)];
            let response = TransformResponse {
                d5_carry: None,
                channel2_directive: None,
                status: "ok".to_string(),
                full_array_fingerprint: Some("fp".to_string()),
                coverage_ordinal: None,
                boundary_id: Some(String::new()),
                ck_messages: Some(vec![text(Role::User, "MC OUTPUT", false)]),
                surface_state: FieldPresence::Missing,
                row_version: FieldPresence::Missing,
                lineage_switch_consumed_id: None,
                lineage_descent_disposition: None,
                ordinal_continuation_base: None,
                cache_ttl: requested.map(str::to_string),
            };
            let stats = TtlStats::default();
            let outcome = plan_outcome(
                authored,
                &conversation,
                &assigned(&[0]),
                "fp",
                response,
                extended_offered,
                &stats,
            );
            let TransformOutcome::Rewritten(bytes) = outcome else {
                panic!("{label}: a healthy response must rewrite: {outcome:?}");
            };
            let wire = String::from_utf8(bytes).unwrap();
            match expect_ttl {
                Some(fragment) => assert!(
                    wire.contains(fragment),
                    "{label}: the forwarded markers do not carry {fragment}"
                ),
                None => assert!(
                    !wire.contains("\"ttl\""),
                    "{label}: the forwarded markers carry a ttl they should not"
                ),
            }
            assert_eq!(
                stats.rejected.load(Ordering::Relaxed),
                expect_rejected,
                "{label}: the disagreement was not counted"
            );
            // The status surface must name the lifetime, not just count that one was
            // placed: a five-minute marker and an hour-long one are the same row
            // otherwise, and that is how a twelvefold shortening reached production
            // looking healthy.
            if let Some(fragment) = expect_ttl {
                if fragment.contains("30m") {
                    assert_eq!(
                        stats.last_authored(),
                        None,
                        "{label}: a kept harness policy was reported as one we placed"
                    );
                } else {
                    let placed = stats.last_authored().expect("nothing recorded as placed");
                    assert!(
                        fragment.contains(&placed),
                        "{label}: status says {placed} but the bytes carry {fragment}"
                    );
                }
            }
        }
    }

    #[test]
    fn healthy_no_coverage_response_applies_full_array() {
        let conversation = vec![text(Role::User, "raw", false)];
        let response = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".to_string(),
            full_array_fingerprint: Some("fp".to_string()),
            coverage_ordinal: None,
            boundary_id: Some(String::new()),
            ck_messages: Some(vec![text(Role::User, "MC OUTPUT", false)]),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        let outcome = plan_outcome(
            &body_with(1),
            &conversation,
            &assigned(&[0]),
            "fp",
            response,
            true,
            &TtlStats::default(),
        );
        let TransformOutcome::Rewritten(bytes) = outcome else {
            panic!("healthy no-coverage response must apply ck_messages: {outcome:?}");
        };
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["messages"][0]["content"][0]["text"], "MC OUTPUT");
    }

    #[test]
    fn healthy_response_missing_fingerprint_echo_is_raw_only_fence() {
        let conversation = vec![text(Role::User, "a", false)];
        let response = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".to_string(),
            full_array_fingerprint: None,
            coverage_ordinal: Some(0),
            boundary_id: Some("ccm-0#0".into()),
            ck_messages: Some(vec![text(Role::User, "summary", true)]),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        let outcome = plan_outcome(
            &body_with(1),
            &conversation,
            &assigned(&[0]),
            "fp",
            response,
            true,
            &TtlStats::default(),
        );
        assert!(matches!(
            outcome,
            TransformOutcome::RawOnlyFence(reason)
                if reason.contains("missing full_array_fingerprint")
        ));
    }

    #[test]
    fn healthy_response_must_echo_fingerprint_even_without_coverage() {
        let conversation = vec![text(Role::User, "a", false)];
        let response = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".to_string(),
            full_array_fingerprint: None,
            coverage_ordinal: None,
            boundary_id: None,
            ck_messages: Some(conversation.clone()),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        assert!(matches!(
            plan_outcome(
                &body_with(1),
                &conversation,
                &assigned(&[0]),
                "fp",
                response,
                true,
                &TtlStats::default(),
            ),
            TransformOutcome::RawOnlyFence(reason)
                if reason.contains("missing full_array_fingerprint")
        ));
    }

    #[test]
    fn need_full_sync_is_response_integrity_fence() {
        let conversation = vec![text(Role::User, "a", false)];
        let response = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "need_full_sync".into(),
            full_array_fingerprint: None,
            coverage_ordinal: None,
            boundary_id: Some(String::new()),
            ck_messages: None,
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        assert!(matches!(
            plan_outcome(
                &body_with(1),
                &conversation,
                &assigned(&[0]),
                "fp",
                response,
                true,
                &TtlStats::default(),
            ),
            TransformOutcome::RawOnlyFence(_)
        ));
    }

    #[tokio::test]
    async fn outer_deadline_trips_counter_and_returns_unavailable() {
        let stats = DeadlineStats::default();
        let outcome = call_with_budget(
            async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                Ok::<Vec<u8>, CallError>(b"late".to_vec())
            },
            Duration::from_millis(5),
            false,
            &stats,
        )
        .await
        .expect_err("over-budget call must fail open");
        assert!(matches!(
            outcome,
            TransformOutcome::Unavailable(reason) if reason.contains("deadline exceeded")
        ));
        let (nonemergency, emergency) = stats.snapshot();
        assert_eq!(nonemergency, 1);
        assert_eq!(emergency, 0);
    }

    async fn module_error_outcome(code: &str, message: &str) -> TransformOutcome {
        let stats = DeadlineStats::default();
        let code = code.to_string();
        let message = message.to_string();
        call_with_budget(
            async move {
                Err::<Vec<u8>, CallError>(CallError::Module(subc_protocol::ErrorBody {
                    code,
                    message,
                }))
            },
            Duration::from_secs(1),
            false,
            &stats,
        )
        .await
        .expect_err("module Error frame must fail open")
    }

    #[tokio::test]
    async fn module_error_rejections_are_raw_only_fences() {
        let outcome =
            module_error_outcome("transform_failed", "CK message block identity drift").await;

        match outcome {
            TransformOutcome::RawOnlyFence(reason) => {
                assert!(
                    reason.contains("transform_failed"),
                    "preserves code: {reason}"
                );
                assert!(
                    reason.contains("CK message block identity drift"),
                    "preserves message: {reason}"
                );
            }
            other => panic!("expected RawOnlyFence, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn store_unavailable_module_error_is_raw_fail_open_unavailable() {
        let outcome = module_error_outcome("store_unavailable", "store handle absent").await;

        match outcome {
            TransformOutcome::Unavailable(reason) => {
                assert!(
                    reason.contains("store_unavailable"),
                    "preserves code: {reason}"
                );
                assert!(
                    reason.contains("store handle absent"),
                    "preserves message: {reason}"
                );
            }
            other => panic!("expected Unavailable, got {other:?}"),
        }
    }

    /// The storage family classifies as an outage, not as a payload fence.
    ///
    /// Both outcomes refuse the turn, so this decides which counter moves rather than
    /// what the caller is served. `raw_only_fence` is read as "the response was wrong";
    /// a peer restarting its store is not that, and filing it there leaves the counter
    /// unable to separate a corrupt payload from an ordinary bounce.
    #[tokio::test]
    async fn storage_codes_classify_as_outage_not_payload_fence() {
        for code in [
            "store_unavailable",
            "store_opening",
            "store_lease_wait",
            "store_open_failed",
        ] {
            match module_error_outcome(code, "store is not ready").await {
                TransformOutcome::Unavailable(reason) => {
                    assert!(reason.contains(code), "preserves code: {reason}");
                }
                other => panic!("{code} must be an outage, got {other:?}"),
            }
        }

        // An unrecognised code keeps the payload-fence side: this build cannot tell
        // whether it describes a bad response, and that is the side where being wrong
        // is safe. A prefix match over `store_` would have swallowed this one.
        match module_error_outcome("store_future_code_nobody_has_classified", "unknown").await {
            TransformOutcome::RawOnlyFence(_) => {}
            other => panic!("an unknown code must not be classified by shape, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn unknown_module_error_code_is_raw_only_fence() {
        let outcome = module_error_outcome("some_new_code", "new rejection class").await;

        match outcome {
            TransformOutcome::RawOnlyFence(reason) => {
                assert!(reason.contains("some_new_code"), "preserves code: {reason}");
                assert!(
                    reason.contains("new rejection class"),
                    "preserves message: {reason}"
                );
            }
            other => panic!("expected RawOnlyFence, got {other:?}"),
        }
    }

    #[test]
    fn actual_mc_emergency_transform_budget_remains_1500_seconds() {
        assert_eq!(
            request_budget(Some(TransformUsage {
                current_total_input_tokens: 190000,
                context_limit_tokens: 200000
            })),
            (Duration::from_secs(1500), true)
        );
        assert_eq!(
            request_budget(Some(TransformUsage {
                current_total_input_tokens: 189999,
                context_limit_tokens: 200000
            })),
            (Duration::from_secs(120), false)
        );
        assert_eq!(request_budget(None), (Duration::from_secs(120), false));
    }

    #[test]
    fn request_budget_tiers_on_emergency_fill() {
        let usage = |cur: u64, lim: u64| {
            Some(TransformUsage {
                current_total_input_tokens: cur,
                context_limit_tokens: lim,
            })
        };
        // Below emergency (94%) → non-emergency budget.
        let (b, emerg) = request_budget(usage(94_000, 100_000));
        assert_eq!(b, MAX_NONEMERGENCY_REQUEST_BUDGET);
        assert!(!emerg);
        // Exactly at EMERGENCY_PERCENTAGE (95%) → emergency budget.
        let (b, emerg) = request_budget(usage(95_000, 100_000));
        assert_eq!(b, MAX_EMERGENCY_REQUEST_BUDGET);
        assert!(emerg);
        // Above → emergency.
        let (b, emerg) = request_budget(usage(99_000, 100_000));
        assert_eq!(b, MAX_EMERGENCY_REQUEST_BUDGET);
        assert!(emerg);
        // Unknown fill (no usage) → non-emergency (the wedge-kill floor).
        let (b, emerg) = request_budget(None);
        assert_eq!(b, MAX_NONEMERGENCY_REQUEST_BUDGET);
        assert!(!emerg);
        // Zero context limit (malformed) → treated as unknown → non-emergency, no
        // divide-by-zero.
        let (b, emerg) = request_budget(usage(50_000, 0));
        assert_eq!(b, MAX_NONEMERGENCY_REQUEST_BUDGET);
        assert!(!emerg);
    }

    #[test]
    fn block_identity_is_independent_of_request_model() {
        // Pinned decoder obligation (MC source-verified): magic-context's per-mid
        // drift guard fingerprints BLOCK-level bytes, so block-level identity must be
        // a pure function of the source block — never carry a request-varying stamp.
        // The decoder derives origin.model from the request model, but origin is
        // MESSAGE-level; a /model switch mid-session must NOT change any block's
        // fingerprint, or the same mid would look like changed bytes and MC would
        // reject the fold permanently for that session. Decode the same conversation
        // under two request models and assert identical per-message content
        // fingerprints (the exact inputs to the mid identity).
        let body_for = |model: &str| {
            format!(
                r#"{{"model":"{model}","messages":[
                    {{"role":"user","content":[{{"type":"text","text":"hello"}}]}},
                    {{"role":"assistant","content":[{{"type":"text","text":"hi there"}}]}}
                ]}}"#
            )
            .into_bytes()
        };
        let decode_conv = |model: &str| -> Vec<CkMessage> {
            anthropic_decode::decode(&body_for(model))
                .unwrap()
                .messages
                .into_iter()
                .skip_while(|m| m.role == Role::System)
                .collect()
        };
        let haiku = decode_conv("claude-haiku-4-5");
        let opus = decode_conv("claude-opus-4-8");
        assert_eq!(haiku.len(), opus.len());
        for (h, o) in haiku.iter().zip(&opus) {
            assert_eq!(
                content_fingerprint_ck(h),
                content_fingerprint_ck(o),
                "block identity must not depend on the request model"
            );
        }
        // Sanity: the assistant message DID get a model-dependent origin (so the test
        // is non-vacuous — it proves origin is excluded, not that origin is absent).
        let assistant = haiku.iter().find(|m| m.role == Role::Assistant).unwrap();
        assert!(
            assistant.origin.is_some(),
            "assistant origin is populated (and must stay out of the fingerprint)"
        );
    }

    #[test]
    fn ownership_transfer_preserves_multi_message_output_bytes() {
        let body = br#"{"model":"claude","messages":[{"role":"user","content":"old0"},{"role":"assistant","content":"old1"}],"system":"s","metadata":{"keep":true}}"#;
        let conversation = vec![
            text(Role::User, "old0", false),
            text(Role::Assistant, "old1", false),
        ];
        let response = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".to_string(),
            full_array_fingerprint: Some("fp".to_string()),
            coverage_ordinal: None,
            boundary_id: None,
            ck_messages: Some(vec![
                text(Role::User, "SUMMARY", true),
                text(Role::Assistant, "answer", false),
                text(Role::User, "tail", false),
            ]),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };

        let outcome = plan_outcome(
            body,
            &conversation,
            &assigned(&[0, 1]),
            "fp",
            response,
            true,
            &TtlStats::default(),
        );
        let TransformOutcome::Rewritten(bytes) = outcome else {
            panic!("representative full-array response must rewrite: {outcome:?}");
        };
        let expected = br#"{"model":"claude","messages":[{"role":"user","content":[{"type":"text","text":"SUMMARY","cache_control":{"type":"ephemeral"}}]},{"role":"assistant","content":[{"type":"text","text":"answer"}]},{"role":"user","content":[{"type":"text","text":"tail","cache_control":{"type":"ephemeral"}}]}],"system":"s","metadata":{"keep":true}}"#;
        assert_eq!(bytes, expected);
    }

    #[test]
    fn folded_response_replaces_the_complete_messages_array() {
        let conversation = vec![
            text(Role::User, "m0", false),
            text(Role::User, "m1", false),
            text(Role::User, "m2", false),
        ];
        let response = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".to_string(),
            full_array_fingerprint: Some("fp".to_string()),
            coverage_ordinal: Some(1),
            boundary_id: Some("ccm-1#0".into()),
            ck_messages: Some(vec![
                text(Role::User, "SUMMARY", true),
                text(Role::User, "m2", false),
            ]),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        let outcome = plan_outcome(
            &body_with(3),
            &conversation,
            &assigned(&[0, 1, 2]),
            "fp",
            response,
            true,
            &TtlStats::default(),
        );
        let TransformOutcome::Rewritten(bytes) = outcome else {
            panic!("expected complete rewrite, got {outcome:?}");
        };
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let messages = value["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0]["content"][0]["text"], "SUMMARY");
        assert_eq!(messages[1]["content"][0]["text"], "m2");
        assert_eq!(value["system"], "s", "non-message field preserved");
    }

    #[test]
    fn coverage_ordinal_inside_assigned_gap_is_raw_only_fence() {
        // Ordinals can have gaps after a revert/truncate. A stale watermark inside a
        // gap (3 between assigned ordinals 1 and 4) would otherwise count the first two
        // messages as covered under a boundary that Magic Context did not anchor.
        let conv = vec![
            text(Role::User, "m0", false),
            text(Role::User, "m1", false),
            text(Role::User, "m4", false),
        ];
        let ck_messages = vec![
            text(Role::User, "SUMMARY", true),
            text(Role::User, "m4", false),
        ];
        let resp = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(3),
            boundary_id: Some("ccm-3#0".into()),
            ck_messages: Some(ck_messages),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };

        let out = plan_outcome(
            &body_with(3),
            &conv,
            &assigned(&[0, 1, 4]),
            "fp",
            resp,
            true,
            &TtlStats::default(),
        );
        assert!(
            matches!(&out, TransformOutcome::RawOnlyFence(r) if r.contains("coverage ordinal 3")),
            "a gap watermark must fence to raw, got {out:?}"
        );
    }

    /// A response counting in a different space is refused, and says so.
    ///
    /// Both sides can be individually correct and still disagree about what their
    /// numbers mean, which is what happens when one continues a replaced conversation's
    /// numbering and the other restarts. Without this the mismatch surfaces as a
    /// coverage lookup that finds nothing, reporting a missing message rather than the
    /// disagreement that caused it.
    #[test]
    fn a_response_counting_from_a_different_place_is_refused_by_name() {
        let conv = vec![text(Role::User, "m0", false), text(Role::User, "m1", false)];
        let resp = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(55),
            boundary_id: Some("ccm-55#0".into()),
            ck_messages: Some(vec![text(Role::User, "SUMMARY", true)]),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            // The far side continues from 54, so its first message is 55. This
            // conversation was numbered from zero, so the two cannot be compared.
            ordinal_continuation_base: Some(54),
            cache_ttl: None,
        };

        let out = plan_outcome(
            &body_with(2),
            &conv,
            &assigned(&[0, 1]),
            "fp",
            resp,
            true,
            &TtlStats::default(),
        );
        match out {
            TransformOutcome::RawOnlyFence(reason) => {
                assert!(
                    reason.contains("different spaces"),
                    "the refusal must name the disagreement rather than a missing \
                     message, or the next reader hunts the wrong defect: {reason}"
                );
            }
            other => panic!("a divergent numbering must not be applied: {other:?}"),
        }
    }

    /// A response that states a numbering this conversation agrees with is applied.
    ///
    /// The companion to the refusal above, and the reason both are needed: a check that
    /// only ever refuses could be satisfied by a far side that stopped stating its
    /// numbering at all. Stating it and agreeing must pass, or the safest thing for a
    /// peer to do would be to say nothing.
    #[test]
    fn a_response_counting_from_the_same_place_is_accepted() {
        let conv = vec![
            text(Role::User, "m55", false),
            text(Role::User, "m56", false),
        ];
        let resp = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(55),
            boundary_id: Some("ccm-55#0".into()),
            ck_messages: Some(vec![
                text(Role::User, "SUMMARY", true),
                text(Role::User, "m56", false),
            ]),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: Some(54),
            cache_ttl: None,
        };

        let out = plan_outcome(
            &body_with(2),
            &conv,
            &assigned(&[55, 56]),
            "fp",
            resp,
            true,
            &TtlStats::default(),
        );
        assert!(
            matches!(out, TransformOutcome::Rewritten(_)),
            "a conversation continuing from where the response says it continues must fold"
        );
    }

    #[test]
    fn coverage_ordinal_on_assigned_anchor_still_rewrites() {
        // The ordinal-gap fence must not reject a watermark that lands exactly on an
        // assigned ordinal. Here 1 is a real assigned ordinal even though the next
        // message's ordinal jumps to 4.
        let conv = vec![
            text(Role::User, "m0", false),
            text(Role::User, "m1", false),
            text(Role::User, "m4", false),
        ];
        let ck_messages = vec![
            text(Role::User, "SUMMARY", true),
            text(Role::User, "m4", false),
        ];
        let resp = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(1),
            boundary_id: Some("ccm-1#0".into()),
            ck_messages: Some(ck_messages),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };

        let out = plan_outcome(
            &body_with(3),
            &conv,
            &assigned(&[0, 1, 4]),
            "fp",
            resp,
            true,
            &TtlStats::default(),
        );
        assert!(
            matches!(out, TransformOutcome::Rewritten(_)),
            "an exact assigned-ordinal watermark must still fold"
        );
    }

    #[test]
    fn boundary_id_cross_check_matches_last_covered_block() {
        let mut conv = vec![
            text(Role::User, "m0", false),
            text(Role::User, "m1", false),
            text(Role::User, "m2", false),
        ];
        let second_anchor_block = conv[1].content[0].clone();
        conv[1].content.push(second_anchor_block);
        let ck_messages = vec![
            text(Role::User, "SUMMARY", true),
            text(Role::User, "m2", false),
        ];
        let matching = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(1),
            boundary_id: Some("ccm-1#1".into()),
            ck_messages: Some(ck_messages.clone()),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        let mismatched = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            boundary_id: Some("ccm-1#0".into()),
            ..matching.clone()
        };
        assert!(
            matches!(
                plan_outcome(
                    &body_with(3),
                    &conv,
                    &assigned(&[0, 1, 2]),
                    "fp",
                    matching,
                    true,
                    &TtlStats::default()
                ),
                TransformOutcome::Rewritten(_)
            ),
            "the exact final content position must validate"
        );

        let out = plan_outcome(
            &body_with(3),
            &conv,
            &assigned(&[0, 1, 2]),
            "fp",
            mismatched,
            true,
            &TtlStats::default(),
        );
        assert!(
            matches!(&out, TransformOutcome::RawOnlyFence(r) if r.contains("boundary_id mismatch")),
            "a valid index on the right mid must still fence when it is not the exact anchor block, got {out:?}"
        );
    }

    #[test]
    fn boundary_id_without_coverage_ordinal_is_raw_only_fence() {
        let conversation = vec![text(Role::User, "m0", false)];
        let response = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: None,
            boundary_id: Some("ccm-0#0".into()),
            ck_messages: Some(conversation.clone()),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };

        let outcome = plan_outcome(
            &body_with(1),
            &conversation,
            &assigned(&[0]),
            "fp",
            response,
            true,
            &TtlStats::default(),
        );
        assert!(
            matches!(&outcome, TransformOutcome::RawOnlyFence(reason) if reason.contains("without coverage_ordinal")),
            "an unanchored boundary must fence, got {outcome:?}"
        );
    }

    #[tokio::test]
    async fn wire_leading_system_fences_instead_of_being_deleted() {
        let (transform, _, _) = transform_for_apply_test(
            "wire-leading-system",
            MockTransformMode::Healthy { row_version: 1 },
            RowVersionTracker::default(),
            None,
        );
        let input = TransformInput {
            d5_runtime: None,
            mid_turn: false,
            body: br#"{
        "model": "claude-sonnet-4-5",
        "system": "- Primary working directory: /tmp/project",
        "messages": [
            {"role": "system", "content": "must survive"},
            {"role": "user", "content": "hello"}
        ]
                }"#
            .to_vec(),
            wire_message_count: 2,
            session_id: "session-wire-leading-system".into(),
            agent_id: None,
            project_root: Some("/tmp/project".into()),
            guidance_hash16: "0".into(),
            tool_present: false,
            extended_cache_ttl_offered: true,
            request_stamp: None,
            instance_token: None,
            instance_map: None,
            channel2_ledger: None,
            geometry: thalamus_core::proxy::geometry_for_request(
                thalamus_core::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS,
                &[],
            ),
        };

        let result = transform.apply(&input).await;
        assert!(matches!(
            result.outcome,
            TransformOutcome::RawOnlyFence(ref reason)
                if reason.contains("wire messages lead with a system message")
        ));
    }

    #[test]
    fn non_system_projection_prefix_fails_closed_on_decoder_cardinality_drift() {
        let simulated_split = vec![
            text(Role::User, "unexpected split head", false),
            text(Role::User, "wire", false),
        ];

        let error = take_wire_conversation(1, simulated_split).unwrap_err();
        assert!(error.contains("projection prefix contains a non-system message"));
    }

    #[test]
    fn threaded_count_preserves_normal_conversation_and_fails_closed_on_drift() {
        let wire = br#"{
            "model": "claude-sonnet-4-5",
            "system": [
                {"type": "text", "text": "base system prompt"},
                {"type": "text", "text": "- Primary working directory: /tmp/project"}
            ],
            "messages": [
                {"role": "user", "content": "hello"},
                {"role": "system", "content": "system-reminder text"},
                {"role": "assistant", "content": "hi"}
            ]
        }"#;
        let decoded = anthropic_decode::decode(wire).expect("normal wire shape must decode");
        let legacy_conversation: Vec<CkMessage> = decoded
            .messages
            .clone()
            .into_iter()
            .skip_while(|message| message.role == Role::System)
            .collect();
        let too_small = take_wire_conversation(2, decoded.messages.clone()).unwrap_err();
        assert!(too_small.contains("projection prefix contains a non-system message"));
        let too_large =
            take_wire_conversation(decoded.messages.len() + 1, decoded.messages.clone())
                .unwrap_err();
        assert!(too_large.contains("is smaller than wire message count"));

        let exact_conversation = take_wire_conversation(3, decoded.messages)
            .expect("threaded count must separate the wire array");
        assert_eq!(exact_conversation, legacy_conversation);

        let fingerprints = |messages: &[CkMessage]| {
            messages
                .iter()
                .map(|message| thalamus_core::MessageFps {
                    content_fp: content_fingerprint_ck(message),
                    identity_fp: Some(identity_fingerprint_ck(message)),
                })
                .collect::<Vec<_>>()
        };
        let legacy_fingerprints = fingerprints(&legacy_conversation);
        let exact_fingerprints = fingerprints(&exact_conversation);
        assert_eq!(exact_fingerprints, legacy_fingerprints);

        let legacy_assignment =
            thalamus_core::assign_mids(&[], &[], &legacy_fingerprints, 0).unwrap();
        let exact_assignment =
            thalamus_core::assign_mids(&[], &[], &exact_fingerprints, 0).unwrap();
        assert_eq!(exact_assignment.assigned, legacy_assignment.assigned);

        let legacy_submitted = legacy_conversation
            .iter()
            .zip(&legacy_assignment.assigned)
            .map(|(ck, assigned)| WireMessage {
                mid: assigned.mid.clone(),
                ordinal: assigned.ordinal,
                ck,
            })
            .collect::<Vec<_>>();
        let exact_submitted = exact_conversation
            .iter()
            .zip(&exact_assignment.assigned)
            .map(|(ck, assigned)| WireMessage {
                mid: assigned.mid.clone(),
                ordinal: assigned.ordinal,
                ck,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            serde_json::to_value(exact_submitted).unwrap(),
            serde_json::to_value(legacy_submitted).unwrap()
        );
    }

    #[test]
    fn decoder_types_mid_array_system_as_system_role() {
        // Real Claude Code traffic carries a role="system" message INSIDE the messages
        // array (a <system-reminder> at wire index 1). The decoder must type it as
        // Role::System at that position, and the leading-system strip (which removes only
        // the run of system messages the decoder prepends from the top-level `system`
        // field) must leave it in place — index 0 here is a user, so the strip is a no-op
        // and the submitted array stays 1:1 with the wire messages. A decoder that
        // rejected the in-array system would make every real turn fail to decode.
        let wire = br#"{
            "model": "claude-sonnet-4-5",
            "system": "base system prompt",
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": "hello"}]},
                {"role": "system", "content": "system-reminder text"},
                {"role": "assistant", "content": [{"type": "text", "text": "hi"}]}
            ]
        }"#;
        let decoded = anthropic_decode::decode(wire).expect("mid-array system must decode");
        // Strip the LEADING system run exactly as apply() does (the top-level `system`
        // field is prepended as a leading Role::System; the in-array one is not leading).
        let conversation: Vec<CkMessage> = decoded
            .messages
            .into_iter()
            .skip_while(|m| m.role == Role::System)
            .collect();
        // 1:1 with the wire messages array: [User, System, Assistant].
        assert_eq!(
            conversation.iter().map(|m| m.role).collect::<Vec<_>>(),
            vec![Role::User, Role::System, Role::Assistant],
            "the mid-array system must survive as Role::System at wire index 1"
        );
    }

    // The body shape real Claude Code sends: user at index 0, a role=system
    // <system-reminder> at index 1, user at index 2. `content` on the system is a
    // scalar string (the real wire form). locate_messages sees 3 elements.
    const SYSTEM_AT_1_BODY: &[u8] = br#"{"messages":[{"role":"user","content":"u0"},{"role":"system","content":"sysreminder"},{"role":"user","content":"u1"}],"system":"s"}"#;

    #[test]
    fn transition_pass_absorbs_covered_system_into_m0() {
        // The one transition-window shape (MC's pinned edge): a CC session whose PRIOR
        // wire array carried a role=system <system-reminder> at index 1 takes its first
        // pass under the absorb-enabled mc-module. That pass is a HARD whose m0 carries the
        // covered system as text — so the returned ck_messages have NO system-role message
        // (the covered system disappears from the array and reappears inside m0's text),
        // just [m0(user), m1(user), verbatim tail]. plan_outcome must produce a clean
        // Rewritten [m0, m1, tail] with no system-role message anywhere and a byte-verbatim
        // tail. The wire body still has the system at index 1 (this turn's live array), but
        // the fold covers [u0, system] (coverage_ordinal=1 → wire_boundary=2), so both are
        // compacted into the summary and only u1 survives as the tail.
        let conv = vec![
            text(Role::User, "u0", false),
            text(Role::System, "sysreminder", false),
            text(Role::User, "u1", false),
        ];
        let ck_messages = vec![
            text(Role::User, "SUMMARY0", true), // m0 (carries the covered system as text, MC-side)
            text(Role::User, "SUMMARY1", true), // m1 (volatile delta)
            text(Role::User, "u1", false),      // verbatim tail
        ];
        let resp = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(1),
            boundary_id: Some("ccm-1#0".into()),
            ck_messages: Some(ck_messages),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        let out = plan_outcome(
            SYSTEM_AT_1_BODY,
            &conv,
            &assigned(&[0, 1, 2]),
            "fp",
            resp,
            true,
            &TtlStats::default(),
        );
        match out {
            TransformOutcome::Rewritten(bytes) => {
                let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                let msgs = v["messages"].as_array().unwrap();
                assert_eq!(msgs.len(), 3, "[m0, m1, tail]");
                assert_eq!(msgs[0]["content"][0]["text"], "SUMMARY0");
                assert_eq!(msgs[1]["content"][0]["text"], "SUMMARY1");
                assert_eq!(msgs[2]["content"][0]["text"], "u1");
                // No system-role message anywhere in the rewritten array.
                assert!(
                    msgs.iter().all(|m| m["role"] != "system"),
                    "post-absorb output must contain no system-role message"
                );
                assert_eq!(v["system"], "s", "top-level preserved");
            }
            other => panic!("expected Rewritten, got {other:?}"),
        }
    }

    #[test]
    fn provider_invalid_system_placement_fences_after_full_array_encode() {
        let conversation = vec![
            text(Role::User, "u0", false),
            text(Role::System, "sysreminder", false),
            text(Role::User, "u1", false),
        ];
        let response = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".to_string(),
            full_array_fingerprint: Some("fp".to_string()),
            coverage_ordinal: Some(1),
            boundary_id: Some("ccm-1#0".into()),
            ck_messages: Some(vec![
                text(Role::User, "SUMMARY", true),
                text(Role::System, "leaked", true),
                text(Role::User, "u1", false),
            ]),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        let outcome = plan_outcome(
            SYSTEM_AT_1_BODY,
            &conversation,
            &assigned(&[0, 1, 2]),
            "fp",
            response,
            true,
            &TtlStats::default(),
        );
        assert!(matches!(
            outcome,
            TransformOutcome::RawOnlyFence(reason)
                if reason.contains("system is followed by 'user'")
        ));
    }

    #[test]
    fn coverage_does_not_require_a_synthetic_prefix_under_full_array_apply() {
        let body = br#"{"messages":[{"role":"user","content":"u0"},{"role":"user","content":"u1"}],"system":"s"}"#;
        let conversation = vec![text(Role::User, "u0", false), text(Role::User, "u1", false)];
        let response = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".to_string(),
            full_array_fingerprint: Some("fp".to_string()),
            coverage_ordinal: Some(0),
            boundary_id: Some("ccm-0#0".into()),
            ck_messages: Some(vec![text(Role::User, "u1", false)]),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        let outcome = plan_outcome(
            body,
            &conversation,
            &assigned(&[0, 1]),
            "fp",
            response,
            true,
            &TtlStats::default(),
        );
        let TransformOutcome::Rewritten(bytes) = outcome else {
            panic!("MC's non-empty full output is authoritative: {outcome:?}");
        };
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["messages"].as_array().unwrap().len(), 1);
        assert_eq!(value["messages"][0]["content"][0]["text"], "u1");
    }

    #[test]
    fn whole_array_replacement_does_not_depend_on_input_index_alignment() {
        let body = br#"{"messages":[{"role":"system","content":"wire-lead"},{"role":"user","content":"u0"},{"role":"user","content":"u1"}],"system":"s"}"#;
        let conversation = vec![text(Role::User, "u0", false), text(Role::User, "u1", false)];
        let response = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".to_string(),
            full_array_fingerprint: Some("fp".to_string()),
            coverage_ordinal: Some(0),
            boundary_id: Some("ccm-0#0".into()),
            ck_messages: Some(vec![
                text(Role::User, "SUMMARY", true),
                text(Role::User, "u1", false),
            ]),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        let outcome = plan_outcome(
            body,
            &conversation,
            &assigned(&[0, 1]),
            "fp",
            response,
            true,
            &TtlStats::default(),
        );
        let TransformOutcome::Rewritten(bytes) = outcome else {
            panic!("whole-array apply must not index-copy the raw input: {outcome:?}");
        };
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["messages"].as_array().unwrap().len(), 2);
        assert_eq!(value["messages"][0]["content"][0]["text"], "SUMMARY");
    }

    fn tool_call(role: Role, id: &str, request: bool) -> CkMessage {
        let kind = if request {
            ContentKind::ToolCall {
                id: id.into(),
                name: "read".into(),
                input: serde_json::json!({}),
                provider_executed: false,
                thought_signature: None,
            }
        } else {
            ContentKind::ToolResult {
                id: id.into(),
                tool_name: "read".into(),
                output: broca_ck::ToolResultOutput::bare(broca_ck::ToolResultOutputKind::Text {
                    text: "ok".into(),
                }),
                provider_executed: false,
            }
        };
        CkMessage {
            role,
            content: vec![ContentBlock::bare(kind)],
            origin: None,
            provider_extras: Default::default(),
            meta: HarnessMeta::default(),
        }
    }

    /// A returned array is applied without re-litigating the transform's own boundary
    /// choices, but not when the result is a request the provider refuses.
    ///
    /// Complete-array apply deliberately retired this crate's local rules about where an
    /// arc may be cut: the transform owns the array, and a gateway second-guessing its
    /// summarisation would defeat the point. Provider validity is a different question. An
    /// array whose invocation was summarised while its result survived is refused by name
    /// on arrival, and the recovery — resending the original — is what the transform
    /// existed to avoid on a conversation near the context limit.
    ///
    /// So the outcome here is a fence rather than a rewrite: the same bytes are forwarded
    /// either way, one round trip earlier and counted rather than silent.
    #[test]
    fn a_summarised_invocation_that_strands_its_result_is_fenced() {
        let conversation = vec![
            tool_call(Role::Assistant, "tc-1", true),
            tool_call(Role::Tool, "tc-1", false),
            text(Role::User, "m2", false),
        ];
        let response = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".to_string(),
            full_array_fingerprint: Some("fp".to_string()),
            coverage_ordinal: Some(0),
            boundary_id: Some("ccm-0#0".into()),
            ck_messages: Some(vec![
                text(Role::Assistant, "SUMMARY", true),
                tool_call(Role::Tool, "tc-1", false),
                text(Role::User, "m2", false),
            ]),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        let outcome = plan_outcome(
            &body_with(3),
            &conversation,
            &assigned(&[0, 1, 2]),
            "fp",
            response,
            true,
            &TtlStats::default(),
        );
        match outcome {
            TransformOutcome::RawOnlyFence(reason) => assert!(
                reason.contains("no tool_use in this request invokes"),
                "fenced for the wrong reason: {reason}"
            ),
            other => panic!("expected a fence, got {other:?}"),
        }
    }

    /// The same fold with the arc kept whole still applies, so the rule above is about the
    /// stranded result rather than about summarising an invocation at all.
    #[test]
    fn a_fold_that_keeps_an_arc_whole_still_applies() {
        let conversation = vec![
            tool_call(Role::Assistant, "tc-1", true),
            tool_call(Role::Tool, "tc-1", false),
            text(Role::User, "m2", false),
        ];
        let response = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".to_string(),
            full_array_fingerprint: Some("fp".to_string()),
            coverage_ordinal: Some(0),
            boundary_id: Some("ccm-0#0".into()),
            ck_messages: Some(vec![
                text(Role::Assistant, "SUMMARY", true),
                text(Role::User, "m2", false),
            ]),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        let outcome = plan_outcome(
            &body_with(3),
            &conversation,
            &assigned(&[0, 1, 2]),
            "fp",
            response,
            true,
            &TtlStats::default(),
        );
        assert!(matches!(outcome, TransformOutcome::Rewritten(_)));
    }

    /// A real harness body survives the transform once the delta anchor exists.
    ///
    /// The harness sends a `system` array carrying two of the provider's four cache
    /// breakpoints. Planning three message anchors against that leaves five, which the
    /// outbound gate refuses -- unless the system markers are consolidated onto one block
    /// first, which is what frees the slot the third anchor was budgeted against.
    ///
    /// Every other fixture here sends `"system":"s"`: a scalar with no markers, so the
    /// budget is the full four and three anchors fit without consolidating. That shape
    /// cannot reach this failure, which is why the whole suite passed while a real turn
    /// through the gateway fenced on its first request.
    #[test]
    fn harness_system_markers_leave_room_for_the_planned_message_anchors() {
        let conversation = vec![
            text(Role::User, "m0", true),
            text(Role::User, "m1", true),
            text(Role::User, "m2", false),
        ];
        let response = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".to_string(),
            full_array_fingerprint: Some("fp".to_string()),
            coverage_ordinal: Some(0),
            boundary_id: Some("ccm-0#0".into()),
            ck_messages: Some(vec![
                text(Role::User, "m0", true),
                text(Role::User, "m1", true),
                text(Role::User, "m2", false),
            ]),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };

        let outcome = plan_outcome(
            &body_with_harness_system(3),
            &conversation,
            &assigned(&[0, 1, 2]),
            "fp",
            response,
            true,
            &TtlStats::default(),
        );

        let TransformOutcome::Rewritten(bytes) = outcome else {
            panic!("a harness-shaped body must survive the transform: {outcome:?}");
        };
        let sent: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let system_markers = sent["system"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|block| block.get("cache_control").is_some())
            .count();
        assert_eq!(
            system_markers, 1,
            "the system markers must be consolidated before the gate counts them"
        );
    }

    #[test]
    fn ok_response_missing_ck_messages_is_raw_only_fence() {
        let conv = vec![text(Role::User, "m0", false)];
        let resp = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(0),
            boundary_id: Some("ccm-0#0".into()),
            ck_messages: None,
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        assert!(matches!(
            plan_outcome(&body_with(1), &conv, &assigned(&[0]), "fp", resp, true, &TtlStats::default()),
            TransformOutcome::RawOnlyFence(reason) if reason.contains("missing ck_messages")
        ));
    }

    #[test]
    fn mc_tail_mutation_is_applied_by_full_array_renderer() {
        let conversation = vec![text(Role::User, "m0", false), text(Role::User, "m2", false)];
        let response = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".to_string(),
            full_array_fingerprint: Some("fp".to_string()),
            coverage_ordinal: Some(0),
            boundary_id: Some("ccm-0#0".into()),
            ck_messages: Some(vec![
                text(Role::User, "SUMMARY", true),
                text(Role::User, "m2_TAGGED", false),
            ]),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        let outcome = plan_outcome(
            &body_with(2),
            &conversation,
            &assigned(&[0, 1]),
            "fp",
            response,
            true,
            &TtlStats::default(),
        );
        let TransformOutcome::Rewritten(bytes) = outcome else {
            panic!("full-array output mutation must be delivered: {outcome:?}");
        };
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["messages"][1]["content"][0]["text"], "m2_TAGGED");
    }

    #[test]
    fn fingerprint_echo_mismatch_is_raw_only_fence() {
        let conv = vec![text(Role::User, "a", false)];
        let resp = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".into(),
            full_array_fingerprint: Some("WRONG".into()),
            coverage_ordinal: Some(0),
            boundary_id: Some("ccm-0#0".into()),
            ck_messages: Some(vec![]),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        assert!(matches!(
            plan_outcome(
                &body_with(1),
                &conv,
                &assigned(&[0]),
                "sent-fp",
                resp,
                true,
                &TtlStats::default()
            ),
            TransformOutcome::RawOnlyFence(_)
        ));
    }

    #[test]
    fn full_array_encode_failure_is_raw_only_fence() {
        let conversation = vec![text(Role::User, "m0", false), text(Role::User, "m1", false)];
        let mut unsigned_reasoning = text(Role::Assistant, "x", true);
        unsigned_reasoning.content[0].kind = ContentKind::Reasoning {
            text: "private".to_string(),
            signature: None,
        };
        let response = TransformResponse {
            d5_carry: None,
            channel2_directive: None,
            status: "ok".to_string(),
            full_array_fingerprint: Some("fp".to_string()),
            coverage_ordinal: Some(0),
            boundary_id: Some("ccm-0#0".into()),
            ck_messages: Some(vec![unsigned_reasoning, text(Role::User, "m1", false)]),
            surface_state: FieldPresence::Missing,
            row_version: FieldPresence::Missing,
            lineage_switch_consumed_id: None,
            lineage_descent_disposition: None,
            ordinal_continuation_base: None,
            cache_ttl: None,
        };
        assert!(matches!(
            plan_outcome(
                &body_with(2),
                &conversation,
                &assigned(&[0, 1]),
                "fp",
                response,
                true,
                &TtlStats::default(),
            ),
            TransformOutcome::RawOnlyFence(reason)
                if reason.contains("encode full CK messages")
        ));
    }
}
