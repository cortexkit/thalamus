//! The transport-neutral boundary for an external context transform.
//!
//! The gateway forwards healthy output or refuses the turn before provider dispatch.
//! Keeping this trait in the core crate makes transform outages, integrity fences, and
//! peer refusals testable without any daemon or wire dependency.

use async_trait::async_trait;

/// A generic token-pressure signal, provider-neutral so this crate stays
/// transport-agnostic. The module maps it onto the transform wire's `usage`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransformUsage {
    /// The most recent total input tokens observed for this session (the fill
    /// numerator: non-cached + cache-read + cache-write input).
    pub current_total_input_tokens: u64,
    /// The model's context window (the fill denominator).
    pub context_limit_tokens: u64,
}

/// The two ceilings a request is scheduled against, resolved per request.
///
/// One number cannot answer both questions. `usable_soft` is the denominator for
/// deciding when to act, and is deliberately below the provider's window because the
/// harness needs room to compact itself. `usable_hard` is where acting stops helping:
/// past it the harness cannot assemble another turn and the conversation cannot be
/// resumed. Two real forwards separate them -- one at 176k recovered on the next pass,
/// one at 191k ended its session permanently, and both were above soft.
///
/// Resolved here rather than by the consumer because the geometry is a property of the
/// REQUEST, not of the model: the same model id arrives with and without the beta token
/// that changes its window, and only this side sees the headers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransformGeometry {
    /// The denominator for scheduling: when folding should happen.
    pub usable_soft: u64,
    /// The provider wall: past this a turn cannot be assembled at all.
    pub usable_hard: u64,
    /// How the two numbers above were arrived at, in words.
    ///
    /// Carried so a band that fires at the wrong time can be traced to the rule that
    /// produced its denominator without reading this source. Names the rule and its
    /// inputs rather than a version, since a version tag only identifies the code that
    /// was wrong, not what it believed.
    pub derivation: String,
}

/// A context-pressure notice the compaction module wants the model to see.
///
/// Carried on the response rather than in the served array, so the pass that computes it
/// is not changed by computing it. The gateway writes the text into the request it is
/// about to forward and, once that request has actually reached the provider, reports the
/// id back so the module stops serving it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Channel2Directive {
    /// Plain text. The gateway owns how it is dressed for its harness.
    pub text: String,
    /// Identifies this notice across re-serves, so reporting it twice settles it once.
    pub directive_id: String,
}

/// Observes the one provider dispatch a transform's result is used for.
///
/// A transform that owns durable publication state needs the exact final bytes (after
/// guidance, the notice and the thinking-binding control) before they leave, and the
/// provider's response status once headers arrive. Dropping the observer must release
/// anything it holds for the send, such as a lineage permit.
pub trait DispatchObserver: Send + Sync {
    /// Record the exact provider-bound body. An error refuses the turn before any
    /// byte is sent upstream.
    fn before_dispatch(&self, final_body: &[u8]) -> Result<(), String>;
    /// Called once with the upstream status after response headers arrive. Only a 2xx
    /// status means the provider accepted the request.
    fn after_headers(&self, status: u16);
    /// Detach diagnostics that need a bounded non-success response body. The
    /// returned handle must not retain the lineage permit or initiate a retry.
    fn error_body_observer(&self) -> Option<std::sync::Arc<dyn ErrorBodyObserver>> {
        None
    }
    /// Secondary probes share frozen bytes, not the main session's usage anchor.
    fn records_usage(&self) -> bool {
        true
    }
    /// Detach the completion-row writer while this observer still holds the lineage
    /// actor through the send. Even a refused credential retry can then remember
    /// that headers arrived, without releasing the actor before its retry ends.
    fn take_completion(&mut self) -> Option<CompletionHandle> {
        None
    }
    /// Drop this observer, releasing its lineage actor, and return its remaining
    /// completion-row writer for use after headers.
    fn into_completion(mut self: Box<Self>) -> Option<CompletionHandle> {
        self.take_completion()
    }
}

pub trait ErrorBodyObserver: Send + Sync {
    fn observe(&self, status: u16, headers: &[(String, String)], body: &[u8]);
}

/// Stable diagnostic categories; response content and decoder error text never enter logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionUncleanReason {
    FailedBeforeHeaders,
    TransportError,
    HttpStatus,
    UnsupportedEncoding,
    DecodeFailure,
    UnsupportedMediaType,
    EmptyBody,
    ErrorEvent,
    MissingMessageStop,
    InvalidJsonMessage,
}

impl CompletionUncleanReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FailedBeforeHeaders => "failed_before_headers",
            Self::TransportError => "transport_error",
            Self::HttpStatus => "http_status",
            Self::UnsupportedEncoding => "unsupported_encoding",
            Self::DecodeFailure => "decode_failure",
            Self::UnsupportedMediaType => "unsupported_media_type",
            Self::EmptyBody => "empty_body",
            Self::ErrorEvent => "error_event",
            Self::MissingMessageStop => "missing_message_stop",
            Self::InvalidJsonMessage => "invalid_json_message",
        }
    }
}

/// Request-lifetime completion, independent of the optional usage/cohort stamp.
/// Implementations must finish dirty on drop if the response never reaches EOF.
pub trait CompletionObserver: Send + Sync {
    /// Remember headers in memory; write the durable outcome only at body completion
    /// or when an unfinished writer is dropped.
    fn after_headers(&mut self, status: u16, headers: &[(String, String)]);
    /// Observe every delivered byte, even after the bounded diagnostic response copy
    /// has stopped retaining bytes.
    fn record_delivery(&mut self, _data: &[u8]) {}
    /// Decide the outcome exactly once without blocking response delivery on storage.
    /// False includes transport errors and body cancellation; durable writes may finish
    /// later on the blocking pool while the request remains live for reconciliation.
    fn finish(&mut self, clean_eof: bool);
    /// Return the classified terminal result to consumers of clean measurements.
    /// The proxy's body detector overrides this; bare observers know transport EOF only.
    fn finish_outcome(&mut self, clean_eof: bool) -> Result<(), CompletionUncleanReason> {
        self.finish(clean_eof);
        if clean_eof {
            Ok(())
        } else {
            Err(CompletionUncleanReason::TransportError)
        }
    }
    /// Preserve the detector's diagnostic reason without making other observers classify bodies.
    fn finish_with(&mut self, outcome: Result<(), CompletionUncleanReason>) {
        self.finish(outcome.is_ok());
    }
    /// Commit a response's input-token/request-byte ratio with the terminal writer when
    /// the implementation owns a transaction that can persist both together.
    fn finish_with_measurement(
        &mut self,
        outcome: Result<(), CompletionUncleanReason>,
        _measurement: Option<crate::usage_store::RequestSizeMeasurement>,
    ) {
        self.finish_with(outcome);
    }
    /// First classify the response body, then pass the outcome and candidate measurement
    /// to the durable writer.
    fn finish_outcome_with_measurement(
        &mut self,
        clean_eof: bool,
        _measurement: Option<crate::usage_store::RequestSizeMeasurement>,
    ) -> Result<(), CompletionUncleanReason> {
        self.finish_outcome(clean_eof)
    }
}

/// Owned completion writer carried from the transform into the streaming response.
pub struct CompletionHandle(pub Box<dyn CompletionObserver>);

impl std::fmt::Debug for CompletionHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompletionHandle").finish()
    }
}

/// Owner of a [`DispatchObserver`], so result types can stay `Debug`.
pub struct DispatchHandle(pub Box<dyn DispatchObserver>);

impl std::fmt::Debug for DispatchHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DispatchHandle").finish()
    }
}

/// A request as seen by the transform: the raw forwarded bytes plus the extracted
/// compaction identity. The transform reads the body to decide a rewrite; the
/// identity scopes the downstream route + any stored state. The identity fields
/// are plain strings (not a wire type) so this crate stays transport-agnostic —
/// the module's real transform maps them onto a subc BindIdentity.
#[derive(Debug, Clone)]
pub struct TransformInput {
    /// Whether the native request continues the newest assistant tool batch.
    pub mid_turn: bool,
    /// The raw request body bytes (the self-contained Anthropic request).
    pub body: Vec<u8>,
    /// Number of entries in the raw body's top-level `messages` array.
    pub wire_message_count: usize,
    /// The compaction session key (the wire session-id) — the FIRST component of the
    /// conversation key, shared by a parent and all its subagents.
    pub session_id: String,
    /// The subagent id for a subagent turn, `None` for a parent — the SECOND
    /// component of the conversation key (the epoch is the third, resolved inside the
    /// transform against the durable lineage state). An `Untrusted` request is
    /// guarded out before the transform runs, so only parent/subagent reach here.
    pub agent_id: Option<String>,
    /// The project root scope (the working directory), when present.
    pub project_root: Option<String>,
    /// Request-local frozen guidance hash resolved by the proxy, or `"0"`.
    /// The proxy appends the block from the same resolution result.
    pub guidance_hash16: String,
    /// Whether this exact provider request advertises one canonical `ctx_reduce`
    /// definition. Missing or malformed tool surfaces fail closed to false.
    pub tool_present: bool,
    /// Whether this exact request may carry a one-hour cache marker.
    ///
    /// The provider gates the extended ttl behind an `anthropic-beta` token the harness
    /// sends. Read per request rather than assumed, so a harness release that stops
    /// sending it degrades the marker rather than producing a body the provider refuses.
    pub extended_cache_ttl_offered: bool,
    /// Ingress timing and causal sequence allocated before body collection.
    pub request_stamp: Option<crate::RequestStamp>,
    /// Exactly one valid wrapper instance header, or `None` for duplicates and invalid values.
    pub instance_token: Option<String>,
    /// Shared publish target for parent lineage resolution, when compaction is configured.
    pub instance_map: Option<crate::InstanceMap>,
    /// Where a delivered pressure notice waits to be reported back.
    pub channel2_ledger: Option<crate::Channel2Ledger>,
    /// The soft and hard ceilings this exact request is scheduled against.
    pub geometry: TransformGeometry,
}

/// The transform's forwarding decision and scope resolution. `conversation_key` is
/// best-effort diagnostic scope, with the bare session id as pipeline fallback.
/// `resolved_conversation_key` is present only after this request completed atomic
/// lineage resolution; usage, instance mapping, and destructive response effects must
/// use that exact key and skip work when it is absent.
#[derive(Debug)]
pub struct TransformResult {
    /// Overrides shared delivery only for this response; captures its lane and route.
    pub response_reduce_sink: Option<crate::reduce_intercept::ResponseReduceSink>,
    pub outcome: TransformOutcome,
    pub conversation_key: Option<String>,
    pub resolved_conversation_key: Option<String>,
    /// Request-local reduce-surface state returned by the transform. Old binaries may
    /// omit it and are treated as inactive only while the reduce tool is absent.
    pub surface_state: TransformSurfaceState,
    /// Durable transform row generation. Required with an explicit reduce-surface
    /// state; old inactive responses may omit it.
    pub row_version: Option<u64>,
    /// Exact-lineage admission acquired before local rendering for this generation.
    /// Public because the subc-backed transform is implemented in the sibling module
    /// crate; [`TransformPipeline`](crate::TransformPipeline) validates its coherence
    /// with the reported row version and resolved key before forwarding.
    #[doc(hidden)]
    pub send_permit: Option<crate::LineageSendPermit>,
    /// Terminal ownership begun at exact-lineage resolution and carried into the response tee.
    #[doc(hidden)]
    pub lineage_request: Option<crate::LineageRequest>,
    /// A pressure notice to write into the request this result is for.
    pub channel2_directive: Option<Channel2Directive>,
    /// Durable publication and delivery observer for this exact request, if the
    /// transform keeps one. When present it, not the in-memory notice ledger, records
    /// whether the notice above was delivered.
    pub dispatch_observer: Option<DispatchHandle>,
}

/// The transform's exact request-local reduce-surface output state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransformSurfaceState {
    /// The request did not expose the reduce tool; no tags or reduce effects are active.
    Inactive,
    /// Coordinated hard transition. The output is deliberately untagged.
    Transition,
    /// Steady-state tagged output with the authorized reduce surface active.
    Active,
}

/// The transform's decision for one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransformOutcome {
    /// Forward these (transformed) bytes instead of the raw request.
    Rewritten(Vec<u8>),
    /// The transform is healthy but declined to change this request; forward it verbatim.
    Passthrough,
    /// The transform is unavailable (route down / errored). Carries a readable reason
    /// for diagnostics. The gateway refuses the turn with a retryable overload response.
    Unavailable(String),
    /// Unavailable for this turn, for a reason the person should be able to read: the
    /// gateway refuses with the same retryable overload response and counts the same
    /// degrade, but the response's message is this text. Used when a turn stops at the
    /// context ceiling, so Claude Code's retries can give the compaction provider time
    /// to deliver a view and its final error says why the turn stopped.
    UnavailableWithMessage(String),
    /// The transform service answered, but its response failed a structural, encoding,
    /// or response-integrity fence. The gateway refuses the turn rather than forwarding
    /// untrusted output or silently substituting the raw request.
    RawOnlyFence(String),
    /// The peer rejected a user configuration that retrying cannot fix. The gateway
    /// refuses the turn before dispatch and serves the message unchanged to the user.
    PeerRefused { code: String, message: String },
}

impl TransformOutcome {
    /// True when the outcome came from a healthy transform rather than a degrade signal.
    pub fn is_healthy(&self) -> bool {
        matches!(self, Self::Rewritten(_) | Self::Passthrough)
    }

    /// A stable one-word label for the decision log / metrics.
    pub fn label(&self) -> &'static str {
        match self {
            Self::Rewritten(_) => "rewritten",
            Self::Passthrough => "passthrough",
            Self::Unavailable(_) | Self::UnavailableWithMessage(_) => "unavailable",
            Self::RawOnlyFence(_) => "raw_only_fence",
            Self::PeerRefused { .. } => "peer_refused",
        }
    }

    /// The refusal or degrade reason, when the outcome carries one. Peer refusal
    /// messages are kept verbatim; degrade reasons may include the step reached.
    /// `None` for a healthy outcome.
    pub fn reason(&self) -> Option<&str> {
        match self {
            Self::Rewritten(_) | Self::Passthrough => None,
            Self::Unavailable(reason)
            | Self::UnavailableWithMessage(reason)
            | Self::RawOnlyFence(reason) => Some(reason),
            Self::PeerRefused { message, .. } => Some(message),
        }
    }
}

/// The transform seam. A single async method: given a request, decide how to
/// forward it (or report unavailable).
#[async_trait]
pub trait Transform: Send + Sync {
    async fn apply(&self, input: &TransformInput) -> TransformResult;
    /// A transform owning catalog admission appends its own frozen system text.
    /// The proxy must not resolve a second guidance block or use its legacy gate.
    fn owns_guidance(&self) -> bool {
        false
    }

    /// The loopback compaction-hook endpoint this transform serves, if any.
    fn compaction_cut(&self) -> Option<std::sync::Arc<dyn crate::hook_cut::CutEndpoint>> {
        None
    }
}

/// The identity transform: healthy, always declines to rewrite. This is the P1
/// implementation and the integration-test stand-in until the real transform
/// route lands.
#[derive(Debug, Default, Clone)]
pub struct IdentityTransform;

#[async_trait]
impl Transform for IdentityTransform {
    async fn apply(&self, _input: &TransformInput) -> TransformResult {
        // The identity transform resolves no lineage: the pipeline falls back to the
        // bare session-id key (backward-compatible).
        TransformResult {
            channel2_directive: None,
            dispatch_observer: None,
            response_reduce_sink: None,
            outcome: TransformOutcome::Passthrough,
            conversation_key: None,
            resolved_conversation_key: None,
            surface_state: TransformSurfaceState::Inactive,
            row_version: None,
            send_permit: None,
            lineage_request: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn identity_always_passes_through() {
        let t = IdentityTransform;
        let result = t
            .apply(&TransformInput {
                mid_turn: false,
                body: b"{}".to_vec(),
                wire_message_count: 0,
                session_id: "s1".to_string(),
                agent_id: None,
                project_root: Some("/w/p".to_string()),
                guidance_hash16: "0".to_string(),
                tool_present: false,
                extended_cache_ttl_offered: false,
                request_stamp: None,
                instance_token: None,
                instance_map: None,
                channel2_ledger: None,
                geometry: crate::proxy::geometry_for_request(
                    crate::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS,
                    &[],
                ),
            })
            .await;
        assert_eq!(result.outcome, TransformOutcome::Passthrough);
        assert!(result.outcome.is_healthy());
        // The identity transform resolves no lineage → the pipeline falls back to the
        // bare session-id key.
        assert_eq!(result.conversation_key, None);
    }

    #[test]
    fn unavailable_is_not_healthy() {
        assert!(!TransformOutcome::Unavailable("down".into()).is_healthy());
        assert!(TransformOutcome::Rewritten(vec![1]).is_healthy());
        assert!(TransformOutcome::Passthrough.is_healthy());
    }
}
