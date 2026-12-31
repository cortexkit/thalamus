//! The loopback gateway every model request of a hosted Claude Code session goes through.
//!
//! Claude Code is launched with `ANTHROPIC_BASE_URL` set to this gateway and a launch
//! secret as its API key, so each model request it makes arrives here first. For each
//! request the gateway:
//! 1. takes it only from this machine, and only with the launch secret of the session it
//!    names in `x-claude-code-session-id`, a session the module hosts;
//! 2. serves only the session's main-thread model requests, refusing Claude Code's side
//!    requests before they reach the model (`request.rs`), and answers repeats after a
//!    recognized provider 400 from the live run's held refusal (`refused.rs`);
//! 3. shows the model the plan's tool names instead of Claude Code's MCP names, changing
//!    only those bytes (`request.rs`), renders the plan's system text, plan notes and the
//!    sends delivered with tool results into it from the runner's records (`render.rs`),
//!    takes out Claude Code's notes naming its saved copy of each image on a session whose
//!    host-text rules say so (`request.rs`),
//!    and checks the result meets the provider's rules (`outbound.rs`). A request that
//!    can't be rendered is held, never forwarded, and the module stops its turn. On a
//!    session whose plan names a compaction provider, the messages are rendered from the
//!    session's compaction view instead, Claude Code's compaction marker taken out again
//!    (`compaction.rs`, `anthropic.rs`); a step that can't be rendered is refused;
//! 4. sends it to Anthropic with a subscription or to the company gateway routing chose,
//!    using a credential read from the vault, never Claude Code's key or the launch secret
//!    (`credential.rs`, `forward.rs`);
//! 5. streams the response back with tool calls renamed to Claude Code's names, reading
//!    the usage it reports (`stream.rs`).
//!
//! Each main-thread request it forwarded is also kept for a while, with its reply, so a
//! fork of the session can be based on it (`kept.rs`); the gateway sends a fork's request
//! itself (`fork.rs`).
//!
//! The module tells the gateway about its sessions through [`GatewaySessions`].
//!
//! A build with the `test-support` feature also has a pass-through mode for live tests
//! (`pass_through.rs`). It reads the launch key from a separate header, checks and renders
//! the request, and forwards it with Claude Code's own sign-in credential. This branch
//! skips vault and routing selection, payer reporting and keeping requests for forks.

mod anthropic;
mod compaction;
mod credential;
mod effort_change;
mod fork;
mod forward;
mod ingress;
mod kept;
pub(crate) mod media;
mod model_change;
mod outbound;
#[cfg(feature = "test-support")]
mod pass_through;
mod payer;
mod refused;
mod render;
mod request;
mod scan;
mod stopped;
// Test builds only: a gateway sending to a loopback stand-in model with a fixed test
// account (`stand_in.rs`). A shipped build has none of it.
#[cfg(feature = "test-support")]
pub mod stand_in;
mod stream;
mod tool_definitions;
pub(crate) use tool_definitions::{offered_plan_names, render as render_tool_definitions};
#[cfg(test)]
pub(crate) mod tests;

#[cfg(feature = "test-support")]
pub use credential::TestUpstreams;
pub(crate) use credential::{is_subscription, takes_subscription};
pub use credential::{UpstreamSource, Vault};
pub(crate) use fork::{ForkAsk, ForkBase, ForkLane, ForkSent, NotSent};
#[cfg(test)]
pub(crate) use kept::ReplyUsage;
mod vault_upstream;
mod warm;
use crate::runner::lost_login::LostLogin;
pub use crate::runner::media_limits::MediaNote;
use crate::runner::routing::LimitedRequest;
use crate::runner::store::entry_codec::anthropic::OWN_REFUSAL;
pub use forward::{AuthScheme, GatewayAuth, GatewayUpstream, Upstream};
#[cfg(all(test, feature = "test-support"))]
pub(crate) use pass_through::ANSWERED;
#[cfg(feature = "test-support")]
pub use pass_through::LAUNCH_KEY_HEADER;
pub use refused::AdmittedRun;
pub(crate) use refused::RunRefusals;
pub(crate) use render::thinking_mode;
pub use render::{
    answers_to_tell, first_entry, fresh_result, turn_prompt, FreshResult, Note, Rendering,
    ResultSend, PLAN_TEXT_MISSING,
};
pub(crate) use request::PLACEHOLDER_TOOL;
pub use stream::{LiveFrame, ResponseOutcome, Usage};
pub(crate) use warm::forget_saved_warming;

use crate::catalog_trust::{Held, TrustRefusal};
use crate::claude_code::spend_gate;
use crate::routing::{Admission, RateLimited};
use async_trait::async_trait;
use bytes::Bytes;
pub use effort_change::{Change as EffortChange, Stated as StatedEffort};
use http_body_util::{combinators::UnsyncBoxBody, BodyExt, Full};
use hyper::{
    body::Incoming,
    header::{HeaderValue, CONTENT_TYPE},
    HeaderMap, Request, Response, StatusCode,
};
use model_change::Step;
pub use model_change::{effort_of, Shape, StepModel};
use serde_json::{json, Value};
use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Instant,
};
use tokio::{net::TcpListener, sync::Semaphore};

/// The header Claude Code names its session with on every model request. It equals the
/// session id the host launched or resumed Claude Code with.
pub const SESSION_HEADER: &str = "x-claude-code-session-id";

/// The most connections served at once, as a guard against a runaway local client.
const MAX_CONNECTIONS: usize = 256;

/// How long a request that can't be rendered is held unanswered while the module stops
/// its turn. Claude Code drops the request when its turn is interrupted. If it is still
/// waiting when the refusal arrives, it can send the request again.
pub const HELD_FOR: std::time::Duration = std::time::Duration::from_secs(30);

/// How long the gateway waits for the session's history to hold every message of a
/// request it renders from the session's compaction view: Claude Code writes the newest
/// ones (the prompt, or the tool results the request carries) to its session file around
/// when it sends the request.
pub const NEWEST_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// Which messages of the chat a model request carried.
#[derive(Clone, Debug)]
pub enum RequestReach {
    Known(crate::runner::AnswerCheckRequest),
    /// Its newest messages, for the session file to say once it holds them.
    Tail(super::journal::RequestTail),
}

/// One forwarded request, for tests: its session, its body as Claude Code wrote it apart
/// from tool names (what a gateway that renders nothing sends), and the body sent.
#[cfg(test)]
pub(crate) type Forwarded = (String, Vec<u8>, Vec<u8>);

/// Every request a test's gateways forwarded ([`Forwarded`]).
#[cfg(test)]
pub(crate) static FORWARDED: std::sync::Mutex<Vec<Forwarded>> = std::sync::Mutex::new(Vec::new());

/// Every request a test's gateways held, by session: its body as Claude Code wrote it
/// apart from tool names.
#[cfg(test)]
pub(crate) static HELD: std::sync::Mutex<Vec<(String, Vec<u8>)>> =
    std::sync::Mutex::new(Vec::new());

/// Every request of a hosted session a test's gateways refused themselves: the session,
/// the status answered and why.
#[cfg(test)]
pub(crate) static REFUSED: std::sync::Mutex<Vec<(String, u16, String)>> =
    std::sync::Mutex::new(Vec::new());

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The body of every response the gateway gives Claude Code.
type GatewayBody = UnsyncBoxBody<Bytes, BoxError>;

/// The key one launch of Claude Code is given as its API key, so the gateway can tell
/// that launch's requests from any other local caller's. It is never sent upstream.
#[derive(Clone)]
pub struct LaunchSecret(String);

impl LaunchSecret {
    /// A fresh random secret.
    pub fn generate() -> Self {
        use rand::RngCore;
        let mut bytes = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut bytes);
        let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        Self(format!("thalamus-launch-{hex}"))
    }

    /// The secret as Claude Code is given it (`ANTHROPIC_API_KEY`).
    pub fn expose(&self) -> &str {
        &self.0
    }

    /// Whether `other` is this same secret: the one a launch was given, told apart from a
    /// later launch's.
    pub fn is(&self, other: &Self) -> bool {
        self.matches(other.0.as_bytes())
    }

    /// Whether `presented` is this secret, compared in time that doesn't depend on
    /// where the two first differ.
    fn matches(&self, presented: &[u8]) -> bool {
        let expected = self.0.as_bytes();
        presented.len() == expected.len()
            && presented
                .iter()
                .zip(expected)
                .fold(0u8, |diff, (a, b)| diff | (a ^ b))
                == 0
    }
}

impl std::fmt::Debug for LaunchSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LaunchSecret([redacted])")
    }
}

/// A Claude Code session the module hosts, as the gateway needs to know it.
#[derive(Clone, Debug)]
pub struct HostedSession {
    /// The module's reference for the session; routing calls and reports name it.
    pub session_ref: String,
    /// The secret the session's running Claude Code was launched with.
    pub launch_secret: LaunchSecret,
    /// The rule taking Claude Code's image notes out of each request the session sends,
    /// set for sessions created since that change (their stored launch records it); the
    /// session-file reader takes them out
    /// of its history by the same rule ([`crate::claude_code::journal::image_note`]).
    pub image_notes: Option<crate::claude_code::journal::image_note::Notes>,
    /// Whether each request the session sends has the continuations a run's output cap
    /// held taken out, as its host-text rules say; the session-file reader takes them out
    /// of its history by the same rule
    /// ([`crate::claude_code::journal::held_continuation`]).
    pub continuations_out: bool,
    /// Whether Claude Code has resumed a turn of this session that a restart cut, so its
    /// history holds a resume row: each request the session sends then has the
    /// continuation Claude Code merges for it taken out, as the session-file reader takes
    /// it out of its history ([`crate::claude_code::journal::restart_continuation`]).
    pub resume_continuations_out: bool,
}

/// A main-thread request as the model will see it, for the session's render plan.
pub struct MainRequest<'a> {
    pub model: &'a str,
    /// The body that would be sent, plan tools already renamed.
    pub body: &'a [u8],
    /// The request as Claude Code sent it.
    pub sent: &'a Value,
}

/// How the session wants one request rendered.
#[derive(Debug, PartialEq, Eq)]
pub enum RenderPlan {
    /// Sent as Claude Code wrote it, apart from tool names.
    AsWritten,
    /// Rendered from the plan last applied: its system text in the block holding the
    /// text Claude Code was launched with, and its plan notes (`render.rs`).
    Render(Box<Rendering>),
    /// The session's plan can't be read now; the reason says why. The request is refused
    /// with an error Claude Code retries after its backoff.
    Unavailable(String),
    /// The text Claude Code sends for the session's plan can't be told; the reason says
    /// why. The request is held like one without its plan-text block.
    Held(String),
    /// The run's first request doesn't offer the tools the session's process must offer
    /// (`why` says how): it is held like one without its plan-text block, and its run
    /// ends with [`TOOLS_MISMATCH`]'s handling, which the module already recorded.
    HeldForTools(String),
    /// The request doesn't go to the model, or at the effort, its run selected
    /// ([`MODEL_MISMATCH`], [`EFFORT_MISMATCH`]; `why` says what differs): it is held like
    /// one without its plan-text block, and its run ends `error` with `reason`.
    HeldForSelection { reason: &'static str, why: String },
    /// The request would be a model step past its run's step limit (`why` says so): it is
    /// held like one without its plan-text block, the module stops the turn, and the run
    /// ends `max_steps` ([`MAX_STEPS_REACHED`]).
    HeldAtStepLimit(String),
    /// The request is Claude Code going on with an answer the run's output cap cut
    /// ([`continues_cut_answer`]; `why` says so): it is held like one without its
    /// plan-text block, the module stops the turn, and the run ends `completed` at the cap
    /// ([`OUTPUT_LIMIT_REACHED`]).
    HeldAtOutputCap(String),
}

/// The reason code a request held for its tools is reported with
/// ([`GatewaySessions::held`]).
pub const TOOLS_MISMATCH: &str = "tools_mismatch";

/// The host was prevented from using the gateway or the plan's tools by managed policy.
pub const HOST_POLICY_REFUSED: &str = "host_policy_refused";

/// The reason code a request is held with, and its run ends with, when its `model` isn't
/// the full model id its run selected.
pub const MODEL_MISMATCH: &str = "model_mismatch";

/// The reason code a request is held with, and its run ends with, when its
/// `output_config.effort` isn't the effort level its run named.
pub const EFFORT_MISMATCH: &str = "effort_mismatch";

/// The reason code a request is held with when its run already took the steps its step
/// limit allows (`stop_when.max_steps`): the request would be one step too many.
pub const MAX_STEPS_REACHED: &str = "max_steps_reached";

/// The reason code a request is held with when it is Claude Code going on with an answer
/// the run's output cap (`generation.max_output_tokens`) cut: the cap forbids the rest of
/// that answer, so the run ends at the cap instead ([`OUTPUT_CAP_CONTINUATION`]).
pub const OUTPUT_LIMIT_REACHED: &str = "output_limit_reached";

/// The text Claude Code 2.1.318 sends, as the last text block of a user message of its
/// own, to ask the model to go on after an answer stopped at `max_tokens`. Kept beside the
/// rule that takes it out of the turns after a held one
/// ([`crate::claude_code::journal::held_continuation`]).
pub use crate::claude_code::journal::held_continuation::CONTINUATION as OUTPUT_CAP_CONTINUATION;

/// Whether `sent`, a main-thread request as Claude Code wrote it, is Claude Code going on
/// with an answer that stopped at `max_tokens`: its last message is a user message holding
/// only Claude Code's continuation, in either form `held_continuation::is_continuation`
/// accepts. A person's prompt of the same words is no
/// such request: Claude Code sends its per-turn `role: system` message after a prompt.
pub fn continues_cut_answer(sent: &Value) -> bool {
    use crate::claude_code::journal::held_continuation::is_continuation;
    let Some(last) = sent["messages"]
        .as_array()
        .and_then(|messages| messages.last())
    else {
        return false;
    };
    if last["role"] != "user" {
        return false;
    }
    match &last["content"] {
        Value::String(text) => is_continuation(text),
        Value::Array(blocks) => matches!(blocks.as_slice(),
            [block] if block["type"] == "text" && block["text"].as_str().is_some_and(is_continuation)),
        _ => false,
    }
}

/// The reason code a run ends with when the gateway refuses one of its compaction steps
/// itself: a message the session's history doesn't hold, a marker it can't take out, or a
/// plan it can't render over the request. The runner's own refusals carry their own code.
pub const COMPACTION_UNAVAILABLE: &str = "compaction_unavailable";

/// Run-error detail reserved for a 502 the gateway generated after a failed connection.
pub(crate) use crate::routing::UPSTREAM_UNREACHABLE;

/// One message of a request on a session whose plan names a compaction provider, as the
/// session's history knows it ([`GatewaySessions::known_messages`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KnownMessage {
    /// The entry the message is: the provider's `msg_` id for an answer, the history's own
    /// id for any other message.
    pub mid: String,
    /// The entry's ordinal in the session's transcript, as the render plan numbers it.
    pub ordinal: u64,
    /// The contract part id of each of the message's content blocks, in order, with string
    /// content read as one text block and, on a session that takes Claude Code's image
    /// notes out ([`HostedSession::image_notes`]), those notes taken out. `None` for a
    /// block that is no part of this entry: a `tool_result` (it belongs to its call's tool
    /// part, in the answer just before it), or a block that carries nothing.
    pub parts: Vec<Option<String>>,
}

/// A compaction marker Claude Code put at the head of a request's first message, as the
/// runner asked for it with `/compact <thalamus-marker id="<id>" checkpoint="<n>"/>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrittenMarker {
    pub id: String,
    pub checkpoint: u64,
}

/// The session's compaction step for one main-thread request ([`GatewaySessions::compaction_step`]).
#[derive(Clone, Debug)]
pub struct StepAnswer {
    /// The render plan the request renders from.
    pub plan: crate::neutral::plan::HostPlan,
    /// The applied view's render epoch.
    pub render_epoch: u32,
    /// The applied view's version, `None` before the provider's first view.
    pub view_version: Option<u64>,
    /// Where the request's history first differs from the previous request's, when a new
    /// view applied at this step.
    pub history: Option<crate::neutral::session::HistoryChange>,
    /// The step rode because the provider's cache is proven expired.
    pub cache_expired: bool,
}

/// The module's records couldn't be read now, so nothing is known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotRead;

/// What the gateway asks the module about the sessions it serves.
#[async_trait]
pub trait GatewaySessions: Send + Sync {
    /// A company gateway refused the credential routing chose, not a subscription token.
    async fn gateway_credential_refused(
        &self,
        _session_ref: &str,
        _sequence: u64,
        _refusal: crate::routing::GatewayCredentialRefused,
    ) {
    }
    /// The hosted session Claude Code names `claude_session_id`, or `None` when the
    /// module hosts no such session (its requests are then refused).
    fn session(&self, claude_session_id: &str) -> Option<HostedSession>;

    /// The admitted live run's replay slot, independently of routing. The host replaces
    /// the slot when a different run is admitted, and drops it when the run ends.
    fn admitted_run(&self, session_ref: &str) -> Result<Option<AdmittedRun>, &'static str>;

    /// Whether a user message of a request of `session_ref`, with Claude Code's content
    /// hash `hash`, holds the continuation Claude Code merged when it resumed a turn a
    /// restart cut, rather than the same words a person sent ([`request::resume_candidates`]).
    /// `last` says it is the request's last message, where the merge lands in the first
    /// request of a resumed process. Without an answer, nothing is proven and every byte
    /// goes on.
    async fn resume_merge(&self, _session_ref: &str, _hash: &str, _last: bool) -> bool {
        false
    }

    /// What a person's stops left in `sent`, a request of `session_ref`, that the chat doesn't
    /// have: by the position of each message holding Claude Code's sentence about such a stop
    /// ([`crate::claude_code::journal::stopped`]). An error when that can't be told.
    async fn stop_cuts(
        &self,
        _session_ref: &str,
        _sent: &Value,
    ) -> Result<Vec<(usize, crate::claude_code::journal::stopped::Cut)>, String> {
        Ok(Vec::new())
    }

    /// Whether the module still hosts the session it names `session_ref`. What the
    /// gateway keeps for a session that is no longer hosted is dropped. Without an
    /// answer, a session counts as hosted.
    fn hosts(&self, _session_ref: &str) -> bool {
        true
    }

    /// Whether the session's running Claude Code was started offering the model any tool.
    /// One started with none (a session admitted with `tools: []`) sends its main-thread
    /// requests without tools, which are otherwise taken for side requests and refused.
    fn offers_tools(&self, _session_ref: &str) -> bool {
        true
    }

    /// What the model of a main step, as Claude Code `sent` it, is to the session's run.
    async fn step_model(
        &self,
        _session_ref: &str,
        _sent: &Value,
        _headers: &HeaderMap,
    ) -> Result<StepModel, String> {
        Ok(StepModel::Own)
    }

    /// The provider began to answer the first request of a newly picked model.
    async fn trial_answered(&self, _session_ref: &str) {}

    /// The first request of a newly picked model got no answer. Answers how to send it again
    /// when the run has its earlier model back.
    async fn trial_refused(
        &self,
        _session_ref: &str,
        _failure: crate::runner::model_change::RequestFailure,
        _sent: &Value,
        _headers: &HeaderMap,
    ) -> Option<Shape> {
        None
    }

    /// The effort statements that the gateway added to the session's earlier requests.
    fn stated_efforts(&self, _session_ref: &str) -> Vec<StatedEffort> {
        Vec::new()
    }

    /// The statement behind the session's newest tool result changed. It has to be kept
    /// before the request goes out, so that each later one repeats it.
    fn effort_stated(&self, _session_ref: &str, _change: EffortChange) {}

    /// Routing's answer for one model request of the session on `provider` and `model`,
    /// for the session's active run: the account routing chose, a hold to wait out before
    /// asking again, a refusal, or why routing couldn't answer. Only `Admission::NoRouter`
    /// leaves the account to the gateway, and the request still needs an admitted run.
    /// `hold_wait_max_s` caps how long routing may hold the session on a blocked account.
    async fn account_for(
        &self,
        session_ref: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
    ) -> Admission;

    /// [`Self::account_for`] for a main-thread step of run `run_id`, whose request carried
    /// messages with [`spend_gate::messages_digest`] `messages_digest`. A run the spending
    /// limits paused and resumed takes back the account routing granted it for exactly
    /// these messages, without asking routing again; any other step asks routing live.
    async fn main_account_for(
        &self,
        session_ref: &str,
        run_id: &str,
        messages_digest: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
    ) -> Admission;

    /// Ask under the request ID that the gateway will include in its provider report.
    async fn account_for_request(
        &self,
        session_ref: &str,
        _request_id: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
        main: Option<(&str, &str)>,
    ) -> Admission {
        if let Some((run, digest)) = main {
            self.main_account_for(session_ref, run, digest, provider, model, hold_wait_max_s)
                .await
        } else {
            self.account_for(session_ref, provider, model, hold_wait_max_s)
                .await
        }
    }

    /// The spending limits' answer for a main-thread step of run `run_id`, checked just
    /// before it is forwarded on `credential_id`, or with no credential when no account
    /// could be used. Only `Forward` lets a request with a credential go out.
    async fn spend_gate(
        &self,
        session_ref: &str,
        run_id: &str,
        messages_digest: &str,
        credential_id: Option<&str>,
    ) -> spend_gate::Answer;

    /// A spending limit paused the session's run. The host stops the session's Claude Code
    /// now, so that the runner's resume relaunches it on the paused step.
    fn spend_paused(&self, session_ref: &str);

    /// One routing report for the session, in the relay shape the hosts' auth plugins
    /// use: `{"op":"report","sequence","report"}`, whose answer is ignored. The module
    /// takes it as it takes the plugins' reports, for the session's active run.
    async fn route_account(&self, session_ref: &str, request: Value) -> Value;

    /// Billing from this gateway carries the run it actually sent under, not a run id
    /// supplied by a host plugin or looked up after the response.
    async fn bill_attempt(&self, session_ref: &str, report: Value, _run_id: Option<&str>) {
        self.route_account(session_ref, json!({"op": "report", "report": report}))
            .await;
    }

    /// The provider's 429 proved exhaustion of the routed account or a usage window.
    async fn rate_limited(&self, _session_ref: &str, _sequence: u64, _limit: RateLimited) {}

    async fn rate_limited_for(
        &self,
        session_ref: &str,
        sequence: u64,
        limit: RateLimited,
        _request_id: &str,
        _started_at_ms: u64,
        _observed_at_ms: u64,
    ) {
        self.rate_limited(session_ref, sequence, limit).await;
    }

    /// The account to send `request` on once more, after the provider refused it at its
    /// account's usage limit, reported with [`Self::rate_limited_for`]. The answer can take
    /// minutes: it is held while routing says to wait. None ends the request on the
    /// provider's refusal.
    async fn account_after_limit(
        &self,
        _session_ref: &str,
        _provider: &str,
        _model: &str,
        _request: LimitedRequest<'_>,
    ) -> Option<crate::routing::Choice> {
        None
    }

    /// A main-thread model request is being sent upstream, after all admission checks.
    fn provider_request_started(&self, _session_ref: &str) {}

    /// The provider answered one of the session's model requests with `status`, asking
    /// for `retry_after_secs` before the next try when it said so. Called once for every
    /// request the provider answered, before its response is streamed back. For a 429,
    /// `retry_at_ms` records its retry time for use only if that attempt ends the run.
    fn provider_answered(
        &self,
        _session_ref: &str,
        _status: u16,
        _retry_after_secs: Option<f64>,
        _retry_at_ms: Option<u64>,
    ) {
    }

    /// The gateway generated a 502. A failed upstream connection, given as `unreached`, is
    /// different from a provider that actually answered with 502, even though Claude Code sees
    /// the same status.
    fn gateway_bad_gateway(&self, _session_ref: &str, _unreached: Option<Unreached>) {}

    /// The vault gives out no more the login of a request of `session_ref`, and the gateway
    /// refused the request for it.
    fn login_lost(&self, _session_ref: &str, _lost: LostLogin) {}

    /// The provider refused one of the session's requests as too long (HTTP 400), saying
    /// so in `message`, its own text, which states the request's size when the provider
    /// gives it. Called before the refusal is streamed back, so before Claude Code can end
    /// the turn on it.
    fn provider_refused_as_too_long(&self, _session_ref: &str, _message: &str) {}

    /// Remember the last response's media refusal, if one was recognized, before
    /// the provider's body goes back to Claude Code. Other responses clear it.
    fn provider_media_answered(
        &self,
        _session_ref: &str,
        _status: u16,
        _refusal: Option<(String, cortexkit_role_compaction::media::MediaOver)>,
    ) {
    }

    /// The render plan for one main-thread request. Asked before the credential is
    /// chosen, so a refusal costs no account.
    async fn render_plan(&self, _session_ref: &str, _request: &MainRequest<'_>) -> RenderPlan {
        RenderPlan::AsWritten
    }

    /// A main-thread request of the session was held, never forwarded, because it can't
    /// be rendered from the session's plan, doesn't carry its run's model and effort, or
    /// would take its run past one of its limits; `reason` is a code ([`PLAN_TEXT_MISSING`],
    /// [`TOOLS_MISMATCH`], [`MODEL_MISMATCH`], [`EFFORT_MISMATCH`], [`MAX_STEPS_REACHED`],
    /// [`OUTPUT_LIMIT_REACHED`]). The module stops the session's running turn. The request
    /// is answered only after [`HELD_FOR`], once Claude Code has dropped it.
    async fn held(&self, _session_ref: &str, _reason: &str) {}

    /// The request left out the plan notes placed after these messages (by entry id):
    /// it doesn't carry those messages.
    async fn notes_missing(&self, _session_ref: &str, _after: &[String]) {}

    /// The session's output cap lowered the thinking budget of one of its requests: Claude
    /// Code wrote `written`, and the request goes to the model with `sent`.
    fn thinking_budget_lowered(&self, _session_ref: &str, _written: u64, _sent: u64) {}

    /// The exact output cap frozen by account admission for this request's run.
    fn exact_output_limit(&self, _session_ref: &str, _run_id: &str) -> Result<Option<u64>, String> {
        Ok(None)
    }

    /// The temperature that this request's run asks for, if its model takes one.
    fn run_temperature(&self, _session_ref: &str, _run_id: &str) -> Result<Option<f64>, String> {
        Ok(None)
    }

    /// How a forwarded request's response ended, once it has (or Claude Code stopped
    /// reading it).
    fn response_finished(&self, _session_ref: &str, _outcome: &ResponseOutcome) {}

    /// A main-thread response of the session, provider message id `message`, makes the
    /// tool call the model names `tool_use`. Told before any byte of the call reaches
    /// Claude Code, so before Claude Code can run its tool: the call's key is
    /// `<message>/<tool_use>`.
    fn tool_use(&self, _session_ref: &str, _message: &str, _tool_use: &str) {}
    fn tool_block(&self, session_ref: &str, message: &str, tool_use: &str, _name: &str) {
        self.tool_use(session_ref, message, tool_use);
    }
    /// Keep a main request that hasn't gone out while a restart of this module waits
    /// ([`crate::runner::Runner::hold_before_restart`]).
    async fn hold_before_restart(&self, _session_ref: &str) {}

    async fn finish_structured(&self, _session_ref: &str, _request: &Value) -> bool {
        false
    }
    async fn committed_submits(
        &self,
        _session_ref: &str,
        _ids: &[&str],
    ) -> std::collections::BTreeSet<String> {
        Default::default()
    }

    /// A main-thread response of the session, provider message id `message`, came whole
    /// (through its `message_stop`), holding `blocks` content blocks: one model step of its
    /// run. Told before Claude Code is given the response's end, so before it can send the
    /// request that follows.
    fn response_complete(&self, _session_ref: &str, _message: &str, _blocks: usize) {}

    /// The counts main-thread response `message` of the session reported, once it came
    /// whole: told just after [`Self::response_complete`].
    fn response_usage(&self, _session_ref: &str, _message: &str, _usage: &Usage) {}

    /// The cache request the session's requests go out under (llm-runner §9.3.5): its
    /// active run's, or the session's own between runs. `None` when it made none, which
    /// asks for no warming.
    fn warm_policy(
        &self,
        _session_ref: &str,
    ) -> Result<Option<cortexkit_role_llm_runner::cache::Cache>, NotRead> {
        Ok(None)
    }

    /// Whether the session can still be warmed: the runner holds it, it hasn't ended, and
    /// it is neither frozen for a move nor gone from this computer.
    fn warmable(&self, _session_ref: &str) -> Result<bool, NotRead> {
        Ok(false)
    }

    /// A hold defers warms but keeps their saved request until the cache expires.
    fn warm_held(&self, _session_ref: &str) -> bool {
        false
    }

    /// The session's run in progress: it hasn't ended, so between its model
    /// requests it waits on a tool call (or on an account for its next request). A run
    /// asking `keep_warm: "tool_waits"` is warmed only then.
    fn warm_run(&self, _session_ref: &str) -> Result<Option<String>, NotRead> {
        Ok(None)
    }

    fn warm_account_allowed(
        &self,
        _session_ref: &str,
        _model: &str,
        _account: &str,
        _credential: &str,
    ) -> bool {
        true
    }

    fn decision_in_force(&self, _session_ref: &str) -> bool {
        false
    }

    fn discard_decision_grant(&self, _session_ref: &str, _account: &str, _credential: &str) {}

    fn decision_login_refused(
        &self,
        _session_ref: &str,
        _sequence: u64,
        _choice: &crate::routing::Choice,
        _request: &str,
        _status: u16,
    ) {
    }

    /// What the spending limits say about a warm that reads `cached_tokens` from the cache of
    /// `provider`'s `model`, on the sign-in `choice` that its request went out on.
    async fn warm_spend(
        &self,
        _session_ref: &str,
        _choice: &crate::routing::Choice,
        _provider: &str,
        _model: &str,
        _cached_tokens: Option<u64>,
    ) -> crate::runner::spend_check::WarmSpend {
        crate::runner::spend_check::WarmSpend::Go(None)
    }

    /// The warm that [`Self::warm_spend`] placed `hold` for is billed, or didn't go out.
    fn warm_over(&self, _session_ref: &str, _hold: &crate::routing::PlacedHold) {}

    /// [`Self::bill_attempt`] for a warm, on the budget hold placed under `admission_id`.
    async fn bill_warm(
        &self,
        session_ref: &str,
        report: Value,
        run_id: Option<&str>,
        _admission_id: Option<&str>,
    ) {
        self.bill_attempt(session_ref, report, run_id).await;
    }

    /// A cache report about the session (`cache_touch` from a warm, `cache_warm_stopped`),
    /// in the shape the other hosts' auth plugins send it.
    fn warm_report(&self, _session_ref: &str, _report: Value) {}

    /// The session's private folder, where its warming state is saved across a restart.
    fn warm_dir(&self, _session_ref: &str) -> Option<std::path::PathBuf> {
        None
    }

    /// The folder holding every session's private folder, which a start searches for
    /// saved warming state. `None` until the host can answer for its sessions.
    fn warm_root(&self) -> Option<std::path::PathBuf> {
        None
    }

    /// A main-thread request of the session rendered from its plan at `generation` is
    /// being forwarded to the provider now.
    fn forwarded(&self, _session_ref: &str, _generation: u64) {}

    /// A main-thread request of the session's run `run_id` (`None` when the admitted run
    /// named none) is being forwarded to the provider now, whatever plan it was rendered
    /// from. A step of that run the gateway refused earlier was then not the run's last
    /// attempt: Claude Code sent it again.
    fn step_forwarded(&self, _session_ref: &str, _run_id: Option<&str>) {}

    /// A main-thread request of the session rendered under the plan surface `system` and
    /// `tools`, from compaction view `view` (`None` before the session's first view), is
    /// being forwarded now. When its step writes the provider's prompt cache again instead
    /// of reading it, these facts let a reader tell which of them changed.
    async fn sent_causes(
        &self,
        _session_ref: &str,
        _system: &str,
        _tools: &Value,
        _view: Option<u64>,
    ) {
    }

    /// Timing of a request as it passes, without waiting for publication. A provider
    /// refusal has no message id; the host joins it to Claude Code's API-error row.
    fn model_step(
        &self,
        _session_ref: &str,
        _message: Option<&str>,
        _model: &str,
        _timing: crate::bridge::shim_v4::StepTiming,
        _stopped_usage: Option<crate::payer::report::Usage>,
    ) {
    }

    /// What a main-thread response of the session shows while it streams, in order
    /// ([`LiveFrame`]): its start, the text and reasoning the model writes, and its end.
    /// Called as the bytes pass, so it must not wait.
    fn live(&self, _session_ref: &str, _frame: LiveFrame) {}

    async fn answer_check_seen(
        &self,
        _session_ref: &str,
        _run_id: &str,
        _messages: &[Value],
        _rendered: Option<&[Option<String>]>,
    ) -> Option<RequestReach> {
        None
    }

    fn answer_check_reply(
        &self,
        _session_ref: &str,
        _run_id: &str,
        _reply: &str,
        _reach: RequestReach,
    ) {
    }

    /// Whether the session's main-thread requests render from its compaction view: its plan
    /// names a compaction provider. Asked for each request whose render plan is
    /// [`RenderPlan::Render`]; with `false`, the default, the request's messages go out as
    /// Claude Code wrote them.
    async fn compacts(&self, _session_ref: &str) -> bool {
        false
    }

    /// What the session's history knows of a request's messages, each named by Claude
    /// Code's content hash of it ([`crate::claude_code::journal::message_hash`]), in request
    /// order: the entry each one is, or `None` while the session file doesn't hold it yet.
    /// A message identical to an earlier one of the request is the entry its place among
    /// those repeats names, as the session file's request journal names entries. The
    /// history is read afresh at each call, and the gateway asks again while a message is
    /// unknown, for at most [`NEWEST_WAIT`]. `Err` says why the history can't be read.
    async fn known_messages(
        &self,
        _session_ref: &str,
        hashes: &[String],
    ) -> Result<Vec<Option<KnownMessage>>, String> {
        Ok(vec![None; hashes.len()])
    }

    /// For each of a request's messages, named by its hash as in [`Self::known_messages`],
    /// how many blocks each message of the chat has that it holds, when it holds more than
    /// one. A harness move writes user messages in a row as the one message Claude Code
    /// makes of them; the history numbers each.
    async fn moved_pieces(
        &self,
        _session_ref: &str,
        hashes: &[String],
    ) -> Result<Vec<Option<Vec<usize>>>, String> {
        Ok(vec![None; hashes.len()])
    }

    /// The messages Claude Code dropped from its history at `marker` that the session's
    /// view still renders: those after the cut of the view the marker was written for, up
    /// to the marker, oldest first. Each is given as the bytes Claude Code sends that
    /// message in when it isn't a request's last message (no cache marker, and a user or
    /// system message holding one plain text block written as that text), read from the
    /// session file. `Err` says why they can't be given: the runner never asked for that
    /// marker, or the file no longer holds a message.
    async fn marker_messages(
        &self,
        _session_ref: &str,
        _marker: &WrittenMarker,
    ) -> Result<Vec<Vec<u8>>, String> {
        Err("the session writes no compaction markers".to_owned())
    }

    /// Whether Claude Code wrote a compaction boundary in the session's file, read afresh.
    /// A request's first message can start with a marker of Claude Code's own only after
    /// one; before that, text that looks like a marker is the person's. Answers `true`
    /// when it can't tell, so a malformed marker still refuses.
    async fn wrote_boundary(&self, _session_ref: &str) -> bool {
        true
    }

    /// The session's compaction step for one main-thread request, rendered at `at_ms` by
    /// this machine's clock, asked once every message of the request is known: the render
    /// plan, its applied view's render epoch and version (`None` before the provider's
    /// first view), `None` when the session's plan names no compaction provider, or the
    /// code the runner refused the step with, which it has already recorded against the
    /// run. `thinking` is the thinking mode the request sends ([`render::thinking_mode`]).
    async fn compaction_step(
        &self,
        _session_ref: &str,
        _at_ms: u64,
        _thinking: crate::runner::ThinkingMode,
        _account: Option<&str>,
    ) -> Result<Option<StepAnswer>, String> {
        Ok(None)
    }

    /// Apply the session's pending plan change before this later request of its run, when
    /// the request keeps no cached history from the run's earlier requests: `history`
    /// says where a new view changed it, `cache_expired` that the provider's cache is
    /// proven gone (llm-runner §10.2, mid-run apply). `entries` names the request's
    /// messages that are history entries, newest first; the newest the runner has stored
    /// is the step the change applies at. Answers whether the request must be planned
    /// again: a change applied, or the apply failed and may have written the new surface.
    /// Planning again renders whichever surface is durable.
    async fn apply_mid_run(
        &self,
        _session_ref: &str,
        _history: Option<&crate::neutral::session::HistoryChange>,
        _cache_expired: bool,
        _view_version: Option<u64>,
        _entries: &[String],
    ) -> bool {
        false
    }

    /// Ask about the media in this held request, without forwarding it or
    /// recording another model step. The caller must rerender any returned view.
    async fn media_step_ask(&self, _session_ref: &str, _body: &Value) -> Value {
        json!({"media_outcome":"refused", "refused":"shim_unavailable"})
    }

    /// Validated fallback notes for the session's current render.
    async fn media_notes(&self, _session_ref: &str) -> Vec<MediaNote> {
        Vec::new()
    }

    /// A media check stopped this request before forwarding. End only the run
    /// the request was admitted under; attach the failed limit when representable.
    async fn media_step_refused(
        &self,
        _session_ref: &str,
        _run_id: &str,
        _limit: Option<&str>,
    ) -> bool {
        false
    }

    /// The gateway couldn't render the edits view `view_version` makes to part `part` of
    /// entry `mid`. Answers whether the runner now serves that view differently (without
    /// that part's edits, or with no view), so the request is worth rendering again from
    /// the step's new plan.
    async fn render_failed(
        &self,
        _session_ref: &str,
        _view_version: u64,
        _mid: &str,
        _part: &str,
    ) -> bool {
        false
    }

    /// The gateway refused a compaction step of the session itself, for the reason `why`:
    /// its run ends `error` with `code` ([`COMPACTION_UNAVAILABLE`]).
    async fn compaction_refused(&self, _session_ref: &str, _code: &str, _why: &str) {}

    /// What the session's run in progress holds from the model catalog, which says in
    /// which trust period its requests may go out.
    fn run_catalog(&self, _session_ref: &str) -> Held {
        Held::NoCatalogData
    }

    /// Whether a model request built from `held` may go out now.
    async fn check_catalog(&self, _held: &Held) -> Result<(), TrustRefusal> {
        Ok(())
    }

    /// A model request of the session's run was refused by [`Self::check_catalog`]: never
    /// sent, so its run ends `error` with the refusal's code.
    fn catalog_refused(&self, _session_ref: &str, _refusal: TrustRefusal) {}

    /// The signed reasoning the session's signed floor leaves out of every request
    /// (llm-runner §11.1.1) that `sent`, a main-thread request as Claude Code sent it,
    /// carries: the `signature` of each such `thinking` block and the `data` of each such
    /// `redacted_thinking` block ([`request::strip_signed`]). Empty, the default, for a
    /// session without a floor. `Err` says why it can't be told.
    async fn signed_floor(
        &self,
        _session_ref: &str,
        _sent: &Value,
    ) -> Result<std::collections::BTreeSet<String>, String> {
        Ok(Default::default())
    }
}

/// What the gateway is started with.
pub struct GatewayConfig {
    pub upstream: Upstream,
    pub sessions: Arc<dyn GatewaySessions>,
    pub vault: Vault,
}

/// The running gateway. Dropping it stops taking new connections.
pub struct Gateway {
    address: SocketAddr,
    accept: tokio::task::JoinHandle<()>,
    forks: Arc<ForkLane>,
}

impl Gateway {
    /// Listen on a free loopback port.
    pub async fn start(config: GatewayConfig) -> std::io::Result<Self> {
        let state = State::new(
            config.sessions,
            Arc::new(config.vault),
            forward::Sender::new(config.upstream)?,
        );
        // A start resumes warming the sessions that were warming when the module stopped.
        tokio::spawn(state.warm.clone().restore());
        Self::listen(state).await
    }

    /// Listen on a free loopback port and serve each request with `state`.
    async fn listen(state: State) -> std::io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let forks = Arc::new(ForkLane::new(&state));
        let accept = tokio::spawn(accept(listener, Arc::new(state)));
        Ok(Self {
            address,
            accept,
            forks,
        })
    }

    /// The address to give Claude Code as `ANTHROPIC_BASE_URL`.
    pub fn base_url(&self) -> String {
        format!("http://{}", self.address)
    }

    /// What the module asks forks of its sessions through: the requests kept for each
    /// session, and the gateway's own way to the provider.
    pub(crate) fn forks(&self) -> Arc<ForkLane> {
        self.forks.clone()
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

struct State {
    sessions: Arc<dyn GatewaySessions>,
    vault: Arc<Vault>,
    sender: Arc<forward::Sender>,
    /// The main-thread requests forwarded for each session, kept for forks.
    kept: Arc<kept::Kept>,
    /// What keeps the sessions' prompt caches alive between their turns.
    warm: Arc<warm::Warmer>,
    /// Numbers routing reports, which routing tells apart by it.
    sequence: AtomicU64,
    /// The notes the runner keeps for each session's media, as last read.
    notes: KeptNotes,
    /// Whether requests go out with Claude Code's own credential instead of one from the
    /// vault (`pass_through.rs`).
    #[cfg(feature = "test-support")]
    pass_through: bool,
}

impl State {
    fn new(sessions: Arc<dyn GatewaySessions>, vault: Arc<Vault>, sender: forward::Sender) -> Self {
        let sender = Arc::new(sender);
        let kept: Arc<kept::Kept> = Arc::default();
        let warm = warm::Warmer::new(
            sessions.clone(),
            vault.clone(),
            sender.clone(),
            kept.clone(),
        );
        Self {
            sessions,
            vault,
            sender,
            kept,
            warm,
            sequence: AtomicU64::new(0),
            notes: KeptNotes::default(),
            #[cfg(feature = "test-support")]
            pass_through: false,
        }
    }
}

async fn accept(listener: TcpListener, state: Arc<State>) {
    let permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let bodies = ingress::Budget::new();
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(error) => {
                tracing::warn!(target: "claude_code", %error, "the gateway could not accept a connection");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                continue;
            }
        };
        // The listener is bound to loopback; this holds even if that ever changes.
        if !peer.ip().is_loopback() {
            continue;
        }
        let Ok(permit) = permits.clone().acquire_owned().await else {
            return;
        };
        let state = state.clone();
        let bodies = bodies.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let service = hyper::service::service_fn(move |request| {
                let state = state.clone();
                let bodies = bodies.clone();
                async move { Ok::<_, std::convert::Infallible>(handle(state, bodies, request).await) }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .max_buf_size(ingress::READ_BUFFER_BYTES)
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(ingress::HEADER_TIMEOUT)
                .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                .await;
        });
    }
}

async fn handle(
    state: Arc<State>,
    bodies: ingress::Budget,
    request: Request<Incoming>,
) -> Response<GatewayBody> {
    let (parts, body) = request.into_parts();
    #[cfg(feature = "test-support")]
    let authenticated = if state.pass_through {
        pass_through::authenticate(&*state.sessions, &parts.headers)
    } else {
        authenticate(&*state.sessions, &parts.headers)
    };
    #[cfg(not(feature = "test-support"))]
    let authenticated = authenticate(&*state.sessions, &parts.headers);
    let hosted = match authenticated {
        Ok(hosted) => hosted,
        Err(refusal) => return ingress::close(refusal),
    };
    let (result, close) = match bodies.collect(body).await {
        Ok((body, _reservation)) => (
            model_change::serve(&state, &hosted, &parts, body).await,
            false,
        ),
        Err(refusal) => (Err(refusal), true),
    };
    result.unwrap_or_else(|refusal| {
        if refusal.status == StatusCode::BAD_GATEWAY {
            state
                .sessions
                .gateway_bad_gateway(&hosted.session_ref, refusal.unreached);
        }
        if let Some(lost) = refusal.lost_login {
            state.sessions.login_lost(&hosted.session_ref, lost);
        }
        tracing::info!(target: "claude_code", session = %hosted.session_ref,
            status = refusal.status.as_u16(), reason = %refusal.message, "the gateway refused a request");
        #[cfg(test)]
        REFUSED.lock().unwrap_or_else(|p| p.into_inner()).push((
            hosted.session_ref.clone(),
            refusal.status.as_u16(),
            refusal.message.clone(),
        ));
        if close {
            ingress::close(refusal)
        } else {
            refusal.response()
        }
    })
}

/// The hosted session a request comes from, if it carries that session's launch secret.
fn authenticate(
    sessions: &dyn GatewaySessions,
    headers: &HeaderMap,
) -> Result<HostedSession, Refusal> {
    let presented = headers
        .get("x-api-key")
        .map(HeaderValue::as_bytes)
        .or_else(|| {
            headers
                .get("authorization")
                .and_then(|value| value.as_bytes().strip_prefix(b"Bearer "))
        });
    hosted_with_key(sessions, headers, presented)
}

/// The hosted session a request names in its session header, if `presented` is the
/// secret that session's Claude Code was launched with.
fn hosted_with_key(
    sessions: &dyn GatewaySessions,
    headers: &HeaderMap,
    presented: Option<&[u8]>,
) -> Result<HostedSession, Refusal> {
    let claude_session = headers
        .get(SESSION_HEADER)
        .and_then(|value| value.to_str().ok())
        .filter(|id| !id.is_empty())
        .ok_or_else(|| Refusal::unauthorized("the request names no Claude Code session"))?;
    let hosted = sessions
        .session(claude_session)
        .ok_or_else(|| Refusal::unauthorized("the session is not hosted by this module"))?;
    if !presented.is_some_and(|key| hosted.launch_secret.matches(key)) {
        return Err(Refusal::unauthorized(
            "the request does not carry the session's launch key",
        ));
    }
    Ok(hosted)
}

/// How long the gateway spent on each part of one model request before forwarding it, in
/// microseconds. Claude Code has no hook of ours inside its process, so this work is all
/// the time the module adds to a request. It is logged once per forwarded request
/// ([`Spent::log`]), so the live log shows which part grows with the conversation.
#[derive(Default)]
struct Spent {
    /// Decoding the request body as JSON.
    parse: u64,
    /// The main-thread checks and renaming the plan's tools to their plain names.
    names: u64,
    /// Asking the session for the plan to render this request from.
    plan: u64,
    /// Rendering the messages from the session's compaction view ([`compaction::messages`]):
    /// matching each message to its stored entry, and, after Claude Code compacted its
    /// own history at our request (it then sends only what follows its compaction
    /// boundary), putting back the earlier messages the view still keeps. Zero on a
    /// session without a compaction provider.
    view: u64,
    /// The parts of `view`; all zero on a request that wasn't rendered from a view.
    view_parts: compaction::ViewSpent,
    /// Placing the plan's system text, tools, notes and output cap.
    render: u64,
    /// What follows the rendering: telling the session which notes found no place, and
    /// taking out two kinds of text Claude Code adds to a request by itself: the
    /// continuation it writes when a run stops at its output cap
    /// ([`request::strip_held_continuations`]) and its notes about attached images
    /// ([`request::strip_image_notes`]).
    strips: u64,
    /// Asking the session which of the model's signed reasoning blocks no request may
    /// carry any more ([`GatewaySessions::signed_floor`]), and taking those blocks out
    /// ([`request::strip_signed`]).
    floor: u64,
    /// The last check of the request that is about to be sent.
    check: u64,
}

impl Spent {
    /// The time since `mark` in microseconds; `mark` moves to now.
    fn lap(mark: &mut Instant) -> u64 {
        let now = Instant::now();
        let spent = micros(now.duration_since(*mark));
        *mark = now;
        spent
    }

    /// Log the parts, with what the request held: `messages` in the request as Claude
    /// Code sent it, its size and the size sent on, whether it was rendered from a
    /// compaction view, the whole time since the request's body arrived, and the time
    /// spent choosing an account when one was chosen.
    fn log(
        &self,
        hosted: &HostedSession,
        messages: usize,
        bytes: (usize, usize),
        view: bool,
        whole: u64,
        account: Option<u64>,
    ) {
        tracing::info!(target: "claude_code", session = %hosted.session_ref,
            messages, request_bytes = bytes.0, sent_bytes = bytes.1, view,
            whole_us = whole, parse_us = self.parse, names_us = self.names,
            plan_us = self.plan, view_us = self.view, render_us = self.render,
            strips_us = self.strips, floor_us = self.floor, check_us = self.check,
            account_us = ?account,
            view_restore_us = self.view_parts.restore, view_hash_us = self.view_parts.hash,
            view_known_us = self.view_parts.known, view_asks = self.view_parts.asks,
            view_prepare_us = self.view_parts.prepare, view_step_us = self.view_parts.step,
            view_render_us = self.view_parts.render,
            "gateway step");
    }
}

/// `duration` in whole microseconds.
fn micros(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

/// A main-thread step that got no account, or no token for it, still asks the spending
/// limits first: a run paused at a limit, or one that already ended, is answered as that,
/// not as the account refusal.
async fn unleased(
    state: &State,
    hosted: &HostedSession,
    main: Option<credential::MainStep<'_>>,
    refusal: Refusal,
) -> Refusal {
    spend_stop(state, hosted, main).await.unwrap_or(refusal)
}

/// The refusal of a step without an account when a spending limit paused its run, or its
/// run ended.
async fn spend_stop(
    state: &State,
    hosted: &HostedSession,
    main: Option<credential::MainStep<'_>>,
) -> Option<Refusal> {
    let step = main?;
    match state
        .sessions
        .spend_gate(&hosted.session_ref, step.run_id, step.messages_digest, None)
        .await
    {
        spend_gate::Answer::Forward { .. } | spend_gate::Answer::Switched { .. } => None,
        answer => Some(spend_stopped(state, hosted, &answer)),
    }
}

/// The refusal for a step the spending limits stopped. A pause also has the host stop the
/// session's Claude Code, so the run's resume relaunches it on the paused step instead of
/// leaving the old process waiting.
fn spend_stopped(state: &State, hosted: &HostedSession, answer: &spend_gate::Answer) -> Refusal {
    if !matches!(
        answer,
        spend_gate::Answer::Stop | spend_gate::Answer::ModelChangeFailed
    ) {
        state.sessions.spend_paused(&hosted.session_ref);
    }
    Refusal::spend(answer)
}

fn require_run(sessions: &dyn GatewaySessions, session_ref: &str) -> Result<AdmittedRun, Refusal> {
    match sessions.admitted_run(session_ref) {
        Ok(Some(run)) => Ok(run),
        Ok(None) => Err(Refusal::no_live_run()),
        Err(reason) => Err(Refusal::plan_unavailable(&format!(
            "live_run_unavailable: {reason}"
        ))),
    }
}

/// Refuse a run's model request because its catalog data is no longer trusted. Claude Code
/// can send a refused request again, so the run keeps this answer for every later one.
fn untrusted(
    state: &State,
    hosted: &HostedSession,
    run: &AdmittedRun,
    refusal: TrustRefusal,
) -> Refusal {
    tracing::warn!(target: "claude_code", session = %hosted.session_ref, reason = refusal.reason(),
        "a model request was not sent: the model catalog it was built from is not trusted");
    state.sessions.catalog_refused(&hosted.session_ref, refusal);
    let refusal = Refusal::invalid(&format!(
        "the model step was refused ({}): {}",
        cortexkit_role_llm_runner::errors::CATALOG_WITHDRAWN,
        refusal.message()
    ));
    run.refused(&refusal);
    refusal
}

/// Serve one request of the main loop, as [`model_change::serve`] hands it on. `trial`: the
/// request is the first one of a newly picked model, and a refusal of the provider is
/// answered as [`model_change::Step::TrialRefused`], with none of its effects on the run.
#[allow(clippy::too_many_arguments)]
async fn step(
    state: &State,
    hosted: &HostedSession,
    parts: &hyper::http::request::Parts,
    body: Bytes,
    value: Value,
    begun: Instant,
    trial: bool,
) -> Result<Step, Refusal> {
    let mut mark = begun;
    let mut spent = Spent {
        parse: Spent::lap(&mut mark),
        ..Spent::default()
    };
    let run = require_run(&*state.sessions, &hosted.session_ref)?;
    // The spending limits check each main-thread step by its run and by the messages
    // Claude Code sent, hashed before anything is rendered or put in: a resend of the
    // same step hashes the same.
    let messages_digest =
        spend_gate::messages_digest(value.get("messages").unwrap_or(&Value::Null));
    // Claude Code's repairs can change its optional betas and stop offering deferred
    // tools. This is still the main loop, and it must get the original refusal before
    // the gateway checks its tools or runs any more admission work.
    if let Some(response) = run.replay() {
        return Ok(Step::Answered(response));
    }
    if state
        .sessions
        .finish_structured(&hosted.session_ref, &value)
        .await
    {
        return Err(Refusal::not_served("the run ended with submit_result"));
    }
    if request::main_thread(
        parts,
        &value,
        state.sessions.offers_tools(&hosted.session_ref),
    )
    .is_err()
    {
        return Err(hold(
            state,
            hosted,
            HOST_POLICY_REFUSED,
            "the first request offers no plan tools",
        )
        .await);
    }
    // From here on the request holds only what the chat does.
    let cuts = state
        .sessions
        .stop_cuts(&hosted.session_ref, &value)
        .await
        .map_err(|why| Refusal::plan_unavailable(&why))?;
    let (body, value) = if cuts.is_empty() {
        (body, value)
    } else {
        let cut = stopped::without_stops(&body, &cuts).map_err(|error| Refusal::invalid(&error))?;
        let value =
            serde_json::from_slice(&cut).map_err(|error| Refusal::invalid(&error.to_string()))?;
        (Bytes::from(cut), value)
    };
    let model = value
        .get("model")
        .and_then(Value::as_str)
        .ok_or_else(|| Refusal::invalid("the request names no model"))?;
    let request = request::to_model_names(&body).map_err(|error| Refusal::invalid(&error))?;
    spent.names = Spent::lap(&mut mark);
    let plan = state
        .sessions
        .render_plan(
            &hosted.session_ref,
            &MainRequest {
                model,
                body: &request.body,
                sent: &value,
            },
        )
        .await;
    spent.plan = Spent::lap(&mut mark);
    // Rendering waited for Claude Code's request to land in its journal, and landing it can
    // start the run a queued send was waiting for. The step belongs to the run current
    // now, not the one current when the request arrived.
    state
        .sessions
        .hold_before_restart(&hosted.session_ref)
        .await;
    let run = require_run(&*state.sessions, &hosted.session_ref)?;
    let media_run_id = run.media_request_run_id();
    let main_step = media_run_id.map(|run_id| credential::MainStep {
        run_id,
        messages_digest: &messages_digest,
    });
    let mut request_id = uuid::Uuid::new_v4().to_string();
    // Kept only for the tests' record of what each request would have been sent as.
    #[cfg(test)]
    let written = request.body.clone();
    // Whether Claude Code's image notes are already out of the request.
    let mut notes_out = false;
    // The plan generation the request was rendered from, noted as handed over once the
    // request is forwarded.
    let mut handed = None;
    // The plan surface and compaction view the request was rendered under, recorded as
    // its cause facts once it is forwarded.
    let mut causes = None;
    // A live test's gateway sends the request with Claude Code's own credential, read from
    // no vault and chosen by no routing.
    #[cfg(feature = "test-support")]
    let passes_through = state.pass_through;
    #[cfg(not(feature = "test-support"))]
    let passes_through = false;
    // The account a compacted session's request goes out on, chosen before its step, and
    // the time choosing it took.
    let mut early: Option<(credential::Picked, u64)> = None;
    // A request over its model's media limits may ride for a new view once, and is then
    // rendered again under it (`check_media`): `next_plan` is the plan the next render
    // uses, and `media_rode` says the ride was taken.
    let mut next_plan = Some(plan);
    let mut media_rode = false;
    // A later request of a run tests once whether it is a riding point for a pending plan
    // change, and is rendered again under the change when one applied.
    let mut mid_run_tested = false;
    let (sent, answer_check_rendered) = loop {
        let plan = match next_plan.take() {
            Some(plan) => plan,
            None => {
                state
                    .sessions
                    .render_plan(
                        &hosted.session_ref,
                        &MainRequest {
                            model,
                            body: &request.body,
                            sent: &value,
                        },
                    )
                    .await
            }
        };
        // The media limits the request is checked against, and, for a request rendered from
        // its compaction view, the entry each of its messages renders.
        let mut media: Option<(media::Limits, Option<Rendered>)> = None;
        let mut answer_check_rendered = None;
        let sent = match plan {
            RenderPlan::AsWritten => request.body.clone(),
            RenderPlan::Render(rendering) => {
                let mut rendering = *rendering;
                handed = rendering.generation;
                let compacts = state.sessions.compacts(&hosted.session_ref).await;
                // A compacted session's account is chosen before its step, so the step can
                // ride `account_change` when it differs from the previous request's: a later
                // ride would come after the request already lost its cache. Its token is read
                // only once the request is ready to send. A request refused after this leaves
                // its admission unstarted; routing frees it when the run ends, as for any
                // admission whose request didn't go out. A request rendered again after a
                // media ride keeps the account chosen for it.
                if compacts && !passes_through {
                    if early.is_none() {
                        let picked = match credential::pick(
                            &*state.sessions,
                            &state.vault,
                            &hosted.session_ref,
                            model,
                            main_step,
                            &request_id,
                        )
                        .await
                        {
                            Ok(picked) => picked,
                            Err(refusal) => {
                                return Err(unleased(state, hosted, main_step, refusal).await)
                            }
                        };
                        early = Some((picked, Spent::lap(&mut mark)));
                    }
                    rendering.account = early
                        .as_ref()
                        .map(|(picked, _)| picked.account.account_id.clone());
                    if let Some(run_id) = media_run_id {
                        if let Some(cap) = state
                            .sessions
                            .exact_output_limit(&hosted.session_ref, run_id)
                            .map_err(|why| Refusal::plan_unavailable(&why))?
                        {
                            rendering.max_tokens = Some(cap);
                        }
                    }
                }
                // A session whose plan names a compaction provider has its messages rendered
                // from its view first, from the request as Claude Code sent it; the rendering
                // below then places its plan text and output cap, and Claude Code's image notes
                // are already out.
                let compacted = if compacts {
                    compaction::messages(&*state.sessions, hosted, &body, &rendering)
                        .await
                        .map_err(|refused| Refusal::step(&refused))?
                } else {
                    None
                };
                // A step that loses cached history or renders a new view can apply a
                // pending plan change. The runner makes the change durable first; the
                // request is then planned and rendered again, its step riding
                // `surface_change`, so it carries the new system text and tools.
                if let Some(compacted) = compacted.as_ref().filter(|compacted| {
                    compacted.history.is_some()
                        || compacted.cache_expired
                        || compacted.view_version.is_some()
                }) {
                    if !mid_run_tested
                        && state
                            .sessions
                            .apply_mid_run(
                                &hosted.session_ref,
                                compacted.history.as_ref(),
                                compacted.cache_expired,
                                compacted.view_version,
                                &compacted.entries_newest_first,
                            )
                            .await
                    {
                        mid_run_tested = true;
                        continue;
                    }
                }
                if let Some(compacted) = &compacted {
                    spent.view_parts = compacted.spent;
                    if !compacted.missing.is_empty() {
                        state
                            .sessions
                            .notes_missing(&hosted.session_ref, &compacted.missing)
                            .await;
                    }
                    if !compacted.unplaced.is_empty() {
                        // A view drops old calls, and the notes that came with them go too. A
                        // message that is really missing refuses the step above.
                        tracing::debug!(target: "claude_code", session = %hosted.session_ref,
                        calls = compacted.unplaced.len(),
                        "turn notes went with the calls that the compaction view left out");
                    }
                }
                let (input, top) = match &compacted {
                    Some(compacted) => (
                        compacted.body.as_slice(),
                        Rendering {
                            notes: Vec::new(),
                            sends: Vec::new(),
                            answers: Vec::new(),
                            ..rendering.clone()
                        },
                    ),
                    None => (request.body.as_slice(), rendering),
                };
                spent.view = Spent::lap(&mut mark);
                media = top
                    .media_limits
                    .as_deref()
                    .and_then(media::Limits::from_value)
                    .map(|limits| {
                        (
                            limits,
                            compacted.as_ref().map(|compacted| Rendered {
                                mids: compacted.mids.clone(),
                                origins: compacted.origins.clone(),
                                view: compacted.view_version,
                            }),
                        )
                    });
                causes = Some((
                    top.system.clone(),
                    Value::Array(top.tools.clone()),
                    compacted
                        .as_ref()
                        .and_then(|compacted| compacted.view_version),
                ));
                let rendered = render::render(input, &value, &top);
                spent.render = Spent::lap(&mut mark);
                match rendered {
                    Ok(rendered) => {
                        if let Some((written, sent)) = rendered.thinking_budget {
                            state.sessions.thinking_budget_lowered(
                                &hosted.session_ref,
                                written,
                                sent,
                            );
                        }
                        if !rendered.missing.is_empty() {
                            state
                                .sessions
                                .notes_missing(&hosted.session_ref, &rendered.missing)
                                .await;
                        }
                        if !rendered.unplaced.is_empty() {
                            tracing::warn!(target: "claude_code", session = %hosted.session_ref,
                            calls = ?rendered.unplaced,
                            "sends that rode tool results were left out of a request: it doesn't carry those calls' results, or can't tell which answer holds them");
                        }
                        notes_out = compacted.is_some();
                        answer_check_rendered = compacted.map(|compacted| compacted.mids);
                        rendered.body
                    }
                    Err(render::Unrendered::PlanText(why)) => {
                        #[cfg(test)]
                        HELD.lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .push((hosted.session_ref.clone(), request.body.clone()));
                        return Err(hold(state, hosted, render::PLAN_TEXT_MISSING, &why).await);
                    }
                    Err(render::Unrendered::Malformed(why)) => return Err(Refusal::invalid(&why)),
                }
            }
            RenderPlan::Unavailable(why) => return Err(Refusal::plan_unavailable(&why)),
            RenderPlan::Held(why) => {
                #[cfg(test)]
                HELD.lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .push((hosted.session_ref.clone(), request.body.clone()));
                return Err(hold(state, hosted, render::PLAN_TEXT_MISSING, &why).await);
            }
            RenderPlan::HeldForTools(why) => {
                #[cfg(test)]
                HELD.lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .push((hosted.session_ref.clone(), request.body.clone()));
                return Err(hold(state, hosted, TOOLS_MISMATCH, &why).await);
            }
            RenderPlan::HeldForSelection { reason, why } => {
                #[cfg(test)]
                HELD.lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .push((hosted.session_ref.clone(), request.body.clone()));
                return Err(hold(state, hosted, reason, &why).await);
            }
            RenderPlan::HeldAtStepLimit(why) => {
                #[cfg(test)]
                HELD.lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .push((hosted.session_ref.clone(), request.body.clone()));
                return Err(hold(state, hosted, MAX_STEPS_REACHED, &why).await);
            }
            RenderPlan::HeldAtOutputCap(why) => {
                #[cfg(test)]
                HELD.lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .push((hosted.session_ref.clone(), request.body.clone()));
                return Err(hold(state, hosted, OUTPUT_LIMIT_REACHED, &why).await);
            }
        };
        // Taken out last, from the request as rendered: the rendering finds blocks by their
        // position in the request Claude Code sent. A request rendered from its compaction view
        // had them taken out before its view was applied.
        let sent = if hosted.continuations_out && !notes_out {
            request::strip_held_continuations(&sent).map_err(|error| Refusal::invalid(&error))?
        } else {
            sent
        };
        let sent = if hosted.resume_continuations_out && !notes_out {
            let merged =
                request::proven_resume_merges(state.sessions.as_ref(), &hosted.session_ref, &sent)
                    .await
                    .map_err(|error| Refusal::invalid(&error))?;
            request::strip_resume_continuations(&sent, &merged)
                .map_err(|error| Refusal::invalid(&error))?
        } else {
            sent
        };
        let sent = match &hosted.image_notes {
            Some(notes) if !notes_out => request::strip_image_notes(&sent, notes)
                .map_err(|error| Refusal::invalid(&error))?,
            _ => sent,
        };
        spent.strips = Spent::lap(&mut mark);
        // The signed reasoning the session's signed floor retires goes the same way, by its
        // own bytes wherever the rendering left its block. A request rendered from the view's
        // plan already left it out.
        let sent = match notes_out {
            false => {
                let retired = state
                    .sessions
                    .signed_floor(&hosted.session_ref, &value)
                    .await
                    .map_err(|why| Refusal::plan_unavailable(&why))?;
                request::strip_signed(&sent, &retired).map_err(|error| Refusal::invalid(&error))?
            }
            true => sent,
        };
        spent.floor = Spent::lap(&mut mark);
        let candidates = request::submit_interrupt_candidates(&value);
        let sent = if candidates.is_empty() {
            sent
        } else {
            let counted = state
                .sessions
                .committed_submits(&hosted.session_ref, &candidates)
                .await;
            request::strip_submit_interrupts(sent, &counted)
                .map_err(|error| Refusal::invalid(&error))?
        };
        let (sent, stated) = effort_change::state(
            &sent,
            &state.sessions.stated_efforts(&hosted.session_ref),
            effort_of(&value).as_deref(),
        )
        .map_err(|error| Refusal::invalid(&format!("{error:?}")))?;
        if let Some(change) = stated {
            state.sessions.effort_stated(&hosted.session_ref, change);
        }
        outbound::check(&sent).map_err(|error| Refusal::invalid(&error))?;
        spent.check = Spent::lap(&mut mark);
        let Some((limits, rendered)) = media else {
            break (sent, answer_check_rendered);
        };
        match check_media(
            state,
            hosted,
            &body[..],
            sent,
            &limits,
            rendered,
            &mut media_rode,
            media_run_id,
        )
        .await?
        {
            Checked::Send(sent) => break (sent, answer_check_rendered),
            Checked::Rerender => continue,
        }
    };
    #[cfg(test)]
    FORWARDED.lock().unwrap_or_else(|p| p.into_inner()).push((
        hosted.session_ref.clone(),
        written,
        sent.clone(),
    ));

    let path = parts
        .uri
        .path_and_query()
        .map_or("/v1/messages", |path| path.as_str());
    let mut outbound = Bytes::from(sent);
    let messages = value
        .get("messages")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    let sizes = (body.len(), outbound.len());
    let started_at_ms = step_now_ms();
    let answer_check_seen =
        if let (Some(run_id), Some(messages)) = (media_run_id, value["messages"].as_array()) {
            state
                .sessions
                .answer_check_seen(
                    &hosted.session_ref,
                    run_id,
                    messages,
                    answer_check_rendered.as_deref(),
                )
                .await
                .map(|reach| (run_id.to_owned(), reach))
        } else {
            None
        };
    // The plan generation and cause facts this request went out under are recorded only
    // once it is about to be handed to the provider: a request refused before that (no
    // account, a vault that can't answer, headers that can't be built) never went out,
    // so it must not show as the session's newest step.
    let record_handoff = || async {
        state
            .sessions
            .step_forwarded(&hosted.session_ref, media_run_id);
        if let Some(generation) = handed {
            state.sessions.forwarded(&hosted.session_ref, generation);
        }
        if let Some((system, tools, view)) = &causes {
            state
                .sessions
                .sent_causes(&hosted.session_ref, system, tools, *view)
                .await;
        }
    };
    // A live test's gateway sends the request with Claude Code's own credential, read from
    // no vault and chosen by no routing; the checks above have run all the same.
    #[cfg(feature = "test-support")]
    if passes_through {
        let run = require_run(&*state.sessions, &hosted.session_ref)?;
        let cleared = forward::clear(
            &*state.sessions,
            &state.sessions.run_catalog(&hosted.session_ref),
        )
        .await
        .map_err(|refusal| untrusted(state, hosted, &run, refusal))?;
        spent.log(
            hosted,
            messages,
            sizes,
            notes_out,
            micros(begun.elapsed()),
            None,
        );
        record_handoff().await;
        let response = pass_through::send(cleared, state, hosted, parts, path, outbound).await?;
        return respond(
            state,
            hosted,
            response,
            request.offered,
            None,
            None,
            model,
            started_at_ms,
            answer_check_seen,
        )
        .map(Step::Answered);
    }
    let picked_after_rendering = early.is_none();
    let (picked, picked_us) = match early {
        Some(early) => early,
        None => match credential::pick(
            &*state.sessions,
            &state.vault,
            &hosted.session_ref,
            model,
            main_step,
            &request_id,
        )
        .await
        {
            Ok(picked) => (picked, 0),
            Err(refusal) => return Err(unleased(state, hosted, main_step, refusal).await),
        },
    };
    // Without compaction the account is picked after rendering. Its admission can
    // freeze or lower the cap on this very request, without rewriting the prompt.
    if picked_after_rendering && causes.is_some() {
        outbound = with_account_cap(state, hosted, media_run_id, outbound)?;
    }
    let mut chosen = match picked.lease(&state.vault).await {
        Ok(chosen) => chosen,
        Err(refusal) => return Err(unleased(state, hosted, main_step, refusal).await),
    };
    // The last check before the request goes out, on the account that sends it: a step
    // the spending limits pause or whose run already ended is neither sent nor billed.
    let mut step_token =
        spend_cleared(state, hosted, main_step, &mut chosen, &mut request_id).await?;
    let account = picked_us + Spent::lap(&mut mark);
    spent.log(
        hosted,
        messages,
        (sizes.0, outbound.len()),
        notes_out,
        micros(begun.elapsed()),
        Some(account),
    );
    let sent_at_ms = step_now_ms();
    let mut sending = None;
    let mut renewed = false;
    let held = state.sessions.run_catalog(&hosted.session_ref);
    // Only the run's own requests carry its temperature. The request that is kept for a
    // question about the chat goes without it.
    let temperature = match media_run_id.filter(|_| causes.is_some()) {
        Some(run_id) => state
            .sessions
            .run_temperature(&hosted.session_ref, run_id)
            .map_err(|why| Refusal::plan_unavailable(&why))?,
        None => None,
    };
    // The accounts that refused this request at their usage limit.
    let mut refused_by = Vec::new();
    // Whether the next send starts the request, rather than repeats it on a renewed token.
    let mut starts = true;
    let (response, now, model_started_at_ms, limited) = loop {
        // Rendering, admission and leasing may have waited while the run ended.
        let current = require_run(&*state.sessions, &hosted.session_ref)?;
        if let Some(response) = run.same_as(&current).then(|| run.replay()).flatten() {
            return Ok(Step::Answered(response));
        }
        let headers =
            forward::upstream_headers(&parts.headers, &chosen.lease.token, &chosen.lease.upstream)?;
        let cleared = forward::clear(&*state.sessions, &held)
            .await
            .map_err(|refusal| untrusted(state, hosted, &run, refusal))?;
        // A restart doesn't wait for a request that itself waits for an account or a limit. So
        // it can have begun meanwhile, and would cut the answer.
        state
            .sessions
            .hold_before_restart(&hosted.session_ref)
            .await;
        if sending.is_none() {
            record_handoff().await;
        }
        if starts {
            starts = false;
            state.sessions.provider_request_started(&hosted.session_ref);
        }
        if sending.is_none() {
            sending = Some(state.kept.sending(
                |kept| state.sessions.hosts(kept),
                &hosted.session_ref,
                sent_at_ms,
            ));
        }
        let model_started_at_ms = step_now_ms();
        let waiting = payer::Waiting::new(
            &state.sessions,
            hosted,
            &chosen,
            model,
            main_step.map(|step| step.run_id),
            step_token.as_deref(),
        );
        let sent = state
            .sender
            .send(
                cleared,
                &chosen.lease.upstream,
                path,
                headers,
                match temperature {
                    Some(temperature) => with_temperature(&outbound, temperature)?,
                    None => outbound.clone(),
                },
                forward::Wait {
                    since: begun.into(),
                    streamed: value["stream"] == true,
                    progress: waiting.progress(),
                },
            )
            .await;
        let mut response =
            sent?.map(|body| body.map_err(|e| -> BoxError { e.into() }).boxed_unsync());
        waiting.answered();
        let received_at = std::time::SystemTime::now();
        vault_upstream::remove_reflected_headers(response.headers_mut(), &chosen.lease);
        let status = response.status().as_u16();
        // Only a 401 (`authentication_error`) says the subscription token is bad. A 403
        // (`permission_error`) refuses the request, not the token, and reporting it would
        // make the vault refresh a token that is fine: Anthropic rotates the refresh token
        // on every exchange, so needless refreshes put the login at risk. A company
        // gateway's 401 or 403 refuses a gateway key, not a subscription token: it is
        // reported to routing (below), never through the vault's refresh.
        if status == 401 && !chosen.lease.upstream.gateway() {
            state.vault.report_auth_failure(&chosen.lease, status).await;
        }
        // A token the provider refused may already have been replaced in the vault; the
        // request is sent once more with a newer token, never again with the same one.
        if status == 401
            && !renewed
            && !chosen.lease.upstream.gateway()
            && !state.sessions.decision_in_force(&hosted.session_ref)
        {
            renewed = true;
            let fresh = state.vault.lease(&chosen.lease.account, true).await;
            // A vault that can't be asked now says nothing about the sign-in, so Claude Code is
            // told to ask again, not that the account was refused.
            let newer = match &fresh {
                Ok(lease) => lease.record_version > chosen.lease.record_version,
                Err(refusal) => refusal.retry,
            };
            if newer {
                payer::answered(
                    &state.sessions,
                    hosted,
                    &chosen,
                    model,
                    &response,
                    main_step.map(|step| step.run_id),
                    step_token.as_deref(),
                )
                .refused();
                chosen.lease = fresh?;
                continue;
            }
        }
        let limit = (status == 429 && chosen.by.routed())
            .then(|| {
                credential::rate_limited(&chosen.lease.account, response.headers(), received_at)
            })
            .flatten();
        let refused_choice = limit.as_ref().map(|limit| &limit.account).or_else(|| {
            if matches!(status, 401 | 429) && state.sessions.decision_in_force(&hosted.session_ref)
            {
                chosen.lease.account.routing.as_ref()
            } else {
                None
            }
        });
        let Some(refused_choice) = refused_choice else {
            break (response, received_at, model_started_at_ms, None);
        };
        // The account's usage limit is reached. Nothing of a reply has reached Claude Code,
        // so routing may continue the run and this same request goes out again. Dropping
        // the attempt sends its billing row, also when Claude Code gives up meanwhile.
        let attempt = payer::answered(
            &state.sessions,
            hosted,
            &chosen,
            model,
            &response,
            main_step.map(|step| step.run_id),
            step_token.as_deref(),
        );
        if matches!(status, 401 | 429) && state.sessions.decision_in_force(&hosted.session_ref) {
            state.sessions.decision_login_refused(
                &hosted.session_ref,
                state.sequence.fetch_add(1, Ordering::Relaxed) + 1,
                refused_choice,
                &request_id,
                status,
            );
        }
        refused_by.push(refused_choice.clone());
        log_answer(
            hosted,
            &chosen,
            response.status(),
            asked_wait_secs(&chosen, status, response.headers(), received_at),
        );
        let next = after_limit(LimitedAttempt {
            state,
            hosted,
            model,
            main: main_step,
            refused_by: &refused_by,
            limit,
            request_id: &request_id,
            started_at_ms: model_started_at_ms,
            observed_at_ms: credential::millis(received_at),
            response,
        })
        .await?;
        let (next_id, next) = match next {
            AfterLimit::Again { request_id, chosen } => (request_id, chosen),
            AfterLimit::Ended(response) => {
                break (response, received_at, model_started_at_ms, Some(attempt))
            }
        };
        attempt.refused();
        request_id = next_id;
        chosen = *next;
        renewed = false;
        starts = true;
        if causes.is_some() {
            outbound = with_account_cap(state, hosted, media_run_id, outbound)?;
        }
        step_token = spend_cleared(state, hosted, main_step, &mut chosen, &mut request_id).await?;
    };
    let limit_reported = limited.is_some();
    // Kept once the provider has answered it, as sent: a fork of the session may be based
    // on it, with the reply that comes back for it.
    let sending = sending.expect("the provider answered a registered send");
    let answering = sending.answering();
    let kept = sending.keep(
        kept::KeptRequest::new(
            outbound.clone(),
            &parts.headers,
            path,
            model,
            sent_at_ms,
            chosen.lease.account.clone(),
        )
        .with_generation(handed)
        .with_catalog(held)
        .with_upstream(&parts.headers, &chosen.lease.upstream),
    );

    let status = response.status();
    // The new model's first answer keeps the run on it, before anything of the answer
    // reaches a reader.
    if trial && status.is_success() {
        state.sessions.trial_answered(&hosted.session_ref).await;
    }
    let attempt = limited.unwrap_or_else(|| {
        payer::answered(
            &state.sessions,
            hosted,
            &chosen,
            model,
            &response,
            main_step.map(|step| step.run_id),
            step_token.as_deref(),
        )
    });
    // A 400's body is read for the provider's words on a length refusal; a 401 or 403 from
    // a company gateway for its code. A 413's body can also identify a media refusal.
    // Other responses stream through unread.
    let (response, provider_code, too_long, media, replay) = if status == StatusCode::BAD_REQUEST
        || crate::neutral::media_refusal::observes_status(status.as_u16())
    {
        let refusal = refused::limit_refusal(response).await?;
        (
            refusal.response,
            None,
            refusal.length,
            refusal.media,
            refusal.replay,
        )
    } else {
        let (response, provider_code) =
            vault_upstream::auth_response(response, &chosen.lease).await;
        (response, provider_code, None, None, None)
    };
    let retry_after_secs = asked_wait_secs(&chosen, status.as_u16(), response.headers(), now);
    if !limit_reported {
        log_answer(hosted, &chosen, status, retry_after_secs);
    }
    let told = model_change::Told {
        run,
        status,
        replay,
        too_long,
        media: media.map(|media| (media.message, media.over)),
        retry_after_secs,
        backoff_at_ms: (status == StatusCode::TOO_MANY_REQUESTS)
            .then(|| credential::backoff_at_ms(now, retry_after_secs)),
    };
    let refused_trial = if trial && !status.is_success() {
        Some(Box::new(told))
    } else {
        told.tell(state, hosted);
        None
    };
    if chosen.by.routed() && !limit_reported {
        let sequence = state.sequence.fetch_add(1, Ordering::Relaxed) + 1;
        let sessions = state.sessions.clone();
        let session_ref = hosted.session_ref.clone();
        if chosen.lease.upstream.gateway() && matches!(status.as_u16(), 401 | 403) {
            let refusal = gateway_auth_refusal(&chosen, status, provider_code, &request_id);
            // Deliver before the response can end the run and release its admission.
            sessions
                .gateway_credential_refused(&session_ref, sequence, refusal)
                .await;
        // Only a proved account limit is reported, above. Claude can retry a plain 429; the
        // relay observes it only if the run ends on that attempt.
        } else if let Some(mut report) =
            credential::report(&chosen.lease.account, status.as_u16(), response.headers())
        {
            report["request_id"] = json!(request_id);
            report["started_at_ms"] = json!(model_started_at_ms);
            tokio::spawn(async move {
                sessions
                    .route_account(
                        &session_ref,
                        json!({"op": "report", "sequence": sequence, "report": report}),
                    )
                    .await;
            });
        }
    }
    if let Some(told) = refused_trial {
        attempt.refused();
        return Ok(Step::TrialRefused(response, told));
    }
    respond(
        state,
        hosted,
        response,
        request.offered,
        Some(attempt),
        Some((kept, answering)),
        model,
        started_at_ms,
        answer_check_seen,
    )
    .map(Step::Answered)
}

/// How long an answer to a request on `chosen` asks to wait before the next try.
fn asked_wait_secs(
    chosen: &credential::Chosen,
    status: u16,
    headers: &HeaderMap,
    at: std::time::SystemTime,
) -> Option<f64> {
    if chosen.lease.upstream.gateway() {
        credential::gateway_retry_wait_secs(status, headers, at)
    } else {
        credential::retry_wait_secs(status, headers, at)
    }
}

/// A request the provider refused at the usage limit of the account routing chose.
struct LimitedAttempt<'a> {
    state: &'a State,
    hosted: &'a HostedSession,
    model: &'a str,
    main: Option<credential::MainStep<'a>>,
    /// The accounts that refused this request so far, this one included.
    refused_by: &'a [crate::routing::Choice],
    limit: Option<RateLimited>,
    request_id: &'a str,
    started_at_ms: u64,
    observed_at_ms: u64,
    response: Response<GatewayBody>,
}

enum AfterLimit {
    /// Send the request again on this account, reported under this id.
    Again {
        request_id: String,
        chosen: Box<credential::Chosen>,
    },
    /// No account to go on with: the provider's own refusal answers Claude Code.
    Ended(Response<GatewayBody>),
}

/// Report the limit, and ask routing which account the run goes on with. The question is
/// held while routing says to wait. Boxed, because it is awaited inside the already large
/// future of [`serve`].
fn after_limit<'a>(
    attempt: LimitedAttempt<'a>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<AfterLimit, Refusal>> + Send + 'a>> {
    Box::pin(async move {
        let LimitedAttempt {
            state,
            hosted,
            model,
            main,
            refused_by,
            limit,
            request_id,
            started_at_ms,
            observed_at_ms,
            response,
        } = attempt;
        if let Some(limit) = limit {
            let sequence = state.sequence.fetch_add(1, Ordering::Relaxed) + 1;
            state
                .sessions
                .rate_limited_for(
                    &hosted.session_ref,
                    sequence,
                    limit,
                    request_id,
                    started_at_ms,
                    observed_at_ms,
                )
                .await;
        }
        // Read now, because the provider may close its connection during a long wait.
        let response = refused::limit_refusal(response).await?.response;
        let next_id = uuid::Uuid::new_v4().to_string();
        let next = state
            .sessions
            .account_after_limit(
                &hosted.session_ref,
                "anthropic",
                model,
                LimitedRequest {
                    for_run: false,
                    request_id: &next_id,
                    refused: refused_by,
                    main: main.map(|step| (step.run_id, step.messages_digest)),
                },
            )
            .await;
        let Some(choice) = next else {
            // Routing may have answered with a spending limit, which pauses the run.
            return match spend_stop(state, hosted, main).await {
                Some(stopped) => Err(stopped),
                None => Ok(AfterLimit::Ended(response)),
            };
        };
        match credential::renewed(&state.vault, choice).await {
            Ok(chosen) => Ok(AfterLimit::Again {
                request_id: next_id,
                chosen: Box::new(chosen),
            }),
            Err(refusal) => Err(unleased(state, hosted, main, refusal).await),
        }
    })
}

/// `outbound` with the output cap routing resolved for the account it goes out on, the rest
/// of it unchanged. An admission can lower the cap after the request was rendered.
fn with_account_cap(
    state: &State,
    hosted: &HostedSession,
    run_id: Option<&str>,
    outbound: Bytes,
) -> Result<Bytes, Refusal> {
    let Some(run_id) = run_id else {
        return Ok(outbound);
    };
    let Some(cap) = state
        .sessions
        .exact_output_limit(&hosted.session_ref, run_id)
        .map_err(|why| Refusal::plan_unavailable(&why))?
    else {
        return Ok(outbound);
    };
    let capped = render::set_output_cap(&outbound, cap)
        .map_err(|error| Refusal::invalid(&format!("could not set the output cap: {error:?}")))?;
    if let Some((written, sent)) = capped.thinking {
        state
            .sessions
            .thinking_budget_lowered(&hosted.session_ref, written, sent);
    }
    Ok(Bytes::from(capped.body))
}

/// `outbound` with `temperature`, unless its model thinks before it answers.
fn with_temperature(outbound: &Bytes, temperature: f64) -> Result<Bytes, Refusal> {
    let set = render::set_temperature(outbound, temperature)
        .map_err(|error| Refusal::invalid(&format!("could not set the temperature: {error:?}")))?;
    Ok(set.map_or_else(|| outbound.clone(), Bytes::from))
}

/// The spending limits' step token for sending on `chosen`, or the refusal when they pause
/// the step or its run already ended.
async fn spend_cleared(
    state: &State,
    hosted: &HostedSession,
    main: Option<credential::MainStep<'_>>,
    chosen: &mut credential::Chosen,
    request_id: &mut String,
) -> Result<Option<String>, Refusal> {
    let Some(step) = main else {
        return Ok(None);
    };
    match state
        .sessions
        .spend_gate(
            &hosted.session_ref,
            step.run_id,
            step.messages_digest,
            Some(chosen.lease.account.credential_id.as_str()),
        )
        .await
    {
        spend_gate::Answer::Forward { step_token } => Ok(step_token),
        spend_gate::Answer::Switched {
            step_token,
            selection,
        } => {
            if chosen.lease.account.credential_id != selection.choice.credential_id {
                *chosen = match credential::renewed(&state.vault, selection.choice).await {
                    Ok(chosen) => chosen,
                    Err(refusal) => return Err(unleased(state, hosted, main, refusal).await),
                };
            }
            *request_id = selection.admission_id;
            Ok(step_token)
        }
        answer => Err(spend_stopped(state, hosted, &answer)),
    }
}

fn gateway_auth_refusal(
    chosen: &credential::Chosen,
    status: StatusCode,
    provider_code: Option<String>,
    request_id: &str,
) -> crate::routing::GatewayCredentialRefused {
    crate::routing::GatewayCredentialRefused {
        request_id: request_id.to_owned(),
        account: chosen
            .lease
            .account
            .routing
            .clone()
            .unwrap_or_else(|| crate::routing::Choice {
                account_id: chosen.lease.account.account_id.clone(),
                credential_id: chosen.lease.account.credential_id.clone(),
                paid_credits: false,
                method: None,
                provider: None,
            }),
        status: if status == StatusCode::UNAUTHORIZED {
            crate::routing::GatewayAuthRefusal::Unauthorized
        } else {
            crate::routing::GatewayAuthRefusal::Forbidden
        },
        provider_code,
    }
}

/// The provider's `response` as Claude Code gets it: streamed through with the tool calls
/// renamed to Claude Code's names (`offered` holds the plan's), and the session told of
/// each call, each finished answer and each live frame as it passes. The reply to a kept
/// request (`kept`) is kept beside it once it ends.
#[allow(clippy::too_many_arguments)]
fn respond<B>(
    state: &State,
    hosted: &HostedSession,
    response: Response<B>,
    offered: std::collections::BTreeSet<String>,
    attempt: Option<Arc<payer::Attempt>>,
    kept: Option<(Arc<kept::KeptRequest>, crate::kept_requests::Answering)>,
    model: &str,
    started_at_ms: u64,
    answer_check_seen: Option<(String, RequestReach)>,
) -> Result<Response<GatewayBody>, Refusal>
where
    B: hyper::body::Body<Data = Bytes> + Unpin + Send + 'static,
    B::Error: Into<BoxError>,
{
    use crate::bridge::shim_v4::{StepEnding, StepTiming};
    let status = response.status();
    let encoded = response
        .headers()
        .get("content-encoding")
        .is_some_and(|coding| coding.as_bytes() != b"identity");
    if status == StatusCode::OK && encoded {
        return Err(Refusal::upstream(
            "the provider's response came compressed, so its tool calls can't be renamed",
        ));
    }
    let content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|kind| kind.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let headers = forward::response_headers(response.headers());
    let sessions = state.sessions.clone();
    let session_ref = hosted.session_ref.clone();
    let (calls_to, calls_of) = (state.sessions.clone(), hosted.session_ref.clone());
    let (steps_to, steps_of) = (state.sessions.clone(), hosted.session_ref.clone());
    let (live_to, live_of) = (state.sessions.clone(), hosted.session_ref.clone());
    let (finished_model, completed_model) = (model.to_owned(), model.to_owned());
    // A finished answer to a kept request is the session's newest cache touch: warming
    // resends that request until the session's next one.
    let (kept, answering) = kept.unzip();
    let (warm, warm_from) = (state.warm.clone(), kept.clone());
    let tee = stream::Tee::new(
        response.into_body(),
        status.as_u16(),
        &content_type,
        Arc::new(offered),
        payer::on_finish(
            attempt.clone(),
            Box::new(move |outcome| {
                let _answering = answering;
                if !outcome.complete {
                    sessions.model_step(
                        &session_ref,
                        outcome.message_id.as_deref(),
                        &finished_model,
                        StepTiming {
                            started_at_ms,
                            finished_at_ms: step_now_ms(),
                            ending: if outcome.status >= 400 {
                                StepEnding::Failed
                            } else {
                                StepEnding::Interrupted
                            },
                        },
                        Some(outcome.usage.payer_usage()),
                    );
                }
                sessions.response_finished(&session_ref, &outcome);
            }),
        ),
    )
    .with_calls(Box::new(move |message, tool_use, name| {
        calls_to.tool_block(&calls_of, message, tool_use, name)
    }))
    .with_completed(payer::on_completed(
        attempt.clone(),
        Box::new(move |message, blocks, usage| {
            if let Some((run, reach)) = &answer_check_seen {
                steps_to.answer_check_reply(&steps_of, run, message, reach.clone());
            }
            steps_to.model_step(
                &steps_of,
                Some(message),
                &completed_model,
                StepTiming {
                    started_at_ms,
                    finished_at_ms: step_now_ms(),
                    ending: StepEnding::Completed,
                },
                None,
            );
            steps_to.response_complete(&steps_of, message, blocks);
            steps_to.response_usage(&steps_of, message, usage);
            if let Some(request) = &warm_from {
                warm.real(&steps_of, request.clone(), usage);
            }
        }),
    ))
    .with_live(payer::on_live(
        attempt,
        Box::new(move |frame| live_to.live(&live_of, frame)),
    ));
    let tee = match kept {
        Some(kept) => tee.with_kept(kept),
        None => tee,
    };
    let mut answer = Response::new(UnsyncBoxBody::new(tee));
    *answer.status_mut() = status;
    *answer.headers_mut() = headers;
    Ok(answer)
}

fn step_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// What becomes of a rendered request after its media check ([`check_media`]).
enum Checked {
    /// Forward these bytes.
    Send(Vec<u8>),
    /// The runner applied a new compaction view for it: render the request again.
    Rerender,
}

/// The entries and stored places of a rendered request's messages: for a request rendered
/// from its compaction view, the entry each message renders (`mids`) and where its media
/// come from in the stored message (`origins`), under applied view `view`.
pub(super) struct Rendered {
    mids: Vec<Option<String>>,
    origins: Vec<media::MediaOrigin>,
    view: Option<u64>,
}

/// The notes the runner keeps for a session's media (`media_notes`), as the gateway last
/// read them, by session reference, with the applied view they were read under. They are
/// read again when the view changes, and after a last resort records new ones.
#[derive(Default)]
struct KeptNotes(std::sync::Mutex<std::collections::HashMap<String, NotesAt>>);

/// A session's notes and the applied view they were read under.
type NotesAt = (Option<u64>, Arc<Vec<Value>>);

/// At most this many sessions' notes are kept; past it the kept notes are dropped and read
/// again as each session needs them.
const KEPT_NOTES: usize = 256;

impl KeptNotes {
    async fn of(
        &self,
        sessions: &dyn GatewaySessions,
        session_ref: &str,
        view: Option<u64>,
    ) -> Arc<Vec<Value>> {
        let kept = self
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .filter(|(at, _)| *at == view)
            .map(|(_, notes)| notes.clone());
        if let Some(notes) = kept {
            return notes;
        }
        let notes: Vec<Value> = sessions
            .media_notes(session_ref)
            .await
            .into_iter()
            .filter_map(|note| serde_json::to_value(note).ok())
            .collect();
        let notes = Arc::new(notes);
        let mut kept = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if kept.len() >= KEPT_NOTES {
            kept.clear();
        }
        kept.insert(session_ref.to_owned(), (view, notes.clone()));
        notes
    }

    fn forget(&self, session_ref: &str) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
    }
}

/// Checks `sent`, a request ready to forward, against its session's media limits
/// ([`media`]). The images an earlier last resort replaced go out as their notes first, as
/// they did then. A request under every limit goes out as it is and asks nothing. One over
/// a stated limit first asks the runner once for a new compaction view that leaves out
/// older media (`rode` records whether it has); a view the runner applied has the request
/// rendered again. Still over, or over only an
/// item's own limit, it asks for the runner's last resort and sends each item the runner
/// names as its note, measured again as it goes out. A request the last resort can't bring
/// under its limits is refused `media_too_large`, and its run ends, naming the request-wide
/// limit it breaks when there is one.
///
/// `rendered` names the entry and stored place of each of the request's messages when it
/// was rendered from its compaction view; otherwise its messages are Claude Code's own,
/// named from `written`, the body as Claude Code sent it, only when needed.
#[allow(clippy::too_many_arguments)]
async fn check_media(
    state: &State,
    hosted: &HostedSession,
    written: &[u8],
    sent: Vec<u8>,
    limits: &media::Limits,
    rendered: Option<Rendered>,
    rode: &mut bool,
    run_id: Option<&str>,
) -> Result<Checked, Refusal> {
    let (mut mids, origins, view) = match rendered {
        Some(Rendered {
            mids,
            origins,
            view,
        }) => (Some(mids), Some(origins), view),
        None => (None, None, None),
    };
    let kept = state
        .notes
        .of(state.sessions.as_ref(), &hosted.session_ref, view)
        .await;
    let sent = if kept.is_empty() {
        sent
    } else {
        let found =
            media::find(&sent, limits, origins.as_deref()).map_err(|why| Refusal::invalid(&why))?;
        if mids.is_none() {
            mids = Some(written_mids(state, hosted, written, &sent).await);
        }
        let named = mids.as_deref().unwrap_or_default();
        found
            .with_notes(&sent, named, &kept, true)
            .map_err(|why| Refusal::invalid(&why))?
    };
    let found =
        media::find(&sent, limits, origins.as_deref()).map_err(|why| Refusal::invalid(&why))?;
    let over = found.over(limits, sent.len() as u64);
    if over.is_empty() && !found.item_over() {
        return Ok(Checked::Send(sent));
    }
    let mids = match mids {
        Some(mids) => mids,
        None => written_mids(state, hosted, written, &sent).await,
    };
    let limit = over.first().and_then(|over| over["limit"].as_str());
    let mut ask = json!({
        "ask": "media_over_limit",
        "media_over": over,
        "inventory": found.inventory(&sent, &mids),
        "request_bytes": sent.len(),
        "at_ms": step_now_ms(),
    });
    let unanswered =
        || Refusal::plan_unavailable("the runner didn't answer the request's media ask");
    if !over.is_empty() && !*rode {
        *rode = true;
        let answer = state
            .sessions
            .media_step_ask(&hosted.session_ref, &ask)
            .await;
        match answer["media_outcome"].as_str() {
            Some("view") => return Ok(Checked::Rerender),
            // The compaction provider brought no view, and the last resort follows.
            Some("nothing") => {}
            Some("refused") => {
                return Err(media_refused(state, hosted, run_id, &answer, limit).await)
            }
            _ => return Err(unanswered()),
        }
    }
    if *rode {
        ask["phase"] = json!("fallback");
    }
    let answer = state
        .sessions
        .media_step_ask(&hosted.session_ref, &ask)
        .await;
    match answer["media_outcome"].as_str() {
        Some("replace") => {
            let rows = answer["media_replacements"]
                .as_array()
                .ok_or_else(unanswered)?;
            // The runner keeps the notes it chose: the next request reads them again.
            state.notes.forget(&hosted.session_ref);
            let noted = found
                .with_notes(&sent, &mids, rows, false)
                .map_err(|why| Refusal::invalid(&why))?;
            // The notes must bring the request under every limit, measured as it goes
            // out; a request still over one is refused, never sent.
            let after = media::find(&noted, limits, None).map_err(|why| Refusal::invalid(&why))?;
            let still = after.over(limits, noted.len() as u64);
            if !still.is_empty() || after.item_over() {
                let still = still.first().and_then(|over| over["limit"].as_str());
                let refused = json!({"refused": "media_too_large"});
                return Err(media_refused(state, hosted, run_id, &refused, still).await);
            }
            Ok(Checked::Send(noted))
        }
        Some("refused") => Err(media_refused(state, hosted, run_id, &answer, limit).await),
        _ => Err(unanswered()),
    }
}

/// The entry of each message of `sent`, from the body as Claude Code wrote it
/// (`written`), whose messages the session's history knows by Claude Code's hash of each.
/// A message the history doesn't know is `None`, and so is every message when the two
/// bodies don't hold the same number of messages.
async fn written_mids(
    state: &State,
    hosted: &HostedSession,
    written: &[u8],
    sent: &[u8],
) -> Vec<Option<String>> {
    let count = |body: &[u8]| {
        serde_json::from_slice::<Value>(body)
            .ok()
            .and_then(|value| value["messages"].as_array().cloned())
    };
    let (Some(messages), Some(rendered)) = (count(written), count(sent)) else {
        return Vec::new();
    };
    if messages.len() != rendered.len() {
        return vec![None; rendered.len()];
    }
    let hashes: Vec<String> = messages
        .iter()
        .map(crate::claude_code::journal::message_hash)
        .collect();
    match state
        .sessions
        .known_messages(&hosted.session_ref, &hashes)
        .await
    {
        Ok(known) => known
            .into_iter()
            .map(|known| known.map(|known| known.mid))
            .collect(),
        Err(_) => vec![None; rendered.len()],
    }
}

/// A pre-forward media stop never sends the rejected request. Claude Code can
/// resend after receiving the HTTP error, but this refusal is recorded only
/// against the run that admitted the rejected request.
async fn media_refused(
    state: &State,
    hosted: &HostedSession,
    run_id: Option<&str>,
    answer: &Value,
    limit: Option<&str>,
) -> Refusal {
    if answer["refused"] != "media_too_large" {
        return Refusal::plan_unavailable("the runner couldn't answer the request's media ask");
    }
    tracing::warn!(target: "claude_code", session = %hosted.session_ref, ?limit,
        "a model step was refused: its media can't be brought under the model's limits");
    if let Some(run_id) = run_id {
        state
            .sessions
            .media_step_refused(&hosted.session_ref, run_id, limit)
            .await;
    }
    let failed = limit.map_or("a media limit".to_owned(), |limit| {
        format!("the model's {limit} limit")
    });
    Refusal::new(
        StatusCode::BAD_REQUEST,
        "invalid_request_error",
        &format!("the model step was refused (media_too_large): the request breaks {failed}"),
        false,
    )
}

/// Hold a request that can't be rendered from the session's plan, or doesn't carry its
/// run's model and effort (`why` says how, and `reason` is its code): it is never
/// forwarded, and the module tries to stop the session's running turn. The refusal is
/// sent after [`HELD_FOR`]; if the stop failed, Claude Code can receive it and resend.
async fn hold(state: &State, hosted: &HostedSession, reason: &str, why: &str) -> Refusal {
    tracing::warn!(target: "claude_code", session = %hosted.session_ref, code = reason, reason = %why,
        "a request was held, never forwarded; its turn is stopped");
    state.sessions.held(&hosted.session_ref, reason).await;
    tokio::time::sleep(HELD_FOR).await;
    Refusal::not_served(&format!("the request was held: {why}"))
}

/// Log who chose the account, why, and the provider's status, without identifying the
/// account. Log the parsed retry delay rather than the provider's header text.
fn log_answer(
    hosted: &HostedSession,
    chosen: &credential::Chosen,
    status: StatusCode,
    retry_after_secs: Option<f64>,
) {
    let (chosen_by, why) = chosen.by.log_fields();
    if status.is_success() {
        tracing::info!(target: "claude_code", session = %hosted.session_ref,
            chosen_by, why, status = status.as_u16(), "gateway request");
        return;
    }
    tracing::warn!(target: "claude_code", session = %hosted.session_ref,
        chosen_by, why, status = status.as_u16(), retry_after_secs = ?retry_after_secs, "gateway request");
}

/// A request the gateway answers itself, with an Anthropic-shaped error Claude Code
/// shows as the request's failure.
#[derive(Debug)]
struct Refusal {
    status: StatusCode,
    /// The Anthropic error type Claude Code reads.
    kind: &'static str,
    message: String,
    /// When false, ask Claude Code not to retry with `x-should-retry: false`.
    /// Claude Code 2.1.332 can still resend some requests, including refused HTTP 400s.
    retry: bool,
    unreached: Option<Unreached>,
    lost_login: Option<LostLogin>,
    /// The provider got some of the request, or all of it, and may have worked on it.
    sent: bool,
}

/// Why a request found no connection to the provider.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Unreached {
    NoConnection,
    /// The certificate's fault, or the proxy's.
    Fault(crate::runner::connection::Fault),
}

impl Refusal {
    fn new(status: StatusCode, kind: &'static str, message: &str, retry: bool) -> Self {
        Self {
            status,
            kind,
            message: message.to_owned(),
            retry,
            unreached: None,
            lost_login: None,
            sent: false,
        }
    }

    fn unauthorized(message: &str) -> Self {
        Self::new(
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            message,
            false,
        )
    }

    fn no_live_run() -> Self {
        Self::new(
            StatusCode::FORBIDDEN,
            "permission_error",
            "no_live_run: the session has no admitted live run",
            false,
        )
    }

    /// A request the gateway doesn't serve, including requests outside the main thread.
    fn not_served(message: &str) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            message,
            false,
        )
    }

    fn invalid(message: &str) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            message,
            false,
        )
    }

    /// A compaction step that was refused, by the runner or by the gateway: the message
    /// names its code and says why. If every attempt is refused, the run ends with that
    /// code once Claude Code ends the turn.
    fn step(refused: &compaction::Refused) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            &format!(
                "the model step was refused ({}): {}",
                refused.code, refused.why
            ),
            false,
        )
    }

    fn too_large() -> Self {
        Self::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "request_too_large",
            &format!(
                "the request body is larger than {} bytes",
                ingress::MAX_REQUEST_BODY
            ),
            false,
        )
    }

    /// The spending limits stopped the step: `Pause` pauses the run at a limit, `Unchecked`
    /// until the limits can be checked again, `Stop` says the run already ended. Claude Code must not retry it; the runner resumes a
    /// paused run itself.
    fn spend(answer: &spend_gate::Answer) -> Self {
        let message = match answer {
            spend_gate::Answer::ModelChangeFailed => {
                return Self::new(
                    StatusCode::CONFLICT,
                    "model_change_failed",
                    "the previous model is in effect again",
                    false,
                );
            }
            spend_gate::Answer::Stop => "run_ended: the run has ended",
            spend_gate::Answer::Unchecked => {
                "spend_check: the run is paused until spending limits can be checked"
            }
            _ => "spend_limit: the run is paused at a spending limit",
        };
        Self::new(StatusCode::FORBIDDEN, "permission_error", message, false)
    }

    /// No account could be used for a reason that waiting won't fix.
    fn credential(message: &str) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            message,
            false,
        )
    }

    /// The vault gives the request's login out no more.
    fn lost_login(lost: LostLogin) -> Self {
        Self {
            lost_login: Some(lost),
            ..Self::credential(&lost.run_error().message)
        }
    }

    /// The vault couldn't be reached; Claude Code may try again after its backoff.
    fn vault_unavailable(message: &str) -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "overloaded_error",
            message,
            true,
        )
    }

    /// The session's plan couldn't be read to render the request; Claude Code may try
    /// again after its backoff.
    fn plan_unavailable(message: &str) -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "overloaded_error",
            message,
            true,
        )
    }

    fn upstream(message: &str) -> Self {
        Self::new(StatusCode::BAD_GATEWAY, "api_error", message, true)
    }

    fn upstream_timeout() -> Self {
        Self::new(
            StatusCode::GATEWAY_TIMEOUT,
            "api_error",
            "the provider sent no response headers in time",
            true,
        )
    }

    /// What the refusal means for a run whose newly picked model it kept from being asked.
    fn run_error(&self) -> cortexkit_role_llm_runner::run::RunError {
        match self.lost_login {
            Some(lost) => lost.run_error(),
            None => crate::runner::read::provider_status_error(
                self.status.as_u16(),
                self.message.clone(),
                Some(self.kind.to_owned()),
                None,
            ),
        }
    }

    fn body(&self) -> Bytes {
        let body = json!({"type": "error", "error": {"type": self.kind,
            "message": format!("{OWN_REFUSAL}{}", self.message)}});
        Bytes::from(body.to_string())
    }

    fn response(&self) -> Response<GatewayBody> {
        let mut response = Response::new(
            Full::new(self.body())
                .map_err(|never| match never {})
                .boxed_unsync(),
        );
        *response.status_mut() = self.status;
        response
            .headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        if !self.retry {
            response
                .headers_mut()
                .insert("x-should-retry", HeaderValue::from_static("false"));
        }
        response
    }
}
