//! Runner account relay, authorized by the manifest's routing/v1 runner declaration.
//! Each account request gets a typed [`Admission`]: only a missing router or a turn
//! outside a run leaves account selection to the host. A refusal, a hold or a router that
//! can't answer never does, since an account the host picked itself would bypass
//! routing's decision and routing would never hear of it.
use crate::management::SessionScope;
use async_trait::async_trait;
use cortexkit_role_routing::refusals::{retry_class, RetryClass};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

pub(crate) mod account_release;
use cortexkit_role_llm_runner::pool_reset::PoolReset;
mod admissions;
mod budget;
mod card_questions;
pub use budget::VERDICT_WAIT;
pub(crate) use budget::{BudgetAnswer, LateVerdict, Placement};
pub(crate) use card_questions::Denied as CardQuestionDenied;
mod continuation;
pub(crate) use continuation::Continuation;
mod forks;
pub use forks::{ForkAccountEvent, ForkAdmitted};
pub(crate) use forks::{ForkAccountRequest, ForkAdmission};
pub(crate) mod limits_word;
mod live;
pub use limits_word::BudgetCatalog;
mod model_retirement;
pub(crate) use model_retirement::OPENCODE_GO;
pub(crate) mod outbox;
mod plan_block;
pub(crate) mod prepaid;
pub(crate) mod request_reports;
mod runless;
mod spend_reask;
use spend_reask::call_account;
pub(crate) use spend_reask::{Reasked, ReaskedChoice};
#[cfg(any(test, feature = "test-seams"))]
pub mod tests;

pub(crate) use plan_block::PlanBlock;

pub(crate) use outbox::ParkedSink;
use outbox::{Next, Pushed};

pub(crate) const TIMEOUT: Duration = Duration::from_secs(2);

/// Per-run account reuse is on because anthropic-auth 2.19.0 and later switch logins
/// only by asking `continue` or removing the old login from `candidates`.
/// Rolling back to anthropic-auth 2.18.0 or earlier requires a Thalamus build with
/// reuse off: those releases stop reporting to routing if given the login they just retried.
pub(super) const ACCOUNT_REUSE: bool = true;

/// Why a request the module held for an account got none: its run ended, its client went
/// away, or the module stopped before routing had room for it or answered at all.
pub(crate) const CAPACITY_WAIT_ENDED: &str =
    "the request's run ended while it waited for an account from routing";

/// Routing's code for "no account can be chosen right now", which the llm-runner contract
/// (§12.1) also gives a request routing didn't answer: an unopenable route, a refusal by
/// the daemon before routing read the request, the relay's own reply wait running out,
/// an unreadable answer, or the module failing to read its own admission records.
pub(crate) const SELECTION_UNAVAILABLE: &str = "account_selection_unavailable";
/// Routing's word that it can't answer anything yet, while it starts or loads a new model list.
const NOT_READY: &str = "routing_not_ready";

/// The shortest and longest wait between two asks while routing doesn't answer a run
/// that holds no account yet. The wait starts at the shortest and doubles on each ask
/// that again goes unanswered.
pub(crate) const SELECTION_RETRY_FIRST_MS: u64 = 1_000;
const SELECTION_RETRY_MAX_MS: u64 = 30_000;

/// The longest single sleep towards a time by the wall clock. A sleep stands still while the
/// computer sleeps, so a long wait goes in pieces and looks at the clock after each.
pub(crate) const WALL_CLOCK_LOOK_MS: u64 = 60_000;

/// How much sooner than the auth plugin's own deadline the relay stops waiting for
/// routing, so its answer (a refusal to wait on) reaches the plugin before the plugin
/// gives up on the ask and reads it as no answer.
const PLUGIN_REPLY_MARGIN: Duration = Duration::from_millis(300);

/// How long the relay waits for routing when an auth plugin has `plugin_deadline_ms`
/// milliseconds for its ask. Reserve [`PLUGIN_REPLY_MARGIN`] to return the answer,
/// without waiting longer than [`TIMEOUT`]. A plugin that names no deadline gets
/// [`TIMEOUT`].
pub(crate) fn plugin_reply_wait(plugin_deadline_ms: Option<u64>) -> Duration {
    match plugin_deadline_ms {
        Some(ms) => Duration::from_millis(ms)
            .saturating_sub(PLUGIN_REPLY_MARGIN)
            .min(TIMEOUT),
        None => TIMEOUT,
    }
}
const WARM_HINT_WAIT: Duration = Duration::from_millis(300);

/// Members of an account question that an older router refuses. A question that is asked again
/// under the same admission id has the same ones: routing refuses another question under it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Extras {
    head_turn: bool,
    service_tier: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    no_card: bool,
}
const PRIOR_OBSERVATION_WAIT: Duration = Duration::from_millis(200);

/// How many of the outbox's oldest observations the relay holds in memory
/// ([`outbox::Outbox`]). The outbox itself has no bound: while routing is away it keeps
/// every observation, and the ones past this many wait in the store alone until the ones
/// held are sent.
const QUEUE_CAPACITY: usize = 128;

/// What a refusal the daemon issued in front of routing means for an observation. The
/// daemon refused before routing's handler saw the observation, so routing never said
/// it won't take it: no daemon refusal deletes a row. Only routing's own refusal
/// ([`CallFailure::Refused`]) does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DaemonRefusal {
    /// Routing is away: the row waits, and routing's module is discovered again before
    /// the row is sent again, since routing may come back reinstalled or renamed.
    Away,
    /// A refusal no wait changes, such as a permission the runner lacks. Every row would
    /// be refused the same way, so each is parked and kept, and health names it.
    Park,
}

/// Classifies daemon refusals for the relay: an unscoped `route.open` to routing's
/// management surface, followed by one request on that route.
///
/// | Code | When the daemon returns it | Class |
/// |---|---|---|
/// | `module_reloading` | routing is draining for a reload, at the open or on the route | away |
/// | `module_warming` | routing is configured but not ready | away |
/// | `target_unavailable` | routing isn't connected, registered or providing the role, the supervisor isn't live, or the daemon's route capacity is full | away |
/// | `unknown_module` | no module of that id is registered or supervised | away |
/// | `module_removed` | that module id was removed | away |
/// | `module_timeout` | routing's bind timed out or answered late, or the daemon has stopped opening routes to it for a short while after repeated timeouts | away |
/// | `route_limit` | the daemon's route channels are exhausted | away |
/// | `duplicate_module_id` | a replacement of routing is taking its slot | away |
/// | `forwarding_error` | the daemon couldn't build or relay the route | away |
/// | `module_no_protocol` | routing is configured to speak no subc protocol | away |
/// | `unknown_channel`, `stale_route_epoch` | the route ended or went stale | away |
/// | `backend_error` | the daemon's own backend failed | away |
/// | `scope_not_synced`, `scope_changed`, `session_address_unavailable`, `bind_busy` | a scoped open, or routing's bind, isn't ready yet | away |
/// | `route_busy` | routing's route already had as many requests in flight as the daemon allows on one route, and the subc client's own retries didn't get one through | away |
/// | `bad_consumer_identity` | the runner's launch identity matched no supervised launch | park |
/// | `op_not_allowed` | routing hasn't granted the `route.bind` control op | park |
/// | `capability_forbidden` | a capability rule forbids this module from calling routing | park |
/// | `admission_facts_not_permitted`, `admission_facts_target_not_allowed` | the open's admission facts aren't allowed | park |
/// | `scope_not_carrier`, `scope_bind_proof_required`, `scope_bind_proof_mismatch` | the opener may not carry the scope | park |
/// | `invalid_request`, `invalid_project_root` | the daemon refused the open as malformed: the same open for every row | park |
/// | `frame_too_large` | routing's reply was too large to deliver, and would be again | park |
/// | any other code, such as one routing's bind refuses with | | away |
///
/// Codes the daemon only gives other operations (scope sync, operator prompts) or
/// other kinds of route (flow or agent-run scoped) can't reach this call, and would be
/// away like any other unknown code.
fn daemon_refusal(code: &str) -> DaemonRefusal {
    match code {
        "bad_consumer_identity"
        | "op_not_allowed"
        | "capability_forbidden"
        | "admission_facts_not_permitted"
        | "admission_facts_target_not_allowed"
        | "scope_not_carrier"
        | "scope_bind_proof_required"
        | "scope_bind_proof_mismatch"
        | "invalid_request"
        | "invalid_project_root"
        | "frame_too_large" => DaemonRefusal::Park,
        // The away codes of the table above, and every code it doesn't name.
        _ => DaemonRefusal::Away,
    }
}

/// How long sending pauses after routing first turns out to be away, before the same
/// observation is sent again. Each further away answer doubles the pause, up to
/// [`AWAY_BACKOFF_MAX`], so a restart that takes a while costs one try every few seconds
/// rather than one per observation.
const AWAY_BACKOFF_FIRST: Duration = Duration::from_millis(250);
const AWAY_BACKOFF_MAX: Duration = Duration::from_secs(4);

/// The outbox size above which observations are sent paced, one every 10 ms.
const PACE_ABOVE: u64 = 1_000;

/// The longest a module's stop waits for the observations not yet sent to routing
/// ([`Relay::drain`]). The stop takes it from its own budget and never adds to that
/// budget.
pub const DRAIN_BUDGET: Duration = Duration::from_secs(5);

/// How long after a transient provider failure that named no retry time routing is asked
/// to keep the account off new admissions: routing's own default for such a failure, so
/// the runner asks for neither more nor less than routing would assume.
const TRANSIENT_BACKOFF_DEFAULT_MS: u64 = 5_000;

/// The sign-in methods, in routing's `auth_method` spelling as `route.account_for`
/// answers it, whose credential a provider's authentication refusal condemns for every
/// use, so routing hears `credential_refused`. Only an API key qualifies: a pooled key is
/// a vault API key too, and routing names it `apikey` like any other. A subscription
/// sign-in (`oauth`, `chatgpt`, `antigravity`) refused the same way only needs signing
/// in again: routing's contract (§9.3) has the runner pause for that and tell routing
/// nothing, since blocking the account would take it from every runner for no reason.
const REFUSABLE_METHODS: &[&str] = &["apikey"];

#[async_trait]
pub trait Provider: Send + Sync {
    async fn call(&self, module: &str, method: &str, params: Value) -> Result<Value, CallFailure>;
    /// Ask under the durable run's delivery authority. Providers without scoped
    /// transport must not issue an unscoped call on its behalf.
    async fn call_scoped(
        &self,
        _scope: &SessionScope,
        _module: &str,
        _method: &str,
        _params: Value,
    ) -> Result<Value, CallFailure> {
        Err(CallFailure::Unreachable)
    }
    /// Where a scoped call refused for its scope's epoch learns the live one. Without it,
    /// such a call stays refused.
    fn scope_epochs(&self) -> Option<Arc<crate::scope_epochs::ScopeEpochs>> {
        None
    }
    /// The routing module to ask, or why there is none to ask.
    async fn discover(&self) -> Result<String, Undiscovered>;
    /// Discover the budget owner separately from routing. Requests to either remote
    /// use the run's scoped connection, or the shared connection for unscoped runs.
    async fn discover_budget(&self) -> Result<String, CallFailure> {
        Err(CallFailure::Unreachable)
    }
    async fn budget_catalog(&self) -> BudgetCatalog {
        BudgetCatalog::Unknown
    }
    async fn watch_budget_catalog(&self, _updates: &tokio::sync::mpsc::Sender<()>) {}
    fn set_spend_check_waits(&self, _enabled: bool) {}
    /// Whether this transport can name the wait to Routing. A provider without
    /// wire negotiation leaves the choice to the relay's switch.
    fn names_spend_check_waits(&self) -> bool {
        true
    }
    fn set_spending_unsettled(&self, _enabled: bool) {}
    /// Ask about an account on a route that may tell the caller not to spend yet.
    async fn call_account(
        &self,
        scope: Option<&SessionScope>,
        module: &str,
        params: Value,
        _can_wait: bool,
    ) -> Result<Value, CallFailure> {
        match scope {
            Some(scope) => {
                self.call_scoped(scope, module, "route.account_for", params)
                    .await
            }
            None => self.call(module, "route.account_for", params).await,
        }
    }
    /// Whether the running module `module` lists `capability` now. The budget owner lists
    /// its optional capabilities beside `budget/v1` in the daemon's catalog, so they are
    /// looked up there, as the owner is, before every question that needs one.
    async fn lists_capability(
        &self,
        _module: &str,
        _capability: &str,
    ) -> Result<bool, CallFailure> {
        Ok(false)
    }
    /// The optional groups routing's `role.describe` says it reads, including names
    /// this build does not know. `None` means not read yet or a failed read: do not
    /// send optional members on that evidence.
    fn capabilities(&self, _module: &str) -> Option<BTreeSet<String>> {
        None
    }

    /// An already known capability snapshot, without starting a background read.
    fn cached_capabilities(&self, _module: &str) -> Option<BTreeSet<String>> {
        None
    }
    /// The routing module and its current capability snapshot, starting a background
    /// read if needed. A `None` snapshot means not yet read or failed, so optional
    /// members must be omitted unless a subsequent read establishes support.
    async fn target(&self) -> Result<(String, Option<BTreeSet<String>>), Undiscovered> {
        let module = self.discover().await?;
        let capabilities = self.capabilities(&module);
        Ok((module, capabilities))
    }
    /// Wait only for a capability read already in flight. Return `None` immediately
    /// if no read is pending, or when it fails; the caller bounds this wait.
    async fn wait_capabilities(&self, module: &str) -> Option<BTreeSet<String>> {
        self.capabilities(module)
    }

    /// Only a declaration from the current connection can establish card support.
    async fn card_capabilities(&self, module: &str) -> Option<BTreeSet<String>> {
        self.wait_capabilities(module).await
    }

    #[cfg(test)]
    async fn before_recording_admission(&self) {}
}

async fn call(
    provider: &dyn Provider,
    scope: Option<&SessionScope>,
    module: &str,
    method: &str,
    params: Value,
) -> Result<Value, CallFailure> {
    let Some(scope) = scope else {
        return provider.call(module, method, params).await;
    };
    let Some(epochs) = provider.scope_epochs() else {
        return provider.call_scoped(scope, module, method, params).await;
    };
    let refused = |failure: &CallFailure| *failure == CallFailure::ScopeEnded;
    epochs
        .open(Some(scope), refused, |live| {
            let params = params.clone();
            async move {
                let scope = live.as_ref().unwrap_or(scope);
                provider.call_scoped(scope, module, method, params).await
            }
        })
        .await
}

/// Why no routing module could be asked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Undiscovered {
    /// No module provides routing to this one, so nothing chooses its accounts.
    NoRouter,
    /// The daemon couldn't be reached or couldn't name one routing module. A router may
    /// well be installed, so this is no reason for a host to choose for itself.
    Unavailable,
}

/// Why a call to routing brought back no result.
#[derive(Clone, Debug, PartialEq)]
pub enum CallFailure {
    /// Routing itself refused the call: the refusal's body, with its `code` and
    /// `detail`.
    Refused(Value),
    /// The daemon refused the call before routing's handler saw it (see
    /// [`daemon_refusal`]): the refusal's body, with its `code` and `detail`.
    Daemon(Value),
    /// No answer came back: the connection failed or dropped, the daemon couldn't be
    /// reached or named no module to take the call, or the runner has no launch identity
    /// to call with.
    Unreachable,
    /// No connection could be opened under the call's session scope: the daemon carries
    /// no route for that scope any more (a provider's child session freed after its run).
    ScopeUnavailable,
    /// The daemon refused to open the call's route because its scope's epoch isn't live, so
    /// nothing was sent.
    ScopeEnded,
    /// An answer came back but couldn't be read as a result.
    Unreadable,
}

impl CallFailure {
    /// What an account request makes of a failed call. Only routing's own refusal is a
    /// refusal: it weighed the request and its code decides what the run does. A refusal
    /// by the daemon (routing reloading, warming, not connected, and every other code
    /// [`daemon_refusal`] lists) means routing never saw the request, so it is `Away`
    /// with the daemon's code, and reads like a router that didn't answer: a plugin is
    /// told of no refusal and no run ends on it. A call that got no readable answer is
    /// a refusal with no code, which the caller reads as unavailable too.
    fn into_account_error(self) -> AccountForError {
        match self {
            // It weighed nothing yet, so this is no refusal of the request.
            Self::Refused(body) if body["code"] == NOT_READY => AccountForError::Away {
                code: NOT_READY.to_owned(),
                retry_ms: not_ready_delay(&body["detail"]),
            },
            Self::Refused(body) => AccountForError::Refused(body),
            Self::Daemon(body) => AccountForError::Away {
                code: body["code"].as_str().unwrap_or("unknown").to_owned(),
                retry_ms: None,
            },
            Self::Unreachable | Self::ScopeUnavailable | Self::ScopeEnded | Self::Unreadable => {
                AccountForError::Refused(Value::Null)
            }
        }
    }
}

/// Run-error detail reserved for a 502 the Claude Code gateway generated after a failed
/// connection.
pub const UPSTREAM_UNREACHABLE: &str = "thalamus.claude_code.upstream_unreachable";

/// An account routing admitted: routing's account id and the vault credential that
/// serves it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]

pub struct Choice {
    pub account_id: String,
    pub credential_id: String,
    /// Routing expects this choice to charge beyond the plan. Unmarked is unknown.
    #[serde(
        default,
        deserialize_with = "read_paid_credits",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub paid_credits: bool,
    /// Routing's `auth_method` spelling for how this credential signs in. Absent
    /// means unknown, never a company gateway.
    pub method: Option<String>,
    /// The provider id in routing's answer: a gateway's own id, not what it serves.
    pub provider: Option<String>,
}

pub(crate) fn read_paid_credits<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<bool, D::Error> {
    use serde::Deserialize;
    Ok(Value::deserialize(input)? == true)
}

impl Choice {
    /// Whether both name the same account, signed in with the same credential.
    pub fn same_login(&self, other: &Self) -> bool {
        self.account_id == other.account_id && self.credential_id == other.credential_id
    }

    pub(crate) fn paid_by_use(&self) -> bool {
        self.paid_credits || is_paid_by_use(self.method.as_deref())
    }

    pub(crate) fn plugin_choice(&self, repeats_paid_credits: bool) -> Value {
        let mut reply = json!({"account_id": self.account_id, "credential_id": self.credential_id});
        if repeats_paid_credits && self.paid_credits {
            reply["paid_credits"] = Value::Bool(true);
        }
        reply
    }
}

/// Must be present in `cortexkit-role-routing`'s auth-method table. A company
/// gateway matches a harness's provider limit by what it serves, so its own provider
/// id is never listed in that limit.
pub const GATEWAY_METHOD: &str = "gateway";

/// The sign-ins to a subscription, whose requests don't count toward a spending limit.
const SUBSCRIPTIONS: &[&str] = &["oauth", "chatgpt", "antigravity"];

/// Whether a request on a sign-in of the kind `method` is paid by use. A kind that routing
/// couldn't tell, or that this version doesn't know, counts as paid: a limit that is asked
/// about in vain costs nothing, and one that isn't asked about can be passed unseen.
fn is_paid_by_use(method: Option<&str>) -> bool {
    !method.is_some_and(|method| SUBSCRIPTIONS.contains(&method))
}

pub fn usable_provider_code(code: &str) -> bool {
    (1..=64).contains(&code.len())
        && code
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b))
}

fn matches_account_answer(answer: &Value, id: &str, decision_id: Option<&str>) -> bool {
    answer["admission"]["id"].as_str() == Some(id)
        && decision_id.is_none_or(|id| answer["reason"]["decision_id"].as_str() == Some(id))
}

/// Where a reset time came from, in routing's own words (`resets_at_source`). Routing
/// takes a provider's stated reset as the end of the block, but a time worked out from a
/// relative delay only as a hint for when to try again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResetSource {
    /// The provider stated the reset in a response header.
    Header,
    /// The provider stated an absolute reset in its refusal's body.
    Body,
    /// Worked out from a relative delay, such as a `retry-after` header.
    RetryAfter,
}

impl ResetSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Header => "header",
            Self::Body => "body",
            Self::RetryAfter => "retry_after",
        }
    }
}

/// A proved account limit on a 429 that the host's gateway received. It produces
/// `account_limit_exhausted`, not the short timed backoff used for a plain 429. Auth
/// plugins report limits through their separate JSON report shape.
#[derive(Clone, Debug, PartialEq)]
pub struct RateLimited {
    /// The account the refused request went out on.
    pub account: Choice,
    /// The subscription window the refusal names, in routing's names (`five_hour`,
    /// `seven_day`); none when it names no window routing knows, which means the whole
    /// account.
    pub limit_window: Option<&'static str>,
    /// The provider's quota pool the refusal names, by routing's exact pool id (such as
    /// `gemini-weekly`), when the account has several and the refusal names one; none
    /// blocks the whole window.
    pub pool: Option<String>,
    /// When the limit lifts, in Unix milliseconds, with where that time came from.
    pub resets_at: Option<(u64, ResetSource)>,
    /// The refusal's rate-limit headers, names lowercased, values as received.
    pub headers: BTreeMap<String, String>,
}

/// An authentication refusal observed on a company gateway credential, never on a
/// subscription. The admission must name both this account and the gateway auth method.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GatewayCredentialRefused {
    pub request_id: String,
    pub account: Choice,
    pub status: GatewayAuthRefusal,
    /// The provider's structured code, never its free-form error message.
    pub provider_code: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GatewayAuthRefusal {
    Unauthorized,
    Forbidden,
}

/// What routing's answer lets a host do for one model request. Only `NoRouter` and
/// `NoRun` leave the account to the host's own choice. Every other outcome means routing
/// is in charge of the request's account, so a host that can't use what routing said
/// must not send on an account of its own instead.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admission {
    /// Routing chose this account.
    Chosen(Choice),
    /// Routing holds the conversation on a blocked account: wait `retry_after_ms`, then
    /// ask again. `account` is the account routing admitted earlier for the same run,
    /// provider and model, which the hold is on; none when the run has no such admission.
    Hold {
        retry_after_ms: u64,
        account: Option<Choice>,
    },
    /// Routing refused, with its refusal code.
    Refused(String),
    /// Routing was asked but gave no usable answer: why, for logs and messages.
    Unavailable(&'static str),
    /// No routing module chooses accounts here, or routing has account selection off.
    NoRouter,
    /// The session has no active run, or its run ended while routing answered.
    NoRun,
}

impl Admission {
    pub fn credential_id(&self) -> Option<&str> {
        match self {
            Self::Chosen(choice)
            | Self::Hold {
                account: Some(choice),
                ..
            } => Some(&choice.credential_id),
            _ => None,
        }
    }

    /// The admission in the relay shape the auth plugins read: the chosen account, or
    /// the account a hold is on with how long to wait, and null for everything else. A
    /// plugin given null and nothing else keeps its own choice; a refusal travels beside
    /// it, only to a plugin that asked for one ([`Selection::refusal`]).
    pub(crate) fn choice(&self) -> Value {
        self.plugin_choice(false)
    }

    pub(crate) fn plugin_choice(&self, repeats_paid_credits: bool) -> Value {
        match self {
            Admission::Chosen(account) => account.plugin_choice(repeats_paid_credits),
            Admission::Hold {
                retry_after_ms,
                account: Some(account),
            } => {
                let mut reply = account.plugin_choice(repeats_paid_credits);
                reply["hold"] = json!({"retry_after_ms": retry_after_ms});
                reply
            }
            _ => Value::Null,
        }
    }
}

/// How a run ended, as its terminal record says once it has committed: the run's state,
/// its stored error (the runner contract's `RunError`) and when the runner recorded the
/// end, in Unix milliseconds. The store hands it to [`Relay::run_ended`].
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct RunEnd {
    pub state: String,
    pub error: Option<Value>,
    pub ended_at_ms: Option<u64>,
}

impl RunEnd {
    /// An auth plugin may not have recognized ChatGPT's usage-limit body. If the host
    /// kept it on the run error, routing can still use the provider's evidence to keep
    /// the account off new admissions before releasing the run's admission.
    fn chatgpt_limit(&self) -> Option<Value> {
        let error = self.error.as_ref()?;
        if self.state != "error" || !crate::runner::read::is_chatgpt_usage_limit(error) {
            return None;
        }
        let mut fields = json!({});
        if let Some(window) = error["limit_window"].as_str() {
            fields["limit_window"] = json!(window);
        }
        if let Some(reset) = error["resets_at_ms"].as_u64() {
            fields["resets_at_ms"] = json!(reset);
            fields["resets_at_source"] = json!(ResetSource::Body.as_str());
        }
        Some(fields)
    }

    /// Until when routing should keep the run's account off new admissions, when the run
    /// ended on a transient provider failure; `None` for a failure known to have no HTTP
    /// answer, or for any other ending. Only structured error fields are read, never the
    /// message, which can quote anything. For other transient provider failures the run's
    /// `ended_at` supplies the clock time.
    fn backoff_until(&self) -> Option<u64> {
        let error = self.transient()?;
        // When the run ends, report a final 429 only if routing has not already heard
        // of a proved usage limit for that admission.
        if rate_limited(&error) || unanswered(&error) {
            return None;
        }
        self.wait_over(&error)
    }

    /// [`Self::backoff_until`] for a run that ended on the provider's rate limit (an HTTP
    /// 429, or OpenCode 2's own rate-limit type when it kept no status): until when the
    /// account should stay off new admissions if routing never heard of that limit as
    /// `account_limit_exhausted`. An auth plugin reports a 429 only when it names a usage
    /// window routing knows, so a plain rate limit, such as an API key's per-minute one,
    /// would otherwise end the run telling routing nothing. Read from the same structured
    /// members as any transient failure, never the message.
    fn rate_limit_until(&self, gateway_attempt: Option<GatewayAttempt>) -> Option<u64> {
        let error = self.transient()?;
        if !rate_limited(&error) {
            return None;
        }
        match gateway_attempt {
            Some(GatewayAttempt::RateLimited { retry_at_ms }) => Some(retry_at_ms),
            Some(GatewayAttempt::AwaitingResponse | GatewayAttempt::Answered) => None,
            // After a module restart Claude's receipt and retry hint are gone; use the
            // run's end time plus the five-second default. Other hosts may supply a hint.
            None => self.wait_over(&error),
        }
    }

    /// The run's error, when the run ended on a transient provider failure. An error that
    /// names a `routing_code` is routing's own refusal relayed to the run (no capacity,
    /// every account fenced): the provider never answered, and routing already knows, so
    /// it isn't reported back as the account's failure. Reporting it would fence the
    /// account for every runner on routing's own refusal, and each run that refusal ended
    /// would fence it again.
    fn transient(&self) -> Option<cortexkit_role_llm_runner::run::RunError> {
        if self.state != "error" {
            return None;
        }
        let raw = self.error.clone()?;
        if raw.get("routing_code").is_some_and(|code| !code.is_null()) {
            return None;
        }
        let error: cortexkit_role_llm_runner::run::RunError = serde_json::from_value(raw).ok()?;
        (error.class == "transient").then_some(error)
    }

    /// When the provider's wait after `error` is over: the wait it named, else routing's
    /// default, counted from the run's end.
    fn wait_over(&self, error: &cortexkit_role_llm_runner::run::RunError) -> Option<u64> {
        let wait_ms = error
            .retry_after_secs
            .filter(|secs| secs.is_finite() && *secs >= 0.0)
            .map_or(TRANSIENT_BACKOFF_DEFAULT_MS, |secs| {
                (secs * 1000.0).round() as u64
            });
        Some(self.ended_at_ms?.saturating_add(wait_ms))
    }

    /// Whether the run ended because it had no connection to its provider.
    pub(crate) fn unconnected(&self) -> bool {
        let error = self.error.clone().filter(|_| self.state == "error");
        error
            .and_then(|error| serde_json::from_value(error).ok())
            .is_some_and(|error| crate::runner::connection::failed(&error))
    }

    /// Whether the run ended because the provider refused its credential: the error's
    /// class is `auth_required` and the provider said so in a structured way, with an
    /// HTTP 401 or 403 (the status Claude Code's `result` and OpenCode 2's error carry)
    /// or OpenCode 2's own auth error type, `provider.auth`, which OpenCode 2 sets from
    /// the provider's structured auth error even when it keeps no status. The message is
    /// never read: it can quote anything, a user's text included. The hosts retry before
    /// a run ends, so a refusal that ends the run is one that persisted.
    fn credential_refused(&self) -> bool {
        if self.state != "error" {
            return false;
        }
        self.error.as_ref().is_some_and(refuses_credential)
    }
}

/// The `cause` of a run error when the provider or a company's gateway refused a saved key, for
/// good as far as anybody can tell. Without it `auth_required` is about a sign-in.
pub(crate) const KEY_REFUSED: &str = "key_refused";

/// Whether a run error says that the provider refused the credential.
pub(crate) fn refuses_credential(error: &Value) -> bool {
    let error = serde_json::from_value::<cortexkit_role_llm_runner::run::RunError>(error.clone());
    error.is_ok_and(|error| {
        error.class == "auth_required"
            && (matches!(error.status, Some(401 | 403))
                || error.provider_code == "provider.auth"
                || error.cause.as_deref() == Some(KEY_REFUSED))
    })
}

/// Whether a run error is the provider's rate limit: an HTTP 429, or OpenCode 2's own
/// rate-limit type, which it sets even when it keeps no status.
fn rate_limited(error: &cortexkit_role_llm_runner::run::RunError) -> bool {
    error.status == Some(429) || error.provider_code == "provider.rate-limit"
}

fn unanswered(error: &cortexkit_role_llm_runner::run::RunError) -> bool {
    // OpenCode 2 retains the HTTP status when a transport failure follows a response.
    // Claude Code distinguishes an absent response from an idle response stream.
    error.status.is_none() && matches!(error.provider_code.as_str(), "provider.transport" | "connection_failed" | "no_response")
        || crate::runner::connection::is_code(&error.provider_code)
        // Claude Code sees a 502 from our gateway even when no upstream answered.
        || (error.status == Some(502)
            && error.provider_code == cortexkit_role_llm_runner::errors::provider_codes::PROVIDER_ERROR
            && error.provider_detail_code.as_deref()
                == Some(crate::routing::UPSTREAM_UNREACHABLE))
}

/// Local evidence about the last attempt the Claude gateway sent on an admission.
#[derive(Clone, Copy)]
pub enum GatewayAttempt {
    AwaitingResponse,
    Answered,
    RateLimited { retry_at_ms: u64 },
}

#[derive(Clone)]
struct Admitted {
    id: String,
    chosen_at: u64,
    used: bool,
    awaiting_model_request: bool,
    model_retirement: model_retirement::Offer,
    side: bool,
    gateway_attempt: Option<GatewayAttempt>,
    /// Whether the admitted request was marked as the head's own turn.
    head_turn: bool,
    account: Choice,
    decision_id: Option<String>,
    decision_lease_until_ms: Option<u64>,
    run: String,
    session: Option<String>,
    /// The provider asked about, not necessarily the provider id in the answer's
    /// account. An answer is reused only for this same requested provider and model.
    provider: String,
    model: String,
    module: String,
    origin: Option<String>,
}

impl Admitted {
    /// When this choice was made, if a continuation has renewed it in `held` since then: a
    /// request that went out on it was sent before the renewal.
    fn chosen_before(&self, held: &Self) -> Option<u64> {
        (self.chosen_at < held.chosen_at).then_some(self.chosen_at)
    }
}

#[derive(Default)]
struct AccountForCounters {
    total: AtomicU64,
    chosen: AtomicU64,
    hold: AtomicU64,
    no_router: AtomicU64,
    refused: AtomicU64,
    /// Routing couldn't be reached, or its refusal named no code.
    unavailable: AtomicU64,
    timeout: AtomicU64,
    malformed: AtomicU64,
}

#[derive(Default)]
struct ReportCounters {
    total: AtomicU64,
    served: AtomicU64,
    exhausted: AtomicU64,
    credential_refused: AtomicU64,
    ignored_backoff_unsupported: AtomicU64,
    ignored_no_admission: AtomicU64,
    ignored_account_mismatch: AtomicU64,
    ignored_run_ended: AtomicU64,
    ignored_auth_failed: AtomicU64,
    /// Reports that don't say which request they are about.
    unnumbered: AtomicU64,
}

#[derive(Default)]
struct ObservationCounters {
    total: AtomicU64,
    /// Routing has them: it answered, a duplicate answer included.
    sent: AtomicU64,
    /// Of the sent ones, those routing answered as a duplicate of one it already had.
    duplicate: AtomicU64,
    /// Routing refused them for a reason other than being away; deleted, not retried.
    refused: AtomicU64,
    /// Sends answered as routing being away. Counted per answer: the observation waits
    /// and is sent again.
    away: AtomicU64,
    /// Observations parked: routing's answer couldn't be read, the daemon refused them
    /// for a reason no wait changes, or they couldn't be read back from the outbox.
    parked: AtomicU64,
    /// Observations already waiting in the outbox under the same event id.
    repeated: AtomicU64,
    /// Observations the outbox couldn't store, which were dropped.
    unstored: AtomicU64,
}

#[derive(Default)]
struct Counters {
    account_for: AccountForCounters,
    reports: ReportCounters,
    observations: ObservationCounters,
}

enum AccountForError {
    NoRouter,
    Unavailable,
    /// The daemon refused the call before routing saw it, with this code, or routing isn't
    /// ready to answer yet.
    Away {
        code: String,
        retry_ms: Option<u64>,
    },
    /// Routing's own refusal body; null when the call got no readable answer.
    Refused(Value),
}

/// What routing answered for one account request, and routing's refusal code when it
/// refused (a hold's `account_hold` included), with the times its refusal named.
pub struct Selection {
    pub admission: Admission,
    pub(crate) billing_hold_until: Option<u64>,
    pub admission_id: Option<String>,
    pub tier_chosen: Option<cortexkit_role_llm_runner::service_tier::ServiceTier>,
    pub(crate) model_offer_limits: Option<crate::runner::run_params::RoutedLimits>,
    pub(crate) model_offer_hold: Option<PlacedHold>,
    pub(crate) model_failure_causes: Option<Value>,
    pub spend_revision: Option<u64>,
    pub spend_stop: Option<Value>,
    pub spend_denial: Option<RoutingSpendDenial>,
    pub(crate) spend_unchecked: Option<crate::runner::spend_wait::RoutingWait>,
    pub side_admission: bool,
    pub refused: Option<String>,
    refusal_reason: Option<String>,
    /// The refusal is for a missing permission ([`KEYS_WITHHELD`]).
    keys_withheld: bool,
    refusal_causes: Vec<Value>,
    capacity: Option<CapacityRefusal>,
    /// The capacity wait is for a saved reset that is setting an account's usage limit
    /// back (`detail.waiting_for`). It only informs: the wait is the same as for a place.
    saved_reset: bool,
    /// Whether the request was held at least once before this answer came.
    pub(crate) waited: bool,
    /// Routing answered with an admission it had committed under this admission id
    /// earlier, which expired before it started ([`admission_id`]).
    pub expired: bool,
    /// Seconds until routing's recheck, or its relative delay if it gave no recheck time.
    pub retry_after_secs: Option<f64>,
    /// Routing's absolute time to ask again in Unix milliseconds: `reset_at_ms` (also read
    /// as `resets_at_ms`) and nothing synthesized by the relay. Routing may have picked it
    /// as its own recheck, so it is never the provider's reset.
    pub resets_at_ms: Option<u64>,
    /// The usage limit routing's quota refusal named (`detail.limit_window`): an open
    /// string the run error carries on as it came.
    pub limit_window: Option<String>,
    /// What Routing knows about all eligible accounts. Never a retry deadline.
    pub(crate) pool_reset: Option<PoolReset>,
    /// Routing refused the request because it doesn't know the provider id it was asked
    /// about (`invalid_request` naming `provider`): it weighed no account at all. An
    /// auth plugin is told no refusal for it ([`Self::refusal`]).
    pub unknown_provider: bool,
    /// Routing didn't answer a run that holds no account yet, and the caller waits and
    /// asks again rather than sending on a credential of its own: when to, and since when
    /// the run has waited ([`Relay::next_selection_wait`]).
    selection_wait: Option<SelectionWait>,
    pub(crate) not_ready_delay_ms: Option<u64>,
}

fn not_ready_delay(detail: &Value) -> Option<u64> {
    if let Some(reason) = detail["reason"].as_str() {
        tracing::debug!(target: "routing", reason, "routing is not ready to select an account");
    }
    let ms = detail["retry_after_ms"].as_f64()?;
    Some(ms.clamp(
        SELECTION_RETRY_FIRST_MS as f64,
        SELECTION_RETRY_MAX_MS as f64,
    ) as u64)
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct RoutingSpendDenial {
    pub question: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    pub spend_limit: cortexkit_role_budget::SpendLimitReached,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) causes: Vec<Value>,
}

impl RoutingSpendDenial {
    fn from_refusal(
        detail: &Value,
        question: Value,
        account_id: Option<String>,
        module: &str,
    ) -> Option<Self> {
        let (spend_limit, causes) = spend_limit_detail(detail, module)?;
        Some(Self {
            question,
            account_id,
            spend_limit,
            causes,
        })
    }

    /// The refusal an auth plugin gets when routing's spending limit stops a step
    /// ([`crate::runner::spend_check::PLUGIN_STOP_CODE`]). It carries the limit for a
    /// plugin that shows it.
    pub(crate) fn refusal(&self) -> Value {
        json!({"code": crate::runner::spend_check::PLUGIN_STOP_CODE,
            "routing_code": crate::runner::spend_check::SPEND_LIMIT_ROUTING_CODE,
            "spend_limit": self.spend_limit})
    }
}

fn spend_limit_detail(
    detail: &Value,
    module: &str,
) -> Option<(cortexkit_role_budget::SpendLimitReached, Vec<Value>)> {
    let causes = crate::runner::causes::origin_causes(detail, module);
    let mut detail = detail.clone();
    detail.as_object_mut()?.remove("causes");
    Some((serde_json::from_value(detail).ok()?, causes))
}

#[derive(Clone, Copy)]
pub(crate) struct SelectionFence {
    pub(crate) can_wait: bool,
    pub revision: u64,
    pub side: bool,
    pub held: bool,
    pub preserve_hold: bool,
    pub model_offer: bool,
    pub model_trial: bool,
}

/// A routing reservation and the admission that placed it. A continuation can change
/// the account without changing the placement of a hold it returns again.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PlacedHold {
    pub hold_id: String,
    pub expires_at_ms: u64,
    pub admission_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
}

pub(crate) const LEGACY_BUDGET_OWNER: &str = "astrocyte";

impl PlacedHold {
    pub fn owner(&self) -> &str {
        self.owner.as_deref().unwrap_or(LEGACY_BUDGET_OWNER)
    }

    pub(crate) fn same_reservation(&self, other: &Self) -> bool {
        self.hold_id == other.hold_id && self.owner() == other.owner()
    }

    fn from_answer(answer: &Value, admission_id: &str) -> Result<Option<Self>, ()> {
        let Some(hold) = answer.get("budget_hold").filter(|hold| !hold.is_null()) else {
            return Ok(None);
        };
        let hold: cortexkit_role_routing::account::BudgetHold =
            serde_json::from_value(hold.clone()).map_err(|_| ())?;
        if hold.hold_id.is_empty() {
            return Err(());
        }
        Ok(Some(Self {
            hold_id: hold.hold_id,
            expires_at_ms: hold.expires_at_ms,
            admission_id: admission_id.into(),
            owner: hold.owner,
        }))
    }
}

#[derive(Clone, Copy)]
enum CapacityRefusal {
    Full(CapacityPause),
    MissingReset,
}

impl CapacityRefusal {
    fn until(resets_at_ms: Option<u64>, now_ms: u64) -> Self {
        resets_at_ms.map_or(Self::MissingReset, |resets_at_ms| {
            Self::Full(CapacityPause {
                since_ms: now_ms,
                resets_at_ms,
            })
        })
    }

    /// Routing's refusal `code` with `detail` as a wait for capacity, when it is one: the
    /// answer to a first account question and to a continuation alike.
    fn of(code: &str, detail: &Value, now_ms: u64) -> Option<Self> {
        (code == "no_route" && detail["reason"] == "concurrency_full")
            .then(|| Self::until(detail["reset_at_ms"].as_u64(), now_ms))
    }
}

/// The one `detail.waiting_for` a caller is told of. Routing may name others later, and a
/// name this module doesn't know changes nothing.
const SAVED_RESET: &str = "saved_reset";

fn waits_for_saved_reset(detail: &Value) -> bool {
    detail["waiting_for"] == SAVED_RESET
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CapacityPause {
    pub since_ms: u64,
    pub resets_at_ms: u64,
}

impl CapacityPause {
    pub(crate) fn awaits(self, now_ms: u64) -> cortexkit_role_llm_runner::awaits::RunAwaits {
        use cortexkit_role_llm_runner::{awaits, run::RunReason};
        let mut wait = awaits::RunAwaits::new(awaits::AwaitParty::Runner, self.since_ms);
        wait.reason = Some(RunReason::ConcurrencyFull);
        wait.next_ms = (self.resets_at_ms > now_ms).then_some(self.resets_at_ms);
        wait
    }
}

/// A run with no account yet, waiting because routing didn't answer its account
/// question. The run stays active: the runner asks again at `next_ms`, after `delay_ms`,
/// and the delay doubles on every ask routing leaves unanswered
/// ([`Relay::next_selection_wait`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SelectionWait {
    pub since_ms: u64,
    pub next_ms: u64,
    pub delay_ms: u64,
}

impl SelectionWait {
    pub(crate) fn awaits(self, now_ms: u64) -> cortexkit_role_llm_runner::awaits::RunAwaits {
        use cortexkit_role_llm_runner::{awaits, run::RunReason};
        let mut wait = awaits::RunAwaits::new(awaits::AwaitParty::Runner, self.since_ms);
        wait.reason = Some(RunReason::from(SELECTION_UNAVAILABLE.to_owned()));
        wait.next_ms = (self.next_ms > now_ms).then_some(self.next_ms);
        wait
    }
}

/// A wait on routing that a run's status shows: a capacity pause, which pauses the run,
/// or a wait for routing to answer at all, which leaves it active.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AccountPause {
    Capacity(CapacityPause),
    Selection(SelectionWait),
}

impl AccountPause {
    /// Whether the run reads `paused` while this lasts: only for capacity.
    pub(crate) fn pauses_run(self) -> bool {
        matches!(self, Self::Capacity(_))
    }

    pub(crate) fn awaits(self, now_ms: u64) -> cortexkit_role_llm_runner::awaits::RunAwaits {
        match self {
            Self::Capacity(pause) => pause.awaits(now_ms),
            Self::Selection(wait) => wait.awaits(now_ms),
        }
    }
}

/// A malformed optional hint must not prevent an account question. Credential ids
/// name accounts, so the warning deliberately records no value.
pub(crate) fn warm_credential<'a>(session: &str, value: Option<&'a Value>) -> Option<&'a str> {
    let value = value?;
    if let Some(id) = value
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 256)
    {
        return Some(id);
    }
    tracing::warn!(target: "routing", session_ref = session,
        "account_for warm_credential is not a nonempty string of at most 256 bytes; left out");
    None
}

/// The admission id for attempt `attempt` (from 0) of plugin request `request_id` of
/// `session`: a UUID made from a SHA-256 of the three, the same on every retry of the
/// request. A later attempt is asked only after routing answered the earlier one expired.
/// Reusing the id lets routing return its committed answer even if the module stopped
/// before saving it, without reserving capacity again or retrying against an outdated
/// conversation-to-account binding.
pub(crate) fn admission_id(session: &str, request_id: &str, attempt: u32) -> String {
    request_uuid([session, request_id, &attempt.to_string()])
}

pub(crate) fn request_uuid<const N: usize>(parts: [&str; N]) -> String {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    for part in parts {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    let digest = hash.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_custom_bytes(bytes)
        .into_uuid()
        .to_string()
}

impl Selection {
    pub(crate) fn refusal_causes(&self) -> &[Value] {
        &self.refusal_causes
    }

    /// A selection that refused nothing, such as an earlier answer reused.
    pub(crate) fn of(admission: Admission) -> Self {
        Self {
            admission,
            billing_hold_until: None,
            admission_id: None,
            model_offer_limits: None,
            model_offer_hold: None,
            model_failure_causes: None,
            tier_chosen: None,
            spend_revision: None,
            spend_stop: None,
            spend_denial: None,
            spend_unchecked: None,
            side_admission: false,
            refused: None,
            refusal_reason: None,
            keys_withheld: false,
            refusal_causes: Vec::new(),
            capacity: None,
            saved_reset: false,
            waited: false,
            retry_after_secs: None,
            resets_at_ms: None,
            limit_window: None,
            pool_reset: None,
            unknown_provider: false,
            expired: false,
            selection_wait: None,
            not_ready_delay_ms: None,
        }
    }

    /// What the caller is told when routing didn't answer: `account_selection_unavailable`,
    /// a refusal to wait out, with when to ask again. `wait` is the run's wait it shows
    /// meanwhile, when the module could tell which run asked.
    pub(crate) fn unanswered(retry_after_ms: u64, wait: Option<SelectionWait>) -> Self {
        let mut selection = Self::of(Admission::Refused(SELECTION_UNAVAILABLE.to_owned()));
        selection.refused = Some(SELECTION_UNAVAILABLE.to_owned());
        selection.retry_after_secs = Some(retry_after_ms as f64 / 1000.0);
        selection.selection_wait = wait;
        selection
    }

    /// Whether routing gave no answer at all: it wasn't reached, the daemon refused the
    /// request before routing read it, the wait ran out, the answer couldn't be read, or
    /// the module couldn't read its own records of the run. Not a request whose run ended
    /// while it waited, which is over.
    pub(crate) fn unanswered_by_routing(&self) -> bool {
        matches!(self.admission, Admission::Unavailable(why) if why != CAPACITY_WAIT_ENDED)
    }

    pub(crate) fn capacity_pause(&self) -> Option<CapacityPause> {
        match self.capacity {
            Some(CapacityRefusal::Full(pause)) => Some(pause),
            _ => None,
        }
    }

    fn provider_code(&self, code: &str, waits_for_capacity: bool) -> &'static str {
        if self.billing_hold_until.is_some() {
            return cortexkit_role_llm_runner::errors::provider_codes::ACCOUNT_LIMIT_EXHAUSTED;
        }
        if waits_for_capacity && matches!(self.capacity, Some(CapacityRefusal::MissingReset)) {
            cortexkit_role_llm_runner::errors::ACCOUNT_SELECTION_REFUSED
        } else {
            run_error_code(code)
        }
    }

    /// Routing's refusal of the request, for an auth plugin that asked to be told of one
    /// (the shared `askRouting` helper's `refusals: true`): `{code, routing_code,
    /// reason?, retry_after_secs?, resets_at_ms?, limit_window?}`. The window names the limit
    /// that is used up, as the run error does, so that a plugin can say "the balance of this
    /// API key" and not just that there is no account. Only a plugin that waits for capacity
    /// gets a capacity wait code. Older plugins must see a refusal they recognize so they
    /// withhold the request. A named reset replaces the seconds in the plugin's answer.
    ///
    /// None when routing gave the plugin something to act on (an account, or a hold on
    /// the account it runs on), when routing wasn't reached or its answer couldn't be
    /// read (unless the relay turned that into a wait, [`Self::unanswered`]), and for a
    /// provider id routing doesn't know, where routing judged no account: the
    /// plugin's host names the provider differently from routing's catalog, and stopping
    /// its requests for that would turn a naming gap of ours into an outage. In none of
    /// those does the relay keep a refusal the request was withheld for
    /// ([`Relay::note_selection`]), so a plugin is told of a refusal exactly when the run
    /// can end on it.
    ///
    /// `auth_required` (the only usable account needs a new sign-in) is told as the final
    /// refusal, so the plugin neither sends on a login of its own nor signs in itself:
    /// no host here can hold the request while a person signs in, so the run ends on it
    /// and the work continues with a new send once the person has signed in.
    pub(crate) fn refusal(&self, waits_for_capacity: bool) -> Option<Value> {
        if self.unknown_provider {
            return None;
        }
        let code = self.refused.as_deref()?;
        // A spend denial is not a terminal account-selection error. Only the
        // caller that can stop its model request is given the typed spend refusal.
        if code == cortexkit_role_budget::SPEND_LIMIT_REACHED {
            return None;
        }
        match &self.admission {
            Admission::Refused(_) | Admission::Hold { account: None, .. } => {}
            _ => return None,
        }
        if waits_for_capacity {
            if let Some(pause) = self.capacity_pause() {
                let mut refused = json!({
                    "code": cortexkit_role_llm_runner::errors::CONCURRENCY_FULL,
                    "routing_code": code, "resets_at_ms": pause.resets_at_ms,
                });
                if self.saved_reset {
                    refused["reason"] = json!(SAVED_RESET);
                }
                return Some(refused);
            }
        }
        let mut refused =
            json!({"code": self.provider_code(code, waits_for_capacity), "routing_code": code});
        if let Some(reason) = &self.refusal_reason {
            refused["reason"] = json!(reason);
        }
        if refused["code"] == cortexkit_role_llm_runner::errors::ACCOUNT_LIMIT_EXHAUSTED {
            if let Some(window) = &self.limit_window {
                refused["limit_window"] = json!(window);
            }
        }
        // Routing's `reset_at_ms` is its time to ask again, and a `retry_after_s` beside it
        // is only a hint that can be later. A plugin turns these into one Retry-After and
        // prefers the seconds, so when a reset is named the seconds are left out.
        match self.refusal_times(waits_for_capacity) {
            (_, Some(at_ms)) => refused["resets_at_ms"] = json!(at_ms),
            (Some(secs), None) => refused["retry_after_secs"] = json!(secs),
            (None, None) => {}
        }
        Some(refused)
    }

    fn refusal_times(&self, waits_for_capacity: bool) -> (Option<f64>, Option<u64>) {
        if waits_for_capacity && matches!(self.capacity, Some(CapacityRefusal::MissingReset)) {
            (None, None)
        } else {
            (self.retry_after_secs, self.resets_at_ms)
        }
    }
}

fn recheck_time(detail: &Value) -> Option<u64> {
    ["reset_at_ms", "resets_at_ms"]
        .iter()
        .find_map(|name| detail[*name].as_u64())
}

/// A routing delay can include a margin beyond the time to ask again. Use the time
/// for both the run's wait and the plugin's recheck, so they don't disagree (§12.1).
/// Neither is evidence of a provider reset.
fn refusal_timing(detail: &Value, now_ms: u64) -> (Option<f64>, Option<u64>) {
    (
        hold_seconds_from_detail(detail, now_ms)
            .map(|s| s as f64)
            .or_else(|| relative_delay(detail)),
        recheck_time(detail),
    )
}

fn relative_delay(detail: &Value) -> Option<f64> {
    detail["retry_after_s"]
        .as_u64()
        .map(|secs| secs as f64)
        .or_else(|| detail["retry_after_secs"].as_f64())
        .or_else(|| {
            // Some refusals name the wait in milliseconds; a caller waits whole seconds.
            let ms = detail["retry_after_ms"].as_u64()?;
            Some(ms.div_ceil(1000) as f64)
        })
        .filter(|secs| secs.is_finite() && *secs >= 0.0)
}

fn hold_seconds_from_detail(detail: &Value, now_ms: u64) -> Option<u64> {
    let at = detail["until_ms"]
        .as_u64()
        .or_else(|| recheck_time(detail))?;
    Some(at.saturating_sub(now_ms).div_ceil(1000))
}

/// A `fork_account_held` refusal reports the wait in both integer and floating-point seconds.
pub(crate) fn hold_seconds(error: &Value, now_ms: u64) -> Option<u64> {
    let detail = &error["detail"];
    hold_seconds_from_detail(detail, now_ms)
        .or_else(|| relative_delay(detail).map(|s| s.ceil() as u64))
}

/// What the relay last learned about the account side of one run: routing refused it an
/// account, couldn't be asked, or the account it ran on reached its usage limit. Only the
/// newest counts, and anything showing the run went on after it (a later account routing
/// chose, a `served` report, a finished step) clears it. The runner reads it when the run
/// ends in error, so that a run that failed for want of an account says so by routing's
/// answer rather than by whatever text the host wrote ([`Relay::account_wait`]). Kept in
/// memory only, until the run's admissions are released.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum AccountEvent {
    /// Routing refused the request an account, with its code verbatim and how long to wait
    /// before asking again.
    Refused {
        code: String,
        provider_code: &'static str,
        pool_reset: Option<PoolReset>,
        /// Routing's wait: its recheck counted from the answer, else `retry_after_s`.
        /// Routing's times say when to ask again, which can be its own
        /// recheck rather than the provider's reset, so none of them is the run error's
        /// `resets_at_ms`: readers word that one as the limit's reset.
        retry_after_secs: Option<f64>,
        /// The usage limit routing's refusal named (`detail.limit_window`), copied onto
        /// the run error as it came.
        limit_window: Option<String>,
        /// Why, where an app has something of its own to say: [`placement_changed`].
        cause: Option<&'static str>,
        origin_causes: Vec<Value>,
        /// The module kept the request from being sent. When it didn't (a host plugin
        /// that, given no account, sends on one of its own), whatever ends the run
        /// afterwards is not this refusal's doing.
        withheld: bool,
    },
    /// The caller is holding the request and will ask for capacity again at the reset.
    Capacity(CapacityPause),
    /// Routing didn't answer a run that holds no account, and the caller is holding the
    /// request to ask again at the wait's next time.
    Selection(SelectionWait),
    /// Routing couldn't be reached, didn't answer in time, or answered something the
    /// relay can't read, so the request got no account.
    Unreachable { withheld: bool },
    /// The account the run was admitted on reached its usage limit, as a plugin's
    /// `exhausted` report or the module's own gateway said: the provider's own word on
    /// that account, so it explains the run's end on every host.
    Limit {
        resets_at_ms: Option<u64>,
        pool_reset: Option<PoolReset>,
        status: Option<u16>,
        /// The usage limit the report or the refusal's headers named, in the run error's
        /// names (`five_hour`, `seven_day`, `credit`); none when they named none.
        limit_window: Option<&'static str>,
    },
}

/// The run-error `provider_code` for routing's `route.account_for` refusal `code`: the
/// reference mapping in the llm-runner contract (`cortexkit-role-llm-runner`'s
/// CONTRACT.md, §12.1). Every code the table doesn't name is final, never a wait:
/// callers hold work for a wait code and ask again for as long as it
/// lasts, so a refusal waiting can't cure must never read as one. Routing's own retry
/// classes agree (an unknown code is permanent there too).
pub(crate) fn run_error_code(code: &str) -> &'static str {
    use cortexkit_role_llm_runner::errors::provider_codes as codes;
    match code {
        "account_pool_exhausted"
        | "account_pool_reserve_limited"
        | "account_hold"
        | "account_quota_unknown"
        | "no_eligible_account" => codes::ACCOUNT_LIMIT_EXHAUSTED,
        "account_selection_unavailable"
        | "pin_generation_conflict"
        | "store_error"
        | "internal_error" => codes::ACCOUNT_SELECTION_REFUSED,
        _ => codes::ACCOUNT_SELECTION_FINAL,
    }
}

/// Routing's word that the spending check made earlier for this request was for another sign-in
/// or a higher cost, so it can't stand for the request that goes out now. The run error's
/// `cause` has the same word.
pub(crate) const SPENDING_PLACEMENT_CHANGED: &str = "spending_placement_changed";

fn model_change_refusal_causes(
    code: &str,
    detail: &Value,
    provider: &str,
    model: &str,
    part: &str,
) -> Value {
    let provider_code = match code {
        AUTH_REQUIRED
        | "spend_limit_reached"
        | "spending_unsettled"
        | "account_limit_exhausted" => code,
        "account_unavailable" => "account_selection_refused",
        _ => run_error_code(code),
    };
    crate::runner::causes::model_change_failure(
        &json!({"provider_code": provider_code, "detail": detail, "limit_window": detail["limit_window"]}),
        Some(&json!({"provider": provider, "model": model})),
        None,
        Some(part),
    )
}

/// The cause to keep from a refusal of routing that says so. The earlier check's hold and card may
/// be in use, so nobody gives them back because of it.
pub(crate) fn placement_changed(code: &str, reason: Option<&str>) -> Option<&'static str> {
    (code == "account_unservable" && reason == Some(SPENDING_PLACEMENT_CHANGED))
        .then_some(SPENDING_PLACEMENT_CHANGED)
}

/// Routing's word that it may not list a group of the vault's keys, so it can't tell whether a
/// fitting one is there. Signing in again doesn't help: the person has to give the permission.
/// The run error's `cause` has the same word.
pub(crate) const KEYS_WITHHELD: &str = "keys_withheld";

/// The run-error `provider_code` of a run that ended because the only account routing
/// would use needs a new sign-in. The llm-runner contract's expected party for it is the
/// person, who is to sign in (`errors::expected_party`).
pub const AUTH_REQUIRED: &str = "auth_required";

impl AccountEvent {
    pub(crate) fn pool_reset(&self) -> Option<&PoolReset> {
        match self {
            Self::Refused { pool_reset, .. } | Self::Limit { pool_reset, .. } => {
                pool_reset.as_ref()
            }
            _ => None,
        }
    }

    fn pause(&self) -> Option<AccountPause> {
        match self {
            Self::Capacity(pause) => Some(AccountPause::Capacity(*pause)),
            Self::Selection(wait) => Some(AccountPause::Selection(*wait)),
            _ => None,
        }
    }

    #[cfg(any(test, feature = "test-seams"))]
    fn capacity_pause(&self) -> Option<CapacityPause> {
        match self {
            Self::Capacity(pause) => Some(*pause),
            _ => None,
        }
    }

    /// The run error a run that ended on this event reads. Its words are ours, one
    /// sentence per code, never the host's or a plugin's text. The classes are the ones
    /// the contract names for these codes: capacity and account waits are `transient`
    /// (they can clear at the named time), and the final refusal
    /// is `permanent`. An unreachable router is cured by waiting, so it reads as a
    /// selection refused, never as final.
    pub(crate) fn run_error(&self) -> cortexkit_role_llm_runner::run::RunError {
        use cortexkit_role_llm_runner::errors::provider_codes as codes;
        use cortexkit_role_llm_runner::run::RunError;
        let (provider_code, routing_code, retry_after_secs, resets_at_ms, status, limit_window) =
            match self {
                Self::Refused {
                    code,
                    provider_code,
                    retry_after_secs,
                    limit_window,
                    ..
                } => (
                    *provider_code,
                    Some(code.clone()),
                    *retry_after_secs,
                    None,
                    None,
                    limit_window.clone(),
                ),
                Self::Capacity(pause) => (
                    codes::CONCURRENCY_FULL,
                    Some("no_route".into()),
                    None,
                    Some(pause.resets_at_ms),
                    None,
                    None,
                ),
                Self::Unreachable { .. } => (
                    codes::ACCOUNT_SELECTION_REFUSED,
                    None,
                    None,
                    None,
                    None,
                    None,
                ),
                Self::Selection(_) => (
                    codes::ACCOUNT_SELECTION_REFUSED,
                    Some(SELECTION_UNAVAILABLE.to_owned()),
                    None,
                    None,
                    None,
                    None,
                ),
                Self::Limit {
                    resets_at_ms,
                    status,
                    limit_window,
                    ..
                } => (
                    codes::ACCOUNT_LIMIT_EXHAUSTED,
                    None,
                    None,
                    *resets_at_ms,
                    *status,
                    limit_window.map(str::to_owned),
                ),
            };
        let (class, message) = match provider_code {
            codes::CONCURRENCY_FULL => (
                "transient",
                "routing has no capacity for the run's model request; continue the work once capacity may be available",
            ),
            codes::ACCOUNT_LIMIT_EXHAUSTED => (
                "transient",
                "the account's usage limit is reached; continue the work once it resets",
            ),
            codes::ACCOUNT_SELECTION_REFUSED => (
                "transient",
                "no account could be chosen for the run's model request; continue the work later",
            ),
            AUTH_REQUIRED => (
                AUTH_REQUIRED,
                "the account for the run's model request needs a new sign-in; continue the work once the person has signed in",
            ),
            _ => (
                "permanent",
                "routing refused an account for the run's model request, and waiting will not change that",
            ),
        };
        let mut error = RunError::new(class, message, provider_code);
        error.pool_reset = self.pool_reset().cloned();
        error.retry_after_secs = retry_after_secs;
        error.resets_at_ms = resets_at_ms;
        error.status = status;
        error.limit_window = limit_window;
        if let Some(code) = routing_code {
            error = error.with_routing_code(code);
        }
        if let Self::Refused {
            cause,
            origin_causes,
            ..
        } = self
        {
            error.cause = cause.map(str::to_owned);
            if !origin_causes.is_empty() {
                error.detail = Some(json!({"causes": origin_causes}));
            }
            if *cause == Some(KEYS_WITHHELD) {
                error.message = "AI Model Routing doesn't have permission to list some types of saved keys, so it can't tell whether one fits; continue the work once the person has allowed it on this computer".into();
            }
            if *cause == Some(SPENDING_PLACEMENT_CHANGED) {
                error.message = "the spending limit was checked for another sign-in or a lower cost than this request has now; start the work again to check it anew".into();
            }
        }
        error
    }
}

/// One `route.account_observe` to send: the routing module it goes to, its event id and
/// kind for logs, and its parameters.
#[derive(Clone)]
struct Queued {
    module: String,
    event_id: String,
    kind: String,
    params: Value,
    /// The run lookup key for rows still in memory. A restored row names its run
    /// in the unchanged wire parameters, but does not name its session.
    session: Option<String>,
}

/// When a stop's wait for the outbox ends ([`Relay::drain`]); none while the module
/// runs.
type DrainDeadline = Option<tokio::time::Instant>;

pub struct Relay {
    provider: Arc<dyn Provider>,
    cause_part: Arc<Mutex<Option<String>>>,
    plan_blocks: plan_block::Cache,
    routing_outage: crate::remote_outage::Outage,
    budget_outage: crate::remote_outage::Outage,
    limits_word: Arc<limits_word::LimitsWord>,
    spend_check_waits: AtomicBool,
    spending_unsettled: AtomicBool,
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) stop_after_hold_commit: AtomicBool,
    runner: std::sync::OnceLock<std::sync::Weak<crate::runner::Runner>>,
    latest: Mutex<BTreeMap<String, Admitted>>,
    /// Since when a session's host asks for a step whose run the module doesn't know.
    runless: Mutex<BTreeMap<String, u64>>,
    admissions: Mutex<admissions::ByRun>,
    in_flight_questions: Mutex<account_release::InFlight>,
    card_questions: card_questions::Questions,
    request_reports: Mutex<request_reports::RequestReports>,
    account_reuse: AtomicBool,
    /// Held across every outbox push, so observations are stored in the order they
    /// were decided. Handing out a fresh admission never takes it; a continuation
    /// commits its switch under it, and an unresolved question is stored under it.
    /// Lock order is `order`, then
    /// `admissions`, then `request_reports`/`starts`/`limited`/outbox internals,
    /// never the reverse. Served reports lock `account_events` before reading the
    /// matched admission and drop it before storing the attempt.
    /// A start is queued before its admission is published. An observer drains
    /// starts after it has read the admission and before it pushes. Never locked
    /// inside a store write ([`Relay::order`]).
    order: Mutex<()>,
    /// Starts decided but not yet stored, locked only to append or drain, never for
    /// I/O. A process crash loses these starts, and routing lets their unstarted
    /// reservations lapse after a minute.
    starts: Mutex<Vec<(String, Admitted)>>,
    start_flusher_pending: AtomicBool,
    /// The observations not yet sent to routing, stored in the order they happened.
    outbox: Arc<outbox::Outbox>,
    /// The task that sends the outbox ([`send_observations`]), until a stop waits for it.
    worker: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// The stop's drain deadline, which the sending task reads.
    stopping: tokio::sync::watch::Sender<DrainDeadline>,
    counters: Arc<Counters>,
    /// Give each active run one log flag. In-flight questions keep the flag after run
    /// end without putting the run back into the map when their replies arrive.
    no_choice_logged: Mutex<BTreeMap<(String, String), Arc<AtomicBool>>>,
    legacy_spend_warned: Mutex<BTreeSet<String>>,
    hint_wait_warned: Mutex<BTreeSet<String>>,
    /// The held admissions routing has been told of as `account_limit_exhausted`, by
    /// admission id, until their run releases them. A run ending on a rate limit routing
    /// never heard of this way backs its last admission's account off instead (see
    /// [`RunEnd::rate_limit_until`]); one it did hear of gets nothing more, so routing
    /// never counts the same 429 twice.
    limited: Mutex<BTreeSet<String>>,
    /// The newest [`AccountEvent`] of each run, by session and run, until the run's
    /// admissions are released. Kept in memory only: nothing of it is written to the
    /// store, and its lock is never held while the relay writes an observation to the
    /// outbox.
    account_events: Mutex<AccountEvents>,
}

type AccountEvents = BTreeMap<(String, String), Noted>;

/// A run's newest account event, and when it happened.
struct Noted {
    causes: AccountWaitCauses,
    event: AccountEvent,
    at_ms: u64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct AccountWaitCauses {
    pub entries: Vec<Value>,
    pub part: Option<String>,
}

impl Relay {
    pub(crate) fn attach_runner(&self, runner: std::sync::Weak<crate::runner::Runner>) {
        let _ = self.runner.set(runner);
    }

    pub(crate) fn account_reuse_enabled(&self) -> bool {
        self.account_reuse.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn set_account_reuse(&self, enabled: bool) {
        self.account_reuse.store(enabled, Ordering::Relaxed);
    }

    pub fn attach_events(&self, publisher: &Arc<crate::fact_events::Publisher>) {
        self.outbox.attach_events(publisher);
    }

    /// The relay as `module_id`, the identity the running module attests: each runner
    /// asks routing for its own sessions under its own name. Its observations go through
    /// the outbox in `store`, and `parked` hears when observations are parked there.
    pub fn live(
        connection: std::path::PathBuf,
        nonce: Option<&subc_os::LaunchNonce>,
        module_id: &'static str,
        store: Arc<cortexkit_store::SqliteStore>,
        parked: ParkedSink,
        upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
    ) -> Result<Arc<Self>, crate::Error> {
        Self::open(
            Arc::new(live::Live::new(connection, nonce, module_id, upgrade)),
            store,
            Some(parked),
        )
    }

    /// A relay asking `provider`, its observations in a scratch store of its own.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn new(provider: Arc<dyn Provider>) -> Arc<Self> {
        Self::open(provider, tests::scratch_store("routing-relay"), None)
            .expect("a scratch routing outbox opens")
    }

    /// A relay asking `provider`, its observations stored in `store`'s outbox. It starts
    /// sending at once, beginning with whatever an earlier run left there, and primes
    /// routing discovery in the background before any session asks for an account.
    pub fn open(
        provider: Arc<dyn Provider>,
        store: Arc<cortexkit_store::SqliteStore>,
        parked: Option<ParkedSink>,
    ) -> Result<Arc<Self>, crate::Error> {
        let outbox = outbox::Outbox::open(store.clone(), parked)?;
        Self::with_outbox(provider, store, outbox)
    }

    fn with_outbox(
        provider: Arc<dyn Provider>,
        store: Arc<cortexkit_store::SqliteStore>,
        outbox: outbox::Outbox,
    ) -> Result<Arc<Self>, crate::Error> {
        let outbox = Arc::new(outbox);
        let open = admissions::OpenAdmissions::load(&store)?;
        let limits_word = Arc::new(limits_word::LimitsWord::load(store.clone())?);
        let (stopping, deadline) = tokio::sync::watch::channel(None);
        let counters = Arc::new(Counters::default());
        let worker = tokio::spawn(send_observations(
            provider.clone(),
            counters.clone(),
            outbox.clone(),
            deadline,
        ));
        let startup = provider.clone();
        let cause_part = Arc::new(Mutex::new(None));
        let discovered_part = cause_part.clone();
        tokio::spawn(async move {
            // Discovery primes capability knowledge before sessions ask for accounts.
            // Missing identity, routing or a connection must never hold up module start.
            if let Ok(Ok(module)) = tokio::time::timeout(TIMEOUT, startup.discover()).await {
                let mut part = discovered_part.lock().unwrap_or_else(|p| p.into_inner());
                part.get_or_insert(module);
            }
        });
        let relay = Arc::new(Self {
            provider,
            cause_part,
            plan_blocks: Default::default(),
            routing_outage: Default::default(),
            budget_outage: Default::default(),
            limits_word,
            spend_check_waits: Default::default(),
            spending_unsettled: Default::default(),
            #[cfg(any(test, feature = "test-seams"))]
            stop_after_hold_commit: AtomicBool::new(false),
            runner: Default::default(),
            latest: Mutex::new(open.latest),
            runless: Default::default(),
            admissions: Mutex::new(open.by_run),
            in_flight_questions: Default::default(),
            card_questions: Default::default(),
            request_reports: Default::default(),
            account_reuse: AtomicBool::new(ACCOUNT_REUSE),
            order: Mutex::new(()),
            starts: Mutex::new(Vec::new()),
            start_flusher_pending: AtomicBool::new(false),
            outbox,
            worker: Mutex::new(Some(worker)),
            stopping,
            counters,
            no_choice_logged: Mutex::new(BTreeMap::new()),
            legacy_spend_warned: Mutex::new(BTreeSet::new()),
            hint_wait_warned: Mutex::new(BTreeSet::new()),
            limited: Mutex::new(open.limited),
            account_events: Mutex::new(BTreeMap::new()),
        });
        // The runner may have committed the end before the previous relay stored
        // all of its finishes, or startup may have ended it before routing attached.
        for (session, run) in open.ended {
            relay.run_finished(&session, &run);
        }
        for ((session, run), failure) in open.paused {
            relay.run_ended(&session, &run, &failure);
        }
        for run in account_release::terminal_runs(&store)? {
            let _order = relay.order();
            relay.release_terminal_questions(&run);
        }
        Ok(relay)
    }

    fn cause_part(&self) -> Option<String> {
        self.cause_part
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub(crate) fn unanswered_cause_part(&self, session: &str, run: &str) -> Option<String> {
        self.account_events
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.to_owned(), run.to_owned()))?
            .causes
            .part
            .clone()
    }

    fn remember_cause_part(&self, module: &str) {
        let mut part = self.cause_part.lock().unwrap_or_else(|p| p.into_inner());
        if part.as_deref() != Some(module) {
            *part = Some(module.to_owned());
        }
    }

    pub fn snapshot(&self) -> Value {
        let a = &self.counters.account_for;
        let r = &self.counters.reports;
        let o = &self.counters.observations;
        // Totals include in-flight work and reports with unrecognized or missing fields.
        json!({
            "account_for": {
                "total": a.total.load(Ordering::Relaxed),
                "chosen": a.chosen.load(Ordering::Relaxed),
                "hold": a.hold.load(Ordering::Relaxed),
                "no_router": a.no_router.load(Ordering::Relaxed),
                "refused": a.refused.load(Ordering::Relaxed),
                "unavailable": a.unavailable.load(Ordering::Relaxed),
                "timeout": a.timeout.load(Ordering::Relaxed),
                "malformed": a.malformed.load(Ordering::Relaxed),
            },
            "reports": {
                "total": r.total.load(Ordering::Relaxed),
                "served": r.served.load(Ordering::Relaxed),
                "exhausted": r.exhausted.load(Ordering::Relaxed),
                "credential_refused": r.credential_refused.load(Ordering::Relaxed),
                "ignored_backoff_unsupported": r.ignored_backoff_unsupported.load(Ordering::Relaxed),
                "ignored_no_admission": r.ignored_no_admission.load(Ordering::Relaxed),
                "ignored_account_mismatch": r.ignored_account_mismatch.load(Ordering::Relaxed),
                "ignored_run_ended": r.ignored_run_ended.load(Ordering::Relaxed),
                "ignored_auth_failed": r.ignored_auth_failed.load(Ordering::Relaxed),
            },
            "observations": {
                "total": o.total.load(Ordering::Relaxed),
                "sent": o.sent.load(Ordering::Relaxed),
                "duplicate": o.duplicate.load(Ordering::Relaxed),
                "refused": o.refused.load(Ordering::Relaxed),
                "away": o.away.load(Ordering::Relaxed),
                "parked": o.parked.load(Ordering::Relaxed),
                "repeated": o.repeated.load(Ordering::Relaxed),
                "unstored": o.unstored.load(Ordering::Relaxed),
                // What the outbox holds now, parked rows included.
                "held": self.outbox.held(),
            },
        })
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub async fn account_for(
        self: &Arc<Self>,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
        now: impl Fn() -> u64,
    ) -> Value {
        self.select(
            session,
            run,
            provider,
            model,
            hold_wait_max_s,
            None,
            None,
            now,
        )
        .await
        .admission
        .choice()
    }

    /// Waits out capacity, or routing's silence, for the Claude Code gateway's one model
    /// request. It owns no session lock: the request's abort or module stop can end the
    /// sleep, and the caller checks that the same run is still active before each
    /// bounded ask.
    ///
    /// Routing's silence (no answer, as [`Selection::unanswered_by_routing`] reads it) is
    /// waited out only while the run holds no account (`holds_account` false): the
    /// request is never sent on a credential the gateway chose itself, and the run shows
    /// the wait ([`Self::next_selection_wait`]). A run that already holds an account gets
    /// the silence back, as before.
    ///
    /// A wait that ends without an account after routing paused it answers
    /// [`CAPACITY_WAIT_ENDED`], never `NoRun`, which can leave the account to the host: this
    /// request was held because routing had no account for it.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn wait_for_capacity<F: Future<Output = Selection>>(
        &self,
        session: &str,
        run: &str,
        mut ask: impl FnMut() -> F,
        abort: impl Future<Output = ()>,
        still_active: impl Fn() -> bool,
        holds_account: impl Fn() -> bool,
        now: impl Fn() -> u64,
    ) -> Selection {
        let mut stopping = self.stopping.subscribe();
        let stopped = async {
            let _ = stopping.wait_for(Option::is_some).await;
        };
        tokio::pin!(abort, stopped);
        let mut paused = false;
        let mut stale_reset = None;
        let mut stale_delay_ms = 1_000u64;
        let ended = |paused: bool| {
            Selection::of(if paused {
                Admission::Unavailable(CAPACITY_WAIT_ENDED)
            } else {
                Admission::NoRun
            })
        };
        loop {
            if !still_active() {
                return ended(paused);
            }
            let mut selection = tokio::select! {
                biased;
                _ = &mut abort => return ended(paused),
                _ = &mut stopped => return ended(paused),
                selection = ask() => selection,
            };
            let delay = if let Some(pause) = selection.capacity_pause() {
                self.note_selection(session, run, &selection, true, true);
                match pause.resets_at_ms.saturating_sub(now()) {
                    0 => {
                        // A stale reset is not a schedule. Back off while routing keeps
                        // returning it, and start over when routing gives a different reset.
                        if stale_reset != Some(pause.resets_at_ms) {
                            stale_reset = Some(pause.resets_at_ms);
                            stale_delay_ms = 1_000;
                        }
                        let delay = stale_delay_ms;
                        stale_delay_ms = (stale_delay_ms * 2).min(30_000);
                        delay
                    }
                    future => {
                        stale_reset = None;
                        future
                    }
                }
            } else if selection.unanswered_by_routing() && !holds_account() {
                let wait =
                    self.next_selection_wait(session, run, now(), selection.not_ready_delay_ms);
                self.set_account_event(session, run, Some(AccountEvent::Selection(wait)));
                wait.delay_ms
            } else {
                selection.waited = paused;
                return selection;
            };
            paused = true;
            let due = now().saturating_add(delay);
            let mut left = delay;
            while left > 0 {
                let piece = left.min(WALL_CLOCK_LOOK_MS);
                tokio::select! {
                    biased;
                    _ = &mut abort => return ended(paused),
                    _ = &mut stopped => return ended(paused),
                    _ = tokio::time::sleep(Duration::from_millis(piece)) => {}
                }
                left = if now() >= due { 0 } else { left - piece };
            }
        }
    }

    /// The account routing last admitted for `run` on `provider` and `model`, while the
    /// run lasts, including admissions restored for report and release bookkeeping.
    pub fn run_choice(
        &self,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
    ) -> Option<Choice> {
        self.recorded_choice(session, run, provider, model)
            .map(|(choice, _)| choice)
    }

    pub(crate) fn recorded_choice(
        &self,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
    ) -> Option<(Choice, String)> {
        self.admissions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.to_owned(), run.to_owned()))?
            .held
            .iter()
            .rev()
            .find(|admitted| {
                !admitted.side
                    && !admitted.awaiting_model_request
                    && admitted.provider == provider
                    && admitted.model == model
            })
            .map(|admitted| (admitted.account.clone(), admitted.id.clone()))
    }

    /// Only a live grant under this decision can stand in for a routing answer.
    pub(crate) fn decision_choice(
        &self,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
        decision: &str,
        now: u64,
    ) -> Option<(Choice, String)> {
        if self.account_wait(session, run).is_some_and(|event| {
            matches!(
                event,
                AccountEvent::Limit { .. } | AccountEvent::Refused { .. }
            )
        }) {
            return None;
        }
        let grant = self
            .admissions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.to_owned(), run.to_owned()))?
            .held
            .iter()
            .rfind(|grant| {
                !grant.side
                    && !grant.awaiting_model_request
                    && grant.provider == provider
                    && grant.model == model
            })
            .filter(|grant| {
                grant.decision_id.as_deref() == Some(decision)
                    && grant
                        .decision_lease_until_ms
                        .is_some_and(|until| now < until)
            })
            .map(|grant| (grant.account.clone(), grant.id.clone()));
        grant.filter(|(_, id)| {
            !self
                .limited
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(id)
        })
    }

    /// Whether the run's newest request of its own went out on a key, as routing said. Of a
    /// kind that it couldn't tell nothing is claimed.
    pub(crate) fn runs_on_key(&self, session: &str, run: &str) -> bool {
        let admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        admissions
            .get(&(session.to_owned(), run.to_owned()))
            .and_then(|run| {
                run.held
                    .iter()
                    .rev()
                    .find(|admitted| !admitted.side && !admitted.awaiting_model_request)
            })
            .and_then(|admitted| admitted.account.method.as_deref())
            .is_some_and(|method| REFUSABLE_METHODS.contains(&method) || method == GATEWAY_METHOD)
    }

    /// The newest choice of the run, if it matches the credential and either pays per
    /// request or is expected to charge extra on top of a plan.
    pub(crate) fn paid_admission(
        &self,
        session: &str,
        run: &str,
        credential_id: &str,
    ) -> Option<String> {
        self.admissions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.to_owned(), run.to_owned()))?
            .held
            .iter()
            .rev()
            .find(|admitted| !admitted.side && !admitted.awaiting_model_request)
            .filter(|admitted| {
                admitted.account.credential_id == credential_id && admitted.account.paid_by_use()
            })
            .map(|admitted| admitted.id.clone())
    }

    /// A later request in this run can use the admission already handed to the host,
    /// provided its account and credential are still offered together by the plugin.
    pub(crate) fn reuse_choice(
        &self,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
        candidates: Option<&Value>,
    ) -> Option<Selection> {
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let record = admissions.get_mut(&(session.to_owned(), run.to_owned()))?;
        let id = record
            .reusable
            .get(&(provider.to_owned(), model.to_owned()))?;
        let admitted = record.held.iter_mut().find(|a| a.id == *id)?;
        self.hand_out(session, admitted, candidates)
    }

    /// The admission that `hold_admission` names, for a step that the person allowed on the hold
    /// placed for it. [`Self::reuse_choice`] forgets the run's choice with a restart of the
    /// runner. A new question would place another hold, and the person would be asked again
    /// for the step they have just allowed.
    pub(crate) fn allowed_choice(
        &self,
        session: &str,
        run: &str,
        hold_admission: &str,
        credential_id: &str,
        candidates: Option<&Value>,
    ) -> Option<Selection> {
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let record = admissions.get_mut(&(session.to_owned(), run.to_owned()))?;
        let admitted = record.held.iter_mut().find(|a| {
            !a.side && a.id == hold_admission && a.account.credential_id == credential_id
        })?;
        if admitted.chosen_at == 0 {
            // Read back after a restart. What the provider says from here on is about a
            // request that goes out now.
            admitted.chosen_at = crate::now().0;
        }
        self.hand_out(session, admitted, candidates)
    }

    fn hand_out(
        &self,
        session: &str,
        admitted: &mut Admitted,
        candidates: Option<&Value>,
    ) -> Option<Selection> {
        if candidates.is_some_and(|view| {
            !view["accounts"].as_array().is_some_and(|accounts| {
                accounts.iter().any(|account| {
                    account["account_id"] == admitted.account.account_id
                        && account["credential_id"] == admitted.account.credential_id
                })
            })
        }) {
            return None;
        }
        // Returning the same choice to two callers means one caller abandoning it no
        // longer proves the account wasn't used. Reports follow the choice handed out.
        admitted.used = true;
        self.latest
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session.to_owned(), admitted.clone());
        let mut selection = Selection::of(Admission::Chosen(admitted.account.clone()));
        selection.admission_id = Some(admitted.id.clone());
        Some(selection)
    }

    fn queue_admission_start(self: &Arc<Self>, session: &str, admitted: &Admitted) {
        self.starts
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push((session.to_owned(), admitted.clone()));
        if !self.start_flusher_pending.swap(true, Ordering::AcqRel) {
            let relay = self.clone();
            tokio::task::spawn_blocking(move || relay.flush_starts());
        }
    }

    pub(crate) fn take_model_admission(
        self: &Arc<Self>,
        session: &str,
        run: &str,
        admission: &str,
        candidates: Option<&Value>,
    ) -> Option<Selection> {
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let record = admissions.get_mut(&(session.to_owned(), run.to_owned()))?;
        let admitted = record
            .held
            .iter_mut()
            .find(|admitted| admitted.id == admission && admitted.awaiting_model_request)?;
        let selection = self.hand_out(session, admitted, candidates)?;
        admitted.awaiting_model_request = false;
        self.queue_admission_start(session, admitted);
        record.reusable.insert(
            (admitted.provider.clone(), admitted.model.clone()),
            admitted.id.clone(),
        );
        Some(selection)
    }

    pub(crate) fn release_model_admission(&self, session: &str, run: &str, admission: &str) {
        let _order = self.order();
        let released = {
            let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
            admissions
                .get_mut(&(session.to_owned(), run.to_owned()))
                .and_then(|record| {
                    let index = record
                        .held
                        .iter()
                        .position(|a| a.id == admission && a.awaiting_model_request)?;
                    Some(record.held.remove(index))
                })
        };
        if let Some(released) = released {
            self.release_unstarted_model(&released);
        }
    }

    #[cfg(test)]
    pub(crate) fn model_admission_started(
        &self,
        session: &str,
        run: &str,
        admission: &str,
    ) -> bool {
        self.admissions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.to_owned(), run.to_owned()))
            .is_some_and(|record| {
                record
                    .held
                    .iter()
                    .any(|a| a.id == admission && !a.awaiting_model_request)
            })
    }

    /// The reserved account might not be in the request's candidate set. A fresh
    /// main admission for the trial nevertheless ends the old account on rollback.
    pub(crate) fn model_trial_started(&self, session: &str, run: &str, admission: &str) -> bool {
        let admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let Some(record) = admissions.get(&(session.to_owned(), run.to_owned())) else {
            return false;
        };
        let Some(index) = record.held.iter().position(|held| held.id == admission) else {
            return false;
        };
        let first = &record.held[index];
        record.held[index..].iter().any(|held| {
            !held.side
                && !held.awaiting_model_request
                && held.provider == first.provider
                && held.model == first.model
        })
    }

    pub(crate) fn has_model_admission(&self, session: &str, run: &str, admission: &str) -> bool {
        self.admissions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.to_owned(), run.to_owned()))
            .is_some_and(|record| record.held.iter().any(|a| a.id == admission))
    }

    pub(crate) fn model_admission_matches_decision(
        &self,
        session: &str,
        run: &str,
        admission: &str,
        decision: &str,
        now: u64,
    ) -> bool {
        self.admissions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.to_owned(), run.to_owned()))
            .is_some_and(|record| {
                record.held.iter().any(|grant| {
                    grant.id == admission
                        && grant.decision_id.as_deref() == Some(decision)
                        && grant
                            .decision_lease_until_ms
                            .is_some_and(|until| now < until)
                })
            })
    }

    /// Once the new model owns the run, earlier main admissions no longer serve requests.
    pub(crate) fn finish_model_predecessors(&self, session: &str, run: &str, admission: &str) {
        self.finish_through_model_admission(session, run, admission, false);
    }

    /// Routing finishes all earlier started admissions when the attempted model's started
    /// admission finishes. Those accounts must no longer be reused without asking routing.
    pub(crate) fn finish_rejected_model_admission(
        &self,
        session: &str,
        run: &str,
        admission: &str,
    ) {
        self.finish_through_model_admission(session, run, admission, true);
    }

    fn finish_through_model_admission(
        &self,
        session: &str,
        run: &str,
        admission: &str,
        include: bool,
    ) {
        let _order = self.order();
        let released = {
            let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
            let Some(record) = admissions.get_mut(&(session.to_owned(), run.to_owned())) else {
                return;
            };
            let Some(first) = record.held.iter().position(|a| a.id == admission) else {
                return;
            };
            let index = if include {
                let trial = &record.held[first];
                record
                    .held
                    .iter()
                    .rposition(|admitted| {
                        !admitted.side
                            && admitted.provider == trial.provider
                            && admitted.model == trial.model
                    })
                    .unwrap_or(first)
            } else {
                first
            };
            let mut preceding = 0;
            let mut released = Vec::new();
            record.held.retain(|a| {
                let retire = if include {
                    preceding <= index
                } else {
                    preceding < index && !a.side || preceding == index && a.awaiting_model_request
                };
                preceding += 1;
                if retire {
                    released.push(a.clone());
                }
                !retire
            });
            record
                .reusable
                .retain(|_, id| !released.iter().any(|a| &a.id == id));
            released
        };
        if released.is_empty() {
            return;
        }
        let mut latest = self.latest.lock().unwrap_or_else(|p| p.into_inner());
        if latest
            .get(session)
            .is_some_and(|latest| released.iter().any(|a| a.id == latest.id))
        {
            latest.remove(session);
        }
        drop(latest);
        self.store_starts();
        for predecessor in &released {
            self.limited
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&predecessor.id);
            if predecessor.awaiting_model_request {
                self.release_unstarted_model(predecessor);
            } else if include {
                // The reserved account may have been bypassed when the host
                // could not use it. Finish the last started account of the trial.
                if released
                    .last()
                    .is_some_and(|last| last.id == predecessor.id)
                {
                    self.persist_observation(
                        predecessor,
                        "end",
                        "run_finished",
                        json!({"run_id": run}),
                        false,
                        admissions::Change::FinishMany(&released),
                    );
                }
            } else {
                self.observe(predecessor, "end", "run_finished", json!({"run_id": run}));
            }
        }
    }

    /// Only a chosen answer to a fresh question makes an admission reusable. A run
    /// that didn't get an account must ask again, even if it still holds an admission.
    pub(crate) fn remember_selection(
        &self,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
        selection: &Selection,
    ) {
        if !self.account_reuse_enabled() {
            return;
        }
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let Some(record) = admissions.get_mut(&(session.to_owned(), run.to_owned())) else {
            return;
        };
        match (&selection.admission, &selection.admission_id) {
            (Admission::Chosen(_), Some(id)) if record.held.iter().any(|a| a.id == *id) => {
                record
                    .reusable
                    .insert((provider.to_owned(), model.to_owned()), id.clone());
            }
            (Admission::Chosen(_), _) => {}
            _ => record.reusable.clear(),
        }
    }

    pub(crate) fn record_question(
        &self,
        session: &str,
        run: &str,
        id: Option<&str>,
        selection: &Selection,
    ) {
        let (Some(id), Some(ask), Admission::Chosen(choice)) =
            (id, &selection.admission_id, &selection.admission)
        else {
            return;
        };
        let admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(admission) = admissions
            .get(&(session.into(), run.into()))
            .and_then(|record| {
                record
                    .held
                    .iter()
                    .find(|a| a.id == *ask && a.account == *choice)
            })
        {
            self.request_reports
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .record(session, id, admission);
        }
    }

    /// A finished model step used the most recent admission for its run and route.
    pub(crate) fn step_finished(&self, session: &str, run: &str, provider: &str, model: &str) {
        if let Some(admitted) = self
            .admissions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&(session.into(), run.into()))
            .and_then(|list| {
                list.held
                    .iter_mut()
                    .rev()
                    .find(|a| a.provider == provider && a.model == model)
            })
        {
            admitted.used = true;
        }
    }

    /// Remembers what `selection` says about the account side of `run`, the answer to one
    /// of its model requests. `withheld` says whether the caller sends nothing when it
    /// gets no account (see [`AccountEvent::Refused`]). An account chosen means the run
    /// went on, and clears what came before. `auth_required` is kept as a refusal whose
    /// run error asks the person to sign in ([`AUTH_REQUIRED`]): no host here can hold the
    /// request while a person signs in, so a run whose request was withheld for it ends
    /// on it. No router, or no run, says nothing of the run's account.
    pub(crate) fn note_selection(
        &self,
        session: &str,
        run: &str,
        selection: &Selection,
        withheld: bool,
        waits_for_capacity: bool,
    ) {
        if let Some(wait) = selection.selection_wait.filter(|_| withheld) {
            self.set_account_event(session, run, Some(AccountEvent::Selection(wait)));
            return;
        }
        let event = match (&selection.admission, &selection.refused) {
            (Admission::Chosen(_), _) => None,
            (Admission::Hold { .. } | Admission::Refused(_), Some(code)) => {
                if let Some(pause) = selection
                    .capacity_pause()
                    .filter(|_| withheld && waits_for_capacity)
                {
                    Some(AccountEvent::Capacity(pause))
                } else {
                    let (retry_after_secs, _) = selection.refusal_times(waits_for_capacity);
                    let provider_code = if code == AUTH_REQUIRED {
                        AUTH_REQUIRED
                    } else {
                        selection.provider_code(code, waits_for_capacity)
                    };
                    Some(AccountEvent::Refused {
                        code: code.clone(),
                        pool_reset: selection.pool_reset.clone(),
                        provider_code,
                        retry_after_secs,
                        // The contract names the window only on an account limit; routing
                        // also sends it on quota refusals that map to another code
                        // (`pin_unavailable`, `no_route`), where it stays out.
                        limit_window: selection.limit_window.clone().filter(|_| {
                            provider_code
                                == cortexkit_role_llm_runner::errors::provider_codes::ACCOUNT_LIMIT_EXHAUSTED
                        }),
                        cause: placement_changed(code, selection.refusal_reason.as_deref())
                            .or((selection.keys_withheld && code == AUTH_REQUIRED)
                                .then_some(KEYS_WITHHELD)),
                        origin_causes: selection.refusal_causes.clone(),
                        withheld,
                    })
                }
            }
            (Admission::Hold { .. } | Admission::Refused(_), _) => None,
            (Admission::Unavailable(_), _) => Some(AccountEvent::Unreachable { withheld }),
            (Admission::NoRouter | Admission::NoRun, _) => return,
        };
        let origin = if matches!(event, Some(AccountEvent::Capacity(_))) {
            selection.refusal_causes()
        } else {
            &[]
        };
        self.set_account_event_with_origin(session, run, event, crate::now().0, origin);
    }

    /// The wait for `run`'s next ask after routing again left one unanswered, at `now`:
    /// the first wait is [`SELECTION_RETRY_FIRST_MS`], and each one after it, while routing
    /// keeps silent and nothing else was learned of the run's account, doubles up to
    /// [`SELECTION_RETRY_MAX_MS`]. Any answer from routing ends the streak.
    pub(crate) fn next_selection_wait(
        &self,
        session: &str,
        run: &str,
        now: u64,
        hint_ms: Option<u64>,
    ) -> SelectionWait {
        let previous = match self
            .account_events
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.to_owned(), run.to_owned()))
        {
            Some(Noted {
                event: AccountEvent::Selection(wait),
                ..
            }) => Some(*wait),
            _ => None,
        };
        let (since_ms, delay_ms) = match previous {
            Some(wait) => (
                wait.since_ms,
                (wait.delay_ms * 2).clamp(SELECTION_RETRY_FIRST_MS, SELECTION_RETRY_MAX_MS),
            ),
            None => (now, SELECTION_RETRY_FIRST_MS),
        };
        let delay_ms = hint_ms.unwrap_or(delay_ms);
        SelectionWait {
            since_ms,
            next_ms: now.saturating_add(delay_ms),
            delay_ms,
        }
    }

    /// A finished model step clears stale account errors, but not a wait the request after
    /// it is held on (capacity, or routing's silence), and nothing that happened after the
    /// step finished. The host can send its next request, and be refused, before the runner
    /// finishes storing the previous step: that step says nothing about the refusal.
    /// `finished_at` is the host's time of the step's end, when it names one.
    pub(crate) fn answered(&self, session: &str, run: &str, finished_at: Option<u64>) {
        let mut events = self
            .account_events
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let key = (session.to_owned(), run.to_owned());
        let Some(noted) = events.get(&key) else {
            return;
        };
        let later = finished_at.is_some_and(|finished| finished <= noted.at_ms);
        if noted.event.pause().is_none() && !later {
            events.remove(&key);
        }
    }

    /// The account event `run`'s error is to be built from when the run ends in error:
    /// a usage limit, a wait the request was held on, or a refusal or unreachable router
    /// that kept the request from being sent. A refusal the request went out despite
    /// explains nothing that happened next, so it builds nothing.
    pub(crate) fn account_wait(&self, session: &str, run: &str) -> Option<AccountEvent> {
        let event = self
            .account_events
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.to_owned(), run.to_owned()))
            .map(|noted| noted.event.clone())?;
        match &event {
            AccountEvent::Refused { withheld, .. } | AccountEvent::Unreachable { withheld } => {
                withheld.then_some(event)
            }
            AccountEvent::Capacity(_) | AccountEvent::Selection(_) | AccountEvent::Limit { .. } => {
                Some(event)
            }
        }
    }

    /// Lets `run` end on `limit`, the provider's word on its account, after a further
    /// question gave it no account to go on with.
    pub(crate) fn keep_limit(&self, session: &str, run: &str, limit: AccountEvent) {
        self.set_account_event(session, run, Some(limit));
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn capacity_pause(&self, session: &str, run: &str) -> Option<CapacityPause> {
        self.account_events
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.to_owned(), run.to_owned()))?
            .event
            .capacity_pause()
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn selection_wait(&self, session: &str, run: &str) -> Option<SelectionWait> {
        match &self
            .account_events
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.to_owned(), run.to_owned()))?
            .event
        {
            AccountEvent::Selection(wait) => Some(*wait),
            _ => None,
        }
    }

    /// Lock [`Relay::order`]. Its holder pushes to the outbox, which takes the store's
    /// writer, so it is never locked with the writer held: a thread inside a store write
    /// waiting for `order` while `order`'s holder waits for the writer would deadlock.
    pub(super) fn order(&self) -> std::sync::MutexGuard<'_, ()> {
        debug_assert!(
            !crate::runner::store::holds_writer(),
            "routing's order lock taken inside a store write"
        );
        self.order.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn set_account_event(&self, session: &str, run: &str, event: Option<AccountEvent>) {
        self.set_account_event_at(session, run, event, crate::now().0);
    }

    fn set_account_event_at(
        &self,
        session: &str,
        run: &str,
        event: Option<AccountEvent>,
        at_ms: u64,
    ) {
        self.set_account_event_with_origin(session, run, event, at_ms, &[]);
    }

    fn set_account_event_with_origin(
        &self,
        session: &str,
        run: &str,
        event: Option<AccountEvent>,
        at_ms: u64,
        origin: &[Value],
    ) {
        let causes = AccountWaitCauses {
            entries: origin.to_vec(),
            part: if matches!(
                event,
                Some(AccountEvent::Selection(_) | AccountEvent::Unreachable { .. })
            ) {
                self.cause_part()
            } else {
                None
            },
        };
        let mut events = self
            .account_events
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let key = (session.to_owned(), run.to_owned());
        let next = event.as_ref().and_then(AccountEvent::pause);
        let previous = match event {
            Some(event) => events.insert(
                key,
                Noted {
                    event,
                    at_ms,
                    causes: causes.clone(),
                },
            ),
            None => events.remove(&key),
        };
        if next != previous.as_ref().and_then(|noted| noted.event.pause())
            || (next.is_some()
                && previous
                    .as_ref()
                    .is_some_and(|noted| noted.causes != causes))
        {
            self.publish_account_status(session, run, next, causes);
        }
    }

    fn publish_account_status(
        &self,
        session: &str,
        run: &str,
        pause: Option<AccountPause>,
        causes: AccountWaitCauses,
    ) {
        if let Some(runner) = self.runner.get().and_then(std::sync::Weak::upgrade) {
            runner.capacity_status(session, run, pause, causes);
        }
    }

    /// Asks routing for the account of `run`, under the caller's routing decision when
    /// the run was started with one (`decision_id`, llm-runner's `route_decision_id`):
    /// routing then answers for that decision's provider and model, or refuses it by
    /// name (`unknown_decision`), and the runner never picks another account itself.
    /// Keep a chosen answer for the host's later requests in that run.
    #[cfg(any(test, feature = "test-seams"))]
    #[allow(clippy::too_many_arguments)]
    pub async fn select(
        self: &Arc<Self>,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
        decision_id: Option<&str>,
        admission_id: Option<String>,
        now: impl Fn() -> u64,
    ) -> Selection {
        let selection = self
            .select_with_hint(
                session,
                run,
                provider,
                model,
                hold_wait_max_s,
                None,
                decision_id,
                admission_id,
                now,
            )
            .await;
        self.remember_selection(session, run, provider, model, &selection);
        selection
    }

    /// The caller's hint only when routing declares that it reads one, using a fresh
    /// routing budget. Callers store the answer with the admission attempt so a
    /// repeated request asks the same question.
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) async fn warm_hint(&self, hint: Option<&str>) -> Option<String> {
        self.warm_hint_until(hint, tokio::time::Instant::now() + TIMEOUT)
            .await
    }

    /// The hint to send: the caller's hint only when routing declares that it reads
    /// one. The caller stores this answer with the admission attempt so a repeat of
    /// the same request asks the same question. Keeping a warm account can avoid an
    /// account switch that rewrites the conversation's prompt cache. A pending read
    /// gets at most 300 ms, counted inside the caller's existing routing deadline.
    pub(crate) async fn warm_hint_until(
        &self,
        hint: Option<&str>,
        deadline: tokio::time::Instant,
    ) -> Option<String> {
        let hint = hint?;
        let (module, mut capabilities) = tokio::time::timeout_at(deadline, self.provider.target())
            .await
            .ok()?
            .ok()?;
        if capabilities.is_none() {
            let bound = deadline.min(tokio::time::Instant::now() + WARM_HINT_WAIT);
            match tokio::time::timeout_at(bound, self.provider.wait_capabilities(&module)).await {
                Ok(names) => capabilities = names,
                Err(_) => {
                    if self
                        .hint_wait_warned
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(module.clone())
                    {
                        tracing::warn!(target: "routing", module,
                            "a warm-account hint was left out: routing's capabilities were not known in time");
                    }
                }
            }
        }
        capabilities
            .as_ref()
            .is_some_and(|names| {
                names.contains(cortexkit_role_routing::capabilities::ACCOUNT_WARM_CREDENTIAL)
            })
            .then(|| hint.to_owned())
    }

    #[cfg(any(test, feature = "test-seams"))]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn select_with_hint(
        self: &Arc<Self>,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
        warm_credential: Option<&str>,
        decision_id: Option<&str>,
        admission_id: Option<String>,
        now: impl Fn() -> u64,
    ) -> Selection {
        self.select_with_hint_until(
            session,
            run,
            provider,
            model,
            hold_wait_max_s,
            warm_credential,
            None,
            decision_id,
            admission_id,
            false,
            None,
            tokio::time::Instant::now() + TIMEOUT,
            now,
        )
        .await
    }

    /// Use the account question's absolute deadline, shared with its capability wait
    /// and any expired-admission retry, rather than starting another routing budget.
    #[cfg(any(test, feature = "test-seams"))]
    #[allow(clippy::too_many_arguments)]
    pub async fn select_with_hint_until(
        self: &Arc<Self>,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
        warm_credential: Option<&str>,
        candidates: Option<&Value>,
        decision_id: Option<&str>,
        admission_id: Option<String>,
        head_scope: bool,
        scope: Option<&SessionScope>,
        deadline: tokio::time::Instant,
        now: impl Fn() -> u64,
    ) -> Selection {
        self.select_with_fence_until(
            session,
            run,
            provider,
            model,
            hold_wait_max_s,
            warm_credential,
            candidates,
            decision_id,
            admission_id,
            head_scope,
            scope,
            None,
            Default::default(),
            false,
            None,
            deadline,
            now,
        )
        .await
    }

    /// The members that a question about an account takes only from a router that lists them.
    pub(crate) async fn extras_until(
        &self,
        head_scope: bool,
        requested_tier: cortexkit_role_llm_runner::service_tier::ServiceTier,
        refuses_limit: bool,
        deadline: tokio::time::Instant,
    ) -> Option<Extras> {
        if !head_scope && requested_tier.is_standard() && !refuses_limit {
            return Some(Extras::default());
        }
        let bound = deadline.min(tokio::time::Instant::now() + WARM_HINT_WAIT);
        match tokio::time::timeout_at(bound, self.provider.target()).await {
            Ok(Ok((module, listed))) => {
                self.extras(
                    &module,
                    listed,
                    head_scope,
                    requested_tier,
                    refuses_limit,
                    bound,
                )
                .await
            }
            _ => (!refuses_limit).then(Extras::default),
        }
    }

    async fn extras(
        &self,
        module: &str,
        mut listed: Option<BTreeSet<String>>,
        head_scope: bool,
        requested_tier: cortexkit_role_llm_runner::service_tier::ServiceTier,
        refuses_limit: bool,
        bound: tokio::time::Instant,
    ) -> Option<Extras> {
        if !head_scope && requested_tier.is_standard() && !refuses_limit {
            return Some(Extras::default());
        }
        if refuses_limit {
            listed = tokio::time::timeout_at(bound, self.provider.card_capabilities(module))
                .await
                .ok()
                .flatten();
        } else if listed.is_none() {
            listed = tokio::time::timeout_at(bound, self.provider.wait_capabilities(module))
                .await
                .ok()
                .flatten();
        }
        // A missing hint is harmless, but omitting the card policy could open an
        // approval. Only an actual declaration can identify an older router.
        if refuses_limit && listed.is_none() {
            return None;
        }
        let lists = |name: &str| listed.as_ref().is_some_and(|names| names.contains(name));
        Some(Extras {
            head_turn: head_scope && lists(cortexkit_role_routing::capabilities::ACCOUNT_HEAD_TURN),
            service_tier: !requested_tier.is_standard() && lists("service_tier"),
            no_card: refuses_limit && lists(crate::runner::spend_limit::ACCOUNT_FOR_CARD),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn select_recorded_until(
        self: &Arc<Self>,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
        warm_credential: Option<&str>,
        candidates: Option<&Value>,
        decision_id: Option<&str>,
        admission_id: Option<String>,
        head_scope: bool,
        scope: Option<&SessionScope>,
        fence: Option<SelectionFence>,
        requested_tier: cortexkit_role_llm_runner::service_tier::ServiceTier,
        refuses_limit: bool,
        extras: Option<Extras>,
        recorded: Option<&Value>,
        can_wait: bool,
        deadline: tokio::time::Instant,
        now: impl Fn() -> u64,
    ) -> Selection {
        let counters = &self.counters.account_for;
        let run_key = (session.to_owned(), run.to_owned());
        let no_choice_logged = self
            .no_choice_logged
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(run_key.clone())
            .or_default()
            .clone();
        counters.total.fetch_add(1, Ordering::Relaxed);
        let mut expired = false;
        // Where an attempt's headers came from, in routing's own words: `upstream` is a
        // response the provider itself sent. Routing takes only its named origins (a URL
        // refuses the whole observation), and it is claimed only for the provider whose
        // auth plugin is known to report the provider's own response headers.
        let origin = match provider {
            "anthropic" => Some("upstream".to_owned()),
            _ => None,
        };
        let id = recorded
            .and_then(|question| question["admission_id"].as_str().map(str::to_owned))
            .or(admission_id)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        self.wait_for_prior_observations(session, run, deadline)
            .await;
        let mut spend_denial = None;
        let mut spend_unchecked = None;
        let mut spend_card = false;
        let mut tier_sent = false;
        let mut question = None;
        let model_offer = fence.is_some_and(|fence| fence.model_offer);
        let mut refusal_causes = Vec::new();
        let mut model_failure_causes = None;
        let result = tokio::time::timeout_at(deadline, async {
            let (module, capabilities) = self.provider.target().await.map_err(|why| match why {
                Undiscovered::NoRouter => AccountForError::NoRouter,
                Undiscovered::Unavailable => AccountForError::Unavailable,
            })?;
            self.remember_cause_part(&module);
            let may_release = capabilities
                .as_ref()
                .is_none_or(|names| names.contains(account_release::KIND));
            let mut params = json!({
                "provider":provider,"model":model,"conversation_key":session,"admission_id":id
            });
            // The runner learned head status from the session's daemon-stamped scope.
            // Readers come first: an older router refuses unknown request members.
            let extras = match extras {
                Some(extras) => extras,
                None if recorded.is_some() => Extras::default(),
                None => {
                    let bound = deadline.min(tokio::time::Instant::now() + WARM_HINT_WAIT);
                    self.extras(
                        &module,
                        capabilities,
                        head_scope,
                        requested_tier,
                        refuses_limit,
                        bound,
                    )
                    .await
                    .ok_or(AccountForError::Unavailable)?
                }
            };
            if extras.head_turn {
                params["head_turn"] = json!(true);
            }
            if extras.no_card {
                crate::runner::spend_limit::no_card(&mut params);
            }
            if extras.service_tier {
                params["service_tier"] = json!(requested_tier);
                tier_sent = true;
            }
            // How long routing may hold this conversation on a blocked account. The auth
            // plugin computes it (its own wait setting, capped by when the account's
            // prompt cache expires); without it routing keeps its default.
            if let Some(seconds) = hold_wait_max_s {
                params["hold_wait_max_s"] = json!(seconds);
            }
            if let Some(credential) = warm_credential {
                params["warm_credential"] = json!(credential);
            }
            if let Some(candidates) = candidates {
                params["candidates"] = candidates.clone();
            }
            if let Some(decision) = decision_id {
                params["decision_id"] = json!(decision);
            }
            if let Some(recorded) = recorded {
                params = recorded.clone();
                tier_sent = params.get("service_tier").is_some();
            }
            let head_turn = params["head_turn"] == true;
            if may_release {
                question = account_release::Question::sent(
                    self,
                    (session, run),
                    &id,
                    &module,
                    deadline,
                    model_offer,
                );
            }
            let answer = call_account(
                self.provider.as_ref(),
                scope,
                &module,
                params.clone(),
                can_wait,
            )
            .await
            .map_err(CallFailure::into_account_error);
            if answer.is_ok() {
                if let Some(question) = &mut question {
                    question.mark_answered();
                }
            }
            if let Err(AccountForError::Refused(body)) = &answer {
                refusal_causes = crate::runner::causes::origin_causes(&body["detail"], &module);
                if let Some(code) = body["code"]
                    .as_str()
                    .filter(|_| fence.is_some_and(|fence| fence.model_offer || fence.model_trial))
                {
                    model_failure_causes = Some(model_change_refusal_causes(
                        code,
                        &body["detail"],
                        provider,
                        model,
                        &module,
                    ));
                }
                if self.spend_check_waits.load(Ordering::Relaxed) {
                    spend_unchecked = crate::runner::spend_wait::RoutingWait::from_refusal(
                        params.clone(),
                        body,
                        can_wait && self.takes_spending_unsettled(),
                    );
                }
                if body["code"] == cortexkit_role_budget::SPEND_LIMIT_REACHED {
                    spend_card = body["detail"]["card_id"].is_string();
                    let account_id = self
                        .recorded_choice(session, run, provider, model)
                        .map(|(choice, _)| choice.account_id);
                    spend_denial = RoutingSpendDenial::from_refusal(
                        &body["detail"],
                        {
                            params
                                .as_object_mut()
                                .expect("an account question")
                                .remove(crate::runner::spend_wait::ROUTING_CHOICE);
                            params
                        },
                        account_id,
                        &module,
                    );
                }
            }
            let answer = answer?;
            Ok::<_, AccountForError>((module, answer, head_turn))
        })
        .await;
        self.routing_outage.observe(
            "routing",
            matches!(&result, Ok(Ok(_)))
                || matches!(&result, Ok(Err(AccountForError::Refused(body))) if body["code"].is_string()),
        );
        let refused = match &result {
            Ok(Err(AccountForError::Refused(error))) => error["code"].as_str().map(str::to_owned),
            _ => None,
        };
        let unanswered = account_release::unanswered(&result);
        let refusal_reason = match &result {
            Ok(Err(AccountForError::Refused(error))) => error["detail"]["reason"]
                .as_str()
                .filter(|reason| usable_provider_code(reason))
                .map(str::to_owned),
            _ => None,
        };
        let keys_withheld = matches!(&result,
            Ok(Err(AccountForError::Refused(error)))
                if error["detail"]["cause"] == KEYS_WITHHELD);
        // Carried onto the run error as routing sent it, but only when it passes the same
        // token check as the refusal reason above (`usable_provider_code`: 1-64 lowercase
        // letters, digits, `.`, `_` or `-`); anything else is dropped as malformed.
        let limit_window = match &result {
            Ok(Err(AccountForError::Refused(error))) => error["detail"]["limit_window"]
                .as_str()
                .filter(|window| usable_provider_code(window))
                .map(str::to_owned),
            _ => None,
        };
        // Routing's answer for a provider id it doesn't know. Logged as a warning each
        // time: every such line is a provider name this relay should have sent under its
        // catalog id (`Runner::admit_selection` does that for the run's own model), and
        // routing's message names the id it would have known.
        let unknown_provider = matches!(&result,
            Ok(Err(AccountForError::Refused(error)))
                if error["code"] == "invalid_request" && error["detail"]["field"] == "provider");
        if unknown_provider {
            let said = match &result {
                Ok(Err(AccountForError::Refused(error)))
                    if recorded.is_none_or(|question| {
                        question
                            .get(crate::runner::spend_wait::ROUTING_CHOICE)
                            .is_none()
                    }) =>
                {
                    error["message"].as_str()
                }
                _ => None,
            };
            tracing::warn!(target: "routing", session_ref = session, run_id = run, provider, model,
                routing_said = said,
                "routing doesn't know the provider id it was asked about; no account was weighed, and the plugin is told no refusal");
        }
        let mut capacity = None;
        let mut saved_reset = false;
        let mut pool_reset = None;
        let (retry_after_secs, resets_at_ms) = match &result {
            Ok(Err(AccountForError::Refused(error))) if refused.is_some() => {
                let now_ms = now();
                let detail = &error["detail"];
                pool_reset = PoolReset::from_answer(detail);
                capacity = refused
                    .as_deref()
                    .and_then(|code| CapacityRefusal::of(code, detail, now_ms));
                saved_reset = capacity.is_some() && waits_for_saved_reset(detail);
                refusal_timing(detail, now_ms)
            }
            _ => (None, None),
        };
        let mut recorded_id = None;
        let mut committed_revision = None;
        let mut side_admission = false;
        let mut tier_chosen = None;
        let mut not_ready_delay_ms = None;
        let mut model_offer_limits = None;
        let mut model_offer_hold = None;
        let (outcome, counter, admission) = match result {
            // Routing answered an admission id it committed earlier and that expired
            // unstarted: the caller asks again under a new one.
            Ok(Ok((_, answer, _))) if answer["admission"]["state"] == "expired" => {
                expired = true;
                (
                    "expired",
                    &counters.unavailable,
                    Admission::Unavailable("expired"),
                )
            }
            Ok(Ok((_, answer, _)))
                if decision_id.is_some()
                    && answer["reason"]["decision_id"].as_str().is_some()
                    && answer["reason"]["decision_id"].as_str() != decision_id =>
            {
                (
                    "decision_mismatch",
                    &counters.refused,
                    Admission::Unavailable("decision_mismatch"),
                )
            }
            Ok(Ok((_, answer, _))) if !matches_account_answer(&answer, &id, decision_id) => (
                "malformed",
                &counters.malformed,
                Admission::Unavailable("malformed"),
            ),
            Ok(Ok((_, answer, _)))
                if decision_id.is_some()
                    && answer["pin"]["lease_valid_until_ms"]
                        .as_u64()
                        .is_some_and(|until| until <= now()) =>
            {
                (
                    "expired",
                    &counters.malformed,
                    Admission::Unavailable("expired"),
                )
            }
            Ok(Ok((module, answer, head_turn))) => {
                let account = &answer["account"];
                match (
                    account["account_id"].as_str(),
                    account["credential_id"].as_str(),
                ) {
                    (Some(account_id), Some(credential_id)) => {
                        if !requested_tier.is_standard() {
                            use cortexkit_role_llm_runner::service_tier::{
                                parse_request, ServiceTier,
                            };
                            tier_chosen = if tier_sent {
                                match parse_request(answer.get("service_tier_chosen")) {
                                    Ok(tier) if tier.is_none_or(|tier| tier <= requested_tier) => {
                                        Some(tier.unwrap_or_default())
                                    }
                                    _ => {
                                        counters.malformed.fetch_add(1, Ordering::Relaxed);
                                        return Selection::of(Admission::Unavailable("malformed"));
                                    }
                                }
                            } else {
                                Some(ServiceTier::Standard)
                            };
                        }
                        let Ok(budget_hold) = PlacedHold::from_answer(&answer, &id) else {
                            counters.malformed.fetch_add(1, Ordering::Relaxed);
                            return Selection::of(Admission::Unavailable("malformed"));
                        };
                        side_admission = fence.is_some_and(|fence| {
                            fence.side && (fence.held || budget_hold.is_some())
                        });
                        use crate::runner::run_params::{ModelLimits, RoutedLimits};
                        let limits = RoutedLimits::from_answer(&answer).map(|limits| ModelLimits {
                            provider,
                            model,
                            limits,
                        });
                        if model_offer {
                            model_offer_limits = limits.map(|limits| limits.limits);
                            model_offer_hold = budget_hold;
                        } else {
                            committed_revision = match self.commit_selection(
                                session,
                                run,
                                scope,
                                budget_hold.as_ref(),
                                Some(credential_id),
                                limits,
                                fence,
                                || {},
                            ) {
                                Ok(revision) => revision,
                                Err(why) => {
                                    counters.unavailable.fetch_add(1, Ordering::Relaxed);
                                    return Selection::of(Admission::Unavailable(why));
                                }
                            };
                        }
                        #[cfg(test)]
                        self.provider.before_recording_admission().await;
                        let choice = Choice {
                            account_id: account_id.to_owned(),
                            credential_id: credential_id.to_owned(),
                            paid_credits: answer["paid_credits"] == true,
                            method: account["method"].as_str().map(str::to_owned),
                            provider: account["provider"].as_str().map(str::to_owned),
                        };
                        let admitted = Admitted {
                            id: id.clone(),
                            chosen_at: now(),
                            used: false,
                            awaiting_model_request: model_offer,
                            model_retirement: Default::default(),
                            side: side_admission,
                            gateway_attempt: None,
                            head_turn,
                            account: choice.clone(),
                            decision_id: answer["reason"]["decision_id"]
                                .as_str()
                                .map(str::to_owned),
                            decision_lease_until_ms: decision_id
                                .and_then(|_| answer["pin"]["lease_valid_until_ms"].as_u64()),
                            run: run.into(),
                            session: Some(session.into()),
                            provider: provider.into(),
                            model: model.into(),
                            module,
                            origin,
                        };
                        // Routing hears that the admission started now, as its account is
                        // handed on, not when the plugin reports the request served: that
                        // report comes when the reply ends, and routing lets a
                        // reservation lapse that isn't started within a minute. The start
                        // also binds the run to the admission in routing's records. It
                        // says only that the account was handed on;
                        // which account then served the request is told by the served
                        // report ([`Relay::report`]).
                        //
                        // The start is only queued here, and before the admission is
                        // published below: a selection is on a model request's path and
                        // must never wait on the store ([`Relay::order`] has the rule).
                        // A task stores it, as does whoever next stores an observation.
                        if !model_offer {
                            self.queue_admission_start(session, &admitted);
                        }
                        let mut admissions =
                            self.admissions.lock().unwrap_or_else(|p| p.into_inner());
                        let list = &mut admissions.entry(run_key.clone()).or_default().held;
                        let runs = self
                            .no_choice_logged
                            .lock()
                            .unwrap_or_else(|p| p.into_inner());
                        // An answer still in flight when its run ends or its session
                        // retires cannot install a new fork-account pin.
                        if !model_offer
                            && !admitted.side
                            && runs
                                .get(&run_key)
                                .is_some_and(|flag| Arc::ptr_eq(flag, &no_choice_logged))
                        {
                            self.latest
                                .lock()
                                .unwrap_or_else(|p| p.into_inner())
                                .insert(session.into(), admitted.clone());
                        }
                        if !list.iter().any(|a| a.id == id) {
                            list.push(admitted);
                        }
                        if let Some(question) = question.take() {
                            question.admitted();
                        }
                        recorded_id = Some(id.clone());
                        ("chosen", &counters.chosen, Admission::Chosen(choice))
                    }
                    _ => (
                        "malformed",
                        &counters.malformed,
                        Admission::Unavailable("malformed"),
                    ),
                }
            }
            Ok(Err(AccountForError::Refused(error))) if error["code"] == "account_hold" => {
                let admission = match error["detail"]["until_ms"].as_u64() {
                    // A hold names no account: it is on the one routing admitted for this
                    // same run and route, if there is one. An account admitted for a run
                    // that has ended, or for another provider or model, is never offered.
                    Some(until) => {
                        let account = self
                            .recorded_choice(session, run, provider, model)
                            .filter(|(choice, _)| {
                                candidates
                                    .filter(|view| !view.is_null())
                                    .is_none_or(|view| {
                                        view["accounts"].as_array().is_some_and(|accounts| {
                                            accounts.iter().any(|account| {
                                                account["account_id"] == choice.account_id
                                                    && account["credential_id"]
                                                        == choice.credential_id
                                            })
                                        })
                                    })
                            })
                            .map(|(choice, id)| {
                                recorded_id = Some(id);
                                choice
                            });
                        Admission::Hold {
                            retry_after_ms: until.saturating_sub(now()),
                            account,
                        }
                    }
                    // A hold that doesn't say until when can't be waited out.
                    None => Admission::Unavailable("malformed"),
                };
                ("hold", &counters.hold, admission)
            }
            // Routing's own word that it chooses no accounts here, and the caller should use
            // its own credential: the same as having no router.
            Ok(Err(AccountForError::Refused(error)))
                if error["code"] == "account_selection_disabled" =>
            {
                ("selection_disabled", &counters.refused, Admission::NoRouter)
            }
            Ok(Err(AccountForError::Refused(error))) => match error["code"].as_str() {
                Some(code) => {
                    if code == "admission_conflict" {
                        // Final for this admission id: never asked again under it.
                        tracing::warn!(target: "routing", session_ref = session, run_id = run,
                            admission_id = %id, "routing refused a repeated admission id that it holds for another request");
                    }
                    (
                        "refused",
                        &counters.refused,
                        Admission::Refused(code.to_owned()),
                    )
                }
                // No routing code: the call never reached routing, or its reply was
                // unreadable.
                None => (
                    "unavailable",
                    &counters.unavailable,
                    Admission::Unavailable("unreachable"),
                ),
            },
            Ok(Err(AccountForError::NoRouter)) => {
                ("no_router", &counters.no_router, Admission::NoRouter)
            }
            Ok(Err(AccountForError::Unavailable)) => (
                "unavailable",
                &counters.unavailable,
                Admission::Unavailable("unreachable"),
            ),
            Ok(Err(AccountForError::Away { code, retry_ms })) => {
                not_ready_delay_ms = retry_ms;
                tracing::debug!(target: "routing", session_ref = session, run_id = run, provider, model,
                    code = %code,
                    "routing couldn't take the account request yet; no account was weighed, and the plugin is told no refusal");
                (
                    "unavailable",
                    &counters.unavailable,
                    Admission::Unavailable("routing_away"),
                )
            }
            Err(_) => (
                "timeout",
                &counters.timeout,
                Admission::Unavailable("timeout"),
            ),
        };
        if let Some(question) = question {
            if expired || refused.as_deref() == Some("admission_conflict") {
                question.expired().await;
            } else {
                let at_limit = refused.as_deref().is_some_and(|code| {
                    run_error_code(code)
                    == cortexkit_role_llm_runner::errors::provider_codes::ACCOUNT_LIMIT_EXHAUSTED
                });
                question
                    .finish(
                        unanswered
                            || spend_card
                            || spend_unchecked.is_some()
                            || capacity.is_some()
                            || at_limit
                            || model_offer
                            || outcome == "malformed",
                        unanswered,
                    )
                    .await;
            }
        }
        counter.fetch_add(1, Ordering::Relaxed);
        // One line per answer, so a session's moves between accounts can be read back
        // from the log: which account routing gave each request, or why it gave none.
        // The ids name a vault record; they are not credentials. The admission id is the
        // first part of the event id of every observation sent for this request, so the
        // "account observation delivered" lines below it in the log are this request's.
        let (account_id, credential_id) = match &admission {
            Admission::Chosen(choice) => (
                Some(choice.account_id.as_str()),
                Some(choice.credential_id.as_str()),
            ),
            _ => (None, None),
        };
        tracing::info!(target: "routing", session_ref = session, run_id = run, provider, model,
            outcome, account_id, credential_id, warm_hint_present = warm_credential.is_some(), routing_code = refused.as_deref(),
            admission_id = %id,
            "account request answered");
        if admission.choice().is_null() && !no_choice_logged.swap(true, Ordering::Relaxed) {
            tracing::info!(target: "routing", session_ref = session, run_id = run, outcome, "account selection returned no choice");
        }
        Selection {
            admission,
            billing_hold_until: None,
            admission_id: recorded_id,
            tier_chosen,
            model_offer_limits,
            model_offer_hold,
            model_failure_causes,
            spend_revision: committed_revision,
            spend_stop: None,
            spend_denial,
            spend_unchecked,
            side_admission,
            refused,
            refusal_reason,
            keys_withheld,
            refusal_causes,
            capacity,
            saved_reset,
            waited: false,
            retry_after_secs,
            resets_at_ms,
            limit_window,
            pool_reset,
            unknown_provider,
            expired,
            selection_wait: None,
            not_ready_delay_ms,
        }
    }

    async fn wait_for_prior_observations(
        &self,
        session: &str,
        run: &str,
        deadline: tokio::time::Instant,
    ) {
        let ids: Vec<_> = self
            .admissions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.to_owned(), run.to_owned()))
            .into_iter()
            .flat_map(|record| &record.held)
            .map(|a| a.id.clone())
            .collect();
        if ids.is_empty() {
            return;
        }
        let bound = deadline.min(tokio::time::Instant::now() + PRIOR_OBSERVATION_WAIT);
        let wait = tokio::time::timeout_at(bound, self.outbox.wait_for_admissions(ids)).await;
        match wait {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::warn!(target: "routing", session_ref = session, run_id = run, %error,
                "account_for could not check the run's pending observations; asking anyway")
            }
            Err(_) => tracing::debug!(target: "routing", session_ref = session, run_id = run,
                "account_for stopped waiting for the run's pending observations; asking anyway"),
        }
    }

    fn flush_starts(&self) {
        let _order = self.order();
        // Clear before draining: a start appended during the drain schedules another
        // flusher rather than being left waiting for a later report or stop.
        self.start_flusher_pending.store(false, Ordering::Release);
        self.store_starts();
    }

    /// Stores the pending starts while the caller holds `order`, without holding
    /// `starts` across any outbox write.
    fn store_starts(&self) {
        let starts = std::mem::take(&mut *self.starts.lock().unwrap_or_else(|p| p.into_inner()));
        for (session, admission) in starts {
            self.store_observation(
                &admission,
                "handed",
                "admission_started",
                json!({"run_id": admission.run}),
                false,
                Some(&session),
            );
        }
    }

    /// Stores one observation with `order` held by the caller.
    fn observe(&self, admission: &Admitted, sequence: &str, kind: &str, fields: Value) {
        self.store_observation(admission, sequence, kind, fields, false, None);
    }

    fn store_observation(
        &self,
        admission: &Admitted,
        sequence: &str,
        kind: &str,
        fields: Value,
        require_router_reply: bool,
        start_session: Option<&str>,
    ) {
        let change = match (kind, start_session) {
            ("admission_started", Some(session)) => admissions::Change::Start(session, admission),
            ("run_finished", _) => admissions::Change::Finish(admission),
            ("account_limit_exhausted", _) => admissions::Change::Limited(admission),
            ("signed_out" | "credential_refused" | "transient_backoff", _)
                if admission.decision_lease_until_ms.is_some() =>
            {
                admissions::Change::Limited(admission)
            }
            _ => admissions::Change::None,
        };
        self.persist_observation(
            admission,
            sequence,
            kind,
            fields,
            require_router_reply,
            change,
        );
    }

    fn persist_observation(
        &self,
        admission: &Admitted,
        sequence: &str,
        kind: &str,
        mut fields: Value,
        require_router_reply: bool,
        change: admissions::Change<'_>,
    ) -> bool {
        let counters = &self.counters.observations;
        counters.total.fetch_add(1, Ordering::Relaxed);
        let event_id = format!("{}:{sequence}:{kind}", admission.id);
        fields["kind"] = json!(kind);
        fields["admission_id"] = json!(admission.id);
        fields["event_id"] = json!(event_id);
        let observation = Queued {
            module: admission.module.clone(),
            event_id,
            kind: kind.to_owned(),
            params: fields,
            session: admission.session.clone(),
        };
        let now_ms = self.outbox.now_ms();
        let advertised = self
            .provider
            .capabilities(&observation.module)
            .is_some_and(|names| {
                names.contains(cortexkit_role_routing::capabilities::ROUTE_FACT_STREAM)
            });
        let limits_grant = matches!(change, admissions::Change::Limited(_));
        let stored = self.outbox.push(
            &observation,
            now_ms,
            advertised,
            require_router_reply,
            change,
        );
        if matches!(stored, Ok(Pushed::Repeat)) {
            counters.repeated.fetch_add(1, Ordering::Relaxed);
        }
        match stored {
            Ok(stored) => {
                if stored == Pushed::StoredAfterStop {
                    tracing::info!(target: "routing", module = %observation.module, event_id = %observation.event_id, kind = %observation.kind, "account observation stored after the stop began; kept for the next start if the stop doesn't send it");
                }
                if limits_grant {
                    self.limited
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(admission.id.clone());
                }
                true
            }
            Err(error) => {
                counters.unstored.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(target: "routing", module = %observation.module, event_id = %observation.event_id, admission_id = %admission.id, kind = %observation.kind, %error, "account observation could not be stored; dropped");
                false
            }
        }
    }

    /// Sends what the outbox still holds before the module exits. The module's stop calls
    /// this once its runs are sealed and its hosts stopped, so the run endings that
    /// sealing stored are among what it sends. Sending goes on in order, each observation
    /// once unless routing is away, until nothing is left to send or `deadline` passes;
    /// this returns when it has. What is still unsent then, the send the deadline cut
    /// short included, stays in the outbox for the next start: nothing is lost. A
    /// deadline already past sends nothing more. An observation made after this is
    /// stored like any other.
    pub async fn drain(self: &Arc<Self>, deadline: tokio::time::Instant) {
        let Some(mut worker) = self.worker.lock().unwrap_or_else(|p| p.into_inner()).take() else {
            return;
        };
        self.stopping.send_replace(Some(deadline));
        let held = self.outbox.held();
        let counters = &self.counters.observations;
        let (sent, refused, parked) = (
            counters.sent.load(Ordering::Relaxed),
            counters.refused.load(Ordering::Relaxed),
            counters.parked.load(Ordering::Relaxed),
        );
        let relay = self.clone();
        let closing = tokio::task::spawn_blocking(move || {
            relay.flush_starts();
            relay.outbox.close();
        });
        match tokio::time::timeout_at(deadline, async {
            closing.await?;
            (&mut worker).await
        })
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::warn!(target: "routing", %error, "the account observation task failed while draining; what it hadn't sent stays in the outbox for the next start");
            }
            Err(_) => worker.abort(),
        }
        tracing::info!(
            target: "routing",
            held,
            sent = counters.sent.load(Ordering::Relaxed) - sent,
            refused = counters.refused.load(Ordering::Relaxed) - refused,
            parked = counters.parked.load(Ordering::Relaxed) - parked,
            kept = self.outbox.held(),
            "account observation outbox drained for the stop; what is left is kept for the next start"
        );
    }

    pub(crate) fn report_gateway_signed_out(
        &self,
        session: &str,
        sequence: u64,
        account: &str,
        credential: &str,
        request_id: Option<&str>,
    ) {
        self.report_inner(
            session,
            &request_reports::report_key(&sequence.to_string(), request_id),
            &json!({"outcome":"signed_out","account_id":account,"credential_id":credential,
                "request_id":request_id}),
            true,
            None,
        );
    }

    pub(crate) fn remove_decision_leases(
        &self,
        session: &str,
        run: &str,
        account: &str,
        credential: &str,
    ) {
        let _order = self.order();
        let ids = self
            .admissions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&(session.to_owned(), run.to_owned()))
            .map_or_else(Vec::new, |record| {
                record
                    .held
                    .iter_mut()
                    .filter_map(|admission| {
                        if admission.account.account_id == account
                            && admission.account.credential_id == credential
                            && admission.decision_lease_until_ms.take().is_some()
                        {
                            Some(admission.id.clone())
                        } else {
                            None
                        }
                    })
                    .collect()
            });
        if !ids.is_empty() {
            self.store_starts();
            if let Err(error) = admissions::remove_decision_leases(self.outbox.store(), &ids) {
                tracing::warn!(target: "routing", session, run, %error, "could not discard a refused decision grant from the store");
            }
        }
    }

    fn match_report(&self, session: &str, id: Option<&str>) -> (Option<Admitted>, bool) {
        if let Some(admission) = id.and_then(|id| {
            self.request_reports
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .question(session, id)
                .map(|q| q.admission.clone())
        }) {
            return (Some(admission), true);
        }
        (
            self.latest
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(session)
                .cloned(),
            false,
        )
    }

    fn clear_served_events(
        &self,
        events: &mut AccountEvents,
        session: &str,
        run: Option<&str>,
        cleared: Option<&request_reports::Route>,
    ) {
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        // A report from an earlier request cannot resume an account wait. Only
        // a choice actually handed to the waiting caller proves that it can send.
        events.retain(|key, Noted { event, .. }| {
            if let Some(route) = admissions
                .get(key)
                .and_then(|record| record.limit_event.as_ref())
            {
                if matches!(event, AccountEvent::Limit { .. }) {
                    return cleared != Some(route);
                }
            }
            key.0 != session || run.is_some_and(|run| key.1 != run) || event.pause().is_some()
        });
        if let Some(route) = cleared {
            for record in admissions.values_mut() {
                if record.exhausted.as_ref().is_some_and(|(id, evidence)| {
                    record.held.iter().any(|a| {
                        a.id == *id
                            && a.account.credential_id == evidence.credential_id
                            && request_reports::Route::from(a) == *route
                    })
                }) {
                    record.exhausted = None;
                }
                if record.limit_event.as_ref() == Some(route) {
                    record.limit_event = None;
                }
            }
        }
    }

    fn report_inner(
        &self,
        session: &str,
        seq: &str,
        report: &Value,
        owned_gateway: bool,
        proof_run: Option<&str>,
    ) {
        // The times in a report are wall-clock times of whoever sent it. The outbox's clock
        // stands still while the computer sleeps, so it can't judge them.
        let now = crate::now().0;
        let _order = self.order();
        let id = request_reports::request_id(&report["request_id"]);
        let counters = &self.counters.reports;
        if proof_run.is_none() {
            counters.total.fetch_add(1, Ordering::Relaxed);
        }
        // One line for every report routing doesn't hear, and for every one it hears that
        // says more than "served": when an account stops being used, the log then shows
        // what the plugin said about it and what became of that. A served report that is
        // passed on is the ordinary case and is only counted. The credential ids name
        // vault records; they are not credentials.
        let backoff = report["kind"] == "transient_backoff";
        let outcome = if backoff {
            "transient_backoff"
        } else {
            report["outcome"].as_str().unwrap_or("unknown")
        };
        // Without both, a late report can be taken for the newest request's. One line per start
        // shows whether every plugin sends them.
        let numbered = id.is_some() && report["started_at_ms"].is_u64();
        if !numbered
            && !owned_gateway
            && proof_run.is_none()
            && counters.unnumbered.fetch_add(1, Ordering::Relaxed) == 0
        {
            tracing::info!(target: "routing", session_ref = session, outcome,
                request_id = id.is_some(), started_at_ms = report["started_at_ms"].is_u64(),
                "an auth plugin's report doesn't say which request it is about");
        }
        let unheard = |why: &str, admitted: Option<&Admitted>| {
            tracing::info!(target: "routing", session_ref = session, outcome, why,
                reported_credential = report["credential_id"].as_str(),
                admitted_credential = admitted.map(|a| a.account.credential_id.as_str()),
                "an auth plugin's report was not passed to routing");
        };
        if outcome == "auth_failed" {
            counters.ignored_auth_failed.fetch_add(1, Ordering::Relaxed);
            unheard("routing takes no sign-in failures from a plugin", None);
            return;
        }
        // Match the report and update its event together. A choice published in the
        // meantime can still clear its own event, but its event can't be erased here.
        let events = (outcome == "served").then(|| {
            self.account_events
                .lock()
                .unwrap_or_else(|p| p.into_inner())
        });
        let (admission, known) = self.match_report(session, id);
        if let Some(run) = proof_run {
            if !known || admission.as_ref().is_none_or(|a| a.run != run) {
                return;
            }
            counters.total.fetch_add(1, Ordering::Relaxed);
        }
        let Some(admission) = admission else {
            if let Some(mut events) = events {
                self.clear_served_events(&mut events, session, None, None);
            }
            counters
                .ignored_no_admission
                .fetch_add(1, Ordering::Relaxed);
            // A host whose plugin never asks routing reports every request this way, so
            // only a report that says more than "served" is worth a line.
            if outcome != "served" {
                unheard("routing admitted no account for this session", None);
            }
            return;
        };
        let another_account = report["account_id"] != admission.account.account_id.as_str()
            || (report
                .get("credential_id")
                .is_some_and(|c| !c.is_null() && *c != admission.account.credential_id.as_str()));
        // Only a served request is worth telling routing about on another account: a limit
        // or a refused key reported for an account routing didn't admit here can't be
        // attached to this admission.
        if another_account && outcome != "served" {
            counters
                .ignored_account_mismatch
                .fetch_add(1, Ordering::Relaxed);
            unheard(
                "it is about another account than routing admitted",
                Some(&admission),
            );
            return;
        }
        // `order` keeps reports ahead of the matching run_finished, and makes a
        // delayed report see that release removed its admission. The map lock is
        // released before any outbox write so selections never wait on the writer.
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let Some(recorded) = admissions
            .get_mut(&(session.into(), admission.run.clone()))
            .and_then(|record| record.held.iter_mut().find(|a| a.id == admission.id))
        else {
            counters.ignored_run_ended.fetch_add(1, Ordering::Relaxed);
            if outcome != "served" {
                unheard("its run has ended", Some(&admission));
            }
            return;
        };
        let route = request_reports::Route::from(&admission);
        if outcome == "served" && recorded.account == admission.account {
            recorded.used = true;
        }
        let chosen_before = admission.chosen_before(recorded);
        drop(admissions);
        let served = if outcome != "served" || another_account {
            request_reports::Served::NoLimit
        } else {
            let started = request_reports::report_time(&report["started_at_ms"], now);
            let restored_limit = admission.chosen_at == 0
                && self
                    .limited
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .contains(&admission.id);
            self.request_reports
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .served(
                    &route,
                    started.unwrap_or(admission.chosen_at),
                    restored_limit,
                    id.is_none() && started.is_some(),
                )
        };
        if let Some(mut events) =
            events.filter(|_| !matches!(served, request_reports::Served::Blocked))
        {
            self.clear_served_events(
                &mut events,
                session,
                known.then_some(admission.run.as_str()),
                matches!(served, request_reports::Served::Cleared).then_some(&route),
            );
        }
        match outcome {
            // The reply finished: routing hears which account served it, as an attempt
            // under the admission. (That the admission started it heard already, when
            // the account was handed on.)
            "served" if another_account => {
                // The plugin sent on an account of its own choosing, though routing had
                // admitted another. Routing is told which, so it stops choosing an
                // account the plugin has left; the response's headers are left out,
                // since they describe the other account and would be read as the
                // admitted one's.
                counters
                    .ignored_account_mismatch
                    .fetch_add(1, Ordering::Relaxed);
                tracing::info!(target: "routing", session_ref = session,
                    reported_credential = report["credential_id"].as_str(),
                    admitted_credential = %admission.account.credential_id,
                    "the plugin served a request on another account than routing admitted; routing is told which");
                let mut attempt = json!({"run_id": admission.run,
                    "served_account_id": report["account_id"]});
                if let Some(credential) = report["credential_id"].as_str() {
                    attempt["credential_id"] = json!(credential);
                }
                self.store_starts();
                self.observe(&admission, seq, "attempt", attempt);
            }
            "served" => {
                counters.served.fetch_add(1, Ordering::Relaxed);
                let mut attempt = json!({"run_id": admission.run,
                    "served_account_id": admission.account.account_id,
                    "credential_id": admission.account.credential_id});
                // Success can clear the block this admission was retesting. Only claim
                // it for the credential the plugin actually confirms, and only after
                // routing's describe has established that it reads the typed member.
                // An unknown capability snapshot keeps the legacy attempt unchanged.
                if !matches!(served, request_reports::Served::Blocked)
                    && report["credential_id"].as_str()
                        == Some(admission.account.credential_id.as_str())
                    && !admission.id.is_empty()
                    && !admission.account.account_id.is_empty()
                    && !admission.account.credential_id.is_empty()
                    && self
                        .provider
                        .capabilities(&admission.module)
                        .as_ref()
                        .is_some_and(|names| {
                            names.contains(
                                cortexkit_role_routing::capabilities::ACCOUNT_OBSERVE_SUCCESS,
                            )
                        })
                {
                    use cortexkit_role_routing::{
                        attempt::{AttemptOutcome, AttemptStatus},
                        observe::{AccountObserveRequest, ObserveKind},
                    };
                    attempt = serde_json::to_value(
                        AccountObserveRequest::new(
                            format!("{}:{seq}:attempt", admission.id),
                            ObserveKind::Attempt,
                        )
                        .with_admission_id(&admission.id)
                        .with_run_id(&admission.run)
                        .with_served_account_id(&admission.account.account_id)
                        .with_credential_id(&admission.account.credential_id)
                        .with_attempt_outcome(AttemptOutcome::new(AttemptStatus::Served)),
                    )
                    .expect("a typed account attempt serializes");
                }
                if let Some(headers) = report["headers"].as_object() {
                    let headers: serde_json::Map<String, Value> = headers
                        .iter()
                        .map(|(k, v)| (k.to_ascii_lowercase(), v.clone()))
                        .collect();
                    attempt["headers"] = json!(headers);
                    // Where those headers came from; it says nothing without them.
                    if let Some(origin) = &admission.origin {
                        attempt["upstream_origin"] = json!(origin);
                    }
                }
                self.store_starts();
                self.observe(&admission, seq, "attempt", attempt);
            }
            "exhausted" => {
                counters.exhausted.fetch_add(1, Ordering::Relaxed);
                // `window` is the limit's span; `pool` names the part of the account it
                // covers, in routing's own pool names, and no pool means the whole
                // account (routing's `account_limit_exhausted`). A report naming any
                // other span, or a pool outside routing's name alphabet, is dropped:
                // routing would read an unusable pool as the whole account.
                let limit_window = match report["window"].as_str() {
                    Some("5h") => "five_hour",
                    Some("7d") => "seven_day",
                    other => {
                        tracing::warn!(target: "routing", window = ?other, "dropped an exhausted report naming no known limit window");
                        return;
                    }
                };
                // A report with no reset time is forwarded as it is. The auth plugins
                // report a limit only when the refusing response's own headers confirm
                // it, so one without a reset is a confirmed limit whose end the provider
                // didn't state; routing holds such an account until a fresh quota
                // reading shows room, and needs no end time for that.
                let mut fields = json!({"limit_window": limit_window});
                match report.get("pool") {
                    None | Some(Value::Null) => {}
                    Some(Value::String(pool))
                        if (1..=64).contains(&pool.len())
                            && pool.bytes().all(|b| {
                                b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b)
                            }) =>
                    {
                        fields["pool"] = json!(pool);
                    }
                    Some(other) => {
                        tracing::warn!(target: "routing", pool = %other, "dropped an exhausted report naming an unusable pool");
                        return;
                    }
                }
                if let Some(reset) = report["resets_at"].as_u64() {
                    fields["resets_at_ms"] = json!(reset);
                    fields["resets_at_source"] = json!("header");
                }
                let observed = request_reports::report_time(&report["observed_at_ms"], now);
                let mut reports = self
                    .request_reports
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                let started = request_reports::report_time(&report["started_at_ms"], now);
                if !reports.take_limit(
                    route.clone(),
                    request_reports::LimitReport {
                        session,
                        id,
                        sent: started.or(chosen_before),
                        observed,
                        now,
                        pooled: fields["pool"].is_string(),
                    },
                ) {
                    return;
                }
                let mut exhausted = continuation::ExhaustedAccount::new(
                    &admission.account.credential_id,
                    &admission.account.account_id,
                    limit_window,
                    observed.unwrap_or(now),
                );
                exhausted.pool = fields["pool"].as_str().map(str::to_owned);
                exhausted.resets_at_ms = fields["resets_at_ms"].as_u64();
                exhausted.retry_after_s = report["retry_after_s"].as_u64();
                if let Some(id) = id.filter(|_| known) {
                    reports.note_evidence(session, id, exhausted.clone());
                }
                drop(reports);
                // Older host accessors strip the continue marker. A confirmed limit
                // still ends reuse before the plugin's next question.
                if let Some(record) = self
                    .admissions
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .get_mut(&(session.to_owned(), admission.run.clone()))
                {
                    if self.account_reuse_enabled() {
                        record.forget_credential(&admission.account.credential_id);
                    }
                    record.exhausted = Some((admission.id.clone(), exhausted));
                    record.limit_event = Some(route);
                }
                self.set_account_event_at(
                    session,
                    &admission.run,
                    Some(AccountEvent::Limit {
                        pool_reset: None,
                        resets_at_ms: report["resets_at"].as_u64(),
                        status: report["status"]
                            .as_u64()
                            .and_then(|status| u16::try_from(status).ok()),
                        limit_window: Some(limit_window),
                    }),
                    observed.unwrap_or(now),
                );
                tracing::info!(target: "routing", session_ref = session,
                    credential = %admission.account.credential_id, limit_window,
                    has_reset = report["resets_at"].as_u64().is_some(),
                    "an auth plugin's limit report is passed to routing");
                self.store_starts();
                self.store_observation(
                    &admission,
                    seq,
                    "account_limit_exhausted",
                    fields,
                    true,
                    None,
                );
            }
            // The provider refused the key itself for a reason that outlasts the request,
            // such as a prepaid balance that is spent. That is a fact about the
            // credential, not a usage window, so routing hears `credential_refused` with
            // the provider's own code and parks the key for every runner.
            "credential_refused" => {
                // Only an API key is condemned this way. A subscription sign-in that is
                // refused needs signing in again, and blocking it would take a working
                // account from every runner.
                if !admission
                    .account
                    .method
                    .as_deref()
                    .is_some_and(|method| REFUSABLE_METHODS.contains(&method))
                {
                    tracing::warn!(target: "routing", method = ?admission.account.method, "dropped a credential_refused report for an account that is not an API key");
                    return;
                }
                // The code is the provider's structured one, which routing records and
                // shows. A report without one could be a plugin's reading of an error
                // message, and parking a key on that is the guess routing refuses.
                let Some(code) = report["provider_code"]
                    .as_str()
                    .filter(|code| usable_provider_code(code))
                else {
                    tracing::warn!(target: "routing", provider = %admission.provider, "dropped a credential_refused report naming no usable provider code");
                    return;
                };
                counters.credential_refused.fetch_add(1, Ordering::Relaxed);
                tracing::info!(target: "routing", session_ref = session,
                    credential = %admission.account.credential_id, provider_code = code,
                    "an auth plugin's refused-key report is passed to routing");
                self.store_starts();
                self.observe(
                    &admission,
                    seq,
                    "credential_refused",
                    json!({"provider_code": code}),
                );
            }
            "signed_out" if owned_gateway => {
                if let Some(record) = self
                    .admissions
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .get_mut(&(session.to_owned(), admission.run.clone()))
                {
                    record.forget_credential(&admission.account.credential_id);
                }
                self.store_starts();
                self.store_observation(&admission, seq, "signed_out", json!({}), true, None);
            }
            "transient_backoff" if backoff => {
                if !self
                    .provider
                    .capabilities(&admission.module)
                    .is_some_and(|names| {
                        names.contains(cortexkit_role_routing::capabilities::OBSERVE_BACKOFF)
                    })
                {
                    counters
                        .ignored_backoff_unsupported
                        .fetch_add(1, Ordering::Relaxed);
                    unheard("routing does not declare observe_backoff", Some(&admission));
                    return;
                }
                let Some(retry_at_ms) = report["retry_at_ms"].as_u64() else {
                    unheard("it names no usable retry time", Some(&admission));
                    return;
                };
                let mut fields = json!({"run_id": admission.run,
                    "served_account_id": admission.account.account_id, "retry_at_ms": retry_at_ms});
                if let Some(credential) = report["credential_id"].as_str() {
                    fields["credential_id"] = json!(credential);
                }
                match report.get("provider_code") {
                    None | Some(Value::Null) => {}
                    Some(Value::String(code))
                        if !code.is_empty() && code.chars().count() <= 128 =>
                    {
                        fields["provider_code"] = json!(code);
                    }
                    Some(_) => {
                        unheard("it names no usable provider code", Some(&admission));
                        return;
                    }
                }
                self.store_starts();
                self.store_observation(&admission, seq, "transient_backoff", fields, true, None);
            }
            _ => {}
        }
    }

    /// A gateway dispatch replaces the previous attempt's evidence. Its answer supplies
    /// receipt timing if this request, rather than a later retry, ends the run.
    pub(crate) fn note_gateway_attempt(&self, session: &str, attempt: GatewayAttempt) {
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let latest = self.latest.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(admission) = latest.get(session) {
            if let Some(recorded) = admissions
                .get_mut(&(session.into(), admission.run.clone()))
                .and_then(|record| record.held.iter_mut().find(|a| a.id == admission.id))
            {
                recorded.gateway_attempt = Some(attempt);
            }
        }
    }

    /// A provider's rate-limit refusal of a request on a routed account, from the module's
    /// own gateway: routing hears `account_limit_exhausted` for the matching
    /// admission, under a report's checks (the refused account is that admission's, and
    /// its run still holds it). It counts among the reports, as `exhausted`.
    pub(crate) fn rate_limited_for(
        &self,
        session: &str,
        sequence: u64,
        limit: &RateLimited,
        id: Option<&str>,
        started: Option<u64>,
        observed: Option<u64>,
    ) {
        // The wall clock, as for a plugin's report.
        let now = crate::now().0;
        let _order = self.order();
        let counters = &self.counters.reports;
        counters.total.fetch_add(1, Ordering::Relaxed);
        let (admission, known) = self.match_report(session, id);
        let Some(admission) = admission else {
            counters
                .ignored_no_admission
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        if admission.account != limit.account {
            counters
                .ignored_account_mismatch
                .fetch_add(1, Ordering::Relaxed);
            return;
        }
        // As for a report: stored ahead of the run's run_finished, and dropped once the
        // run has released its admissions.
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let Some(record) = admissions
            .get_mut(&(session.into(), admission.run.clone()))
            .filter(|record| record.held.iter().any(|a| a.id == admission.id))
        else {
            counters.ignored_run_ended.fetch_add(1, Ordering::Relaxed);
            return;
        };
        let chosen_before = record
            .held
            .iter()
            .find_map(|held| (held.id == admission.id).then(|| admission.chosen_before(held))?);
        let started = started.and_then(|at| request_reports::report_time(&json!(at), now));
        counters.exhausted.fetch_add(1, Ordering::Relaxed);
        let route = request_reports::Route::from(&admission);
        let observed = observed.filter(|t| *t > 0 && *t <= now.saturating_add(5_000));
        let mut reports = self
            .request_reports
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if !reports.take_limit(
            route.clone(),
            request_reports::LimitReport {
                session,
                id,
                sent: started.or(chosen_before),
                observed,
                now,
                pooled: limit.pool.is_some(),
            },
        ) {
            return;
        }
        // The evidence a continuation names. Routing takes only these two windows there; a
        // limit without one is followed by an ordinary account question.
        if let Some(window @ ("five_hour" | "seven_day")) = limit.limit_window {
            let mut exhausted = continuation::ExhaustedAccount::new(
                &admission.account.credential_id,
                &admission.account.account_id,
                window,
                observed.unwrap_or(now),
            );
            exhausted.pool = limit.pool.clone();
            exhausted.resets_at_ms = limit.resets_at.map(|(at_ms, _)| at_ms);
            if let Some(id) = id.filter(|_| known) {
                reports.note_evidence(session, id, exhausted.clone());
            }
            record.exhausted = Some((admission.id.clone(), exhausted));
        }
        drop(reports);
        record.limit_event = Some(route);
        if self.account_reuse_enabled() && limit.limit_window.is_some() {
            record.forget_credential(&admission.account.credential_id);
        }
        drop(admissions);
        let mut fields = json!({});
        if let Some(window) = limit.limit_window {
            fields["limit_window"] = json!(window);
        }
        if let Some(pool) = &limit.pool {
            fields["pool"] = json!(pool);
        }
        if let Some((at_ms, source)) = limit.resets_at {
            fields["resets_at_ms"] = json!(at_ms);
            fields["resets_at_source"] = json!(source.as_str());
        }
        if !limit.headers.is_empty() {
            fields["headers"] = json!(limit.headers);
            if let Some(origin) = &admission.origin {
                fields["upstream_origin"] = json!(origin);
            }
        }
        // The gateway classifies a limit only from the provider's HTTP 429.
        self.set_account_event(
            session,
            &admission.run,
            Some(AccountEvent::Limit {
                pool_reset: None,
                resets_at_ms: limit.resets_at.map(|(at_ms, _)| at_ms),
                status: Some(429),
                limit_window: limit.limit_window,
            }),
        );
        self.store_starts();
        self.observe(
            &admission,
            &request_reports::report_key(&sequence.to_string(), id),
            "account_limit_exhausted",
            fields,
        );
    }

    #[cfg(test)]
    fn rate_limited(&self, session: &str, sequence: u64, limit: &RateLimited) {
        self.rate_limited_for(session, sequence, limit, None, None, None);
    }

    /// A company gateway refused the credential of the current, still-held admission.
    /// Ordinary plugin reports cannot construct this observation, and subscriptions
    /// retain their existing vault-refresh and terminal-error handling.
    pub(crate) fn gateway_credential_refused(
        &self,
        session: &str,
        sequence: u64,
        refusal: &GatewayCredentialRefused,
    ) {
        let _order = self.order();
        let Some(admission) = self
            .latest
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session)
            .cloned()
        else {
            return;
        };
        if admission.account != refusal.account
            || admission.account.method.as_deref() != Some(GATEWAY_METHOD)
        {
            return;
        }
        let admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        if !admissions
            .get(&(session.into(), admission.run.clone()))
            .is_some_and(|record| record.held.iter().any(|a| a.id == admission.id))
        {
            return;
        }
        drop(admissions);
        self.store_starts();
        self.observe(
            &admission,
            &request_reports::report_key(&sequence.to_string(), Some(&refusal.request_id)),
            "credential_refused",
            refusal
                .provider_code
                .as_deref()
                .filter(|code| usable_provider_code(code))
                .map_or_else(|| json!({}), |code| json!({"provider_code":code})),
        );
    }

    /// Releases every admission of `run`: routing hears `run_finished` for each.
    pub(crate) fn run_finished(&self, session: &str, run: &str) {
        self.release(session, run, None);
    }

    /// `run` ended as `end` says, its terminal record committed. Routing first hears why
    /// on the admission its final attempt went out on. A proved ChatGPT usage limit is
    /// reported if routing has not already heard of it for that admission. A transient
    /// provider failure or an ordinary rate limit can send `transient_backoff`. A run whose API
    /// key the provider refused sends `credential_refused`, so routing stops handing that
    /// key out to anyone. Then the run's admissions are released as
    /// [`Relay::run_finished`] does. Separately, a committed terminal run takes back
    /// its unresolved account questions; a plan pause leaves them open.
    pub(crate) fn run_ended(&self, session: &str, run: &str, end: &RunEnd) {
        self.release(session, run, Some(end));
    }

    /// Release one abandoned choice, even if a start has already been queued.
    pub(crate) fn unused(&self, session: &str, ask: &str) {
        let _order = self.order();
        let released = {
            let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
            let Some((key, index)) = admissions.iter().find_map(|(key, record)| {
                (key.0 == session)
                    .then(|| record.held.iter().position(|a| a.id == ask && !a.used))
                    .flatten()
                    .map(|index| (key.clone(), index))
            }) else {
                return;
            };
            let record = admissions
                .get_mut(&key)
                .expect("the admission was found under this lock");
            let released = record.held.remove(index);
            record.reusable.retain(|_, id| id != ask);
            if record.held.is_empty() {
                admissions.remove(&key);
            }
            let mut latest = self.latest.lock().unwrap_or_else(|p| p.into_inner());
            if latest.get(session).is_some_and(|a| a.id == ask) {
                latest.remove(session);
            }
            released
        };
        self.limited
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(ask);
        self.store_starts();
        self.observe_unused(&released);
    }

    fn observe_unused(&self, admission: &Admitted) {
        self.observe(
            admission,
            "end",
            "run_finished",
            json!({
                "run_id": admission.run, "terminal_reason": "not_sent",
            }),
        );
    }

    fn release(&self, session: &str, run: &str, end: Option<&RunEnd>) {
        self.stop_card_questions(session, run);
        let _order = self.order();
        let run_key = (session.to_owned(), run.to_owned());
        self.no_choice_logged
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&run_key);
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let released = admissions.remove(&run_key).unwrap_or_default().held;
        self.request_reports
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .release(session, run);
        let mut ending = None;
        // A run that returned to a model can end on a reused admission, rather
        // than the last admission that was created.
        let last = end.and_then(|_| {
            if !self.account_reuse_enabled() {
                return released.iter().rfind(|a| !a.awaiting_model_request);
            }
            self.latest
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(session)
                .filter(|a| a.run == run)
                .and_then(|latest| released.iter().find(|a| a.id == latest.id))
                .or_else(|| released.iter().rfind(|a| !a.awaiting_model_request))
        });
        if let (Some(last), Some(end)) = (last, end) {
            let limit_reported = self
                .limited
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(&last.id);
            if let Some(fields) = end.chatgpt_limit().filter(|_| !limit_reported) {
                ending = Some(("account_limit_exhausted", fields));
            } else if let Some(retry_at_ms) = end
                .backoff_until()
                .filter(|_| !matches!(last.gateway_attempt, Some(GatewayAttempt::AwaitingResponse)))
            {
                ending = Some(("transient_backoff", json!({"retry_at_ms": retry_at_ms})));
            } else if let Some(retry_at_ms) = end
                .rate_limit_until(last.gateway_attempt)
                .filter(|_| !limit_reported)
            {
                tracing::info!(target: "routing", session_ref = session, run_id = run, provider = %last.provider, "the ending 429 was not reported by the host; backing off the account");
                ending = Some(("transient_backoff", json!({"retry_at_ms": retry_at_ms})));
            } else if !limit_reported && end.credential_refused() {
                match last.account.method.as_deref() {
                    Some(method) if REFUSABLE_METHODS.contains(&method) => {
                        ending = Some(("credential_refused", json!({})));
                    }
                    // A refused sign-in pauses for signing in again, and routing has no
                    // block to apply for it.
                    Some(_) => {}
                    // Without the method, an API key can't be told from a sign-in, and
                    // blocking a sign-in that only needs renewing would take a working
                    // account away from every runner.
                    None => {
                        tracing::info!(target: "routing", session_ref = session, run_id = run, "credential refusal not reported: routing named no sign-in method for the admission");
                    }
                }
            }
        }
        // Every account selection locks `admissions`. `observe` stores into the outbox and
        // can wait for the store's single writer, so `admissions` is released first:
        // otherwise one ending run behind a slow write stalls every session's selection.
        // Keep `order` through the pushes so an ending's backoff/refusal and releases
        // stay together, and a report cannot pass its live-admission check after release.
        drop(admissions);
        self.set_account_event(session, run, None);
        // Queued ahead of the `run_finished` observations below. The outbox delivers in
        // order, so routing applies the backoff or refusal while it still counts this run
        // against the account, before `run_finished` frees it.
        self.store_starts();
        if let (Some(last), Some((kind, fields))) = (last, ending) {
            self.observe(last, "end", kind, fields);
        }
        for admission in released {
            if admission.awaiting_model_request {
                self.release_unstarted_model(&admission);
            } else {
                self.observe(&admission, "end", "run_finished", json!({"run_id":run}));
            }
            self.limited
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&admission.id);
        }
        self.release_terminal_questions(&run_key);
    }

    /// Forget a retired session's fork-account pin. Keep last choices for sessions
    /// that can still be used as fork bases after a run ends.
    pub(crate) fn session_retired(store: &crate::runner::store::Store, session: &str) {
        let relay = store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if let Some(relay) = relay {
            relay
                .legacy_spend_warned
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(session);
            let mut runs = relay
                .no_choice_logged
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            runs.retain(|(found, _), _| found != session);
            relay
                .latest
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(session);
        }
    }
}

impl Drop for Relay {
    /// A relay dropped without a stop's drain, as in a crash, sends nothing more: what it
    /// hadn't sent stays in the outbox, and the next relay opened on the store sends it.
    fn drop(&mut self) {
        if let Some(worker) = self
            .worker
            .get_mut()
            .unwrap_or_else(|p| p.into_inner())
            .take()
        {
            worker.abort();
        }
    }
}

/// Why sending moves past an observation, as its row is parked under: neither routing
/// away nor routing's own word on it, and sending it again now would meet the same
/// answer.
mod parked_for {
    /// The row itself couldn't be read back from the outbox, so it was never sent.
    pub(super) const UNREADABLE_ROW: &str = "unreadable_row";
    /// Prefixes the daemon's code when the daemon refused it for a reason no wait
    /// changes ([`super::DaemonRefusal::Park`]).
    pub(super) const DAEMON_REFUSED: &str = "daemon_refused";
}

/// How routing took one observation.
enum Sent {
    /// Routing has it: it answered, possibly that it already had it.
    Delivered { duplicate: bool },
    /// Routing itself refused it: its code and the field it named (`detail.field`).
    Refused { code: String, field: Option<String> },
    /// Routing, or the daemon in front of it, is away: the daemon's code (see
    /// [`daemon_refusal`]), or the call got no answer (`unreachable`) or none in time
    /// (`timeout`). Also when routing itself says that it can't take the observation yet, as
    /// it does in its first seconds.
    Away(String),
    /// There is no usable acknowledgement; try again without holding up other rows.
    NoAcknowledgement,
    /// Sending it again would meet the same answer: why, as its row is parked under.
    Park(String),
}

impl Sent {
    fn of(result: Result<Result<Value, CallFailure>, tokio::time::error::Elapsed>) -> Self {
        match result {
            Ok(Ok(answer)) if answer["observation"].is_object() => Self::Delivered {
                duplicate: answer["observation"]["duplicate"] == true,
            },
            Ok(Ok(_)) | Ok(Err(CallFailure::Unreadable)) => Self::NoAcknowledgement,
            Ok(Err(CallFailure::Refused(refusal))) => match refusal["code"].as_str() {
                Some(code)
                    if code == NOT_READY
                        || retry_class(code, &refusal["detail"]) != RetryClass::Permanent =>
                {
                    Self::Away(code.to_owned())
                }
                Some(code) => Self::Refused {
                    code: code.to_owned(),
                    field: refusal["detail"]["field"].as_str().map(str::to_owned),
                },
                // A refusal that names no code isn't routing's: nothing answered.
                None => Self::Away("unreachable".to_owned()),
            },
            Ok(Err(CallFailure::Daemon(refusal))) => match refusal["code"].as_str() {
                Some(code) => match daemon_refusal(code) {
                    DaemonRefusal::Away => Self::Away(code.to_owned()),
                    DaemonRefusal::Park => {
                        Self::Park(format!("{}:{code}", parked_for::DAEMON_REFUSED))
                    }
                },
                None => Self::Away("unreachable".to_owned()),
            },
            Ok(Err(CallFailure::Unreachable | CallFailure::ScopeEnded)) => {
                Self::Away("unreachable".to_owned())
            }
            Ok(Err(CallFailure::ScopeUnavailable)) => Self::Away("scope_unavailable".to_owned()),
            Err(_) => Self::Away("timeout".to_owned()),
        }
    }
}

/// Sends the outbox's observations to routing one at a time, in the order they were
/// stored, each bounded by [`TIMEOUT`], and deletes each once routing has it or itself
/// refused it. While routing is away the same observation is sent again after a pause
/// ([`pause`]), to routing's module as discovered again, and none behind it is tried.
/// An observation that would meet the same answer again, or that can't be read back,
/// is parked and sending moves on. Once a stop has set a drain deadline, nothing is
/// sent past it, and the task ends when the outbox has nothing left to send or the
/// deadline passes: what is unsent stays in the outbox.
async fn send_observations(
    transport: Arc<dyn Provider>,
    counters: Arc<Counters>,
    outbox: Arc<outbox::Outbox>,
    mut stopping: tokio::sync::watch::Receiver<DrainDeadline>,
) {
    let counters = &counters.observations;
    // The last pause taken, while sends keep failing to reach anyone.
    let mut backoff = None;
    // Whether the last send found routing away.
    let mut away = false;
    // Whether routing's module is to be discovered again before the next send: routing
    // was away, and may be back reinstalled or under another id.
    let mut rediscover = false;
    // The routing module found by the last such discovery, which every row goes to from
    // then on; until one, each row goes to the module that admitted it.
    let mut target: Option<String> = None;
    // While a backlog of more than [`PACE_ABOVE`] waits, at most one observation every
    // 10 ms: routing applies each through its account writer, and a backlog sent at once
    // would queue every account question behind it.
    let mut pace = tokio::time::interval(Duration::from_millis(10));
    pace.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Run scopes a scoped send reached nothing under while the same observation reached
    // routing without it: later observations under those scopes go out unscoped at once,
    // so a backlog of a freed session's observations costs one failed send, not one each.
    let mut gone_scopes: Vec<Arc<thalamus_harness_support::management::SessionScope>> = Vec::new();
    loop {
        if stopping
            .borrow()
            .is_some_and(|deadline| deadline <= tokio::time::Instant::now())
        {
            return;
        }
        let row = match outbox.storage(|outbox| outbox.next()).await {
            Ok(Next::Send(row)) => row,
            Ok(Next::Done) => return,
            Ok(Next::Wait(retry)) => {
                tokio::select! {
                    () = outbox.stored() => continue,
                    () = async {
                        match retry {
                            Some(at) => tokio::time::sleep_until(at).await,
                            None => std::future::pending().await,
                        }
                    } => continue,
                    () = drain_deadline(&mut stopping) => return,
                }
            }
            Err(error) => {
                tracing::warn!(target: "routing", %error, "could not read the routing observation outbox; trying again");
                if !pause(&mut backoff, &mut stopping).await {
                    return;
                }
                continue;
            }
        };
        if stopping
            .borrow()
            .is_some_and(|deadline| deadline <= tokio::time::Instant::now())
        {
            return;
        }
        let observation = &row.observation;
        if row.reply_retry_expired(outbox.now_ms()) {
            let expired = row.clone();
            match outbox.storage(move |outbox| outbox.remove(&expired)).await {
                Ok(()) => {
                    tracing::warn!(target: "routing", event_id = %observation.event_id, kind = %observation.kind,
                        "account observation lost after a day without a usable acknowledgement");
                }
                Err(error) => {
                    tracing::warn!(target: "routing", event_id = %observation.event_id, %error,
                        "could not remove an expired account observation; trying again");
                    if !pause(&mut backoff, &mut stopping).await {
                        return;
                    }
                }
            }
            continue;
        }
        if row.unreadable {
            // Sent as it reads back it would be some other observation, or none: it is
            // kept as stored instead.
            counters.parked.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(target: "routing", seq = row.seq, event_id = %observation.event_id, reason = parked_for::UNREADABLE_ROW, "an account observation in the outbox could not be read back; parked until the next start, not sent");
            let seq = row.seq;
            if let Err(error) = outbox
                .storage(move |outbox| outbox.park(&row, parked_for::UNREADABLE_ROW))
                .await
            {
                tracing::warn!(target: "routing", seq, %error, "could not park an unreadable account observation; the next start reads it again");
            }
            continue;
        }
        if observation.kind == account_release::KIND {
            if !account_release::deliver(
                transport.as_ref(),
                &outbox,
                row,
                &mut backoff,
                &mut stopping,
            )
            .await
            {
                return;
            }
            continue;
        }
        let stream_row = row.clone();
        let stream = outbox
            .storage(move |outbox| {
                Ok(outbox.stream_deadline(&stream_row).map(|until| {
                    (
                        until,
                        outbox.delivery_changes(),
                        outbox.delivery(&stream_row),
                    )
                }))
            })
            .await
            .unwrap_or_default();
        if let Some((until, mut changed, delivery)) = stream {
            // Routing reads the stream itself and treats a direct twin as a duplicate.
            // Keep the durable row until the bus acknowledges it; an unavailable bus
            // or a bounded wait must still fall back to the existing direct sender.
            // Subscribe before reading the persisted result so an acknowledgement
            // between the read and the wait cannot be missed.
            match delivery {
                Ok(crate::fact_events::Delivery::Acknowledged) => {
                    let acked = row.clone();
                    if let Err(error) = outbox.storage(move |outbox| outbox.remove(&acked)).await {
                        tracing::warn!(target: "routing", event_id = %observation.event_id, %error, "could not remove a bus-acknowledged observation; the next start sends it directly");
                    }
                    continue;
                }
                Ok(crate::fact_events::Delivery::Pending)
                    if tokio::time::Instant::now() < until =>
                {
                    tokio::select! {
                        () = async {
                            if let Some(changed) = changed.as_mut() {
                                let _ = changed.changed().await;
                            }
                        } => continue,
                        () = tokio::time::sleep_until(until) => continue,
                        () = drain_deadline(&mut stopping) => return,
                    }
                }
                _ => {
                    tracing::info!(target: "routing", event_id = %observation.event_id, reason = "bus publish unacknowledged or unavailable", "routing observation falls back to direct delivery");
                }
            }
        }
        if rediscover {
            let found = tokio::select! {
                biased;
                found = tokio::time::timeout(TIMEOUT, transport.discover()) => found,
                () = drain_deadline(&mut stopping) => return,
            };
            match found {
                Ok(Ok(module)) => {
                    target = Some(module);
                    rediscover = false;
                }
                // No routing module can be named yet: routing is still away.
                Ok(Err(_)) | Err(_) => {
                    if !pause(&mut backoff, &mut stopping).await {
                        return;
                    }
                    continue;
                }
            }
        }
        let module = target.as_deref().unwrap_or(&observation.module);
        if outbox.held() > PACE_ABOVE && stopping.borrow().is_none() {
            pace.tick().await;
        }
        if stopping
            .borrow()
            .is_some_and(|deadline| deadline <= tokio::time::Instant::now())
        {
            return;
        }
        let scope = row
            .scope
            .as_ref()
            .filter(|scope| !gone_scopes.iter().any(|gone| gone == *scope));
        let result = tokio::select! {
            // A send that finished is taken as answered even when the deadline has just
            // passed. One the deadline cut short stays in the outbox: routing may have it,
            // and sending it again at the next start is answered as a duplicate.
            biased;
            result = tokio::time::timeout(
                TIMEOUT,
                call(transport.as_ref(), scope.map(|scope| &**scope), module, "route.account_observe", observation.params.clone()),
            ) => result,
            () = drain_deadline(&mut stopping) => return,
        };
        // The scope is what failed when no connection opens under it, or the daemon refuses
        // the call for a reason that names the scope. It isn't when routing itself answered.
        let answered = matches!(&result, Ok(Err(CallFailure::Refused(_))));
        let mut sent = Sent::of(result);
        // An observation needs no run scope: routing matches it to its admission by id.
        // The run's scope can be gone by the time it is sent (a provider's child session
        // freed after its run), and a scoped send that can't be carried would then hold
        // every observation behind it. So a scoped send that reaches nothing is tried once
        // more without the scope; if routing is away for that send too, the row waits as
        // any other.
        if let Some(scope) = scope.filter(|_| !answered && matches!(sent, Sent::Away(_))) {
            let unscoped = tokio::select! {
                biased;
                result = tokio::time::timeout(
                    TIMEOUT,
                    call(transport.as_ref(), None, module, "route.account_observe", observation.params.clone()),
                ) => result,
                () = drain_deadline(&mut stopping) => return,
            };
            let retried = Sent::of(unscoped);
            if !matches!(retried, Sent::Away(_)) {
                tracing::warn!(target: "routing", event_id = %observation.event_id, kind = %observation.kind,
                    "an account observation couldn't be sent under its run's scope; sent without it");
                gone_scopes.push(scope.clone());
                if gone_scopes.len() > 256 {
                    gone_scopes.remove(0);
                }
            }
            sent = retried;
        }
        if !matches!(sent, Sent::Away(_)) {
            backoff = None;
        }
        if away && matches!(sent, Sent::Delivered { .. } | Sent::Refused { .. }) {
            away = false;
            tracing::info!(target: "routing", %module, held = outbox.held(), "routing answers again; sending the account observations that waited");
        }
        let settle_row = row.clone();
        let admission_id = observation.params["admission_id"].as_str();
        let settled = match sent {
            Sent::Away(reason) => {
                counters.away.fetch_add(1, Ordering::Relaxed);
                if observation.params["terminal_reason"] == "not_sent" {
                    tracing::warn!(target: "routing", %module, admission_id, %reason, "could not return an unused account admission; the outbox will retry");
                }
                if !away {
                    away = true;
                    tracing::info!(target: "routing", %module, event_id = %observation.event_id, %reason, held = outbox.held(), "routing is away; account observations wait in the outbox");
                }
                rediscover = true;
                if !pause(&mut backoff, &mut stopping).await {
                    return;
                }
                continue;
            }
            Sent::Delivered { duplicate } => {
                counters.sent.fetch_add(1, Ordering::Relaxed);
                if duplicate {
                    counters.duplicate.fetch_add(1, Ordering::Relaxed);
                }
                // One line per observation routing took, so what routing was told about
                // a request, and when, can be read here without asking routing's owner.
                tracing::info!(target: "routing", event_id = %observation.event_id, kind = %observation.kind, duplicate, "account observation delivered");
                outbox
                    .storage(move |outbox| outbox.remove(&settle_row))
                    .await
            }
            Sent::Refused { code, field } => {
                counters.refused.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(target: "routing", %module, event_id = %observation.event_id, admission_id, kind = %observation.kind, reason = %code, field = field.as_deref().unwrap_or(""), "account observation failed; not retried");
                outbox
                    .storage(move |outbox| outbox.remove(&settle_row))
                    .await
            }
            Sent::NoAcknowledgement => {
                if let Err(error) = outbox
                    .storage(move |outbox| outbox.defer_reply(&settle_row))
                    .await
                {
                    tracing::warn!(target: "routing", event_id = %observation.event_id, %error,
                        "could not schedule an account observation's next try; trying again");
                    if !pause(&mut backoff, &mut stopping).await {
                        return;
                    }
                } else {
                    counters.parked.fetch_add(1, Ordering::Relaxed);
                }
                continue;
            }
            Sent::Park(reason) => {
                counters.parked.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(target: "routing", %module, event_id = %observation.event_id, admission_id, kind = %observation.kind, %reason, "account observation would meet the same answer again; parked until the next start");
                outbox
                    .storage(move |outbox| outbox.park(&settle_row, &reason))
                    .await
            }
        };
        if let Err(error) = settled {
            tracing::warn!(target: "routing", event_id = %observation.event_id, %error, "could not record an account observation's answer in the outbox; the next start sends it again");
        }
    }
}

/// Pauses sending after a send or an outbox read that reached nothing: first for
/// [`AWAY_BACKOFF_FIRST`], then each time twice as long as the last, up to
/// [`AWAY_BACKOFF_MAX`]. False when the stop's drain deadline passed first.
async fn pause(
    backoff: &mut Option<Duration>,
    stopping: &mut tokio::sync::watch::Receiver<DrainDeadline>,
) -> bool {
    let wait = backoff.map_or(AWAY_BACKOFF_FIRST, |last: Duration| {
        (last * 2).min(AWAY_BACKOFF_MAX)
    });
    *backoff = Some(wait);
    tokio::select! {
        () = tokio::time::sleep(wait) => true,
        () = drain_deadline(stopping) => false,
    }
}

/// Resolves once a stop's drain deadline has passed, and never while the module runs.
async fn drain_deadline(stopping: &mut tokio::sync::watch::Receiver<DrainDeadline>) {
    let deadline = match stopping.wait_for(Option::is_some).await {
        Ok(deadline) => *deadline,
        // The relay is gone without a stop: nothing will ever set a deadline.
        Err(_) => None,
    };
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}
