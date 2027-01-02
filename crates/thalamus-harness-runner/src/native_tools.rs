//! Frozen owner catalogs and the module-owned execution/Push route.
use crate::management::SharedLedger;
use crate::tool_result;
use async_trait::async_trait;
use cortexkit_role_llm_runner::tool_routes::{ToolRoute, ToolRoutes};
use cortexkit_role_tool_provider::{
    catalog::{
        check_reply, reply_deadline_ms_with_keepalive, CatalogAnswer, CatalogRequest, CatalogTool,
    },
    errors::{is_transient, withdraw_retry_delay_ms, WITHDRAW_PENDING},
    result::ResultFormat,
    withdraw::{CompletedResult, StartedOutcome, WithdrawAnswer, WithdrawArguments},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, Weak},
    time::Duration,
};
use thalamus_harness::contract::*;
use tokio::sync::{mpsc, oneshot, watch, Mutex};

// The provider protocol recommends no wait budget for ordinary tools. Use this
// fallback only when the owner omitted reply metadata, never instead of a declaration.
pub const UNDECLARED_REPLY_MS: u64 = 120_000;
pub const RELAY_MARGIN_MS: u64 = 5_000;
/// The `module_id` a catalog gives a tool the runner itself defines, such as
/// `submit_result`, which the plugin answers without calling any provider.
pub const RUNNER_TOOL_MODULE: &str = "thalamus-harness";

#[cfg(any(test, feature = "test-seams"))]
pub mod open_test_support;

pub const DISCOVERY_MS: u64 = 30_000;
pub const OUTCOME_UNKNOWN_MESSAGE: &str =
    "this call may have run; check its effects before repeating it";

/// What the model reads when the provider kept a held call's answer no longer than it had
/// promised and the runner came too late for it.
pub const ANSWER_EXPIRED_MESSAGE: &str =
    "this call's answer expired before it could be read; the call may have run, so check its effects before repeating it";

fn unknown_message() -> String {
    OUTCOME_UNKNOWN_MESSAGE.into()
}

/// The message of the unknown outcome `outcome`, by the cause it was recorded with.
pub fn unknown_message_of(outcome: &Value) -> &'static str {
    if outcome["detail"]["cause"] == "expired" {
        ANSWER_EXPIRED_MESSAGE
    } else {
        OUTCOME_UNKNOWN_MESSAGE
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Outcome {
    Completed {
        result: Value,
    },
    ProviderUnavailable {
        provider: String,
        message: String,
    },
    ProviderError {
        code: String,
        message: String,
        detail: Value,
    },
    DeadlineExceeded,
    Cancelled,
    OutcomeUnknown {
        code: String,
        #[serde(default = "unknown_message")]
        message: String,
        #[serde(default, skip_serializing_if = "Value::is_null")]
        detail: Value,
        /// Local transport evidence, not part of the stored or host-visible result.
        #[serde(skip)]
        route_end: Option<subc_client_rs::consumer::RouteEndReason>,
    },
    /// The head tool lane must recover this call after the announced reconnect: from a
    /// result the provider kept for it, or by sending it again when the tool is safe to repeat.
    #[serde(skip)]
    UpgradeCutoff,
    SessionScopeMissing,
}
impl Outcome {
    pub fn unknown(code: impl Into<String>, detail: Value) -> Self {
        Self::unknown_with_route_end(code, detail, None)
    }

    pub fn unknown_with_route_end(
        code: impl Into<String>,
        detail: Value,
        route_end: Option<subc_client_rs::consumer::RouteEndReason>,
    ) -> Self {
        Self::OutcomeUnknown {
            code: code.into(),
            message: unknown_message(),
            detail,
            route_end,
        }
    }

    fn unavailable_for(module_id: &str) -> Self {
        Self::ProviderUnavailable {
            provider: module_id.into(),
            message: format!("provider_unavailable: {module_id}"),
        }
    }
    fn unavailable() -> Self {
        Self::unavailable_for("daemon")
    }

    /// The answer of a call that a restart or a stop kept from being sent: it never ran.
    pub(crate) fn cut_by_restart() -> Self {
        Self::ProviderError {
            code: "call_not_run".into(),
            message: "A restart cut the step that asked for this call before it was sent, so it did not run and is safe to repeat.".into(),
            // The plugins of a person's own apps repeat such a call by themselves.
            detail: json!({"reason": "restart"}),
        }
    }
}

/// What a catalog failure's log line says about an outcome: its kind, its code where it
/// has one, the module an unavailable provider names, the field a refusal names, and for an
/// unknown outcome the cause the route recorded. A field and a cause only when they are
/// short identifiers. Never a provider's message or the rest of its detail, which can carry
/// anything the provider put there.
fn logged_outcome(outcome: &Outcome) -> String {
    match outcome {
        Outcome::Completed { .. } => "completed".into(),
        Outcome::ProviderUnavailable { provider, .. } => {
            format!("provider_unavailable provider={provider}")
        }
        Outcome::ProviderError { code, detail, .. } => {
            match detail["field"].as_str().filter(|field| identifier(field)) {
                Some(field) => format!("provider_error code={code} field={field}"),
                None => format!("provider_error code={code}"),
            }
        }
        Outcome::DeadlineExceeded => "deadline_exceeded".into(),
        Outcome::Cancelled => "cancelled".into(),
        Outcome::OutcomeUnknown { code, detail, .. } => {
            match detail["cause"].as_str().filter(|cause| identifier(cause)) {
                Some(cause) => format!("outcome_unknown code={code} cause={cause}"),
                None => format!("outcome_unknown code={code}"),
            }
        }
        Outcome::UpgradeCutoff => "upgrade_cutoff".into(),
        Outcome::SessionScopeMissing => "session_scope_missing".into(),
    }
}

/// Whether `value` is a short name, such as a code, that can go into a log line. Free text
/// that a provider wrote is not.
fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 40
        && value.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
}

/// serde's message for a catalog answer that didn't decode, with each double-quoted
/// value replaced by `"…"`. serde quotes a string it found in the input that way, so
/// no string value from the answer reaches the log. Field names (in backticks), numbers
/// and single characters stay as serde wrote them, so the line still names the member
/// that failed.
fn logged_decode_error(error: &serde_json::Error) -> String {
    let mut logged = String::new();
    let (mut quoted, mut escaped) = (false, false);
    for c in error.to_string().chars() {
        if quoted {
            match (escaped, c) {
                (true, _) => escaped = false,
                (false, '\\') => escaped = true,
                (false, '"') => quoted = false,
                _ => {}
            }
        } else if c == '"' {
            quoted = true;
            logged.push_str("\"…\"");
        } else {
            logged.push(c);
        }
    }
    logged
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<serde_json::Map<String, Value>>,
    #[serde(default)]
    pub allow: Allow,
    /// The provider module that owns this entry: the entry is fetched from exactly that
    /// module. A fetch-plan item names its provider this way.
    pub module_id: String,
}
impl Default for Allow {
    fn default() -> Self {
        Self::All(All::All)
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum Allow {
    Names(Vec<String>),
    All(All),
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub enum All {
    #[serde(rename = "all")]
    All,
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Registration {
    pub module_id: String,
    pub preset: Option<String>,
    pub names: Vec<String>,
    pub dropped: Vec<String>,
}
/// What came with the code when a provider refused its catalog.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct CatalogRefusal {
    pub message: Option<String>,
    pub field: Option<String>,
    pub causes: Vec<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "error", rename_all = "snake_case")]
pub enum OpenSessionError {
    NativePresetInvalid {
        module_id: String,
        preset: String,
    },
    NativeToolNameCollision {
        name: String,
    },
    NativeCatalogUnavailable {
        module_id: String,
    },
    NativeCatalogRefused {
        module_id: String,
        code: String,
        said: Box<CatalogRefusal>,
    },
    ScopeNotCarrier,
}

#[async_trait]
pub trait Route: Send + Sync {
    async fn request(&self, body: Value, timeout: Duration) -> Result<Value, Outcome>;
    /// Execute a tool rather than issuing a control request on the route.
    async fn request_tool(&self, body: Value, timeout: Duration) -> Result<Value, Outcome> {
        self.request(body, timeout)
            .await
            .map_err(|outcome| match outcome {
                Outcome::DeadlineExceeded => {
                    Outcome::unknown("deadline_exceeded", json!({"cause": "deadline"}))
                }
                other => other,
            })
    }
    /// Whether this route was opened with the `tool-result/v1` consumer capability.
    fn declares_tool_result_v1(&self) -> bool {
        false
    }
    /// The provider and runner both opted into progress and cancellation on this route.
    fn call_keepalive(&self) -> bool {
        false
    }
    /// Personal routes enforce their own reply limit so it can pause for a question.
    fn pauses_reply_clock(&self) -> bool {
        false
    }
    /// Execute a tool for a model. The answer still has to pass the result's hooks and the
    /// cut ([`result_intake`]).
    async fn request_model_tool(
        &self,
        body: Value,
        timeout: Duration,
    ) -> Result<ProviderReply, ToolFailure> {
        self.request_tool(body, timeout)
            .await
            .map(ProviderReply::new)
            .map_err(ToolFailure::from)
    }
    async fn close(&self);
    fn is_closed(&self) -> bool {
        false
    }
    /// The scope epoch of this route's successful open, not the one its caller first asked for.
    fn scope_epoch(&self) -> Option<u64> {
        None
    }
}
pub struct OpenedRoute {
    pub route: Arc<dyn Route>,
    pub pushes: mpsc::Receiver<Value>,
}

/// A failed open, before any request could reach the provider. Keep the daemon's
/// refusal separate from the outcome callers historically returned for that failure.
#[derive(Debug, Clone)]
pub struct RouteOpenError {
    pub outcome: Outcome,
    pub refusal: Option<Box<RouteRefusal>>,
}

#[derive(Debug, Clone)]
pub struct RouteRefusal {
    /// No code means the daemon itself could not be reached.
    pub code: Option<String>,
    pub detail: Value,
}

impl RouteRefusal {
    fn away(&self) -> bool {
        self.code.as_ref().is_none_or(|code| {
            crate::absent::absence(code, &self.detail) == crate::absent::Absence::Away
        })
    }
}

impl From<Outcome> for RouteOpenError {
    fn from(outcome: Outcome) -> Self {
        Self {
            outcome,
            refusal: None,
        }
    }
}

impl RouteOpenError {
    pub(crate) fn withdraw_outcome(self) -> Outcome {
        // A regular tool open can flatten a typed refusal to unavailable. Keep the
        // code here so a withdrawal can tell a terminal refusal from a lost route.
        match self.refusal.and_then(|refusal| refusal.code) {
            Some(code) => Outcome::ProviderError {
                code,
                message: String::new(),
                detail: Value::Null,
            },
            None => self.outcome,
        }
    }
}

/// A failed lane freeze, including a provider's route-open refusal when its catalog
/// request could not be sent. HeadTools uses this evidence to let the host retry
/// before a tool-call record is written.
#[derive(Debug, Clone)]
pub(crate) struct FreezeError {
    reason: OpenSessionError,
    unreached: Option<Box<(String, RouteRefusal)>>,
}

impl From<OpenSessionError> for FreezeError {
    fn from(reason: OpenSessionError) -> Self {
        Self {
            reason,
            unreached: None,
        }
    }
}

impl FreezeError {
    /// Why the freeze failed, for a log line: the reason, and the module that refused
    /// the route open with the daemon's code. The refusal's detail is left out, since
    /// it can carry the refusing module's own text.
    pub(crate) fn cause(&self) -> String {
        match self.unreached.as_deref() {
            Some((module, refusal)) => format!(
                "{:?} unreached={module} code={}",
                self.reason,
                refusal.code.as_deref().unwrap_or("daemon_unreachable")
            ),
            None => format!("{:?}", self.reason),
        }
    }

    /// The module whose catalog route the daemon wouldn't open, when that module is to
    /// be waited for rather than failed: the daemon calls it away, or answers
    /// `target_unavailable` whatever its `expected_back` says. A module that the daemon
    /// stops to move it elsewhere is reported as not expected back, yet returns within
    /// seconds, so at lane open that verdict is not taken as final. Other refusals
    /// (`module_removed`, a scope refusal) keep failing the lane.
    pub(crate) fn absent_module(&self) -> Option<&str> {
        self.unreached.as_deref().and_then(|(module, refusal)| {
            (refusal.away()
                || refusal.code.as_deref() == Some(subc_protocol::error_codes::TARGET_UNAVAILABLE))
            .then_some(module.as_str())
        })
    }
}
#[async_trait]
pub trait Provider: Send + Sync {
    /// Ask whether an old call's root chat still owns its scope, after its route fails to open.
    async fn legacy_late_scope(
        &self,
        _bind: &subc_protocol::BindIdentity,
        _scope: &crate::management::SessionScope,
    ) -> crate::scope_epochs::LegacyScope {
        crate::scope_epochs::LegacyScope::Pending
    }
    async fn modules(&self) -> Result<Vec<String>, Outcome>;
    /// Whether the current watched listing includes this tool provider, if known.
    /// Idle late reads use it without starting or waiting for catalog discovery.
    fn tool_provider_listed(&self, _module_id: &str) -> Option<bool> {
        None
    }

    /// The current provider's description slot, without opening a route or waiting for discovery.
    fn late_results_declaration(&self, _module_id: &str) -> Option<Arc<LateResultsDeclaration>> {
        None
    }

    /// Learn the declaration on a route already opened for another purpose.
    async fn learn_late_results(&self, module_id: &str, route: &dyn Route) {
        if let Some(declaration) = self.late_results_declaration(module_id) {
            declaration.learn(route).await;
        }
    }

    /// Modules whose manifest declares `system-text-default/v1`: they answer a
    /// `system_text` item that names no preset with their default text. A provider
    /// without daemon access knows of none.
    async fn system_text_default_modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(Vec::new())
    }
    /// Modules whose manifest declares `capability` in `capabilities.provides`, such as
    /// `call-yield/v1` (it serves `tool.yield`) or `stop-session/v1` (it serves
    /// `tool.stop_session`). A provider without daemon access knows of none.
    async fn modules_providing(&self, _capability: &str) -> Result<Vec<String>, Outcome> {
        Ok(Vec::new())
    }
    /// The execution mode each tool declares in the manifest its module registered with
    /// the daemon, as `(module id, tool name, mode)`: whether a call of the tool whose
    /// result was lost may be run again. A provider without daemon access knows none,
    /// and a tool with no known mode counts as mutating.
    async fn execution_modes(
        &self,
    ) -> Result<Vec<(String, String, subc_protocol::manifest::ExecutionMode)>, Outcome> {
        Ok(Vec::new())
    }
    /// Open a route to tool module `module_id` under `scope`, bound for one session as
    /// `bind` says ([`tool_bind`]). Daemon-backed routes require a bind identity.
    async fn open(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome>;

    /// Like `open`, retaining evidence that a failure happened before a request was
    /// sent. Providers without that evidence keep their existing failure behaviour.
    async fn open_detailed(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, RouteOpenError> {
        self.open(module_id, bind, scope).await.map_err(Into::into)
    }

    /// Open a catalog route as the session's own route. A provider stand-in can
    /// distinguish catalog opens from dispatch opens here, not by their bind identity.
    async fn open_catalog(
        &self,
        module_id: &str,
        bind: &subc_protocol::BindIdentity,
        scope: &crate::management::SessionScope,
    ) -> Result<OpenedRoute, RouteOpenError> {
        self.open_detailed(module_id, Some(bind), Some(scope)).await
    }

    /// Open a session's call route that opts into `reply_custody` at bind (tool-provider
    /// §3, §7.1): a keyed call on it keeps running when the route closes for any reason
    /// but scope end, and its outcome is also kept on the provider's late-results feed.
    /// The default is for stand-ins that advertise no opt-ins. A daemon-backed provider
    /// must override it so the route-open request carries the opt-in.
    async fn open_custody(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, RouteOpenError> {
        self.open_detailed(module_id, bind, scope).await
    }

    /// [`Self::open_detailed`], for one request that asks the module to let a held call go
    /// (tool-provider `held-release/v1`).
    async fn open_release(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, RouteOpenError> {
        self.open_detailed(module_id, bind, scope).await
    }
    /// Open a fork route, which cannot accept held or yielded replies. The default
    /// is for stand-ins that advertise no opt-ins. A daemon-backed provider must
    /// override it so the route-open request does not advertise support for held
    /// replies or call yields.
    async fn open_fork(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, RouteOpenError> {
        self.open_detailed(module_id, bind, scope).await
    }
}

/// Whether one incarnation describes both operations of the late-results feed.
#[derive(Default)]
pub struct LateResultsDeclaration(tokio::sync::OnceCell<bool>);

impl LateResultsDeclaration {
    fn serves(&self) -> Option<bool> {
        self.0.get().copied()
    }

    async fn learn(&self, route: &dyn Route) {
        use cortexkit_role_tool_provider::{describe::check_describe, ops, PROVIDES};

        let _ = self
            .0
            .get_or_try_init(|| async {
                let reply = route
                    .request(
                        json!({"name": ops::ROLE_DESCRIBE, "arguments": {}}),
                        LATE_DESCRIBE_BUDGET,
                    )
                    .await
                    .map_err(|_| ())?;
                let body = reply.get("result").unwrap_or(&reply);
                let describe = check_describe(body).map_err(|_| ())?;
                let major = describe.major(PROVIDES).ok_or(())?;
                Ok::<_, ()>(major.serves(ops::LATE_RESULTS) && major.serves(ops::LATE_RESULTS_ACK))
            })
            .await;
    }
}

const LATE_DESCRIBE_BUDGET: Duration = Duration::from_millis(500);

async fn learn_late_results(provider: &dyn Provider, module_id: &str, route: &dyn Route) {
    // Missing or slow discovery must not turn a successful catalog read into a refusal.
    let _ = tokio::time::timeout(
        LATE_DESCRIBE_BUDGET,
        provider.learn_late_results(module_id, route),
    )
    .await;
}

/// The harness name a tool route binds with when its session's identity isn't recorded:
/// OpenCode 2, the module's default harness. A tool module may trust a (module, harness)
/// pair, and every session with a recorded identity binds its own harness instead
/// ([`tool_bind`]).
pub(crate) fn tool_harness() -> &'static str {
    crate::runner::host::OPENCODE2
}

/// The identity a session's routes bind with: its harness and its session id, as its
/// compaction route binds too.
#[derive(Clone, Debug)]
pub struct SessionBind {
    pub identity: subc_protocol::BindIdentity,
    pub(crate) providers: BTreeMap<String, subc_protocol::BindIdentity>,
}

impl SessionBind {
    pub fn new(harness: &str, session: &str) -> Self {
        Self {
            identity: subc_protocol::BindIdentity::new(harness, session),
            providers: BTreeMap::new(),
        }
    }

    pub(crate) fn for_provider(&self, module: &str) -> &subc_protocol::BindIdentity {
        self.providers.get(module).unwrap_or(&self.identity)
    }
}

/// The identity a session's tool and command routes bind with, to every module: the
/// session's own harness and session id. A module keys state such as background tasks,
/// undo history, or saved notes by it. A module serving several roles sees one session
/// under one identity. A session moved here from another
/// host (an agent's long-lived conversation, imported with its history) keeps its
/// session id but not its harness, so its routes never look like the old host's copy of
/// the session, which may still run: a background task's completion must reach the moved
/// session, not wake the old copy. Without a known session identity the route binds
/// [`tool_harness`] and the host's session id.
pub(crate) fn tool_bind(
    host_session: &str,
    bind: Option<&SessionBind>,
) -> subc_protocol::BindIdentity {
    match bind {
        Some(bind) => bind.identity.clone(),
        None => subc_protocol::BindIdentity::new(tool_harness(), host_session),
    }
}

pub(crate) fn tool_bind_for(
    host_session: &str,
    bind: Option<&SessionBind>,
    module: &str,
) -> subc_protocol::BindIdentity {
    bind.map(|bind| bind.for_provider(module).clone())
        .unwrap_or_else(|| tool_bind(host_session, None))
}

/// Reaches tool modules through the daemon. A route names no project: each session's
/// route opens under that session's scope, which carries its folder.
pub struct SubcProvider {
    connection_file: PathBuf,
    upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
    questions: Option<Arc<questions::Book>>,
}
impl SubcProvider {
    pub fn with_upgrade(
        connection_file: PathBuf,
        upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
    ) -> Arc<Self> {
        Arc::new(Self {
            connection_file,
            upgrade,
            questions: None,
        })
    }

    pub fn personal(
        connection_file: PathBuf,
        upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
    ) -> Arc<Self> {
        Arc::new(Self {
            connection_file,
            upgrade,
            questions: Some(Arc::new(questions::Book::default())),
        })
    }

    pub fn questions(&self) -> Option<&questions::Book> {
        self.questions.as_deref()
    }

    async fn open_capabilities(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
        capabilities: &[&str],
    ) -> Result<OpenedRoute, RouteOpenError> {
        let epoch_refused = |error: &RouteOpenError| {
            let code = error
                .refusal
                .as_ref()
                .and_then(|refusal| refusal.code.as_deref());
            code.is_some_and(crate::scope_epochs::refused_for_epoch)
        };
        let attempt = || {
            self.upgrade
                .scopes
                .open(scope, epoch_refused, |scope| async move {
                    let scope = scope.as_ref();
                    subc_route::open(self, module_id, bind, scope, capabilities).await
                })
        };
        if !self.upgrade.ready().await {
            return Err(Outcome::unavailable_for(module_id).into());
        }
        let generation = self.upgrade.generation();
        let result = attempt().await;
        if result.is_err() && self.upgrade.cut_off(generation) && self.upgrade.ready().await {
            return attempt().await;
        }
        result
    }

    /// The daemon's list of modules, from the copy that the whole module keeps.
    pub async fn catalog(&self) -> Result<Value, Outcome> {
        if !self.upgrade.ready().await {
            return Err(Outcome::unavailable());
        }
        let generation = self.upgrade.generation();
        let result = self
            .upgrade
            .catalog
            .read_generation(&self.connection_file, generation)
            .await;
        if result.is_err() && self.upgrade.cut_off(generation) && self.upgrade.ready().await {
            return self
                .upgrade
                .catalog
                .read_generation(&self.connection_file, self.upgrade.generation())
                .await;
        }
        result
    }
}
mod legacy_late_scope;
use crate::scope_epochs::LegacyScope;
use legacy_late_scope::LegacyWait;
mod provider_wait;
pub mod questions;
pub(crate) mod result_intake;
pub(crate) mod saved_outputs;
mod stop;
mod unstored;
pub(crate) use unstored::release_late;
pub mod subc_route;
pub mod tool_routes;
use crate::runner::post_tool::{ResultHooks, ResultKind};
use provider_wait::{ProviderWait, WaitEnd};
pub use result_intake::{
    claude_code_failed_results, HostFailedResults, Intake, ProviderReply, ToolFailure,
};
use result_intake::{Format, Policy, TerminalReply};
pub use stop::Stop;

/// Module tests and the conformance adapter check the compiled policy independently
/// of the tool answer they receive.
#[cfg(any(feature = "test-seams", feature = "test-support"))]
pub const EXPECT_RESULT_CUT: bool = result_intake::CUT_TOOL_RESULTS;

/// Apply intake's cut to a negotiated `tool-result/v1` reply with the supplied host
/// limits. Returns the outcome handed to the host and what the cut left out.
#[cfg(any(feature = "test-seams", feature = "test-support"))]
pub fn cut_reply_for_test(
    reply: Value,
    failed: Option<HostFailedResults>,
    succeeded: Option<&'static cortexkit_role_llm_runner::tool_result_limit::HostErrorLimit>,
) -> (
    Outcome,
    Option<cortexkit_role_llm_runner::tool_result_limit::ResultCut>,
) {
    let settings = result_intake::CutSettings {
        cut: true,
        failed,
        succeeded,
        reserve: 0,
        saving: None,
    };
    let intake = Policy::with(Format::V1, settings).runner_made(reply);
    (intake.outcome, intake.cut)
}

/// The reason a provider's reply holds the call, when the reply is a held reply
/// this harness should wait on. Only a tool that answers in `tool-result/v1` can
/// hold a call; a `held` member in any other tool's reply is that tool's own
/// answer and is passed through unchanged.
fn held_reason<'a>(tool: &CatalogTool, reply: &'a Value) -> Option<&'a str> {
    reply["held"]["reason"]
        .as_str()
        .filter(|_| tool.result_format == Some(ResultFormat::ToolResultV1))
}
/// Text that replaces a refusal's message over tool-provider's 64 KiB limit. Unlike a
/// result's size error, it doesn't say the tool ran: a refusal claims no execution.
const REFUSAL_DISCARDED: &str = "The tool call was refused, and the refusal's message exceeded 64 KiB and was discarded. The call must not be repeated just to see the message.";

/// A provider's answer as the model may see it, under the inclusive 64 KiB limit.
/// Count the text selected by the tool adapters, leaving the reply untouched.
/// An oversized result is discarded whole and the call ends as a
/// `tool_result_too_large` error, carrying the measured bytes and the limit, whose text
/// says the tool ran and must not be run again just to see the output. An oversized
/// refusal keeps its code and only its message is replaced. Nothing is shortened and the
/// call is never sent again.
fn bounded(outcome: Outcome) -> Outcome {
    bounded_as(outcome, tool_result::provider_bytes)
}

fn bounded_as(outcome: Outcome, text_bytes: impl FnOnce(&Value) -> usize) -> Outcome {
    use cortexkit_role_llm_runner::tool_result_limit as limit;
    match outcome {
        Outcome::Completed { result: reply } => {
            let bytes = text_bytes(&reply);
            if bytes <= limit::LEGACY_DISCARD_BYTES {
                return Outcome::Completed { result: reply };
            }
            Outcome::ProviderError {
                code: cortexkit_role_llm_runner::errors::tool_result_reasons::TOOL_RESULT_TOO_LARGE
                    .into(),
                message: limit::OUTPUT_DISCARDED.into(),
                detail: serde_json::to_value(limit::SizeError::new(bytes))
                    .expect("a size error is JSON"),
            }
        }
        Outcome::ProviderError {
            code,
            message,
            detail,
        } if message.len() > limit::LEGACY_DISCARD_BYTES => Outcome::ProviderError {
            code,
            message: REFUSAL_DISCARDED.into(),
            detail,
        },
        other => other,
    }
}

#[async_trait]
impl Provider for SubcProvider {
    async fn legacy_late_scope(
        &self,
        bind: &subc_protocol::BindIdentity,
        scope: &crate::management::SessionScope,
    ) -> LegacyScope {
        let session = crate::runner::route_session_ref(&bind.harness, &bind.session);
        self.upgrade.scopes.legacy_late_scope(&session, scope).await
    }
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        subc_route::modules(self).await
    }
    fn tool_provider_listed(&self, module_id: &str) -> Option<bool> {
        let generation = self.upgrade.generation();
        let catalog = &self.upgrade.catalog;
        let listed = catalog.tool_provider_listed(generation, module_id)?;
        (!self.upgrade.cut_off(generation)).then_some(listed)
    }

    fn late_results_declaration(&self, module_id: &str) -> Option<Arc<LateResultsDeclaration>> {
        let generation = self.upgrade.generation();
        let declaration = self
            .upgrade
            .catalog
            .late_results_declaration(generation, module_id)?;
        (!self.upgrade.cut_off(generation)).then_some(declaration)
    }

    async fn learn_late_results(&self, module_id: &str, route: &dyn Route) {
        let declaration = match self.late_results_declaration(module_id) {
            Some(declaration) => Some(declaration),
            None => {
                // A recovered session may open a route before the listing watch is running.
                let _ = self.catalog().await;
                self.late_results_declaration(module_id)
            }
        };
        if let Some(declaration) = declaration {
            declaration.learn(route).await;
        }
    }

    async fn system_text_default_modules(&self) -> Result<Vec<String>, Outcome> {
        subc_route::system_text_default_modules(self).await
    }
    async fn modules_providing(&self, capability: &str) -> Result<Vec<String>, Outcome> {
        subc_route::modules_providing(self, capability).await
    }
    async fn execution_modes(
        &self,
    ) -> Result<Vec<(String, String, subc_protocol::manifest::ExecutionMode)>, Outcome> {
        subc_route::execution_modes(self).await
    }
    async fn open(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        self.open_detailed(module_id, bind, scope)
            .await
            .map_err(|error| error.outcome)
    }
    async fn open_detailed(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, RouteOpenError> {
        self.open_capabilities(module_id, bind, scope, subc_route::SESSION_CAPABILITIES)
            .await
    }
    async fn open_custody(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, RouteOpenError> {
        self.open_capabilities(module_id, bind, scope, subc_route::CUSTODY_CAPABILITIES)
            .await
    }
    async fn open_release(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, RouteOpenError> {
        self.open_capabilities(module_id, bind, scope, subc_route::RELEASE_CAPABILITIES)
            .await
    }
    async fn open_fork(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, RouteOpenError> {
        self.open_capabilities(module_id, bind, scope, subc_route::FORK_CAPABILITIES)
            .await
    }
}

/// A handed-back tool call's late result, sent under its stable call key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderNotice {
    pub send_id: String,
    pub text: String,
    pub wakes: bool,
}
mod call_yield;
pub(crate) mod held_release;
pub mod late_events;
pub mod step;
pub(crate) use call_yield::{deliver_late_notice, deliver_uncertain_notice};
pub use call_yield::{
    end_person_steers_for_run, hand_back, hand_back_for_person, hand_back_for_shutdown,
    settle_person_steer, HandedBack, NoticeDone, PERSON_MESSAGE, URGENT_NOTICE,
};

/// List call `call_key` of session `session`, sent to `module_id` on `route`, as a waiting
/// call that can be handed back, as a running call of a tagged tool is: for tests of what
/// asks for a hand-back. Dropping the answer takes the call off the list.
#[cfg(any(test, feature = "test-seams"))]
pub fn list_waiting_for_test(
    provider: &Arc<dyn Provider>,
    session: &str,
    module_id: &str,
    call_key: &str,
    route: Arc<dyn Route>,
) -> impl Drop {
    call_yield::list(provider, session, module_id, call_key, route)
}

/// Where a provider's own notices for a session go.
#[derive(Clone)]
pub enum NoticeTarget {
    /// A session on a host the runner drives, by the session's host key, as the host's
    /// endpoint names it: a person's own Pi process attached to the runner, or a session
    /// on the module's OpenCode 2 server. A lane sends no notice here: a notice is a send
    /// of the runner's, which checks the plan's sender grants and keeps the notice's
    /// marks, so the module's tool calls carry [`NoticeTarget::Runner`] instead.
    Host(Arc<dyn crate::runner::host::Host>, String),
    /// The runner's own send path for one session.
    Runner(Arc<dyn NoticeSender>),
}
impl NoticeTarget {
    /// Send `notice` from provider `module_id`. Answers whether it was sent.
    async fn send(&self, module_id: &str, notice: &ProviderNotice) -> bool {
        match self {
            Self::Host(..) => {
                tracing::debug!(target: "native_tools", module_id, send_id = %notice.send_id,
                    "a provider notice was dropped: its lane has no runner to send it through");
                false
            }
            Self::Runner(sender) => sender.send(module_id, notice).await,
        }
    }
}

/// Sends a tool provider's notices to one session through the runner, as a send from
/// that provider.
#[async_trait]
pub trait NoticeSender: Send + Sync {
    /// Send `notice` as provider `module_id`'s own. Answers whether the runner took the
    /// send, or already held it.
    async fn send(&self, module_id: &str, notice: &ProviderNotice) -> bool;
}

/// Drain pushes independently of tool requests so a provider cannot block its route
/// by filling the push channel. No push is queued or sent to a session.
fn drain_pushes(mut pushes: mpsc::Receiver<Value>, module_id: String, ended: watch::Sender<bool>) {
    tokio::spawn(async move {
        let mut warned = false;
        while let Some(push) = pushes.recv().await {
            if !warned {
                let kind = push
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                tracing::warn!(target: "native_tools", provider = %module_id, frame_kind = kind,
                    "a provider push was dropped: this build takes such notices only as session.send");
                warned = true;
            }
        }
        ended.send_replace(true);
    });
}

pub struct Lane {
    entries: Vec<Arc<OwnerLane>>,
    routes: tool_routes::OfferedRoutes,
    routed: std::sync::Mutex<HashMap<(String, String), Arc<OwnerLane>>>,
    /// Providers left out because the daemon wouldn't open a route to read their
    /// catalog when the lane froze ([`FreezeError::absent_module`]). The other providers'
    /// tools run as usual; a call of one of these providers' tools is answered without
    /// reaching anyone ([`Lane::absent_provider`]).
    absent: Vec<AbsentProvider>,
}

/// A provider a lane froze without.
struct AbsentProvider {
    module_id: String,
    /// The names of the tools the session's committed surface offers from it, or `None`
    /// when the session has no stored surface, so any tool the lane doesn't know may be
    /// one of its own.
    tools: Option<HashSet<String>>,
}

type DispatchRecorder<'a> =
    dyn Fn(&str, &str, Format, Option<u64>) -> Result<(), ()> + Send + Sync + 'a;
type StepSnapshot<'a> =
    dyn Fn(&str) -> Option<cortexkit_role_tool_provider::call::CallStep> + Send + Sync + 'a;

/// The provider sees the model id for display and the durable part id for identity.
pub(crate) struct CallIdentity<'a> {
    pub tool_call_id: &'a str,
    pub call_key: &'a str,
    pub record: Option<&'a DispatchRecorder<'a>>,
    /// Sample sibling results after opening the route, immediately before dispatch.
    pub step: Option<&'a StepSnapshot<'a>>,
    /// The picture types that the model which made the call takes, or `None` when nobody says
    /// them. A provider then answers with PNG or JPEG.
    pub image_types: Option<Vec<String>>,
    /// The call's durable record, when the caller keeps one (`head_tools`).
    pub log: Option<Arc<dyn CallLog>>,
    /// A stop accepted since the host first claimed this key, even before the lane existed.
    pub cancelled: Option<&'a std::sync::Mutex<bool>>,
    pub upgrade: Option<&'a crate::runner::daemon_upgrade::Upgrade>,
    /// A late notice can follow a published unknown answer, not an abandoned wait.
    pub late_ready: Option<watch::Receiver<bool>>,
    /// Whether this module is restarting while the call's host is kept. A route the
    /// daemon closes for that restart then hands the call to the restarted module's
    /// recovery (`head_tools`), so the lane doesn't wait on the call's custody entry
    /// itself. `None` when the caller keeps no record that recovery could take up.
    pub kept_restart: Option<&'a (dyn Fn() -> bool + Send + Sync)>,
    /// The call's place among the calls a shutdown waits for. It ends the wait of a call
    /// that hasn't been sent as soon as the module or the call's host starts to stop.
    pub dispatch: Option<&'a crate::runner::shutdown_tools::Dispatch>,
    /// How the runner's cut applies to this call's answer on its session's host.
    pub cut: result_intake::CutSettings,
    /// The `post_tool` hooks that see the call's result before anything of it is kept.
    pub hooks: ResultHooks,
}

/// A call's durable record, as the lane running the call updates it.
#[async_trait]
pub trait CallLog: Send + Sync {
    /// The provider holds the call: its result comes on the provider's late-results feed.
    fn held(&self, reason: &str, releasable: bool);
    /// The held call's late result arrived as `outcome`. Record it in the transaction
    /// that takes the provider's stored feed entries for the call, so the result is never
    /// lost between the two.
    fn late(&self, outcome: &Intake);
    /// Record a withdrawal reply (or `{"unanswered": <why>}`). While the provider
    /// has not confirmed the stop, record the retry time but leave the outcome open.
    async fn withdrawal(&self, answer: &Value, outcome: Option<&Intake>);
    /// The provider handed the call back on the person's steer, and the call ends now on
    /// `outcome`, its interim content, while the work goes on at the provider. Record that
    /// outcome with `call`, in one write, so the call's later result still reaches the
    /// session as a notice after a restart. Answers what marks that notice dealt with, or
    /// `None` when nothing was recorded.
    async fn yielded(&self, _call: &HandedBack, _outcome: &Intake) -> Option<NoticeDone> {
        None
    }
}

/// Budget per request and limits on withdrawal reconciliation.
pub(crate) const WITHDRAW_BUDGET: Duration = Duration::from_secs(10);
const WITHDRAW_ATTEMPTS: u32 = 3;
const WITHDRAW_PENDING_ATTEMPTS: u32 = 8;
pub(crate) const WITHDRAW_GRACE: Duration = Duration::from_millis(RELAY_MARGIN_MS);

/// Send one withdrawal, closing a route opened just for this request.
pub(crate) async fn withdraw_once(
    route: Option<&Arc<dyn Route>>,
    open: impl std::future::Future<Output = Result<OpenedRoute, Outcome>>,
    body: Value,
) -> Result<Value, Outcome> {
    if let Some(route) = route.filter(|route| !route.is_closed()) {
        return stop::ask(route, body, WITHDRAW_BUDGET).await;
    }
    let opened = open.await?;
    let sent = stop::ask(&opened.route, body, WITHDRAW_BUDGET).await;
    let _ = tokio::time::timeout(Duration::from_millis(250), opened.route.close()).await;
    sent
}

pub(crate) fn withdraw_body(arguments: WithdrawArguments) -> Value {
    json!({"name": cortexkit_role_tool_provider::ops::TOOL_WITHDRAW, "arguments": arguments})
}

/// Ask for a call's withdrawal on its existing route, or open one to the same provider
/// under the call's scope. A pending withdrawal gets more attempts than a transient
/// refusal, but cannot hold a reconciliation task open forever.
pub(crate) async fn request_withdraw<
    F: std::future::Future<Output = Result<OpenedRoute, Outcome>>,
>(
    route: Option<&Arc<dyn Route>>,
    open: impl Fn() -> F,
    arguments: WithdrawArguments,
    pending: &mut bool,
    log: Option<&dyn CallLog>,
) -> Result<Value, String> {
    let body = withdraw_body(arguments);
    let mut attempts = 0;
    let mut backoff_ms = 1_000;
    let mut route = route;
    loop {
        attempts += 1;
        let sent =
            tokio::time::timeout(WITHDRAW_BUDGET, withdraw_once(route, open(), body.clone()))
                .await
                .unwrap_or(Err(Outcome::DeadlineExceeded));
        match sent {
            Ok(answer) => return Ok(answer),
            Err(Outcome::ProviderError {
                code,
                message,
                detail,
            }) if code == WITHDRAW_PENDING => {
                let error = subc_protocol::ErrorBody::new(code, message).with_detail(detail);
                let delay_ms = withdraw_retry_delay_ms(&error, backoff_ms);
                let next = tokio::time::Instant::now() + Duration::from_millis(delay_ms);
                *pending = true;
                if let Some(log) = log {
                    log.withdrawal(
                        &json!({"unanswered": WITHDRAW_PENDING, "retry_at": crate::now().0 + delay_ms}),
                        None,
                    ).await;
                }
                if attempts >= WITHDRAW_PENDING_ATTEMPTS {
                    break;
                }
                tokio::time::sleep_until(next).await;
            }
            Err(Outcome::ProviderError { code, .. }) if !is_transient(&code) => return Err(code),
            Err(_) if *pending && attempts >= WITHDRAW_PENDING_ATTEMPTS => break,
            Err(
                Outcome::DeadlineExceeded
                | Outcome::OutcomeUnknown { .. }
                | Outcome::ProviderUnavailable { .. },
            ) if *pending || attempts < WITHDRAW_ATTEMPTS => {
                // A failed transport may not mark its route closed. Clear it so the
                // next attempt opens a new route and asks about the same call.
                route = None;
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            Err(_) if *pending => {
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            Err(Outcome::ProviderError { .. }) if attempts < WITHDRAW_ATTEMPTS => {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(Outcome::ProviderError { code, .. }) => return Err(code),
            Err(_) => return Err("withdraw_unanswered".to_owned()),
        }
        if *pending {
            backoff_ms = (backoff_ms * 2).min(60_000);
        }
    }
    tracing::warn!(target: "native_tools", call_key = %body["arguments"]["call_key"], attempts,
        "the provider never settled the withdrawal; giving up");
    Err(WITHDRAW_PENDING.to_owned())
}

/// Relays may wrap the answer body in `result`. A completed answer's own `result`
/// member is part of the answer, not such a wrapper.
pub(crate) fn withdraw_answer_body(reply: &Value) -> &Value {
    if reply.get("answer").is_some() {
        reply
    } else {
        reply.get("result").unwrap_or(reply)
    }
}

/// A withdrawal can carry the call's result or a known outcome code. Callers decide
/// how to handle answers that do not carry either.
pub(crate) fn withdraw_result(answer: WithdrawAnswer) -> Result<TerminalReply, WithdrawAnswer> {
    match answer {
        WithdrawAnswer::Completed {
            result: CompletedResult::Retained(result),
        } => Ok(TerminalReply::payload(result)),
        WithdrawAnswer::Completed {
            result: CompletedResult::OutcomeOnly(code),
        }
        | WithdrawAnswer::AlreadyStarted {
            outcome: StartedOutcome::Known(code),
        } => Ok(TerminalReply::status(Outcome::Completed {
            result: json!({"content":[{"type":"text","text":format!("The provider retained only the call outcome: {code}.")}]}),
        })),
        answer => Err(answer),
    }
}

/// Settle a stopped call from its final withdrawal reply. Neither an unrecognized
/// answer nor a terminal error proves that the call stopped.
pub(crate) async fn finish_withdrawal(
    reply: Result<Value, String>,
    log: Option<&dyn CallLog>,
    policy: Policy,
    hooks: &ResultHooks,
) -> Intake {
    let (recorded, outcome) = match reply {
        Ok(reply) => {
            let answer = withdraw_answer_body(&reply);
            let outcome = match WithdrawAnswer::decode(answer).map(withdraw_result) {
                Ok(Ok(outcome)) => outcome.settle(policy, hooks, ResultKind::Result).await,
                Ok(Err(WithdrawAnswer::Withdrawn | WithdrawAnswer::Refused { .. })) => {
                    Outcome::Cancelled.into()
                }
                Ok(Err(WithdrawAnswer::AlreadyStarted { .. })) => {
                    Outcome::unknown("withdraw_already_started", Value::Null).into()
                }
                Ok(Err(WithdrawAnswer::UnknownCall)) => {
                    Outcome::unknown("withdraw_unknown_call", Value::Null).into()
                }
                _ => Outcome::unknown("withdraw_unclassified", Value::Null).into(),
            };
            let mut recorded = answer.clone();
            if hooks.any() {
                // The provider's result as no hook has seen it. The call's outcome holds what
                // they left of it.
                if let Some(answer) = recorded.as_object_mut() {
                    answer.remove("result");
                }
            }
            (recorded, outcome)
        }
        Err(why) => (
            json!({"unanswered": why}),
            Outcome::unknown("withdraw_unanswered", json!({"cause": why})).into(),
        ),
    };
    if let Some(log) = log {
        log.withdrawal(&recorded, Some(&outcome)).await;
    }
    outcome
}

/// What a call of one tool is sent under ([`Lane::dispatch_facts`]).
pub(crate) struct DispatchFacts {
    /// The module that serves the tool.
    pub module_id: String,
    pub schema_pin: String,
    /// How long the provider has to answer the call, in milliseconds.
    pub deadline_ms: u64,
    /// The session's scope the call runs under.
    pub scope: crate::management::SessionScope,
    /// What the tool says of repeating a lost call, if its provider says it in the catalog.
    pub execution_mode: Option<cortexkit_role_tool_provider::reply_custody::ExecutionMode>,
}
#[derive(Debug, Hash, PartialEq, Eq)]
struct CatalogCacheKey {
    module_id: String,
    preset: Option<String>,
    params_digest: String,
}
pub(crate) fn catalog_request(selection: &Selection) -> CatalogRequest {
    let mut request = CatalogRequest::new(selection.params.clone().unwrap_or_default());
    if let Some(preset) = &selection.preset {
        request = request.with_preset(preset);
    }
    request
}
fn catalog_cache_key(module_id: &str, request: &CatalogRequest) -> CatalogCacheKey {
    let request_value = serde_json::to_value(request).expect("catalog request is JSON");
    let params = serde_json::to_vec(&request_value["params"]).expect("catalog params are JSON");
    CatalogCacheKey {
        module_id: module_id.into(),
        preset: request.preset.clone(),
        params_digest: format!("{:x}", Sha256::digest(params)),
    }
}
pub(crate) async fn fetch_plan_catalog(
    provider: &Arc<dyn Provider>,
    module_id: &str,
    bind: &subc_protocol::BindIdentity,
    scope: &crate::management::SessionScope,
    request: CatalogRequest,
) -> Result<PlanCatalogAnswer, OpenSessionError> {
    // Plan admission reports the catalog's refusal by name; legacy discovery
    // keeps its existing unavailable/refused distinction.
    let wire: Value = fetch_catalog_inner(provider, module_id, bind, scope, request, true).await?;
    // An answer that can't be used is a refusal by this runner. Its code is the runner's own
    // word for that, and `field` is the member at fault, when one can be named.
    let unusable = |field: Option<&str>| OpenSessionError::NativeCatalogRefused {
        module_id: module_id.into(),
        code: crate::runner::INVALID_ANSWER.into(),
        said: Box::new(CatalogRefusal {
            field: field.map(str::to_owned),
            ..CatalogRefusal::default()
        }),
    };
    let invalid = |field: &str| unusable(Some(field));
    // The runner owns these wire types independently of the tool-provider release.
    // Decode the new member before the older catalog type can discard it.
    let user_commands: Vec<cortexkit_role_llm_runner::user_commands::UserCommand> =
        match wire.get("user_commands") {
            None => vec![],
            Some(value) => {
                serde_json::from_value(value.clone()).map_err(|_| invalid("user_commands"))?
            }
        };
    let mut names = std::collections::BTreeSet::new();
    for command in &user_commands {
        command.check().map_err(invalid)?;
        if !names.insert(&command.name) {
            return Err(invalid("user_commands.name"));
        }
    }
    let catalog: CatalogAnswer = serde_json::from_value(wire).map_err(|error| {
        // serde's message names the member it couldn't read. The refusal only says that the
        // answer can't be read.
        tracing::warn!(target: "runner", module = module_id, error = %logged_decode_error(&error), "a tool catalog answer didn't decode");
        unusable(None)
    })?;
    if catalog
        .tools
        .iter()
        .any(|tool| tool.name == "user_command.invoke")
    {
        return Err(invalid("tools.name"));
    }
    Ok(PlanCatalogAnswer {
        catalog,
        user_commands,
    })
}

pub(crate) struct PlanCatalogAnswer {
    pub catalog: CatalogAnswer,
    pub user_commands: Vec<cortexkit_role_llm_runner::user_commands::UserCommand>,
}

pub(crate) async fn probe_plan_catalog(
    provider: &Arc<dyn Provider>,
    module_id: &str,
    bind: &subc_protocol::BindIdentity,
    scope: &crate::management::SessionScope,
    request: CatalogRequest,
) -> Result<String, OpenSessionError> {
    #[derive(Deserialize)]
    struct DigestOnly {
        catalog_digest: String,
    }
    let answer: DigestOnly = fetch_catalog_inner(
        provider,
        module_id,
        bind,
        scope,
        request.with_digest_only(true),
        true,
    )
    .await?;
    Ok(answer.catalog_digest)
}

/// A session-scoped catalog probe for the provider of an inherited call. Unlike
/// `role.describe`, this checks whether the catalog opts that session into late results.
/// `None` when the provider couldn't be asked.
pub(crate) async fn catalog_has_late_results(
    provider: &Arc<dyn Provider>,
    module: &str,
    bind: &subc_protocol::BindIdentity,
    scope: &crate::management::SessionScope,
    request: CatalogRequest,
) -> Option<bool> {
    let catalog = tokio::time::timeout(
        Duration::from_millis(DISCOVERY_MS),
        fetch_catalog_inner::<CatalogAnswer>(provider, module, bind, scope, request, true),
    )
    .await
    .ok()?
    .ok()?;
    use cortexkit_role_tool_provider::catalog::session_capabilities::LATE_RESULTS;
    Some(catalog.declares(LATE_RESULTS))
}

/// Whether a lane's call routes to `module_id` opt into `reply_custody` (tool-provider
/// §3, §7.1): only when the frozen `catalog` declares it together with `late_results`
/// and `call_key`, which it rests on. A declaration missing either is refused by
/// withholding the opt-in, so the provider's tools keep their ordinary behaviour, and the
/// refusal is logged with the provider and the missing capability.
fn custody_opt_in(module_id: &str, catalog: &CatalogAnswer) -> bool {
    use cortexkit_role_tool_provider::{catalog::session_capabilities, reply_custody};
    let declared = catalog.declares(session_capabilities::REPLY_CUSTODY);
    match reply_custody::check_dependencies(
        declared,
        catalog.declares(session_capabilities::LATE_RESULTS),
        catalog.declares(session_capabilities::CALL_KEY),
    ) {
        Ok(()) => declared,
        Err(refusal) => {
            tracing::warn!(target: "native_tools", provider = module_id, refusal = %refusal.message,
                "a tool catalog's reply_custody declaration was refused, so its calls don't opt in");
            false
        }
    }
}

pub(crate) async fn fetch_catalog_inner<T: serde::de::DeserializeOwned>(
    provider: &Arc<dyn Provider>,
    module_id: &str,
    bind: &subc_protocol::BindIdentity,
    scope: &crate::management::SessionScope,
    request: CatalogRequest,
    preserve_refusal: bool,
) -> Result<T, OpenSessionError> {
    let unavailable = || OpenSessionError::NativeCatalogUnavailable {
        module_id: module_id.into(),
    };
    // Discovery routes never execute a tool and are closed before a host launches.
    let opened = provider
        .open_catalog(module_id, bind, scope)
        .await
        .map_err(|error| match error.outcome {
            Outcome::ProviderError { code, .. } if code == "scope_not_carrier" => {
                OpenSessionError::ScopeNotCarrier
            }
            Outcome::ProviderError { code, message, .. } if preserve_refusal => {
                OpenSessionError::NativeCatalogRefused {
                    module_id: module_id.into(),
                    code,
                    said: Box::new(CatalogRefusal {
                        message: Some(message),
                        ..CatalogRefusal::default()
                    }),
                }
            }
            outcome => {
                tracing::warn!(target: "runner", module = module_id, outcome = %logged_outcome(&outcome), "a tool catalog route didn't open");
                unavailable()
            }
        })?;
    fetch_catalog_answer(
        provider.as_ref(),
        opened,
        module_id,
        request,
        preserve_refusal,
    )
    .await
}

async fn fetch_catalog_answer<T: serde::de::DeserializeOwned>(
    provider: &dyn Provider,
    opened: OpenedRoute,
    module_id: &str,
    request: CatalogRequest,
    preserve_refusal: bool,
) -> Result<T, OpenSessionError> {
    let unavailable = || OpenSessionError::NativeCatalogUnavailable {
        module_id: module_id.into(),
    };
    let read = opened.route.request(
        json!({"name":"tool.catalog","arguments":request}),
        Duration::from_millis(DISCOVERY_MS),
    );
    let (answer, ()) = tokio::join!(
        read,
        learn_late_results(provider, module_id, opened.route.as_ref()),
    );
    opened.route.close().await;
    let answer = answer.map_err(|outcome| match outcome {
        Outcome::ProviderError { code, detail, .. }
            if code == "invalid_request"
                && detail["field"] == "preset"
                && request.preset.is_some() =>
        {
            OpenSessionError::NativePresetInvalid {
                module_id: module_id.into(),
                preset: request.preset.clone().unwrap(),
            }
        }
        outcome @ Outcome::ProviderError { .. } if preserve_refusal => {
            tracing::warn!(target: "runner", module = module_id, preset = request.preset.as_deref().unwrap_or("-"),
                outcome = %logged_outcome(&outcome), "a tool catalog was refused");
            let Outcome::ProviderError { code, message, detail } = outcome else {
                unreachable!("matched above")
            };
            OpenSessionError::NativeCatalogRefused {
                module_id: module_id.into(),
                code,
                said: Box::new(CatalogRefusal {
                    message: Some(message),
                    field: detail["field"].as_str().map(str::to_owned),
                    causes: crate::runner::causes::origin_causes(&detail, module_id),
                }),
            }
        }
        outcome => {
            tracing::warn!(target: "runner", module = module_id, outcome = %logged_outcome(&outcome), "a tool catalog request got no answer");
            unavailable()
        }
    })?;
    // Tool providers may use the standard result envelope on a routed reply.
    let answer = answer.get("result").cloned().unwrap_or(answer);
    serde_json::from_value(answer).map_err(|error| {
        // serde's message names the member it couldn't read.
        tracing::warn!(target: "runner", module = module_id, error = %logged_decode_error(&error), "a tool catalog answer didn't decode");
        unavailable()
    })
}
async fn cached_catalog(
    provider: &Arc<dyn Provider>,
    module_id: &str,
    bind: &subc_protocol::BindIdentity,
    scope: &crate::management::SessionScope,
    request: CatalogRequest,
    cache: &mut HashMap<CatalogCacheKey, Result<Arc<CatalogAnswer>, FreezeError>>,
) -> Result<Arc<CatalogAnswer>, FreezeError> {
    let key = catalog_cache_key(module_id, &request);
    if let Some(answer) = cache.get(&key) {
        return answer.clone();
    }
    let answer = match provider.open_catalog(module_id, bind, scope).await {
        Ok(opened) => fetch_catalog_answer(provider.as_ref(), opened, module_id, request, false)
            .await
            .map(Arc::new)
            .map_err(Into::into),
        Err(error) => Err(FreezeError {
            reason: OpenSessionError::NativeCatalogUnavailable {
                module_id: module_id.into(),
            },
            unreached: error
                .refusal
                .map(|refusal| Box::new((module_id.into(), *refusal))),
        }),
    };
    cache.insert(key, answer.clone());
    answer
}
#[derive(Clone)]
struct OwnerContext {
    away: Arc<crate::absent::AwayClock>,
    provider: Arc<dyn Provider>,
    ledger: SharedLedger,
    scope: crate::management::SessionScope,
    bind: SessionBind,
    calls: Calls,
    closed: Arc<std::sync::atomic::AtomicBool>,
    /// The module that carries the session's calls to their providers ([`Lane::freeze`]).
    carrier: String,
}

/// A session's running calls, by call key, each with the sender that cancels it. A plain
/// mutex, so a call is entered before its first await: a cancel that comes while the
/// call's route opens finds it.
type Calls = Arc<std::sync::Mutex<HashMap<String, oneshot::Sender<Stop>>>>;

/// What one read of a provider's late-results feed found.
struct LatePage {
    /// The call keys of the entries it took in.
    keys: Vec<String>,
    /// Whether the feed has more to read now.
    more: bool,
}

/// Read one page of `provider`'s late-results feed for this module, store every entry in
/// the ledger with the cursor after it, and then acknowledge the page, so the provider
/// can erase it. A result whose call has `post_tool` hooks or an unconfirmed legacy scope is
/// kept in memory instead, and the stored cursor and acknowledgement wait for it ([`unstored`]).
/// The feed holds every session's late results (and people's command
/// results), so this reads it from the module's one cursor for the provider and keeps
/// each entry until the call or command it belongs to takes it: acknowledging never
/// erases an entry another session still waits for. A page without entries changes
/// nothing, so it is not acknowledged, and not stored unless it moves the cursor. Only
/// the feed's one poller ([`LateFeed`]) reads it, a page at a time, so two reads never
/// move the cursor at once. `request` sends one tool call to the provider, and `waiting`
/// says whether someone in this module waits for a call's entries.
async fn pull_late<F, Fut>(
    ledger: &SharedLedger,
    provider: &str,
    health: &StreamHealth,
    request: F,
    waiting: impl Fn(&str) -> bool,
    unconfirmed: impl Fn(&Value) -> bool,
) -> Result<LatePage, LateReadError>
where
    F: Fn(Value) -> Fut,
    Fut: std::future::Future<Output = Result<Value, LateReadError>>,
{
    use cortexkit_role_tool_provider::late_results::{
        Cursor, LateResultsRequest, CURSOR_INCARNATION_CHANGED,
    };
    let read_on = unstored::catch_up(ledger, provider, health, &waiting)?;
    let stored = ledger
        .lock()
        .map_err(|_| Outcome::Cancelled)?
        .late_cursor(provider)
        .map_err(|_| Outcome::Cancelled)?;
    let cursor = |text: &str| serde_json::from_str::<Cursor>(text).ok();
    // A previous process may have committed its final page but stopped before its ACK.
    // The saved intake cursor covers only committed entries. The provider checks its
    // incarnation, while the current route checks this custodian's authority.
    if health.seed_ack(stored.as_deref().and_then(cursor).as_ref()) {
        health.ack_due(ledger, provider, &request).await;
    }
    if !read_on {
        // Too much waits in memory: nothing more is read until some of it is
        // settled, which asks for the next read.
        health.ack_due(ledger, provider, &request).await;
        return Ok(LatePage {
            keys: Vec::new(),
            more: false,
        });
    }
    let stored = unstored::read_from(health).or(stored);
    let mut ask = LateResultsRequest::new().with_limit(100);
    ask.since = stored.as_deref().and_then(cursor);
    let wire = match request(json!({"name": "late_results", "arguments": ask})).await {
        Ok(wire) => wire,
        // The provider's feed started over (it lost its state): read it from the start.
        Err(error) if error.code == CURSOR_INCARNATION_CHANGED => {
            let mut ledger = ledger.lock().map_err(|_| Outcome::Cancelled)?;
            ledger
                .store_late_page(provider, &[], "null", crate::now().0)
                .map_err(|_| Outcome::Cancelled)?;
            drop(ledger);
            health.set_ack(None);
            health.unstored().start_over();
            return Ok(LatePage {
                keys: Vec::new(),
                more: true,
            });
        }
        Err(outcome) => return Err(outcome),
    };
    let wire = wire.get("result").unwrap_or(&wire);
    let page = wire["entries"].as_array().ok_or(Outcome::Cancelled)?;
    let next = wire
        .get("cursor")
        .filter(|c| !c.is_null())
        .ok_or(Outcome::Cancelled)?;
    let incarnation = &next["provider_incarnation"];
    let expected = ask
        .since
        .as_ref()
        .map(|since| since.provider_incarnation.as_str());
    if incarnation
        .as_str()
        .is_none_or(|received| expected.is_some_and(|expected| received != expected))
    {
        return Err(health.invalid_page(
            provider,
            "provider_incarnation",
            expected.unwrap_or("a provider incarnation"),
            incarnation,
        ));
    }
    // Providers name the module this process runs as the custodian of the calls it sends.
    let custodian = format!("reserved:{}", crate::MODULE_ID);
    if let Some(entry) = page.iter().find(|entry| {
        !entry["custodian"]
            .as_str()
            .is_some_and(|named| crate::module_identity::same_principal_text(named, &custodian))
    }) {
        return Err(health.invalid_page(provider, "custodian", &custodian, &entry["custodian"]));
    }
    // Entries are stored as the provider wrote them; whoever takes one decodes it. One
    // that names no event or call can't be taken by anyone and is passed over.
    let entries: Vec<_> = page
        .iter()
        .filter_map(|entry| {
            Some(unstored::Incoming::new(
                entry["event_id"].as_str()?.to_owned(),
                entry["call_key"].as_str()?.to_owned(),
                entry.to_string(),
                unconfirmed(entry),
            ))
        })
        .collect();
    let cursor = next.to_string();
    let more = wire["more"].as_bool().unwrap_or(false);
    if page.is_empty() && stored.as_deref() == Some(cursor.as_str()) {
        health.ack_due(ledger, provider, &request).await;
        return Ok(LatePage {
            keys: Vec::new(),
            more,
        });
    }
    let keys = entries.iter().map(|entry| entry.call_key.clone()).collect();
    let committed = unstored::take_in(ledger, provider, health, entries, &cursor, &waiting)?;
    // A new committed page can acknowledge the earlier pending range cumulatively.
    if committed && !page.is_empty() {
        health.set_ack(Some(next.clone()));
    }
    health.ack_due(ledger, provider, &request).await;
    Ok(LatePage { keys, more })
}

/// While a held call waits on a provider's late-results feed, the feed is read again
/// [`LATE_FAST`] after a read that found an entry, and twice as long after each read
/// that found none, up to [`LATE_SLOW`].
const LATE_FAST: Duration = Duration::from_millis(250);
const LATE_SLOW: Duration = Duration::from_secs(4);
/// How often a feed is read while no held call waits on it. The provider keeps each
/// entry until the module acknowledges it, including one for a call nobody waits for any
/// more (the module restarted, or the call gave up), so the feed is still read, stored
/// and acknowledged now and then.
const LATE_IDLE: Duration = Duration::from_secs(60);
const LATE_OPEN_RETRY_FIRST: Duration = Duration::from_secs(2);
const LATE_OPEN_RETRY_MAX: Duration = Duration::from_secs(30 * 60);
/// Events normally wake the reader. Keep a slow backstop because an event can precede
/// its feed entry, or be lost while a provider is starting or reconnecting to the bus.
const LATE_BACKSTOP: Duration = Duration::from_secs(180);
/// How long a hosted session's route keeps serving a feed's reads after the session was
/// last seen live ([`keep_late_source`]).
const LATE_SOURCE_KEPT: Duration = Duration::from_secs(300);
/// Release an idle owned route even if the feed has no read scheduled.
const LATE_ROUTE_IDLE: Duration = Duration::from_secs(30);
const LATE_ACK_WARN_INTERVAL: Duration = Duration::from_secs(60);
const LATE_ACK_RETRY_FIRST: Duration = Duration::from_secs(5);
const LATE_ACK_RETRY_MAX: Duration = Duration::from_secs(60);
/// How long one request to a feed may take to answer, and to open its route.
const LATE_BUDGET: Duration = Duration::from_secs(5);
/// The total time for one feed read, including attempts through other sources after a
/// failure, so unusable routes can't stall every call waiting on the feed indefinitely.
const LATE_READ_LIMIT: Duration = Duration::from_secs(15);

#[cfg(any(test, feature = "test-seams"))]
pub mod test_log;

/// A route a provider's late-results feed can be read through. The feed holds this
/// module's late results for every session, so any session's route to the provider
/// reads all of it.
#[async_trait]
pub trait LateSource: Send + Sync {
    async fn legacy_late_scope(&self, _scope: &crate::management::SessionScope) -> LegacyScope {
        LegacyScope::Pending
    }

    fn serves_idle_reads(&self) -> bool {
        true
    }

    /// Acquire a route for a page, or skip a new open when the idle feed can wait.
    async fn open(self: Arc<Self>, idle: bool) -> Result<Option<LateRoute>, LateReadError>;

    fn bind_scope(
        &self,
    ) -> Option<(
        &subc_protocol::BindIdentity,
        &crate::management::SessionScope,
    )> {
        None
    }

    /// The scope owner, reference and epoch, so a terminal refusal retires every
    /// offer for that scope epoch rather than just one session's connection.
    fn scope_key(&self) -> Option<String> {
        self.bind_scope().map(|(_, scope)| scope.ledger_id().0)
    }
}

pub enum LateRoute {
    Borrowed(Arc<dyn Route>),
    Owned(OpenedRoute),
}

fn same_late_source(a: &Arc<dyn LateSource>, b: &Arc<dyn LateSource>) -> bool {
    Arc::ptr_eq(a, b)
        || matches!((a.bind_scope(), b.bind_scope()), (Some((a_bind, a)), Some((b_bind, b)))
            if a_bind == b_bind && a.owner == b.owner && a.scope_ref == b.scope_ref && a.epoch == b.epoch)
}

/// Why one read of a late-results feed through one source failed.
#[derive(Debug)]
pub struct LateReadError {
    /// The outcome's kind without any provider message or detail.
    kind: &'static str,
    /// `open` when the route to the provider could not be opened, `read` when the
    /// request on it failed.
    stage: &'static str,
    /// The refusal's code as the daemon or the provider gave it (`scope_ended`, say), or
    /// a name for the outcome when there was none.
    code: String,
}
impl From<Outcome> for LateReadError {
    fn from(outcome: Outcome) -> Self {
        let (kind, code) = match outcome {
            Outcome::ProviderError { code, .. } => ("provider_error", Some(code)),
            Outcome::OutcomeUnknown { code, .. } => ("outcome_unknown", Some(code)),
            Outcome::ProviderUnavailable { .. } => ("provider_unavailable", None),
            Outcome::DeadlineExceeded => ("deadline_exceeded", None),
            Outcome::Cancelled => ("cancelled", None),
            Outcome::SessionScopeMissing => ("session_scope_missing", None),
            Outcome::Completed { .. } => ("completed", Some("unexpected_outcome".into())),
            Outcome::UpgradeCutoff => ("upgrade_cutoff", Some("unexpected_outcome".into())),
        };
        Self {
            kind,
            stage: "read",
            code: code.unwrap_or_else(|| kind.into()),
        }
    }
}
impl LateReadError {
    fn cancelled(code: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            ..Outcome::Cancelled.into()
        }
    }

    fn opening(error: RouteOpenError) -> Self {
        let code = error.refusal.and_then(|refusal| refusal.code);
        let mut error = Self::from(error.outcome);
        error.stage = "open";
        if let Some(code) = code {
            error.code = code;
        }
        error
    }
}

/// A session's offer to lend a held call's route or open one for the feed.
pub struct RouteSource {
    route: Option<Arc<dyn Route>>,
    provider: Arc<dyn Provider>,
    module_id: String,
    bind: subc_protocol::BindIdentity,
    scope: crate::management::SessionScope,
}
impl RouteSource {
    /// Offer a route to `module_id` bound as `host_session` ([`tool_bind`]) under `scope`.
    pub fn opening(
        provider: Arc<dyn Provider>,
        module_id: &str,
        host_session: &str,
        bind: Option<&SessionBind>,
        scope: crate::management::SessionScope,
    ) -> Self {
        Self {
            route: None,
            provider,
            module_id: module_id.to_owned(),
            bind: tool_bind_for(host_session, bind, module_id),
            scope,
        }
    }
}
#[async_trait]
impl LateSource for RouteSource {
    async fn legacy_late_scope(&self, scope: &crate::management::SessionScope) -> LegacyScope {
        self.provider.legacy_late_scope(&self.bind, scope).await
    }

    fn serves_idle_reads(&self) -> bool {
        self.provider
            .late_results_declaration(&self.module_id)
            .and_then(|declaration| declaration.serves())
            != Some(false)
    }

    fn bind_scope(
        &self,
    ) -> Option<(
        &subc_protocol::BindIdentity,
        &crate::management::SessionScope,
    )> {
        Some((&self.bind, &self.scope))
    }

    async fn open(self: Arc<Self>, idle: bool) -> Result<Option<LateRoute>, LateReadError> {
        if let Some(route) = self.route.as_ref().filter(|route| !route.is_closed()) {
            return Ok(Some(LateRoute::Borrowed(route.clone())));
        }
        // Only a successful listing can rule out an optional open. A held call or
        // an asked-for read still uses the route even if the listing omits the role.
        if idle && self.provider.tool_provider_listed(&self.module_id) == Some(false) {
            return Ok(None);
        }
        // Provider restarts close their old routes. The late-result log belongs
        // to this module's authenticated identity and the same session scope,
        // not to a connection, so reopening never dispatches the tool again.
        let opened = tokio::time::timeout(
            LATE_BUDGET,
            self.provider
                .open_detailed(&self.module_id, Some(&self.bind), Some(&self.scope)),
        )
        .await
        .unwrap_or_else(|_| Err(Outcome::DeadlineExceeded.into()))
        .map_err(LateReadError::opening)?;
        if idle {
            // After a restart the first optional open may precede any catalog probe.
            learn_late_results(
                self.provider.as_ref(),
                &self.module_id,
                opened.route.as_ref(),
            )
            .await;
        }
        Ok(Some(LateRoute::Owned(opened)))
    }
}

/// One provider's late-results feed as this module reads it. A single poller reads it
/// for every held call and person's command waiting on it, stores each page in the
/// ledger, acknowledges it, and wakes the calls it holds entries for. It keeps reading,
/// slowly, while nothing waits, for as long as some route to the provider is offered.
struct LateFeed {
    ledger: SharedLedger,
    provider: String,
    open_retries: Arc<OpenRetries>,
    state: std::sync::Mutex<FeedState>,
    ended_scopes: Arc<std::sync::Mutex<HashSet<String>>>,
    scope_retired: Arc<tokio::sync::Notify>,
    /// The old lease releases this only after its route has been closed.
    owned_route: Arc<Mutex<()>>,
    /// Wakes the poller from its pause when a read is asked for.
    kick: tokio::sync::Notify,
    /// How many reads have finished.
    finished: tokio::sync::watch::Sender<u64>,
    /// Last read that drained the feed and committed every page it found.
    committed: tokio::sync::watch::Sender<u64>,
    stream: Arc<StreamHealth>,
}

#[derive(Default)]
struct StreamHealth {
    local_dispatches_only: bool,
    events: std::sync::atomic::AtomicU64,
    reads: std::sync::atomic::AtomicU64,
    invalid_page: std::sync::atomic::AtomicBool,
    last_ack_warning: std::sync::Mutex<Option<tokio::time::Instant>>,
    ack: std::sync::Mutex<AckState>,
    unstored: std::sync::Mutex<unstored::Unstored>,
}

#[derive(Default)]
enum AckState {
    #[default]
    FirstRead,
    Settled,
    Pending {
        through: Value,
        due: tokio::time::Instant,
        delay: Duration,
    },
}

impl StreamHealth {
    fn unstored(&self) -> std::sync::MutexGuard<'_, unstored::Unstored> {
        self.unstored.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn seed_ack(
        &self,
        cursor: Option<&cortexkit_role_tool_provider::late_results::Cursor>,
    ) -> bool {
        let mut ack = self.ack.lock().unwrap();
        if !matches!(*ack, AckState::FirstRead) {
            return false;
        }
        *ack = Self::ack_state(cursor.map(|cursor| json!(cursor)));
        cursor.is_some()
    }

    fn ack_state(through: Option<Value>) -> AckState {
        through.map_or(AckState::Settled, |through| AckState::Pending {
            through,
            due: tokio::time::Instant::now(),
            delay: LATE_ACK_RETRY_FIRST,
        })
    }

    fn set_ack(&self, through: Option<Value>) {
        *self.ack.lock().unwrap() = Self::ack_state(through);
    }

    fn ack_time(&self) -> Option<tokio::time::Instant> {
        match &*self.ack.lock().unwrap() {
            AckState::Pending { due, .. } => Some(*due),
            _ => None,
        }
    }

    async fn ack_due<F, Fut>(&self, ledger: &SharedLedger, provider: &str, request: &F)
    where
        F: Fn(Value) -> Fut,
        Fut: std::future::Future<Output = Result<Value, LateReadError>>,
    {
        let (through, delay) = {
            let mut ack = self.ack.lock().unwrap();
            match &mut *ack {
                AckState::Pending {
                    through,
                    due,
                    delay,
                } if *due <= tokio::time::Instant::now() => {
                    // Reserve the retry before awaiting: cancellation of this attempt must
                    // neither lose the ACK nor turn the next poll into an immediate retry.
                    *due = tokio::time::Instant::now() + *delay;
                    let current = *delay;
                    *delay = (*delay * 2).min(LATE_ACK_RETRY_MAX);
                    (through.clone(), current)
                }
                _ => return,
            }
        };
        if !others_have_read(ledger, provider, &through) {
            return;
        }
        match request(json!({"name": "late_results.ack", "arguments": {"through": through}})).await
        {
            Ok(_) => self.set_ack(None),
            Err(error) => {
                // A provider that restarted since the cursor was committed answers with its
                // new incarnation. Nothing is left to acknowledge: its old entries come back
                // on the next pull, which starts over from the new incarnation. So this is
                // routine after every provider restart, not a failure worth a warning.
                if error.code
                    == cortexkit_role_tool_provider::late_results::CURSOR_INCARNATION_CHANGED
                {
                    self.set_ack(None);
                    tracing::info!(target: "native_tools", provider,
                        "a provider restarted before acknowledging; its next pull starts over");
                    return;
                }
                if error.code != "lease_invalidated" {
                    self.ack_failed(provider, &error);
                }
                if let AckState::Pending { due, .. } = &mut *self.ack.lock().unwrap() {
                    *due = tokio::time::Instant::now() + delay;
                }
            }
        }
    }

    fn invalid_page(
        &self,
        provider: &str,
        field: &str,
        expected: &str,
        received: &Value,
    ) -> LateReadError {
        // Warn once per provider poller: a provider that keeps sending a bad page would
        // otherwise log at every pull.
        if !self
            .invalid_page
            .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            tracing::warn!(target: "native_tools", provider, field, expected, received = %received,
                "a provider's late-results page was rejected");
        }
        LateReadError::cancelled(format!("mismatched_{field}"))
    }

    fn ack_failed(&self, provider: &str, error: &LateReadError) {
        let now = tokio::time::Instant::now();
        let mut last = self
            .last_ack_warning
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if last.is_none_or(|last| now - last >= LATE_ACK_WARN_INTERVAL) {
            *last = Some(now);
            tracing::warn!(target: "native_tools", provider, code = %error.code, outcome = error.kind,
                "a provider's late-results acknowledgement failed");
        }
    }
}

/// Both requests of a page use this route. An owned route also has to match the
/// feed's current lease; a borrowed route remains owned by its session's tool lane.
struct PageRoute {
    route: Arc<dyn Route>,
    owned: bool,
}

struct LateLease {
    key: String,
    source: Arc<dyn LateSource>,
    page: Arc<PageRoute>,
    idle_at: tokio::time::Instant,
    // Dropping the slot tells the route watcher to close its route now.
    _stop: oneshot::Sender<()>,
}

struct FeedState {
    /// Held calls waiting on the feed, by waiter number: each one's call key and how it
    /// is woken.
    waiters: HashMap<u64, FeedWait>,
    /// Routes the feed can be read through, by who offered them, each with when it
    /// lapses: a waiter's own route for as long as it waits, a hosted session's until it
    /// is no longer seen live.
    sources:
        std::collections::BTreeMap<String, (Arc<dyn LateSource>, Option<tokio::time::Instant>)>,
    lease: Option<LateLease>,
    next_waiter: u64,
    /// How many reads have started.
    started: u64,
    /// Someone needs a read that hasn't started yet, so the poller's pause ends now.
    /// Everyone asking before that read starts shares it.
    asked: bool,
    /// Which source the next read goes through; moved on when a read fails.
    turn: usize,
    /// The pause after the next read that finds nothing while a call waits.
    pace: Duration,
    polling: bool,
}

struct FeedWait {
    key: String,
    notify: Arc<tokio::sync::Notify>,
    /// Only a call without a recorded dispatch epoch needs its own route confirmed at intake.
    legacy: Option<LegacyWait>,
}

impl FeedState {
    fn legacy_source(waiters: &HashMap<u64, FeedWait>, key: &str) -> bool {
        legacy_late_scope::waiter_id(key)
            .and_then(|id| waiters.get(&id))
            .is_some_and(|wait| wait.legacy.is_some())
    }

    fn idle(&self) -> bool {
        // A command pull lends a source without registering a held-call waiter.
        !self.asked
            && self.waiters.is_empty()
            && self.sources.keys().all(|key| key.starts_with("session:"))
    }
}

struct ReadOffers {
    sources: Vec<(String, Arc<dyn LateSource>)>,
    idle: bool,
}

struct OpenRetry {
    delay: Duration,
    at: tokio::time::Instant,
}

#[derive(Default)]
struct OpenRetryState {
    scopes: HashMap<String, OpenRetry>,
    providers: HashMap<String, OpenRetry>,
    scope_opens: HashMap<String, Weak<Mutex<()>>>,
}

/// Hosted routes are optional. After a restart, an owner can register a session's
/// scope again without changing its reference or epoch. A missing provider can also
/// return. Probe both in the background without imposing the delay on callers.
#[derive(Default)]
struct OpenRetries {
    state: std::sync::Mutex<OpenRetryState>,
    changed: tokio::sync::Notify,
}

impl OpenRetries {
    fn state(&self) -> std::sync::MutexGuard<'_, OpenRetryState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn retry_at(&self, provider: &str, scope: Option<&str>) -> Option<tokio::time::Instant> {
        let state = self.state();
        state
            .providers
            .get(provider)
            .into_iter()
            .chain(scope.and_then(|scope| state.scopes.get(scope)))
            .map(|retry| retry.at)
            .max()
    }

    async fn lock_scope(&self, scope: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let gate = {
            let mut state = self.state();
            if let Some(gate) = state.scope_opens.get(scope).and_then(Weak::upgrade) {
                gate
            } else {
                state.scope_opens.retain(|_, gate| gate.strong_count() > 0);
                let gate = Arc::new(Mutex::new(()));
                state
                    .scope_opens
                    .insert(scope.to_owned(), Arc::downgrade(&gate));
                gate
            }
        };
        gate.lock_owned().await
    }

    fn record_open(
        &self,
        provider: &str,
        scope: Option<&str>,
        hosted: bool,
        result: &Result<Option<LateRoute>, LateReadError>,
    ) {
        let changed = match result {
            Ok(Some(LateRoute::Owned(_))) => {
                let mut state = self.state();
                let provider_cleared = state.providers.remove(provider).is_some();
                let scope_cleared = scope.is_some_and(|scope| state.scopes.remove(scope).is_some());
                provider_cleared || scope_cleared
            }
            Err(error) if hosted && error.stage == "open" => {
                let mut state = self.state();
                let (retries, key) = match (error.code.as_str(), scope) {
                    ("scope_not_live", Some(scope)) => (&mut state.scopes, scope),
                    ("unknown_module", _) => (&mut state.providers, provider),
                    _ => return,
                };
                let delay = retries.get(key).map_or(LATE_OPEN_RETRY_FIRST, |retry| {
                    (retry.delay * 2).min(LATE_OPEN_RETRY_MAX)
                });
                retries.insert(
                    key.to_owned(),
                    OpenRetry {
                        delay,
                        at: tokio::time::Instant::now() + delay,
                    },
                );
                true
            }
            _ => false,
        };
        if changed {
            self.changed.notify_waiters();
        }
    }
}

/// A feed's run of failed reads, kept by its poller so the log says when reads start
/// failing and when they recover, once each, not once per read.
#[derive(Default)]
struct ReadHealth {
    failures: u64,
    since: Option<tokio::time::Instant>,
    dropped_ended: usize,
}
impl ReadHealth {
    fn failed(&mut self, provider: &str, error: &LateReadError, waiters: usize, dropped: usize) {
        self.failures += 1;
        self.dropped_ended += dropped;
        if self.since.is_none() {
            self.since = Some(tokio::time::Instant::now());
            tracing::info!(target: "native_tools", provider, stage = error.stage,
                code = %error.code, waiters, dropped_ended = dropped,
                "a provider's late-results feed read started failing");
        }
    }

    fn succeeded(&mut self, provider: &str, waiters: usize) {
        if let Some(since) = self.since.take() {
            tracing::info!(target: "native_tools", provider, waiters, failed_reads = self.failures,
                failed_ms = since.elapsed().as_millis() as u64, dropped_ended = self.dropped_ended,
                "a provider's late-results feed reads recovered");
            self.failures = 0;
            self.dropped_ended = 0;
        }
    }
}

/// The feeds of the module whose ledger is `ledger`, one per provider, each shared by
/// everyone reading it. A process may hold several ledgers (tests do), so feeds are kept
/// per ledger, under the ledger's address; the entry is dropped once the ledger is gone,
/// before its address can name another.
struct LedgerFeeds {
    ledger: Weak<<SharedLedger as std::ops::Deref>::Target>,
    /// The data folder of the module whose runner this is, once it said so
    /// ([`share_late_results`]).
    module: Option<PathBuf>,
    providers: HashMap<String, Weak<LateFeed>>,
    /// A deferred open is still deferred if all of the feed's offers lapse and it exits.
    open_retries: Arc<OpenRetries>,
    /// The scopes the daemon said have ended, for every feed of this ledger. Kept while
    /// the ledger lives, not only while a feed does: a feed stops when it has no source
    /// left, and a session still recorded would otherwise offer its ended scope to the
    /// next feed again.
    ended_scopes: Arc<std::sync::Mutex<HashSet<String>>>,
    scope_retired: Arc<tokio::sync::Notify>,
    streams: HashMap<String, Arc<StreamHealth>>,
    bus_failures: u64,
    bus_reason: Option<&'static str>,
}
impl LedgerFeeds {
    fn new(ledger: &SharedLedger) -> Self {
        Self {
            ledger: Arc::downgrade(ledger),
            module: None,
            providers: Default::default(),
            open_retries: Default::default(),
            ended_scopes: Default::default(),
            scope_retired: Default::default(),
            streams: Default::default(),
            bus_failures: 0,
            bus_reason: None,
        }
    }
}
type Feeds = HashMap<usize, LedgerFeeds>;
static FEEDS: std::sync::OnceLock<std::sync::Mutex<Feeds>> = std::sync::OnceLock::new();

/// Several runners of one module, each with its own store, can call the same provider. The
/// provider knows only the module: it gives each of them every result, and forgets what any of
/// them acknowledges. So a runner takes in only the results of calls that its own store sent,
/// and acknowledges only what the module's other runners don't wait for. Say it for each runner
/// of the module whose data folder is `module`, before its first feed opens.
pub fn share_late_results(ledger: &SharedLedger, module: &std::path::Path) {
    let mut feeds = FEEDS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    feeds.retain(|_, feeds| feeds.ledger.strong_count() > 0);
    feeds
        .entry(Arc::as_ptr(ledger) as usize)
        .or_insert_with(|| LedgerFeeds::new(ledger))
        .module = Some(module.to_owned());
}

/// Whether each other runner of this module has read `provider`'s feed as far as `through`, or
/// waits for no result of it. One that waits reads on by itself, so the acknowledgement goes out
/// at a later try.
fn others_have_read(ledger: &SharedLedger, provider: &str, through: &Value) -> bool {
    use cortexkit_role_tool_provider::late_results::Cursor;
    let others: Vec<SharedLedger> = {
        let Some(feeds) = FEEDS.get() else {
            return true;
        };
        let feeds = feeds.lock().unwrap_or_else(|p| p.into_inner());
        let own = Arc::as_ptr(ledger) as usize;
        let Some(module) = feeds.get(&own).and_then(|feeds| feeds.module.as_ref()) else {
            return true;
        };
        feeds
            .iter()
            .filter(|(other, feeds)| **other != own && feeds.module.as_ref() == Some(module))
            .filter_map(|(_, feeds)| feeds.ledger.upgrade())
            .collect()
    };
    let through = serde_json::from_value::<Cursor>(through.clone()).ok();
    others.iter().all(|other| {
        let other = other.lock().unwrap_or_else(|p| p.into_inner());
        let read = other.late_cursor(provider).ok().flatten();
        let read = read.and_then(|cursor| serde_json::from_str::<Cursor>(&cursor).ok());
        let past = read.zip(through.as_ref()).is_some_and(|(read, through)| {
            read.provider_incarnation == through.provider_incarnation && read.seq >= through.seq
        });
        // A store that can't be read may still wait for something.
        past || other
            .agent_data_store()
            .with_read(|conn| {
                conn.prepare_cached(unstored::WAITS)?
                    .query_row([provider], |row| row.get::<_, bool>(0))
            })
            .is_ok_and(|waits| !waits)
    })
}

fn existing_late_feeds(ledger: &SharedLedger) -> Vec<Arc<LateFeed>> {
    let Some(feeds) = FEEDS.get() else {
        return Vec::new();
    };
    feeds
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(&(Arc::as_ptr(ledger) as usize))
        .into_iter()
        .flat_map(|feeds| feeds.providers.values())
        .filter_map(Weak::upgrade)
        .collect()
}

/// End every feed of the module whose ledger is `ledger`, as its process exiting does: each
/// poller stops at once instead of reading on until its sources lapse. A test that starts
/// the module again in-process needs the old instance's ledger, and with it the store's
/// lease, let go.
#[cfg(any(test, feature = "test-seams"))]
pub fn end_late_feeds(ledger: &SharedLedger) {
    for feed in existing_late_feeds(ledger) {
        let mut state = feed.state();
        state.sources.clear();
        state.lease = None;
        state.asked = true;
        drop(state);
        feed.kick.notify_waiters();
    }
}

fn late_feed(ledger: &SharedLedger, provider: &str) -> Arc<LateFeed> {
    let mut feeds = FEEDS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    feeds.retain(|_, feeds| feeds.ledger.strong_count() > 0);
    let feeds = feeds
        .entry(Arc::as_ptr(ledger) as usize)
        .or_insert_with(|| LedgerFeeds::new(ledger));
    feeds.providers.retain(|_, feed| feed.strong_count() > 0);
    if let Some(feed) = feeds.providers.get(provider).and_then(Weak::upgrade) {
        return feed;
    }
    let local_dispatches_only = feeds.module.is_some();
    let feed = Arc::new(LateFeed {
        ledger: ledger.clone(),
        provider: provider.to_owned(),
        open_retries: feeds.open_retries.clone(),
        ended_scopes: feeds.ended_scopes.clone(),
        scope_retired: feeds.scope_retired.clone(),
        owned_route: Default::default(),
        stream: feeds
            .streams
            .entry(provider.to_owned())
            .or_insert_with(|| {
                Arc::new(StreamHealth {
                    local_dispatches_only,
                    ..StreamHealth::default()
                })
            })
            .clone(),
        state: std::sync::Mutex::new(FeedState {
            waiters: HashMap::new(),
            sources: Default::default(),
            lease: None,
            next_waiter: 0,
            started: 0,
            asked: false,
            turn: 0,
            pace: LATE_FAST,
            polling: false,
        }),
        kick: tokio::sync::Notify::new(),
        finished: tokio::sync::watch::channel(0).0,
        committed: tokio::sync::watch::channel(0).0,
    });
    feeds
        .providers
        .insert(provider.to_owned(), Arc::downgrade(&feed));
    feed
}

/// Offer session `key`'s route to `provider` until `key` hasn't offered it again for
/// [`LATE_SOURCE_KEPT`]. A different bind or scope replaces the old offer.
/// A hosted session offers its route this way for every provider its plan names.
/// The feed checks the provider's declaration before using the offer for an idle read.
pub(crate) fn keep_late_source(
    ledger: &SharedLedger,
    provider: &str,
    key: &str,
    source: impl FnOnce() -> Arc<dyn LateSource>,
) {
    let source = source();
    let feed = late_feed(ledger, provider);
    let mut state = feed.state();
    let now = tokio::time::Instant::now();
    let until = now + LATE_SOURCE_KEPT;
    let key = format!("session:{key}");
    let changed = if feed.source_ended(source.as_ref()) {
        state.sources.remove(&key).is_some()
    } else if let Some((_, lapses)) = state.sources.get_mut(&key).filter(|(old, lapses)| {
        lapses.is_none_or(|lapses| lapses > now) && same_late_source(old, &source)
    }) {
        *lapses = Some(until);
        false
    } else {
        state.sources.insert(key, (source, Some(until)));
        true
    };
    feed.discard_stale_lease(&mut state);
    if !state.sources.is_empty() {
        feed.start(&mut state);
    }
    if changed {
        feed.kick.notify_waiters();
    }
}

/// Stop offering a departed session's background routes. Calls waiting on the same
/// feeds keep their own sources, even when they use the same bind or scope.
pub(crate) fn retire_late_session(ledger: &SharedLedger, key: &str) {
    let key = format!("session:{key}");
    for feed in existing_late_feeds(ledger) {
        let mut state = feed.state();
        if state.sources.remove(&key).is_some() {
            feed.discard_stale_lease(&mut state);
            drop(state);
            feed.kick.notify_waiters();
        }
    }
}

/// Have `provider`'s late-results feed read in a read that starts after this call, through
/// `source` if no other route serves, and wait until that read finished or `limit`
/// passed. Callers asking before that read starts share it. `false` when it brought nothing
/// because the feed couldn't be read, or not to its end.
pub async fn read_late_once(
    ledger: &SharedLedger,
    provider: &str,
    source: Arc<dyn LateSource>,
    limit: Duration,
) -> bool {
    let feed = late_feed(ledger, provider);
    let mut finished = feed.finished.subscribe();
    let (_lent, target) = {
        let mut state = feed.state();
        let lent = feed.enlist(&mut state, source, false);
        feed.ask(&mut state);
        (lent, state.started + 1)
    };
    let _ = tokio::time::timeout(limit, finished.wait_for(|read| *read >= target)).await;
    let read_through = *feed.committed.borrow() >= target;
    read_through
}

/// Read after a bus wake, sharing the feed's serialized intake and durable cursor with
/// the backstop. A failed or unavailable read leaves the event unacknowledged.
pub async fn read_late_event(ledger: &SharedLedger, provider: &str) -> bool {
    use std::sync::atomic::Ordering;
    let feed = late_feed(ledger, provider);
    if feed.stream.events.fetch_add(1, Ordering::Relaxed) == 0 {
        tracing::info!(target: "native_tools", provider,
            "a provider's late-results stream reader first ran");
    }
    let mut committed = feed.committed.subscribe();
    let target = {
        let mut state = feed.state();
        let now = tokio::time::Instant::now();
        if !state.sources.iter().any(|(key, (source, _))| {
            feed.source_live(&state, key, source)
                && feed
                    .source_deferred_until(&state, key, source, now)
                    .is_none()
        }) {
            return false;
        }
        feed.start(&mut state);
        feed.ask(&mut state);
        state.started + 1
    };
    tokio::time::timeout(LATE_READ_LIMIT, committed.wait_for(|read| *read >= target))
        .await
        .is_ok_and(|result| result.is_ok())
}

pub fn late_stream_snapshot(ledger: &SharedLedger) -> Value {
    use std::sync::atomic::Ordering;
    let feeds = FEEDS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let providers: std::collections::BTreeMap<_, _> = feeds
        .get(&(Arc::as_ptr(ledger) as usize))
        .into_iter()
        .flat_map(|feeds| &feeds.streams)
        .map(|(provider, health)| {
            (
                provider.clone(),
                json!({
                    "events": health.events.load(Ordering::Relaxed),
                    "reads": health.reads.load(Ordering::Relaxed),
                }),
            )
        })
        .collect();
    let reader = feeds.get(&(Arc::as_ptr(ledger) as usize));
    json!({"providers": providers, "reader": {
        "failures": reader.map_or(0, |feeds| feeds.bus_failures),
        "reason": reader.and_then(|feeds| feeds.bus_reason),
    }})
}

fn late_bus_status(ledger: &SharedLedger, reason: Option<&'static str>) {
    let mut feeds = FEEDS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    feeds.retain(|_, feeds| feeds.ledger.strong_count() > 0);
    let feeds = feeds
        .entry(Arc::as_ptr(ledger) as usize)
        .or_insert_with(|| LedgerFeeds::new(ledger));
    feeds.bus_reason = reason;
    if reason.is_some() {
        feeds.bus_failures = feeds.bus_failures.saturating_add(1);
    }
}

/// A held call's place in a feed, and the route it lends the feed while it waits.
pub(crate) struct LateWaiter {
    feed: Arc<LateFeed>,
    id: u64,
    notify: Arc<tokio::sync::Notify>,
}
impl LateWaiter {
    /// Wait until an entry for the call is stored, or was since the last wait.
    pub(crate) async fn woken(&self) {
        self.notify.notified().await
    }
}
impl Drop for LateWaiter {
    fn drop(&mut self) {
        let mut state = self.feed.state();
        if state.waiters.remove(&self.id).is_some() && state.waiters.is_empty() {
            self.feed.log_pace(&state);
        }
        if state
            .sources
            .remove(&format!("waiter:{}", self.id))
            .is_some()
        {
            self.feed.kick.notify_waiters();
        }
        self.feed.discard_stale_lease(&mut state);
    }
}

impl LateFeed {
    fn state(&self) -> std::sync::MutexGuard<'_, FeedState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether someone in this module waits for the entries of call `call_key`.
    fn waits_for(&self, call_key: &str) -> bool {
        self.state()
            .waiters
            .values()
            .any(|wait| wait.key == call_key)
    }

    fn log_pace(&self, state: &FeedState) {
        tracing::info!(target: "native_tools", provider = %self.provider,
            pace = if state.waiters.is_empty() { "idle" } else { "waiting" },
            waiters = state.waiters.len(), "a provider's late-results feed changed pace");
    }

    fn source_ended(&self, source: &dyn LateSource) -> bool {
        source.scope_key().is_some_and(|scope| {
            self.ended_scopes
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(&scope)
        })
    }

    fn source_offered(state: &FeedState, key: &str, source: &Arc<dyn LateSource>) -> bool {
        state.sources.get(key).is_some_and(|(offered, lapses)| {
            Arc::ptr_eq(offered, source) && lapses.is_none_or(|at| at > tokio::time::Instant::now())
        })
    }

    fn source_live(&self, state: &FeedState, key: &str, source: &Arc<dyn LateSource>) -> bool {
        Self::source_offered(state, key, source)
            && (FeedState::legacy_source(&state.waiters, key)
                || !self.source_ended(source.as_ref()))
    }

    fn source_deferred_until(
        &self,
        state: &FeedState,
        key: &str,
        source: &Arc<dyn LateSource>,
        now: tokio::time::Instant,
    ) -> Option<tokio::time::Instant> {
        if !key.starts_with("session:")
            || state.lease.as_ref().is_some_and(|lease| {
                lease.key == key
                    && Arc::ptr_eq(&lease.source, source)
                    && self.lease_due(state).is_some()
            })
        {
            return None;
        }
        self.open_retries
            .retry_at(&self.provider, source.scope_key().as_deref())
            .filter(|&at| at > now)
    }

    fn lease_due(&self, state: &FeedState) -> Option<tokio::time::Instant> {
        let lease = state.lease.as_ref()?;
        if lease.page.route.is_closed()
            || lease.idle_at <= tokio::time::Instant::now()
            || !self.source_live(state, &lease.key, &lease.source)
        {
            return None;
        }
        let (_, lapses) = &state.sources[&lease.key];
        Some(lapses.map_or(lease.idle_at, |lapses| lapses.min(lease.idle_at)))
    }

    fn discard_stale_lease(&self, state: &mut FeedState) {
        if self.lease_due(state).is_none() {
            state.lease = None;
        }
    }

    async fn route_for(
        self: &Arc<Self>,
        key: &str,
        source: &Arc<dyn LateSource>,
        idle: bool,
        no_cursor: bool,
    ) -> Result<Option<Arc<PageRoute>>, LateReadError> {
        if idle && no_cursor && !source.serves_idle_reads() {
            return Ok(None);
        }
        {
            let mut state = self.state();
            self.discard_stale_lease(&mut state);
            if !self.source_live(&state, key, source) {
                return Err(LateReadError::cancelled("lease_invalidated"));
            }
            if let Some(lease) = state
                .lease
                .as_mut()
                .filter(|lease| lease.key == key && Arc::ptr_eq(&lease.source, source))
            {
                lease.idle_at = tokio::time::Instant::now() + LATE_ROUTE_IDLE;
                return Ok(Some(lease.page.clone()));
            }
            state.lease = None;
        }

        let guard = self.owned_route.clone().lock_owned().await;
        let scope = source.scope_key();
        let hosted = key.starts_with("session:");
        // Different providers may be ready to probe the same scope at once. Let the
        // first open decide whether the rest should defer without making a request.
        let scope_open = match (hosted, scope.as_deref()) {
            (true, Some(scope)) => Some(self.open_retries.lock_scope(scope).await),
            _ => None,
        };
        let idle = {
            let state = self.state();
            if !self.source_live(&state, key, source) {
                return Err(LateReadError::cancelled("lease_invalidated"));
            }
            idle && state.idle()
        };
        if idle && no_cursor && !source.serves_idle_reads() {
            return Ok(None);
        }
        if hosted
            && self
                .open_retries
                .retry_at(&self.provider, scope.as_deref())
                .is_some_and(|at| at > tokio::time::Instant::now())
        {
            return Ok(None);
        }
        let opened = source.clone().open(idle).await;
        self.open_retries
            .record_open(&self.provider, scope.as_deref(), hosted, &opened);
        drop(scope_open);
        let OpenedRoute { route, pushes } = match opened? {
            Some(LateRoute::Owned(opened)) => opened,
            Some(LateRoute::Borrowed(route)) => {
                return Ok(Some(Arc::new(PageRoute {
                    route,
                    owned: false,
                })))
            }
            None => return Ok(None),
        };
        // An unknown declaration can become known on the route that just opened.
        if idle && no_cursor && !source.serves_idle_reads() && self.state().idle() {
            let _ = tokio::time::timeout(Duration::from_millis(250), route.close()).await;
            return Ok(None);
        }
        let page = Arc::new(PageRoute { route, owned: true });
        let (stop, stopped) = oneshot::channel();
        {
            let mut state = self.state();
            if !page.route.is_closed() && self.source_live(&state, key, source) {
                state.lease = Some(LateLease {
                    key: key.to_owned(),
                    source: source.clone(),
                    page: page.clone(),
                    idle_at: tokio::time::Instant::now() + LATE_ROUTE_IDLE,
                    _stop: stop,
                });
            }
        }
        tokio::spawn(Self::watch_lease(
            Arc::downgrade(self),
            self.scope_retired.clone(),
            page.clone(),
            pushes,
            stopped,
            guard,
        ));
        Ok(Some(page))
    }

    /// Watch the owned route even when the feed has no reads scheduled. Every exit
    /// closes only this watcher's route; the next open waits for that close.
    async fn watch_lease(
        feed: Weak<Self>,
        scope_retired: Arc<tokio::sync::Notify>,
        page: Arc<PageRoute>,
        mut pushes: mpsc::Receiver<Value>,
        mut stopped: oneshot::Receiver<()>,
        _guard: tokio::sync::OwnedMutexGuard<()>,
    ) {
        let mut drain = true;
        loop {
            let retired = scope_retired.notified();
            tokio::pin!(retired);
            retired.as_mut().enable();
            let due = feed.upgrade().and_then(|feed| {
                let mut state = feed.state();
                if !state
                    .lease
                    .as_ref()
                    .is_some_and(|lease| Arc::ptr_eq(&lease.page, &page))
                {
                    return None;
                }
                let due = feed.lease_due(&state);
                if due.is_none() {
                    state.lease = None;
                }
                due
            });
            let Some(due) = due else { break };
            tokio::select! {
                _ = &mut stopped => break,
                _ = retired => {},
                _ = tokio::time::sleep_until(due) => {},
                push = pushes.recv(), if drain => drain = push.is_some(),
            }
        }
        let _ = tokio::time::timeout(Duration::from_millis(250), page.route.close()).await;
    }

    async fn page_request(
        &self,
        key: &str,
        source: &Arc<dyn LateSource>,
        page: &Arc<PageRoute>,
        body: Value,
    ) -> Result<Value, LateReadError> {
        let ack = body["name"] == "late_results.ack";
        let mut request = page.route.request(body, LATE_BUDGET);
        let mut started = false;
        let result = std::future::poll_fn(|cx| {
            if !started {
                // Admit the request under the same lock as replacement/removal. In
                // particular, a stored page must not start an ACK on a stale lease.
                let mut state = self.state();
                self.discard_stale_lease(&mut state);
                let scope = source.scope_key();
                let ended = self.ended_scopes.lock().unwrap_or_else(|p| p.into_inner());
                if page.route.is_closed()
                    || !Self::source_offered(&state, key, source)
                    || (scope.is_some_and(|scope| ended.contains(&scope))
                        && !FeedState::legacy_source(&state.waiters, key))
                    || page.owned
                        && !state
                            .lease
                            .as_ref()
                            .is_some_and(|lease| Arc::ptr_eq(&lease.page, page))
                {
                    return std::task::Poll::Ready(Err(LateReadError::cancelled(
                        "lease_invalidated",
                    )));
                }
                started = true;
                return request.as_mut().poll(cx).map_err(Into::into);
            }
            request.as_mut().poll(cx).map_err(Into::into)
        })
        .await;
        if ack && matches!(&result, Err(error) if error.code == "scope_ended") {
            self.retire_source(key, source);
        }
        result
    }

    /// A daemon refusal ends delivery authority for the whole scope epoch, not just
    /// one connection. Keep that fact while the ledger lives, even if its feed stops
    /// and a still-recorded head offers the same scope again later.
    fn retire_source(&self, key: &str, source: &Arc<dyn LateSource>) -> usize {
        let scope = source.scope_key();
        if let Some(scope) = &scope {
            self.ended_scopes
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(scope.clone());
            self.scope_retired.notify_waiters();
        }
        let mut state = self.state();
        let FeedState {
            sources, waiters, ..
        } = &mut *state;
        let before = sources.len();
        sources.retain(|offered, (other, _)| {
            FeedState::legacy_source(waiters, offered)
                || !(offered == key && Arc::ptr_eq(other, source)
                    || scope.is_some() && other.scope_key() == scope)
        });
        if state.lease.as_ref().is_some_and(|lease| lease.key == key) {
            state.lease = None;
        }
        self.discard_stale_lease(&mut state);
        before - state.sources.len()
    }

    async fn read_sources(
        self: &Arc<Self>,
        offers: ReadOffers,
        health: &mut ReadHealth,
    ) -> Result<LatePage, LateReadError> {
        // A stored cursor can still need an ACK or have results after it. Only a read
        // with no waiter, explicit request, or saved cursor is optional.
        let no_cursor = offers.idle
            && matches!(
                self.ledger
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .late_cursor(&self.provider),
                Ok(None)
            );
        let mut last = Outcome::Cancelled.into();
        for (key, source) in offers.sources {
            if !self.source_live(&self.state(), &key, &source) {
                continue;
            }
            let read = match self.route_for(&key, &source, offers.idle, no_cursor).await {
                Ok(Some(route)) => {
                    self.note_scope_open(source.as_ref(), route.route.as_ref());
                    self.probe_legacy_scope(&key, source.clone());
                    pull_late(
                        &self.ledger,
                        &self.provider,
                        &self.stream,
                        |body| self.page_request(&key, &source, &route, body),
                        |call_key| self.waits_for(call_key),
                        |entry| self.unconfirmed_wait(entry),
                    )
                    .await
                }
                Ok(None) => {
                    self.probe_legacy_scope(&key, source);
                    continue;
                }
                Err(error) => {
                    self.probe_legacy_scope(&key, source.clone());
                    Err(error)
                }
            };
            {
                let mut state = self.state();
                self.discard_stale_lease(&mut state);
                if let Some(lease) = &mut state.lease {
                    lease.idle_at = tokio::time::Instant::now() + LATE_ROUTE_IDLE;
                }
            }
            match read {
                Ok(page) => {
                    health.succeeded(&self.provider, self.state().waiters.len());
                    return Ok(page);
                }
                Err(error) => {
                    let dropped = if error.code == "scope_ended" {
                        self.retire_source(&key, &source)
                    } else {
                        0
                    };
                    let mut state = self.state();
                    state.turn = state.turn.wrapping_add(1);
                    health.failed(&self.provider, &error, state.waiters.len(), dropped);
                    last = error;
                    // An idle reader needs no urgent retry. A waiting call must not
                    // spend a whole polling interval on each unusable session route.
                    if state.waiters.is_empty() {
                        break;
                    }
                }
            }
        }
        Err(last)
    }

    /// Start the poller unless it runs.
    fn start(self: &Arc<Self>, state: &mut FeedState) {
        if !state.polling {
            state.polling = true;
            tokio::spawn(self.clone().poll());
        }
    }

    /// Ask for a read now, unless one is already asked for and hasn't started.
    fn ask(&self, state: &mut FeedState) {
        if !state.asked {
            state.asked = true;
            self.kick.notify_waiters();
        }
    }

    /// Lend `source` to the feed until the returned waiter is dropped, starting the
    /// poller if needed.
    fn enlist(
        self: &Arc<Self>,
        state: &mut FeedState,
        source: Arc<dyn LateSource>,
        reopen_legacy: bool,
    ) -> LateWaiter {
        let id = state.next_waiter;
        state.next_waiter += 1;
        if reopen_legacy || !self.source_ended(source.as_ref()) {
            state.sources.insert(format!("waiter:{id}"), (source, None));
            self.kick.notify_waiters();
        }
        self.start(state);
        LateWaiter {
            feed: self.clone(),
            id,
            notify: Arc::new(tokio::sync::Notify::new()),
        }
    }

    /// Wait on `call_key`'s entries through the returned waiter, lending `source`.
    fn wait(
        self: &Arc<Self>,
        call_key: &str,
        source: Arc<dyn LateSource>,
        legacy: Option<LegacyWait>,
    ) -> LateWaiter {
        let mut state = self.state();
        let legacy_wait = legacy.is_some();
        let waiter = self.enlist(&mut state, source, legacy_wait);
        state.waiters.insert(
            waiter.id,
            FeedWait {
                key: call_key.to_owned(),
                notify: waiter.notify.clone(),
                legacy,
            },
        );
        if state.waiters.len() == 1 {
            self.log_pace(&state);
        }
        // Before the provider's first stream wake, polling also serves providers that
        // have not connected to the bus. Afterwards events, not new waiters, wake reads.
        if legacy_wait
            || self
                .stream
                .events
                .load(std::sync::atomic::Ordering::Relaxed)
                == 0
        {
            state.pace = LATE_FAST;
            self.ask(&mut state);
        }
        waiter
    }

    /// Wait for the normal read cadence, or, when every offer is deferred, for the
    /// first route that can be used instead of polling an empty feed.
    async fn next_read(
        &self,
        mut after: Option<(tokio::time::Instant, Duration)>,
    ) -> Option<ReadOffers> {
        loop {
            // Register the wakes before reading state so a change cannot be lost
            // between choosing a deadline and starting to wait on it.
            let kicked = self.kick.notified();
            let retry_changed = self.open_retries.changed.notified();
            let retired = self.scope_retired.notified();
            tokio::pin!(kicked, retry_changed, retired);
            kicked.as_mut().enable();
            retry_changed.as_mut().enable();
            retired.as_mut().enable();
            let due = {
                let mut state = self.state();
                let now = tokio::time::Instant::now();
                let FeedState {
                    sources, waiters, ..
                } = &mut *state;
                sources.retain(|key, (source, lapses)| {
                    lapses.is_none_or(|lapses| lapses > now)
                        && (FeedState::legacy_source(waiters, key)
                            || !self.source_ended(source.as_ref()))
                });
                self.discard_stale_lease(&mut state);
                if state.sources.is_empty() {
                    state.polling = false;
                    return None;
                }
                let mut sources = Vec::new();
                let mut next_due = None;
                for (key, (source, lapses)) in &state.sources {
                    if let Some(retry) = self.source_deferred_until(&state, key, source, now) {
                        let due = lapses.map_or(retry, |lapses| retry.min(lapses));
                        next_due = Some(
                            next_due.map_or(due, |earlier: tokio::time::Instant| earlier.min(due)),
                        );
                    } else {
                        sources.push((key, source));
                    }
                }
                if sources.is_empty() {
                    after = None;
                    next_due.expect("at least one deferred source has a deadline")
                } else if let Some(due) = after
                    .filter(|_| !state.asked)
                    .map(|(read_at, pause)| self.poll_due(&state, read_at, pause))
                    .filter(|&at| at > now)
                {
                    due
                } else {
                    let turn = state.turn % sources.len();
                    sources.rotate_left(turn);
                    state.prioritize_late_sources(&mut sources, now);
                    let sources = sources
                        .into_iter()
                        .map(|(key, source)| (key.clone(), source.clone()))
                        .collect();
                    state.started += 1;
                    self.stream
                        .reads
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let idle = state.idle();
                    state.asked = false;
                    return Some(ReadOffers { sources, idle });
                }
            };
            tokio::select! {
                _ = tokio::time::sleep_until(due) => {}
                _ = kicked => {}
                _ = retry_changed => {}
                _ = retired => {}
            }
        }
    }

    fn poll_due(
        &self,
        state: &FeedState,
        read_at: tokio::time::Instant,
        pause: Duration,
    ) -> tokio::time::Instant {
        let due = read_at
            + if state.pending_legacy() {
                pause
            } else if self
                .stream
                .events
                .load(std::sync::atomic::Ordering::Relaxed)
                > 0
            {
                LATE_BACKSTOP
            } else if state.waiters.is_empty() {
                LATE_IDLE
            } else {
                pause
            };
        // An unconfirmed ACK gets its own bounded retry cadence while the feed is quiet.
        self.stream.ack_time().map_or(due, |ack_due| {
            ack_due.max(read_at + LATE_ACK_RETRY_FIRST).min(due)
        })
    }

    /// Read until no route is offered: a page at once while the feed has more or a
    /// read is requested, otherwise at the waiting or idle pace.
    async fn poll(self: Arc<Self>) {
        let mut health = ReadHealth::default();
        let mut after = None;
        while let Some(sources) = self.next_read(after).await {
            let read = match tokio::time::timeout(
                LATE_READ_LIMIT,
                self.read_sources(sources, &mut health),
            )
            .await
            {
                Ok(read) => read,
                Err(_) => {
                    let error = Outcome::DeadlineExceeded.into();
                    health.failed(&self.provider, &error, self.state().waiters.len(), 0);
                    Err(error)
                }
            };
            let more = matches!(&read, Ok(page) if page.more);
            if matches!(&read, Ok(page) if !page.more) {
                self.committed.send_replace(self.state().started);
            }
            self.finished.send_modify(|read| *read += 1);
            let pause = {
                let mut state = self.state();
                if let Ok(page) = &read {
                    for wait in state.waiters.values() {
                        if page.keys.contains(&wait.key) {
                            wait.notify.notify_one();
                        }
                    }
                }
                if matches!(&read, Ok(page) if !page.keys.is_empty()) {
                    state.pace = LATE_FAST;
                }
                let pause = state.pace;
                state.pace = (pause * 2).min(LATE_SLOW);
                pause
            };
            after = (!more).then(|| (tokio::time::Instant::now(), pause));
        }
    }
}

fn held_result(
    entry: &cortexkit_role_tool_provider::late_results::LateEntry,
) -> Option<TerminalReply> {
    match entry.kind.as_str() {
        "result" => Some(match &entry.result {
            Some(result) => TerminalReply::payload(result.clone()),
            None => TerminalReply::status(Outcome::Completed {
                result: json!({"content":[{"type":"text","text":format!("The provider retained only the call outcome: {}.", entry.outcome.as_deref().unwrap_or("unknown"))}]}),
            }),
        }),
        "not_started" => Some(TerminalReply::status(Outcome::Completed {
            result: json!({"content":[{"type":"text","text":"The call never ran."}],"isError":true}),
        })),
        "expired" => Some(TerminalReply::status(Outcome::OutcomeUnknown {
            code: "result_lost".into(),
            message: ANSWER_EXPIRED_MESSAGE.into(),
            detail: json!({"cause": "expired"}),
            route_end: None,
        })),
        _ => None,
    }
}

/// A terminal entry for this address on the authenticated provider's feed, from disk or memory.
/// An entry for the address but a different chat settles the wait without a provider payload.
pub(crate) fn stored_late_result(
    ledger: &SharedLedger,
    provider: &str,
    call_key: &str,
    scope: &crate::management::SessionScope,
    carrier: &str,
    dispatch_epoch: Option<u64>,
) -> Option<TerminalReply> {
    let feed = late_feed(ledger, provider);
    let legacy = feed.state().legacy_proof(call_key, scope, carrier);
    if dispatch_epoch.is_none() && legacy == LegacyScope::Pending {
        return None;
    }
    let mut stored = ledger
        .lock()
        .ok()
        .and_then(|ledger| ledger.late_entries(provider, call_key).ok())
        .unwrap_or_default();
    stored.extend(unstored::entries_of(&feed.stream, call_key));
    matching_late_result(&stored, call_key, scope, carrier, dispatch_epoch, legacy)
}

pub(crate) fn legacy_late_proof(
    ledger: &SharedLedger,
    provider: &str,
    call_key: &str,
    scope: &crate::management::SessionScope,
    carrier: &str,
) -> LegacyScope {
    late_feed(ledger, provider)
        .state()
        .legacy_proof(call_key, scope, carrier)
}

pub(crate) const LATE_SCOPE_MISMATCH: &str = "late_result_scope_mismatch";

fn terminal_late_kind(kind: &str) -> bool {
    matches!(kind, "result" | "not_started" | "expired")
}

fn late_address_matches(
    entry: &cortexkit_role_tool_provider::late_results::LateEntry,
    call_key: &str,
    custodian: &str,
) -> bool {
    entry.call_key == call_key
        && entry.invocation_id.is_none()
        && crate::module_identity::same_principal_text(&entry.custodian, custodian)
}

pub(crate) fn matching_late_result(
    stored: &[String],
    call_key: &str,
    scope: &crate::management::SessionScope,
    carrier: &str,
    dispatch_epoch: Option<u64>,
    legacy: LegacyScope,
) -> Option<TerminalReply> {
    let epochs = match dispatch_epoch {
        Some(exact) => Some(exact..=exact),
        None => match legacy {
            LegacyScope::Confirmed(confirmed) => Some(scope.epoch..=confirmed),
            LegacyScope::Rejected => None,
            LegacyScope::Pending => return None,
        },
    };
    let owner = match &scope.owner {
        subc_protocol::Principal::Reserved { module_id } => format!("reserved:{module_id}"),
        _ => String::new(),
    };
    let custodian = format!("reserved:{carrier}");
    stored
        .iter()
        .filter_map(|entry| {
            serde_json::from_str::<cortexkit_role_tool_provider::late_results::LateEntry>(entry)
                .ok()
        })
        .filter(|entry| late_address_matches(entry, call_key, &custodian))
        .find_map(|entry| {
            if !terminal_late_kind(&entry.kind) {
                return None;
            }
            if epochs
                .as_ref()
                .is_none_or(|epochs| !epochs.contains(&entry.scope_epoch))
                || entry.scope_ref != scope.scope_ref
                || !crate::module_identity::same_principal_text(&entry.owner, &owner)
            {
                return Some(TerminalReply::status(Outcome::unknown(
                    LATE_SCOPE_MISMATCH,
                    Value::Null,
                )));
            }
            held_result(&entry)
        })
}

/// Wait on `provider`'s late-results feed for `call_key`'s entries, lending `source` to
/// the feed while the returned waiter lives: for a call that no lane of this module
/// holds, such as one an earlier run of the module sent.
pub(crate) fn late_waiter(
    ledger: &SharedLedger,
    provider: &str,
    call_key: &str,
    source: Arc<dyn LateSource>,
    scope: &crate::management::SessionScope,
    dispatch_epoch: Option<u64>,
    carrier: &str,
) -> LateWaiter {
    let legacy = dispatch_epoch
        .is_none()
        .then(|| LegacyWait::new(scope, carrier, source.as_ref()));
    late_feed(ledger, provider).wait(call_key, source, legacy)
}

struct OwnerLane {
    away: Arc<crate::absent::AwayClock>,
    held: std::sync::Mutex<
        std::collections::BTreeMap<String, cortexkit_role_llm_runner::run::HeldCall>,
    >,
    tools: Vec<CatalogTool>,
    module_id: String,
    preset: Option<String>,
    catalog_request: CatalogRequest,
    provider: Arc<dyn Provider>,
    ledger: SharedLedger,
    route: Mutex<Option<SlotRoute>>,
    calls: Calls,
    closed: Arc<std::sync::atomic::AtomicBool>,
    scope: crate::management::SessionScope,
    /// The session's own identity, which this module's routes bind with ([`tool_bind`]).
    bind: SessionBind,
    /// The module that carries this lane's calls ([`OwnerContext::carrier`]).
    carrier: String,
    /// Whether the module's catalog declares `late_results`: it may settle a call later,
    /// so a call it hands back can still deliver its result ([`call_yield`]).
    late_results: bool,
    /// Whether this lane's call routes opt into `reply_custody` (tool-provider §7.1), as
    /// the frozen catalog allows ([`custody_opt_in`]).
    reply_custody: bool,
}

/// A call occupies the lane until its future ends, including when a shutdown drops
/// the provider wait to answer the host with an unknown result.
struct RegisteredCall<'a> {
    lane: &'a OwnerLane,
    key: &'a str,
}

impl Drop for RegisteredCall<'_> {
    fn drop(&mut self) {
        self.lane
            .held
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(self.key);
        self.lane
            .calls
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(self.key);
    }
}

/// The tools already offered by the host, grouped by the provider that supplied them.
pub(crate) type OfferedTools = HashMap<String, Vec<CatalogTool>>;

pub(crate) struct LanePlan<'a> {
    pub selections: &'a [Selection],
    /// `None` for sessions that don't have a stored tool surface.
    pub offered: Option<&'a OfferedTools>,
    pub routes: tool_routes::OfferedRoutes,
}

/// A lane's route to one module, as its slot holds it.
#[derive(Clone)]
struct SlotRoute {
    route: Arc<dyn Route>,
    /// Turns true once the route hands over no more pushes ([`drain_pushes`]).
    ended: watch::Receiver<bool>,
}

struct ToolReply {
    result: Result<ProviderReply, ToolFailure>,
    stopped: Option<Stop>,
    asked: bool,
}
impl SlotRoute {
    /// Whether the route is done: it says it closed, or its push channel ended.
    /// A subc route's pushes end only when it closes.
    fn closed(&self) -> bool {
        self.route.is_closed() || *self.ended.borrow()
    }
}

impl Lane {
    /// Freeze a session's tools from `selections`. `bind` is the session's own identity,
    /// which every module's tool routes bind with ([`tool_bind`]).
    pub async fn freeze(
        provider: Arc<dyn Provider>,
        ledger: SharedLedger,
        scope: crate::management::SessionScope,
        selections: &[Selection],
        bind: SessionBind,
    ) -> Result<Arc<Self>, OpenSessionError> {
        // The module this process runs as is the one its routes attest, so providers name
        // it as the custodian of the late results of the calls it sends.
        Self::freeze_carried_by(crate::MODULE_ID, provider, ledger, scope, selections, bind).await
    }
    /// [`Lane::freeze`], for calls `carrier` sends.
    pub(crate) async fn freeze_carried_by(
        carrier: &str,
        provider: Arc<dyn Provider>,
        ledger: SharedLedger,
        scope: crate::management::SessionScope,
        selections: &[Selection],
        bind: SessionBind,
    ) -> Result<Arc<Self>, OpenSessionError> {
        Self::freeze_inner(
            carrier,
            provider,
            ledger,
            scope,
            LanePlan {
                selections,
                offered: None,
                routes: Default::default(),
            },
            bind,
            (Arc::default(), None),
        )
        .await
        .map_err(|error| error.reason)
    }

    pub(crate) async fn freeze_recovering(
        provider: Arc<dyn Provider>,
        ledger: SharedLedger,
        scope: crate::management::SessionScope,
        plan: LanePlan<'_>,
        bind: SessionBind,
        away: Arc<crate::absent::AwayClock>,
        session: &str,
    ) -> Result<Arc<Self>, FreezeError> {
        Self::freeze_inner(
            crate::MODULE_ID,
            provider,
            ledger,
            scope,
            plan,
            bind,
            (away, Some(session)),
        )
        .await
    }

    async fn freeze_inner(
        carrier: &str,
        provider: Arc<dyn Provider>,
        ledger: SharedLedger,
        scope: crate::management::SessionScope,
        plan: LanePlan<'_>,
        bind: SessionBind,
        recovery: (Arc<crate::absent::AwayClock>, Option<&str>),
    ) -> Result<Arc<Self>, FreezeError> {
        let (away, session) = recovery;
        let mut entries = Vec::new();
        let mut absent = Vec::new();
        let mut names = HashSet::new();
        let mut catalog_cache = HashMap::new();
        let calls = Calls::default();
        let closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let owner_context = OwnerContext {
            away: away.clone(),
            provider: provider.clone(),
            ledger: ledger.clone(),
            scope: scope.clone(),
            bind,
            calls: calls.clone(),
            closed: closed.clone(),
            carrier: carrier.to_owned(),
        };
        for selection in plan.selections {
            let module_id = selection.module_id.clone();
            let catalog = cached_catalog(
                &provider,
                &module_id,
                owner_context.bind.for_provider(&module_id),
                &scope,
                catalog_request(selection),
                &mut catalog_cache,
            )
            .await;
            let absent_module = catalog.as_ref().err().and_then(FreezeError::absent_module);
            if let (Some(session), Some(module)) = (session, absent_module) {
                // Only a lane frozen for a session's calls leaves a provider out: a call
                // of its tools can then be answered to wait for it, while the session's
                // other tools run. Reading the clock starts the session's wait on it.
                away.waits(session, module);
                absent.push(AbsentProvider {
                    module_id: module_id.clone(),
                    tools: plan.offered.map(|offered| {
                        offered
                            .get(&module_id)
                            .into_iter()
                            .flatten()
                            .map(|tool| tool.name.clone())
                            .collect()
                    }),
                });
                continue;
            }
            if absent_module.is_none() {
                if let Some(session) = session {
                    away.answered(session, &module_id);
                }
            }
            let catalog = catalog?;
            let offered = plan
                .offered
                .map(|offered| offered.get(&module_id).map(Vec::as_slice).unwrap_or(&[]));
            let entry = OwnerLane::freeze(
                owner_context.clone(),
                module_id.clone(),
                selection,
                &catalog,
                offered,
                &plan.routes,
            )?;
            for name in entry.tools.iter().map(|tool| &tool.name) {
                if !names.insert(name.clone()) {
                    return Err(
                        OpenSessionError::NativeToolNameCollision { name: name.clone() }.into(),
                    );
                }
            }
            entries.push(entry);
        }
        Ok(Arc::new(Self {
            entries,
            routes: plan.routes,
            routed: Default::default(),
            absent,
        }))
    }
    /// Whether the lane froze without a provider ([`Lane::absent`]).
    pub(crate) fn partial(&self) -> bool {
        !self.absent.is_empty()
    }
    /// The provider the lane froze without that serves `name`, when the lane itself
    /// doesn't: a call of it must wait for that provider, or fail as unavailable, and is
    /// never sent.
    pub(crate) fn absent_provider(&self, name: &str) -> Option<&str> {
        if self
            .entries
            .iter()
            .any(|entry| entry.tools.iter().any(|tool| tool.name == name))
        {
            return None;
        }
        self.absent
            .iter()
            .find(|absent| {
                absent
                    .tools
                    .as_ref()
                    .is_none_or(|tools| tools.contains(name))
            })
            .map(|absent| absent.module_id.as_str())
    }
    /// The schema the model was offered for tool `name`, with the argument that chooses a
    /// computer when it has one, or `None` when the lane offers no such tool.
    pub(crate) fn input_schema(&self, name: &str) -> Option<Value> {
        let mut tools = self.entries.iter().flat_map(|entry| &entry.tools);
        let schema = &tools.find(|tool| tool.name == name)?.input_schema;
        Some(match self.routes.get(name) {
            Some(offered) => offered.routes.offer(schema),
            None => schema.clone(),
        })
    }

    /// The operations that tool `name` accepts on its result, when it doesn't accept all.
    pub(crate) fn result_ops(&self, name: &str) -> Option<&[String]> {
        let mut tools = self.entries.iter().flat_map(|entry| &entry.tools);
        let tool = tools.find(|tool| tool.name == name)?;
        tool.result_ops.as_deref()
    }

    pub(crate) fn offers(&self, name: &str) -> bool {
        let mut tools = self.entries.iter().flat_map(|entry| &entry.tools);
        tools.any(|tool| tool.name == name)
    }

    /// What a call of `name` with `args` is sent under, from the frozen catalog: the
    /// module serving it, its schema pin, its reply budget and the session's scope.
    /// `None` when the lane offers no such tool.
    pub(crate) fn dispatch_facts(&self, name: &str, args: &Value) -> Option<DispatchFacts> {
        self.entries.iter().find_map(|entry| {
            let tool = entry.tools.iter().find(|tool| tool.name == name)?;
            Some(DispatchFacts {
                module_id: entry.module_id.clone(),
                schema_pin: tool.schema_pin().encode().ok()?,
                deadline_ms: OwnerLane::deadline(tool, args),
                scope: entry.scope.clone(),
                execution_mode: tool.execution_mode.clone(),
            })
        })
    }
    pub(crate) async fn execute_identified(
        &self,
        runner: impl Into<NoticeTarget>,
        session: SessionHandle,
        name: &str,
        identity: CallIdentity<'_>,
        args: Value,
    ) -> Intake {
        match self
            .entries
            .iter()
            .find(|e| e.tools.iter().any(|t| t.name == name))
        {
            Some(entry) => {
                entry
                    .execute(runner, session, name, identity, args, None)
                    .await
            }
            None => Outcome::ProviderError {
                code: "tool_not_selected".into(),
                message: "tool not selected at open".into(),
                detail: Value::Null,
            }
            .into(),
        }
    }
    pub(crate) fn has_late_results(&self, module: &str) -> bool {
        // A frozen catalog's session capability governs individual calls, not idle reads.
        self.entries
            .iter()
            .chain(self.routed.lock().unwrap().values())
            .any(|entry| entry.module_id == module && entry.late_results)
    }
    pub async fn cancel(&self, call_id: &str, stop: Stop) {
        for entry in &self.entries {
            entry.cancel(call_id, stop).await;
        }
    }
    pub async fn close(&self) {
        for entry in &self.entries {
            entry.close().await;
        }
    }
}
impl OwnerLane {
    /// [`OwnerLane::await_held_result`], then drop the stored entries for the call.
    #[cfg(any(test, feature = "test-seams"))]
    async fn await_held(
        &self,
        route: &Arc<dyn Route>,
        session: &SessionHandle,
        call_id: &str,
    ) -> Value {
        let result = self.await_held_result(route, session, call_id).await;
        self.forget_late(call_id);
        match result.raw_for_test() {
            Outcome::Completed { result } => result,
            other => json!(other),
        }
    }
    /// Withdraw held call `call_id` from its provider with `tool.withdraw`, as a stop of a
    /// call whose first reply held it must be (tool-provider §5): the held reply was the
    /// request's terminal frame, so a CANCEL reaches nothing and the provider could still
    /// run the call (once a person approves it, say). The answer says what became of the
    /// call, and the call ends so: `withdrawn` or `refused` means it never ran
    /// (`cancelled`); `completed` gives its result; `already_started` its outcome, or
    /// `outcome_unknown`. Any other answer, or none, proves nothing about whether the
    /// call stopped, and the call ends `outcome_unknown`. The answer is recorded with
    /// the call when the caller keeps a record of it.
    #[allow(clippy::too_many_arguments)]
    async fn withdraw(
        self: &Arc<Self>,
        route: &Arc<dyn Route>,
        session: &SessionHandle,
        tool: &CatalogTool,
        identity: &CallIdentity<'_>,
        deadline: tokio::time::Instant,
        target: NoticeTarget,
        policy: Policy,
        stop: Stop,
    ) -> Intake {
        let owner = self.clone();
        let (call, opened, handle, log) = (
            identity.call_key.to_owned(),
            route.clone(),
            session.clone(),
            identity.log.clone(),
        );
        let mut withdrawal = tokio::spawn(async move {
            request_withdraw(
                Some(&opened),
                || owner.open_for(&handle),
                stop.explain(WithdrawArguments::new(call)),
                &mut false,
                log.as_deref(),
            )
            .await
        });
        let reply = match tokio::time::timeout_at(deadline + WITHDRAW_GRACE, &mut withdrawal).await
        {
            Ok(reply) => reply.unwrap_or_else(|_| Err("withdraw_task_lost".into())),
            Err(_) => {
                self.watch_late(
                    route,
                    session,
                    tool,
                    identity,
                    target,
                    Some(withdrawal),
                    policy,
                );
                return Outcome::unknown(
                    "withdraw_unanswered",
                    json!({"cause": "withdraw_deadline"}),
                )
                .into();
            }
        };
        let call_id = identity.call_key;
        let log = identity.log.as_deref();
        let outcome = finish_withdrawal(reply, log, policy.clone(), &identity.hooks).await;
        let unknown = matches!(outcome.outcome, Outcome::OutcomeUnknown { .. });
        if unknown {
            self.watch_late(route, session, tool, identity, target, None, policy);
        }
        self.held
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(call_id);
        // A result the provider kept before the withdrawal stays stored for the caller's
        // record to take ([`CallLog::late`]); with no record it goes now.
        if log.is_none() && !unknown {
            self.forget_late(call_id);
        }
        outcome
    }
    /// Drop the late results stored for held call `call_id`, once it took its result.
    fn forget_late(&self, call_id: &str) {
        unstored::forget_late(&self.ledger, &self.module_id, call_id);
    }
    /// Wait for held call `call_id`'s late result. The provider's one feed poller reads
    /// the feed for every waiting call, through this call's route among others, and
    /// wakes the call when an entry for it is stored. The stored entries stay until the
    /// caller takes them with the call's outcome.
    async fn await_held_result(
        &self,
        route: &Arc<dyn Route>,
        _session: &SessionHandle,
        call_id: &str,
    ) -> TerminalReply {
        let waiter = late_waiter(
            &self.ledger,
            &self.module_id,
            call_id,
            Arc::new(RouteSource {
                route: Some(route.clone()),
                provider: self.provider.clone(),
                module_id: self.module_id.clone(),
                bind: self.provider_bind(),
                scope: self.scope.clone(),
            }),
            &self.scope,
            route.scope_epoch(),
            &self.carrier,
        );
        let declaration =
            learn_late_results(self.provider.as_ref(), &self.module_id, route.as_ref());
        tokio::pin!(declaration);
        let mut learning = true;
        loop {
            // The call's result may already be stored, read by any session's reader.
            if let Some(result) = stored_late_result(
                &self.ledger,
                &self.module_id,
                call_id,
                &self.scope,
                &self.carrier,
                route.scope_epoch(),
            ) {
                self.held
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(call_id);
                return result;
            }
            tokio::select! {
                _ = waiter.woken() => {},
                _ = &mut declaration, if learning => learning = false,
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn watch_late(
        &self,
        route: &Arc<dyn Route>,
        _session: &SessionHandle,
        tool: &CatalogTool,
        identity: &CallIdentity<'_>,
        target: NoticeTarget,
        withdrawal: Option<tokio::task::JoinHandle<Result<Value, String>>>,
        policy: Policy,
    ) {
        let source = self.late_results.then(|| {
            Arc::new(RouteSource {
                route: Some(route.clone()),
                provider: self.provider.clone(),
                module_id: self.module_id.clone(),
                bind: self.provider_bind(),
                scope: self.scope.clone(),
            }) as Arc<dyn LateSource>
        });
        if source.is_none() && withdrawal.is_none() {
            return;
        }
        let call = HandedBack {
            call: cortexkit_role_llm_runner::call_yield::YieldedCall::new(
                &self.carrier,
                identity.call_key,
            ),
            provider: self.module_id.clone(),
            tool: tool.name.clone(),
            scope: self.scope.clone(),
            dispatch_epoch: route.scope_epoch(),
        };
        let withdrawal_result = async move {
            if let Some(withdrawal) = withdrawal {
                if let Ok(Ok(reply)) = withdrawal.await {
                    if let Ok(Ok(outcome)) =
                        WithdrawAnswer::decode(withdraw_answer_body(&reply)).map(withdraw_result)
                    {
                        return outcome;
                    }
                }
            }
            std::future::pending().await
        };
        tokio::spawn(call_yield::deliver_uncertain_notice(
            self.ledger.clone(),
            call,
            source,
            target,
            identity.late_ready.clone(),
            withdrawal_result,
            policy,
            identity.hooks.clone(),
        ));
    }
    fn freeze(
        context: OwnerContext,
        module_id: String,
        selection: &Selection,
        catalog: &CatalogAnswer,
        offered: Option<&[CatalogTool]>,
        routes: &tool_routes::OfferedRoutes,
    ) -> Result<Arc<Self>, OpenSessionError> {
        let unavailable = || OpenSessionError::NativeCatalogUnavailable {
            module_id: module_id.clone(),
        };
        let mut tools: Vec<_> = offered
            .unwrap_or(&catalog.tools)
            .iter()
            .filter(|tool| {
                // The entry takes every tool the module answered under its preset and
                // params, narrowed by the allow list.
                match &selection.allow {
                    Allow::Names(names) => names.contains(&tool.name),
                    Allow::All(_) => true,
                }
            })
            .cloned()
            .collect();
        let mut names = HashSet::new();
        for tool in &mut tools {
            // Membership and pins come from the committed surface; the route's catalog
            // still tells us how to wait for and interpret the provider's replies.
            if let Some(live) = offered
                .filter(|_| !routes.contains_key(&tool.name))
                .and_then(|_| catalog.tools.iter().find(|live| live.name == tool.name))
            {
                tool.reply.clone_from(&live.reply);
                tool.result_format.clone_from(&live.result_format);
            }
            if !names.insert(&tool.name)
                || tool.name.is_empty()
                || tool.description.is_none()
                || tool.input_schema["type"] != "object"
                || tool
                    .input_schema
                    .get("properties")
                    .is_some_and(|properties| !properties.is_object())
                || check_reply(tool).is_err()
                || tool.schema_pin().encode().is_err()
            {
                return Err(unavailable());
            }
        }
        Ok(Arc::new(Self {
            tools,
            away: context.away,
            held: Default::default(),
            preset: selection.preset.clone(),
            catalog_request: catalog_request(selection),
            provider: context.provider,
            ledger: context.ledger,
            route: Mutex::new(None),
            calls: context.calls,
            closed: context.closed,
            scope: context.scope,
            bind: context.bind,
            carrier: context.carrier,
            late_results: catalog.declares(
                cortexkit_role_tool_provider::catalog::session_capabilities::LATE_RESULTS,
            ),
            reply_custody: custody_opt_in(&module_id, catalog),
            module_id,
        }))
    }

    /// Reopen the original scope and bind, retaining typed refusals for withdrawal.
    async fn open_for(&self, _session: &SessionHandle) -> Result<OpenedRoute, Outcome> {
        let bind = self.provider_bind();
        self.provider
            .open_detailed(&self.module_id, Some(&bind), Some(&self.scope))
            .await
            .map_err(RouteOpenError::withdraw_outcome)
    }
    fn provider_bind(&self) -> subc_protocol::BindIdentity {
        self.bind.for_provider(&self.module_id).clone()
    }
    fn deadline(tool: &CatalogTool, args: &Value) -> u64 {
        Self::reply_limit(tool, args, false)
    }
    fn reply_limit(tool: &CatalogTool, args: &Value, keepalive: bool) -> u64 {
        // reply_deadline_ms takes the greater of its result and the fallback.
        // Pass zero for declared tools so a short deadline is not extended.
        reply_deadline_ms_with_keepalive(
            tool.reply.as_ref(),
            args,
            if tool.reply.is_some() {
                0
            } else {
                UNDECLARED_REPLY_MS
            },
            keepalive,
        )
    }
    /// The lane's route to this module, opened on demand and reused across tool calls.
    async fn open_route(&self, _session: SessionHandle) -> Result<SlotRoute, RouteOpenError> {
        let mut slot = self.route.lock().await;
        if self.closed.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Outcome::Cancelled.into());
        }
        if let Some(open) = &*slot {
            if !open.closed() {
                return Ok(open.clone());
            }
        }
        let bind = self.provider_bind();
        let opened = if self.reply_custody {
            self.provider
                .open_custody(&self.module_id, Some(&bind), Some(&self.scope))
                .await?
        } else {
            self.provider
                .open_detailed(&self.module_id, Some(&bind), Some(&self.scope))
                .await?
        };
        let route = opened.route.clone();
        let (ended, ended_watch) = watch::channel(false);
        drain_pushes(opened.pushes, self.module_id.clone(), ended);
        let open = SlotRoute {
            route,
            ended: ended_watch,
        };
        *slot = Some(open.clone());
        Ok(open)
    }
    async fn forget_route(&self, route: &Arc<dyn Route>) {
        let mut slot = self.route.lock().await;
        if slot
            .as_ref()
            .is_some_and(|open| Arc::ptr_eq(&open.route, route))
        {
            // Do not close the route: other calls may still be using it.
            *slot = None;
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn request_tool(
        &self,
        route: &Arc<dyn Route>,
        session: &SessionHandle,
        tool: &CatalogTool,
        identity: &CallIdentity<'_>,
        body: Value,
        budget: Duration,
        cancelled: &mut oneshot::Receiver<Stop>,
    ) -> ToolReply {
        let call_id = identity.call_key;
        // Only recorded calls can be handed back: their late notice survives restart.
        let can_hand_back = identity.log.is_some()
            && call_yield::can_hand_back(tool, self.late_results)
            && (!identity.cut.cut || route.declares_tool_result_v1());
        let listed = std::sync::OnceLock::new();
        let generation = identity.upgrade.map(|upgrade| upgrade.generation());
        let mut outbound = route.request_model_tool(body, budget);
        let started = std::sync::atomic::AtomicBool::new(false);
        let send = std::future::poll_fn(|cx| {
            if !started.load(std::sync::atomic::Ordering::Relaxed) {
                // Order the first poll, which hands the request to the route, against
                // a stop that reached the host before the route had a cancel sender.
                let stop = identity.cancelled.map(|stop| stop.lock().unwrap());
                if stop.as_deref() == Some(&true) {
                    return std::task::Poll::Ready(Err(Outcome::Cancelled.into()));
                }
                started.store(true, std::sync::atomic::Ordering::Relaxed);
                let dispatched = outbound.as_mut().poll(cx);
                // Listing can trigger a yield immediately. Hand the call to its route
                // first, and don't list a call that already answered.
                if can_hand_back && dispatched.is_pending() {
                    listed.get_or_init(|| {
                        call_yield::list(
                            &self.provider,
                            &session.id.0,
                            &self.module_id,
                            call_id,
                            route.clone(),
                        )
                    });
                }
                drop(stop);
                dispatched
            } else {
                outbound.as_mut().poll(cx)
            }
        });
        let request = async {
            if route.pauses_reply_clock() {
                Ok(send.await)
            } else {
                tokio::time::timeout(budget, send).await
            }
        };
        tokio::pin!(request);
        let (reply, stopped) = tokio::select! {
            biased;
            stop = cancelled => (None, Some(stop.unwrap_or_default())),
            result = &mut request => (Some(result), None),
        };
        // A stop takes the call off the list. If a message asked to hand it back first,
        // give the provider a chance to answer that request before treating it as stopped.
        let mut reply = match reply {
            Some(reply) => Some(reply),
            None => match listed.get().and_then(call_yield::Listed::stopped) {
                Some(ask) => {
                    let reply = call_yield::final_frame(ask, &mut request).await;
                    tracing::debug!(target: "native_tools", call_key = call_id,
                        answered = reply.is_some(),
                        "a call stopped after it was asked to hand back waited for its provider");
                    reply
                }
                None => None,
            },
        };
        if reply.is_none()
            && stopped == Some(Stop::Person)
            && started.load(std::sync::atomic::Ordering::Relaxed)
        {
            let told = stop::tell(route, call_id);
            tokio::pin!(told);
            // The provider can end the call before it answers the withdrawal.
            loop {
                tokio::select! {
                    biased;
                    () = &mut told => break,
                    result = &mut request, if reply.is_none() => reply = Some(result),
                }
            }
        }
        let asked = listed.get().is_some_and(|listed| listed.asked());
        tracing::debug!(target: "native_tools", call_key = call_id, ?stopped, asked,
            ended = reply.is_some(), "a call's request ended");
        let result = match reply {
            None => Err(Outcome::Cancelled.into()),
            Some(Ok(result)) => result,
            Some(Err(_)) => {
                Err(Outcome::unknown("deadline_exceeded", json!({"cause": "deadline"})).into())
            }
        };
        let result = match result {
            Err(failure)
                if failure.unknown().is_some()
                    && identity
                        .upgrade
                        .zip(generation)
                        .is_some_and(|(upgrade, sent)| upgrade.cut_off(sent)) =>
            {
                Err(Outcome::UpgradeCutoff.into())
            }
            other => other,
        };
        ToolReply {
            result,
            stopped,
            asked,
        }
    }

    async fn execute(
        self: &Arc<Self>,
        runner: impl Into<NoticeTarget>,
        session: SessionHandle,
        name: &str,
        identity: CallIdentity<'_>,
        args: Value,
        routed: Option<(&ToolRoute, bool)>,
    ) -> Intake {
        let call_id = identity.call_key;
        let Some(tool) = self.tools.iter().find(|tool| tool.name == name) else {
            return Outcome::ProviderError {
                code: "tool_not_selected".into(),
                message: "tool not selected at open".into(),
                detail: Value::Null,
            }
            .into();
        };
        // Enter the call before anything awaits: a cancel that arrives while its route
        // opens must find it and stop it before it reaches the provider.
        let (tx, mut cancelled) = oneshot::channel();
        {
            let mut calls = self.calls.lock().unwrap_or_else(|p| p.into_inner());
            if self.closed.load(std::sync::atomic::Ordering::Acquire) {
                return Outcome::Cancelled.into();
            }
            if calls.contains_key(call_id) {
                return Outcome::ProviderError {
                    code: "duplicate_call_id".into(),
                    message: "call already in flight".into(),
                    detail: Value::Null,
                }
                .into();
            }
            calls.insert(call_id.into(), tx);
        }
        let _listed = RegisteredCall {
            lane: self,
            key: call_id,
        };
        // `biased`: a cancel that has already arrived wins over a route or a reply that is
        // ready at the same moment, so a cancelled call never reaches its provider.
        let target: NoticeTarget = runner.into();
        let budget = Duration::from_millis(Self::deadline(tool, &args));
        let mut wait = ProviderWait::new(&self.module_id);
        let federated = wait.federated;
        let asked = tokio::time::Instant::now();
        let route = tokio::select! {
            biased;
            _ = &mut cancelled => Err(Outcome::Cancelled),
            route = async {
                let opening = async {
                    if let Some(upgrade) = identity.upgrade {
                        if !upgrade.ready().await {
                            return Err(Outcome::Cancelled);
                        }
                    }
                    self.execution_route(&session, &mut wait).await
                };
                if federated {
                    return opening.await;
                }
                // Nobody reads the call's answer after its own deadline.
                tokio::time::timeout_at(asked + budget, opening)
                    .await
                    .unwrap_or_else(|_| Err(Outcome::unavailable_for(&self.module_id)))
            } => route,
            // Last, so a route that is ready now is still used.
            _ = provider_wait::sends_end(&identity, federated) => Err(Outcome::cut_by_restart()),
        };
        wait.log(&self.module_id, name, asked.elapsed(), WaitEnd::of(&route));
        let mut route = match route {
            Ok(route) => route,
            Err(outcome) => return outcome.into(),
        };
        let recorded = self.ledger.lock().map_err(|_| ()).and_then(|mut ledger| {
            ledger
                .record_provider_call(
                    &ProviderId(self.module_id.clone()),
                    &session.id,
                    &self.scope.ledger_id(),
                )
                .map_err(|_| ())
        });
        let mut answered_route = None;
        let mut intake = if recorded.is_err() {
            Outcome::Cancelled.into()
        } else {
            let pin = tool.schema_pin().encode().expect("validated frozen pin");
            // Discovery and recovery keep the ordinary budget. Only a live
            // provider request with its own progress stream can wait longer.
            let started = tokio::time::Instant::now();
            let limit = |route: &dyn Route| {
                started
                    + Duration::from_millis(Self::reply_limit(tool, &args, route.call_keepalive()))
            };
            let mut deadline = limit(route.as_ref());
            let mut policy = Policy::with(
                Format::at_dispatch(route.as_ref(), tool.result_format.as_ref()),
                identity
                    .cut
                    .on_route(self.bind.for_provider(&self.module_id)),
            );
            let record = |format, epoch| {
                identity
                    .record
                    .is_none_or(|record| record(&self.module_id, &pin, format, epoch).is_ok())
            };
            if !record(policy.format, route.scope_epoch()) {
                return Outcome::Cancelled.into();
            }
            let mut body = json!({"name":name,"arguments":args,"tool_call_id":identity.tool_call_id,"call_key":call_id,"schema_pin":pin});
            if let Some(preset) = &self.preset {
                body["preset"] = json!(preset);
            }
            if let Some(step) = identity.step.and_then(|sample| sample(&self.module_id)) {
                match cortexkit_role_tool_provider::call::step_body(body, &step) {
                    Ok(with_step) => body = with_step,
                    Err(_) => {
                        return Outcome::ProviderError {
                            code: "invalid_request".into(),
                            message: "the model's tool position could not be encoded".into(),
                            detail: json!({"field":"step"}),
                        }
                        .into();
                    }
                }
            }
            if let Some(types) = &identity.image_types {
                body[cortexkit_role_tool_provider::call::IMAGE_TYPES_FIELD] = json!(types);
            }
            // When the call was first refused without being forwarded, and when it was last
            // sent again.
            let mut refused_at = None;
            let mut resent_at = None;
            let ToolReply {
                result,
                stopped,
                asked,
            } = loop {
                let reply = self
                    .request_tool(
                        &route,
                        &session,
                        tool,
                        &identity,
                        body.clone(),
                        deadline.saturating_duration_since(tokio::time::Instant::now()),
                        &mut cancelled,
                    )
                    .await;
                // Only proof that the provider never got the call permits another sending
                // under the original key: the route was closed before the request was
                // written, or the daemon refused the request before forwarding it.
                let (refusal, proved) = match &reply.result {
                    _ if reply.stopped.is_some() => break reply,
                    Err(failure) if failure.unsent && !federated => {
                        (RouteRefusal::closed_route(), true)
                    }
                    Err(failure)
                        if failure.code() == Some("module_reloading")
                            && (!policy.cut || !failure.provider_refusal()) =>
                    {
                        (
                            RouteRefusal::reloading(),
                            !failure.provider_refusal() && !federated,
                        )
                    }
                    _ => break reply,
                };
                let original = reply;
                let resent = resent_at.is_some();
                if resent && !proved {
                    self.forget_route(&route).await;
                    break original;
                }
                let refused = *refused_at.get_or_insert_with(tokio::time::Instant::now);
                let reopened = async {
                    self.forget_route(&route).await;
                    if let Some(upgrade) = identity.upgrade {
                        if !upgrade.wait_clear(deadline).await {
                            return None;
                        }
                    }
                    // The old route can have ended with the provider's old process while the
                    // new one is already up, so ask for a new route at once the first time.
                    if resent {
                        if !self.pause_for_provider(&session, &mut wait, refusal).await {
                            return None;
                        }
                    } else {
                        wait.note(refusal);
                    }
                    Some(self.execution_route(&session, &mut wait).await)
                };
                let reopened = tokio::select! {
                    biased;
                    _ = &mut cancelled => Some(Err(Outcome::Cancelled)),
                    reopened = tokio::time::timeout_at(deadline, reopened) => reopened.ok().flatten(),
                    _ = provider_wait::sends_end(&identity, federated) => Some(Err(Outcome::cut_by_restart())),
                };
                let ended = match &reopened {
                    Some(Err(outcome)) => WaitEnd::of::<()>(&Err(outcome.clone())),
                    _ => WaitEnd::Unavailable,
                };
                match reopened {
                    Some(Ok(open)) if tokio::time::Instant::now() < deadline => {
                        // A replacement may not support keepalives. Never start
                        // a fresh clock or dispatch after its budget expired.
                        deadline = deadline.min(limit(open.as_ref()));
                        if tokio::time::Instant::now() >= deadline {
                            break original;
                        }
                        if !proved && open.scope_epoch() != route.scope_epoch() {
                            // The old route may have sent the call. A retry in a different
                            // epoch would leave two possible dispatch identities for this key.
                            break original;
                        }
                        let format =
                            Format::at_dispatch(open.as_ref(), tool.result_format.as_ref());
                        if (format != policy.format || open.scope_epoch() != route.scope_epoch())
                            && !record(format, open.scope_epoch())
                        {
                            return Outcome::Cancelled.into();
                        }
                        policy.format = format;
                        route = open;
                        resent_at = Some(tokio::time::Instant::now());
                    }
                    other => {
                        wait.log(&self.module_id, name, refused.elapsed(), ended);
                        // Logged, so not once more below.
                        refused_at = None;
                        match other {
                            Some(Err(outcome)) => return outcome.into(),
                            _ => break original,
                        }
                    }
                }
            };
            // One line for all the refusals of a call that did get through.
            if let (Some(refused), Some(resent)) = (refused_at, resent_at) {
                wait.log(&self.module_id, name, resent - refused, WaitEnd::Sent);
            }
            match result {
                Ok(reply) => {
                    let result = match reply.read(policy.clone()) {
                        Ok(result) => result,
                        Err(outcome) => return outcome.into(),
                    };
                    let held = result.held_reason(tool).map(str::to_owned);
                    if asked && held.is_some() && result.yielded() {
                        // Yield closes the call on its interim content. Only a still
                        // pending reply keeps its held marker through intake.
                        let interim = result.into_interim();
                        let interim = interim.settle(&identity.hooks, ResultKind::Interim).await;
                        self.handed_back(
                            target,
                            &route,
                            &session,
                            tool,
                            call_id,
                            identity.log.as_deref(),
                            interim,
                            policy,
                            identity.hooks.clone(),
                        )
                        .await
                    } else if let Some(stop) = stopped {
                        // The provider held the call instead: the held reply ended the
                        // request, so the stop reaches the call only by withdrawing it.
                        match held {
                            Some(_) => {
                                self.withdraw(
                                    &route, &session, tool, &identity, deadline, target, policy,
                                    stop,
                                )
                                .await
                            }
                            None => Outcome::Cancelled.into(),
                        }
                    } else if let Some(reason) = held {
                        self.held.lock().unwrap_or_else(|p| p.into_inner()).insert(
                            call_id.into(),
                            cortexkit_role_llm_runner::run::HeldCall::new(
                                call_id,
                                name,
                                &self.module_id,
                                reason.clone(),
                                crate::now().0,
                            ),
                        );
                        if let Some(log) = &identity.log {
                            log.held(&reason, call_yield::can_hand_back(tool, self.late_results));
                        }
                        // Until its result is here, a message can ask its provider to let
                        // the call go.
                        let place = call_yield::can_hand_back(tool, self.late_results).then(|| {
                            held_release::list_held(
                                &session.id.0,
                                held_release::HeldCall {
                                    provider: self.provider.clone(),
                                    ledger: self.ledger.clone(),
                                    module_id: self.module_id.clone(),
                                    call_key: call_id.to_owned(),
                                    bind: self.provider_bind(),
                                    scope: self.scope.clone(),
                                    carrier: self.carrier.clone(),
                                    dispatch_epoch: route.scope_epoch(),
                                },
                            )
                        });
                        // The provider keeps the result until its hooks have answered, so a
                        // stop that comes while they are out is still a withdrawal.
                        let settled = async {
                            let result = self.await_held_result(&route, &session, call_id).await;
                            drop(place);
                            result
                                .settle(policy.clone(), &identity.hooks, ResultKind::Result)
                                .await
                        };
                        tokio::select! {
                            biased;
                            // The held reply ended the request, so a CANCEL no longer
                            // reaches the call: it is withdrawn.
                            stop = &mut cancelled => self.withdraw(&route, &session, tool, &identity, deadline, target, policy.clone(), stop.unwrap_or_default()).await,
                            // A held call's answer is the provider's terminal late entry
                            // (a result, `not_started` or `expired`), and the provider owns
                            // when it comes: a person may take minutes to consent. The
                            // reply deadline was met by the held reply itself, so the wait
                            // here has no deadline of its own.
                            outcome = settled => {
                                match &identity.log {
                                    Some(log) => log.late(&outcome),
                                    None => self.forget_late(call_id),
                                }
                                outcome
                            }
                        }
                    } else {
                        tokio::select! {
                            biased;
                            settled = result.settle(&identity.hooks, ResultKind::Result) => settled,
                            // Stopped while the hooks are out: nobody gets the result, as
                            // for a call stopped before its tool answered. A result without
                            // hooks waits at most for its file, so a stop doesn't take it.
                            _ = &mut cancelled, if identity.hooks.any() => Outcome::Cancelled.into(),
                        }
                    }
                }
                Err(_) if stopped.is_some() => Outcome::Cancelled.into(),
                Err(mut failure) => {
                    if let Some((choice, pure)) = routed {
                        // Check the reply itself: a lost read's refusal is synthesized below.
                        if failure.code().is_some_and(|code| {
                            !code.starts_with("fed_") && code != "module_reloading"
                        }) {
                            answered_route = Some(choice);
                        }
                        if tool_routes::on_another_computer(&self.module_id) {
                            failure = failure.across_federation(pure);
                        }
                    }
                    if self.custody_survives(tool, failure.unknown(), &identity) {
                        // The route opted into reply custody, so the provider keeps the
                        // call running past the route's close and also writes its outcome
                        // to its late-results feed: wait there for it, under the call's
                        // own key and scope, until the call's reply deadline. Without it
                        // by then the call ends unknown, as before, and its later entry
                        // still reaches the session as a notice.
                        let settled = async {
                            let late = self.await_held_result(&route, &session, call_id);
                            let late = tokio::time::timeout_at(deadline, late).await.ok()?;
                            Some(
                                late.settle(policy.clone(), &identity.hooks, ResultKind::Result)
                                    .await,
                            )
                        };
                        tokio::select! {
                            biased;
                            // The request ended with its route, so a CANCEL no longer
                            // reaches the call: it is withdrawn, as a held call is.
                            stop = &mut cancelled => self.withdraw(&route, &session, tool, &identity, deadline, target, policy.clone(), stop.unwrap_or_default()).await,
                            late = settled => match late {
                                Some(late) => {
                                    match &identity.log {
                                        Some(log) => log.late(&late),
                                        None => self.forget_late(call_id),
                                    }
                                    late
                                }
                                None => {
                                    self.watch_late(&route, &session, tool, &identity, target, None, policy.clone());
                                    failure.settle(policy, &identity.hooks, call_id).await
                                }
                            },
                        }
                    } else {
                        // A pure tool may omit a direct reply from its late feed
                        // (tool-provider §7.1). Held replies and withdrawals have
                        // their own paths above and still need their outcomes.
                        if failure.unknown().is_some()
                            && !cortexkit_role_tool_provider::reply_custody::is_pure(tool)
                        {
                            self.watch_late(
                                &route,
                                &session,
                                tool,
                                &identity,
                                target,
                                None,
                                policy.clone(),
                            );
                        }
                        tokio::select! {
                            biased;
                            settled = failure.settle(policy, &identity.hooks, call_id) => settled,
                            _ = &mut cancelled, if identity.hooks.any() => Outcome::Cancelled.into(),
                        }
                    }
                }
            }
        };
        if let (Some(choice), Outcome::ProviderError { message, .. }) =
            (answered_route, &mut intake.outcome)
        {
            if !message.is_empty() {
                message.push(' ');
            }
            message.push_str(&ToolRoutes::ran_on_text(&choice.value));
        }
        intake
    }
    /// Whether `outcome`, the end of a call of `tool` on this lane's route, leaves the call
    /// running at its provider with its result still to come on the late-results feed
    /// (tool-provider §7.1): the route opted into reply custody and closed under the
    /// keyed call for a reason other than its scope ending, and the frozen catalog doesn't
    /// declare the tool `pure`. A close for a restart that keeps the call's host leaves
    /// the call to the restarted module's recovery instead ([`CallIdentity::kept_restart`]).
    fn custody_survives(
        &self,
        tool: &CatalogTool,
        outcome: Option<&Outcome>,
        identity: &CallIdentity<'_>,
    ) -> bool {
        use subc_client_rs::{consumer::RouteEndReason, RouteCloseReason};
        let Some(Outcome::OutcomeUnknown {
            detail, route_end, ..
        }) = outcome
        else {
            return false;
        };
        let route_closed = matches!(detail["cause"].as_str(), Some("route_closed" | "transport"));
        let scope_ended = matches!(
            route_end,
            Some(RouteEndReason::Daemon(RouteCloseReason::ScopeEnded))
        );
        let kept_restart = matches!(
            route_end,
            Some(RouteEndReason::Daemon(RouteCloseReason::Restart))
        ) && identity.kept_restart.is_some_and(|kept| kept());
        route_closed
            && !scope_ended
            && !kept_restart
            && cortexkit_role_tool_provider::reply_custody::survives_route_close(
                self.reply_custody,
                !identity.call_key.is_empty(),
                tool,
            )
    }
    /// End call `call_id`, which its provider handed back on the person's steer with the
    /// held reply `reply`, on that reply's interim content. The call is never put among
    /// the held calls and never pauses the run: the work goes on at the provider, and its
    /// late result is sent to the session through `target` as a notice from the provider
    /// ([`deliver_late_notice`]). The call's record keeps that it was handed back
    /// ([`CallLog::yielded`]) in the write that records this outcome, so the notice is
    /// still sent after a restart.
    #[allow(clippy::too_many_arguments)]
    async fn handed_back(
        &self,
        target: NoticeTarget,
        route: &Arc<dyn Route>,
        _session: &SessionHandle,
        tool: &CatalogTool,
        call_id: &str,
        log: Option<&dyn CallLog>,
        outcome: Intake,
        policy: Policy,
        hooks: ResultHooks,
    ) -> Intake {
        let call = HandedBack {
            call: cortexkit_role_llm_runner::call_yield::YieldedCall::new(&self.carrier, call_id),
            provider: self.module_id.clone(),
            tool: tool.name.clone(),
            scope: self.scope.clone(),
            dispatch_epoch: route.scope_epoch(),
        };
        let done = match log {
            Some(log) => log.yielded(&call, &outcome).await,
            None => None,
        };
        if done.is_none() {
            tracing::warn!(target: "native_tools", provider = %self.module_id, call_key = call_id,
                "a handed-back call was not recorded: its result reaches the session only while this module runs");
        }
        let source: Arc<dyn LateSource> = Arc::new(RouteSource {
            route: Some(route.clone()),
            provider: self.provider.clone(),
            module_id: self.module_id.clone(),
            bind: self.provider_bind(),
            scope: self.scope.clone(),
        });
        let ledger = self.ledger.clone();
        tokio::spawn(deliver_late_notice(
            ledger, call, source, target, done, policy, hooks,
        ));
        outcome
    }
    pub async fn cancel(&self, call_id: &str, stop: Stop) {
        let cancel = self
            .calls
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(call_id);
        if let Some(tx) = cancel {
            let _ = tx.send(stop);
        }
    }
    pub async fn close(&self) {
        self.closed
            .store(true, std::sync::atomic::Ordering::Release);
        let calls: Vec<_> = self
            .calls
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .drain()
            .collect();
        for (_, tx) in calls {
            let _ = tx.send(Stop::Other);
        }
        if let Some(open) = self.route.lock().await.take() {
            open.route.close().await;
        }
    }
}

#[cfg(test)]
mod call_yield_tests;
#[cfg(test)]
mod custody_tests;
#[cfg(any(test, feature = "test-seams"))]
pub mod held_tests;
#[cfg(test)]
mod provider_wait_tests;
#[cfg(any(test, feature = "test-seams"))]
pub mod tests;
