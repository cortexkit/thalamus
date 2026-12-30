//! The shared gate for read-only calls and continuation requests in opted-in forks.
//!
//! `Runner::set_fork_tools_on` enables decoding for one host. `Flight::tool_run`
//! supplies that ask's policy to the host when it builds the fork's messages.
//! `Runner::fork_tools_description` supplies the gated `role.describe` member from
//! the provider ids the host supports for forks.
//!
//! `Runner::fork_tool_base` takes the generation of the head request the host actually
//! selected, before sending the fork's first request. On an idle-head rebuild use the
//! generation of the surface from which the base was rendered. The runner freezes the
//! catalog only if it still has the corresponding applied generation; an unknown or
//! different generation never authorizes dispatch from the head's current catalog.
//!
//! `Runner::fork_step_for` is called before every model send. A refusal stops the
//! loop; a grant names the `step` and supplies `append` on step eight.
//! Return the granted step with any calls the model makes in that reply. OpenCode
//! passes the granted count to `rows_reply_for_steps` to read the actual eighth
//! reply rather than any error row from its refused continuation.
//! `Runner::fork_step_report` records per-request usage and billing. Pi and Claude Code
//! report before executing calls. OpenCode only writes usable counts when its assistant
//! row settles, so it reports before continuing or after interrupting the native turn.
//! A module crash during a tool may therefore leave that ask's usage incomplete on
//! OpenCode. OpenCode supplies no payer row here; its native path already bills the reply.
//!
//! `Runner::fork_tool_execute` takes one native model call and waits for its result.
//! Pass the tool result back to the model even when the gate refuses the call. This
//! operation never writes messages or events to the head that supplied the base.
//!
//! Closing a run stopped by its host never waits for provider withdrawal. An outstanding
//! tool wait wakes and drops any late result.
//! While the ask is in flight, its store record lets a restarted module withdraw the
//! original calls without redispatching them. Once the answer commits, withdrawal can
//! still be pending in memory. A second crash can lose that wait, but the gate only
//! dispatches read-only calls, which can run no longer than their delivery deadline.
pub use super::*;
use crate::management::SessionScope;
use crate::native_tools::saved_outputs::Saving;
use crate::native_tools::{self, OpenedRoute, Outcome, Provider, Route};
use crate::payer::report::Row;
use crate::runner::host::ToolPosition;
use crate::runner::in_force::RunHooks;
use crate::runner::post_tool::{CallHooks, Called, ResultHooks, ResultKind};
use crate::runner::pre_tool::{refusal_result, Asked, Checked};
use crate::runner::store::pre_tool::PreTool;
use crate::runner::usage::stopped;
pub use crate::runner::usage::stopped::{Content as ReplyContent, Request as ReplyRequest};
use cortexkit_role_llm_runner::run::StepUsage;
use cortexkit_role_tool_provider::{
    catalog::CatalogTool, result::ResultFormat, withdraw::WithdrawArguments,
};
use std::collections::HashMap;
use std::future::{poll_fn, Future};
use std::sync::{MutexGuard, OnceLock, Weak};
use std::task::Poll;
use tokio::sync::watch;
use tokio::time::Instant;

pub(crate) const LAST_STEP: u64 = fork_answer::MAX_MODEL_REQUESTS as u64;
const STOPPED_REPORT_GRACE: std::time::Duration = std::time::Duration::from_secs(5);
pub const FINAL_INSTRUCTION: &str = fork_answer::ANSWER_NOW;
pub const TOOL_REFUSAL: &str = fork_answer::TOOL_UNAVAILABLE;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AskPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_tools: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub framing: Option<String>,
}

impl AskPolicy {
    pub(super) fn enabled(&self) -> bool {
        self.allowed_tools.is_some() || self.framing.is_some()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StepReport {
    pub(in crate::runner) provider: String,
    pub(in crate::runner) model: String,
    pub(in crate::runner) usage: StepCounts,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payer: Option<Row>,
}

/// A stopped request's observations, before filling any missing counters.
pub struct CutStep<'a> {
    pub provider: &'a str,
    pub model: &'a str,
    pub counts: crate::payer::report::Usage,
    pub content: ReplyContent<'a>,
    pub reply_began: bool,
    pub output_includes_reasoning: bool,
    pub request: Option<ReplyRequest>,
    pub payer: Option<Row>,
}

/// The contract's step accumulator input is not a wire type. Keep its counts, including
/// the distinction between a reported zero and an unknown count, in the flight JSON.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub(in crate::runner) struct StepCounts {
    input_tokens: Option<u64>,
    cached_input_tokens: Option<u64>,
    cache_write_tokens: Option<u64>,
    output_tokens: Option<u64>,
    reasoning_tokens: Option<u64>,
}

impl From<StepUsage> for StepCounts {
    fn from(usage: StepUsage) -> Self {
        Self {
            input_tokens: usage.input_tokens,
            cached_input_tokens: usage.cached_input_tokens,
            cache_write_tokens: usage.cache_write_tokens,
            output_tokens: usage.output_tokens,
            reasoning_tokens: usage.reasoning_tokens,
        }
    }
}

impl From<StepCounts> for StepUsage {
    fn from(counts: StepCounts) -> Self {
        let mut usage = Self::unreported();
        usage.input_tokens = counts.input_tokens;
        usage.cached_input_tokens = counts.cached_input_tokens;
        usage.cache_write_tokens = counts.cache_write_tokens;
        usage.output_tokens = counts.output_tokens;
        usage.reasoning_tokens = counts.reasoning_tokens;
        usage
    }
}

/// The route of a dispatched call. Its key in the flight record is the key the provider
/// received, not a key a later module instance needs to generate again.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CallRoute {
    pub provider: String,
    pub bind: subc_protocol::BindIdentity,
    pub scope: SessionScope,
    /// What the plan's checks changed in the call before it was sent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pre_tool: Option<PreTool>,
}

pub(super) fn decode(
    params: &Value,
    effort_on: bool,
    tools_on: bool,
) -> Result<(ForkAskRequest, AskPolicy), Refusal> {
    if !tools_on || (params.get("allowed_tools").is_none() && params.get("framing").is_none()) {
        return Ok((effort::decode(params, effort_on)?, AskPolicy::default()));
    }
    let mut legacy = params.clone();
    let object = legacy
        .as_object_mut()
        .ok_or_else(|| Refusal::invalid("params"))?;
    let allowed_tools: Option<Vec<String>> = object
        .remove("allowed_tools")
        .map(|value| serde_json::from_value(value).map_err(|_| Refusal::invalid("allowed_tools")))
        .transpose()?;
    let framing: Option<String> = object
        .remove("framing")
        .map(|value| serde_json::from_value(value).map_err(|_| Refusal::invalid("framing")))
        .transpose()?;
    let mut request = effort::decode(&legacy, effort_on)?;
    request.allowed_tools.clone_from(&allowed_tools);
    request.framing.clone_from(&framing);
    Ok((
        request,
        AskPolicy {
            allowed_tools,
            framing,
        },
    ))
}

/// Dispatch facts are derived from the served catalog, never looked up by name in a
/// newer catalog. The bind and scope keep the provider route on the head's session.
#[derive(Clone, Debug)]
pub struct FrozenCatalog {
    pub(super) bind: native_tools::SessionBind,
    pub(super) scope: SessionScope,
    /// Whether the whole text of a result that is cut may be saved.
    saves_outputs: bool,
    pub tools: HashMap<String, FrozenTool>,
}

#[derive(Clone, Debug)]
pub struct FrozenTool {
    pub(super) provider: String,
    pub(super) preset: Option<String>,
    pub(super) read_only: bool,
    pub routing_arg: Option<String>,
    pub(super) schema_pin: String,
    /// The schema the model was offered.
    schema: Value,
    tool_result_v1: bool,
    /// The operations the tool accepts on its result; absent for all of them.
    result_ops: Option<Vec<String>>,
}

#[derive(Debug)]
pub(super) struct BaseCatalog {
    generation: Option<u64>,
    catalog: Option<Arc<FrozenCatalog>>,
}

impl BaseCatalog {
    fn freeze(generation: Option<u64>, session: Option<&SessionRecord>) -> Self {
        Self {
            generation,
            catalog: generation
                .and_then(|generation| FrozenCatalog::from_session(session?, generation))
                .map(Arc::new),
        }
    }
}

impl FrozenCatalog {
    pub fn from_session(session: &SessionRecord, generation: u64) -> Option<Self> {
        if generation != session.baseline.applied_generation
            || session.registrations_generation != Some(generation)
            || session.launch.no_tools
        {
            return None;
        }
        let scope = session.launch.scope.clone()?;
        let routes = crate::native_tools::tool_routes::frozen(&session.frozen).ok()?;
        let definitions = session
            .frozen
            .get(super::session_change::HOST_TOOLS)?
            .as_array()?;
        let mut tools = HashMap::new();
        for definition in definitions {
            let tool: CatalogTool = serde_json::from_value(definition.clone()).ok()?;
            // The first registration that lists the name is the one the head uses.
            let registration = session
                .registrations
                .iter()
                .find(|entry| entry.names.contains(&tool.name))?;
            let schema_pin = tool.schema_pin().encode().ok()?;
            let tool_facts = FrozenTool {
                provider: registration.module_id.clone(),
                preset: registration.preset.clone(),
                read_only: tool.read_only,
                routing_arg: routes
                    .get(&tool.name)
                    .map(|route| route.routes.argument.clone()),
                schema_pin,
                schema: tool.input_schema.clone(),
                tool_result_v1: tool.result_format == Some(ResultFormat::ToolResultV1),
                result_ops: tool.result_ops.clone(),
            };
            if tools.insert(tool.name, tool_facts).is_some() {
                return None;
            }
        }
        Some(Self {
            bind: session.session_bind(),
            scope,
            saves_outputs: native_tools::saved_outputs::may_save(session),
            tools,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunClose {
    Finished,
    Stopped,
}

#[derive(Default)]
pub struct Calls {
    closed: Option<RunClose>,
    report_deadline: Option<Instant>,
    pub by_key: HashMap<String, CallState>,
}

pub struct CallState {
    pub call: Arc<Call>,
    completed: watch::Sender<Option<Outcome>>,
    dispatched: Option<Arc<dyn Route>>,
    sent: bool,
}

pub struct Call {
    provider: Arc<dyn Provider>,
    route: CallRoute,
    preset: Option<String>,
    tool_result_v1: bool,
    key: String,
    model_id: String,
    position: Option<ToolPosition>,
    runner: Weak<Runner>,
    flight: Weak<Flight>,
    pub withdrawal: Mutex<Option<Value>>,
    /// The checks to run before the call is sent, and the schema their result must fit.
    hooks: Option<(Arc<RunHooks>, Value)>,
    checked: Mutex<Option<PreTool>>,
    /// The hooks that the call's result passes.
    result_hooks: Option<CallHooks>,
    saving: Option<Saving>,
}

pub struct ToolRun {
    fork_id: String,
    run_id: String,
    pub policy: AskPolicy,
    pub(super) deadline: Instant,
    catalog: OnceLock<Option<Arc<FrozenCatalog>>>,
    /// The hooks of the head's latest accepted plan when the run started. A fork's calls and
    /// results pass them like the head's own.
    hooks: OnceLock<Arc<RunHooks>>,
    calls: Mutex<Calls>,
    pub(super) pi_reply: Mutex<Option<(u64, Value)>>,
    closed: watch::Sender<Option<RunClose>>,
    pub(super) step_gate: tokio::sync::Mutex<()>,
}

impl ToolRun {
    pub fn new(flight: &Flight, policy: AskPolicy, deadline: Instant) -> Self {
        Self {
            fork_id: flight.fork_id.clone(),
            run_id: flight.run_id.clone(),
            policy,
            deadline,
            catalog: OnceLock::new(),
            hooks: OnceLock::new(),
            calls: Mutex::default(),
            pi_reply: Mutex::default(),
            closed: watch::channel(None).0,
            step_gate: tokio::sync::Mutex::new(()),
        }
    }

    pub fn calls(&self) -> MutexGuard<'_, Calls> {
        self.calls.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(super) fn is_live(&self, fork_id: &str, run_id: &str) -> bool {
        self.fork_id == fork_id
            && self.run_id == run_id
            && Instant::now() < self.deadline
            && self.calls().closed.is_none()
    }

    pub fn close(&self, reason: RunClose) -> RunClose {
        let mut calls = self.calls();
        if let Some(closed) = calls.closed {
            return closed;
        }
        calls.closed = Some(reason);
        if reason == RunClose::Stopped {
            calls.report_deadline = Some(Instant::now() + STOPPED_REPORT_GRACE);
        }
        self.closed.send_replace(Some(reason));
        for state in calls.by_key.values_mut() {
            if let Some(route) = state.dispatched.take() {
                state.call.withdraw(route);
            }
        }
        reason
    }

    pub async fn stopped(&self) {
        let mut closed = self.closed.subscribe();
        tokio::select! {
            _ = closed.wait_for(Option::is_some) => {}
            _ = tokio::time::sleep_until(self.deadline) => {
                self.close(RunClose::Stopped);
            }
        }
    }

    pub fn freeze_catalog(
        &self,
        flight: &Flight,
        freeze: impl FnOnce() -> Option<Arc<FrozenCatalog>>,
    ) {
        let calls = self.calls();
        if calls.closed.is_none() && Instant::now() < self.deadline && flight.steps() <= 1 {
            self.catalog.get_or_init(freeze);
        }
    }

    pub(super) fn grant_step(
        &self,
        runner: &Runner,
        flight: &Flight,
        checked_hold: Option<&crate::routing::PlacedHold>,
        checked_admission: Option<&str>,
    ) -> Result<Option<u64>, Refusal> {
        self.while_live(|| {
            let step = flight.steps() + 1;
            let saved = runner.store.write(&flight.session_ref, |tx| {
                tx.update_fork_flight(flight, |_, record| {
                    // A host can return an unused admission while its budget check is
                    // in flight. Its allowance no longer permits another send.
                    if (checked_hold.is_some() && checked_hold != record.budget_hold.as_ref())
                        || checked_admission.is_some_and(|checked| {
                            record
                                .admission
                                .as_ref()
                                .is_none_or(|(id, _)| id != checked)
                        })
                    {
                        return Ok(false);
                    }
                    record.steps = step;
                    Ok(true)
                })
            })?;
            Ok(saved.then(|| flight.step()))
        })
        .unwrap_or(Ok(None))
    }

    pub(super) fn while_live<T>(&self, f: impl FnOnce() -> T) -> Option<T> {
        let calls = self.calls();
        (calls.closed.is_none() && Instant::now() < self.deadline).then(f)
    }

    pub fn is_stopped(&self) -> bool {
        self.calls().closed == Some(RunClose::Stopped)
    }

    pub(super) fn report_deadline(&self) -> Instant {
        self.calls().report_deadline.unwrap_or_else(Instant::now)
    }

    pub(super) fn seal_reports(&self) {
        self.calls().report_deadline = None;
    }

    pub(super) fn while_reporting<T>(&self, f: impl FnOnce() -> T) -> Option<T> {
        let calls = self.calls();
        let now = Instant::now();
        let accepting = match calls.closed {
            None => now < self.deadline,
            Some(RunClose::Stopped) => calls.report_deadline.is_some_and(|until| now < until),
            Some(RunClose::Finished) => false,
        };
        accepting.then(f)
    }

    pub fn finish_reply(&self, flight: &Flight, mut reply: ForkReply) -> ForkReply {
        if self.policy.allowed_tools.is_some() && reply.finish == ReplyFinish::ToolCall {
            reply.finish = if flight.steps() == LAST_STEP {
                ReplyFinish::StepLimit
            } else {
                ReplyFinish::ModelError
            };
        }
        reply
    }

    fn admitted_tool(
        &self,
        step: u64,
        name: &str,
        args: &Value,
    ) -> Option<(Arc<FrozenCatalog>, FrozenTool)> {
        if !(1..LAST_STEP).contains(&step)
            || !self
                .policy
                .allowed_tools
                .as_ref()?
                .iter()
                .any(|n| n == name)
        {
            return None;
        }
        let catalog = self.catalog.get()?.as_ref()?;
        let tool = catalog.tools.get(name)?;
        let args = args.as_object()?;
        if !tool.read_only
            || tool
                .routing_arg
                .as_ref()
                .is_some_and(|arg| args.contains_key(arg))
        {
            return None;
        }
        Some((catalog.clone(), tool.clone()))
    }

    fn register(&self, flight: &Flight, step: u64, call: Arc<Call>) -> bool {
        let mut calls = self.calls();
        if calls.closed.is_some() || Instant::now() >= self.deadline || flight.steps() != step {
            return false;
        }
        calls.by_key.insert(
            call.key.clone(),
            CallState {
                call,
                completed: watch::channel(None).0,
                dispatched: None,
                sent: false,
            },
        );
        true
    }

    fn call_step(
        &self,
        step: u64,
        call: &Call,
    ) -> Option<cortexkit_role_tool_provider::call::CallStep> {
        use native_tools::step::{self, Sibling};

        let position = call.position.as_ref()?;
        let calls = self.calls();
        Some(step::for_provider(position, |earlier| {
            if let Some(state) = calls.by_key.values().find(|state| {
                state.call.model_id == earlier.id
                    && state
                        .call
                        .position
                        .as_ref()
                        .is_some_and(|other| other.message_id == position.message_id)
            }) {
                if state.call.route.provider != call.route.provider {
                    return Sibling::Other;
                }
                if let Some(outcome) = &*state.completed.borrow() {
                    return if !state.sent {
                        Sibling::Other
                    } else if matches!(
                        outcome,
                        Outcome::DeadlineExceeded | Outcome::OutcomeUnknown { .. }
                    ) {
                        Sibling::Pending
                    } else {
                        Sibling::Done
                    };
                }
                return Sibling::Pending;
            }
            match self.admitted_tool(step, &earlier.name, &earlier.arguments) {
                Some((_, tool)) if !earlier.refused && tool.provider == call.route.provider => {
                    Sibling::Pending
                }
                _ => Sibling::Other,
            }
        }))
    }

    pub async fn wait(&self, fork_id: &str, run_id: &str, key: &str) -> Outcome {
        if !self.is_live(fork_id, run_id) {
            return Outcome::Cancelled;
        }
        let mut completed = match self.calls().by_key.get(key) {
            Some(call) => call.completed.subscribe(),
            None => return Outcome::Cancelled,
        };
        tokio::select! {
            biased;
            _ = self.stopped() => Outcome::Cancelled,
            result = completed.wait_for(Option::is_some) => {
                if !self.is_live(fork_id, run_id) {
                    return Outcome::Cancelled;
                }
                result.ok().and_then(|value| value.clone()).unwrap_or(Outcome::Cancelled)
            }
        }
    }

    pub fn result(&self, fork_id: &str, run_id: &str, key: &str, result: Outcome) -> bool {
        let mut calls = self.calls();
        if self.fork_id != fork_id
            || self.run_id != run_id
            || Instant::now() >= self.deadline
            || calls.closed.is_some()
        {
            return false;
        }
        let Some(state) = calls.by_key.get_mut(key) else {
            return false;
        };
        if state.completed.borrow().is_some() {
            return false;
        }
        if let Some(route) = state.dispatched.take() {
            if matches!(
                result,
                Outcome::DeadlineExceeded | Outcome::OutcomeUnknown { .. }
            ) {
                state.call.withdraw(route);
            } else {
                state.call.forget_route();
                tokio::spawn(close_route(route));
            }
        }
        state.completed.send_replace(Some(result));
        true
    }
}

async fn close_route(route: Arc<dyn Route>) {
    let _ = tokio::time::timeout(std::time::Duration::from_millis(250), route.close()).await;
}

impl CallRoute {
    pub async fn open(&self, provider: &dyn Provider) -> Result<OpenedRoute, Outcome> {
        provider
            .open_fork(&self.provider, Some(&self.bind), Some(&self.scope))
            .await
            .map_err(native_tools::RouteOpenError::withdraw_outcome)
    }

    async fn withdraw(
        &self,
        provider: &dyn Provider,
        route: Option<&Arc<dyn Route>>,
        key: &str,
    ) -> Value {
        let answer = native_tools::request_withdraw(
            route,
            || self.open(provider),
            WithdrawArguments::new(key),
            &mut false,
            None,
        )
        .await;
        let recorded = match &answer {
            Ok(reply) => native_tools::withdraw_answer_body(reply).clone(),
            Err(why) => json!({"unanswered": why}),
        };
        // Nobody takes what the provider still answers: only its kind is logged, and no hook
        // is asked about its text.
        tracing::debug!(target: "runner", call_key = %key, answer = %recorded["answer"],
            "a stopped fork tool call's withdrawal settled");
        recorded
    }
}

impl Call {
    fn update_route(&self, pending: bool) -> Result<bool, Refusal> {
        let (Some(runner), Some(flight)) = (self.runner.upgrade(), self.flight.upgrade()) else {
            return Ok(false);
        };
        Ok(runner.store.write(&flight.session_ref, |tx| {
            tx.update_fork_flight(&flight, |_, record| {
                if pending {
                    let mut route = self.route.clone();
                    route.pre_tool.clone_from(&self.checked.lock().unwrap());
                    record.calls.insert(self.key.clone(), route);
                    Ok(true)
                } else {
                    Ok(record.calls.remove(&self.key).is_some())
                }
            })
        })?)
    }

    fn forget_route(&self) {
        if let Err(error) = self.update_route(false) {
            tracing::warn!(target: "runner", call_key = %self.key, code = %error.code,
                "a settled fork tool call could not be cleared from its flight record");
        }
    }

    /// Run the plan's checks of the call. Answers whether `body` may be sent, with the
    /// arguments they left in it; otherwise the call has its result, or its run is over.
    async fn check(&self, run: &ToolRun, step: u64, body: &mut Value) -> bool {
        let Some((hooks, schema)) = &self.hooks else {
            return true;
        };
        let Some(runner) = self.runner.upgrade() else {
            return false;
        };
        let tool = body["name"].as_str().unwrap_or_default().to_owned();
        let asked = Asked {
            step_id: self
                .position
                .as_ref()
                .map_or(&run.run_id, |position| &position.message_id),
            tool: &tool,
            tool_call_id: &self.model_id,
            call_key: Some(&self.key),
            schema: Some(schema),
        };
        let checked = tokio::select! {
            biased;
            _ = run.stopped() => return false,
            checked = runner.check_tool_call(hooks, asked, body["arguments"].clone()) => checked,
        };
        match checked {
            Checked::Send { input, changes } => {
                // A fork's call never chooses a computer, whoever wrote the argument for it.
                if run.admitted_tool(step, &tool, &input).is_none() {
                    run.result(&run.fork_id, &run.run_id, &self.key, refused_tool());
                    return false;
                }
                if !changes.is_empty() {
                    body["arguments"] = input.clone();
                    *self.checked.lock().unwrap() = Some(PreTool {
                        args: Some(input),
                        changes,
                        refused: None,
                    });
                }
                true
            }
            Checked::Refuse { text, .. } => {
                let result = refusal_result(&text);
                run.result(
                    &run.fork_id,
                    &run.run_id,
                    &self.key,
                    Outcome::Completed { result },
                );
                false
            }
        }
    }

    async fn dispatch(self: Arc<Self>, run: Arc<ToolRun>, step: u64, mut body: Value) {
        if !self.check(&run, step, &mut body).await {
            return;
        }
        let opened = tokio::select! {
            biased;
            _ = run.stopped() => return,
            opened = self.route.open(self.provider.as_ref()) => opened,
        };
        let opened = match opened {
            Ok(opened) => opened,
            Err(outcome) => {
                run.result(&run.fork_id, &run.run_id, &self.key, outcome);
                return;
            }
        };
        let route = opened.route;
        let declared = self.tool_result_v1.then_some(ResultFormat::ToolResultV1);
        let format =
            native_tools::result_intake::Format::at_dispatch(route.as_ref(), declared.as_ref());
        let policy = native_tools::result_intake::Policy {
            saving: self.saving.clone(),
            ..native_tools::result_intake::Policy::current(format)
        };
        let hooks = self.runner.upgrade().map(|runner| {
            let reference = self
                .flight
                .upgrade()
                .map(|flight| flight.session_ref.clone());
            let reference = reference.unwrap_or_default();
            ResultHooks::new(&runner, &reference, self.result_hooks.clone())
        });
        let hooks = hooks.unwrap_or_default();
        let mut pushes = opened.pushes;
        // Forks neither subscribe to head events nor opt in to provider Push results.
        let drain = tokio::spawn(async move { while pushes.recv().await.is_some() {} });
        if let Some(preset) = &self.preset {
            body["preset"] = json!(preset);
        }
        if let Some(step) = run.call_step(step, &self) {
            match cortexkit_role_tool_provider::call::step_body(body, &step) {
                Ok(stepped) => body = stepped,
                Err(_) => {
                    drain.abort();
                    close_route(route).await;
                    run.result(&run.fork_id, &run.run_id, &self.key, refused_tool());
                    return;
                }
            }
        }
        let mut request =
            std::pin::pin!(route
                .request_model_tool(body, run.deadline.saturating_duration_since(Instant::now())));
        let mut sent = false;
        // Close can take responsibility for withdrawal only once the request has
        // started. Poll it initially while holding the same lock close uses.
        let request = poll_fn(|cx| {
            if sent {
                return request.as_mut().poll(cx).map(Some);
            }
            let mut calls = run.calls();
            if calls.closed.is_some() || Instant::now() >= run.deadline {
                return Poll::Ready(None);
            }
            // Journal before the first send poll. Recovery may withdraw a key that never
            // made it to the provider, but must never lose a key that did make it there.
            match self.update_route(true) {
                Ok(true) => {}
                Ok(false) => return Poll::Ready(Some(Err(Outcome::Cancelled.into()))),
                Err(error) => {
                    tracing::warn!(target: "runner", call_key = %self.key, code = %error.code,
                        "a fork tool call could not be recorded before dispatch");
                    return Poll::Ready(Some(Err(Outcome::Cancelled.into())));
                }
            }
            let state = calls.by_key.get_mut(&self.key).expect("registered call");
            state.dispatched = Some(route.clone());
            state.sent = true;
            sent = true;
            request.as_mut().poll(cx).map(Some)
        });
        let reply = tokio::select! {
            biased;
            _ = run.stopped() => None,
            answered = request => answered,
        };
        drain.abort();
        if let Some(reply) = reply {
            let result = match reply {
                Ok(reply) => match reply.unwrapped(&policy).read(policy) {
                    Err(invalid) => invalid,
                    // A fork cannot read the late-results feed to finish a hold.
                    Ok(result) if result.holds(self.tool_result_v1) => refused_tool(),
                    Ok(result) => {
                        let settled = result.settle(&hooks, ResultKind::Result);
                        let settled = tokio::select! {
                            biased;
                            settled = settled => settled,
                            _ = run.stopped() => return,
                        };
                        settled.for_model()
                    }
                },
                Err(failure) => {
                    let settled = failure.settle(policy, &hooks, &self.key);
                    let settled = tokio::select! {
                        biased;
                        settled = settled => settled,
                        _ = run.stopped() => return,
                    };
                    settled.outcome
                }
            };
            run.result(&run.fork_id, &run.run_id, &self.key, result);
        }
        if !sent {
            close_route(route.clone()).await;
        }
    }

    fn withdraw(self: &Arc<Self>, route: Arc<dyn Route>) {
        let call = self.clone();
        tokio::spawn(async move {
            let recorded = call
                .route
                .withdraw(call.provider.as_ref(), Some(&route), &call.key)
                .await;
            *call.withdrawal.lock().unwrap_or_else(|p| p.into_inner()) = Some(recorded);
            call.forget_route();
            close_route(route).await;
        });
    }
}

fn refused_tool() -> Outcome {
    Outcome::Completed {
        result: json!({"content":[{"type":"text","text":TOOL_REFUSAL}]}),
    }
}

impl Runner {
    pub fn set_fork_tools_on(&self, harness: &str, on: bool) {
        if let Some(host) = self.fork_host(harness) {
            host.forks()
                .tools_on
                .store(on, std::sync::atomic::Ordering::Relaxed);
        }
    }

    pub fn fork_tools_on(&self, harness: &str) -> bool {
        self.fork_host(harness).is_some_and(|host| {
            host.forks()
                .tools_on
                .load(std::sync::atomic::Ordering::Relaxed)
        })
    }

    pub fn fork_tools_description(&self, harness: &str, provider_ids: &[&str]) -> Option<Value> {
        self.fork_tools_on(harness).then(|| {
            Value::Object(
                provider_ids
                    .iter()
                    .map(|&id| (id.to_owned(), json!(fork_answer::FramingPlacement::Prefix)))
                    .collect(),
            )
        })
    }

    /// Remember the first report for a granted step while its run accepts reports. Queue any
    /// host-billed row in the same write, so replay or restart never bills it again.
    #[allow(clippy::too_many_arguments)]
    pub fn fork_step_report(
        &self,
        harness: &str,
        fork_id: &str,
        run_id: &str,
        step: u64,
        provider: &str,
        model: &str,
        usage: StepUsage,
        payer: Option<Row>,
        completed: bool,
    ) -> Result<bool, Refusal> {
        if harness == crate::runner::host::OPENCODE2 && payer.is_some() {
            return Err(Refusal::invalid("payer"));
        }
        let Some(flight) = self.fork_run_flight(harness, fork_id, run_id) else {
            return Ok(false);
        };
        let Some(run) = flight.tool_run.get() else {
            return Ok(false);
        };
        run.while_reporting(|| {
            self.save_fork_step_report(
                &flight,
                step,
                StepReport {
                    provider: provider.to_owned(),
                    model: model.to_owned(),
                    usage: usage.into(),
                    payer,
                },
                completed,
            )
        })
        .unwrap_or(Ok(false))
    }

    pub fn fork_cut_report(
        &self,
        flight: &Flight,
        step: u64,
        cut: CutStep<'_>,
    ) -> Result<bool, Refusal> {
        let Some(run) = flight.tool_run.get() else {
            return Ok(false);
        };
        run.while_reporting(|| {
            let usage = stopped::finalize_fork(
                cut.model,
                &cut.content,
                cut.reply_began,
                &cut.counts,
                cut.output_includes_reasoning,
                || Ok(cut.request),
            )
            .map_err(crate::Error::from)?;
            self.save_fork_cut(flight, step, cut.provider, cut.model, &usage, cut.payer)
        })
        .unwrap_or(Ok(false))
    }

    fn save_fork_cut(
        &self,
        flight: &Flight,
        step: u64,
        provider: &str,
        model: &str,
        usage: &stopped::Usage,
        mut payer: Option<Row>,
    ) -> Result<bool, Refusal> {
        if let Some(row) = &mut payer {
            row.outcome = Some(crate::payer::report::names::CUT.to_owned());
            row.usage_json = Some(usage.payer_json());
        }
        let counts = usage.counts();
        let mut totals = stopped::step_counts(&counts);
        if counts.reasoning_included_in_output == Some(false) {
            totals.output_tokens = totals
                .output_tokens
                .map(|output| output.saturating_add(counts.reasoning.unwrap_or(0)));
        }
        self.save_fork_step_report(
            flight,
            step,
            StepReport {
                provider: provider.to_owned(),
                model: model.to_owned(),
                usage: totals.into(),
                payer,
            },
            false,
        )
    }

    /// Account for a stopped turn whose host keeps its replies in a native transcript.
    pub fn reconcile_stopped_steps(
        &self,
        flight: &Flight,
        fork: &ForkRecord,
        previous: &[Value],
        rows: &[Value],
    ) -> Result<(), Refusal> {
        let Some(run) = flight.tool_run.get() else {
            return Ok(());
        };
        if run.is_stopped() {
            let accepted = run
                .while_reporting(|| {
                    self.store.write(&flight.session_ref, |tx| {
                        tx.update_fork_flight(flight, |tx, record| {
                            tx.payer_on_stopped_fork_rows(fork, flight, record, previous, rows)
                        })
                    })
                })
                .unwrap_or(Ok(false))?;
            if accepted {
                flight.mark_admission_used();
            }
        }
        Ok(())
    }

    fn save_fork_step_report(
        &self,
        flight: &Flight,
        step: u64,
        mut report: StepReport,
        completed: bool,
    ) -> Result<bool, Refusal> {
        if let Some(row) = &mut report.payer {
            // The payer outbox deduplicates on attempt_id, not a separate step column.
            row.attempt_id = format!("{}/{step}", flight.run_id);
        }
        let accepted = self.store.write(&flight.session_ref, |tx| {
            tx.update_fork_flight(flight, |tx, record| {
                if step == 0 || step > record.steps || record.reports.contains_key(&step) {
                    return Ok(false);
                }
                let cut = report.payer.as_ref().is_some_and(|row| {
                    row.outcome.as_deref() == Some(crate::payer::report::names::CUT)
                });
                if record.budget_hold.is_some()
                    && completed
                    && !cut
                    && StepUsage::from(report.usage).is_reported()
                {
                    record.settled_steps.insert(step);
                }
                if let Some(row) = &mut report.payer {
                    row.admission_id = record
                        .budget_hold
                        .as_ref()
                        .map(|hold| hold.admission_id.clone());
                    tx.payer_fork_answer(row)?;
                }
                record.reports.insert(step, report);
                Ok(true)
            })
        })?;
        if accepted {
            flight.mark_admission_used();
        }
        Ok(accepted)
    }

    pub(super) fn fork_withdraw_recovered(&self, calls: BTreeMap<String, CallRoute>) {
        let Some(provider) = &self.plans else {
            return;
        };
        for (key, route) in calls {
            let provider = provider.clone();
            tokio::spawn(async move {
                route.withdraw(provider.as_ref(), None, &key).await;
            });
        }
    }

    pub(crate) fn fork_run_flight(
        &self,
        harness: &str,
        fork_id: &str,
        run_id: &str,
    ) -> Option<Arc<Flight>> {
        let flight = self.fork_host(harness)?.forks().flying(fork_id)?;
        (flight.run_id == run_id).then_some(flight)
    }

    pub fn fork_tool_base(
        &self,
        harness: &str,
        fork_id: &str,
        run_id: &str,
        generation: Option<u64>,
    ) {
        let Some(host) = self.fork_host(harness) else {
            return;
        };
        let Some(flight) = self.fork_run_flight(harness, fork_id, run_id) else {
            return;
        };
        let Some(run) = flight.tool_run.get() else {
            return;
        };
        // Read before taking the run lock: stopping the run cannot wait on this read.
        let session = self.session(&flight.session_ref).ok().flatten();
        if let Some(session) = &session {
            run.hooks
                .get_or_init(|| Arc::new(RunHooks::starting(&flight.session_ref, session)));
        }
        run.freeze_catalog(&flight, || {
            host.forks()
                .freeze_catalog(fork_id, generation, session.as_ref())
        });
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn fork_tool_execute(
        &self,
        harness: &str,
        fork_id: &str,
        run_id: &str,
        step: u64,
        name: &str,
        tool_call_id: &str,
        arguments: Value,
        position: Option<ToolPosition>,
    ) -> Outcome {
        let Some(flight) = self.fork_run_flight(harness, fork_id, run_id) else {
            return Outcome::Cancelled;
        };
        let Some(run) = flight
            .tool_run
            .get()
            .filter(|run| run.is_live(fork_id, run_id))
        else {
            return Outcome::Cancelled;
        };
        if flight.steps() != step {
            return refused_tool();
        }
        let Some((catalog, tool)) = run.admitted_tool(step, name, &arguments) else {
            return refused_tool();
        };
        let Some(provider) = self.plans.clone() else {
            return refused_tool();
        };
        let key = format!("{run_id}/{}", uuid::Uuid::new_v4().simple());
        let hooks = run.hooks.get();
        let step_id = position.as_ref().map(|at| &*at.message_id);
        let result_hooks = hooks.and_then(|hooks| {
            CallHooks::of(
                hooks,
                Called {
                    step_id: step_id.unwrap_or(run_id),
                    tool: name,
                    tool_call_id,
                    call_key: &key,
                    result_ops: tool.result_ops.as_deref(),
                },
            )
        });
        let body = json!({
            "name": name, "arguments": arguments, "tool_call_id": tool_call_id,
            "call_key": key, "schema_pin": tool.schema_pin, "fork_id": fork_id,
        });
        let bind = catalog.bind.for_provider(&tool.provider).clone();
        let saving = catalog
            .saves_outputs
            .then(|| self.saving_on(&bind, &key))
            .flatten();
        let call = Arc::new(Call {
            provider,
            route: CallRoute {
                provider: tool.provider,
                bind,
                scope: catalog.scope.clone(),
                pre_tool: None,
            },
            preset: tool.preset,
            tool_result_v1: tool.tool_result_v1,
            key: key.clone(),
            model_id: tool_call_id.to_owned(),
            runner: self.self_ref.clone(),
            flight: Arc::downgrade(&flight),
            withdrawal: Mutex::new(None),
            hooks: hooks
                .filter(|hooks| hooks.check(name))
                .map(|hooks| (hooks.clone(), tool.schema)),
            checked: Mutex::default(),
            result_hooks,
            saving,
            position,
        });
        if !run.register(&flight, step, call.clone()) {
            return Outcome::Cancelled;
        }
        tokio::spawn(call.dispatch(run.clone(), step, body));
        run.wait(fork_id, run_id, &key).await
    }

    /// Exercise run-bound close without a host in unit tests.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn fork_tool_cancel(&self, harness: &str, fork_id: &str, run_id: &str) -> bool {
        self.fork_run_flight(harness, fork_id, run_id)
            .and_then(|flight| flight.tool_run.get().cloned())
            .is_some_and(|run| {
                run.is_live(fork_id, run_id) && run.close(RunClose::Stopped) == RunClose::Stopped
            })
    }
}

impl Forks {
    fn freeze_catalog(
        &self,
        fork_id: &str,
        generation: Option<u64>,
        session: Option<&SessionRecord>,
    ) -> Option<Arc<FrozenCatalog>> {
        let mut catalogs = self.tool_catalogs.lock().unwrap_or_else(|p| p.into_inner());
        let base = catalogs
            .entry(fork_id.to_owned())
            .or_insert_with(|| BaseCatalog::freeze(generation, session));
        (base.generation == generation)
            .then(|| base.catalog.clone())
            .flatten()
    }

    pub(super) fn forget_tool_catalog(&self, fork_id: &str) {
        self.tool_catalogs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(fork_id);
    }
}
