//! The shared gate for read-only calls and continuation requests in opted-in forks.
//!
//! `Runner::set_fork_tools_on` enables decoding for one host. `Flight::tool_run`
//! supplies that ask's policy to the host when it builds the fork's messages.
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
//!
//! `Runner::fork_tool_execute` takes one native model call and waits for its result.
//! Pass the tool result back to the model even when the gate refuses the call. This
//! operation never writes messages or events to the head that supplied the base.
//!
//! `Runner::fork_tool_cancel` closes a run stopped by its host. It never waits for
//! provider withdrawal; an outstanding execute wait wakes and drops any late result.
use super::*;
use crate::management::SessionScope;
use crate::native_tools::{self, OpenedRoute, Outcome, Provider, Route};
use cortexkit_role_tool_provider::withdraw::WithdrawArguments;
use cortexkit_role_tool_provider::{call::SchemaPin, catalog::CatalogTool};
use std::collections::HashMap;
use std::future::{poll_fn, Future};
use std::sync::{MutexGuard, OnceLock};
use std::task::Poll;
use tokio::sync::watch;
use tokio::time::Instant;

pub(crate) const LAST_STEP: u64 = fork_answer::MAX_MODEL_REQUESTS as u64;
pub(crate) const FINAL_INSTRUCTION: &str = fork_answer::ANSWER_NOW;
pub(crate) const TOOL_REFUSAL: &str = fork_answer::TOOL_UNAVAILABLE;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct AskPolicy {
    pub allowed_tools: Option<Vec<String>>,
    pub framing: Option<String>,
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
pub(super) struct FrozenCatalog {
    pub(super) bind: subc_protocol::BindIdentity,
    pub(super) scope: SessionScope,
    pub(super) tools: HashMap<String, FrozenTool>,
}

#[derive(Clone, Debug)]
pub(super) struct FrozenTool {
    pub(super) provider: String,
    pub(super) preset: Option<String>,
    pub(super) read_only: bool,
    pub(super) routing_arg: Option<String>,
    pub(super) schema_pin: String,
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
    fn from_session(session: &SessionRecord, generation: u64) -> Option<Self> {
        if generation != session.baseline.applied_generation
            || session.registrations_generation != Some(generation)
            || session.launch.no_tools
        {
            return None;
        }
        let scope = session.launch.scope.clone()?;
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
            let schema_pin = SchemaPin::new(&tool.name, &tool.schema_digest, tool.semantics)
                .encode()
                .ok()?;
            let tool_facts = FrozenTool {
                provider: registration.module_id.clone(),
                preset: registration.preset.clone(),
                read_only: tool.read_only,
                // Runner plan admission rejects `tool_items[].routes`. A property
                // in the provider's input schema is not evidence of a routing argument.
                routing_arg: None,
                schema_pin,
            };
            if tools.insert(tool.name, tool_facts).is_some() {
                return None;
            }
        }
        Some(Self {
            bind: session.session_bind().identity,
            scope,
            tools,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RunClose {
    Finished,
    Stopped,
}

#[derive(Default)]
struct Calls {
    closed: Option<RunClose>,
    by_key: HashMap<String, CallState>,
}

struct CallState {
    call: Arc<Call>,
    completed: watch::Sender<Option<Outcome>>,
    dispatched: Option<Arc<dyn Route>>,
}

struct Call {
    provider: Arc<dyn Provider>,
    catalog: Arc<FrozenCatalog>,
    tool: FrozenTool,
    key: String,
    withdrawal: Mutex<Option<Value>>,
}

pub(crate) struct ToolRun {
    fork_id: String,
    run_id: String,
    pub(crate) policy: AskPolicy,
    pub(super) deadline: Instant,
    catalog: OnceLock<Option<Arc<FrozenCatalog>>>,
    calls: Mutex<Calls>,
    closed: watch::Sender<Option<RunClose>>,
    pub(super) step_gate: tokio::sync::Mutex<()>,
}

impl ToolRun {
    pub(super) fn new(flight: &Flight, policy: AskPolicy, deadline: Instant) -> Self {
        Self {
            fork_id: flight.fork_id.clone(),
            run_id: flight.run_id.clone(),
            policy,
            deadline,
            catalog: OnceLock::new(),
            calls: Mutex::default(),
            closed: watch::channel(None).0,
            step_gate: tokio::sync::Mutex::new(()),
        }
    }

    fn calls(&self) -> MutexGuard<'_, Calls> {
        self.calls.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(super) fn is_live(&self, fork_id: &str, run_id: &str) -> bool {
        self.fork_id == fork_id
            && self.run_id == run_id
            && Instant::now() < self.deadline
            && self.calls().closed.is_none()
    }

    pub(super) fn close(&self, reason: RunClose) -> RunClose {
        let mut calls = self.calls();
        if let Some(closed) = calls.closed {
            return closed;
        }
        calls.closed = Some(reason);
        self.closed.send_replace(Some(reason));
        for state in calls.by_key.values_mut() {
            if let Some(route) = state.dispatched.take() {
                state.call.withdraw(route);
            }
        }
        reason
    }

    pub(super) async fn stopped(&self) {
        let mut closed = self.closed.subscribe();
        tokio::select! {
            _ = closed.wait_for(Option::is_some) => {}
            _ = tokio::time::sleep_until(self.deadline) => {
                self.close(RunClose::Stopped);
            }
        }
    }

    fn freeze_catalog(&self, flight: &Flight, freeze: impl FnOnce() -> Option<Arc<FrozenCatalog>>) {
        let calls = self.calls();
        if calls.closed.is_none() && Instant::now() < self.deadline && flight.steps() <= 1 {
            self.catalog.get_or_init(freeze);
        }
    }

    pub(super) fn grant_step(&self, flight: &Flight) -> Option<u64> {
        self.while_live(|| flight.step())
    }

    pub(super) fn while_live<T>(&self, f: impl FnOnce() -> T) -> Option<T> {
        let calls = self.calls();
        (calls.closed.is_none() && Instant::now() < self.deadline).then(f)
    }

    pub(super) fn finish_reply(&self, flight: &Flight, mut reply: ForkReply) -> ForkReply {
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
            },
        );
        true
    }

    async fn wait(&self, fork_id: &str, run_id: &str, key: &str) -> Outcome {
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

    fn result(&self, fork_id: &str, run_id: &str, key: &str, result: Outcome) -> bool {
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

impl Call {
    async fn open(&self) -> Result<OpenedRoute, Outcome> {
        self.provider
            .open_detailed(
                &self.tool.provider,
                Some(&self.catalog.bind),
                Some(&self.catalog.scope),
            )
            .await
            .map_err(native_tools::RouteOpenError::withdraw_outcome)
    }

    async fn dispatch(self: Arc<Self>, run: Arc<ToolRun>, mut body: Value) {
        let opened = tokio::select! {
            biased;
            _ = run.stopped() => return,
            opened = self.open() => opened,
        };
        let opened = match opened {
            Ok(opened) => opened,
            Err(outcome) => {
                run.result(&run.fork_id, &run.run_id, &self.key, outcome);
                return;
            }
        };
        let route = opened.route;
        let mut pushes = opened.pushes;
        // Forks neither subscribe to head events nor opt in to provider Push results.
        let drain = tokio::spawn(async move { while pushes.recv().await.is_some() {} });
        if let Some(preset) = &self.tool.preset {
            body["preset"] = json!(preset);
        }
        let mut request = std::pin::pin!(
            route.request(body, run.deadline.saturating_duration_since(Instant::now()))
        );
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
            calls
                .by_key
                .get_mut(&self.key)
                .expect("registered call")
                .dispatched = Some(route.clone());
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
                Ok(value) => Outcome::Completed {
                    result: value.get("result").cloned().unwrap_or(value),
                },
                Err(outcome) => outcome,
            };
            run.result(
                &run.fork_id,
                &run.run_id,
                &self.key,
                native_tools::bounded_late(result),
            );
        } else if !sent {
            close_route(route.clone()).await;
        }
    }

    fn withdraw(self: &Arc<Self>, route: Arc<dyn Route>) {
        let call = self.clone();
        tokio::spawn(async move {
            let answer = native_tools::request_withdraw(
                Some(&route),
                || call.open(),
                WithdrawArguments::new(&call.key),
                &mut false,
                None,
            )
            .await;
            let recorded = match &answer {
                Ok(reply) => native_tools::withdraw_answer_body(reply).clone(),
                Err(why) => json!({"unanswered": why}),
            };
            let result = native_tools::finish_withdrawal(answer, None, |outcome| outcome).await;
            tracing::debug!(target: "runner", call_key = %call.key, outcome = ?result,
                "a stopped fork tool call's withdrawal settled");
            *call.withdrawal.lock().unwrap_or_else(|p| p.into_inner()) = Some(recorded);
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
    // Host adapters configure and use these entry points as they add fork tools.
    #[allow(dead_code)]
    pub(crate) fn set_fork_tools_on(&self, harness: &str, on: bool) {
        if let Some(host) = self.fork_host(harness) {
            host.forks()
                .tools_on
                .store(on, std::sync::atomic::Ordering::Relaxed);
        }
    }

    pub(crate) fn fork_tools_on(&self, harness: &str) -> bool {
        self.fork_host(harness).is_some_and(|host| {
            host.forks()
                .tools_on
                .load(std::sync::atomic::Ordering::Relaxed)
        })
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

    #[allow(dead_code)] // Host adapters pass the generation when they select their base.
    pub(crate) fn fork_tool_base(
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
        run.freeze_catalog(&flight, || {
            host.forks()
                .freeze_catalog(fork_id, generation, session.as_ref())
        });
    }

    #[allow(dead_code, clippy::too_many_arguments)]
    pub(crate) async fn fork_tool_execute(
        &self,
        harness: &str,
        fork_id: &str,
        run_id: &str,
        step: u64,
        name: &str,
        tool_call_id: &str,
        arguments: Value,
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
        let body = json!({
            "name": name, "arguments": arguments, "tool_call_id": tool_call_id,
            "call_key": key, "schema_pin": tool.schema_pin, "fork_id": fork_id,
        });
        let call = Arc::new(Call {
            provider,
            catalog,
            tool,
            key: key.clone(),
            withdrawal: Mutex::new(None),
        });
        if !run.register(&flight, step, call.clone()) {
            return Outcome::Cancelled;
        }
        tokio::spawn(call.dispatch(run.clone(), body));
        run.wait(fork_id, run_id, &key).await
    }

    #[allow(dead_code)]
    pub(crate) fn fork_tool_cancel(&self, harness: &str, fork_id: &str, run_id: &str) -> bool {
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

#[cfg(test)]
mod tests;
