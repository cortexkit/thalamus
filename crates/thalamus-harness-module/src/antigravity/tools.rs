use super::history::Journal;
use crate::claude_code::mcp::{self, CallKey, CallKeys, CallStep, PlanTools, Unkeyed};
use crate::runner::request_rides::RequestCarrier;
use crate::runner::structured::SubmitOrder;
use cortexkit_role_llm_runner::structured_output::SUBMIT_RESULT_TOOL;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

pub(super) mod pace;
mod structured;
pub(super) use structured::{carries_submit_result, refused_submits, stored_submit};

// The runner owns the prefix and its reader mapping, so the names the module gives the
// agent and the names readers see come from one definition.
use crate::neutral::antigravity::{
    call_key, call_segment, plan_tool_name, PLAN_TOOL_PREFIX as MCP_PREFIX,
};

/// Whether the agent's tool name `name` is one of the plan's tools, which the agent calls
/// through the module's MCP server, rather than one of the agent's own tools.
pub(super) fn is_plan_tool(name: &str) -> bool {
    plan_tool_name(name).is_some()
}

pub(super) struct Gate {
    /// The plan tools the server lists to the agent: the plan in effect's, or a due
    /// change's while the host puts it on the agent before a run ([`Gate::replace`]).
    listing: Mutex<Vec<Value>>,
    pub ready: OnceLock<Ready>,
    pub floor: AtomicI64,
    /// The stored step after which the run's model steps are counted.
    counts_from: AtomicI64,
    calls: Mutex<HashMap<String, Call>>,
    submitted: AtomicBool,
    offers_submit: AtomicBool,
    pub pace: pace::Pace,
}

struct Call {
    key: String,
    /// The model's id for the call, and the call's place among the reply's parts.
    id: String,
    part: u32,
    /// The stored step of the reply that made the call.
    reply: i64,
    result: i64,
    /// The message that step `result` is in the chat.
    result_mid: String,
    order: SubmitOrder,
}

pub(super) struct Ready {
    pub native: String,
    pub root: String,
    pub journal: Arc<Journal>,
    pub lane: Arc<dyn PlanTools>,
    /// The host and the runner's name of the session, for the notes its answers carry.
    pub host: std::sync::Weak<super::host::AntigravityHost>,
    pub reference: String,
}

fn offers_submit(listing: &[Value]) -> bool {
    listing
        .iter()
        .any(|tool| tool["name"] == SUBMIT_RESULT_TOOL)
}

impl Gate {
    pub fn new(listing: Vec<Value>) -> Self {
        Self {
            offers_submit: AtomicBool::new(offers_submit(&listing)),
            listing: Mutex::new(listing),
            ready: OnceLock::new(),
            floor: AtomicI64::new(i64::MAX),
            counts_from: AtomicI64::new(i64::MAX),
            calls: Mutex::default(),
            submitted: AtomicBool::new(false),
            pace: Default::default(),
        }
    }

    /// The tools the server lists to the agent now, with their descriptions.
    pub fn listing(&self) -> Vec<Value> {
        self.listing.lock().unwrap().clone()
    }

    /// List `listing` to the agent from now on, answering the tools it listed before.
    /// Only between runs: a call the running turn makes is checked against the listing
    /// its turn started with.
    pub fn replace(&self, listing: Vec<Value>) -> Vec<Value> {
        self.offers_submit
            .store(offers_submit(&listing), Ordering::Release);
        std::mem::replace(&mut *self.listing.lock().unwrap(), listing)
    }

    /// A turn starts after stored step `after`, and its run after step `counts_from`.
    pub fn start(&self, after: i64, counts_from: i64) {
        self.calls.lock().unwrap().clear();
        self.submitted.store(false, Ordering::Release);
        self.counts_from.store(counts_from, Ordering::Release);
        self.floor.store(after, Ordering::Release);
    }

    pub fn end(&self) {
        self.floor.store(i64::MAX, Ordering::Release);
    }

    pub fn submitted(&self) -> bool {
        self.submitted.load(Ordering::Acquire)
    }

    fn identify(&self, params: &Value) -> Option<String> {
        let ready = self.ready.get()?;
        let meta = &params["_meta"];
        if meta["antigravity.google/conversation_id"] != ready.native.as_str()
            || meta["antigravity.google/root_conversation_id"] != ready.root.as_str()
        {
            return None;
        }
        // The pinned client supplies the trajectory and step number, not a provider
        // call id. Look up that exact step and prove it belongs to the current turn.
        let (trajectory, step) = meta["progressToken"].as_str()?.rsplit_once(':')?;
        let idx = step.parse::<i64>().ok()?;
        let floor = self.floor.load(Ordering::Acquire);
        if idx <= floor {
            return None;
        }
        let row = ready.journal.point(idx).ok()??;
        let name = params["name"].as_str()?;
        let id = row["toolCallId"].as_str()?;
        if row["kind"] != "tool"
            || row["trajectoryId"] != trajectory
            || id.is_empty()
            || row["toolName"].as_str()?.strip_prefix(MCP_PREFIX) != Some(name)
        {
            return None;
        }
        let mut before = idx;
        loop {
            let rows = ready.journal.before(before, floor).ok()?;
            if rows.is_empty() {
                return None;
            }
            for (at, row) in rows {
                before = at;
                if row["kind"] == "prompt" {
                    return None;
                }
                let mut candidates = structured::calls(&row).filter(|call| call["id"] == id);
                let matched = candidates.next().is_some_and(|call| {
                    if call["id"] != id
                        || call["name"]
                            .as_str()
                            .and_then(|n| n.strip_prefix(MCP_PREFIX))
                            != Some(name)
                    {
                        return false;
                    }
                    let Some(mut args) = call["args"].as_object().cloned() else {
                        return false;
                    };
                    args.remove("toolSummary");
                    match params["arguments"].as_object() {
                        Some(sent) => sent == &args,
                        None => params["arguments"].is_null() && args.is_empty(),
                    }
                });
                if matched {
                    // The client identifies a call by id, so two siblings with the
                    // same id have no safe dispatch or result association.
                    if candidates.next().is_some() {
                        return None;
                    }
                    self.calls.lock().unwrap().insert(
                        call_segment(id).into_owned(),
                        Call {
                            key: call_key(&ready.native, &ready.journal.names().mid(at), id),
                            id: id.to_owned(),
                            part: structured::place(&row, id)?,
                            reply: at,
                            result: idx,
                            result_mid: ready.journal.names().mid(idx),
                            order: structured::order(&row, id)?,
                        },
                    );
                    return Some(id.to_owned());
                }
            }
        }
    }

    fn with_call<T>(&self, key: &str, f: impl FnOnce(&Call) -> T) -> Option<T> {
        let (_, segment) = key.rsplit_once('/')?;
        let calls = self.calls.lock().unwrap();
        let call = calls.get(segment)?;
        (call.key == key).then(|| f(call))
    }
}

// The module lane needs the same gate to identify calls, but an Arc cycle would keep
// its bearer token's plan and journal around after the process has gone.
pub(super) struct Keys(pub std::sync::Weak<Gate>);

#[async_trait::async_trait]
impl CallKeys for Keys {
    async fn key(&self, id: &str) -> Result<String, Unkeyed> {
        let gate = self.0.upgrade().ok_or(Unkeyed::NotFound)?;
        let calls = gate.calls.lock().unwrap();
        let call = calls
            .get(call_segment(id).as_ref())
            .ok_or(Unkeyed::NotFound)?;
        Ok(call.key.clone())
    }

    async fn result_stored(&self, key: &str) -> Result<bool, ()> {
        let gate = self.0.upgrade().ok_or(())?;
        let result = gate.with_call(key, |call| call.result).ok_or(())?;
        let ready = gate.ready.get().ok_or(())?;
        Ok(ready
            .journal
            .point(result)
            .map_err(|_| ())?
            .is_some_and(|row| {
                row["parts"]
                    .as_array()
                    .is_some_and(|parts| !parts.is_empty())
            }))
    }

    fn result_slot(&self, key: &str) -> Option<crate::runner::ResultJoin> {
        let gate = self.0.upgrade()?;
        // A later model step may reuse the provider's id. Never bind its
        // result to an earlier step, even within the same turn.
        gate.with_call(key, |call| crate::runner::ResultJoin {
            call_key: key.to_owned(),
            mid: call.result_mid.clone(),
            part: "0".into(),
        })
    }

    /// Counted from the steps the agent stored since the run started, which holds
    /// after a model request was sent again, as a count of requests would not.
    fn step_of(&self, key: &str) -> Option<u64> {
        let gate = self.0.upgrade()?;
        let reply = gate.with_call(key, |call| call.reply)?;
        let before = gate
            .ready
            .get()?
            .journal
            .model_steps(gate.counts_from.load(Ordering::Acquire), reply)
            .map_err(|error| {
                tracing::warn!(target: "antigravity", key, %error,
                    "a call's model step can't be counted, so the run's step limit isn't checked for it");
            })
            .ok()?;
        Some(before + 1)
    }

    fn submit_order(&self, key: &str) -> Option<SubmitOrder> {
        let gate = self.0.upgrade()?;
        if !gate.offers_submit.load(Ordering::Acquire) {
            return None;
        }
        gate.with_call(key, |call| call.order)
    }

    fn accepted_submit(&self, _key: &str) {
        if let Some(gate) = self.0.upgrade() {
            gate.submitted.store(true, Ordering::Release);
        }
    }
}

#[async_trait::async_trait]
impl PlanTools for Gate {
    /// Without descriptions, which the gateway puts into each request
    /// ([`super::gateway::tools`]).
    async fn list(&self) -> Result<Vec<Value>, &'static str> {
        let listing = self.listing.lock().unwrap();
        Ok(listing.iter().map(super::gateway::tools::brief).collect())
    }

    fn call_opened(&self) {
        self.pace.call_opened();
    }

    fn call_answered(&self) {
        self.pace.call_answered();
    }

    async fn native_call_id(&self, params: &Value) -> Option<String> {
        self.identify(params)
    }

    async fn key(&self, tool_use: &str) -> Result<CallKey, &'static str> {
        self.ready
            .get()
            .ok_or("session_missing")?
            .lane
            .key(tool_use)
            .await
    }

    async fn structured(&self, call: &Value) -> Result<Option<Value>, &'static str> {
        if !self.offers_submit.load(Ordering::Acquire) {
            return Ok(None);
        }
        self.ready
            .get()
            .ok_or("session_missing")?
            .lane
            .structured(call)
            .await
    }

    /// Only an answer of the call's tool gets here, never a refusal or `submit_result`, whose
    /// run may end without another model request.
    async fn with_notes(&self, call: &Value, result: Value) -> Value {
        let Some(ready) = self.ready.get() else {
            return result;
        };
        let carrier = call["call_key"].as_str().and_then(|key| {
            self.with_call(key, |call| {
                let reply = ready.journal.names().mid(call.reply);
                RequestCarrier {
                    call_key: format!("{reply}/{}", call.id),
                    mid: reply,
                    part: call.part,
                    result: (call.result_mid.clone(), 0),
                }
            })
        });
        match (carrier, ready.host.upgrade()) {
            (Some(carrier), Some(host)) => host.add_notes(&ready.reference, &carrier, result).await,
            _ => result,
        }
    }

    fn check_new_dispatch(&self, key: &str) -> Result<(), &'static str> {
        self.ready
            .get()
            .ok_or("session_missing")?
            .lane
            .check_new_dispatch(key)
    }

    fn check_time(&self, call: &Value) -> std::time::Duration {
        let ready = self.ready.get();
        ready
            .map(|ready| ready.lane.check_time(call))
            .unwrap_or_default()
    }

    async fn step(&self, step: CallStep, call: &Value) -> Result<Value, &'static str> {
        self.ready
            .get()
            .ok_or("session_missing")?
            .lane
            .step(step, call)
            .await
    }
}

pub(super) struct Registration {
    pub reference: String,
    pub server: Arc<mcp::Server>,
    pub token: String,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.server.revoke(&self.reference, &self.token);
    }
}

#[cfg(test)]
#[tokio::test]
async fn antigravity_tool_alias_runs_under_the_plan_name() {
    use serde_json::json;

    let (hosted, mc) = mcp::tests::hosted_with_tool_alias("antigravity-dotted").await;
    let surface = hosted.runner.surface_on_record(&hosted.reference).unwrap();
    let gate = Arc::new(Gate::new(surface["tools"].as_array().unwrap().clone()));
    let lane = hosted.lane.session(
        &hosted.reference,
        &hosted.session,
        hosted.host.clone(),
        "dotted",
        Arc::new(Keys(Arc::downgrade(&gate))),
    );
    let dir = tempfile::tempdir().unwrap();
    let journal = Arc::new(Journal::new(
        dir.path().join("steps.db"),
        Arc::new(super::descriptor::synthetic_decoder()),
        crate::neutral::antigravity::StepNames::plain(),
    ));
    assert!(gate
        .ready
        .set(Ready {
            native: hosted.session.clone(),
            root: hosted.session.clone(),
            journal,
            lane,
            host: std::sync::Weak::new(),
            reference: hosted.reference.clone(),
        })
        .is_ok());

    let alias = "probe_search_code_HuyCFG";
    let tools = gate.list().await.unwrap();
    assert!(tools.iter().any(|tool| tool["name"] == alias), "{tools:?}");
    let reply = gate
        .step(
            CallStep::Start,
            &json!({"call_id":"dotted","call_key":"message/dotted","tool":alias,"args":{}}),
        )
        .await
        .unwrap();
    assert_eq!(reply["result"]["outcome"], "completed", "{reply}");
    assert_eq!(mc.calls_to("transform.hook").len(), 1);
    assert!(hosted
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == "probe.search_code"));
    let record = hosted
        .runner
        .tool_call_record(&hosted.reference, "message/dotted")
        .unwrap()
        .unwrap();
    assert_eq!(record.tool, "probe.search_code");
}

#[cfg(test)]
#[test]
fn a_reserved_result_matches_both_parts_of_the_dispatch_key() {
    let gate = Arc::new(Gate::new(Vec::new()));
    let keys = Keys(Arc::downgrade(&gate));
    let key = call_key("native", "step-4", "c/1");
    gate.calls.lock().unwrap().insert(
        call_segment("c/1").into_owned(),
        Call {
            key: key.clone(),
            id: "c/1".into(),
            part: 0,
            reply: 4,
            result: 7,
            result_mid: "step-7".into(),
            order: SubmitOrder::Before,
        },
    );
    assert!(keys.result_slot("step-3/c/1").is_none());
    assert!(keys.result_slot("step-4/c").is_none());
    assert!(keys
        .result_slot(&call_key("foreign", "step-4", "c/1"))
        .is_none());
    assert!(keys
        .result_slot(&call_key("native", "step-3", "c/1"))
        .is_none());
    let slot = keys.result_slot(&key).unwrap();
    assert_eq!(slot.call_key, key);
    assert_eq!(slot.mid, "step-7");
    assert_eq!(slot.part, "0");
    gate.start(8, 8);
    assert!(keys.result_slot(&key).is_none());
}
