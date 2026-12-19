use super::history::{self, Journal};
use crate::claude_code::mcp::{self, CallKey, CallKeys, CallStep, PlanTools, Unkeyed};
use crate::runner::structured::SubmitOrder;
use cortexkit_role_llm_runner::structured_output::SUBMIT_RESULT_TOOL;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

mod structured;
pub(super) use structured::{carries_submit_result, refused_submits, stored_submit};

// The runner owns the prefix and its reader mapping, so the names the module gives the
// agent and the names readers see come from one definition.
use crate::neutral::antigravity::{plan_tool_name, PLAN_TOOL_PREFIX as MCP_PREFIX};

pub(super) fn model_tool_name(name: &str) -> String {
    format!("{MCP_PREFIX}{name}")
}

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
    calls: Mutex<HashMap<String, Call>>,
    submitted: AtomicBool,
    offers_submit: AtomicBool,
}

struct Call {
    model: i64,
    result: i64,
    order: SubmitOrder,
}

pub(super) struct Ready {
    pub native: String,
    pub journal: Arc<Journal>,
    pub lane: Arc<dyn PlanTools>,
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
            calls: Mutex::default(),
            submitted: AtomicBool::new(false),
        }
    }

    /// The tools the server lists to the agent now.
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

    pub fn start(&self, after: i64) {
        self.calls.lock().unwrap().clear();
        self.submitted.store(false, Ordering::Release);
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
            || meta["antigravity.google/root_conversation_id"] != ready.native.as_str()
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
                let matched = structured::calls(&row).any(|call| {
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
                    self.calls.lock().unwrap().insert(
                        id.to_owned(),
                        Call {
                            model: at,
                            result: idx,
                            order: structured::order(&row, id)?,
                        },
                    );
                    return Some(id.to_owned());
                }
            }
        }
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
        let call = calls.get(id).ok_or(Unkeyed::NotFound)?;
        Ok(format!("{}/{}", history::mid(call.model), id))
    }

    async fn result_stored(&self, key: &str) -> Result<bool, ()> {
        let gate = self.0.upgrade().ok_or(())?;
        let (_, id) = key.split_once('/').ok_or(())?;
        let result = gate.calls.lock().unwrap().get(id).ok_or(())?.result;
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
        let (mid, id) = key.split_once('/')?;
        let gate = self.0.upgrade()?;
        let calls = gate.calls.lock().unwrap();
        let call = calls.get(id)?;
        // A later model step may reuse the provider's id. Never bind its
        // result to an earlier step, even within the same turn.
        (history::index(mid) == Some(call.model)).then(|| crate::runner::ResultJoin {
            call_key: key.to_owned(),
            mid: history::mid(call.result),
            part: "0".into(),
        })
    }

    fn submit_order(&self, key: &str) -> Option<SubmitOrder> {
        let (mid, id) = key.split_once('/')?;
        let gate = self.0.upgrade()?;
        let calls = gate.calls.lock().unwrap();
        let call = calls.get(id)?;
        (gate.offers_submit.load(Ordering::Acquire) && history::index(mid) == Some(call.model))
            .then_some(call.order)
    }

    fn accepted_submit(&self, _key: &str) {
        if let Some(gate) = self.0.upgrade() {
            gate.submitted.store(true, Ordering::Release);
        }
    }
}

#[async_trait::async_trait]
impl PlanTools for Gate {
    async fn list(&self) -> Result<Vec<Value>, &'static str> {
        Ok(self.listing())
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
#[test]
fn a_reserved_result_matches_both_parts_of_the_dispatch_key() {
    let gate = Arc::new(Gate::new(Vec::new()));
    let keys = Keys(Arc::downgrade(&gate));
    gate.calls.lock().unwrap().insert(
        "c/1".into(),
        Call {
            model: 4,
            result: 7,
            order: SubmitOrder::Before,
        },
    );
    assert!(keys.result_slot("step-3/c/1").is_none());
    assert!(keys.result_slot("step-4/c").is_none());
    let slot = keys.result_slot("step-4/c/1").unwrap();
    assert_eq!(slot.call_key, "step-4/c/1");
    assert_eq!(slot.mid, "step-7");
    assert_eq!(slot.part, "0");
    gate.start(8);
    assert!(keys.result_slot("step-4/c/1").is_none());
}

/// Antigravity's agent takes the same MCP result as Claude Code, but no limit of its own
/// for failed results is known, so a failed result keeps the shared limits. Its note
/// starts its own line however the agent joins the result's text parts.
#[cfg(test)]
#[test]
fn antigravity_reads_the_cut_note_on_its_own_line() {
    use crate::claude_code::mcp::tests::cut_note::{joined, mcp_result};
    let kept = "x".repeat(51_200);
    for failed in [false, true] {
        let mut reply =
            serde_json::json!({"content": [{"type": "text", "text": format!("{kept}y")}]});
        if failed {
            reply["isError"] = serde_json::json!(true);
            reply["errorCode"] = serde_json::json!("tool_failed");
        }
        let (result, note) = mcp_result(reply, None);
        assert_eq!(joined(&result, ""), format!("{kept}\n{note}"), "{failed}");
        assert_eq!(result["isError"] == true, failed);
    }
}
