use super::history::{self, Journal};
use crate::claude_code::mcp::{self, CallKey, CallKeys, CallStep, PlanTools, Unkeyed};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

pub(super) struct Gate {
    pub listing: Vec<Value>,
    pub ready: OnceLock<Ready>,
    pub floor: AtomicI64,
    calls: Mutex<HashMap<String, (i64, i64)>>,
}

pub(super) struct Ready {
    pub native: String,
    pub journal: Arc<Journal>,
    pub lane: Arc<dyn PlanTools>,
}

impl Gate {
    pub fn new(listing: Vec<Value>) -> Self {
        Self {
            listing,
            ready: OnceLock::new(),
            floor: AtomicI64::new(i64::MAX),
            calls: Mutex::default(),
        }
    }

    pub fn start(&self, after: i64) {
        self.calls.lock().unwrap().clear();
        self.floor.store(after, Ordering::Release);
    }

    pub fn end(&self) {
        self.floor.store(i64::MAX, Ordering::Release);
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
            || row["toolName"].as_str()?.strip_prefix("mcp_thalamus_") != Some(name)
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
                let matched = row["parts"].as_array().into_iter().flatten().any(|part| {
                    let call = &part["functionCall"];
                    if call["id"] != id
                        || call["name"]
                            .as_str()
                            .and_then(|n| n.strip_prefix("mcp_thalamus_"))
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
                    self.calls.lock().unwrap().insert(id.to_owned(), (at, idx));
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
        let mut calls = gate.calls.lock().unwrap();
        let (model, _) = calls.get_mut(id).ok_or(Unkeyed::NotFound)?;
        Ok(format!("{}/{}", history::mid(*model), id))
    }

    async fn result_stored(&self, key: &str) -> Result<bool, ()> {
        let gate = self.0.upgrade().ok_or(())?;
        let (_, id) = key.split_once('/').ok_or(())?;
        let (_, result) = gate.calls.lock().unwrap().get(id).copied().ok_or(())?;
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
}

#[async_trait::async_trait]
impl PlanTools for Gate {
    async fn list(&self) -> Result<Vec<Value>, &'static str> {
        Ok(self.listing.clone())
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
