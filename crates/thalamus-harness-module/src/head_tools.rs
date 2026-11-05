//! Plan tool calls from a host plugin that runs a session's tools in the module: the Pi
//! extension in a person's own Pi process, and the plugin in the module's OpenCode 2
//! server. Each session's tools are frozen
//! from the plan its runner record holds, on first use, and run through the provider that
//! serves them, under the session's scope.
use crate::bridge::shim_v4::Transport;
use crate::management::SharedLedger;
use crate::native_tools::{CallIdentity, Lane, NoticeTarget, Outcome};
use crate::runner::Runner;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

pub(crate) struct HeadTools {
    runner: Arc<Runner>,
    transport: Arc<Transport>,
    ledger: SharedLedger,
    /// Each session's lane, by native session id.
    lanes: Mutex<BTreeMap<String, Arc<Lane>>>,
}

impl HeadTools {
    pub(crate) fn new(
        runner: Arc<Runner>,
        transport: Arc<Transport>,
        ledger: SharedLedger,
    ) -> Self {
        Self {
            runner,
            transport,
            ledger,
            lanes: Mutex::new(BTreeMap::new()),
        }
    }

    /// Forget `session`'s lane, so its next call freezes it again from the plan in effect:
    /// after a verified plan change, new tools run and dropped ones don't.
    pub(crate) fn forget(&self, session: &str) {
        self.lanes.lock().unwrap().remove(session);
    }

    /// The session's tool lane, frozen on first use from the plan its record holds.
    async fn lane(&self, reference: &str, session: &str) -> Result<Arc<Lane>, &'static str> {
        if let Some(lane) = self.lanes.lock().unwrap().get(session) {
            return Ok(lane.clone());
        }
        let record = self
            .runner
            .session(reference)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?;
        let provider = self.runner.plan_provider().ok_or("lane_disabled")?;
        let scope = record.launch.scope.clone().ok_or("lane_disabled")?;
        let lane = Lane::freeze(
            provider,
            self.ledger.clone(),
            scope,
            &record.launch.selections,
            Some(record.session_bind()),
        )
        .await
        .map_err(|_| "tool_catalog_unavailable")?;
        Ok(self
            .lanes
            .lock()
            .unwrap()
            .entry(session.into())
            .or_insert(lane)
            .clone())
    }

    /// One plan tool call, or its cancellation. The runner's committed lifetime is read
    /// first, so an ended session never reaches its provider, and a tool dropped by a plan
    /// change the session's owner sent, accepted but not yet in effect, is refused.
    /// Provider notices go to `target`.
    pub(crate) async fn call(
        &self,
        target: NoticeTarget,
        reference: &str,
        session: &str,
        cancel: bool,
        value: &Value,
    ) -> Result<Value, &'static str> {
        let well_formed =
            |id: &&str| !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control);
        let call = value["call_id"]
            .as_str()
            .filter(well_formed)
            .ok_or("invalid_request")?;
        // The call's durable key, when the host names it apart from the model's call id
        // (OpenCode 2, where a model may reuse a call id); otherwise the call id itself.
        let key = match value.get("call_key") {
            None | Some(Value::Null) => call,
            Some(key) => key.as_str().filter(well_formed).ok_or("invalid_request")?,
        };
        let lane = self.lane(reference, session).await?;
        if cancel {
            lane.cancel(call).await;
            return Ok(json!({"accepted": true}));
        }
        let tool = value["tool"]
            .as_str()
            .filter(|tool| !tool.is_empty() && tool.len() <= 256)
            .ok_or("invalid_request")?;
        if !value["args"].is_object() {
            return Err("invalid_request");
        }
        let record = self
            .runner
            .session(reference)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?;
        if record.ended_reason.is_some() || record.expired_at.is_some() {
            return Err("session_not_served");
        }
        let withheld = self
            .transport
            .lifetime(reference)
            .map_err(|_| "shim_unavailable")?
            .map(|lifetime| lifetime.withheld)
            .unwrap_or_default();
        if withheld.iter().any(|withheld| withheld == tool) {
            return Ok(json!({"result": Outcome::ProviderError {
                code: "tool_not_selected".into(),
                message: "the session's pending plan no longer offers this tool".into(),
                detail: Value::Null,
            }}));
        }
        let handle = record.host.clone().ok_or("session_missing")?;
        let dispatch = |module: &str, pin: &str| {
            self.transport
                .record_call_dispatch(reference, key, module, pin)
                .map_err(|_| ())
        };
        let outcome = lane
            .execute_identified(
                target,
                handle,
                tool,
                CallIdentity {
                    tool_call_id: call,
                    call_key: key,
                    record: Some(&dispatch),
                },
                value["args"].clone(),
            )
            .await;
        Ok(json!({"result": outcome}))
    }
}
