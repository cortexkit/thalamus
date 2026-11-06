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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// How long one `execute` or `wait` request waits for its call before answering
/// `{"pending": true}`, so the host asks again. A held call may run for many minutes
/// (until a person consents), and a single request held open that long is cut by the
/// host's own HTTP client: OpenCode 2's runtime (Bun) gives up on a fetch after 360 s,
/// and Node's (Pi's) after 300 s without a reply. Settable for tests.
static WAIT_SLICE_MS: AtomicU64 = AtomicU64::new(50_000);

/// How long a finished call's answer waits for the host to collect it, when the host
/// stopped asking (it was stopped or restarted), before it is dropped.
const UNCOLLECTED: Duration = Duration::from_secs(600);

#[cfg(test)]
pub(crate) fn set_wait_slice_for_test(slice: Duration) {
    WAIT_SLICE_MS.store(slice.as_millis() as u64, Ordering::Relaxed);
}

/// What a host asks of a plan tool call.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ToolOp {
    /// Start the call, and wait for it up to one slice.
    Execute,
    /// Wait again, up to one slice, for a call an earlier request left pending.
    Wait,
    /// Stop the call.
    Cancel,
}

/// Calls running in the module, by native session id and call key, each with the
/// answer it settles to.
type Running = Arc<Mutex<BTreeMap<(String, String), tokio::sync::watch::Receiver<Option<Value>>>>>;

pub(crate) struct HeadTools {
    runner: Arc<Runner>,
    transport: Arc<Transport>,
    ledger: SharedLedger,
    /// Each session's lane, by native session id.
    lanes: Mutex<BTreeMap<String, Arc<Lane>>>,
    running: Running,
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
            running: Arc::default(),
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

    /// One plan tool call: started, waited on again, or stopped. The runner's committed
    /// lifetime is read first, so an ended session never reaches its provider, and a tool
    /// dropped by a plan change the session's owner sent, accepted but not yet in effect,
    /// is refused. Provider notices go to `target`.
    ///
    /// The call runs in the module apart from the request that started it. Each `execute`
    /// or `wait` request answers within one slice ([`WAIT_SLICE_MS`]): the call's answer
    /// when it has settled, or `{"pending": true}`, and the host then asks again with
    /// `wait`. No request stays open longer than a slice, however long the call is held.
    pub(crate) async fn call(
        &self,
        target: NoticeTarget,
        reference: &str,
        session: &str,
        op: ToolOp,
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
        let running_key = (session.to_owned(), key.to_owned());
        match op {
            ToolOp::Cancel => {
                // The host stopped waiting for the call, so no result of it follows.
                self.runner.plan_call_cancelled(reference, key);
                let lane = self.lane(reference, session).await?;
                // The lane knows a running call by its key.
                lane.cancel(key).await;
                return Ok(json!({"accepted": true}));
            }
            ToolOp::Wait => {
                let answer = self.running.lock().unwrap().get(&running_key).cloned();
                return match answer {
                    Some(answer) => Ok(self.settle(running_key, answer).await),
                    None => Ok(json!({"accepted": false, "reason": "unknown_call"})),
                };
            }
            ToolOp::Execute => {}
        }
        // The call's key is claimed before anything below waits. A repeated `execute` of the
        // same call (the host asking again after its first request timed out) that arrives
        // while this one still freezes the lane or reads the session then finds the key and
        // waits on this call's answer, instead of running the call a second time.
        let (settled, answer) = tokio::sync::watch::channel(None);
        let already = {
            let mut running = self.running.lock().unwrap();
            match running.get(&running_key) {
                Some(already) => Some(already.clone()),
                None => {
                    running.insert(running_key.clone(), answer.clone());
                    None
                }
            }
        };
        if let Some(already) = already {
            return Ok(self.settle(running_key, already).await);
        }
        let (lane, tool, handle) = match self.admit(reference, session, value).await {
            Ok(Admitted::Run { lane, tool, handle }) => (lane, tool, handle),
            Ok(Admitted::Answer(reply)) => {
                self.unclaim(&running_key, &settled, &answer, reply.clone());
                return Ok(reply);
            }
            Err(reason) => {
                self.unclaim(
                    &running_key,
                    &settled,
                    &answer,
                    json!({"accepted": false, "reason": reason}),
                );
                return Err(reason);
            }
        };
        let transport = self.transport.clone();
        let running = self.running.clone();
        let runner = self.runner.clone();
        let reference = reference.to_owned();
        let (call, key, args) = (call.to_owned(), key.to_owned(), value["args"].clone());
        let forget = running_key.clone();
        // From here the call is out, and the session's next model request carries its
        // result, which decides how a queued send may go out (`runner::dispatched_calls`).
        runner.plan_call_dispatched(&reference, &key);
        tokio::spawn(async move {
            let dispatch = |module: &str, pin: &str| {
                transport
                    .record_call_dispatch(&reference, &key, module, pin)
                    .map_err(|_| ())
            };
            let outcome = lane
                .execute_identified(
                    target,
                    handle,
                    &tool,
                    CallIdentity {
                        tool_call_id: &call,
                        call_key: &key,
                        record: Some(&dispatch),
                    },
                    args,
                )
                .await;
            if matches!(outcome, Outcome::Cancelled) {
                runner.plan_call_cancelled(&reference, &key);
            }
            let _ = settled.send(Some(json!({"result": outcome})));
            // The host collects the answer with its next request; one it never asks for
            // again is dropped after a while, unless the key now names a newer call.
            tokio::time::sleep(UNCOLLECTED).await;
            let mut running = running.lock().unwrap();
            if running
                .get(&forget)
                .is_some_and(|current| current.same_channel(&settled.subscribe()))
            {
                running.remove(&forget);
            }
        });
        Ok(self.settle(running_key, answer).await)
    }

    /// Wait up to one slice for a running call's answer: the answer, collected and
    /// forgotten, or `{"pending": true}`.
    async fn settle(
        &self,
        running_key: (String, String),
        mut answer: tokio::sync::watch::Receiver<Option<Value>>,
    ) -> Value {
        let slice = Duration::from_millis(WAIT_SLICE_MS.load(Ordering::Relaxed));
        let settled = match tokio::time::timeout(slice, answer.wait_for(Option::is_some)).await {
            Err(_) => return json!({"pending": true}),
            Ok(Ok(value)) => value.clone().unwrap_or(Value::Null),
            // The call's task ended without an answer (it panicked): the call failed.
            Ok(Err(_)) => json!({"result": Outcome::Cancelled}),
        };
        let mut running = self.running.lock().unwrap();
        if running
            .get(&running_key)
            .is_some_and(|current| current.same_channel(&answer))
        {
            running.remove(&running_key);
        }
        settled
    }

    /// The checks before a call starts: its lane, its tool and arguments, and a session
    /// still served whose pending plan still offers the tool. Answers what the call runs
    /// with, or the answer it gets instead.
    async fn admit(
        &self,
        reference: &str,
        session: &str,
        value: &Value,
    ) -> Result<Admitted, &'static str> {
        let lane = self.lane(reference, session).await?;
        let tool = value["tool"]
            .as_str()
            .filter(|tool| !tool.is_empty() && tool.len() <= 256)
            .ok_or("invalid_request")?
            .to_owned();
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
        let (withheld, removed) = self
            .transport
            .lifetime(reference)
            .map_err(|_| "shim_unavailable")?
            .map(|lifetime| (lifetime.withheld, lifetime.removed))
            .unwrap_or_default();
        // A tool a pending `notes_until_rebuild` change removes is still offered until the
        // change applies, so the prompt cache holds; its calls are refused from acceptance
        // on with the contract's removal sentence, which the model reads as the call's
        // error (`plan_notes`).
        if removed.contains(&tool) {
            return Ok(Admitted::Answer(json!({"accepted": false,
                "reason": cortexkit_role_llm_runner::plan_notes::tool_removal(&tool)})));
        }
        if withheld.contains(&tool) {
            return Ok(Admitted::Answer(json!({"result": Outcome::ProviderError {
                code: "tool_not_selected".into(),
                message: "the session's pending plan no longer offers this tool".into(),
                detail: Value::Null,
            }})));
        }
        let handle = record.host.clone().ok_or("session_missing")?;
        Ok(Admitted::Run { lane, tool, handle })
    }

    /// Release the key a call claimed but never started. A request that came for the call
    /// meanwhile, waiting on `answer`, gets `reply`, the answer the starting request got;
    /// the key is then free for the host to try the call again.
    fn unclaim(
        &self,
        running_key: &(String, String),
        settled: &tokio::sync::watch::Sender<Option<Value>>,
        answer: &tokio::sync::watch::Receiver<Option<Value>>,
        reply: Value,
    ) {
        let _ = settled.send(Some(reply));
        let mut running = self.running.lock().unwrap();
        if running
            .get(running_key)
            .is_some_and(|current| current.same_channel(answer))
        {
            running.remove(running_key);
        }
    }
}

/// What [`HeadTools::admit`] found a call may do.
enum Admitted {
    /// Run `tool` in `lane`, for the session the host knows by `handle`.
    Run {
        lane: Arc<Lane>,
        tool: String,
        handle: thalamus_harness::contract::SessionHandle,
    },
    /// Don't run it: the host is answered this.
    Answer(Value),
}

#[cfg(test)]
mod tests;
