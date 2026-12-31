//! A hosted session's plan tools from the module itself: listed from the plan its runner
//! record holds, and run in the module's tool lane, as the OpenCode 2 plugin's and the Pi
//! extension's plan tool calls are (`crate::head_tools`).
//!
//! Each call is known by its key, `<provider message id>/<tool_use id>`: the response
//! that made the call, and the model's id for it, which a later response may use again.
//! Claude Code names a call only by its `tool_use` id, so the key comes from the session's
//! [`CallKeys`]. A keyed call is recorded before its provider sees it, and its outcome
//! before Claude Code is answered (`runner::store::tool_call_records`): a repeat of the
//! key, after a dropped connection, a relaunch or a module restart, is answered from the
//! record, and a call that may not run twice never does.
use super::{CallKey, CallStep, PlanTools};
use crate::head_tools::{HeadTools, ToolOp};
use crate::runner::structured::SubmitOrder;
use crate::runner::{host::Host, Runner};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

// Crate split compatibility: use the runner codec when Claude Code is a crate.
pub use crate::runner::store::entry_codec::anthropic_formats::{AMBIGUOUS, NOT_FOUND};

/// What a call with no record is refused with when Claude Code already stored its result:
/// the call ran before (before its session's calls were recorded, or so long ago that its
/// record is gone). It is the answer the keyed path gives a call whose record keeps only
/// that it ran.
pub const NO_LONGER_HELD: &str = "result_no_longer_held";

/// What a call is refused with when the session file can't be read to tell whether the
/// call already ran.
const UNREADABLE: &str = "transcript_unreadable";

/// Why a call's `tool_use` id gives no key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unkeyed {
    /// Two responses made a `tool_use` with the id.
    Ambiguous,
    /// No response holds the id.
    NotFound,
}

/// Where a session's calls get their keys from: which response made each `tool_use` id,
/// and whether Claude Code stored a call's result.
#[async_trait::async_trait]
pub trait CallKeys: Send + Sync {
    /// The key of the call the model names `tool_use`.
    async fn key(&self, tool_use: &str) -> Result<String, Unkeyed>;
    /// Whether Claude Code's session file holds the result of the call `key` names; an
    /// error when the file can't be read.
    async fn result_stored(&self, key: &str) -> Result<bool, ()>;
    /// A journal entry reserved for this exact call before dispatch, on hosts
    /// that already know the result's location. Never taken from tool input.
    fn result_slot(&self, _key: &str) -> Option<crate::runner::ResultJoin> {
        None
    }
    /// The tools the session's host has its process list in place of the plan in
    /// effect's, while it puts a plan change's tools on that process; `None` otherwise.
    fn listing(&self) -> Option<Vec<Value>> {
        None
    }
    /// Which model step of the session's running run made the call `key` names, as the
    /// gateway numbered the run's responses; `None` for a response it didn't number (one of
    /// an earlier run, or seen before a module restart).
    fn step_of(&self, _key: &str) -> Option<u64> {
        None
    }
    fn submit_order(&self, _key: &str) -> Option<SubmitOrder> {
        None
    }
    fn accepted_submit(&self, _key: &str) {}
    /// The call `key` names, which has no record yet, is about to run.
    fn dispatched(&self, _key: &str) {}
    /// The gate refused the call `key` names unrun, answering it `content`, because the
    /// run's last allowed step made it (`stop_when.max_steps`).
    fn refused_at_step_limit(&self, _key: &str, _content: &Value) {}
}

/// The module's tool lane for the Claude Code sessions one server serves.
pub struct ModuleLane {
    runner: Arc<Runner>,
    tools: Arc<HeadTools>,
    /// The plan each Claude Code session's lane was last handed for, by Claude Code's
    /// session id: an identity of the tools its process was started with.
    plans: Mutex<HashMap<String, String>>,
}

impl ModuleLane {
    /// The lane of `runner`'s sessions; `ledger` is the host's, which records each call's
    /// provider so the provider's notices for the session are accepted. Calls of the
    /// runner's Claude Code sessions that an earlier run of the module sent and never got
    /// an outcome for are dealt with at once ([`Self::with_host`]).
    pub fn new(runner: Arc<Runner>, ledger: crate::management::SharedLedger) -> Arc<Self> {
        let host = runner.host_of_harness(crate::claude_code::HARNESS);
        Self::with_host(runner, ledger, host)
    }

    /// [`Self::new`], for the sessions `host` runs. A call of those sessions that an
    /// earlier run of the module sent and never got an outcome for is dealt with when
    /// this lane is made: one its provider holds is waited on for its late result, and a
    /// read-only one whose answer was lost is sent again; any other is answered later that
    /// it may have run. `crate::head_tools` does this for every host whose calls are
    /// keyed, each for its own sessions only.
    pub fn with_host(
        runner: Arc<Runner>,
        ledger: crate::management::SharedLedger,
        host: Option<Arc<dyn Host>>,
    ) -> Arc<Self> {
        let transport = Arc::new(crate::bridge::shim_v4::Transport::default());
        transport.set_ingest(runner.clone());
        Arc::new(Self {
            tools: HeadTools::new(runner.clone(), transport, ledger, host),
            runner,
            plans: Mutex::new(HashMap::new()),
        })
    }

    /// The plan tools of the session the runner knows as `reference`, which Claude Code
    /// calls `session`, hosted by `host`, for a process started with the tools `plan`
    /// identifies, its calls keyed by `keys`. A provider's notices for the session go to
    /// `host`, as deliveries.
    ///
    /// The module's tool lane keeps what it learned of a session's tools at its first
    /// call. It is kept only while the session's process runs on the same plan: one
    /// started on another plan, or on a plan this lane wasn't told of (the same Claude
    /// Code session registered again), gets a lane of its own plan, so its new tools run
    /// and dropped ones don't.
    pub fn session(
        self: &Arc<Self>,
        reference: &str,
        session: &str,
        host: Arc<dyn Host>,
        plan: &str,
        keys: Arc<dyn CallKeys>,
    ) -> Arc<dyn PlanTools> {
        self.register_plan(session, plan);
        Arc::new(SessionLane {
            lane: self.clone(),
            reference: reference.to_owned(),
            session: session.to_owned(),
            host,
            keys,
        })
    }

    /// Claude Code's `session` now lists the tools `plan` identifies: a lane frozen on
    /// other tools is forgotten, so its next call runs on the plan's tools as the record
    /// then holds them.
    pub fn register_plan(&self, session: &str, plan: &str) {
        let previous = self
            .plans
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session.to_owned(), plan.to_owned());
        if previous.as_deref() != Some(plan) {
            self.plan_changed(session);
        }
    }

    /// The session's plan changed and the change is in effect: its next call runs on the
    /// new plan's tools.
    pub fn plan_changed(&self, session: &str) {
        self.tools.forget(session);
    }

    /// The host no longer hosts `session`, which the runner knows as `reference`: the
    /// plan its lane was handed for is forgotten, so whatever registers it next starts on
    /// a lane of its own plan, and its calls still out are stopped
    /// ([`Self::stop_calls`]), since no answer can reach a process that is gone.
    pub fn ended(self: &Arc<Self>, reference: &str, session: &str) {
        self.plans
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session);
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let lane = self.clone();
        let reference = reference.to_owned();
        tokio::spawn(async move { lane.stop_calls(&reference).await });
    }

    /// Stop every call of the session the runner knows as `reference` that is still out,
    /// as a cancel of its run or an interrupting send asks. A call this instance of the
    /// module sent is stopped in the lane it runs in, and its outcome recorded (or, for a
    /// call its provider held, the provider's answer to its withdrawal). The route of one
    /// that an earlier instance sent is gone, so it is never claimed stopped: it is
    /// answered from now on that it may have run, and a late result that still comes for
    /// it settles it. Its provider is still asked to withdraw it.
    pub async fn stop_calls(&self, reference: &str) {
        let open = match self.runner.open_tool_calls_of(reference) {
            Ok(open) => open,
            Err(error) => {
                tracing::warn!(target: "claude_code", session = %reference, %error,
                    "the session's open tool calls couldn't be read, so none was stopped");
                return;
            }
        };
        if open.is_empty() {
            return;
        }
        // The lane knows a running call by the session's id on its host, as the runner
        // records it.
        let native = match self.runner.session(reference) {
            Ok(Some(record)) => record.host.map(|host| host.native_id.0),
            _ => None,
        };
        for record in open {
            if record.incarnation != self.tools.incarnation() {
                if let Err(error) = self.runner.tool_call_unknown(
                    reference,
                    &record.call_key,
                    &record.incarnation,
                    record.dispatches,
                ) {
                    tracing::warn!(target: "claude_code", session = %reference, key = %record.call_key, %error,
                        "an earlier instance's call couldn't be marked as possibly run");
                }
                let (tools, reference) = (self.tools.clone(), reference.to_owned());
                let named = serde_json::json!({"call_key": record.call_key});
                let stop = tools.who_stops(&reference, &named);
                tokio::spawn(async move {
                    tools
                        .withdraw_inherited_call(&reference, record, stop)
                        .await;
                });
                continue;
            }
            let Some(native) = &native else {
                continue;
            };
            let call = json!({"call_id": record.tool_call_id, "call_key": record.call_key});
            if let Err(reason) = self
                .tools
                .call(
                    self.tools.notice_target(reference),
                    reference,
                    native,
                    ToolOp::Cancel,
                    &call,
                )
                .await
            {
                tracing::warn!(target: "claude_code", session = %reference, key = %record.call_key, %reason,
                    "a call couldn't be stopped");
            }
        }
    }
}

struct SessionLane {
    lane: Arc<ModuleLane>,
    reference: String,
    session: String,
    host: Arc<dyn Host>,
    keys: Arc<dyn CallKeys>,
}

#[async_trait::async_trait]
impl PlanTools for SessionLane {
    fn mid_run_removal_reason(&self, name: &str) -> Result<Option<String>, &'static str> {
        self.lane
            .runner
            .mid_run_removal_reason(&self.reference, name)
            .map_err(|_| "shim_unavailable")
    }

    async fn list(&self) -> Result<Vec<Value>, &'static str> {
        // The tools the host has the process list while it puts a change on it.
        let listing = match self.keys.listing() {
            Some(listing) => listing,
            // The host confirms plan changes between runs before they go in effect.
            None => self
                .lane
                .runner
                .surface_in_effect(&self.reference)
                .await
                .map_err(|_| "shim_unavailable")?["tools"]
                .as_array()
                .cloned()
                .unwrap_or_default(),
        };
        #[cfg(test)]
        let mut listing = listing;
        #[cfg(test)]
        if super::READ_ONLY_LISTINGS
            .lock()
            .unwrap()
            .contains(&self.reference)
        {
            for tool in &mut listing {
                tool["test_read_only"] = json!(true);
            }
        }
        Ok(listing)
    }

    async fn structured(&self, call: &Value) -> Result<Option<Value>, &'static str> {
        let Some(key) = call["call_key"].as_str() else {
            return Ok(None);
        };
        let Some(order) = self.keys.submit_order(key) else {
            return Ok(None);
        };
        let answer = self
            .lane
            .runner
            .structured_tool_call_ordered(&self.reference, call, Some(order))
            .await?;
        if order == SubmitOrder::Counted
            && answer
                .as_ref()
                .is_some_and(|reply| reply["result"]["outcome"] == "completed")
        {
            self.keys.accepted_submit(key);
        }
        Ok(answer)
    }

    async fn key(&self, tool_use: &str) -> Result<CallKey, &'static str> {
        let key = self
            .keys
            .key(tool_use)
            .await
            .map_err(|unkeyed| match unkeyed {
                Unkeyed::Ambiguous => AMBIGUOUS,
                Unkeyed::NotFound => NOT_FOUND,
            })?;
        let recorded = self
            .lane
            .runner
            .tool_call_record(&self.reference, &key)
            .map_err(|_| "shim_unavailable")?
            .is_some();
        // A call with no record whose result Claude Code already stored ran before: it
        // is never sent again.
        if !recorded
            && self
                .keys
                .result_stored(&key)
                .await
                .map_err(|()| UNREADABLE)?
        {
            return Err(NO_LONGER_HELD);
        }
        Ok(CallKey {
            key: Some(key),
            recorded,
        })
    }

    fn check_new_dispatch(&self, key: &str) -> Result<(), &'static str> {
        use crate::opencode2::endpoint::NOT_EXECUTED_AT_STEP_LIMIT;
        // On the run's last allowed step a structured answer may still be submitted, but
        // no new provider call may start. The step count comes from the gateway, which
        // counts each request as it forwards it; the stored step record lands later, too
        // late to stop a call the same response asks for.
        let limits = self
            .lane
            .runner
            .run_limits(&self.reference)
            .map_err(|_| "shim_unavailable")?;
        if let (Some(max), Some(step)) = (limits.max_steps, self.keys.step_of(key)) {
            if step >= max {
                let refusal = super::reply::refusal(NOT_EXECUTED_AT_STEP_LIMIT);
                self.keys.refused_at_step_limit(key, &refusal["content"]);
                return Err(NOT_EXECUTED_AT_STEP_LIMIT);
            }
        }
        Ok(())
    }

    fn dispatched(&self, key: &str) {
        self.keys.dispatched(key);
    }

    fn check_time(&self, call: &Value) -> std::time::Duration {
        let key = call["call_key"].as_str().unwrap_or_default();
        self.lane.tools.check_time(&self.reference, key)
    }

    async fn step(&self, step: CallStep, call: &Value) -> Result<Value, &'static str> {
        // A provider's notices reach the session through its host key, which can change when
        // the session is relaunched, so the key is read for each call.
        let key = self
            .lane
            .runner
            .session(&self.reference)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?
            .key;
        self.lane
            .tools
            .call_after_structured_gate(
                crate::native_tools::NoticeTarget::Host(self.host.clone(), key),
                &self.reference,
                &self.session,
                match step {
                    CallStep::Start => ToolOp::Execute,
                    CallStep::Wait => ToolOp::Wait,
                    CallStep::Stop => ToolOp::Cancel,
                },
                call,
                call["call_key"]
                    .as_str()
                    .and_then(|key| self.keys.result_slot(key)),
            )
            .await
    }
}
