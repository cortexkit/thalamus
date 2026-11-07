//! A hosted session's plan tools from the module itself: listed from the plan its runner
//! record holds, and run in the module's tool lane, as the OpenCode 2 plugin's and the Pi
//! extension's plan tool calls are (`crate::head_tools`).
use super::{CallStep, PlanTools};
use crate::head_tools::{HeadTools, ToolOp};
use crate::runner::{host::Host, Runner};
use serde_json::Value;
use std::sync::Arc;

/// The module's tool lane for the Claude Code sessions one server serves.
pub struct ModuleLane {
    runner: Arc<Runner>,
    tools: Arc<HeadTools>,
}

impl ModuleLane {
    /// The lane of `runner`'s sessions; `ledger` is the host's, which records each call's
    /// provider so the provider's notices for the session are accepted.
    pub fn new(runner: Arc<Runner>, ledger: crate::management::SharedLedger) -> Arc<Self> {
        let transport = Arc::new(crate::bridge::shim_v4::Transport::default());
        transport.set_ingest(runner.clone());
        Arc::new(Self {
            // Claude Code names its calls only by their call ids, so they are tracked in memory
            // rather than written to durable call records.
            tools: HeadTools::new(runner.clone(), transport, ledger, None),
            runner,
        })
    }

    /// The plan tools of the session the runner knows as `reference`, which Claude Code
    /// calls `session`, hosted by `host`. A provider's notices for the session go to
    /// `host`, as deliveries.
    pub fn session(
        self: &Arc<Self>,
        reference: &str,
        session: &str,
        host: Arc<dyn Host>,
    ) -> Arc<dyn PlanTools> {
        Arc::new(SessionLane {
            lane: self.clone(),
            reference: reference.to_owned(),
            session: session.to_owned(),
            host,
        })
    }

    /// The session's plan changed and the change is in effect: its next call runs on the
    /// new plan's tools.
    pub fn plan_changed(&self, session: &str) {
        self.tools.forget(session);
    }
}

struct SessionLane {
    lane: Arc<ModuleLane>,
    reference: String,
    session: String,
    host: Arc<dyn Host>,
}

#[async_trait::async_trait]
impl PlanTools for SessionLane {
    async fn list(&self) -> Result<Vec<Value>, &'static str> {
        // The plan's tools in effect: a change applies only once it is in effect, which
        // the host confirms between runs.
        let surface = self
            .lane
            .runner
            .surface_in_effect(&self.reference)
            .await
            .map_err(|_| "shim_unavailable")?;
        Ok(surface["tools"].as_array().cloned().unwrap_or_default())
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
            .call(
                crate::native_tools::NoticeTarget::Host(self.host.clone(), key),
                &self.reference,
                &self.session,
                match step {
                    CallStep::Start => ToolOp::Execute,
                    CallStep::Wait => ToolOp::Wait,
                    CallStep::Stop => ToolOp::Cancel,
                },
                call,
            )
            .await
    }
}
