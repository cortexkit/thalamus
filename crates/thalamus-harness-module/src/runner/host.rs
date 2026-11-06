//! The host operations the runner drives, behind one trait so the runner's rules can be
//! tested against an in-memory host. [`Manager`](crate::opencode::Manager) implements it
//! with the existing private-host manager: launch through `open_managed` (bootstrap,
//! native tools, durable open records), delivery and interrupt through the receipt
//! ledger paths, and named-message reads for uncertain handoffs.
use crate::management::{Bootstrap, OpenModel, OpenParams, SessionScope};
use crate::native_tools::{Registration, Selection};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue, Value};
use thalamus_harness::{
    contract::*,
    ledger::{DeliveryRequest, Receipt},
    read_surface::{ReadError, Usage},
};

/// Everything one host launch needs. It is stored with the session so a module restart
/// can relaunch the same native session with the same frozen settings.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Launch {
    #[serde(default)]
    pub session_ref: String,
    pub project_root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<OpenModel>,
    /// The model variant every prompt carries (OpenCode's `variant` prompt input).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    #[serde(default)]
    pub bootstrap: crate::runner::Shared<Bootstrap>,
    #[serde(default)]
    pub selections: crate::runner::Shared<Vec<Selection>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<SessionScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_id: Option<NativeSessionId>,
    /// The manager's open idempotency key: a retried launch after a crash replays the
    /// recorded open instead of starting a second host.
    pub open_id: uuid::Uuid,
    /// The session's first send, the one that admitted it, asked for no tools
    /// (`tools: []`). The OpenCode session is then created with every tool denied, so
    /// the model is offered none.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub no_tools: bool,
    /// The runner's own `submit_result` definition, for a session admitted with
    /// `structured_output` in `submit_tool` mode. The host offers it from its first
    /// request, so every relaunch must offer it again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submit: Option<Value>,
    /// The agent core's stamp named when the session was admitted. A relaunch after a
    /// module restart or a plan change carries no route stamp, so its published session
    /// events take their `agent` header from here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Launched {
    pub session: SessionHandle,
    pub registrations: Vec<Registration>,
    /// The model the host runs this session's prompts with, when the host knows it:
    /// the launch's own model, or the host's configured default when the launch named
    /// none.
    pub model: Option<OpenModel>,
    /// Where the host keeps this session's messages, when it knows.
    pub content: Option<crate::runner::store::harness_content::ContentLocator>,
}

/// Which per-send run limits the host can enforce for a new run. A limit the host
/// cannot enforce is refused naming its member, never run without it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RunLimitSupport {
    pub no_tools: bool,
    pub max_output_tokens: bool,
    pub max_steps: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostState {
    Idle,
    Busy,
    /// The host is gone; nothing more will happen in it.
    Ended,
    /// The host is up but its status could not be read.
    Unknown,
}

/// How a host takes a steer for its running turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SteerHandoff {
    /// The runner reserves the steer's message ids up front; the host's plugin stages
    /// the steer and posts it at the next step boundary.
    Staged,
    /// The host names a message only when it stores it, so ids can't be reserved: the
    /// steer goes to the host as a delivery, which the host claims before handing it to
    /// the model loop and then reports where it landed.
    Delivered,
}

/// How a host's own turn ended, for a host that reports the end of a turn itself rather
/// than in the messages it stores.
#[derive(Clone, Debug, PartialEq)]
pub enum TurnEnding {
    /// The turn ran to its answer.
    Completed,
    /// The turn was stopped before its answer: an interrupt, or the host's process
    /// going away mid-turn.
    Interrupted,
    /// The turn ended with an error the host reported.
    Failed(Box<cortexkit_role_llm_runner::run::RunError>),
}

/// A host can't say yet whether it can select a model in a folder: it learns which
/// models it may select from something that isn't up at the moment, such as a Pi that
/// hasn't attached since the module started. A model check then gets a retryable
/// refusal, never "unsupported model", because asking again shortly gets the real answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModelsUnknown;
#[async_trait]
pub trait Host: Send + Sync {
    /// How this host takes a steer for its running turn.
    fn steer_handoff(&self) -> SteerHandoff {
        SteerHandoff::Staged
    }
    /// Whether this host reports a delivery as landed only once a model step has
    /// carried it. When it doesn't (OpenCode records a landing when the message is
    /// written, perhaps while a tool call is held), a landed steer is final only after
    /// a step reports carrying it.
    fn landing_proves_step(&self) -> bool {
        false
    }
    /// Whether this host installs a changed plan's tools and system text itself, in
    /// place, at the start of its next run, instead of being restarted on the new plan.
    /// Such a host asks for the surface each run must use (`run_start_surface`) and
    /// confirms an install only once it has read the result back (`confirm_surface`).
    fn reinstalls_in_place(&self) -> bool {
        false
    }
    /// Whether an interrupting send's prompt must reach this host after the interrupt,
    /// not before. A host that wakes its session when a prompt is posted, and whose
    /// interrupt takes every wake recorded before it as part of the turn it stops
    /// (OpenCode 2), would otherwise park that prompt with nothing left to start it.
    fn interrupts_before_delivery(&self) -> bool {
        false
    }
    /// Whether this host renders each step from a compaction view's render plan, so a
    /// session whose plan names a compaction provider can run on it
    /// (`cortexkit-role-compaction`).
    fn renders_compaction(&self) -> bool {
        false
    }
    /// Whether this host reports how each turn ended ([`Host::turn_ending`]). Only such a
    /// host is asked: asking means waiting on the host in the middle of an observation
    /// pass, without the session's lock, so a host whose stored messages always tell a
    /// run's end is never asked at all.
    fn reports_turn_endings(&self) -> bool {
        false
    }
    /// How the host's turn ended for a run whose deliveries are `deliveries` and whose
    /// newest prompt the runner holds is `latest_user`, for a host whose stored messages
    /// don't say how a step ended (an `anthropic-messages` body carries no finish reason)
    /// or don't hold the turn's error (OpenCode 2 records a turn it failed itself only on
    /// an `idle` row the runner never stores), but which reports the end of each turn
    /// itself. `None` while one of them is still waiting or running, and from a host whose
    /// messages tell the run's end.
    async fn turn_ending(
        &self,
        _key: &str,
        _session: &SessionId,
        _deliveries: &[DeliveryId],
        _latest_user: Option<&str>,
    ) -> Option<TurnEnding> {
        None
    }
    /// Whether this host answers how a turn ended from what it keeps in memory, with no
    /// I/O ([`Host::local_turn_ending`]). The runner then asks it while holding the
    /// session's lock, with no wait on the host and nothing to check again afterwards. A
    /// host whose answer needs I/O is asked through [`Host::turn_ending`] with the lock
    /// released, which costs a lock round trip and a recheck of the session per run on
    /// every observation pass.
    fn turn_endings_local(&self) -> bool {
        false
    }
    /// [`Host::turn_ending`]'s answer, from a host whose [`Host::turn_endings_local`] is
    /// true. It must not block: the session's lock is held while it runs.
    fn local_turn_ending(
        &self,
        _key: &str,
        _session: &SessionId,
        _deliveries: &[DeliveryId],
        _latest_user: Option<&str>,
    ) -> Option<TurnEnding> {
        None
    }
    /// Bring the runner up to date with what the host stored for the session since its
    /// last look, before an operation reads or writes it: new messages, and messages a
    /// person removed. A host that reports every change itself as it happens needs nothing
    /// here.
    async fn catch_up(&self, _key: &str, _session: &SessionId) -> Result<(), crate::Error> {
        Ok(())
    }
    /// Ask the host to write its own compaction marker for the session as message `id`,
    /// at the session's tail once it is idle (`cortexkit-role-compaction`). The host
    /// asks the runner for the marker's text when it writes it.
    async fn place_marker(
        &self,
        _key: &str,
        _session: &SessionId,
        _id: &str,
    ) -> Result<(), String> {
        Err("this host writes no compaction markers".into())
    }
    /// The ids of the compaction markers this host wrote at the runner's request, among
    /// `rows`, the session's transcript as [`Self::transcript`] (or the harness's store)
    /// gives it: a marker counts once it is there and finished.
    fn written_markers(&self, _rows: &[crate::runner::store::harness_content::Row]) -> Vec<String> {
        Vec::new()
    }
    /// A new id for a compaction marker the runner asks this host for, in the form the
    /// host recognises its marker by.
    fn marker_id(&self) -> String {
        uuid::Uuid::new_v4().to_string()
    }
    /// The session's finished messages on its active path, oldest first, as the host
    /// stores them: what the session's compaction entries are mapped from.
    async fn transcript(&self, _key: &str, _session: &SessionId) -> Result<Vec<Value>, ReadError> {
        Err(ReadError::Unsupported)
    }
    /// The session's finished messages after message `after` on its active path (all of
    /// them when `after` is `None`), oldest first: what a step maps when the session's
    /// window starts after `after`. `Ok(None)` when `after` isn't on the path any more.
    async fn transcript_after(
        &self,
        key: &str,
        session: &SessionId,
        after: Option<&str>,
    ) -> Result<Option<Vec<crate::runner::store::harness_content::Row>>, ReadError> {
        let rows = self.transcript(key, session).await?;
        Ok(
            crate::runner::store::harness_content::rows_after(&rows, after)
                .map(|rows| rows.into_iter().map(std::sync::Arc::new).collect()),
        )
    }
    async fn model_input(
        &self,
        _key: &str,
        _session: &SessionId,
        _model: &OpenModel,
    ) -> Result<cortexkit_role_llm_runner::read::HeadInput, crate::Error> {
        Ok(cortexkit_role_llm_runner::read::HeadInput::new("unknown"))
    }
    async fn held_calls(&self, _key: &str) -> Vec<cortexkit_role_llm_runner::run::HeldCall> {
        Vec::new()
    }
    /// The run limits this host enforces. None by default.
    fn run_limit_support(&self) -> RunLimitSupport {
        RunLimitSupport::default()
    }
    /// The newest prompt this host refused before its first model step: the user
    /// message it was given as, and the error the host reported. None by default.
    async fn refused_prompt(&self, _key: &str, _session: &SessionId) -> Option<(String, Value)> {
        None
    }
    /// The error the host recorded when it refused a prompt it was handed without ever
    /// storing it, once the prompt is withdrawn so it can't run later: `message` is the id
    /// the prompt was posted under, and `since` when it was handed over. None when the
    /// prompt was stored, may still be, or the host can't tell. A run whose prompt this
    /// answers for never starts, so it ends with the error.
    async fn refused_delivery(
        &self,
        _key: &str,
        _session: &SessionId,
        _message: &str,
        _since_ms: u64,
    ) -> Option<Value> {
        None
    }
    /// Make sure a prompt handed over as `message` and never stored can't run later. A host
    /// that holds handed prompts until it runs them (OpenCode 2 parks them in the session's
    /// inbox) withdraws it here. `Ok` once nothing of it is left to run; an error when the
    /// host couldn't be asked, so it may still run. A host that holds nothing it hasn't
    /// stored has nothing to withdraw.
    async fn withdraw_unstored(
        &self,
        _key: &str,
        _session: &SessionId,
        _message: &str,
    ) -> Result<(), crate::Error> {
        Ok(())
    }
    /// Move a live host to a newer epoch of its session's scope. Hosts that open no
    /// routes of their own under the scope ignore it.
    async fn rescope(&self, _key: &str, _session: &SessionId, _scope: &SessionScope) {}
    /// Whether this host can run a model of `provider`. A host that can't would refuse
    /// the prompt only after the send was admitted, so admission asks first.
    fn serves_provider(&self, _provider: &str) -> bool {
        true
    }
    /// The wire API this host would drive `model` with for a session in `directory`, or
    /// `None` when it can't select or serve that model there. Read without changing any
    /// session: a selected model is checked against it before it is accepted. Only a host
    /// whose harness declares `head_selection` is asked; others select no model.
    /// [`ModelsUnknown`] when the host can't say yet, because what it learns its models
    /// from isn't up at the moment.
    async fn model_route(
        &self,
        _model: &OpenModel,
        _directory: &str,
    ) -> Result<Option<String>, ModelsUnknown> {
        Ok(None)
    }
    /// The model the host has in use for the session now, when it keeps one on the
    /// session and can say; `None` otherwise. Read without changing anything.
    async fn current_model(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Option<thalamus_harness::ledger::RunModel> {
        None
    }
    /// A runner-decided stop supplied by the views engine, never a provider overflow.
    /// Hosts without views have no measured ceiling and must not invent one.
    async fn context_ceiling(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Option<cortexkit_role_llm_runner::errors::ContextCeilingDetail> {
        None
    }
    /// Launch (or relaunch, with `launch.native_id`) the private host. A refusal is the
    /// manager's `{"ok":false,...}` reply.
    async fn launch(
        &self,
        key: &str,
        launch: &Launch,
        stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value>;
    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError>;
    async fn prepare_ids(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError>;
    async fn interrupt(&self, key: &str, session: &SessionId) -> Result<(), InterruptError>;
    /// One native message, without reading the session's message list.
    async fn message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError>;
    /// The newest native messages, used only to recover an unfinished crash tail.
    async fn newest(&self, key: &str, session: &SessionId)
        -> Result<Vec<Box<RawValue>>, ReadError>;
    /// A bounded host page and whether another older row exists. No history is cached.
    async fn history_page(
        &self,
        _key: &str,
        _session: &SessionId,
        _before: Option<&str>,
        _limit: usize,
    ) -> Result<(Vec<Box<RawValue>>, bool), ReadError> {
        Err(ReadError::Unsupported)
    }
    /// Resolve a history anchor without loading its neighbours.
    async fn history_message(
        &self,
        _key: &str,
        _session: &SessionId,
        _mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        Err(ReadError::Unsupported)
    }
    async fn state(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<(HostState, Option<Usage>), ReadError>;
    /// Erase the session's private host history. True when it is gone.
    async fn delete(&self, key: &str, session: &SessionId) -> bool;
    /// Stop the private process and remove its inventory, retaining native history.
    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), crate::Error>;
    /// Store host messages verbatim in the host's own history: OpenCode's native
    /// compaction marker. A host without one refuses.
    async fn write_marker(
        &self,
        _key: &str,
        _session: &SessionId,
        _messages: &[Value],
    ) -> Result<(), crate::Error> {
        Err("native marker unsupported".into())
    }
    /// The context window and output limit the host resolved for `model`. `None` when
    /// the host knows no window for it.
    async fn model_limits(
        &self,
        _key: &str,
        _session: &SessionId,
        _model: &OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        Ok(None)
    }
}

fn open_params(launch: &Launch) -> OpenParams {
    OpenParams {
        project_root: launch.project_root.clone(),
        model: launch.model.clone(),
        native_id: launch.native_id.clone(),
        scope: launch.scope.clone(),
        native_tools: (*launch.selections).clone(),
        open_id: launch.open_id,
        bootstrap: Bootstrap {
            // Runner system text travels through the system transform, never an
            // instructions file.
            system: None,
            ..(*launch.bootstrap).clone()
        },
        model_variant: launch.variant.clone(),
        runner_session_ref: Some(launch.session_ref.clone()),
        no_tools: launch.no_tools,
        submit: launch.submit.clone(),
        agent: launch.agent.clone(),
    }
}

#[async_trait]
impl Host for crate::opencode::Manager {
    async fn model_input(
        &self,
        key: &str,
        session: &SessionId,
        model: &OpenModel,
    ) -> Result<cortexkit_role_llm_runner::read::HeadInput, crate::Error> {
        crate::opencode::Manager::model_input(self, key, session, model).await
    }
    async fn held_calls(&self, key: &str) -> Vec<cortexkit_role_llm_runner::run::HeldCall> {
        crate::opencode::Manager::held_calls(self, key).await
    }
    fn run_limit_support(&self) -> RunLimitSupport {
        crate::opencode::Manager::run_limit_support(self)
    }
    fn serves_provider(&self, provider: &str) -> bool {
        crate::opencode::Manager::serves_provider(self, provider)
    }
    async fn refused_prompt(&self, key: &str, session: &SessionId) -> Option<(String, Value)> {
        crate::opencode::Manager::refused_prompt(self, key, session).await
    }
    async fn rescope(&self, key: &str, session: &SessionId, scope: &SessionScope) {
        crate::opencode::Manager::rescope(self, key, session, scope).await
    }
    async fn launch(
        &self,
        key: &str,
        launch: &Launch,
        stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value> {
        let params = open_params(launch);
        let reply = self
            .open_managed(key, &params, stamp)
            .await
            .map_err(|_| json!({"ok":false,"error":"transport_unavailable"}))?;
        if reply["ok"] != true || reply.get("ended").is_some() {
            return Err(reply);
        }
        let session = serde_json::from_value(reply["session"].clone())
            .map_err(|_| json!({"ok":false,"error":"invalid_open_reply"}))?;
        let registrations =
            serde_json::from_value(reply["native_tools"].clone()).unwrap_or_default();
        let session: SessionHandle = session;
        // A host whose database can't be found yet still runs; its messages stay held
        // by the runner until a later launch records where they live.
        let content = self
            .content_locator(key, &session.id)
            .await
            .inspect_err(|error| tracing::warn!(target: "runner", %error, "the host's message store was not found"))
            .ok()
            .flatten();
        Ok(Launched {
            session,
            registrations,
            // The same selection `open_managed` made for this host: it wrote this model
            // into the host's private config and puts it on every OpenCode 1 prompt.
            model: self.effective_model(launch.model.as_ref()),
            content,
        })
    }
    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError> {
        crate::opencode::Manager::deliver(self, key, request).await
    }
    async fn prepare_ids(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        self.prepare_steer(key, request).await
    }
    async fn interrupt(&self, key: &str, session: &SessionId) -> Result<(), InterruptError> {
        crate::opencode::Manager::interrupt(self, key, session).await
    }
    async fn message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        self.raw_message(key, session, mid).await
    }
    async fn newest(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<Vec<Box<RawValue>>, ReadError> {
        self.raw_newest(key, session).await
    }
    async fn history_page(
        &self,
        key: &str,
        session: &SessionId,
        before: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<Box<RawValue>>, bool), ReadError> {
        crate::opencode::Manager::history_page(self, key, session, before, limit).await
    }
    async fn history_message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        crate::opencode::Manager::history_message(self, key, session, mid).await
    }
    async fn state(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<(HostState, Option<Usage>), ReadError> {
        let status = self.runner_state(key, session).await?;
        let state = match status {
            thalamus_harness_opencode::runner::SessionStatus::Idle => HostState::Idle,
            thalamus_harness_opencode::runner::SessionStatus::Busy => HostState::Busy,
            thalamus_harness_opencode::runner::SessionStatus::Closed => HostState::Ended,
            _ => HostState::Unknown,
        };
        Ok((state, None))
    }
    async fn delete(&self, key: &str, session: &SessionId) -> bool {
        crate::opencode::Manager::delete(self, key, session).await["ok"] == true
    }
    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        self.stop_host(key, session).await
    }
    async fn write_marker(
        &self,
        key: &str,
        session: &SessionId,
        messages: &[Value],
    ) -> Result<(), crate::Error> {
        self.store_host_messages(key, session, messages).await
    }
    async fn model_limits(
        &self,
        key: &str,
        session: &SessionId,
        model: &OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        crate::opencode::Manager::model_limits(self, key, session, model).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runner_system_is_not_materialized_as_host_instructions() {
        let launch = Launch {
            session_ref: "runner-binding".into(),
            project_root: "/project".into(),
            model: None,
            variant: None,
            bootstrap: Bootstrap {
                system: Some("Plan text".into()),
                ..Default::default()
            }
            .into(),
            selections: Default::default(),
            scope: None,
            native_id: None,
            open_id: uuid::Uuid::new_v4(),
            no_tools: false,
            submit: None,
            agent: None,
        };
        let params = open_params(&launch);
        assert_eq!(params.bootstrap.system, None);
        assert_eq!(params.runner_session_ref.as_deref(), Some("runner-binding"));
        assert!(!params.no_tools);
        // `tools: []` at admission reaches the open as a session with every tool denied.
        let params = open_params(&Launch {
            no_tools: true,
            ..launch.clone()
        });
        assert!(params.no_tools);
        assert_eq!(launch.bootstrap.system.as_deref(), Some("Plan text"));
    }
}
