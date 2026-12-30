use async_trait::async_trait;
use thalamus_harness_runner::payer::report::Row;

use super::{Refusal, Session};
use crate::neutral::antigravity::StepNames;

/// A selection made by routing, not by the agent or the upstream.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Account {
    pub account_id: String,
    pub credential_id: String,
    pub paid_credits: bool,
}

/// Account observations made by the gateway. Only a usage limit lets routing name an account
/// for the same run again ([`Routing::account_after_limit`]); a sign-out ends the run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AccountReport {
    Served,
    Exhausted { resets_at_ms: Option<u64> },
    TransientBackoff { retry_at_ms: u64 },
    SignedOut,
}

#[derive(Clone, Copy)]
pub struct AttemptTimes {
    pub started_at_ms: u64,
    pub observed_at_ms: u64,
}

#[async_trait]
pub trait Routing: Send + Sync {
    fn may_reuse(&self, _session: &Session, _provider: &str, _account: &Account) -> bool {
        true
    }

    fn decision_in_force(&self, _session: &Session) -> bool {
        false
    }

    fn decision_refusal(
        &self,
        _session: &Session,
    ) -> Option<cortexkit_role_llm_runner::run::RunError> {
        None
    }

    async fn account_for(
        &self,
        session: &Session,
        provider: &str,
        plane: &str,
        request_id: &str,
    ) -> Result<Account, Refusal>;

    /// The account the run goes on with after its own reached its usage limit, once that
    /// limit is reported. Held while routing says to wait. `refused` names the accounts
    /// whose limit stopped the request. None ends the run on its limit.
    async fn account_after_limit(
        &self,
        _session: &Session,
        _provider: &str,
        _request_id: &str,
        _refused: &[Account],
    ) -> Option<Account> {
        None
    }

    /// The run's request waits before it goes to the provider again, or `None` once it goes
    /// or was given up.
    fn waiting(
        &self,
        _session: &Session,
        _retry: Option<crate::runner::host_retry::RetryScheduled>,
    ) {
    }

    /// `request_id` is the one the account was asked for under.
    async fn report(
        &self,
        session: &Session,
        account: &Account,
        request_id: &str,
        observation: AccountReport,
        times: AttemptTimes,
    );
}

/// The selected account's project and vault version, without its token.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Receipt {
    pub account: Account,
    pub project: String,
    pub record_version: u64,
}

pub(in crate::antigravity) const CREDENTIAL_ROTATED: &str = "credential_rotated";
/// The vault gives the run's login out no more ([`crate::runner::lost_login`]).
pub(in crate::antigravity) const LOGIN_LOST: &str = "login_lost";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReceiptRead {
    Current,
    Fresh,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VaultReport {
    Condition { reason: &'static str, status: u16 },
    AuthFailure { status: u16 },
}

#[async_trait]
pub trait Vault: Send + Sync {
    async fn receipt(&self, account: &Account, read: ReceiptRead) -> Result<Receipt, Refusal>;

    async fn report(&self, receipt: &Receipt, observation: VaultReport);
}

#[async_trait]
pub trait SpendGate: Send + Sync {
    /// Check the planner request immediately before sending. A new account takes the
    /// same request once its credential is loaded.
    async fn check(
        &self,
        session: &Session,
        contents_digest: &str,
        account: &Account,
    ) -> Result<SpendClearance, Refusal>;
}

#[derive(Default)]
pub struct SpendClearance {
    pub admission_id: Option<String>,
    pub account: Option<Account>,
}

/// The code a request is refused with when the model catalog its run started with is no
/// longer trusted, or can't be checked. Another try gets the same answer.
pub const CATALOG_WITHDRAWN: &str = "CATALOG_WITHDRAWN";

#[async_trait]
pub trait CatalogCheck: Send + Sync {
    /// Whether a model request of the session's run may go out now. A refusal is recorded
    /// against the run and carries the error it ends with.
    async fn check(&self, session: &Session) -> Result<(), Refusal>;

    /// What the session's run holds from the model catalog, for what is built from one of
    /// its requests later.
    fn held(&self, _session: &Session) -> crate::catalog_trust::Held {
        crate::catalog_trust::Held::Data(None)
    }
}

/// [`CatalogCheck`] for the session one request belongs to, asked again before each send.
pub struct CatalogGate<'a> {
    pub check: &'a dyn CatalogCheck,
    pub session: &'a Session,
}

impl CatalogGate<'_> {
    pub async fn clear(&self) -> Result<(), Refusal> {
        self.check.check(self.session).await
    }
}

pub trait PayerSink: Send + Sync {
    /// Record a finished, refused or cut physical upstream attempt. The sink must be
    /// callable even when the response is dropped before its first event is read.
    fn record(&self, row: Row);

    /// The upstream answered a planner request in full, before the agent sees the end of
    /// the answer: `row` is the request's billing row, which names the response. `finish` is
    /// why the answer ended, in the AI SDK's words; `None` when Google gave no reason.
    fn answered(&self, _row: &Row, _times: AttemptTimes, _finish: Option<&'static str>) {}

    fn answer_check_reply(
        &self,
        _reference: &str,
        _run: &str,
        _response: &str,
        _users: crate::runner::AnswerCheckRequest,
    ) {
    }
}

/// The session's compaction step for one planner request ([`Compaction::step`]).
#[derive(Clone, Debug)]
pub struct StepPlan {
    /// The render plan the request renders from.
    pub plan: crate::neutral::plan::HostPlan,
    /// How the chat names the steps of the conversation that asks. The plan and the cut can
    /// also name closed messages, which this conversation never had.
    pub names: StepNames,
    /// The cut of the same view that produced this plan.
    pub cut: Option<String>,
    /// The applied view's version, `None` before the provider's first view.
    pub view_version: Option<u64>,
    /// The render rules that the applied view was first served with.
    pub render_epoch: u32,
}

/// The session's compaction, as the gateway renders a planner request's history from it.
#[async_trait]
pub trait Compaction: Send + Sync {
    async fn hold_submit_request(&self, _session: &Session, _body: &serde_json::Value) -> bool {
        false
    }

    /// See [`super::Render::hold_for_steer`].
    async fn hold_for_steer(&self, _session: &Session, _body: &serde_json::Value) -> bool {
        false
    }

    /// See [`super::Render::hold_before_restart`].
    async fn hold_before_restart(&self, _session: &Session) {}

    /// See [`super::Render::hold_at_step_limit`].
    async fn hold_at_step_limit(&self, _session: &Session) -> bool {
        false
    }

    /// See [`super::Render::output_limit`].
    async fn output_limit(&self, _session: &Session) -> Result<Option<u64>, String> {
        Ok(None)
    }

    /// See [`super::Render::temperature`].
    async fn temperature(&self, _session: &Session) -> Result<Option<f64>, String> {
        Ok(None)
    }

    /// The only tools a model request of the session may offer, by their names in the plan,
    /// when the session was started without tools (`tools: []`): none, or the one a run hands
    /// in its structured output with. `None` for any other session.
    async fn only_tools(&self, _session: &Session) -> Result<Option<Vec<String>>, String> {
        Ok(None)
    }

    async fn request_tools(
        &self,
        session: &Session,
    ) -> Result<(Option<Vec<String>>, bool), String> {
        self.only_tools(session).await.map(|tools| (tools, false))
    }

    fn answer_check_users(
        &self,
        _session: &Session,
        _users: &[String],
    ) -> Option<crate::runner::AnswerCheckRequest> {
        None
    }

    /// See [`super::Render::left_out`].
    async fn left_out(
        &self,
        _session: &Session,
    ) -> Result<std::collections::BTreeSet<String>, String> {
        Ok(Default::default())
    }

    /// Whether the session's plan names a compaction provider.
    async fn manages(&self, session: &Session) -> Result<bool, String>;
    /// Save the session's stored steps up to and including step `through`, which the agent
    /// may empty once a checkpoint request is answered.
    async fn keep_steps(&self, session: &Session, through: i64) -> Result<(), String>;
    /// The render plan of the session's next planner request. `None` when its plan names
    /// no compaction provider; `Err` with the refusal's code when the runner refused the
    /// step, which it has then recorded against the run.
    async fn step(
        &self,
        session: &Session,
        thinking: crate::runner::ThinkingMode,
    ) -> Result<Option<StepPlan>, String>;
    /// The notes the agent stored with the session's tool results, which its requests repeat.
    async fn notes(&self, _session: &Session) -> Result<super::history::Notes, String> {
        Ok(Default::default())
    }
    /// One page of the session's stored steps after step `after`, oldest first.
    async fn steps_after(
        &self,
        session: &Session,
        after: i64,
    ) -> Result<Vec<super::history::Step>, String>;
    /// The gateway couldn't render the edits view `view_version` makes to part `part` of
    /// entry `mid`: whether the runner now serves the view differently.
    async fn render_failed(
        &self,
        session: &Session,
        view_version: u64,
        mid: &str,
        part: &str,
    ) -> bool;
    /// Only the newest journal rows needed when the previous request is missing
    /// or the agent has removed the beginning of its history.
    async fn tail_steps(
        &self,
        session: &Session,
        slots: usize,
    ) -> Result<Vec<super::history::Step>, String>;
    /// Replace a proven native checkpoint with journal items for the current view.
    async fn restore_checkpoint(
        &self,
        session: &Session,
        items: &mut Vec<serde_json::Value>,
        cut: Option<i64>,
    ) -> Result<(), String>;
    /// What the runner keeps of the pictures of step `idx`. `None` for a step without any, and
    /// for one that the runner took in before it kept them.
    async fn pictures_of(
        &self,
        _session: &Session,
        _idx: i64,
    ) -> Result<Option<crate::runner::step_pictures::StepPictures>, String> {
        Ok(None)
    }

    /// The type and the bytes of picture `place` of step `idx`, `None` when they are gone or
    /// aren't the ones the runner took in.
    async fn picture(
        &self,
        _session: &Session,
        _idx: i64,
        _place: usize,
    ) -> Option<(String, Vec<u8>)> {
        None
    }

    /// The media limits the model catalog names for the session's model.
    async fn media_limits(&self, _session: &Session) -> Option<serde_json::Value> {
        None
    }

    /// The pictures an earlier request of the session left out for a limit, each with the note
    /// that stands for it.
    async fn media_notes(&self, _session: &Session) -> Vec<serde_json::Value> {
        Vec::new()
    }

    /// Ask the runner what to leave out of a request that is over a media limit.
    async fn media_step_ask(
        &self,
        _session: &Session,
        _ask: &serde_json::Value,
    ) -> serde_json::Value {
        serde_json::Value::Null
    }

    /// A request was refused because it can't be brought under the media limit `limit`.
    async fn media_refused(&self, _session: &Session, _limit: Option<&str>) {}

    /// A planner request was refused for its compaction (`why`): never sent, so its run
    /// ends `compaction_unavailable`.
    async fn refused(&self, session: &Session, why: &str);

    /// The plan text the session's agent puts in each request's system text, which is
    /// the text its session started with, and the plan in effect's system text, for the
    /// gateway to render the second over the first ([`super::system`]). `None` when the
    /// gateway forwards the agent's system text as it is.
    async fn plan_texts(&self, _session: &Session) -> Result<Option<(String, String)>, String> {
        Ok(None)
    }

    /// The plan tools the session's agent was given to list, with the descriptions the
    /// gateway puts into its requests ([`super::tools`]).
    async fn listed_tools(&self, _session: &Session) -> Vec<serde_json::Value> {
        Vec::new()
    }

    /// A request was refused because its system text couldn't be rendered from the plan
    /// in effect (`why`): never sent, so its run ends `step_refused` with
    /// [`super::system::PLAN_RENDER_FAILED`].
    async fn plan_render_failed(&self, _session: &Session, _why: &str) {}

    /// A planner request rendered under the plan in effect is about to be forwarded:
    /// the newest step the session's plan view names (`session.plan_view`'s
    /// `newest_step`).
    async fn forwarding(&self, _session: &Session) -> Option<u64> {
        None
    }

    /// The upstream answered a planner request. Keep the order the model received.
    async fn forwarded(&self, _session: &Session, _generation: u64, _body: &serde_json::Value) {}
}
