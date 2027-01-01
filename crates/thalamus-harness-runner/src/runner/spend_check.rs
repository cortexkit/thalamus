use super::spend_wait::{self, UncheckedAsk, UncheckedPause};
use super::store::HeldStepUsage;
use super::*;
use crate::routing::BudgetAnswer;
use crate::routing::{PricedRequest, Relay, RoutingSpendDenial, VERDICT_WAIT};
use cortexkit_role_budget::{
    decode_verdict_ask, Kind, SpendLimitReached, UnpricedVerdictRequest, Verdict, VerdictAsk,
    VerdictRequest, MAX_NANOS,
};
use serde::Deserializer;
use std::num::NonZeroU64;
use tokio::time::Instant;

pub(super) mod other_key;
mod unheld;
mod warming;

pub use warming::WarmSpend;

/// A checked request may go out on its current lease or on the replacement lease.
#[derive(Debug, PartialEq)]
pub enum Answer {
    Forward {
        step_token: Option<String>,
    },
    Switched {
        step_token: Option<String>,
        selection: SwitchedKey,
    },
    Pause {
        spend_limit: SpendLimitReached,
    },
    /// A limit may apply, and nobody can check it right now. The run is paused, as at a limit.
    Unchecked,
    /// The provisional model was refused without sending the request.
    ModelChangeFailed,
    Stop,
}

#[derive(Debug, PartialEq)]
pub struct SwitchedKey {
    pub choice: crate::routing::Choice,
    pub admission_id: String,
}

/// Kept on the run so a lost reply doesn't price a retry against a new catalog.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Checks {
    pub(super) revision: u64,
    pub(super) credential_id: Option<String>,
    pub ordinal: u64,
    pub steps: BTreeMap<String, StepCheck>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    claude_placements: BTreeMap<String, ClaudePlacement>,
    /// Absent on a run last checked by a build that didn't record it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) hold_start: Option<HoldStart>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) other_key: Option<Box<other_key::Step>>,
    /// A model reply recorded after a key switch still belongs to the admission that sent it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) key_retirements: BTreeMap<u64, String>,
    /// The hold whose first step was asked about and hasn't been let through yet, so nothing was
    /// sent under it. Builds that don't know the member never say it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unsent_on: Option<String>,
}

/// The first step checked under a hold. Routing placed the hold for that step, after
/// comparing it with the limits, so only later steps are asked about without an estimate.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct HoldStart {
    hold_id: String,
    ordinal: u64,
}

impl Checks {
    /// A model offer places its own hold for the request that takes the selection.
    /// Keep old step keys and receipts, but the new placement starts with the next step.
    pub(super) fn enter_model_hold(
        &mut self,
        hold: Option<&crate::routing::PlacedHold>,
        credential: Option<&str>,
    ) -> rusqlite::Result<()> {
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or(rusqlite::Error::InvalidQuery)?;
        self.credential_id = hold.and(credential).map(str::to_owned);
        self.hold_start = hold.map(|hold| HoldStart {
            hold_id: hold.hold_id.clone(),
            ordinal: self.ordinal.saturating_add(1),
        });
        Ok(())
    }

    fn is_later_on(&self, hold_id: &str, ordinal: u64) -> bool {
        match &self.hold_start {
            Some(start) => start.hold_id == hold_id && ordinal > start.ordinal,
            None => ordinal > 1,
        }
    }

    fn enter_hold(&mut self, hold_id: &str, ordinal: u64) {
        if self
            .hold_start
            .as_ref()
            .is_some_and(|start| start.hold_id == hold_id)
        {
            return;
        }
        // Without a record, the hold is taken to be the run's first.
        let ordinal = self.hold_start.as_ref().map_or(1, |_| ordinal);
        self.hold_start = Some(HoldStart {
            hold_id: hold_id.to_owned(),
            ordinal,
        });
    }

    /// The budget owner put another hold in the place of `old`, for the same placement. Its
    /// first step stays the first, and the present step's saved questions name the new one.
    pub(super) fn replace_hold(&mut self, old: &str, new: &str) {
        if let Some(start) = &mut self.hold_start {
            if start.hold_id == old {
                start.hold_id = new.to_owned();
            }
        }
        let present = self.ordinal;
        for step in self.steps.values_mut() {
            if step.ordinal != present {
                continue;
            }
            for question in step.questions.values_mut() {
                if question.hold_id.as_deref() == Some(old) {
                    question.hold_id = Some(new.to_owned());
                }
            }
            for question in step.unpriced_questions.values_mut() {
                if question.hold_id() == Some(old) {
                    *question = question.clone().on_hold(new);
                }
            }
        }
    }
}

/// What the budget owner is asked about one step. It is saved before it is sent, and a
/// repeat sends the saved question: the owner refuses one whose estimate came or went.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub enum Question {
    Priced(VerdictRequest),
    /// The step's price is unknown, which is not the same as zero.
    Unpriced(UnpricedVerdictRequest),
}

impl Question {
    pub(super) fn for_hold(
        hold: &crate::routing::PlacedHold,
        run_id: &str,
        ordinal: u64,
        credential_id: &str,
        attribution: (Option<String>, Option<String>),
        price: Option<u64>,
        ask_unpriced: bool,
    ) -> Option<Self> {
        let request_id = verdict_id(&hold.admission_id, run_id, ordinal, credential_id);
        match price {
            Some(0) => None,
            Some(price) => {
                let mut question =
                    VerdictRequest::new(request_id, Kind::Model, price.min(MAX_NANOS))
                        .with_hold_id(&hold.hold_id)
                        .with_credential_id(credential_id);
                (question.agent_id, question.project_id) = attribution;
                Some(Self::Priced(question))
            }
            None if ask_unpriced => {
                let mut question = UnpricedVerdictRequest::new(request_id, Kind::Model)
                    .with_hold_id(&hold.hold_id)
                    .with_credential_id(credential_id);
                (question.agent_id, question.project_id) = attribution;
                Some(Self::Unpriced(question))
            }
            None => None,
        }
    }

    pub fn request_id(&self) -> &str {
        match self {
            Self::Priced(question) => &question.request_id,
            Self::Unpriced(question) => &question.request_id,
        }
    }

    pub fn credential_id(&self) -> Option<&str> {
        match self {
            Self::Priced(question) => question.credential_id.as_deref(),
            Self::Unpriced(question) => question.credential_id.as_deref(),
        }
    }

    pub fn is_unpriced(&self) -> bool {
        matches!(self, Self::Unpriced(_))
    }

    pub(crate) fn hold_id(&self) -> Option<&str> {
        match self {
            Self::Priced(question) => question.hold_id.as_deref(),
            Self::Unpriced(question) => question.hold_id.as_deref(),
        }
    }

    /// The same question on another hold.
    pub(super) fn on_hold(mut self, hold_id: &str) -> Self {
        let named = match &mut self {
            Self::Priced(question) => &mut question.hold_id,
            Self::Unpriced(question) => &mut question.hold_id,
        };
        *named = Some(hold_id.to_owned());
        self
    }
}

impl<'de> Deserialize<'de> for Question {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        match decode_verdict_ask(&Value::deserialize(deserializer)?) {
            Ok(VerdictAsk::Priced(question)) => Ok(Self::Priced(question)),
            Ok(VerdictAsk::Unpriced(question)) => Ok(Self::Unpriced(question)),
            Ok(_) => Err(D::Error::custom("an unknown kind of budget question")),
            Err(error) => Err(D::Error::custom(error)),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct ClaudePlacement {
    admission_id: String,
    credential_id: String,
}

#[derive(Default)]
struct Checked {
    step_token: Option<String>,
    choice: Option<SwitchedKey>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct StepCheck {
    ordinal: u64,
    pub estimate: Option<NonZeroU64>,
    pub questions: BTreeMap<String, VerdictRequest>,
    /// The step's price was unknown when the step was first checked, so the budget owner is
    /// asked without an estimate. Decided once, so that a retry repeats it. Not set on one
    /// known to cost nothing, by builds that never asked, or on a hold's first step, unless that
    /// step grew far beyond what the hold was made for.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unpriced: bool,
    /// Older builds require an estimate in `questions` and ignore this member, so a
    /// question without one is kept here.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub unpriced_questions: BTreeMap<String, Question>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    reminder: bool,
}

impl StepCheck {
    fn question(&self, request_id: &str) -> Option<Question> {
        self.questions
            .get(request_id)
            .cloned()
            .map(Question::Priced)
            .or_else(|| self.unpriced_questions.get(request_id).cloned())
    }

    fn save(&mut self, question: Question) {
        let request_id = question.request_id().to_owned();
        match question {
            Question::Priced(question) => {
                self.questions.insert(request_id, question);
            }
            question @ Question::Unpriced(_) => {
                self.unpriced_questions.insert(request_id, question);
            }
        }
    }
}

impl RunRecord {
    pub fn spend_revision(&self) -> u64 {
        self.spend_checks
            .as_ref()
            .map_or(0, |checks| checks.revision)
    }

    pub(super) fn spend_request_is_old(&self, request_id: Option<&str>) -> bool {
        self.spend_checks.as_ref().is_some_and(|state| {
            request_id
                .and_then(|id| state.steps.get(id))
                .is_some_and(|step| step.ordinal != state.ordinal)
        })
    }

    pub(super) fn alias_spend_step(
        &mut self,
        ordinal: u64,
        question: &Question,
        request: &str,
    ) -> rusqlite::Result<()> {
        let checks = self
            .spend_checks
            .as_mut()
            .filter(|checks| checks.ordinal == ordinal)
            .ok_or(rusqlite::Error::InvalidQuery)?;
        let step = checks
            .steps
            .values()
            .find(|step| step.ordinal == ordinal && step.question(question.request_id()).is_some())
            .cloned()
            .ok_or(rusqlite::Error::InvalidQuery)?;
        checks.steps.insert(request.into(), step);
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct VerdictPause {
    pub ordinal: u64,
    pub plugin_request_id: Option<String>,
    pub question: Question,
    pub spend_limit: SpendLimitReached,
    pub budget_verdict: BudgetDenial,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct RoutingPause {
    pub plugin_request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(flatten)]
    pub denial: RoutingSpendDenial,
}

pub enum SpendPause<V = VerdictPause, R = RoutingPause, U = UncheckedPause> {
    Verdict(V),
    Routing(R),
    Unchecked(U),
}

pub(super) type SpendPauseRef<'a> =
    SpendPause<&'a VerdictPause, &'a RoutingPause, &'a UncheckedPause>;

impl SpendPause {
    pub(super) fn as_ref(&self) -> SpendPauseRef<'_> {
        match self {
            Self::Verdict(pause) => SpendPause::Verdict(pause),
            Self::Routing(pause) => SpendPause::Routing(pause),
            Self::Unchecked(pause) => SpendPause::Unchecked(pause),
        }
    }
}

impl<'a> SpendPauseRef<'a> {
    pub(super) fn approval_owner(&self) -> Option<&'a str> {
        use crate::routing::LEGACY_BUDGET_OWNER;
        match self {
            SpendPause::Verdict(pause) if pause.budget_verdict == BudgetDenial::Pending => {
                Some(pause.owner.as_deref().unwrap_or(LEGACY_BUDGET_OWNER))
            }
            SpendPause::Routing(pause) if pause.denial.spend_limit.card_id.is_some() => {
                Some(pause.owner.as_deref().unwrap_or(LEGACY_BUDGET_OWNER))
            }
            _ => None,
        }
    }

    pub fn limit(&self) -> Option<&'a SpendLimitReached> {
        match self {
            Self::Routing(pause) => Some(&pause.denial.spend_limit),
            Self::Verdict(pause) => Some(&pause.spend_limit),
            Self::Unchecked(_) => None,
        }
    }

    pub(super) fn origin_causes(&self) -> &'a [Value] {
        match self {
            Self::Routing(pause) => &pause.denial.causes,
            Self::Verdict(_) | Self::Unchecked(_) => &[],
        }
    }

    pub(super) fn refusal(&self) -> Value {
        match self {
            Self::Routing(pause) => pause.denial.refusal(),
            Self::Verdict(pause) => pause.refusal(),
            Self::Unchecked(wait) => {
                json!({"code": PLUGIN_STOP_CODE, "routing_code": wait.code()})
            }
        }
    }

    pub(super) fn plugin_request_id(&self) -> Option<&'a str> {
        match self {
            Self::Routing(pause) => pause.plugin_request_id.as_deref(),
            Self::Verdict(pause) => pause.plugin_request_id.as_deref(),
            Self::Unchecked(pause) => pause.plugin_request_id.as_deref(),
        }
    }

    pub(super) fn owned(&self) -> SpendPause {
        match self {
            Self::Routing(pause) => SpendPause::Routing((*pause).clone()),
            Self::Verdict(pause) => SpendPause::Verdict((*pause).clone()),
            Self::Unchecked(pause) => SpendPause::Unchecked((*pause).clone()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BudgetDenial {
    Refuse,
    Pending,
}

impl VerdictPause {
    fn refusal(&self) -> Value {
        json!({"code": PLUGIN_STOP_CODE, "routing_code": SPEND_LIMIT_ROUTING_CODE,
            "spend_limit": self.spend_limit, "budget_verdict": self.budget_verdict})
    }
}

/// The refusal code an auth plugin gets when the spending limits stop a step. Every
/// released plugin already ends `account_selection_final` without a model call and without
/// waiting, and drops the members it doesn't know, so a stopped step is never sent on the
/// plugin's own login. `routing_code` says why: [`SPEND_LIMIT_ROUTING_CODE`] or
/// [`RUN_ENDED_ROUTING_CODE`].
pub(crate) const PLUGIN_STOP_CODE: &str = "account_selection_final";

/// `routing_code` of a step paused at a spending limit.
pub(crate) const SPEND_LIMIT_ROUTING_CODE: &str = "spend_limit";

/// `routing_code` of a step whose run already ended.
pub(crate) const RUN_ENDED_ROUTING_CODE: &str = "run_ended";

pub enum Stop {
    RunEnded,
    ModelChangeFailed,
    Paused(Value),
}

impl Stop {
    pub(crate) fn refusal(self) -> Value {
        match self {
            Self::RunEnded => {
                json!({"code": PLUGIN_STOP_CODE, "routing_code": RUN_ENDED_ROUTING_CODE})
            }
            Self::Paused(refusal) => refusal,
            // The step ends, and the host's way back from a failed model sends it again.
            Self::ModelChangeFailed => json!({"code": PLUGIN_STOP_CODE,
                "routing_code": super::model_change::MODEL_CHANGE_FAILED}),
        }
    }
}

impl RunRecord {
    pub(super) fn spend_stop(&self) -> Option<Stop> {
        self.restart
            .as_ref()?
            .spend_pause()
            .map(|pause| Stop::Paused(pause.refusal()))
    }
}

impl Runner {
    /// Whether the session's run waits at a spending limit, so that nothing more may be spent
    /// for it. Records that can't be read count as such a wait.
    pub fn stopped_at_spending_limit(&self, session: &str) -> bool {
        self.store
            .read(session, |tx| tx.live_runs::<RunRecord>())
            .map_or(true, |runs| {
                runs.iter().any(|run| {
                    run.is_spend_paused()
                        && run
                            .restart
                            .as_ref()
                            .and_then(|restart| restart.unchecked_spend())
                            .is_none()
                })
            })
    }

    pub(super) fn record_spend_denial_in(
        &self,
        tx: &mut store::Tx<'_>,
        run: &mut RunRecord,
        mut pause: SpendPause,
    ) -> rusqlite::Result<Stop> {
        let now = self.now();
        if run.reminder_open(tx)? {
            self.take_back_unused_pause(tx, run, &pause)?;
            run.complete_reminder_in(tx)?;
            return Ok(Stop::RunEnded);
        }
        if let SpendPause::Unchecked(wait) = &mut pause {
            if wait.unsettled.as_ref().is_some_and(|unsettled| {
                matches!(wait.ask, UncheckedAsk::Routing { .. }) && unsettled.choice().is_none()
            }) {
                run.error = Some(json!(spend_wait::error(true)));
                run.restart = None;
                super::restart::end(tx, run, now, "error", None)?;
                return Ok(Stop::RunEnded);
            }
            if run.refuses_limit
                || !tx
                    .run_facts(&run.lineage, &run.run_id)?
                    .is_some_and(|facts| facts.completed_steps != 0)
            {
                wait.deadline_ms = Some(now.saturating_add(spend_wait::BOUND_MS));
            }
            if wait.unsettled.is_some() {
                wait.deadline_ms = Some(cortexkit_role_budget::spending_unsettled_deadline_ms(
                    now,
                    None,
                    wait.deadline_ms,
                ));
            }
        } else if run.refuses_limit || super::spend_limit::declined(pause.as_ref().limit()) {
            let pause = pause.as_ref();
            self.end_at_spend_limit_in(tx, run, pause.limit(), pause.origin_causes())?;
            return Ok(Stop::RunEnded);
        }
        let detail = pause.as_ref().limit().cloned();
        let stop = Stop::Paused(pause.as_ref().refusal());
        use super::spend_resume::ReaskSchedule;
        let schedule = match &pause {
            SpendPause::Unchecked(wait) => match &wait.unsettled {
                Some(unsettled) => ReaskSchedule::unsettled(self, now, unsettled),
                None => ReaskSchedule::unchecked(self, now, tx.session_ref),
            },
            _ => ReaskSchedule::of_limit(self, now, pause.as_ref()),
        };
        let mut restart = super::restart::Restart::for_spend(tx, run, now, pause)?;
        restart.reask = Some(Box::new(schedule));
        run.restart = Some(restart);
        self.publish_spend_pause_in(tx, run, detail)?;
        Ok(stop)
    }

    pub(super) fn publish_spend_pause_in(
        &self,
        tx: &mut store::Tx<'_>,
        run: &RunRecord,
        detail: Option<SpendLimitReached>,
    ) -> rusqlite::Result<()> {
        use cortexkit_role_llm_runner::live::{self, LiveEvent, RunEnded};

        let mut event = RunEnded::new(
            &run.run_id,
            if detail.is_some() {
                live::run_reasons::SPEND_LIMIT
            } else {
                run.restart
                    .as_ref()
                    .and_then(|restart| restart.unchecked_spend())
                    .map_or(spend_wait::REASON, UncheckedPause::reason)
            },
        );
        if let Some(detail) = detail {
            event = event.with_spend_limit(detail);
        }
        if let Some(wait) = run.restart.as_ref().and_then(|restart| restart.awaits()) {
            event = event.with_awaits(wait);
        }
        tx.put_run_state(&run.run_id, run)?;
        tx.event(json!({"event": LiveEvent::RunPaused(event)}));
        Ok(())
    }

    /// Validate against the same snapshot used to read or change the check. A
    /// run may still be nonterminal after losing its place as the live run.
    pub(super) fn spend_current(
        &self,
        tx: &store::Tx<'_>,
        run_id: &str,
        revision: u64,
    ) -> rusqlite::Result<Result<RunRecord, Stop>> {
        let Some(run) = self.admitted_run_in(tx)? else {
            return Ok(Err(Stop::RunEnded));
        };
        if run.run_id != run_id || run.cancel_requested || run.is_plan_paused() {
            return Ok(Err(Stop::RunEnded));
        }
        if let Some(stop) = run.spend_stop() {
            return Ok(Err(stop));
        }
        if run.spend_revision() != revision {
            return Ok(Err(Stop::RunEnded));
        }
        Ok(Ok(run))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn check_spend(
        &self,
        session: &str,
        run_id: &str,
        revision: u64,
        credential_id: Option<&str>,
        plugin_request_id: Option<&str>,
        candidates: Option<&Value>,
        deadline: Instant,
        relay: &Arc<Relay>,
    ) -> Result<Option<SwitchedKey>, Stop> {
        if self.mode == super::RunnerMode::Personal {
            return Ok(None);
        }
        let step = plugin_request_id
            .map(str::to_owned)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let mut revision = revision;
        if let Some(credential_id) = credential_id {
            let switched =
                self.repeated_unheld_switch(session, run_id, revision, credential_id, &step)?;
            if switched.is_some() {
                return Ok(switched);
            }
            let found = self
                .find_limit(
                    session,
                    run_id,
                    revision,
                    credential_id,
                    &step,
                    plugin_request_id,
                    deadline,
                    Some(relay),
                )
                .await?;
            let Some(found) = found else {
                return Ok(None);
            };
            revision = found;
        }
        self.check_spend_until(
            session,
            run_id,
            revision,
            credential_id,
            plugin_request_id,
            step,
            false,
            candidates,
            deadline,
            Some(relay),
        )
        .await
        .map(|checked| checked.choice)
    }

    /// The answer for a step that a gateway is about to send. While nobody can check the
    /// limits, the caller's request is kept for a while before the answer is `Unchecked`.
    pub async fn check_claude_spend(
        &self,
        session: &str,
        run_id: &str,
        messages_digest: &str,
        credential_id: Option<&str>,
    ) -> Answer {
        if self.mode == super::RunnerMode::Personal {
            return Answer::Forward { step_token: None };
        }
        loop {
            let answer = self
                .ask_claude_spend(session, run_id, messages_digest, credential_id)
                .await;
            // Without an account there is nothing to send once the limits can be checked.
            if answer != Answer::Unchecked
                || credential_id.is_none()
                || !self.hold_unchecked_step(session, run_id).await
            {
                return answer;
            }
        }
    }

    async fn ask_claude_spend(
        &self,
        session: &str,
        run_id: &str,
        messages_digest: &str,
        credential_id: Option<&str>,
    ) -> Answer {
        let checked = async {
            // Claim before reading the revision: a verdict grant may alias the paused
            // ordinal to the replay's digest inside its own transaction.
            self.claim_claude_spend_resume(session, run_id, messages_digest)?;
            let run = self
                .admitted_run(session)
                .map_err(check_store_error)?
                .filter(|run| run.run_id == run_id && !run.cancel_requested)
                .ok_or(Stop::RunEnded)?;
            if let Some(stop) = run.spend_stop() {
                return Err(stop);
            }
            let Some(credential_id) = credential_id else {
                // There is nothing to send. Preserve an ordinary routing refusal, but
                // a stored spend pause (above) takes precedence.
                return Ok(Checked::default());
            };
            let relay = self
                .store
                .routing
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            let revision = run.spend_revision();
            let choice = self.repeated_unheld_switch(
                session,
                run_id,
                revision,
                credential_id,
                messages_digest,
            )?;
            if choice.is_some() {
                return Ok(Checked {
                    step_token: None,
                    choice,
                });
            }
            let deadline = Instant::now() + VERDICT_WAIT;
            let found = self
                .find_limit(
                    session,
                    run_id,
                    revision,
                    credential_id,
                    messages_digest,
                    None,
                    deadline,
                    relay.as_deref(),
                )
                .await?;
            let Some(revision) = found else {
                return Ok(Checked::default());
            };
            self.check_spend_until(
                session,
                run_id,
                revision,
                Some(credential_id),
                None,
                messages_digest.to_owned(),
                true,
                None,
                deadline,
                relay.as_ref(),
            )
            .await
        }
        .await;
        match checked {
            Ok(Checked {
                step_token,
                choice: Some(selection),
            }) => Answer::Switched {
                step_token,
                selection,
            },
            Ok(Checked {
                step_token,
                choice: None,
            }) => Answer::Forward { step_token },
            Err(Stop::RunEnded) => Answer::Stop,
            Err(Stop::ModelChangeFailed) => Answer::ModelChangeFailed,
            Err(Stop::Paused(mut refusal)) => {
                if matches!(
                    refusal["routing_code"].as_str(),
                    Some(spend_wait::UNAVAILABLE | spend_wait::UNSETTLED)
                ) {
                    return Answer::Unchecked;
                }
                match serde_json::from_value(refusal["spend_limit"].take()) {
                    Ok(spend_limit) => Answer::Pause { spend_limit },
                    Err(_) => Answer::Stop,
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn check_spend_until(
        &self,
        session: &str,
        run_id: &str,
        revision: u64,
        credential_id: Option<&str>,
        plugin_request_id: Option<&str>,
        key: String,
        claude: bool,
        candidates: Option<&Value>,
        deadline: Instant,
        relay: Option<&Arc<Relay>>,
    ) -> Result<Checked, Stop> {
        let deadline = deadline.min(Instant::now() + VERDICT_WAIT);
        let plan = self
            .store
            .snapshot(session, |tx| {
                let run = match self.spend_current(tx, run_id, revision)? {
                    Ok(run) => run,
                    Err(stop) => return Ok(Err(stop)),
                };
                let (Some(hold), Some(credential_id)) = (run.budget_hold.as_ref(), credential_id)
                else {
                    return Ok(Ok((None, None)));
                };
                let state = run.spend_checks.as_ref();
                if let Some(selection) = state.and_then(|checks| {
                    checks
                        .other_key
                        .as_deref()
                        .filter(|search| search.ordinal() == checks.ordinal && search.key() == key)
                        .and_then(|search| search.completed_switch(&run, credential_id))
                }) {
                    let step_token = claude.then(|| {
                        other_key::placement_token(
                            session,
                            run_id,
                            &selection.admission_id,
                            &selection.choice.credential_id,
                        )
                    });
                    return Ok(Ok((
                        Some(Checked {
                            step_token,
                            choice: Some(selection),
                        }),
                        None,
                    )));
                }
                if state
                    .and_then(|state| state.credential_id.as_deref())
                    .is_some_and(|current| current != credential_id)
                    && !run
                        .restart
                        .as_ref()
                        .and_then(|restart| restart.spend_grant())
                        .is_some_and(|grant| grant.bound_to(&key))
                {
                    return Ok(Err(Stop::RunEnded));
                }
                let last = state.map_or(0, |state| state.ordinal);
                let stored = state.and_then(|state| state.steps.get(&key));
                if stored.is_none()
                    && state
                        .and_then(|state| state.other_key.as_deref())
                        .is_some_and(|search| search.ordinal() == last && search.open())
                {
                    return Ok(Err(Stop::Paused(
                        json!({"code":PLUGIN_STOP_CODE, "routing_code":spend_wait::UNAVAILABLE}),
                    )));
                }
                let ordinal = match stored {
                    Some(step) if step.ordinal != last => return Ok(Err(Stop::RunEnded)),
                    Some(step) => step.ordinal,
                    None => last.checked_add(1).ok_or(rusqlite::Error::InvalidQuery)?,
                };
                let request_id = verdict_id(&hold.admission_id, run_id, ordinal, credential_id);
                let previous = if stored.is_none() {
                    tx.previous_held_step(run_id, ordinal)?
                } else {
                    None
                };
                let reminder = run.reminder_open(tx)?;
                Ok(Ok((
                    None,
                    Some((run, ordinal, request_id, previous, reminder)),
                )))
            })
            .map_err(check_store_error)??;
        if let Some(ready) = plan.0 {
            return Ok(ready);
        }
        let Some((run, ordinal, request_id, previous, reminder)) = plan.1 else {
            return Ok(Checked::default());
        };
        let credential_id = credential_id.expect("a planned check has a credential");
        let hold = run
            .budget_hold
            .as_ref()
            .expect("a planned check has a hold");
        let step_token = claude.then(|| {
            other_key::placement_token(session, run_id, &hold.admission_id, credential_id)
        });
        let record_placement = step_token.as_ref().is_some_and(|token| {
            run.spend_checks
                .as_ref()
                .is_none_or(|checks| !checks.claude_placements.contains_key(token))
        });
        let stored = run
            .spend_checks
            .as_ref()
            .and_then(|state| state.steps.get(&key));
        let later_on_hold = run
            .spend_checks
            .as_ref()
            .is_some_and(|checks| checks.is_later_on(&hold.hold_id, ordinal));
        // An earlier attempt of the run's first request can have gone out on the sign-in that its
        // price was made for. On another one, the whole request is still to be asked about.
        let on_this_hold = run
            .spend_checks
            .as_ref()
            .and_then(|checks| checks.hold_start.as_ref())
            .is_some_and(|start| start.hold_id == hold.hold_id);
        let first_unpriced = hold.first_step == Some(PricedRequest::NOTHING)
            && !later_on_hold
            && stored.is_none_or(|step| step.estimate.is_none());
        let (revision, question) = if let Some(question) = stored
            .and_then(|step| step.question(&request_id))
            .filter(|_| !record_placement)
        {
            (revision, Some(question))
        } else if !record_placement
            && !first_unpriced
            && stored.is_some_and(|step| {
                step.estimate.is_none() && !(step.unpriced && (later_on_hold || on_this_hold))
            })
            && run.spend_checks.as_ref().is_some_and(|checks| {
                checks.credential_id.as_deref() == Some(credential_id)
                    && checks
                        .hold_start
                        .as_ref()
                        .is_none_or(|start| start.hold_id == hold.hold_id)
            })
        {
            return Ok(Checked {
                step_token,
                choice: None,
            });
        } else {
            let (estimate, unpriced) = if let Some(step) = stored.filter(|_| !first_unpriced) {
                (
                    step.estimate,
                    step.unpriced && (later_on_hold || on_this_hold),
                )
            } else {
                let placed = hold.first_step.filter(|_| !later_on_hold);
                let mut outgrew = first_unpriced;
                let priced_by = match (previous, placed) {
                    (Some(previous), _) => Some(previous),
                    // The hold already reserves the price of the placement.
                    (None, Some(priced)) => {
                        let added = self.first_request_outgrew(session, &run, priced);
                        let added = Box::pin(added).await;
                        outgrew |= added.is_some();
                        added
                            .zip(run.model.as_ref())
                            .map(|(added, model)| HeldStepUsage::of_input(model, added))
                    }
                    // The preceding step may not have been stored yet.
                    (None, None) => None,
                };
                let left = deadline.saturating_duration_since(Instant::now());
                // Such a request must not go out unasked because its price took all the time.
                let left = if outgrew { left / 2 } else { left };
                let price = match priced_by {
                    Some(usage) => self.price_held_step(&usage, left).await,
                    None => None,
                };
                // Without a price, the hold still covers no more than what it was made for.
                (
                    price.and_then(NonZeroU64::new),
                    price.is_none() && (later_on_hold || outgrew),
                )
            };
            self.store
                .write(session, |tx| {
                    let mut run = match self.spend_current(tx, run_id, revision)? {
                        Ok(run) => run,
                        Err(stop) => return Ok(Err(stop)),
                    };
                    let hold = run
                        .budget_hold
                        .as_ref()
                        .ok_or(rusqlite::Error::InvalidQuery)?;
                    let hold_id = hold.hold_id.clone();
                    let attribution = run.spending_attribution();
                    let question =
                        stored
                            .and_then(|step| step.question(&request_id))
                            .or_else(|| {
                                Question::for_hold(
                                    hold,
                                    run_id,
                                    ordinal,
                                    credential_id,
                                    attribution,
                                    estimate.map(NonZeroU64::get),
                                    unpriced,
                                )
                            });
                    let state = run.spend_checks.get_or_insert_with(Checks::default);
                    if let Some(token) = step_token.as_ref().filter(|_| record_placement) {
                        state.claude_placements.insert(
                            token.clone(),
                            ClaudePlacement {
                                admission_id: hold.admission_id.clone(),
                                credential_id: credential_id.to_owned(),
                            },
                        );
                    }
                    state.revision = state
                        .revision
                        .checked_add(1)
                        .ok_or(rusqlite::Error::InvalidQuery)?;
                    state.credential_id = Some(credential_id.to_owned());
                    state.ordinal = ordinal;
                    state.enter_hold(&hold_id, ordinal);
                    let step = state.steps.entry(key.clone()).or_insert_with(|| StepCheck {
                        ordinal,
                        estimate,
                        questions: BTreeMap::new(),
                        unpriced,
                        unpriced_questions: BTreeMap::new(),
                        reminder,
                    });
                    if first_unpriced {
                        step.estimate = estimate;
                    }
                    step.unpriced = unpriced;
                    if let Some(question) = &question {
                        step.save(question.clone());
                    }
                    // An earlier attempt can have gone out before the whole request was asked about.
                    if stored.is_none() && !later_on_hold && !first_unpriced {
                        state.unsent_on = question.is_some().then(|| hold_id.clone());
                    }
                    let revision = state.revision;
                    tx.put_run_state(run_id, &run)?;
                    Ok(Ok((revision, question)))
                })
                .map_err(check_store_error)??
        };
        let Some(question) = question else {
            return Ok(Checked {
                step_token,
                choice: None,
            });
        };
        let checked = || {
            let first = run.spend_checks.as_ref();
            if !later_on_hold && (stored.is_none() || first.is_some_and(|c| c.unsent_on.is_some()))
            {
                let sent = self.store.write(session, |tx| {
                    let mut run = match self.spend_current(tx, run_id, revision)? {
                        Ok(run) => run,
                        Err(stop) => return Ok(Err(stop)),
                    };
                    if run
                        .spend_checks
                        .as_mut()
                        .is_some_and(|checks| checks.unsent_on.take().is_some())
                    {
                        tx.put_run_state(run_id, &run)?;
                    }
                    Ok(Ok(()))
                });
                sent.map_err(check_store_error)??;
            }
            self.store
                .snapshot(session, |tx| {
                    Ok(self.spend_current(tx, run_id, revision)?.map(|_| Checked {
                        step_token: step_token.clone(),
                        choice: None,
                    }))
                })
                .map_err(check_store_error)?
        };
        if run
            .restart
            .as_ref()
            .and_then(|restart| restart.spend_grant())
            .is_some_and(|grant| grant.permits_verdict(&key, ordinal, &question))
        {
            return checked();
        }
        if let Some(relay) = relay {
            if self
                .start_key_search(
                    relay, session, &run, revision, &key, ordinal, &question, reminder, candidates,
                    deadline,
                )
                .await?
            {
                return self
                    .finish_key_search_for_step(
                        relay,
                        session,
                        run_id,
                        ordinal,
                        revision,
                        plugin_request_id,
                        step_token,
                        deadline,
                    )
                    .await;
            }
        }
        let answer = match relay {
            Some(relay) => {
                relay
                    .budget_verdict(
                        run.scope.as_ref(),
                        (session, &run.run_id),
                        &question,
                        Some(hold.owner()),
                        reminder || run.refuses_limit || run.provisional_model_step().is_some(),
                        deadline,
                    )
                    .await
            }
            None => BudgetAnswer::GoOn,
        };
        let plugin_request_id = plugin_request_id.map(str::to_owned);
        let pause = match answer {
            BudgetAnswer::Verdict(Verdict::Refuse { limit, .. }, _) => {
                SpendPause::Verdict(VerdictPause {
                    ordinal,
                    plugin_request_id,
                    question,
                    spend_limit: SpendLimitReached::new(limit),
                    budget_verdict: BudgetDenial::Refuse,
                    owner: None,
                })
            }
            BudgetAnswer::Verdict(Verdict::Pending { limit, card_id, .. }, owner) => {
                SpendPause::Verdict(VerdictPause {
                    ordinal,
                    plugin_request_id,
                    question,
                    spend_limit: SpendLimitReached::new(limit).with_card_id(card_id),
                    budget_verdict: BudgetDenial::Pending,
                    owner: Some(owner),
                })
            }
            BudgetAnswer::Wait | BudgetAnswer::Unsettled { .. } => {
                SpendPause::Unchecked(UncheckedPause {
                    ask: UncheckedAsk::Verdict {
                        ordinal,
                        question: Box::new(question),
                    },
                    plugin_request_id,
                    deadline_ms: None,
                    unsettled: match answer {
                        BudgetAnswer::Unsettled { retry_pause } => {
                            Some(spend_wait::Unsettled::owner(retry_pause))
                        }
                        _ => None,
                    },
                })
            }
            BudgetAnswer::OwnerChanged => {
                if run.provisional_model_step().is_some() {
                    if let Some(stop) = self
                        .reject_model_before_request(
                            session,
                            &run,
                            super::model_change::spend_failure_causes(None),
                        )
                        .await
                    {
                        return Err(stop);
                    }
                }
                return Err(self.end_changed_budget_owner(session, run_id, revision));
            }
            BudgetAnswer::Verdict(..) | BudgetAnswer::GoOn => return checked(),
        };
        if run.provisional_model_step().is_some() {
            if let Some(stop) = self
                .reject_model_before_request(
                    session,
                    &run,
                    super::model_change::spend_failure_causes(pause.as_ref().limit()),
                )
                .await
            {
                return Err(stop);
            }
        }
        self.store
            .write(session, |tx| {
                let mut current = match self.spend_current(tx, run_id, revision)? {
                    Ok(run) => run,
                    Err(stop) => {
                        self.take_back_unused_pause(tx, &run, &pause)?;
                        return Ok(Err(stop));
                    }
                };
                Ok(Err(self.record_spend_denial_in(tx, &mut current, pause)?))
            })
            .map_err(check_store_error)?
    }

    /// `pause` answers a question of `asked` that no step waits for any more.
    pub(super) fn take_back_unused_pause(
        &self,
        tx: &store::Tx<'_>,
        asked: &RunRecord,
        pause: &SpendPause,
    ) -> rusqlite::Result<()> {
        let pause = pause.as_ref();
        if let (SpendPause::Verdict(verdict), Some(owner)) = (&pause, pause.approval_owner()) {
            self.take_back_unused_card(tx, asked, owner, verdict.question.request_id())?;
        }
        Ok(())
    }

    /// Take back an approval that came for a step of `asked`, unless the run now waits for just
    /// that one: two requests can ask for the same step at once.
    pub(super) fn take_back_unused_card(
        &self,
        tx: &store::Tx<'_>,
        asked: &RunRecord,
        owner: &str,
        request_id: &str,
    ) -> rusqlite::Result<()> {
        let waits = tx
            .run_state::<RunRecord>(&asked.run_id)?
            .is_some_and(|run| {
                !run.terminal()
                    && run.restart.as_ref().and_then(|pause| pause.open_card())
                        == Some((owner, request_id))
            });
        if !waits {
            tx.owe_card_withdrawal(owner, request_id, asked.scope.as_ref())?;
        }
        Ok(())
    }
}

fn check_store_error(error: crate::Error) -> Stop {
    tracing::warn!(target: "budget", %error, "could not read or record the model step's budget check");
    Stop::RunEnded
}

pub fn verdict_id(placement: &str, run: &str, ordinal: u64, credential: &str) -> String {
    crate::routing::request_uuid([placement, run, &ordinal.to_string(), credential])
}
