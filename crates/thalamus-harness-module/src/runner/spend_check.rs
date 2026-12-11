use super::*;
use crate::routing::{Relay, RoutingSpendDenial, VERDICT_WAIT};
use cortexkit_role_budget::{Kind, SpendLimitReached, Verdict, VerdictRequest, MAX_NANOS};
use std::num::NonZeroU64;
use tokio::time::Instant;

#[cfg(test)]
mod tests;

/// Kept on the run so a lost reply doesn't price a retry against a new catalog.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub(super) struct Checks {
    pub(super) revision: u64,
    pub(super) credential_id: Option<String>,
    ordinal: u64,
    steps: BTreeMap<String, StepCheck>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct StepCheck {
    ordinal: u64,
    estimate: Option<NonZeroU64>,
    questions: BTreeMap<String, VerdictRequest>,
}

impl RunRecord {
    pub(super) fn spend_revision(&self) -> u64 {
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
        question: &VerdictRequest,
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
            .find(|step| {
                step.ordinal == ordinal && step.questions.contains_key(&question.request_id)
            })
            .cloned()
            .ok_or(rusqlite::Error::InvalidQuery)?;
        checks.steps.insert(request.into(), step);
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub(super) struct VerdictPause {
    pub(super) ordinal: u64,
    pub(super) plugin_request_id: Option<String>,
    pub(super) question: VerdictRequest,
    pub(super) spend_limit: SpendLimitReached,
    pub(super) budget_verdict: BudgetDenial,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub(super) struct RoutingPause {
    pub(super) plugin_request_id: Option<String>,
    #[serde(flatten)]
    pub(super) denial: RoutingSpendDenial,
}

pub(super) enum SpendPause<V = VerdictPause, R = RoutingPause> {
    Verdict(V),
    Routing(R),
}

pub(super) type SpendPauseRef<'a> = SpendPause<&'a VerdictPause, &'a RoutingPause>;

impl SpendPause {
    pub(super) fn as_ref(&self) -> SpendPauseRef<'_> {
        match self {
            Self::Verdict(pause) => SpendPause::Verdict(pause),
            Self::Routing(pause) => SpendPause::Routing(pause),
        }
    }
}

impl<'a> SpendPauseRef<'a> {
    pub(super) fn limit(&self) -> &'a SpendLimitReached {
        match self {
            Self::Routing(pause) => &pause.denial.spend_limit,
            Self::Verdict(pause) => &pause.spend_limit,
        }
    }

    pub(super) fn refusal(&self) -> Value {
        match self {
            Self::Routing(pause) => pause.denial.refusal(),
            Self::Verdict(pause) => pause.refusal(),
        }
    }

    pub(super) fn plugin_request_id(&self) -> Option<&'a str> {
        match self {
            Self::Routing(pause) => pause.plugin_request_id.as_deref(),
            Self::Verdict(pause) => pause.plugin_request_id.as_deref(),
        }
    }

    pub(super) fn owned(&self) -> SpendPause {
        match self {
            Self::Routing(pause) => SpendPause::Routing((*pause).clone()),
            Self::Verdict(pause) => SpendPause::Verdict((*pause).clone()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum BudgetDenial {
    Refuse,
    Pending,
}

impl VerdictPause {
    fn refusal(&self) -> Value {
        json!({"code": "spend_limit", "spend_limit": self.spend_limit,
            "budget_verdict": self.budget_verdict})
    }
}

pub(crate) enum Stop {
    RunEnded,
    Paused(Value),
}

impl Stop {
    pub(crate) fn refusal(self) -> Value {
        match self {
            Self::RunEnded => json!({"code": "run_ended"}),
            Self::Paused(refusal) => refusal,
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
    pub(super) fn record_spend_pause_in(
        &self,
        tx: &mut store::Tx<'_>,
        run: &mut RunRecord,
        pause: SpendPause,
    ) -> rusqlite::Result<Stop> {
        let detail = pause.as_ref().limit().clone();
        let stop = Stop::Paused(pause.as_ref().refusal());
        let now = self.now();
        let mut restart = super::restart::Restart::for_spend(tx, run, now, pause)?;
        restart.reask = Some(Box::new(super::spend_resume::ReaskSchedule::new(self, now)));
        run.restart = Some(restart);
        self.publish_spend_pause_in(tx, run, detail)?;
        Ok(stop)
    }

    pub(super) fn publish_spend_pause_in(
        &self,
        tx: &mut store::Tx<'_>,
        run: &RunRecord,
        detail: SpendLimitReached,
    ) -> rusqlite::Result<()> {
        use cortexkit_role_llm_runner::live::{self, LiveEvent, RunEnded};

        let mut event =
            RunEnded::new(&run.run_id, live::run_reasons::SPEND_LIMIT).with_spend_limit(detail);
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
        if run.run_id != run_id || run.cancel_requested {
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
        deadline: Instant,
        relay: &Relay,
    ) -> Result<(), Stop> {
        let deadline = deadline.min(Instant::now() + VERDICT_WAIT);
        let key = plugin_request_id
            .map(str::to_owned)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let plan = self
            .store
            .snapshot(session, |tx| {
                let run = match self.spend_current(tx, run_id, revision)? {
                    Ok(run) => run,
                    Err(stop) => return Ok(Err(stop)),
                };
                let (Some(hold), Some(credential_id)) = (run.budget_hold.as_ref(), credential_id)
                else {
                    return Ok(Ok(None));
                };
                let state = run.spend_checks.as_ref();
                if state
                    .and_then(|state| state.credential_id.as_deref())
                    .is_some_and(|current| current != credential_id)
                    && !run
                        .restart
                        .as_ref()
                        .and_then(|restart| restart.spend_grant.as_ref())
                        .is_some_and(|grant| grant.bound_to(&key))
                {
                    return Ok(Err(Stop::RunEnded));
                }
                let last = state.map_or(0, |state| state.ordinal);
                let stored = state.and_then(|state| state.steps.get(&key));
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
                Ok(Ok(Some((run, ordinal, request_id, previous))))
            })
            .map_err(check_store_error)??;
        let Some((run, ordinal, request_id, previous)) = plan else {
            return Ok(());
        };
        let credential_id = credential_id.expect("a planned check has a credential");
        let stored = run
            .spend_checks
            .as_ref()
            .and_then(|state| state.steps.get(&key));
        let (revision, question) =
            if let Some(question) = stored.and_then(|step| step.questions.get(&request_id)) {
                (revision, Some(question.clone()))
            } else if stored.is_some_and(|step| step.estimate.is_none())
                && run
                    .spend_checks
                    .as_ref()
                    .and_then(|checks| checks.credential_id.as_deref())
                    == Some(credential_id)
            {
                return Ok(());
            } else {
                let estimate = match (stored, previous) {
                    (Some(step), _) => step.estimate,
                    (None, Some(previous)) => {
                        self.price_held_step(
                            &previous,
                            deadline.saturating_duration_since(Instant::now()),
                        )
                        .await
                    }
                    (None, None) => None,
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
                        let question = estimate.map(|estimate| {
                            let mut question = VerdictRequest::new(
                                request_id.clone(),
                                Kind::Model,
                                estimate.get().min(MAX_NANOS),
                            )
                            .with_hold_id(&hold.hold_id)
                            .with_credential_id(credential_id);
                            question.agent_id = run.scope.as_ref().and(run.agent_id.clone());
                            question
                        });
                        let state = run.spend_checks.get_or_insert_with(Checks::default);
                        state.revision = state
                            .revision
                            .checked_add(1)
                            .ok_or(rusqlite::Error::InvalidQuery)?;
                        state.credential_id = Some(credential_id.to_owned());
                        state.ordinal = ordinal;
                        let step = state.steps.entry(key.clone()).or_insert_with(|| StepCheck {
                            ordinal,
                            estimate,
                            questions: BTreeMap::new(),
                        });
                        if let Some(question) = &question {
                            step.questions.insert(request_id, question.clone());
                        }
                        let revision = state.revision;
                        tx.put_run_state(run_id, &run)?;
                        Ok(Ok((revision, question)))
                    })
                    .map_err(check_store_error)??
            };
        let Some(question) = question else {
            return Ok(());
        };
        if run
            .restart
            .as_ref()
            .and_then(|restart| restart.spend_grant.as_ref())
            .is_some_and(|grant| grant.permits_verdict(&key, ordinal, &question))
        {
            return self
                .store
                .snapshot(session, |tx| {
                    Ok(self.spend_current(tx, run_id, revision)?.map(|_| ()))
                })
                .map_err(check_store_error)?;
        }
        let answer = relay
            .budget_verdict(run.scope.as_ref(), &question, deadline)
            .await;
        let (budget_verdict, spend_limit) = match answer {
            Some(Verdict::Refuse { limit, .. }) => {
                (BudgetDenial::Refuse, SpendLimitReached::new(limit))
            }
            Some(Verdict::Pending { limit, card_id, .. }) => (
                BudgetDenial::Pending,
                SpendLimitReached::new(limit).with_card_id(card_id),
            ),
            _ => {
                return self
                    .store
                    .snapshot(session, |tx| {
                        Ok(self.spend_current(tx, run_id, revision)?.map(|_| ()))
                    })
                    .map_err(check_store_error)?
            }
        };
        self.store
            .write(session, |tx| {
                let mut run = match self.spend_current(tx, run_id, revision)? {
                    Ok(run) => run,
                    Err(stop) => return Ok(Err(stop)),
                };
                let pause = VerdictPause {
                    ordinal,
                    plugin_request_id: plugin_request_id.map(str::to_owned),
                    question,
                    spend_limit,
                    budget_verdict,
                };
                Ok(Err(self.record_spend_pause_in(
                    tx,
                    &mut run,
                    SpendPause::Verdict(pause),
                )?))
            })
            .map_err(check_store_error)?
    }
}

fn check_store_error(error: crate::Error) -> Stop {
    tracing::warn!(target: "budget", %error, "could not read or record the model step's budget check");
    Stop::RunEnded
}

fn verdict_id(placement: &str, run: &str, ordinal: u64, credential: &str) -> String {
    crate::routing::request_uuid([placement, run, &ordinal.to_string(), credential])
}
