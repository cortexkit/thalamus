use super::*;
use crate::routing::{
    other_key::{Grant, Present, Search},
    BoundVerdict, Choice, PlacedHold,
};
use cortexkit_role_budget::SpendLimit;
use cortexkit_role_llm_runner::run::RunError;
use std::sync::atomic::Ordering;

#[cfg(test)]
mod tests;

const MAX_LIMITED_KEYS: usize = 64;

/// A stored run is shared by all its readers. Only protocol detail fields may be
/// filtered: a transcript or tool result is allowed to contain any JSON member.
pub(in crate::runner) fn filter_exhausted(binding: &Binding, value: &mut Value) {
    const DETAILS: &[&str] = &[
        "",
        "/error/detail",
        "/spend_limit",
        "/last_run_spend_limit",
        "/last_run_state/error/detail",
        "/last_run_state/spend_limit",
        "/event/error/detail",
        "/event/spend_limit",
        "/error/detail/spend_limit",
        "/result/error/detail",
        "/result/spend_limit",
        "/head/last_run_state/error/detail",
        "/head/last_run_state/spend_limit",
    ];
    let words = binding
        .spend_keys_exhausted
        .then_some(cortexkit_role_budget::SPEND_KEYS_EXHAUSTED_CONSUMER);
    for path in DETAILS {
        let Some(detail) = value.pointer_mut(path) else {
            continue;
        };
        if detail.get("keys_exhausted").is_none() {
            continue;
        }
        if let Ok(read) = serde_json::from_value(detail.clone()) {
            let read = cortexkit_role_llm_runner::errors::spend_limit_detail_for_route(
                read,
                words.as_slice(),
            );
            if !read.keys_exhausted {
                detail
                    .as_object_mut()
                    .expect("a spending detail is an object")
                    .remove("keys_exhausted");
            }
        }
    }
}

pub(in crate::runner) fn clear_denied_search(run: &mut RunRecord, pause: &SpendPause) {
    let SpendPause::Verdict(verdict) = pause else {
        return;
    };
    if let Some(checks) = &mut run.spend_checks {
        if checks.other_key.as_deref().is_some_and(|step| {
            step.ordinal == verdict.ordinal && step.original == verdict.question
        }) {
            checks.other_key = None;
        }
    }
}

/// Only this step can advance the saved search. The run's ordinary selection and hold
/// stay in effect until the candidate verdict and admission start can be committed together.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(in crate::runner) struct Step {
    ordinal: u64,
    sequence: u32,
    key: String,
    present: Present,
    original: Question,
    limited: Vec<String>,
    first_limit: Option<SpendLimit>,
    phase: Phase,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
enum Phase {
    First {
        ask: Question,
        bound: BoundVerdict,
    },
    Route {
        ask: Value,
    },
    Candidate {
        grant: Box<Grant>,
        ask: Question,
        bound: Option<BoundVerdict>,
    },
    Returning {
        grant: Box<Grant>,
        next: Box<Phase>,
        hold_returned: bool,
    },
    Final {
        bound: BoundVerdict,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        abandoned: Option<String>,
    },
    Ready {
        choice: Option<Choice>,
        admission: String,
    },
    Limit {
        detail: Box<SpendLimitReached>,
    },
    End {
        error: Box<RunError>,
    },
}

pub(in crate::runner) enum Progress {
    Ready {
        choice: Option<SwitchedKey>,
        question: Box<Question>,
        revision: u64,
    },
    Wait(Option<spend_wait::Unsettled>),
    Denied(Box<VerdictPause>),
    End(Box<RunError>),
    OwnerChanged,
    Stopped,
}

impl Question {
    fn for_key(mut self, id: String, credential: &str, hold: Option<&str>) -> Self {
        let (request, target, reservation) = match &mut self {
            Self::Priced(q) => (&mut q.request_id, &mut q.credential_id, &mut q.hold_id),
            Self::Unpriced(q) => (&mut q.request_id, &mut q.credential_id, &mut q.hold_id),
        };
        *request = id;
        *target = Some(credential.to_owned());
        *reservation = hold.map(str::to_owned);
        self
    }
}

impl Step {
    fn accepts(&self, grant: &Grant) -> bool {
        self.present.accepts_account(&grant.choice)
            && !self.limited.contains(&grant.choice.credential_id)
            && !grant
                .hold
                .as_ref()
                .is_some_and(|hold| hold.same_reservation(&self.present.hold))
    }

    fn candidate(&self, run: &str, grant: Box<Grant>) -> Phase {
        let credential = &grant.choice.credential_id;
        // Without a hold in the grant this question places one. The budget owner finds the
        // hold that a bill belongs to by this id, and the bill names the admission.
        let id = match &grant.hold {
            Some(_) => verdict_id(&grant.id, run, self.ordinal, credential),
            None => grant.id.clone(),
        };
        let ask = self.original.clone().for_key(
            id,
            credential,
            grant.hold.as_ref().map(|hold| hold.hold_id.as_str()),
        );
        Phase::Candidate {
            grant,
            ask,
            bound: None,
        }
    }

    pub(in crate::runner) fn holds_route(
        &self,
        provider: &str,
        model: &str,
        key: Option<&str>,
    ) -> bool {
        self.present.same_route(provider, model)
            && (!matches!(self.phase, Phase::Ready { .. }) || key == Some(self.key()))
    }

    pub(super) fn open(&self) -> bool {
        !matches!(self.phase, Phase::Ready { .. })
    }

    pub(in crate::runner) fn holds_candidate(&self) -> bool {
        matches!(
            self.phase,
            Phase::Candidate { .. } | Phase::Returning { .. }
        )
    }

    fn next_route(&self, session: &str) -> Phase {
        let id = uuid::Uuid::new_v4().to_string();
        Phase::Route {
            ask: self.present.question(session, &id, &self.limited),
        }
    }

    pub(in crate::runner) fn ordinal(&self) -> u64 {
        self.ordinal
    }

    pub(in crate::runner) fn original(&self) -> &Question {
        &self.original
    }

    pub(in crate::runner) fn key(&self) -> &str {
        &self.key
    }

    pub(super) fn completed_switch(&self, run: &RunRecord, asked: &str) -> Option<SwitchedKey> {
        let Phase::Ready {
            choice: Some(choice),
            admission,
        } = &self.phase
        else {
            return None;
        };
        (holds_or_needs_none(run, admission)
            && (asked == self.present.choice.credential_id || asked == choice.credential_id))
            .then(|| SwitchedKey {
                choice: choice.clone(),
                admission_id: admission.clone(),
            })
    }

    /// The admission and the key of a finished search whose key has no limit, so the run has no
    /// hold that names them.
    pub(in crate::runner) fn unheld_switch(&self, run: &RunRecord) -> Option<(&str, &str)> {
        match &self.phase {
            Phase::Ready {
                choice: Some(choice),
                admission,
            } if run.budget_hold.is_none() => Some((admission, &choice.credential_id)),
            _ => None,
        }
    }

    pub(in crate::runner) fn release_candidate(
        &self,
        tx: &store::Tx<'_>,
        run: &str,
        scope: Option<&crate::management::SessionScope>,
        now: u64,
    ) -> rusqlite::Result<usize> {
        match &self.phase {
            Phase::Candidate {
                grant,
                bound: Some(_),
                ..
            } if grant.hold.is_none() => {
                let queued = self.release(tx, run, scope, grant, now)?;
                // A verdict that has not answered yet can still place a hold. Give its
                // detached reader time to put that hold ahead of the admission release.
                self.present.wait_for_provisional_hold(tx.tx, grant, now)?;
                Ok(queued)
            }
            Phase::Candidate { grant, .. }
            | Phase::Returning {
                grant,
                hold_returned: false,
                ..
            } => self.release(tx, run, scope, grant, now),
            Phase::Returning {
                grant,
                hold_returned: true,
                ..
            } => {
                let mut grant = (**grant).clone();
                grant.hold = None;
                self.release(tx, run, scope, &grant, now)
            }
            _ => Ok(0),
        }
    }

    fn release(
        &self,
        tx: &store::Tx<'_>,
        run: &str,
        scope: Option<&crate::management::SessionScope>,
        grant: &Grant,
        now: u64,
    ) -> rusqlite::Result<usize> {
        if let Some(hold) = &grant.hold {
            if !hold.same_reservation(&self.present.hold) {
                // A candidate becomes the present grant before a step goes out on it.
                tx.owe_unused_budget_release(hold, scope)?;
            }
        }
        self.present.release_grant(tx.tx, run, grant, now)
    }

    fn search_id(&self) -> Option<&str> {
        match &self.phase {
            Phase::Route { ask } => ask["admission_id"].as_str(),
            Phase::Candidate { grant, .. } | Phase::Returning { grant, .. } => Some(&grant.id),
            _ => None,
        }
    }

    fn abandon(
        &self,
        relay: &Relay,
        tx: &store::Tx<'_>,
        run: &RunRecord,
        id: &str,
        now: u64,
    ) -> rusqlite::Result<usize> {
        let queued =
            self.present
                .abandon_question(relay, tx.tx, tx.session_ref, &run.run_id, id)?;
        let (mut grant, hold_returned, unanswered_verdict) = match &self.phase {
            Phase::Candidate { grant, ask, bound } => (
                (**grant).clone(),
                false,
                (bound.is_some() && grant.hold.is_none()).then(|| ask.request_id()),
            ),
            Phase::Returning {
                grant,
                hold_returned,
                ..
            } => ((**grant).clone(), *hold_returned, None),
            _ => return Ok(queued),
        };
        if hold_returned
            || grant
                .hold
                .as_ref()
                .is_some_and(|hold| hold.same_reservation(&self.present.hold))
        {
            grant.hold = None;
        }
        if let Some(hold) = &grant.hold {
            tx.owe_unused_budget_release(hold, run.scope.as_ref())?;
        }
        Ok(queued
            + self
                .present
                .abandon_grant(tx.tx, &run.run_id, &grant, now, unanswered_verdict)?)
    }
}

/// Whether the run is on `admission`: by its hold, or without one when no limit applies to the key.
fn holds_or_needs_none(run: &RunRecord, admission: &str) -> bool {
    run.budget_hold
        .as_ref()
        .is_none_or(|hold| hold.admission_id == admission)
}

impl Runner {
    /// The key of a step that a search already put on a key without a limit, when its request comes
    /// again. The host can still name the first key, whose admission is over.
    pub(super) fn repeated_unheld_switch(
        &self,
        session: &str,
        run_id: &str,
        revision: u64,
        credential_id: &str,
        key: &str,
    ) -> Result<Option<SwitchedKey>, Stop> {
        let run = self
            .store
            .snapshot(session, |tx| self.spend_current(tx, run_id, revision))
            .map_err(check_store_error)??;
        if run.budget_hold.is_some() {
            return Ok(None);
        }
        Ok(run.spend_checks.as_ref().and_then(|checks| {
            checks
                .other_key
                .as_deref()
                .filter(|search| search.ordinal == checks.ordinal && search.key == key)
                .and_then(|search| search.completed_switch(&run, credential_id))
        }))
    }

    pub(crate) fn record_spending_key_hold(
        &self,
        session: &str,
        run: &str,
        scope: Option<&crate::management::SessionScope>,
        request: &str,
        mut hold: PlacedHold,
    ) -> Result<(), crate::Error> {
        self.store.write(session, |tx| {
            let Some(mut current) = tx.run_state::<RunRecord>(run)? else {
                crate::routing::account_release::returned_abandoned_hold(tx.tx, request, &hold)?;
                return tx.owe_budget_release(&hold, scope);
            };
            if current
                .budget_hold
                .as_ref()
                .is_some_and(|present| present.same_reservation(&hold))
            {
                return Ok(());
            }
            let ended = current.terminal();
            let step = current
                .spend_checks
                .as_mut()
                .and_then(|checks| checks.other_key.as_deref_mut());
            if let Some(step) = step {
                if let Phase::Candidate { grant, ask, .. } = &mut step.phase {
                    if ask.request_id() != request {
                        crate::routing::account_release::returned_abandoned_hold(
                            tx.tx, request, &hold,
                        )?;
                        return tx.owe_unused_budget_release(&hold, scope);
                    }
                    hold.admission_id.clone_from(&grant.id);
                    grant.hold = Some(hold);
                    if ended {
                        step.release_candidate(tx, run, scope, crate::now().0)?;
                        return Ok(());
                    }
                    // This records a returned reservation, not a change to the saved ask.
                    return tx.put_run_state(run, &current);
                }
            }
            crate::routing::account_release::returned_abandoned_hold(tx.tx, request, &hold)?;
            tx.owe_budget_release(&hold, scope)
        })
    }

    /// The relay takes the answer even if the request's task is gone. The grant's
    /// release obligation must be durable before giving up the unanswered question.
    pub(crate) fn record_spending_key_grant(
        &self,
        relay: &Relay,
        session: &str,
        run: &str,
        scope: Option<&crate::management::SessionScope>,
        present: &Present,
        grant: &Grant,
    ) -> Result<bool, crate::Error> {
        relay.commit_other_key_effect(|| {
            self.store.write(session, |tx| {
                if let Some(mut current) = tx.run_state::<RunRecord>(run)? {
                    if current.budget_hold.as_ref().is_some_and(|hold| hold.admission_id == grant.id)
                        || current
                            .spend_checks
                            .as_ref()
                            .and_then(|checks| checks.other_key.as_deref()?.unheld_switch(&current))
                            .is_some_and(|(admission, _)| admission == grant.id)
                    {
                        return Ok((true, 0));
                    }
                    if !current.terminal() && !current.cancel_requested {
                        if let Some(step) = current.spend_checks.as_mut().and_then(|checks| checks.other_key.as_deref_mut()) {
                            if matches!(&step.phase, Phase::Route { ask } if ask["admission_id"] == grant.id) {
                                if step.accepts(grant) {
                                    step.phase = step.candidate(run, Box::new(grant.clone()));
                                    step.sequence += 1;
                                    tx.put_run_state(run, &current)?;
                                    return Ok((true, 0));
                                }
                                return Ok((false, 0));
                            }
                        }
                        if !crate::routing::account_release::abandoned_key(tx.tx, &grant.id)? {
                            return Ok((true, 0));
                        }
                    }
                }
                if let Some(hold) = grant
                    .hold
                    .as_ref()
                    .filter(|hold| !hold.same_reservation(&present.hold))
                {
                    tx.owe_budget_release(hold, scope)?;
                }
                Ok((true, present.release_grant(tx.tx, run, grant, self.now())?))
            })
        })
    }

    pub fn set_other_key_at_limit(&self, on: bool) {
        self.other_key_at_limit.store(on, Ordering::Relaxed);
        if let Some(relay) = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            relay.set_other_key_at_limit(on);
        }
    }

    pub(in crate::runner) fn takes_other_key_at_limit(&self) -> bool {
        self.other_key_at_limit.load(Ordering::Relaxed)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn finish_key_search_for_step(
        &self,
        relay: &Arc<Relay>,
        session: &str,
        run_id: &str,
        ordinal: u64,
        revision: u64,
        plugin_request_id: Option<&str>,
        step_token: Option<String>,
        deadline: Instant,
    ) -> Result<Checked, Stop> {
        let progress = self
            .drive_key_search(relay, session, run_id, ordinal, plugin_request_id, deadline)
            .await?;
        let revision = match &progress {
            Progress::Ready { revision, .. } => *revision,
            _ => revision,
        };
        self.store
            .write(session, |tx| {
                let mut run = match self.spend_current(tx, run_id, revision)? {
                    Ok(run) => run,
                    Err(stop) => {
                        if let Progress::Denied(pause) = progress {
                            if let Some(asked) = tx.run_state::<RunRecord>(run_id)? {
                                self.take_back_unused_pause(
                                    tx,
                                    &asked,
                                    &SpendPause::Verdict(*pause),
                                )?;
                            }
                        }
                        return Ok(Err(stop));
                    }
                };
                let pause = match progress {
                    Progress::Ready {
                        choice: selection, ..
                    } => {
                        // The token leads a bill to its hold.
                        let step_token =
                            step_token
                                .filter(|_| run.budget_hold.is_some())
                                .map(|token| match &selection {
                                    Some(selection) => placement_token(
                                        session,
                                        run_id,
                                        &selection.admission_id,
                                        &selection.choice.credential_id,
                                    ),
                                    None => token,
                                });
                        return Ok(Ok(Checked {
                            step_token,
                            choice: selection,
                        }));
                    }
                    Progress::Denied(pause) => SpendPause::Verdict(*pause),
                    Progress::Wait(unsettled) => {
                        let step = run
                            .spend_checks
                            .as_ref()
                            .and_then(|checks| checks.other_key.as_deref())
                            .ok_or(rusqlite::Error::InvalidQuery)?;
                        SpendPause::Unchecked(UncheckedPause {
                            ask: UncheckedAsk::Verdict {
                                ordinal,
                                question: Box::new(step.original.clone()),
                            },
                            plugin_request_id: plugin_request_id.map(str::to_owned),
                            deadline_ms: None,
                            unsettled,
                        })
                    }
                    Progress::End(error) => {
                        run.error = Some(json!(error));
                        super::super::restart::end(tx, &mut run, self.now(), "error", None)?;
                        return Ok(Err(Stop::RunEnded));
                    }
                    Progress::OwnerChanged => {
                        Self::end_changed_budget_owner_in(tx, &mut run, self.now())?;
                        return Ok(Err(Stop::RunEnded));
                    }
                    Progress::Stopped => return Ok(Err(Stop::RunEnded)),
                };
                clear_denied_search(&mut run, &pause);
                Ok(Err(self.record_spend_denial_in(tx, &mut run, pause)?))
            })
            .map_err(check_store_error)?
    }

    /// Whether a step of `run` at its key's own limit looks for another key before the person is
    /// asked.
    pub(super) fn looks_for_another_key(&self, run: &RunRecord, reminder: bool) -> bool {
        self.takes_other_key_at_limit()
            && !reminder
            && run.provisional_model_step().is_none()
            && run
                .restart
                .as_ref()
                .and_then(|restart| restart.spend_pause())
                .is_none()
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn start_key_search(
        &self,
        relay: &Relay,
        session: &str,
        run: &RunRecord,
        revision: u64,
        key: &str,
        ordinal: u64,
        question: &Question,
        reminder: bool,
        candidates: Option<&Value>,
        deadline: Instant,
    ) -> Result<bool, Stop> {
        if run
            .spend_checks
            .as_ref()
            .and_then(|checks| checks.other_key.as_deref())
            .is_some_and(|step| step.ordinal == ordinal)
        {
            return Ok(true);
        }
        if !self.looks_for_another_key(run, reminder) {
            return Ok(false);
        }
        let Some(present) = run
            .budget_hold
            .as_ref()
            .zip(question.credential_id())
            .and_then(|(hold, credential)| {
                relay.spending_key(
                    session,
                    run,
                    hold,
                    credential,
                    run.applied_tier.unwrap_or(run.requested_tier),
                    candidates,
                )
            })
        else {
            return Ok(false);
        };

        // The last question is the ordinary one, with its ordinary id. The first
        // question needs a different id because replay cannot change whether a card is allowed.
        let ask = question.clone().for_key(
            crate::routing::request_uuid(["spending-key-strict", question.request_id()]),
            &present.choice.credential_id,
            Some(&present.hold.hold_id),
        );
        let bound = relay
            .bind_key_verdict(present.hold.owner(), &run.run_id, &ask, true, deadline)
            .await;
        self.store
            .write(session, |tx| {
                let mut current = match self.spend_current(tx, &run.run_id, revision)? {
                    Ok(run) => run,
                    Err(stop) => return Ok(Err(stop)),
                };
                let checks = current
                    .spend_checks
                    .as_mut()
                    .ok_or(rusqlite::Error::InvalidQuery)?;
                if checks.ordinal != ordinal {
                    return Ok(Err(Stop::RunEnded));
                }
                if checks
                    .other_key
                    .as_ref()
                    .is_none_or(|step| step.ordinal != ordinal)
                {
                    checks.other_key = Some(Box::new(Step {
                        ordinal,
                        sequence: 0,
                        key: key.to_owned(),
                        present,
                        original: question.clone(),
                        limited: Vec::new(),
                        first_limit: None,
                        phase: Phase::First { ask, bound },
                    }));
                    tx.put_run_state(&run.run_id, &current)?;
                }
                Ok(Ok(true))
            })
            .map_err(check_store_error)?
    }

    fn search_run(
        &self,
        tx: &store::Tx<'_>,
        run: &str,
        ordinal: u64,
    ) -> rusqlite::Result<Option<RunRecord>> {
        Ok(self.admitted_run_in(tx)?.filter(|current| {
            current.run_id == run
                && !current.cancel_requested
                && !current.is_plan_paused()
                && current.spend_checks.as_ref().is_some_and(|checks| {
                    checks.ordinal == ordinal
                        && checks.other_key.as_ref().is_some_and(|step| {
                            let admission = match &step.phase {
                                Phase::Ready { admission, .. } => admission,
                                _ => &step.present.hold.admission_id,
                            };
                            step.ordinal == ordinal
                                && (step.unheld_switch(current).is_some()
                                    || current
                                        .budget_hold
                                        .as_ref()
                                        .is_some_and(|hold| &hold.admission_id == admission))
                        })
                })
        }))
    }

    fn save_key_phase(
        &self,
        session: &str,
        run: &RunRecord,
        mut step: Step,
        phase: Phase,
        abandon: Option<&Relay>,
    ) -> Result<(), Stop> {
        let sequence = step.sequence;
        let question = abandon.and_then(|_| step.search_id().map(str::to_owned));
        step.sequence += 1;
        step.phase = phase;
        let save = || {
            self.store.write(session, |tx| {
                let current = self.search_run(tx, &run.run_id, step.ordinal)?;
                let Some(mut current) = current else {
                    return Ok(((), 0));
                };
                let checks = current
                    .spend_checks
                    .as_mut()
                    .expect("an open search has checks");
                let Some(active) = checks.other_key.as_deref().filter(|active| {
                    active.sequence == sequence
                        && question
                            .as_deref()
                            .is_none_or(|id| active.search_id() == Some(id))
                }) else {
                    return Ok(((), 0));
                };
                let releases = if let Some((relay, id)) = abandon.zip(question.as_deref()) {
                    active.abandon(relay, tx, run, id, self.now())?
                } else {
                    0
                };
                checks.other_key = Some(Box::new(step));
                tx.put_run_state(&run.run_id, &current)?;
                Ok(((), releases))
            })
        };
        match abandon {
            Some(relay) => relay.commit_other_key_effect(save),
            None => save().map(|((), _)| ()),
        }
        .map_err(check_store_error)
    }

    async fn last_key_phase(
        &self,
        relay: &Relay,
        run: &RunRecord,
        step: &Step,
        limit: SpendLimit,
        exhausted: bool,
        deadline: Instant,
    ) -> Phase {
        if run.refuses_limit {
            let mut detail = SpendLimitReached::new(limit);
            detail.keys_exhausted = exhausted;
            Phase::Limit {
                detail: Box::new(detail),
            }
        } else {
            let bound = relay
                .bind_key_verdict(
                    step.present.hold.owner(),
                    &run.run_id,
                    &step.original,
                    false,
                    deadline,
                )
                .await;
            Phase::Final {
                bound,
                abandoned: None,
            }
        }
    }

    async fn after_unusable_key(
        &self,
        relay: &Relay,
        session: &str,
        run: &RunRecord,
        step: &Step,
        deadline: Instant,
    ) -> Phase {
        if step.limited.len() >= MAX_LIMITED_KEYS {
            let limit = step
                .first_limit
                .clone()
                .expect("only a refusal starts a search");
            self.last_key_phase(relay, run, step, limit, false, deadline)
                .await
        } else {
            step.next_route(session)
        }
    }

    async fn abandon_key_search(
        &self,
        relay: &Relay,
        session: &str,
        run: &RunRecord,
        step: Step,
        deadline: Instant,
    ) -> Result<(), Stop> {
        let limit = step
            .first_limit
            .clone()
            .expect("only a refusal starts a search");
        let mut phase = self
            .last_key_phase(relay, run, &step, limit, false, deadline)
            .await;
        if let Phase::Final { abandoned, .. } = &mut phase {
            *abandoned = step.search_id().map(str::to_owned);
        }
        // Retire the bound question in the same write as the final phase. An answer
        // recorded in the meantime changes the phase and wins over this snapshot.
        self.save_key_phase(session, run, step, phase, Some(relay))
    }

    pub(in crate::runner) async fn drive_key_search(
        &self,
        relay: &Arc<Relay>,
        session: &str,
        run_id: &str,
        ordinal: u64,
        plugin_request_id: Option<&str>,
        deadline: Instant,
    ) -> Result<Progress, Stop> {
        loop {
            let Some(run) = self
                .store
                .snapshot(session, |tx| self.search_run(tx, run_id, ordinal))
                .map_err(check_store_error)?
            else {
                return Ok(Progress::Stopped);
            };
            let mut step = *run
                .spend_checks
                .as_ref()
                .and_then(|checks| checks.other_key.clone())
                .expect("a live search has a step");
            let denial = |detail, owner, budget_verdict| {
                Progress::Denied(Box::new(VerdictPause {
                    ordinal,
                    plugin_request_id: plugin_request_id.map(str::to_owned),
                    question: step.original.clone(),
                    spend_limit: detail,
                    budget_verdict,
                    owner,
                }))
            };
            match &step.phase {
                Phase::Ready { choice, admission } => {
                    return Ok(Progress::Ready {
                        choice: choice.clone().map(|choice| SwitchedKey {
                            choice,
                            admission_id: admission.clone(),
                        }),
                        revision: run.spend_revision(),
                        question: Box::new(match choice {
                            Some(choice) => step.original.clone().for_key(
                                verdict_id(admission, run_id, ordinal, &choice.credential_id),
                                &choice.credential_id,
                                run.budget_hold.as_ref().map(|hold| hold.hold_id.as_str()),
                            ),
                            None => step.original.clone(),
                        }),
                    })
                }
                Phase::Limit { detail } => {
                    return Ok(denial((**detail).clone(), None, BudgetDenial::Refuse))
                }
                Phase::End { error } => return Ok(Progress::End(error.clone())),
                _ if Instant::now() >= deadline => return Ok(Progress::Wait(None)),
                _ => {}
            }
            let (phase, discarded) = match &step.phase {
                Phase::Route { ask } => match relay
                    .ask_other_key(
                        session,
                        run_id,
                        run.scope.as_ref(),
                        &step.present,
                        ask,
                        deadline,
                    )
                    .await
                {
                    Search::Grant(grant) => {
                        if !step.accepts(&grant) {
                            // An unusable grant is not evidence that there are no other keys.
                            return Ok(Progress::Wait(None));
                        }
                        // The relay recorded the grant before handing us its answer. The
                        // next read also catches a stop that landed while it was on the wire.
                        continue;
                    }
                    Search::NoKey { exhausted } => {
                        let limit = step
                            .first_limit
                            .clone()
                            .expect("only a refusal starts a search");
                        (
                            self.last_key_phase(relay, &run, &step, limit, exhausted, deadline)
                                .await,
                            None,
                        )
                    }
                    Search::Wider(detail) => (
                        self.last_key_phase(relay, &run, &step, detail.limit, false, deadline)
                            .await,
                        None,
                    ),
                    Search::Ended(error) => (Phase::End { error }, None),
                    Search::Incompatible => {
                        self.abandon_key_search(relay, session, &run, step, deadline)
                            .await?;
                        continue;
                    }
                    Search::Unsettled(wait) => {
                        if let Some(repeated) =
                            wait.repeat(ask.clone()).filter(|repeated| repeated != ask)
                        {
                            self.save_key_phase(
                                session,
                                &run,
                                step,
                                Phase::Route { ask: repeated },
                                None,
                            )?;
                        }
                        return Ok(Progress::Wait(Some(wait)));
                    }
                    Search::Unanswered => return Ok(Progress::Wait(None)),
                },
                Phase::Returning {
                    grant,
                    next,
                    hold_returned,
                } => {
                    if relay.key_router_changed(&step.present, deadline).await {
                        self.abandon_key_search(relay, session, &run, step, deadline)
                            .await?;
                        continue;
                    }
                    if let Some(hold) = grant.hold.as_ref().filter(|_| !hold_returned) {
                        if !relay
                            .release_budget_hold(
                                run.scope.as_ref(),
                                hold.owner(),
                                &hold.hold_id,
                                None,
                                true,
                                deadline.saturating_duration_since(Instant::now()),
                            )
                            .await
                        {
                            return Ok(Progress::Wait(None));
                        }
                        (
                            Phase::Returning {
                                grant: grant.clone(),
                                next: next.clone(),
                                hold_returned: true,
                            },
                            None,
                        )
                    } else {
                        if !relay
                            .return_spending_admission(&step.present, grant, deadline)
                            .await
                        {
                            return Ok(Progress::Wait(None));
                        }
                        (*next.clone(), None)
                    }
                }
                Phase::Candidate {
                    grant,
                    ask,
                    bound: None,
                } => {
                    let owner = match &grant.hold {
                        Some(hold) => Some(hold.owner().to_owned()),
                        None => relay.discover_budget_owner(deadline).await,
                    };
                    let owner = match owner {
                        Some(owner) if owner == step.present.hold.owner() => owner,
                        _ if relay.key_router_changed(&step.present, deadline).await => {
                            self.abandon_key_search(relay, session, &run, step, deadline)
                                .await?;
                            continue;
                        }
                        Some(_) => return Ok(Progress::OwnerChanged),
                        None => return Ok(Progress::Wait(None)),
                    };
                    let bound = relay
                        .bind_key_verdict(&owner, run_id, ask, true, deadline)
                        .await;
                    (
                        Phase::Candidate {
                            grant: grant.clone(),
                            ask: ask.clone(),
                            bound: Some(bound),
                        },
                        None,
                    )
                }
                Phase::First { .. }
                | Phase::Candidate { bound: Some(_), .. }
                | Phase::Final { .. } => {
                    let (ask, bound) = match &step.phase {
                        Phase::Final { bound, .. } => (&step.original, bound),
                        Phase::First { ask, bound }
                        | Phase::Candidate {
                            ask,
                            bound: Some(bound),
                            ..
                        } => (ask, bound),
                        _ => unreachable!(),
                    };
                    let candidate = match &step.phase {
                        Phase::Candidate { grant, .. } => Some(grant),
                        _ => None,
                    };
                    let final_ask = matches!(step.phase, Phase::Final { .. });
                    let abandoned = matches!(
                        step.phase,
                        Phase::Final {
                            abandoned: Some(_),
                            ..
                        }
                    );
                    let answer = relay
                        .key_verdict(run.scope.as_ref(), (session, run_id), ask, bound, deadline)
                        .await;
                    if candidate.is_some()
                        && !matches!(&answer, BudgetAnswer::Verdict(Verdict::Allow { .. }, _))
                        && relay.key_router_changed(&step.present, deadline).await
                    {
                        self.abandon_key_search(relay, session, &run, step, deadline)
                            .await?;
                        continue;
                    }
                    match answer {
                        BudgetAnswer::Verdict(
                            Verdict::Allow {
                                hold_id,
                                hold_expires_at_ms,
                            },
                            owner,
                        ) => {
                            if let Some(grant) = candidate {
                                // No limit applies to a key that is allowed without a hold, so
                                // the run goes on without one. Its later steps ask again.
                                let hold = grant.hold.clone().or_else(|| {
                                    hold_id
                                        .filter(|id| !id.is_empty())
                                        .map(|hold_id| PlacedHold {
                                            hold_id,
                                            expires_at_ms: hold_expires_at_ms.unwrap_or_else(
                                                super::super::spend_holds::unknown_hold_end,
                                            ),
                                            admission_id: grant.id.clone(),
                                            owner: Some(owner),
                                            first_step: None,
                                        })
                                });
                                self.commit_key_change(
                                    relay, session, &run, &step, grant, ask, hold,
                                )?;
                                continue;
                            } else {
                                (
                                    Phase::Ready {
                                        choice: None,
                                        admission: step.present.hold.admission_id.clone(),
                                    },
                                    None,
                                )
                            }
                        }
                        BudgetAnswer::OwnerChanged | BudgetAnswer::GoOn if abandoned => {
                            let limit = step
                                .first_limit
                                .clone()
                                .expect("only a refusal starts a search");
                            let mut error = RunError::new(
                                "permanent",
                                "the spending limit was reached",
                                super::super::spend_limit::REASON,
                            );
                            error.detail = Some(json!(SpendLimitReached::new(limit)));
                            return Ok(Progress::End(Box::new(error)));
                        }
                        BudgetAnswer::GoOn if candidate.is_none() => (
                            Phase::Ready {
                                choice: None,
                                admission: step.present.hold.admission_id.clone(),
                            },
                            None,
                        ),
                        BudgetAnswer::Verdict(verdict @ Verdict::Refuse { .. }, _) => {
                            let credential =
                                ask.credential_id().expect("key verdict has a credential");
                            let own = verdict.is_own_key_limit(credential);
                            let Verdict::Refuse { limit } = verdict else {
                                unreachable!()
                            };
                            if *limit.effective_reason()
                                == cortexkit_role_budget::RefuseReason::TotalsUnsynced
                            {
                                return Ok(Progress::Wait(Some(spend_wait::Unsettled::owner(
                                    cortexkit_role_budget::spending_unsettled_retry_pause(None),
                                ))));
                            }
                            if final_ask {
                                return Ok(denial(
                                    SpendLimitReached::new(limit),
                                    None,
                                    BudgetDenial::Refuse,
                                ));
                            }
                            if !own {
                                (
                                    self.last_key_phase(relay, &run, &step, limit, false, deadline)
                                        .await,
                                    candidate.cloned(),
                                )
                            } else {
                                if step.first_limit.is_none() {
                                    step.first_limit = Some(limit);
                                }
                                step.limited.push(credential.to_owned());
                                let phase = self
                                    .after_unusable_key(relay, session, &run, &step, deadline)
                                    .await;
                                (phase, candidate.cloned())
                            }
                        }
                        BudgetAnswer::Verdict(Verdict::Pending { limit, card_id }, owner)
                            if final_ask =>
                        {
                            return Ok(denial(
                                SpendLimitReached::new(limit).with_card_id(card_id),
                                Some(owner),
                                BudgetDenial::Pending,
                            ));
                        }
                        BudgetAnswer::Unsettled { retry_pause } => {
                            return Ok(Progress::Wait(Some(spend_wait::Unsettled::owner(
                                retry_pause,
                            ))))
                        }
                        BudgetAnswer::OwnerChanged => return Ok(Progress::OwnerChanged),
                        BudgetAnswer::GoOn | BudgetAnswer::Verdict(..) | BudgetAnswer::Wait => {
                            return Ok(Progress::Wait(None))
                        }
                    }
                }
                Phase::Ready { .. } | Phase::Limit { .. } | Phase::End { .. } => unreachable!(),
            };
            let phase = match discarded {
                Some(grant) => Phase::Returning {
                    grant,
                    next: Box::new(phase),
                    hold_returned: false,
                },
                None => phase,
            };
            self.save_key_phase(session, &run, step, phase, None)?;
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_key_change(
        &self,
        relay: &Relay,
        session: &str,
        asked: &RunRecord,
        step: &Step,
        grant: &Grant,
        question: &Question,
        hold: Option<PlacedHold>,
    ) -> Result<(), Stop> {
        let run_id = &asked.run_id;
        let choice = relay.other_key_choice(session, run_id, &step.present, grant, hold.clone());
        let installed = relay
            .commit_reasked_choice(
                session,
                run_id,
                &choice,
                Some(&step.present.hold.admission_id),
                || {
                    self.store.write(session, |tx| {
                        let mut current = self.search_run(tx, run_id, step.ordinal)?;
                        if let Some(current) = &mut current {
                            let search = current
                                .spend_checks
                                .as_ref()
                                .and_then(|checks| checks.other_key.as_ref())
                                .expect("active search");
                            if search.sequence != step.sequence {
                                return Ok((false, 0));
                            }
                            let now = self.now();
                            let mut queued = choice.store_start(tx.tx, now)?;
                            queued += step.present.store_retirement(tx.tx, run_id, now)?;
                            super::super::spend_holds::install_selection_hold(
                                tx,
                                current,
                                hold.as_ref(),
                                &grant.choice.credential_id,
                            )?;
                            let checks = current.spend_checks.as_mut().expect("active search");
                            let search = checks.other_key.as_mut().expect("active search");
                            search.phase = Phase::Ready {
                                choice: Some(grant.choice.clone()),
                                admission: grant.id.clone(),
                            };
                            search.sequence += 1;
                            checks
                                .key_retirements
                                .insert(step.ordinal, step.present.hold.admission_id.clone());
                            checks.hold_start = hold.as_ref().map(|hold| HoldStart {
                                hold_id: hold.hold_id.clone(),
                                ordinal: step.ordinal,
                            });
                            if hold.is_some() {
                                let credential = &grant.choice.credential_id;
                                checks.claude_placements.insert(
                                    placement_token(session, run_id, &grant.id, credential),
                                    ClaudePlacement {
                                        admission_id: grant.id.clone(),
                                        credential_id: credential.clone(),
                                    },
                                );
                            }
                            // A step that resumes looks for its question under the id that every
                            // step on a hold has. The one asked here can name the admission.
                            if let Some(checked) = checks.steps.get_mut(&step.key) {
                                let credential = &grant.choice.credential_id;
                                checked.save(question.clone().for_key(
                                    verdict_id(&grant.id, run_id, step.ordinal, credential),
                                    credential,
                                    hold.as_ref().map(|hold| hold.hold_id.as_str()),
                                ));
                            }
                            tx.put_run_state(run_id, current)?;
                            Ok((true, queued))
                        } else {
                            let mut grant = grant.clone();
                            grant.hold = hold;
                            let queued =
                                step.release(tx, run_id, asked.scope.as_ref(), &grant, self.now())?;
                            Ok((false, queued))
                        }
                    })
                },
            )
            .map_err(check_store_error)?;
        if installed {
            relay.record_switched_key_report(session, run_id, &grant.id, &grant.choice);
        }
        Ok(())
    }
}

pub(super) fn placement_token(
    session: &str,
    run: &str,
    admission: &str,
    credential: &str,
) -> String {
    crate::routing::request_uuid(["claude_step", session, run, admission, credential])
}
