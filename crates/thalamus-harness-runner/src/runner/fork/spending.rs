use super::*;
use crate::management::SessionScope;
use crate::routing::{BudgetAnswer, PlacedHold, VERDICT_WAIT};
use crate::runner::{spend_check, spend_holds::unknown_hold_end, spend_wait, store::HeldStepUsage};
use cortexkit_role_budget::{
    Kind, SpendLimitReached, Verdict, VerdictRequest, SPEND_LIMIT_REACHED,
};
use tokio::time::Instant;

pub(super) fn is_budget_refusal(refusal: &Refusal) -> bool {
    refusal.code == SPEND_LIMIT_REACHED
        && refusal
            .detail
            .as_ref()
            .is_some_and(|detail| detail["limit"].is_object())
}

impl FlightRecord {
    /// Silence is not proof that a granted request went unspent. Leave its hold to
    /// expire if the host could have begun a reply that we cannot account for.
    fn has_unsettled_budget_step(&self) -> bool {
        (1..=self.steps).any(|step| !self.settled_steps.contains(&step))
    }
}

impl crate::runner::store::Tx<'_> {
    pub(in crate::runner) fn owe_fork_budget_release(
        &self,
        record: &FlightRecord,
        answered: bool,
    ) -> rusqlite::Result<()> {
        if let Some(hold) = &record.budget_hold {
            if answered || !record.has_unsettled_budget_step() {
                let scope = self.chat_scope()?;
                self.owe_ended_budget_release(hold, scope.as_ref(), &record.run_id)?;
            }
        }
        Ok(())
    }

    /// Give back a hold that was placed beside the chat's runs, for a side question or to keep
    /// its cache warm, and so under the chat's own scope.
    pub(in crate::runner) fn owe_unused_hold(
        &self,
        hold: &crate::routing::PlacedHold,
    ) -> rusqlite::Result<()> {
        self.owe_budget_release(hold, self.chat_scope()?.as_ref())
    }

    fn chat_scope(&self) -> rusqlite::Result<Option<SessionScope>> {
        let session = self.session::<SessionRecord>()?;
        Ok(session.and_then(|session| session.launch.scope))
    }
}

impl Runner {
    pub(super) fn fork_refused_attempt(
        &self,
        fork: &ForkRecord,
        ask_id: &str,
        run_id: &str,
        forget: bool,
    ) -> Result<(), Refusal> {
        self.store.write(&fork.session_ref, |tx| {
            let Some(mut ask) = tx.fork_ask::<AskRecord>(&fork.fork_id, ask_id)? else {
                return Ok(());
            };
            let Some(record) = ask.flight.take().filter(|record| record.run_id == run_id) else {
                return Ok(());
            };
            tx.owe_fork_budget_release(&record, false)?;
            if forget {
                tx.remove_fork_ask(&fork.fork_id, ask_id)
            } else {
                tx.put_fork_ask(&fork.fork_id, ask_id, &ask)
            }
        })?;
        Ok(())
    }

    /// Once routing has been asked to admit the fork, finish the call even if the host stops waiting.
    /// A hold in a late answer still needs an owner or a queued release.
    pub(super) async fn fork_admit_live(&self, flight: &Arc<Flight>) -> Result<(), Refusal> {
        let runner = self
            .self_ref
            .upgrade()
            .ok_or_else(|| Refusal::transient("the runner is stopping"))?;
        let flight = flight.clone();
        tokio::spawn(async move {
            let result = runner.fork_admit(&flight).await;
            if *flight.stop.borrow() {
                if let Some(admitted) = flight.take_admission() {
                    runner.fork_release(&admitted.module, &admitted.admission_id, &flight.run_id);
                }
            }
            result
        })
        .await
        .map_err(|_| Refusal::transient("the fork's routing exchange failed"))?
    }

    /// A legacy request has no step callback after its initial setup. Store the grant
    /// before returning control to the sender so a restart can distinguish it from setup.
    pub fn fork_grant_legacy_step(&self, flight: &Flight) -> Result<(), Refusal> {
        let stopped = || Refusal::new(NOT_ASKING, "the fork's run has stopped", None);
        if *flight.stop.borrow() {
            return Err(stopped());
        }
        if flight
            .admitted()
            .is_none_or(|admitted| admitted.budget_hold.is_none())
        {
            return Ok(());
        }
        let granted = self.store.write(&flight.session_ref, |tx| {
            tx.update_fork_flight(flight, |_, record| {
                record.steps = 1;
                Ok(true)
            })
        })?;
        if !granted {
            return Err(stopped());
        }
        Ok(())
    }

    pub(super) fn owe_losing_fork_hold(
        &self,
        flight: &Flight,
        admitted: &crate::routing::ForkAdmitted,
    ) {
        if let Some(hold) = &admitted.budget_hold {
            if let Err(error) = self
                .store
                .write_past_gate(&flight.session_ref, |tx| tx.owe_unused_hold(hold))
            {
                tracing::warn!(target: "budget", %error, hold_id = %hold.hold_id,
                    "could not queue release of an unused fork budget hold");
            }
        }
    }

    /// The host proved this particular grant did not send a request, or the provider
    /// refused it before answering. This fact is useful even if the ask is stopping.
    pub fn fork_step_not_bought(&self, flight: &Flight, step: u64) -> Result<(), Refusal> {
        self.store.write(&flight.session_ref, |tx| {
            tx.update_fork_flight(flight, |_, record| {
                Ok(record.budget_hold.is_some()
                    && step != 0
                    && step <= record.steps
                    && record.settled_steps.insert(step))
            })
        })?;
        Ok(())
    }

    pub(super) async fn check_fork_spend(
        &self,
        flight: &Flight,
        deadline: Instant,
    ) -> Result<Option<PlacedHold>, Refusal> {
        let Some(admitted) = flight.admitted() else {
            return Ok(None);
        };
        if admitted.budget_hold.is_none() && !admitted.account.paid_by_use() {
            return Ok(None);
        }
        let Some(relay) = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        else {
            return Ok(admitted.budget_hold);
        };
        let preceding = flight.steps();
        let ordinal = preceding + 1;
        let stopped = || Refusal::new(NOT_ASKING, "the fork's run has stopped", None);
        let plan = self.store.snapshot(&flight.session_ref, |tx| {
            let Some(mut record) = tx
                .fork_ask::<AskRecord>(&flight.fork_id, &flight.ask_id)?
                .and_then(|ask| ask.flight)
                .filter(|record| {
                    record.run_id == flight.run_id
                        && record.admission.as_ref().is_some_and(|(id, module)| {
                            id == &admitted.admission_id && module == &admitted.module
                        })
                })
            else {
                return Ok(None);
            };
            let saved = record.budget_questions.remove(&ordinal);
            let previous = record
                .reports
                .remove(&preceding)
                .map(|report| HeldStepUsage {
                    provider: report.provider,
                    model: report.model,
                    usage: report.usage.into(),
                });
            Ok(Some((
                tx.session::<SessionRecord>()?,
                record.budget_hold,
                saved,
                previous,
            )))
        })?;
        let (session, hold, saved, previous) = plan.ok_or_else(stopped)?;
        let deadline = deadline.min(flight.spend_deadline.get().copied().unwrap_or(deadline));
        let until =
            deadline.min(Instant::now() + std::time::Duration::from_millis(spend_wait::BOUND_MS));
        let deadline = deadline.min(Instant::now() + VERDICT_WAIT);
        let session = session.as_ref().ok_or_else(stopped)?;
        Box::pin(self.check_parent(&flight.session_ref, session)).await?;
        let scope = session.launch.scope.as_ref();
        let hold = if let Some(hold) = hold {
            hold
        } else {
            let mut request = VerdictRequest::new(&admitted.admission_id, Kind::Model, 0)
                .with_credential_id(&admitted.account.credential_id);
            (request.agent_id, request.project_id) = session.spending_attribution();
            let question = spend_check::Question::Priced(request);
            let answer = self
                .fork_spend_verdict(&relay, scope, flight, (&question, None), deadline, until)
                .await?;
            if let BudgetAnswer::Verdict(
                Verdict::Allow {
                    hold_id: Some(hold_id),
                    hold_expires_at_ms,
                },
                owner,
            ) = answer
            {
                let hold = PlacedHold {
                    hold_id,
                    expires_at_ms: hold_expires_at_ms.unwrap_or_else(unknown_hold_end),
                    admission_id: admitted.admission_id.clone(),
                    owner: Some(owner),
                    first_step: None,
                };
                let saved = self.store.write_past_gate(&flight.session_ref, |tx| {
                    let saved = tx.update_fork_flight(flight, |_, record| {
                        if record.steps != preceding
                            || record.budget_hold.is_some()
                            || !record
                                .admission
                                .as_ref()
                                .is_some_and(|(id, _)| id == &admitted.admission_id)
                        {
                            return Ok(false);
                        }
                        record.budget_hold = Some(hold.clone());
                        Ok(true)
                    })?;
                    if !saved {
                        tx.owe_unused_hold(&hold)?;
                    }
                    Ok(saved)
                })?;
                saved.then_some(hold).ok_or_else(stopped)?
            } else {
                return fork_verdict(answer, None);
            }
        };
        let question = match saved {
            Some(question) => question,
            None => {
                let price = match previous {
                    Some(step) => {
                        self.price_held_step(
                            &step,
                            deadline.saturating_duration_since(Instant::now()),
                        )
                        .await
                    }
                    None => None,
                };
                let Some(question) = spend_check::Question::for_hold(
                    &hold,
                    &flight.run_id,
                    ordinal,
                    &admitted.account.credential_id,
                    session.spending_attribution(),
                    price,
                    true,
                ) else {
                    return Ok(Some(hold));
                };
                let saved = self.store.write(&flight.session_ref, |tx| {
                    tx.update_fork_flight(flight, |_, record| {
                        if record.budget_hold.as_ref() != Some(&hold) || record.steps != preceding {
                            return Ok(false);
                        }
                        record.budget_questions.insert(ordinal, question.clone());
                        Ok(true)
                    })
                })?;
                if !saved {
                    return Err(stopped());
                }
                question
            }
        };
        let answer = self
            .fork_spend_verdict(
                &relay,
                scope,
                flight,
                (&question, Some(hold.owner())),
                deadline,
                until,
            )
            .await?;
        fork_verdict(answer, Some(hold))
    }

    async fn fork_spend_verdict(
        &self,
        relay: &crate::routing::Relay,
        scope: Option<&SessionScope>,
        flight: &Flight,
        (question, owner): (&spend_check::Question, Option<&str>),
        first: Instant,
        until: Instant,
    ) -> Result<BudgetAnswer, Refusal> {
        let run = (flight.session_ref.as_str(), flight.run_id.as_str());
        let ask = |deadline| relay.budget_verdict(scope, run, question, owner, true, deadline);
        let mut answer = ask(first).await;
        if matches!(answer, BudgetAnswer::Wait) {
            answer = self
                .retry_spend_check(&flight.session_ref, until, |deadline| async move {
                    let answer = ask(deadline).await;
                    (!matches!(answer, BudgetAnswer::Wait)).then_some(answer)
                })
                .await
                .ok_or_else(|| spend_wait::refusal(false))?;
        }
        let BudgetAnswer::Unsettled { retry_pause } = answer else {
            return Ok(answer);
        };
        let until = spend_wait::unsettled_until(until);
        let mut retry_ms = retry_pause.as_millis() as u64;
        while let Some(deadline) = spend_wait::after_unsettled(until, retry_ms).await {
            let answer = tokio::time::timeout_at(until, ask(deadline)).await;
            match answer {
                Ok(BudgetAnswer::Unsettled { retry_pause }) => {
                    retry_ms = retry_pause.as_millis() as u64
                }
                Ok(BudgetAnswer::Wait | BudgetAnswer::GoOn) => {}
                Ok(answer) if Instant::now() < until => return Ok(answer),
                _ => break,
            }
        }
        Err(spend_wait::refusal(true))
    }
}

fn fork_verdict(
    answer: BudgetAnswer,
    hold: Option<PlacedHold>,
) -> Result<Option<PlacedHold>, Refusal> {
    let limit = match answer {
        BudgetAnswer::Verdict(Verdict::Refuse { limit, .. }, _) => SpendLimitReached::new(limit),
        BudgetAnswer::Verdict(Verdict::Pending { limit, card_id, .. }, _) => {
            SpendLimitReached::new(limit).with_card_id(card_id)
        }
        BudgetAnswer::Wait | BudgetAnswer::OwnerChanged => return Err(spend_wait::refusal(false)),
        BudgetAnswer::Unsettled { .. } => return Err(spend_wait::refusal(true)),
        BudgetAnswer::Verdict(..) | BudgetAnswer::GoOn => return Ok(hold),
    };
    Err(Refusal::new(
        SPEND_LIMIT_REACHED,
        "the side question reached the spending limit",
        Some(json!(limit)),
    ))
}
