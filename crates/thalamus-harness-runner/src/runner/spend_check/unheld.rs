//! A run on a sign-in that is paid by use, which has no hold on the person's budget.
//!
//! No hold doesn't mean that no limit applies. The person may have set the first one while the
//! run was already at work, or the budget owner didn't answer in time when routing asked it. So
//! each main step asks the owner again, until it answers with a hold. The run's steps are checked
//! on that hold from then on.
//!
//! What the step will cost isn't known here, and the question leaves it out. An owner that takes
//! only amounts is asked about zero: it gives its hold, too, but it lets this step pass at a limit
//! that is already reached.
//!
//! When the key's own limit is reached, another key may have room. The search for one starts from
//! the hold of the present key, so the run gets a hold for zero first. The step is then checked
//! on it, and that check looks for the other key before anybody is asked.

use super::*;
use crate::routing::PlacedHold;
use crate::runner::spend_holds::unknown_hold_end;

impl Runner {
    /// Find out whether a limit applies to the run by now. Answers the revision to check the
    /// step at when the run has a hold, and `None` when it goes on without one.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn find_limit(
        &self,
        session: &str,
        run_id: &str,
        revision: u64,
        credential_id: &str,
        step: &str,
        plugin_request_id: Option<&str>,
        deadline: Instant,
        relay: Option<&Relay>,
    ) -> Result<Option<u64>, Stop> {
        let run = self
            .store
            .snapshot(session, |tx| self.spend_current(tx, run_id, revision))
            .map_err(check_store_error)??;
        if run.budget_hold.is_some() {
            return Ok(Some(revision));
        }
        let reminder = run.reminded.is_some()
            && self
                .store
                .snapshot(session, |tx| run.reminder_open(tx))
                .map_err(check_store_error)?;
        let Some((relay, admission_id)) = relay.and_then(|relay| {
            let id = relay.paid_admission(session, run_id, credential_id)?;
            Some((relay, id))
        }) else {
            return Ok(None);
        };
        let (agent, project) = run.spending_attribution();
        let for_zero = {
            let mut question = VerdictRequest::new(&admission_id, Kind::Model, 0)
                .with_credential_id(credential_id);
            (question.agent_id, question.project_id) = (agent.clone(), project.clone());
            Question::Priced(question)
        };
        let question = if relay.takes_unpriced(deadline).await {
            let mut question = UnpricedVerdictRequest::new(&admission_id, Kind::Model)
                .with_credential_id(credential_id);
            (question.agent_id, question.project_id) = (agent, project);
            Question::Unpriced(question)
        } else {
            for_zero.clone()
        };
        if run
            .restart
            .as_ref()
            .and_then(|restart| restart.spend_grant())
            .is_some_and(|grant| grant.permits_unheld(step, &question))
        {
            return Ok(None);
        }
        let quiet = reminder || run.refuses_limit || run.provisional_model_step().is_some();
        let ask = async |question: &Question, quiet: bool| {
            relay
                .budget_verdict(
                    run.scope.as_ref(),
                    (session, run_id),
                    question,
                    None,
                    quiet,
                    deadline,
                )
                .await
        };
        // Nobody is asked before another key was looked for.
        let looks = question.is_unpriced()
            && self.looks_for_another_key(&run, reminder)
            && relay.can_switch_key(session, run_id, &admission_id, credential_id);
        let mut answer = ask(&question, quiet || looks).await;
        let mut step_checked = true;
        if let (true, BudgetAnswer::Verdict(refused @ Verdict::Refuse { .. }, _)) = (looks, &answer)
        {
            let held = if refused.is_own_key_limit(credential_id) {
                Some(ask(&for_zero, true).await).filter(|held| {
                    matches!(
                        held,
                        BudgetAnswer::Verdict(
                            Verdict::Allow {
                                hold_id: Some(_),
                                ..
                            },
                            _
                        )
                    )
                })
            } else {
                None
            };
            if let Some(held) = held {
                (answer, step_checked) = (held, false);
            } else if !quiet {
                answer = ask(&question, false).await;
            }
        }
        let unsettled = match &answer {
            BudgetAnswer::Unsettled { retry_pause } => {
                Some(spend_wait::Unsettled::owner(*retry_pause))
            }
            _ => None,
        };
        let denial = match answer {
            BudgetAnswer::Verdict(
                Verdict::Allow {
                    hold_id: Some(hold_id),
                    hold_expires_at_ms,
                },
                owner,
            ) => {
                let hold = PlacedHold {
                    hold_id,
                    expires_at_ms: hold_expires_at_ms.unwrap_or_else(unknown_hold_end),
                    admission_id,
                    owner: Some(owner),
                    first_step: None,
                };
                return self
                    .take_hold(session, &run, revision, &hold, credential_id, step_checked)
                    .map(Some);
            }
            BudgetAnswer::Verdict(Verdict::Refuse { limit, .. }, _) => {
                Some((BudgetDenial::Refuse, SpendLimitReached::new(limit), None))
            }
            BudgetAnswer::Verdict(Verdict::Pending { limit, card_id, .. }, owner) => Some((
                BudgetDenial::Pending,
                SpendLimitReached::new(limit).with_card_id(card_id),
                Some(owner),
            )),
            BudgetAnswer::Wait | BudgetAnswer::Unsettled { .. } => None,
            BudgetAnswer::OwnerChanged => unreachable!("an unheld check is not bound to an owner"),
            BudgetAnswer::Verdict(..) | BudgetAnswer::GoOn => {
                return self
                    .store
                    .snapshot(session, |tx| {
                        Ok(self.spend_current(tx, run_id, revision)?.map(|_| None))
                    })
                    .map_err(check_store_error)?
            }
        };
        if run.provisional_model_step().is_some() {
            let causes = super::super::model_change::spend_failure_causes(
                denial.as_ref().map(|(_, limit, _)| limit),
            );
            if let Some(stop) = self
                .reject_model_before_request(session, &run, causes)
                .await
            {
                return Err(stop);
            }
        }
        self.store
            .write(session, |tx| {
                let mut run = match self.spend_current(tx, run_id, revision)? {
                    Ok(run) => run,
                    Err(stop) => {
                        if let Some((BudgetDenial::Pending, _, Some(owner))) = &denial {
                            self.take_back_unused_card(tx, &run, owner, question.request_id())?;
                        }
                        return Ok(Err(stop));
                    }
                };
                // The step is kept with its question, so that an allowance goes to this step
                // under whatever id the host asks for it again.
                let checks = run.spend_checks.get_or_insert_with(Checks::default);
                let ordinal = checks
                    .ordinal
                    .checked_add(1)
                    .ok_or(rusqlite::Error::InvalidQuery)?;
                checks.ordinal = ordinal;
                checks.credential_id = Some(credential_id.to_owned());
                let mut paused = StepCheck {
                    ordinal,
                    estimate: None,
                    questions: BTreeMap::new(),
                    unpriced: false,
                    unpriced_questions: BTreeMap::new(),
                    reminder,
                };
                paused.save(question.clone());
                checks.steps.insert(step.to_owned(), paused);
                let plugin_request_id = plugin_request_id.map(str::to_owned);
                let pause = match denial {
                    Some((budget_verdict, spend_limit, owner)) => {
                        SpendPause::Verdict(VerdictPause {
                            ordinal,
                            plugin_request_id,
                            question,
                            spend_limit,
                            budget_verdict,
                            owner,
                        })
                    }
                    None => SpendPause::Unchecked(UncheckedPause {
                        ask: UncheckedAsk::Verdict {
                            ordinal,
                            question: Box::new(question),
                        },
                        plugin_request_id,
                        deadline_ms: None,
                        unsettled,
                    }),
                };
                Ok(Err(self.record_spend_denial_in(tx, &mut run, pause)?))
            })
            .map_err(check_store_error)?
    }

    /// Put the run on `hold`. With `step_checked`, the owner placed it for the step in hand.
    fn take_hold(
        &self,
        session: &str,
        asked: &RunRecord,
        revision: u64,
        hold: &PlacedHold,
        credential_id: &str,
        step_checked: bool,
    ) -> Result<u64, Stop> {
        self.store
            .write(session, |tx| {
                let mut run = match self.spend_current(tx, &asked.run_id, revision)? {
                    Ok(run) => run,
                    Err(stop) => {
                        // Two steps can ask at once and be given the same hold. The first one
                        // put the run on it, so it is in use and covers this step, too.
                        let owner = self.admitted_run_in(tx)?.filter(|run| {
                            let owned = run.budget_hold.as_ref();
                            owned.is_some_and(|owned| owned.same_reservation(hold))
                        });
                        let Some(run) = owner else {
                            tx.owe_budget_release(hold, asked.scope.as_ref())?;
                            return Ok(Err(stop));
                        };
                        let goes_on = run.run_id == asked.run_id
                            && !run.cancel_requested
                            && run.spend_stop().is_none();
                        return Ok(if goes_on {
                            Ok(run.spend_revision())
                        } else {
                            Err(stop)
                        });
                    }
                };
                super::spend_holds::install_selection_hold(
                    tx,
                    &mut run,
                    Some(hold),
                    credential_id,
                )?;
                // A step that the owner has just allowed is asked about again only when its price
                // is known: without one, the second answer would say nothing new.
                let checks = run.spend_checks.get_or_insert_with(Checks::default);
                checks.hold_start = Some(HoldStart {
                    hold_id: hold.hold_id.clone(),
                    ordinal: checks.ordinal.saturating_add(u64::from(step_checked)),
                });
                let revision = checks.revision;
                tx.put_run_state(&run.run_id, &run)?;
                Ok(Ok(revision))
            })
            .map_err(check_store_error)?
    }
}
