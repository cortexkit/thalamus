//! A request that only keeps a chat's prompt cache alive, on a sign-in that costs money.
//!
//! It isn't a step of a run and can go out when none is in progress, so it has no place on a
//! run's hold: each one asks the budget owner for a hold of its own. Nobody waits for it, so it
//! never asks the person for more.

use super::*;
use crate::routing::{Choice, PlacedHold};
use crate::runner::store::HeldStepUsage;
use cortexkit_role_llm_runner::run::StepUsage;
use std::time::Duration;

/// How long the owner's answer is waited for. A step has to go out at once for the person who
/// waits for it, and this request has minutes.
const WAIT: Duration = Duration::from_secs(5);

/// What the spending limits say about one request that keeps a cache alive.
#[derive(Debug, PartialEq)]
pub enum WarmSpend {
    /// It can go out, on this hold when a limit applies. The hold is given back with
    /// [`Runner::give_back_warm_hold`] once the request is over.
    Go(Option<PlacedHold>),
    /// A limit is used up.
    Refused,
    /// The budget owner didn't answer.
    Unknown,
}

impl Runner {
    /// Ask whether a request that reads `cached_tokens` from the prompt cache of `model`, on
    /// the sign-in that routing chose for the request it repeats, can go out.
    /// Nobody waits for a warm, so an unanswered check can skip it rather than
    /// sending it unasked or stopping future warms.
    pub async fn ask_warm_spend(
        &self,
        session_ref: &str,
        choice: &Choice,
        provider: &str,
        model: &str,
        cached_tokens: Option<u64>,
    ) -> WarmSpend {
        if !choice.paid_by_use() {
            return WarmSpend::Go(None);
        }
        let Ok(Some(session)) = self.session(session_ref) else {
            return WarmSpend::Unknown;
        };
        if Box::pin(self.check_parent(session_ref, &session))
            .await
            .is_err()
        {
            return WarmSpend::Unknown;
        }
        if self.tracker_absent() {
            return WarmSpend::Go(None);
        }
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let Some(relay) = relay else {
            return WarmSpend::Unknown;
        };
        let deadline = Instant::now() + WAIT;
        let price = match cached_tokens {
            Some(tokens) => {
                let mut usage = StepUsage::unreported();
                usage.input_tokens = Some(0);
                usage.cached_input_tokens = Some(tokens);
                usage.output_tokens = Some(0);
                let read = HeldStepUsage {
                    provider: provider.to_owned(),
                    model: model.to_owned(),
                    usage,
                };
                self.price_held_step(&read, WAIT / 2).await
            }
            None => None,
        };
        let attribution = session.spending_attribution();
        let scope = session.launch.scope;
        let request_id = format!("warm-{}", uuid::Uuid::new_v4());
        let question = match price {
            Some(0) => return WarmSpend::Go(None),
            Some(price) => {
                let mut question =
                    VerdictRequest::new(&request_id, Kind::Model, price.min(MAX_NANOS))
                        .with_credential_id(&choice.credential_id);
                (question.agent_id, question.project_id) = attribution;
                Question::Priced(question)
            }
            None => {
                let mut question = UnpricedVerdictRequest::new(&request_id, Kind::Model)
                    .with_credential_id(&choice.credential_id);
                (question.agent_id, question.project_id) = attribution;
                Question::Unpriced(question)
            }
        };
        match relay
            .ask_budget_owner(scope.as_ref(), None, &question, true, deadline)
            .await
        {
            BudgetAnswer::Verdict(
                Verdict::Allow {
                    hold_id,
                    hold_expires_at_ms,
                },
                owner,
            ) => {
                let hold = hold_id.zip(hold_expires_at_ms);
                WarmSpend::Go(hold.map(|(hold_id, expires_at_ms)| PlacedHold {
                    hold_id,
                    expires_at_ms,
                    admission_id: request_id,
                    owner: Some(owner),
                    first_step: None,
                }))
            }
            BudgetAnswer::Verdict(Verdict::Refuse { .. } | Verdict::Pending { .. }, _) => {
                WarmSpend::Refused
            }
            BudgetAnswer::Wait
            | BudgetAnswer::Unsettled { .. }
            | BudgetAnswer::GoOn
            | BudgetAnswer::OwnerChanged
            | BudgetAnswer::Verdict(..) => WarmSpend::Unknown,
        }
    }

    /// Give back the hold of a request that kept a cache alive, or that didn't go out after
    /// all. If the module stops before, the hold ends by itself.
    pub fn give_back_warm_hold(&self, session_ref: &str, hold: &PlacedHold) {
        if let Err(error) = self
            .store
            .write_past_gate(session_ref, |tx| tx.owe_unused_hold(hold))
        {
            tracing::warn!(target: "budget", session = %session_ref, %error, hold_id = %hold.hold_id,
                "could not queue the release of a budget hold for keeping a cache warm");
        }
    }
}
