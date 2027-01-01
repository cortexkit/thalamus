//! A send can ask for its run to end instead of waiting for a spending limit.

use super::*;
use cortexkit_role_budget::{RefuseReason, SpendLimitReached};
use cortexkit_role_llm_runner::run::RunError;

pub(super) use cortexkit_role_llm_runner::{
    errors::SPEND_LIMIT_REACHED as REASON, send::ON_SPEND_LIMIT_FIELD as FIELD,
};
/// What a send without the member asks for.
pub(super) const WAIT: &str = "wait";
const REFUSE: &str = "refuse";
pub(crate) const ACCOUNT_FOR_CARD: &str = "account_for_card";

pub(crate) fn no_card(question: &mut Value) {
    question["card"] = json!("never");
}

/// Whether the person answered no to the card of this very request. Unlike a limit that is
/// used up, that never changes by itself, so the run ends instead of waiting for room.
pub(super) fn declined(detail: Option<&SpendLimitReached>) -> bool {
    detail.is_some_and(|detail| *detail.limit.effective_reason() == RefuseReason::Declined)
}

/// Whether no model request of `run` can have left this computer: no account was ever chosen for
/// it, and nothing of it is stored. The rows of the accounts chosen for a run stay until it ends.
fn nothing_ran(tx: &store::Tx<'_>, run: &RunRecord) -> rusqlite::Result<bool> {
    let checked = run.spend_checks.as_ref();
    if run.first_reply.is_some() || checked.is_some_and(|checks| !checks.steps.is_empty()) {
        return Ok(false);
    }
    let facts = tx.run_facts(&run.lineage, &run.run_id)?;
    if facts.is_some_and(|facts| facts.completed_steps != 0) {
        return Ok(false);
    }
    tx.tx.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM harness_runner_routing_admissions
         WHERE session_ref=?1 AND run_id=?2)",
        [tx.session_ref, run.run_id.as_str()],
        |row| row.get(0),
    )
}

pub(super) fn requested(send: &Map<String, Value>) -> Result<bool, Refusal> {
    match send.get(FIELD) {
        None => Ok(false),
        Some(value) => match value.as_str() {
            Some(WAIT) => Ok(false),
            Some(REFUSE) => Ok(true),
            _ => Err(Refusal::invalid(FIELD)),
        },
    }
}

impl RunRecord {
    /// The detail of the limit the run ended at, when the person had answered no to its card.
    pub(super) fn declined_cost(&self) -> Option<&Value> {
        let error = self.error.as_ref()?;
        let declined = RefuseReason::Declined;
        (error["provider_code"] == REASON
            && error["detail"]["limit"]["reason"] == declined.as_str())
        .then(|| &error["detail"])
    }
}

impl Runner {
    pub(super) fn check_on_spend_limit(&self, send: &Map<String, Value>) -> Result<(), Refusal> {
        if send.contains_key(FIELD) && !self.takes_spend_limit_refusals() {
            return Err(Refusal::invalid(FIELD));
        }
        requested(send).map(|_| ())
    }

    pub(super) fn takes_spend_limit_refusals(&self) -> bool {
        self.spend_limit_refusals
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn set_spend_limit_refusals(&self, on: bool) {
        self.spend_limit_refusals
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// Retire the prompt and finish its run in one write. If the host already holds
    /// the prompt, leave its delivery receipt alone: the words may be in host history.
    pub(super) fn refuse_spend_before_handover(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        asked: &RunRecord,
        denial: Option<&crate::routing::RoutingSpendDenial>,
    ) -> Result<(), Refusal> {
        let ledger = self
            .ledger
            .lock()
            .map_err(|_| Refusal::transient("ledger unavailable"))?;
        let now = self.now();
        let retired = self.store.write(session_ref, |tx| {
            let Some(mut run) = tx.run_state::<RunRecord>(&asked.run_id)? else {
                return Ok(None);
            };
            if run.state != "pending" || run.cancel_requested {
                return Ok(None);
            }
            let Some(mut send) = tx
                .send::<SendRecord>(&run.send_id)?
                .filter(|send| send.state == SendState::Accepted && send.delivered.is_none())
            else {
                return Ok(None);
            };
            let retired = match tx.delivery_receipt(&send.delivery_id)? {
                Some(_) => tx.retire_unhanded(&ledger, &send.delivery_id, now)?,
                None => match send
                    .prompt
                    .as_deref()
                    .and_then(|prompt| self.delivery_request(session, &send, prompt))
                {
                    Some(request) => tx.retire_unadmitted(&ledger, request, now)?,
                    None => store::Retired::Nothing,
                },
            };
            if matches!(retired, store::Retired::Handed) {
                return Ok(None);
            }
            super::events::mark_not_delivered(&mut send, REASON);
            tx.put_send(&send.send_id, &send)?;
            self.end_at_spend_limit_in(
                tx,
                &mut run,
                denial.map(|denial| &denial.spend_limit),
                denial.map_or(&[], |denial| denial.causes.as_slice()),
            )?;
            Ok(Some(retired))
        })?;
        drop(ledger);
        if let Some(store::Retired::Now(notice)) = retired {
            notice.publish();
        }
        Ok(())
    }

    pub(super) fn end_at_spend_limit_in(
        &self,
        tx: &mut store::Tx<'_>,
        run: &mut RunRecord,
        detail: Option<&SpendLimitReached>,
        origin_causes: &[Value],
    ) -> rusqlite::Result<()> {
        let message = if declined(detail) {
            "the person didn't allow the cost"
        } else {
            "the spending limit was reached"
        };
        let mut error = RunError::new("permanent", message, REASON);
        error.detail = detail.map(|detail| json!(detail));
        error.nothing_ran = nothing_ran(tx, run)?;
        if super::causes::enabled() && !origin_causes.is_empty() {
            error.detail.get_or_insert_with(|| json!({}))["causes"] = json!(origin_causes);
        }
        run.state = "error".into();
        run.reason = None;
        run.error = Some(json!(error));
        run.restart = None;
        run.ended_at = Some(self.now());
        tx.put_run_state(&run.run_id, run)?;
        tx.event(json!({"event": "run_ended", "run_id": run.run_id, "state": "error"}));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::stand_in::{fixture, owner};
    use crate::runner::tests::send;

    /// The host can take the prompt while routing asks the Spending Tracker. A refusal that
    /// comes after that doesn't say whether the prompt arrived, so it ends nothing.
    #[tokio::test]
    async fn a_refusal_ends_no_run_whose_prompt_the_host_has() {
        let f = fixture();
        let owner = owner();
        let reference = owner.session_ref().unwrap();
        *f.host.hold_next_handoff.lock().unwrap() = true;
        let reply = f
            .call(&owner, "session.send", send("hello", "first"))
            .await
            .unwrap();
        f.handover_finished(&reference).await;
        let stored = || {
            f.runner
                .store
                .read(&reference, |tx| {
                    let run = tx
                        .run_state::<RunRecord>(reply["run_id"].as_str().unwrap())?
                        .unwrap();
                    let send = tx.send::<SendRecord>(&run.send_id)?.unwrap();
                    Ok((run, send))
                })
                .unwrap()
        };
        let (run, sent) = stored();
        assert_eq!(run.state, "pending");
        assert!(sent.state == SendState::Accepted && sent.delivered.is_none());

        let session = f.runner.session(&reference).unwrap().unwrap();
        f.runner
            .refuse_spend_before_handover(&reference, &session, &run, None)
            .unwrap();
        assert_eq!(json!(stored()), json!((run, sent)));
    }
}
