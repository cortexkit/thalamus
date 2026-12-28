//! A changed billing identity retires a session for spending, not for reads or receipts.

use super::{Problem, SessionRecord};
use crate::runner::{events, store, Refusal, RunRecord, Runner, SendRecord};
use cortexkit_role_llm_runner::{errors, run::RunError};
use serde_json::json;

impl Problem {
    fn code(self) -> &'static str {
        match self {
            Self::Pending => errors::SCOPE_PARENT_PENDING,
            Self::Ended => errors::provider_codes::SCOPE_ENDED,
            Self::Changed => errors::BILLING_OWNER_CHANGED,
        }
    }

    fn message(self) -> &'static str {
        match self {
            Self::Pending => "The service has not confirmed whose spending limits apply yet.",
            Self::Ended => "The chat that paid for this work is no longer available.",
            Self::Changed => "The spending owner changed. Start a new chat for this work.",
        }
    }

    pub(in crate::runner) fn refusal(self) -> Refusal {
        Refusal::new(self.code(), self.message(), None)
    }

    pub(in crate::runner) fn run_error(self) -> RunError {
        let class = if self == Self::Pending {
            "transient"
        } else {
            "permanent"
        };
        RunError::new(class, self.message(), self.code())
    }
}

impl Runner {
    /// The caller holds the session lock. Commit the refusal and the interrupted
    /// runs together. A lost host acknowledgement is never proof of non-delivery.
    pub(super) fn stop_changed_owner(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<(), Refusal> {
        let now = self.now();
        let ledger = self
            .ledger
            .lock()
            .map_err(|_| Refusal::transient("ledger mutex poisoned"))?;
        let (retired, stop) = self.store.write(reference, |tx| {
            let mut retired = Vec::new();
            let mut stop = false;
            let Some(mut stored) = tx.session::<SessionRecord>()? else {
                return Ok((retired, stop));
            };
            if stored.lineage != session.lineage || stored.incarnation != session.incarnation {
                return Err(rusqlite::Error::InvalidQuery);
            }
            if !stored.billing_owner_changed {
                stored.billing_owner_changed = true;
                tx.put_session(&stored, now)?;
            }
            for mut send in tx.live_sends_on::<SendRecord>(&stored.lineage)? {
                match tx.retire_unhanded(&ledger, &send.delivery_id, now)? {
                    store::Retired::Handed => continue,
                    store::Retired::Now(notice) => retired.push(notice),
                    store::Retired::Nothing => {}
                }
                events::mark_not_delivered(&mut send, Problem::Changed.code());
                send.send_awaits = None;
                tx.put_send(&send.send_id, &send)?;
            }
            for summary in tx.live_runs_on::<RunRecord>(&stored.lineage)? {
                let Some(mut run) = tx.run::<RunRecord>(&summary.run_id)? else {
                    return Err(rusqlite::Error::InvalidQuery);
                };
                stop |= run.state == "active"
                    && !run.is_waiting_for_restart()
                    && !run.is_spend_paused();
                run.error = Some(json!(Problem::Changed.run_error()));
                run.restart = None;
                crate::runner::restart::end(tx, &mut run, now, "error", None)?;
            }
            Ok((retired, stop))
        })?;
        drop(ledger);
        for notice in retired {
            notice.publish();
        }
        self.publish_wait_status(reference, None);
        self.held_steps.wake();
        self.wake.notify_one();
        if stop {
            if let (Ok(host), Some(native)) = (self.host_for(session), &session.host) {
                let host = host.clone();
                let key = session.key.clone();
                let id = native.id.clone();
                tokio::spawn(async move {
                    let _ = host.interrupt(&key, &id).await;
                });
            }
        }
        Ok(())
    }
}
