//! Operator management operation for assigning a policy to existing sessions.

use super::{decode_policy_value, FrozenPolicy};
use crate::runner::{record_patch::RecordPatch, Refusal, Runner};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;
use subc_protocol::Principal;
use thalamus_harness::session_events::SessionRef;

#[cfg(test)]
mod tests;

pub(crate) const OPERATION: &str = "session.retention_apply";
pub(crate) const MAX_SESSIONS: usize = 500;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub owner: Principal,
    pub policy: Value,
    pub sessions: Vec<SessionRef>,
    #[serde(default)]
    pub dry_run: bool,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Reply {
    pub sessions: Vec<SessionOutcome>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct SessionOutcome {
    pub session_ref: SessionRef,
    #[serde(flatten)]
    pub outcome: Outcome,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub(crate) enum Outcome {
    Applied,
    Skipped { reason: SkipReason },
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SkipReason {
    NotFound,
    Expired,
    OwnerMismatch,
    Head,
    HasPolicy,
    Released,
    Busy,
}

pub(crate) fn is_request(body: &[u8]) -> bool {
    serde_json::from_slice::<Value>(body).is_ok_and(|body| body["method"] == OPERATION)
}

pub(crate) fn decode(body: &[u8]) -> Result<Request, Refusal> {
    #[derive(Deserialize)]
    struct Body {
        params: Request,
    }
    serde_json::from_slice::<Body>(body)
        .map(|body| body.params)
        .map_err(|error| Refusal::invalid(format!("{OPERATION}: {error}")))
}

impl Runner {
    pub(crate) async fn apply_retention(&self, request: Request) -> Result<Reply, Refusal> {
        if request.sessions.len() > MAX_SESSIONS {
            return Err(Refusal::invalid("sessions"));
        }
        let policy = FrozenPolicy::starter(decode_policy_value(&request.policy)?);
        let mut sessions = Vec::with_capacity(request.sessions.len());
        let mut previewed = HashSet::new();
        for session_ref in request.sessions {
            let outcome = if previewed.contains(&session_ref) {
                Outcome::Skipped {
                    reason: SkipReason::HasPolicy,
                }
            } else {
                match self
                    .apply_session_retention(
                        session_ref.as_str(),
                        &request.owner,
                        &policy,
                        request.dry_run,
                    )
                    .await?
                {
                    Some(reason) => Outcome::Skipped { reason },
                    None => {
                        // A later occurrence in the batch would see the policy from the first.
                        if request.dry_run {
                            previewed.insert(session_ref.clone());
                        }
                        Outcome::Applied
                    }
                }
            };
            sessions.push(SessionOutcome {
                session_ref,
                outcome,
            });
        }
        Ok(Reply { sessions })
    }

    async fn apply_session_retention(
        &self,
        session_ref: &str,
        owner: &Principal,
        policy: &FrozenPolicy,
        dry_run: bool,
    ) -> Result<Option<SkipReason>, Refusal> {
        // A send may release the session lock while handing over to the host. Take
        // the send gate first so admission and the idle check cannot overlap.
        let _gate = self.send_gate(session_ref).await;
        let _guard = self.lock(session_ref).await;
        let Some(record) = self.session(session_ref)? else {
            return Ok(Some(SkipReason::NotFound));
        };
        if record.expired_at.is_some() {
            return Ok(Some(SkipReason::Expired));
        }
        if &record.owner.principal != owner {
            return Ok(Some(SkipReason::OwnerMismatch));
        }
        if record.head {
            return Ok(Some(SkipReason::Head));
        }
        if record.retention_policy.is_some() {
            return Ok(Some(SkipReason::HasPolicy));
        }
        if record.released.is_some() {
            return Ok(Some(SkipReason::Released));
        }
        if record.retention.is_some() && self.expiry(session_ref, &record).is_some() {
            return Ok(Some(SkipReason::Expired));
        }
        if !self
            .store
            .snapshot(session_ref, |tx| tx.live_runs::<Value>())?
            .is_empty()
        {
            return Ok(Some(SkipReason::Busy));
        }
        if !dry_run {
            let mut edited = record.clone();
            edited.retention_policy = Some(policy.clone());
            if self
                .write_patch(
                    session_ref,
                    &RecordPatch::between(&record, &edited),
                    |_, _| Ok(()),
                )?
                .is_none()
            {
                return Ok(Some(SkipReason::NotFound));
            }
            self.wake.notify_one();
        }
        Ok(None)
    }
}
