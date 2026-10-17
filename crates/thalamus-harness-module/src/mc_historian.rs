//! Claims Magic Context summary work only when the session's plugin checks in.
//! Unfinished claims survive restart so their hidden children can be stopped and
//! deleted before the module claims more work for the same session.
mod journal;
pub mod wire;
use journal::Claim;
pub use journal::Journal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use tokio::{sync::Mutex, time::Instant};

#[cfg(test)]
mod tests;
#[cfg(test)]
mod vectors;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    pub run_id: String,
    pub attempt: u64,
    pub token: String,
}
impl Identity {
    fn matches(&self, claim: &Claim) -> bool {
        self.run_id == claim.run_id && self.attempt == claim.attempt && self.token == claim.token
    }
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Event {
    Abort {
        identity: Identity,
    },
    Opened {
        identity: Identity,
        child_id: String,
    },
    Result {
        identity: Identity,
        report: wire::Report,
        retired: bool,
    },
    Retired {
        identity: Identity,
    },
}

struct Active {
    claim: Claim,
    wire: Option<wire::Attempt>,
    heartbeat: Instant,
    deadline: Instant,
    lease_deadline: Instant,
    deadline_ms: u64,
    unknown_run: bool,
}
struct State {
    active: Option<Active>,
    next_poll: Instant,
    backoff: u64,
    host_instance: Option<String>,
    discarded: std::collections::HashSet<String>,
}
pub struct Session {
    binding: String,
    native: String,
    route: Arc<crate::mc_relay::Session>,
    journal: Arc<Journal>,
    instance: String,
    state: Mutex<State>,
}
impl Session {
    pub fn new(
        binding: String,
        native: String,
        route: Arc<crate::mc_relay::Session>,
        journal: Arc<Journal>,
    ) -> Result<Arc<Self>, crate::Error> {
        let now = Instant::now();
        // An unfinished claim's token may have been superseded while the module
        // was down. Stop its hidden OpenCode child instead of resuming that claim.
        let active = journal.unfinished(&binding)?.map(|mut claim| {
            claim.state = "retiring".into();
            Active {
                claim,
                wire: None,
                heartbeat: now,
                deadline: now,
                lease_deadline: now,
                deadline_ms: 0,
                unknown_run: false,
            }
        });
        Ok(Arc::new(Self {
            binding,
            native,
            route,
            journal,
            instance: uuid::Uuid::new_v4().to_string(),
            state: Mutex::new(State {
                active,
                next_poll: now,
                backoff: 1,
                host_instance: None,
                discarded: Default::default(),
            }),
        }))
    }
    async fn rpc(&self, request: Value) -> Result<wire::Response, crate::Error> {
        let id = uuid::Uuid::new_v4().to_string();
        let reply = self
            .route
            .request(
                &self.native,
                &id,
                wire::encode(&request)?,
                Instant::now() + Duration::from_secs(3),
            )
            .await
            .map_err(|_| "historian_route_unavailable")?;
        match reply {
            crate::mc_relay::Reply::Answer(bytes) => wire::decode(
                request["method"]
                    .as_str()
                    .ok_or("historian_method_invalid")?,
                false,
                &bytes,
            ),
            crate::mc_relay::Reply::Module(bytes) => wire::decode(
                request["method"]
                    .as_str()
                    .ok_or("historian_method_invalid")?,
                true,
                &bytes,
            ),
        }
    }
    fn save(&self, claim: &Claim) -> Result<(), crate::Error> {
        self.journal.save(&self.binding, claim)
    }
    fn command(active: &Active) -> Value {
        if active.claim.state == "retiring" {
            json!({"kind":"retire","identity":{"run_id":active.claim.run_id,"attempt":active.claim.attempt,"token":active.claim.token},"child_id":active.claim.child,"session_id":active.wire.as_ref().map(|w| &w.session_id)})
        } else if active.claim.state == "claimed" {
            json!({"kind":"run","claim":active.wire,"deadline_ms":active.deadline_ms})
        } else {
            json!({"kind":"wait"})
        }
    }
    async fn heartbeat(&self, active: &mut Active, now_ms: u64, observed_at: Instant) -> bool {
        match self
            .rpc(wire::owned(
                "heartbeat",
                &active.claim.run_id,
                &active.claim.token,
            ))
            .await
        {
            Ok(wire::Response::Heartbeat { renewal, .. }) => {
                active.heartbeat =
                    Instant::now() + Duration::from_millis(renewal.heartbeat_interval_ms.max(1));
                active.lease_deadline = active.deadline.min(
                    observed_at
                        + Duration::from_millis(renewal.claim_deadline_ms.saturating_sub(now_ms)),
                );
                Instant::now() < active.lease_deadline
            }
            Ok(wire::Response::Refused {
                refusal: wire::Refusal::UnknownRun,
                ..
            }) => {
                active.unknown_run = true;
                false
            }
            // A transport/store failure does not revoke a token. Retry only while
            // the last confirmed lease and the overall run deadline remain live.
            Err(_)
            | Ok(wire::Response::Error(wire::RpcError {
                code: wire::ErrorCode::StoreLoadFailed | wire::ErrorCode::StoreWriteFailed,
                ..
            })) => {
                active.heartbeat = Instant::now() + Duration::from_secs(1);
                Instant::now() < active.lease_deadline && Instant::now() < active.deadline
            }
            _ => false,
        }
    }
    #[cfg(test)]
    pub async fn check_in(&self, event: Option<Event>) -> Result<Value, crate::Error> {
        self.check_in_from("test-host", event).await
    }
    pub async fn check_in_from(
        &self,
        instance: &str,
        event: Option<Event>,
    ) -> Result<Value, crate::Error> {
        self.check_in_at(instance, event, crate::now().0).await
    }
    async fn check_in_at(
        &self,
        instance: &str,
        event: Option<Event>,
        now_ms: u64,
    ) -> Result<Value, crate::Error> {
        let observed_at = Instant::now();
        let mut state = self.state.lock().await;
        if state
            .host_instance
            .as_deref()
            .is_some_and(|old| old != instance)
        {
            if let Some(active) = &mut state.active {
                active.claim.state = "retiring".into();
                self.save(&active.claim)?;
            }
        }
        state.host_instance = Some(instance.into());
        if let Some(active) = &mut state.active {
            let mut finished = false;
            match event {
                Some(Event::Abort { identity }) if identity.matches(&active.claim) => {
                    active.claim.state = "retiring".into();
                }
                Some(Event::Retired { identity })
                    if identity.matches(&active.claim) && active.claim.state == "retiring" =>
                {
                    active.claim.state = "retired".into();
                    self.save(&active.claim)?;
                    finished = true;
                }
                Some(Event::Opened { identity, child_id })
                    if identity.matches(&active.claim)
                        && active.claim.state != "retiring"
                        && !child_id.is_empty()
                        && child_id.len() <= 512 =>
                {
                    active.claim.child = Some(child_id);
                    active.claim.state = "running".into();
                    self.save(&active.claim)?;
                }
                Some(Event::Result {
                    identity,
                    report,
                    retired: true,
                }) if identity.matches(&active.claim)
                    && active.claim.state == "running"
                    && report.valid() =>
                {
                    // Validate ownership immediately before reporting, including when
                    // the plugin returns between two scheduled heartbeats.
                    if Instant::now() < active.deadline
                        && self.heartbeat(active, now_ms, observed_at).await
                    {
                        let request =
                            wire::complete(&active.claim.run_id, &active.claim.token, &report)?;
                        let response = self.rpc(request).await;
                        if matches!(response, Ok(wire::Response::Complete { .. })) {
                            active.claim.state = "completed".into();
                            self.save(&active.claim)?;
                            finished = true;
                        } else {
                            active.unknown_run = matches!(
                                response,
                                Ok(wire::Response::Refused {
                                    refusal: wire::Refusal::UnknownRun,
                                    ..
                                })
                            );
                            active.claim.state = "retiring".into();
                        }
                    } else {
                        active.claim.state = "retiring".into();
                    }
                }
                _ => {}
            }
            if finished {
                state.active = None;
                state.next_poll = Instant::now() + Duration::from_secs(1);
                return Ok(json!({"kind":"wait"}));
            }
            let active = state.active.as_mut().expect("active claim");
            if active.claim.state != "retiring"
                && (Instant::now() >= active.deadline
                    || Instant::now() >= active.heartbeat
                        && !self.heartbeat(active, now_ms, observed_at).await)
            {
                active.claim.state = "retiring".into();
            }
            self.save(&active.claim)?;
            let mut command = Self::command(active);
            if command["kind"] == "retire" {
                command["session_id"] = json!(self.native);
            }
            if active.unknown_run {
                let run_id = active.claim.run_id.clone();
                state.discarded.insert(run_id);
            }
            return Ok(command);
        }
        if Instant::now() < state.next_poll {
            return Ok(json!({"kind":"wait"}));
        }
        state.next_poll = Instant::now() + Duration::from_secs(state.backoff);
        state.backoff = (state.backoff * 2).min(10);
        let wire::Response::Pending { runs, .. } = self.rpc(wire::request("pending")).await? else {
            return Ok(json!({"kind":"wait"}));
        };
        let run = runs.iter().take(128).find(|r| {
            r.session_id == self.native
                && wire::identity_valid(&r.run_id)
                && !state.discarded.contains(&r.run_id)
                && r.deadline_ms > now_ms.saturating_add(5000)
        });
        let Some(run) = run else {
            return Ok(json!({"kind":"wait"}));
        };
        let response = self.rpc(wire::claim(&run.run_id, &self.instance)).await?;
        if matches!(
            response,
            wire::Response::Refused {
                refusal: wire::Refusal::UnknownRun,
                ..
            }
        ) {
            state.discarded.insert(run.run_id.clone());
        }
        let wire::Response::Claim { attempt: wire, .. } = response else {
            return Ok(json!({"kind":"wait"}));
        };
        if wire.session_id != self.native
            || wire.run_id != run.run_id
            || !wire::identity_valid(&wire.token)
            || !wire::identity_valid(&wire.session_id)
            || wire.attempt == 0
            || wire.await_budget_ms == 0
            || wire.claim_deadline_ms <= now_ms
        {
            return Err("historian_claim_invalid".into());
        }
        let now = Instant::now();
        let deadline_ms = run
            .deadline_ms
            .min(now_ms.saturating_add(wire.await_budget_ms));
        let deadline = observed_at + Duration::from_millis(deadline_ms.saturating_sub(now_ms));
        let lease_deadline = deadline.min(
            observed_at + Duration::from_millis(wire.claim_deadline_ms.saturating_sub(now_ms)),
        );
        if now >= deadline || now >= lease_deadline {
            return Err("historian_claim_expired".into());
        }
        let active = Active {
            claim: Claim {
                run_id: wire.run_id.clone(),
                attempt: wire.attempt,
                token: wire.token.clone(),
                child: None,
                state: "claimed".into(),
            },
            heartbeat: now + Duration::from_millis(wire.heartbeat_interval_ms.max(1)),
            deadline,
            deadline_ms,
            unknown_run: false,
            lease_deadline,
            wire: Some(wire),
        };
        self.save(&active.claim)?;
        let command = Self::command(&active);
        state.active = Some(active);
        state.backoff = 1;
        Ok(command)
    }
}
