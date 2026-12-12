//! Draining for a planned update holds sends that would start a turn. Once the host
//! is stopping, deliveries that would join a turn are held too, until the replacement
//! is ready.

use super::{held_ends::HeldHost, Error, Runner, SessionRecord};
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::Mutex, time::Duration};
use tokio::time::Instant;

#[derive(Default)]
pub(super) struct Drains(Mutex<BTreeMap<String, Drain>>);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    Draining,
    Stopping,
}

#[derive(Clone)]
struct Drain {
    host: HeldHost,
    reason: String,
    deadline: Instant,
    deadline_ms: u64,
    phase: Phase,
}

#[derive(Default)]
struct Work {
    running_turns: usize,
    held_sends: usize,
    busy: Vec<String>,
    held: Vec<String>,
}

impl Runner {
    pub(super) fn has_host_drains(&self) -> bool {
        !self
            .host_drains
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    }

    pub(crate) fn begin_host_drain(
        &self,
        name: &str,
        host: HeldHost,
        reason: String,
        max: Duration,
    ) {
        let mut drains = self.host_drains.0.lock().unwrap_or_else(|p| p.into_inner());
        drains.entry(name.to_owned()).or_insert_with(|| {
            let deadline_ms = self.now().saturating_add(max.as_millis() as u64);
            tracing::info!(target: "host_drain", host = name, %reason, deadline_ms, "host update drain started");
            Drain {
                host,
                reason,
                deadline: Instant::now() + max,
                deadline_ms,
                phase: Phase::Draining,
            }
        });
    }

    /// Draining holds new turns; stopping also fences deliveries that would join a turn.
    pub(super) fn host_drain_phase(&self, session: &SessionRecord) -> Option<Phase> {
        self.host_drains
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .find(|drain| drain.host.runs(session))
            .map(|drain| drain.phase)
    }

    fn host_drain(&self, name: &str) -> Option<Drain> {
        self.host_drains
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(name)
            .cloned()
    }

    pub(crate) fn host_drain_deadline(&self, name: &str) -> Option<Instant> {
        self.host_drain(name).map(|drain| drain.deadline)
    }

    #[cfg(test)]
    pub(super) fn expire_host_drain(&self, name: &str) {
        let mut drains = self.host_drains.0.lock().unwrap();
        let drain = drains.get_mut(name).expect("the host is draining");
        drain.deadline = Instant::now();
        drain.deadline_ms = self.now();
    }

    pub(crate) fn host_drain_idle(&self, name: &str) -> Result<bool, Error> {
        Ok(match self.host_drain(name) {
            Some(drain) => self.drain_work(&drain.host)?.busy.is_empty(),
            None => false,
        })
    }

    pub(crate) fn stopping_for_host_update(&self, name: &str, bound: bool) {
        let mut drains = self.host_drains.0.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(drain) = drains
            .get_mut(name)
            .filter(|drain| drain.phase == Phase::Draining)
        {
            drain.phase = Phase::Stopping;
            let outcome = if bound { "bound" } else { "drained" };
            tracing::info!(target: "host_drain", host = name, %outcome, "host update replacing host");
        }
    }

    pub(crate) async fn interrupt_host_drain(&self, name: &str) -> Result<(), Error> {
        let Some(drain) = self.host_drain(name) else {
            return Ok(());
        };
        // Sessions are independent. A slow abort must not prevent another session's abort
        // from reaching the shared server. The proven host stop settles the interrupted runs.
        let mut interrupts = tokio::task::JoinSet::new();
        for reference in self.drain_work(&drain.host)?.busy {
            let runner = self.self_ref.clone();
            interrupts.spawn(async move {
                if let Some(runner) = runner.upgrade() {
                    let mut guard = Some(runner.lock(&reference).await);
                    if let Ok(Some(session)) = runner.session(&reference) {
                        if let Err(error) = runner.interrupt_host(&reference, &mut guard, &session).await {
                            tracing::warn!(target: "host_drain", session = %reference, ?error, "planned host update could not interrupt the turn");
                        }
                    }
                }
            });
        }
        while interrupts.join_next().await.is_some() {}
        Ok(())
    }

    pub(crate) fn finish_host_drain(&self, name: &str) {
        let removed = self
            .host_drains
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(name);
        if let Some(drain) = removed {
            self.host_ready();
            if let Ok(work) = self.drain_work(&drain.host) {
                for reference in work.held {
                    let runner = self.self_ref.clone();
                    tokio::spawn(async move {
                        if let Some(runner) = runner.upgrade() {
                            runner.observe(&reference).await;
                        }
                    });
                }
            }
        }
    }

    pub(crate) fn host_drain_health(&self) -> Value {
        let drains = self
            .host_drains
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        Value::Object(
            drains
                .into_iter()
                .map(|(name, drain)| {
                    let work = self.drain_work(&drain.host).ok();
                    (
                        name,
                        json!({
                            "reason": drain.reason,
                            "deadline_ms": drain.deadline_ms,
                            "running_turns": work.as_ref().map(|work| work.running_turns),
                            "held_sends": work.as_ref().map(|work| work.held_sends),
                        }),
                    )
                })
                .collect(),
        )
    }

    fn drain_work(&self, host: &HeldHost) -> Result<Work, Error> {
        let mut work = Work::default();
        for reference in self.store.outstanding_turn_session_refs()? {
            let Some((turns, held)) = self.store.sweep_facts(&reference, |tx, session| {
                let Some(session) =
                    session.filter(|s| host.runs_on(&s.harness, s.content.as_ref()))
                else {
                    return Ok(None);
                };
                if session.expired_at.is_none() && !tx.has_window_on(&session.lineage)? {
                    return Ok(None);
                }
                tx.drain_counts(&session.lineage).map(Some)
            })?
            else {
                continue;
            };
            work.running_turns += turns;
            work.held_sends += held;
            if turns != 0 {
                work.busy.push(reference.clone());
            }
            if held != 0 {
                work.held.push(reference);
            }
        }
        Ok(work)
    }
}
