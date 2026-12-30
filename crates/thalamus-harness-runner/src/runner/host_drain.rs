//! Draining for a planned update holds sends that would start a turn. Once the host
//! is stopping, deliveries that would join a turn are held too, until the replacement
//! is ready.

use super::{held_ends::HeldHost, store::Tx, Error, Runner, SendRecord, SessionRecord};
use cortexkit_role_llm_runner::{awaits::RunAwaits, delivery_order::Mode};
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::Mutex, time::Duration};
use thalamus_harness::ledger::ReceiptState;
use tokio::time::Instant;

// Allow 60 seconds for replacement: Pi budgets 20 seconds to stop and 30 to
// attach, leaving 10 for launch and observation. This is a reader's stuck-wait
// threshold, not a new timeout on the host or a promise to start the run.
const START_ALLOWANCE_MS: u64 = 60_000;

// What `interrupt_host_drain` spends on a session's running calls before it interrupts the
// turn: the provider's window to hand a call back, with a margin for the host to record the
// reply, then the time the host gets to record that a call left over may have run.
const HAND_BACK_WITHIN: Duration =
    Duration::from_millis(cortexkit_role_tool_provider::CALL_YIELD_DEADLINE_MS + 1_000);
const RECORD_WITHIN: Duration = Duration::from_secs(2);
/// The longest `interrupt_host_drain` can take before its first interrupt goes out.
pub const CALLS_SETTLE_WITHIN: Duration =
    Duration::from_millis(HAND_BACK_WITHIN.as_millis() as u64 + RECORD_WITHIN.as_millis() as u64);
const RUNNER_RESTART: &str = "runner_restart";

#[derive(Default)]
pub(super) struct Drains(
    Mutex<BTreeMap<String, Drain>>,
    /// Until when a drain held sends.
    Mutex<Held>,
);

#[derive(Default)]
struct Held {
    /// By host, when its last drain ended.
    drained: BTreeMap<String, (HeldHost, u64)>,
    /// By session, when this process took over sends that were held as the last one stopped.
    taken_over: BTreeMap<String, u64>,
}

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
    since_ms: u64,
    stopping_at_ms: Option<u64>,
    phase: Phase,
}

impl Drain {
    fn wait(&self, send: &SendRecord) -> RunAwaits {
        RunAwaits::runner_restart(
            wait_since(send, self.since_ms),
            self.stopping_at_ms
                .unwrap_or(self.deadline_ms)
                .min(self.deadline_ms)
                .saturating_add(START_ALLOWANCE_MS),
        )
    }
}

/// A wait of its own, which neither the drain nor its end changes.
fn waits_for_its_account(send: &SendRecord) -> bool {
    let wait = send.send_awaits.as_deref();
    wait.is_some_and(super::plan_wait::is_account_wait)
}

fn wait_since(send: &SendRecord, fence_since: u64) -> u64 {
    send.send_awaits
        .as_ref()
        .map_or(send.accepted_at.max(fence_since), |wait| wait.since_ms)
}

fn can_hold_start(send: &SendRecord, joins_allowed: bool) -> bool {
    use super::SendState;
    send.state == SendState::Accepted
        && send.delivered.is_none()
        && send.not_delivered.is_none()
        && send.prompt.is_some()
        && (if send.delivery.is_empty() {
            send.ordered.as_ref().is_some_and(|order| {
                !order.withdraw_requested
                    && order.modes.contains(&Mode::IdleStart)
                    && (!joins_allowed || order.modes.iter().all(|mode| *mode == Mode::IdleStart))
            })
        } else {
            send.delivery_id.ends_with(":start")
        })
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

    /// Whether this began the drain: the host may be draining already.
    pub fn begin_host_drain(
        &self,
        name: &str,
        host: HeldHost,
        reason: String,
        max: Duration,
    ) -> bool {
        let mut drains = self.host_drains.0.lock().unwrap_or_else(|p| p.into_inner());
        if let std::collections::btree_map::Entry::Vacant(entry) = drains.entry(name.to_owned()) {
            let since_ms = self.now();
            let deadline_ms = since_ms.saturating_add(max.as_millis() as u64);
            tracing::info!(target: "host_drain", host = name, %reason, deadline_ms, "host update drain started");
            let drain = entry
                .insert(Drain {
                    host,
                    reason,
                    deadline: Instant::now() + max,
                    deadline_ms,
                    since_ms,
                    stopping_at_ms: None,
                    phase: Phase::Draining,
                })
                .clone();
            drop(drains);
            self.refresh_drain_waits(&drain.host);
            return true;
        }
        false
    }

    /// Begin a drain only if no turn runs on `host`, for a caller that replaces it at once.
    /// Otherwise nothing is held back, and the answer is no.
    pub fn begin_host_drain_if_idle(
        &self,
        name: &str,
        host: HeldHost,
        reason: String,
        max: Duration,
    ) -> bool {
        let idle = || {
            self.drain_work(&host)
                .is_ok_and(|work| work.busy.is_empty())
        };
        if !idle() || !self.begin_host_drain(name, host.clone(), reason, max) {
            return false;
        }
        // A turn may have started before the drain could hold it back.
        let still = idle();
        if !still {
            self.finish_host_drain(name);
        }
        still
    }

    /// Draining holds new turns; stopping also fences deliveries that would join a turn.
    ///
    /// A session whose program may start no turn because of the model catalog's trust state
    /// holds its accepted sends the same way, drain or not: they go out once the program was
    /// replaced, or end when their turn is due ([`Runner::end_sends_for_catalog`]).
    pub(super) fn host_drain_phase(&self, session: &SessionRecord) -> Option<Phase> {
        self.host_drains
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .find(|drain| drain.host.runs(session))
            .map(|drain| drain.phase)
            .or_else(|| self.catalog_holds(session).then_some(Phase::Draining))
    }

    /// Until when a drain held the session's sends, which never counts toward the time a
    /// send may wait for a host that is away. 0 when none did.
    pub(super) fn drain_held_until(&self, reference: &str, session: &SessionRecord) -> u64 {
        let held = self.host_drains.1.lock().unwrap_or_else(|p| p.into_inner());
        held.drained
            .values()
            .filter(|(host, _)| host.runs(session))
            .map(|(_, at)| *at)
            .chain(held.taken_over.get(reference).copied())
            .max()
            .unwrap_or(0)
    }

    fn session_drain(&self, session: &SessionRecord) -> Option<Drain> {
        self.host_drains
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .find(|drain| drain.host.runs(session))
            .cloned()
    }

    pub(super) fn admitted_drain_wait(
        &self,
        session: &SessionRecord,
        send: &SendRecord,
        busy: bool,
    ) -> Option<RunAwaits> {
        let drain = self.session_drain(session)?;
        can_hold_start(send, busy && drain.phase == Phase::Draining).then(|| drain.wait(send))
    }

    pub(super) fn mark_drain_wait(
        &self,
        reference: &str,
        session: &SessionRecord,
        send_id: &str,
    ) -> Result<(), Error> {
        self.store.write(reference, |tx| {
            let Some(drain) = self.session_drain(session) else {
                return Ok(());
            };
            if let Some(send) = tx.send::<SendRecord>(send_id)? {
                if can_hold_start(&send, false)
                    && !waits_for_its_account(&send)
                    && tx.delivery_receipt(&send.delivery_id)?.is_none()
                {
                    tx.set_send_awaits(send_id, Some(&drain.wait(&send)))?;
                }
            }
            Ok(())
        })
    }

    fn refresh_drain_waits(&self, host: &HeldHost) {
        let result = (|| -> Result<(), Error> {
            for reference in self.drain_work(host)?.held {
                self.store.write(&reference, |tx| {
                    let Some(session) = tx.session::<SessionRecord>()? else {
                        return Ok(());
                    };
                    if let Some(drain) = self.session_drain(&session) {
                        Self::refresh_start_waits(tx, &session, Some(&drain), None)?;
                    }
                    Ok(())
                })?;
            }
            Ok(())
        })();
        if let Err(error) = result {
            tracing::warn!(target: "host_drain", ?error, "could not update queued send waits");
        }
    }

    pub(super) fn mark_recovering_sends(
        &self,
        tx: &Tx<'_>,
        session: &SessionRecord,
    ) -> rusqlite::Result<()> {
        let drain = self.session_drain(session);
        let now = self.now();
        if !tx.send_wait_ids()?.is_empty() {
            self.host_drains
                .1
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .taken_over
                .entry(tx.session_ref.to_owned())
                .or_insert(now);
        }
        Self::refresh_start_waits(tx, session, drain.as_ref(), Some(now))
    }

    pub(super) fn finish_recovery_send_waits(&self, reference: &str) -> Result<(), Error> {
        if !self
            .store
            .snapshot(reference, |tx| Ok(!tx.send_wait_ids()?.is_empty()))?
        {
            return Ok(());
        }
        self.store.write(reference, |tx| {
            let Some(session) = tx.session::<SessionRecord>()? else {
                return Ok(());
            };
            if self.host_drain_phase(&session).is_none() {
                for id in tx.send_wait_ids()? {
                    let send = tx.send::<SendRecord>(&id)?;
                    if !send.as_ref().is_some_and(waits_for_its_account) {
                        tx.set_send_awaits(&id, None)?;
                    }
                }
            }
            Ok(())
        })
    }

    fn refresh_start_waits(
        tx: &Tx<'_>,
        session: &SessionRecord,
        drain: Option<&Drain>,
        recovering_since: Option<u64>,
    ) -> rusqlite::Result<()> {
        let (running, held) = tx.drain_counts(&session.lineage)?;
        if held == 0 {
            return Ok(());
        }
        let busy = running != 0;
        let mut recovery_start = recovering_since.filter(|_| !busy && !session.parked);
        for send in tx.live_sends_on::<SendRecord>(&session.lineage)? {
            if waits_for_its_account(&send) {
                continue;
            }
            let joins_allowed = busy && drain.is_none_or(|drain| drain.phase == Phase::Draining);
            let eligible = session.ended_reason.is_none()
                && session.expired_at.is_none()
                && can_hold_start(&send, joins_allowed)
                && (send.delivery.is_empty()
                    || tx
                        .run_state::<super::read::RunMeta>(&send.run_id)?
                        .is_some_and(|run| run.state == "pending" && run.send_id == send.send_id))
                && tx
                    .delivery_receipt(&send.delivery_id)?
                    .is_none_or(|receipt| {
                        drain.is_none() && receipt.state == ReceiptState::Accepted
                    });
            let wait = if !eligible {
                None
            } else if let Some(drain) = drain {
                Some(drain.wait(&send))
            } else {
                // Recovery is the obstacle only for the next turn, not every send
                // queued behind it. Later sends will wait for that turn as usual.
                recovery_start.take().map(|since| {
                    RunAwaits::runner_restart(
                        wait_since(&send, since),
                        since.saturating_add(START_ALLOWANCE_MS),
                    )
                })
            };
            if send.send_awaits.as_deref() != wait.as_ref() {
                tx.set_send_awaits(&send.send_id, wait.as_ref())?;
            }
        }
        Ok(())
    }

    fn host_drain(&self, name: &str) -> Option<Drain> {
        self.host_drains
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(name)
            .cloned()
    }

    pub fn host_drain_deadline(&self, name: &str) -> Option<Instant> {
        self.host_drain(name).map(|drain| drain.deadline)
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn expire_host_drain(&self, name: &str) {
        let mut drains = self.host_drains.0.lock().unwrap();
        let drain = drains.get_mut(name).expect("the host is draining");
        drain.deadline = Instant::now();
        drain.deadline_ms = self.now();
        let host = drain.host.clone();
        drop(drains);
        self.refresh_drain_waits(&host);
    }

    pub fn host_drain_idle(&self, name: &str) -> Result<bool, Error> {
        Ok(match self.host_drain(name) {
            Some(drain) => self.drain_work(&drain.host)?.busy.is_empty(),
            None => false,
        })
    }

    /// Whether `host` has a turn running or a message waiting to be sent, drain or not.
    pub fn host_has_work(&self, host: &HeldHost) -> Result<bool, Error> {
        let work = self.drain_work(host)?;
        Ok(work.running_turns != 0 || work.held_sends != 0)
    }

    pub fn stopping_for_host_update(&self, name: &str, bound: bool) {
        let mut drains = self.host_drains.0.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(drain) = drains
            .get_mut(name)
            .filter(|drain| drain.phase == Phase::Draining)
        {
            drain.phase = Phase::Stopping;
            drain.stopping_at_ms = Some(self.now().min(drain.deadline_ms));
            let outcome = if bound { "bound" } else { "drained" };
            tracing::info!(target: "host_drain", host = name, %outcome, "host update replacing host");
            let host = drain.host.clone();
            drop(drains);
            self.refresh_drain_waits(&host);
        }
    }

    pub async fn interrupt_host_drain(&self, name: &str) -> Result<(), Error> {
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
                    // Held until the interrupt went out: no call starts in between.
                    let _stopped = runner.settle_calls_before_stop(&reference).await;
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

    /// Give every running tool call of session `reference` a result its host records, before
    /// that host is stopped. An interrupt instead ends a call as cancelled and the reply that
    /// asked for it as aborted, although the tool may have done its work.
    ///
    /// Each provider is first asked to hand its call back: a command then goes on in the
    /// background and its result reaches the session later. A call no provider hands back is
    /// answered that it may have run. The session starts no call until the returned guard is
    /// dropped.
    pub(super) async fn settle_calls_before_stop(
        &self,
        reference: &str,
    ) -> super::shutdown_tools::StoppedCalls {
        let open = || -> Result<Vec<String>, Error> {
            Ok(self
                .open_tool_calls_of(reference)?
                .into_iter()
                .map(|record| record.call_key)
                .collect())
        };
        let running = open().unwrap_or_else(|error| {
            tracing::warn!(target: "host_drain", session = %reference, ?error,
                "could not read the running tool calls before a host update");
            Vec::new()
        });
        if !running.is_empty() {
            let id = self
                .session(reference)
                .ok()
                .flatten()
                .and_then(|session| session.host)
                .map(|host| host.id.0);
            if let (Some(provider), Some(id)) = (self.plan_provider(), id) {
                let until = Instant::now() + HAND_BACK_WITHIN;
                crate::native_tools::hand_back(&provider, &id, RUNNER_RESTART);
                self.calls_recorded(reference, &running, until).await;
            }
        }
        let until = Instant::now() + RECORD_WITHIN;
        let stopped = self.shutdown_tools.stop_session(reference, until);
        // A call the turn started while the others were handed back is answered here too.
        let left = open().unwrap_or_default();
        if !running.is_empty() || !left.is_empty() {
            let recorded = self.calls_recorded(reference, &left, until).await;
            tracing::info!(target: "host_drain", session = %reference, running = running.len(),
                unknown = left.len(), recorded, "settled the running tool calls before a host update");
        }
        stopped
    }

    /// Wait until the host has recorded a result for each of `calls`, at most until
    /// `deadline`; whether it has.
    async fn calls_recorded(&self, reference: &str, calls: &[String], deadline: Instant) -> bool {
        use super::store::tool_call_records::CallState;
        loop {
            // An unreadable record is not proof of a result.
            let recorded = calls.iter().all(|key| {
                self.tool_call_record(reference, key).is_ok_and(|record| {
                    record.is_none_or(|record| record.state == CallState::Tombstone)
                })
            });
            if recorded {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub fn finish_host_drain(&self, name: &str) {
        let removed = {
            let mut drains = self.host_drains.0.lock().unwrap_or_else(|p| p.into_inner());
            let removed = drains.remove(name);
            // Under the same lock, so no observation finds the drain gone and its end missing.
            if let Some(drain) = &removed {
                self.host_drains
                    .1
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .drained
                    .insert(name.to_owned(), (drain.host.clone(), self.now()));
            }
            removed
        };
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

    pub fn host_drain_health(&self) -> Value {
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
