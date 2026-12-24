//! Messages that reach the agent while it works (steers).
//!
//! The agent takes no message during a turn: a second prompt runs only after the current
//! one. But after each round of tool calls it asks the module's gateway for its next model
//! step, and that is where a steer goes in:
//!
//! 1. The host keeps the steer. Its receipt stays `accepted`, and no tool is touched.
//! 2. The planner request that follows the finished tool results is not forwarded
//!    ([`AntigravityHost::hold_for_steer`]). It stops before anything counts it.
//! 3. The host cancels the agent's native turn, waits until the agent says it has ended, and
//!    sends the steer as the next prompt (`turns::watch_turn`). Cancelled there, the agent
//!    stores nothing for the request it gave up, and its next request holds the same items
//!    byte for byte, then the steer as a user message of its own (measured offline on 1.5.29
//!    and 1.6.1).
//! 4. For the runner it is one turn: it ends once, with the usage of all its native parts.
//!
//! Several steers go one prompt each: the first one's request is held again for the second.
//! A steer the turn ended without starts a run of its own, by the runner's rule for steers a
//! stopped turn never took ([`AntigravityHost::steers_left`]).
//!
//! A steer is never sent twice, and its receipt says when it could have been: while it is
//! `accepted`, no model request carried it. Before the first request that carries it goes
//! out, it has landed on its stored step, or, when that step doesn't show in time, the
//! receipt says it was handed over, and a crash then leaves its outcome unknown. A module
//! that starts again looks for the steers still `accepted` among the stored steps
//! ([`AntigravityHost::land_stored_steers`]).

use super::turns::{matches_prompt, Turn};
use super::*;
use crate::antigravity::gateway::history::{is_results, summarized};
use crate::runner::send::DeliveryPlace;
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use thalamus_harness::ledger::HostDeliveryMetadata;
use tokio::sync::Notify;

/// How long the first request that carries a steer waits for the steer's stored step. The
/// agent stores a prompt before it asks for a model step.
const STORED_WAIT: Duration = Duration::from_secs(2);
const STORED_POLL: Duration = Duration::from_millis(20);

/// A steer the host keeps until the agent can take it.
#[derive(Clone, Debug)]
pub(super) struct Kept {
    pub id: DeliveryId,
    pub text: String,
    /// When the send expires, if it does: from then on it must not reach the agent.
    pub expires_at_ms: Option<u64>,
}

/// A steer written to the agent as a prompt of the running turn.
#[derive(Clone, Debug)]
struct Written {
    steer: Kept,
    /// The newest stored step before the prompt was written.
    floor: i64,
    landed: bool,
}

#[derive(Default)]
struct State {
    waiting: VecDeque<Kept>,
    /// The steer the held request is held for: the next prompt, unless the turn is stopped.
    claimed: Option<Kept>,
    written: Vec<Written>,
    /// The digest of the newest planner request let through. The agent asks again with the
    /// same request after a transient refusal; such a retry is no point for a steer.
    passed: Option<[u8; 32]>,
    /// Whether the agent has yet to ask for the first model step of a steer's prompt.
    asks_first: bool,
    /// The native part whose request is held.
    held: Option<u64>,
    /// The turn is over and takes no more steers.
    closed: bool,
    usage: Option<Usage>,
}

/// The steers of one turn.
pub(super) struct Steers {
    state: Mutex<State>,
    /// Woken when a request is held.
    held: Notify,
    /// How many native prompts of the turn are over.
    parts: watch::Sender<u64>,
}

impl Default for Steers {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            held: Notify::new(),
            parts: watch::Sender::new(0),
        }
    }
}

impl Steers {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Keep `steer` for this turn's next point; `false` once the turn takes no more.
    pub fn keep(&self, steer: Kept) -> bool {
        let mut state = self.state();
        if state.closed {
            return false;
        }
        let known = state
            .waiting
            .iter()
            .chain(&state.claimed)
            .chain(state.written.iter().map(|written| &written.steer))
            .any(|kept| kept.id == steer.id);
        if !known {
            state.waiting.push_back(steer);
        }
        true
    }

    /// Whether `delivery` is a steer this turn's agent was given.
    pub fn carries(&self, delivery: &DeliveryId) -> bool {
        self.state()
            .written
            .iter()
            .any(|written| written.steer.id == *delivery)
    }

    /// Decide whether the planner request whose contents have `digest` is held, in the
    /// native prompt `part`. `results` says whether it follows finished tool results. It is
    /// held for the first waiting steer that `claim` takes; the ones it refuses are dropped.
    /// The steer is claimed here and not once the agent's turn has ended, since the turn can
    /// only go on with another prompt.
    fn hold(
        &self,
        part: u64,
        digest: [u8; 32],
        results: bool,
        claim: impl Fn(&Kept) -> bool,
    ) -> bool {
        let mut state = self.state();
        let first = std::mem::take(&mut state.asks_first);
        let point = first || (results && state.passed != Some(digest));
        if point && !state.closed {
            while let Some(steer) = state.waiting.pop_front() {
                if claim(&steer) {
                    state.claimed = Some(steer);
                    state.held = Some(part);
                    return true;
                }
            }
        }
        state.passed = Some(digest);
        false
    }

    /// Whether the planner request whose contents have `digest` is no repeat of the newest one
    /// let through.
    fn is_new(&self, digest: &[u8; 32]) -> bool {
        self.state().passed.as_ref() != Some(digest)
    }

    /// Wait until a request of the running native prompt is held for a steer.
    pub async fn request_held(&self) {
        loop {
            let woken = self.held.notified();
            if self.state().held == Some(*self.parts.borrow()) {
                return;
            }
            woken.await;
        }
    }

    /// The running native prompt is over: count its usage and let its held request go.
    pub fn part_ended(&self, usage: Option<Usage>) {
        let mut state = self.state();
        state.usage = add(state.usage.take(), usage);
        drop(state);
        self.parts.send_modify(|parts| *parts += 1);
    }

    /// For tests: whether the turn keeps a steer that says `text`.
    #[cfg(all(test, any(target_os = "linux", windows)))]
    pub fn keeps(&self, text: &str) -> bool {
        self.state().waiting.iter().any(|kept| kept.text == text)
    }

    /// The steer to write, once the prompt before it is over.
    fn next(&self) -> Option<Kept> {
        self.state().claimed.clone()
    }

    /// Whether `delivery` was claimed for this turn's agent, written or not.
    fn claimed(&self, delivery: &DeliveryId) -> bool {
        let waits = |kept: &Kept| kept.id == *delivery;
        self.state().claimed.as_ref().is_some_and(waits) || self.carries(delivery)
    }

    /// `steer` is about to be written to the agent, whose newest stored step is `floor`.
    fn writing(&self, steer: &Kept, floor: i64) {
        let mut state = self.state();
        state.claimed = None;
        state.written.push(Written {
            steer: steer.clone(),
            floor,
            landed: false,
        });
        state.asks_first = true;
    }

    /// The turn is over. A request still held goes, and later steers aren't kept here.
    pub fn close(&self) {
        self.state().closed = true;
        self.parts.send_modify(|parts| *parts += 1);
    }

    /// The usage of every native prompt of the turn that reported one.
    pub fn usage(&self) -> Option<Usage> {
        self.state().usage.clone()
    }

    /// Whether every steer given to the agent has landed.
    pub fn landed(&self) -> bool {
        self.state().written.iter().all(|written| written.landed)
    }

    /// The steers given to the agent that haven't landed, and the step each comes after.
    fn unlanded(&self) -> Vec<(Kept, i64)> {
        self.state()
            .written
            .iter()
            .filter(|written| !written.landed)
            .map(|written| (written.steer.clone(), written.floor))
            .collect()
    }

    fn mark_landed(&self, id: &DeliveryId) {
        for written in &mut self.state().written {
            written.landed |= written.steer.id == *id;
        }
    }
}

fn add(total: Option<Usage>, part: Option<Usage>) -> Option<Usage> {
    let (Some(total), Some(part)) = (&total, &part) else {
        return total.or(part);
    };
    let sum = |a: Option<u64>, b: Option<u64>| match (a, b) {
        (None, None) => None,
        (a, b) => Some(a.unwrap_or(0).saturating_add(b.unwrap_or(0))),
    };
    Some(Usage {
        input: total.input.saturating_add(part.input),
        output: total.output.saturating_add(part.output),
        cache_read: sum(total.cache_read, part.cache_read),
        cache_write: sum(total.cache_write, part.cache_write),
    })
}

/// Whether the request's history ends in finished tool results. A request the agent sends
/// right after its own checkpoint carries only its summary, so its `newest` stored step
/// says it.
fn follows_results(contents: &[Value], newest: impl FnOnce() -> bool) -> bool {
    contents.last().is_some_and(is_results) || (summarized(contents) && newest())
}

/// Whether the newest step the agent sends to a model is a tool's result.
fn newest_is_a_result(journal: &history::Journal) -> Result<bool, String> {
    Ok(journal
        .newest_sent()?
        .is_some_and(|(_, row)| row["kind"] == "tool" && history::written(&row)))
}

impl AntigravityHost {
    /// Whether this planner request of `run_id` stays in the gateway because a steer goes in
    /// before it. Answers `true` only once the agent's native turn has ended. A request that
    /// goes out instead first settles the steers it carries.
    pub(in crate::antigravity) async fn hold_for_steer(
        &self,
        reference: &str,
        run_id: &str,
        body: &Value,
    ) -> bool {
        let Some(session) = self.open_session(reference) else {
            return false;
        };
        let turn = session.turn.lock().unwrap().clone();
        let Some(turn) =
            turn.filter(|turn| turn.runs(run_id) && turn.ending().is_none() && !turn.stopping())
        else {
            return false;
        };
        turn.live.gate.pace.heard();
        let digest: [u8; 32] = Sha256::digest(body["contents"].to_string()).into();
        let contents = body["contents"].as_array().map_or(&[][..], Vec::as_slice);
        let results = follows_results(contents, || {
            newest_is_a_result(&session.journal).unwrap_or_else(|error| {
                tracing::warn!(target: "antigravity", session = %reference, %error,
                    "the steps behind a request after the agent's checkpoint can't be read");
                false
            })
        });
        if results && turn.steers.is_new(&digest) {
            self.pass_notes(&session, contents).await;
        }
        let mut parts = turn.steers.parts.subscribe();
        let part = *parts.borrow_and_update();
        if !turn
            .steers
            .hold(part, digest, results, |steer| self.claim(steer))
        {
            self.settle_before_request(&session, &turn).await;
            return false;
        }
        tracing::info!(target: "antigravity", session = %reference, run = %run_id,
            "a planner request is held: a message goes in before it");
        turn.steers.held.notify_one();
        // The agent gives the request up when its turn is cancelled, which drops this wait.
        let _ = parts.wait_for(|ended| *ended != part).await;
        true
    }

    /// The model is about to read the turn's prompt and the steers written to the agent:
    /// their receipts say so first. A steer whose step doesn't show in time is recorded as
    /// handed over, so that a crash never leads to its being sent again.
    async fn settle_before_request(&self, session: &Session, turn: &Turn) {
        let deadline = tokio::time::Instant::now() + STORED_WAIT;
        while !(turn.landed() && turn.steers.landed()) {
            let proved = self
                .prove_start(&session.journal, turn)
                .and_then(|()| self.prove_steers(&session.journal, turn));
            if let Err(error) = proved {
                tracing::debug!(target: "antigravity", %error, "a message's stored step can't be read yet");
            }
            if turn.landed() && turn.steers.landed() {
                return;
            }
            if tokio::time::Instant::now() >= deadline {
                for (steer, _) in turn.steers.unlanded() {
                    tracing::warn!(target: "antigravity", session = %session.reference, delivery = %steer.id.0,
                        "the agent asks for a model step with a steer whose step isn't stored");
                    if let Err(error) = self.hand(&steer.id) {
                        tracing::warn!(target: "antigravity", %error, "a steer's hand-over was not recorded");
                    }
                }
                return;
            }
            tokio::time::sleep(STORED_POLL).await;
        }
    }

    /// [`Self::prove_steers`] for the running turn's regular look at the stored steps.
    pub(super) fn poll_steers(
        &self,
        journal: &history::Journal,
        turn: &Turn,
    ) -> Result<(), crate::Error> {
        #[cfg(test)]
        if self.gated(|gate| &gate.polls_nothing) {
            return Ok(());
        }
        self.prove_steers(journal, turn)
    }

    #[cfg(test)]
    pub(super) fn gated(&self, flag: impl Fn(&Gate) -> &AtomicBool) -> bool {
        let gate = self.steer_gate.lock().unwrap();
        gate.as_ref()
            .is_some_and(|gate| flag(gate).load(Ordering::SeqCst))
    }

    /// Land the turn's steers whose steps the agent has stored, in the order they were given.
    pub(super) fn prove_steers(
        &self,
        journal: &history::Journal,
        turn: &Turn,
    ) -> Result<(), crate::Error> {
        #[cfg(test)]
        if self.gated(|gate| &gate.hides_steps) {
            return Ok(());
        }
        for (steer, floor) in turn.steers.unlanded() {
            let Some((idx, _)) = journal
                .page(floor)?
                .into_iter()
                .find(|(_, row)| matches_prompt(row, &steer.text))
            else {
                break;
            };
            self.hand(&steer.id)?;
            self.land(&steer.id, journal.names().mid(idx))?;
            turn.landed_on(idx);
            turn.steers.mark_landed(&steer.id);
        }
        Ok(())
    }

    /// The turn is over and its history read to the end. A steer that was recorded as handed
    /// over and still has no step may have reached the model.
    pub(super) fn settle_unlanded(&self, turn: &Turn) {
        self.steers_with_agent
            .lock()
            .unwrap()
            .retain(|id| !turn.steers.claimed(id));
        for (steer, _) in turn.steers.unlanded() {
            let Ok(mut ledger) = self.ledger.lock() else {
                return;
            };
            if ledger
                .record(&steer.id)
                .is_ok_and(|receipt| receipt.is_some_and(|r| r.state == ReceiptState::HandedToHost))
            {
                let _ = ledger.transition(&steer.id, ReceiptState::OutcomeUnknown, crate::now());
            }
        }
    }

    /// Record that the agent has the delivery, unless its receipt says so already.
    fn hand(&self, id: &DeliveryId) -> Result<(), crate::Error> {
        let mut ledger = self
            .ledger
            .lock()
            .map_err(|_| "receipt ledger unavailable")?;
        if ledger
            .record(id)?
            .is_some_and(|receipt| receipt.state == ReceiptState::Accepted)
        {
            ledger.transition(id, ReceiptState::HandedToHost, crate::now())?;
        }
        Ok(())
    }

    /// Land delivery `id` on the stored step whose message is `mid`.
    pub(super) fn land(&self, id: &DeliveryId, mid: String) -> Result<(), crate::Error> {
        self.ledger
            .lock()
            .map_err(|_| "receipt ledger unavailable")?
            .land_named(
                id,
                HostDeliveryMetadata {
                    encoding: crate::compaction::GEMINI_SERIALIZER_PROFILE.into(),
                    message_id: MessageId(mid),
                    part_id: String::new(),
                },
                crate::now(),
            )?;
        Ok(())
    }

    /// Claim a kept steer for the agent, from where on the runner neither withdraws nor
    /// expires it; `false` when it has been withdrawn or its time is over. The runner records
    /// an expired one as such. A steer refused because the ledger can't be read is offered
    /// again.
    fn claim(&self, steer: &Kept) -> bool {
        let Some(runner) = self.runner() else {
            return false;
        };
        // One ledger lock over all of it, as in the runner's withdrawal and its expiry.
        let Ok(ledger) = self.ledger.lock() else {
            return false;
        };
        let kept = ledger
            .record(&steer.id)
            .is_ok_and(|found| found.is_some_and(|r| r.state == ReceiptState::Accepted))
            && steer.expires_at_ms.is_none_or(|at| runner.now() < at);
        if kept {
            self.steers_with_agent
                .lock()
                .unwrap()
                .insert(steer.id.clone());
        }
        kept
    }

    /// Whether the steer's receipt still says no agent has it.
    fn still_kept(&self, id: &DeliveryId) -> bool {
        self.ledger
            .lock()
            .ok()
            .and_then(|ledger| ledger.record(id).ok().flatten())
            .is_some_and(|receipt| receipt.state == ReceiptState::Accepted)
    }

    /// A steer that starts a run of its own couldn't be given to an agent. Its receipt is
    /// already accepted, so without this record the runner would offer it on every pass; with
    /// it the send gets one more hand-over and then reads `not_delivered`, like any prompt.
    pub(super) fn refuse_kept(&self, id: &DeliveryId, error: &DeliverError) {
        use thalamus_harness::ledger::{not_forwarded_causes, NotForwarded};
        // Behind a running turn it only waits.
        if matches!(error, DeliverError::HostBusy) || !self.still_kept(id) {
            return;
        }
        let refused = self
            .ledger
            .lock()
            .map_err(|_| "receipt ledger unavailable".to_owned())
            .and_then(|mut ledger| {
                ledger
                    .refuse_not_forwarded(
                        id,
                        *error,
                        NotForwarded {
                            cause: not_forwarded_causes::NOTHING_WRITTEN.into(),
                            blocked_by: None,
                        },
                        crate::now(),
                    )
                    .map_err(|error| error.to_string())
            });
        if let Err(error) = refused {
            tracing::warn!(target: "antigravity", %error, "a steer's failed hand-over was not recorded");
        }
    }

    /// The steer that goes in now that the prompt before it is over, `None` when the turn
    /// was stopped meanwhile.
    pub(super) fn next_steer(
        &self,
        session: &Session,
        turn: &Turn,
    ) -> Result<Option<Kept>, String> {
        let Some(steer) = turn.steers.next().filter(|_| !turn.stopping()) else {
            return Ok(None);
        };
        let floor = session
            .journal
            .newest(1)?
            .last()
            .map_or(-1, |(idx, _)| *idx);
        turn.steers.writing(&steer, floor);
        Ok(Some(steer))
    }

    /// Take a steer: keep it for the running turn, or, with no turn running, leave it
    /// accepted for the runner. `None` when the runner made it the start of a run, which is
    /// then delivered like any prompt.
    pub(super) fn keep_steer(
        &self,
        session: &Session,
        request: &DeliveryRequest,
    ) -> Result<Option<Receipt>, DeliverError> {
        let current = session.turn.lock().unwrap();
        let running = current.as_ref().filter(|turn| turn.ending().is_none());
        if running.is_none() && request.origin == DeliveryOrigin::Person {
            let starts = self
                .runner()
                .ok_or(DeliverError::TransportUnavailable)?
                .delivery_place(&session.reference, &request.delivery_id)
                .map_err(|_| DeliverError::TransportUnavailable)?
                == Some(DeliveryPlace::StartsRun);
            if starts {
                return Ok(None);
            }
        }
        let receipt = self
            .ledger
            .lock()
            .map_err(|_| DeliverError::TransportUnavailable)?
            .accept(request.clone(), crate::now())
            .map_err(|_| DeliverError::DeliveryIdReuse)?
            .receipt;
        if let Some(turn) = running.filter(|_| receipt.state == ReceiptState::Accepted) {
            let expires_at_ms = self
                .runner()
                .ok_or(DeliverError::TransportUnavailable)?
                .delivery_expiry(&session.reference, &request.delivery_id)
                .map_err(|_| DeliverError::TransportUnavailable)?;
            turn.steers.keep(Kept {
                id: request.delivery_id.clone(),
                text: request.text.clone(),
                expires_at_ms,
            });
        }
        Ok(Some(receipt))
    }

    /// Among `steers`, the ones no agent was given whose run has ended while no turn runs:
    /// the first starts a run of its own and the others join it. A steer sent with a
    /// delivery list goes back to the runner's queue instead, by the runner's own rule.
    pub(super) fn steers_left(
        &self,
        key: &str,
        id: &SessionId,
        steers: &[DeliveryId],
    ) -> Vec<UntakenSteers> {
        let (Some(session), Some(runner)) = (self.session(key, id), self.runner()) else {
            return Vec::new();
        };
        if session
            .turn
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|turn| turn.ending().is_none())
        {
            return Vec::new();
        }
        let kept = |id: &DeliveryId| {
            self.ledger.lock().ok()?.record(id).ok()?.filter(|receipt| {
                receipt.state == ReceiptState::Accepted
                    && receipt.request.class == DeliveryClass::Steer
                    && receipt.request.origin == DeliveryOrigin::Person
            })
        };
        let left: Vec<DeliveryId> = steers
            .iter()
            .filter(|id| kept(id).is_some())
            .filter(|id| {
                runner
                    .delivery_place(&session.reference, id)
                    .is_ok_and(|place| place == Some(DeliveryPlace::RunEnded))
            })
            .cloned()
            .collect();
        if left.is_empty() {
            return Vec::new();
        }
        vec![UntakenSteers {
            steers: left,
            joins: None,
        }]
    }

    /// Land the prompt of the session's waiting run if the agent stored it under an agent or
    /// a module that ended before it could say so. Nothing else is landed late: only a run
    /// that waits to be resumed asks the journal whether the agent has its prompt.
    pub(super) fn land_stored_start(
        &self,
        reference: &str,
        native: Uuid,
        journal: &history::Journal,
    ) -> Result<(), crate::Error> {
        let Some(runner) = self.runner() else {
            return Ok(());
        };
        if !runner.waits_for_restart(reference)? {
            return Ok(());
        }
        let session = SessionId(native.to_string());
        let receipts = self
            .ledger
            .lock()
            .map_err(|_| "receipt ledger unavailable")?
            .session_receipts(&session)?;
        for receipt in receipts {
            let id = &receipt.request.delivery_id;
            if !matches!(
                receipt.state,
                ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
            ) || runner.delivery_place(reference, id)? != Some(DeliveryPlace::StartsRun)
            {
                continue;
            }
            let mut prompts = prompts_since(journal, receipt.accepted_at.0)?;
            if let Some(at) = self.stored_prompt(&session, journal.names(), &prompts, &receipt) {
                let (idx, _) = prompts.swap_remove(at);
                tracing::info!(target: "antigravity", session = %native, step = idx,
                    "the prompt of a cut run was stored before the restart");
                self.land(id, journal.names().mid(idx))?;
            }
        }
        Ok(())
    }

    /// Which of `prompts` is the stored step of `receipt`'s delivery: the first with its text
    /// that the agent stored since it came and that is no other delivery's.
    fn stored_prompt(
        &self,
        session: &SessionId,
        names: &StepNames,
        prompts: &[(i64, Value)],
        receipt: &Receipt,
    ) -> Option<usize> {
        prompts.iter().position(|(idx, row)| {
            matches_prompt(row, &receipt.request.text)
                && row["createdAt"]
                    .as_u64()
                    .is_some_and(|at| at >= receipt.accepted_at.0)
                && self.ledger.lock().is_ok_and(|ledger| {
                    ledger
                        .unique_delivery_for_message(session, &names.mid(*idx))
                        .is_ok_and(|owner| owner.is_none())
                })
        })
    }

    /// Land the steers of session `native` still `accepted` whose prompts the agent stored
    /// under an earlier module instance, which ended before it could say so
    /// ([`Self::stored_prompt`]).
    pub(super) fn land_stored_steers(
        &self,
        native: Uuid,
        journal: &history::Journal,
    ) -> Result<(), crate::Error> {
        let session = SessionId(native.to_string());
        let kept: Vec<Receipt> = self
            .ledger
            .lock()
            .map_err(|_| "receipt ledger unavailable")?
            .session_receipts(&session)?
            .into_iter()
            .filter(|receipt| {
                receipt.state == ReceiptState::Accepted
                    && receipt.request.class == DeliveryClass::Steer
            })
            .collect();
        let Some(since) = kept.iter().map(|receipt| receipt.accepted_at.0).min() else {
            return Ok(());
        };
        let mut prompts = prompts_since(journal, since)?;
        for receipt in kept {
            if let Some(at) = self.stored_prompt(&session, journal.names(), &prompts, &receipt) {
                let (idx, _) = prompts.remove(at);
                tracing::info!(target: "antigravity", session = %native, step = idx,
                    "a steer the agent stored before the module stopped has landed");
                self.hand(&receipt.request.delivery_id)?;
                self.land(&receipt.request.delivery_id, journal.names().mid(idx))?;
            }
        }
        Ok(())
    }
}

/// The prompts the agent stored since `since`, oldest first, and maybe a few before it.
fn prompts_since(journal: &history::Journal, since: u64) -> Result<Vec<(i64, Value)>, String> {
    let mut prompts = Vec::new();
    let mut rows = journal.newest(history::PAGE)?;
    rows.reverse();
    while let Some(oldest) = rows.last().map(|(idx, _)| *idx) {
        let reached = rows
            .iter()
            .any(|(_, row)| row["createdAt"].as_u64().is_some_and(|at| at < since));
        prompts.extend(rows.into_iter().filter(|(_, row)| row["kind"] == "prompt"));
        if reached {
            break;
        }
        rows = journal.before(oldest, -1)?;
    }
    prompts.reverse();
    Ok(prompts)
}

/// A gate a test closes between a turn's native parts.
#[cfg(test)]
#[derive(Default)]
pub(super) struct Gate {
    pub reached: Notify,
    pub go: Notify,
    /// Leave the steers' stored steps unread, as in a module that stops before it reads them.
    pub hides_steps: AtomicBool,
    /// Leave the steers' stored steps to the check before a model request.
    pub polls_nothing: AtomicBool,
    /// Close the gate before a turn's first prompt is written instead.
    pub holds_prompt: AtomicBool,
    /// Leave the stored step of the prompt that starts a turn unread.
    pub hides_start: AtomicBool,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kept(id: &str) -> Kept {
        Kept {
            id: DeliveryId(id.into()),
            text: format!("words of {id}"),
            expires_at_ms: None,
        }
    }

    fn usage(input: u64, output: u64, cache_read: Option<u64>) -> Option<Usage> {
        Some(Usage {
            input,
            output,
            cache_read,
            cache_write: None,
        })
    }

    #[test]
    fn a_steers_turn_adds_up_the_usage_of_its_parts() {
        let steers = Steers::default();
        assert_eq!(steers.usage(), None);
        steers.part_ended(usage(20, 5, Some(3)));
        // A steer whose first request was held made no model step and reports no usage.
        steers.part_ended(None);
        steers.part_ended(usage(100, 7, None));
        assert_eq!(steers.usage(), usage(120, 12, Some(3)));
    }

    #[test]
    fn a_steer_is_kept_once_and_not_after_the_turn_closed() {
        let steers = Steers::default();
        assert!(steers.keep(kept("a")));
        assert!(steers.keep(kept("b")));
        assert!(steers.keep(kept("a")));
        assert!(steers.hold(0, [1; 32], true, |_| true));
        assert!(steers.keep(kept("a")), "a claimed steer is known");
        assert_eq!(steers.next().unwrap().id.0, "a");
        assert!(steers.claimed(&kept("a").id) && !steers.carries(&kept("a").id));
        steers.writing(&kept("a"), 4);
        assert!(steers.keep(kept("a")), "a written steer is known");
        assert!(steers.next().is_none());
        assert!(steers.carries(&kept("a").id) && !steers.claimed(&kept("b").id));
        steers.close();
        assert!(!steers.keep(kept("c")));
        assert_eq!(steers.state().waiting.len(), 1);
    }

    #[test]
    fn a_request_is_not_held_for_steers_that_can_no_longer_be_claimed() {
        let steers = Steers::default();
        for id in ["gone", "ready", "late"] {
            steers.keep(kept(id));
        }
        assert!(steers.hold(0, [1; 32], true, |steer| steer.id.0 != "gone"));
        assert_eq!(steers.next().unwrap().id.0, "ready");
        steers.part_ended(None);
        steers.writing(&kept("ready"), 2);
        assert!(!steers.hold(1, [2; 32], false, |_| false));
        assert!(steers.state().waiting.is_empty() && steers.next().is_none());
    }

    #[test]
    fn only_a_request_after_finished_results_is_a_point() {
        let prompt =
            json!({"role":"user","parts":[{"text":"<USER_REQUEST>\nhi\n</USER_REQUEST>"}]});
        let results = json!({"role":"user","parts":[{"functionResponse":{"name":"echo","response":{"output":"x"}}}]});
        let summary = json!({"role":"user","parts":[{"text":"<CONTEXT_SUMMARY>\nx"}]});
        let never = || panic!("the stored steps decide only after a checkpoint");
        assert!(!follows_results(&[], never));
        assert!(!follows_results(std::slice::from_ref(&prompt), never));
        assert!(follows_results(&[prompt.clone(), results.clone()], never));
        assert!(!follows_results(&[prompt.clone(), results, prompt], never));
        assert!(follows_results(std::slice::from_ref(&summary), || true));
        assert!(!follows_results(&[summary], || false));
    }

    #[test]
    fn a_request_is_held_after_results_or_as_a_steers_first_and_never_as_a_retry() {
        let steers = Steers::default();
        let (prompt, results, later) = ([1; 32], [2; 32], [3; 32]);
        steers.keep(kept("a"));
        steers.keep(kept("b"));
        assert!(
            !steers.hold(0, prompt, false, |_| true),
            "a turn's first request"
        );
        assert!(steers.hold(0, results, true, |_| true));
        steers.part_ended(None);
        steers.writing(&kept("a"), 3);
        assert!(
            steers.hold(1, later, false, |_| true),
            "the second steer waits"
        );
        steers.part_ended(None);
        steers.writing(&kept("b"), 4);
        assert!(
            !steers.hold(2, later, false, |_| true),
            "no steer waits any more"
        );
        steers.keep(kept("c"));
        assert!(
            !steers.hold(2, later, false, |_| true),
            "the steer's first request went out"
        );
        assert!(!steers.hold(2, results, false, |_| true));
        assert!(
            !steers.hold(2, results, true, |_| true),
            "the agent asks again"
        );
        assert!(steers.hold(2, later, true, |_| true));
        steers.close();
        assert!(!steers.hold(3, [4; 32], true, |_| true));
    }

    #[tokio::test]
    async fn a_held_request_of_an_ended_part_does_not_wake_the_next_one() {
        let steers = Steers::default();
        steers.state().held = Some(0);
        steers.held.notify_one();
        steers.request_held().await;
        steers.held.notify_one();
        steers.part_ended(None);
        tokio::time::timeout(Duration::from_millis(50), steers.request_held())
            .await
            .expect_err("the request held before belonged to the prompt that is over");
    }
}
