use super::*;
use crate::bridge::shim_v4::{display_drained, Batch, EventBatch, Message, Step};
use crate::runner::store::harness_content::HarnessContent as _;
use crate::runner::{subscribe::RunStart, thinking};
use cortexkit_role_llm_runner::live::tool_outcomes;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, Notify};

const JOURNAL_WAIT: Duration = Duration::from_secs(30);
const JOURNAL_POLL: Duration = tools::pace::QUICK;
const REFUSAL_CANCEL_WAIT: Duration = Duration::from_secs(2);
/// How long the agent may take to end its turn for a steer. It answers a cancel within
/// milliseconds when its model request is held (measured offline).
const STEER_CANCEL_WAIT: Duration = Duration::from_secs(10);
/// How long a turn that is over waits for its run's start, while its words are held back.
const RUN_START_WAIT: Duration = Duration::from_secs(5);
/// How long a stored step waits for the last of its live words. The agent can store a reply
/// that calls a tool a moment before it sends the reply's last piece.
const LAST_WORDS_WAIT: Duration = Duration::from_secs(1);
/// How many of the agent's waiting updates are taken in one go. The runner's checks cost about
/// the same for one live piece as for many. Between two goes the turn looks at whatever else
/// has happened, such as a stop.
const UPDATES_AT_ONCE: usize = 64;
/// How long an agent that ended its turn without an answer may take to be gone. One that was
/// asked to end goes well within a second of its last reply.
const LEAVES_WAIT: Duration = Duration::from_secs(2);
/// The reason a run ends with when its prompt was kept from the agent because the agent
/// didn't list the tools the run is offered.
const PLAN_TOOLS_UNLISTED: &str = "plan_tools_unlisted";

type TerminalRefusal = Option<watch::Receiver<Option<RunError>>>;

/// The live words of a turn. Readers take words between two runs for late ones of the run
/// before and drop them, so none goes out before the turn's own `run_started` is stored. The
/// runner writes that once it has indexed the prompt's stored step.
enum Words {
    /// The run hasn't started: its words so far, in order.
    Held(Vec<Value>),
    /// The run has started, and words go out as they come.
    Flow,
    /// The run never started; how many of its words were dropped.
    Dropped(usize),
}

/// What readers were shown live of the replies whose steps aren't indexed yet. Once a step is
/// indexed its words count as late and reach no reader live.
struct Shown {
    names: StepNames,
    /// The text and the thinking of each step.
    steps: HashMap<i64, (String, String)>,
    /// The stored step whose words are still missing, and since when.
    waiting: Option<(i64, Instant)>,
}

impl Shown {
    fn new(names: StepNames) -> Self {
        Self {
            names,
            steps: HashMap::new(),
            waiting: None,
        }
    }

    fn add(&mut self, event: &Value) {
        let step = event["mid"].as_str().and_then(|mid| self.names.index(mid));
        if let (Some(step), Some(delta)) = (step, event["delta"].as_str()) {
            let (text, thinking) = self.steps.entry(step).or_default();
            if event["part"] == thinking::PART {
                thinking.push_str(delta);
            } else {
                text.push_str(delta);
            }
        }
    }

    /// Whether step `idx`, stored with `text` and `thinking`, still waits for some of them.
    /// Lengths tell: what is shown is what the agent stores, but for blank space around it.
    fn missing(&mut self, idx: i64, text: &str, thinking: &str, now: Instant) -> bool {
        self.steps.retain(|step, _| *step >= idx);
        let none = Default::default();
        let (shown, thought) = self.steps.get(&idx).unwrap_or(&none);
        let whole = |shown: &str, stored: &str| shown.trim().len() >= stored.trim().len();
        if whole(shown, text) && whole(thought, thinking) {
            return false;
        }
        match self.waiting {
            Some((step, since)) if step == idx => now.duration_since(since) < LAST_WORDS_WAIT,
            _ => {
                self.waiting = Some((idx, now));
                true
            }
        }
    }
}

struct TurnOutcome {
    ending: TurnEnding,
    usage: Option<Usage>,
    /// `Some` marks an upstream refusal, with `true` only after a journal read
    /// found no copy of this prompt on the ended turn.
    refused_unsent: Option<bool>,
}

pub(super) struct Turn {
    pub id: DeliveryId,
    run_id: Option<String>,
    native: Uuid,
    /// The run's own prompt.
    text: String,
    /// The trigger that makes the agent go on with a turn a restart cut, when that is the
    /// turn's first native prompt.
    trigger: Option<String>,
    /// The agent went away under the turn.
    cut: AtomicBool,
    /// The turn is over and wasn't cut, so a reply it stopped in can be settled: left out
    /// when a person stopped the run, or shown as it is. Until then nobody knows which.
    shows_half_reply: AtomicBool,
    /// The agent's process has ended after the turn: nothing it left unfinished changes.
    agent_gone: AtomicBool,
    floor: i64,
    counts_from: i64,
    live: Arc<Live>,
    sent: Notify,
    interrupting: AtomicBool,
    landed: AtomicBool,
    hold_final_row: AtomicBool,
    tool_mids: Mutex<HashMap<String, String>>,
    /// Why the turn's prompt was never written to the agent: the tools the run is offered, or
    /// the plan change due at its start, couldn't be put on it ([`AntigravityHost::install_due_change`]).
    unsent: Mutex<Option<RunError>>,
    /// Why the agent ended the turn without an answer, as the gateway knows it.
    unanswered: Mutex<Option<RunError>>,
    outcome: Mutex<Option<TurnOutcome>>,
    /// The messages that go in while the turn runs, each a native prompt of its own.
    pub steers: steers::Steers,
    /// The stored prompt steps of the turn whose deliveries have landed.
    landed_rows: Mutex<Vec<i64>>,
    words: Mutex<Words>,
    shown: Mutex<Shown>,
    /// Whether the runner is being told that the prompt is stored.
    reporting: AtomicBool,
    /// Woken when the runner has been told.
    reported: Notify,
    /// How often words that came after the run's start were handed to the runner.
    #[cfg(test)]
    handed_over: std::sync::atomic::AtomicUsize,
}

/// What a turn starts from.
pub(super) struct Begin {
    pub id: DeliveryId,
    pub text: String,
    pub trigger: Option<String>,
    pub run: Option<crate::runner::RunRecord>,
    pub model: RunModel,
    pub floor: i64,
    /// The stored step after which the run's model steps are counted. Only a turn that goes
    /// on with a cut one has an earlier one than `floor`.
    pub counts_from: i64,
    pub live: Arc<Live>,
    /// Messages that waited for this turn before it started.
    pub steers: Vec<steers::Kept>,
}

impl Turn {
    /// Whether the run's start is still to come, which its words and every step after the
    /// prompt wait for.
    fn before_start(&self) -> bool {
        matches!(*self.words.lock().unwrap(), Words::Held(_))
    }

    /// A restart cut the turn, and its model request is sent again: the words still held come
    /// again with it.
    fn drop_held_words(&self) {
        let mut words = self.words.lock().unwrap();
        if matches!(*words, Words::Held(_)) {
            *words = Words::Dropped(0);
        }
    }

    /// Whether this turn goes on with a cut one, started by `trigger`.
    pub fn resumes(&self, trigger: &str) -> bool {
        self.trigger.as_deref() == Some(trigger)
    }

    /// Whether the agent went away under the turn.
    pub fn cut(&self) -> bool {
        self.cut.load(Ordering::Acquire)
    }

    pub fn ending(&self) -> Option<TurnEnding> {
        self.outcome
            .lock()
            .unwrap()
            .as_ref()
            .map(|outcome| outcome.ending.clone())
    }
    pub fn usage(&self) -> Option<Usage> {
        self.outcome
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|outcome| outcome.usage.clone())
    }

    /// Whether the stored reply `body` of step `idx`, with the `thinking` readers get, waits
    /// for live words the agent has still to send. It has sent them all once its last prompt
    /// is answered.
    fn awaits_words(&self, idx: i64, body: &Value, thinking: Option<&str>) -> bool {
        if !self.hold_final_row.load(Ordering::Acquire)
            || matches!(*self.words.lock().unwrap(), Words::Dropped(_))
        {
            return false;
        }
        let text: String = body["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|part| part["text"].as_str())
            .collect();
        self.shown
            .lock()
            .unwrap()
            .missing(idx, &text, thinking.unwrap_or_default(), Instant::now())
    }

    /// Whether this turn is the one of run `run_id`.
    pub fn runs(&self, run_id: &str) -> bool {
        self.run_id.as_deref() == Some(run_id)
    }

    /// Whether the turn was asked to stop.
    pub fn stopping(&self) -> bool {
        self.interrupting.load(Ordering::Acquire)
    }

    /// The model was asked in this turn: the agent is alive and at work.
    pub fn asked_the_model(&self) {
        self.live.gate.pace.heard();
    }

    /// Whether the agent was given `delivery` in this turn.
    pub fn carries(&self, delivery: &DeliveryId) -> bool {
        self.id == *delivery || self.steers.carries(delivery)
    }

    /// Whether the turn's own prompt has landed on its stored step.
    pub fn landed(&self) -> bool {
        self.landed.load(Ordering::Acquire)
    }

    /// The stored prompt step `idx` is a delivery of this turn that has landed.
    pub fn landed_on(&self, idx: i64) {
        self.landed_rows.lock().unwrap().push(idx);
    }

    pub fn refusal(&self, proved_unsent: bool) -> Option<RunError> {
        let outcome = self.outcome.lock().unwrap();
        let outcome = outcome.as_ref()?;
        match &outcome.ending {
            TurnEnding::Failed(error) if outcome.refused_unsent == Some(proved_unsent) => {
                Some((**error).clone())
            }
            _ => None,
        }
    }

    pub async fn interrupt(&self) -> Result<(), InterruptError> {
        if self.interrupting.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        // A caller can cancel immediately after hand-over. Order the notification
        // after the prompt frame, not before the agent even knows of that turn.
        if tokio::time::timeout(JOURNAL_WAIT, self.sent.notified())
            .await
            .is_err()
        {
            self.live.stop().await;
            return Err(InterruptError::TransportUnavailable);
        }
        if self.ending().is_none() {
            self.live
                .acp
                .cancel(self.native)
                .await
                .map_err(|_| InterruptError::TransportUnavailable)?;
        }
        Ok(())
    }
}

impl AntigravityHost {
    pub(in crate::antigravity) async fn hold_submit_request(
        &self,
        reference: &str,
        run_id: &str,
        body: &Value,
    ) -> bool {
        if !tools::carries_submit_result(body) {
            return false;
        }
        let session = self
            .sessions
            .lock()
            .unwrap()
            .values()
            .find(|session| session.reference == reference)
            .cloned();
        let Some(turn) = session.and_then(|session| session.turn.lock().unwrap().clone()) else {
            return false;
        };
        if turn.run_id.as_deref() != Some(run_id) || !turn.live.gate.submitted() {
            return false;
        }
        // The agent asks for another model step only after receiving its tool results.
        // Cancel now, when it can keep those results in its journal, and never forward
        // this request. The recorded tool results complete the run, not the cancellation.
        end_turn(&turn).await;
        true
    }

    /// Whether this planner request of `run_id` stays in the gateway because the run has
    /// made its last allowed model step (`stop_when.max_steps`). The agent asks for it after
    /// that step's calls were refused unrun and it has stored their refusals, so its turn
    /// ends here, and the runner ends the run `max_steps`.
    pub(in crate::antigravity) async fn hold_at_step_limit(
        &self,
        reference: &str,
        run_id: &str,
    ) -> bool {
        let limits = self
            .runner()
            .and_then(|runner| runner.run_limits(reference).ok());
        let Some(max) = limits.and_then(|limits| limits.max_steps) else {
            return false;
        };
        let Some(session) = self.open_session(reference) else {
            return false;
        };
        let turn = session.turn.lock().unwrap().clone();
        let Some(turn) = turn.filter(|turn| turn.runs(run_id) && turn.ending().is_none()) else {
            return false;
        };
        match session.journal.model_steps(turn.counts_from, i64::MAX) {
            Ok(steps) if steps < max => return false,
            Ok(_) => (),
            Err(error) => {
                tracing::warn!(target: "antigravity", session = %reference, %error,
                    "the run's model steps can't be counted, so its step limit isn't checked");
                return false;
            }
        }
        tracing::info!(target: "antigravity", session = %reference, run = %run_id, max,
            "the run made its last allowed model step; its next request is not sent");
        end_turn(&turn).await;
        true
    }

    pub(super) async fn deliver_idle(
        &self,
        session: Arc<Session>,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        if request.origin != DeliveryOrigin::Person {
            return Err(DeliverError::SystemNoticeUnsupported);
        }
        let runner = self.runner().ok_or(DeliverError::TransportUnavailable)?;
        self.await_stopping(&runner, &session, &request.delivery_id)
            .await;
        if let Some(turn) = session
            .turn
            .lock()
            .unwrap()
            .as_ref()
            .filter(|turn| turn.ending().is_none())
        {
            if turn.id != request.delivery_id {
                return Err(DeliverError::HostBusy);
            }
            // Replay the receipt for the same delivery; do not write a second ACP prompt.
            return self
                .ledger
                .lock()
                .map_err(|_| DeliverError::TransportUnavailable)?
                .accept(request, crate::now())
                .map(|accepted| accepted.receipt)
                .map_err(|_| DeliverError::DeliveryIdReuse);
        }
        let host = self
            .me
            .upgrade()
            .ok_or(DeliverError::TransportUnavailable)?;
        let model = session
            .model_of(&request)
            .await
            .ok_or(DeliverError::NotAdmitted)?;
        if !self.serves_provider(&model.provider) {
            return Err(DeliverError::NotAdmitted);
        }
        let route_id = selected_route(&model).map_err(|error| {
            tracing::warn!(target:"antigravity", %error, "Antigravity refused the delivery model");
            DeliverError::NotAdmitted
        })?;
        let live = match self.ensure_live(&session, &model, route_id).await {
            Ok(live) => live,
            Err(error) => {
                tracing::warn!(target:"antigravity", %error, "Antigravity could not start a delivery");
                return match policy(&error) {
                    Some(why) => self.refuse_for_good(request, why),
                    None => Err(DeliverError::TransportUnavailable),
                };
            }
        };
        let floor = session
            .journal
            .newest(1)
            .map_err(|_| DeliverError::TransportUnavailable)?
            .last()
            .map_or(-1, |(idx, _)| *idx);
        let mut current = session.turn.lock().unwrap();
        // The same delivery offered twice at once gets the receipt of the first below.
        if current
            .as_ref()
            .is_some_and(|turn| turn.ending().is_none() && turn.id != request.delivery_id)
        {
            return Err(DeliverError::HostBusy);
        }
        let id = request.delivery_id.clone();
        let text = request.text.clone();
        let receipt = {
            let mut ledger = self
                .ledger
                .lock()
                .map_err(|_| DeliverError::TransportUnavailable)?;
            let proposed = ledger
                .accept(request, crate::now())
                .map_err(|_| DeliverError::DeliveryIdReuse)?
                .receipt;
            if proposed.state != ReceiptState::Accepted {
                return Ok(proposed);
            }
            ledger
                .hand_to_host(&id, crate::now())
                .map_err(|_| DeliverError::TransportUnavailable)?
        };
        if receipt.state == ReceiptState::Accepted {
            return Ok(receipt);
        }
        // A pending run is visible to admission only after its receipt reaches the host.
        let run = runner.admitted_run(&session.reference).ok().flatten();
        let counts_from = run
            .as_ref()
            .and_then(|run| {
                runner
                    .reminder_run_start(&session.reference, run)
                    .ok()
                    .flatten()
            })
            .and_then(|mid| session.journal.names().index(&mid))
            .map_or(floor, |idx| idx.saturating_sub(1));
        if let Some(run) = &run {
            if let Err(error) = runner.record_bound_model(&session.reference, &run.run_id, &model) {
                tracing::warn!(target:"antigravity", %error, "could not record the model bound to the turn");
            }
        }
        host.begin(
            &session,
            &mut current,
            Begin {
                id,
                text,
                trigger: None,
                run,
                model,
                floor,
                counts_from,
                live,
                steers: Vec::new(),
            },
        );
        Ok(receipt)
    }

    /// End a delivery that a company's settings on this computer don't let through, instead of
    /// trying it again. Nothing of it reached the agent.
    fn refuse_for_good(
        &self,
        request: DeliveryRequest,
        why: &str,
    ) -> Result<Receipt, DeliverError> {
        let mut ledger = self
            .ledger
            .lock()
            .map_err(|_| DeliverError::TransportUnavailable)?;
        let id = request.delivery_id.clone();
        let receipt = ledger
            .accept(request, crate::now())
            .map_err(|_| DeliverError::DeliveryIdReuse)?
            .receipt;
        if receipt.state != ReceiptState::Accepted {
            return Ok(receipt);
        }
        let refusal = DeliverError::NotAdmitted;
        ledger
            .refuse_for_good(&id, refusal, HOST_POLICY_REFUSED, Some(why), crate::now())
            .map_err(|_| DeliverError::TransportUnavailable)
    }

    /// Make a turn the session's running one and drive it to its end.
    pub(super) fn begin(
        self: Arc<Self>,
        session: &Arc<Session>,
        current: &mut Option<Arc<Turn>>,
        begin: Begin,
    ) {
        let Begin {
            id,
            text,
            trigger,
            run,
            model,
            floor,
            counts_from,
            live,
            steers,
        } = begin;
        let turn = Arc::new(Turn {
            id,
            run_id: run.as_ref().map(|run| run.run_id.clone()),
            native: session.native,
            text,
            // The agent has the run's own prompt already when a trigger goes in its place.
            landed: AtomicBool::new(trigger.is_some()),
            trigger,
            cut: AtomicBool::new(false),
            shows_half_reply: AtomicBool::new(false),
            agent_gone: AtomicBool::new(false),
            floor,
            counts_from,
            live,
            sent: Notify::new(),
            interrupting: AtomicBool::new(false),
            hold_final_row: AtomicBool::new(true),
            tool_mids: Mutex::default(),
            unsent: Mutex::default(),
            unanswered: Mutex::default(),
            outcome: Mutex::new(None),
            steers: Default::default(),
            landed_rows: Mutex::default(),
            // A turn whose run isn't known has no start to wait for, and neither has one that
            // goes on with a run a restart cut after its start.
            words: Mutex::new(if run.as_ref().is_some_and(|run| run.state == "pending") {
                Words::Held(Vec::new())
            } else {
                Words::Flow
            }),
            shown: Mutex::new(Shown::new(session.journal.names().clone())),
            reporting: AtomicBool::new(false),
            reported: Notify::new(),
            #[cfg(test)]
            handed_over: Default::default(),
        });
        for steer in steers {
            turn.steers.keep(steer);
        }
        // The runner goes on with a cut turn's run, so nobody asks how that turn ended.
        *session.previous.lock().unwrap() = current
            .replace(turn.clone())
            .filter(|earlier| !earlier.cut());
        let refusal = turn.live.gateway.lock().unwrap().as_ref().map(|gateway| {
            let hold = run
                .as_ref()
                .and_then(|run| run.budget_hold.as_ref())
                .map(|hold| hold.admission_id.clone());
            gateway.bind(turn.run_id.as_deref().unwrap_or_default(), &model, hold)
        });
        turn.live.gate.start(floor, counts_from);
        tokio::spawn(self.drive(session.clone(), turn, refusal));
    }

    /// Wait until a turn that was asked to stop is over and the runner has ended its run, so
    /// that the message it was stopped for can start: a new turn takes the run the runner
    /// has active. A turn nobody stopped isn't waited for.
    async fn await_stopping(&self, runner: &Runner, session: &Session, delivery: &DeliveryId) {
        let Some(turn) = session
            .turn
            .lock()
            .unwrap()
            .clone()
            .filter(|turn| turn.stopping() && turn.id != *delivery)
        else {
            return;
        };
        let run_active = || {
            let run = runner.admitted_run(&session.reference).ok().flatten();
            run.is_some_and(|run| turn.runs(&run.run_id))
        };
        let _ = tokio::time::timeout(JOURNAL_WAIT, async {
            while turn.ending().is_none() || run_active() {
                tokio::time::sleep(JOURNAL_POLL).await;
            }
        })
        .await;
    }

    async fn drive(
        self: Arc<Self>,
        session: Arc<Session>,
        turn: Arc<Turn>,
        mut refusal: TerminalRefusal,
    ) {
        // No limit on a turn's length: a tool call can run for hours. A turn ends with the
        // agent's answer, its process, or a stop the sender asks for.
        let result = self.watch_turn(&session, &turn, &mut refusal).await;
        // A disconnected agent may never send the prompt reply. Do not wait for it before
        // reconciling the journal on the existing end path.
        turn.hold_final_row.store(false, Ordering::Release);
        let error = refusal
            .as_ref()
            .and_then(|signal| signal.borrow().clone())
            .or_else(|| turn.unanswered.lock().unwrap().take());
        let answered = matches!(&result, Ok(reply) if matches!(reply["stopReason"].as_str(), Some("end_turn" | "cancelled")));
        let mut ending = match result {
            Ok(reply) if reply["stopReason"] == "cancelled" => TurnEnding::Interrupted,
            Ok(_) => TurnEnding::Completed,
            Err(error) if error == acp::STDOUT_CLOSED => TurnEnding::HostExited,
            Err(error) => failed(&error),
        };
        // From here on a steer isn't this turn's: the runner gives it a run of its own, or
        // the turn that goes on after a cut takes it.
        turn.steers.close();
        let cut = ending == TurnEnding::HostExited
            && error.is_none()
            && !turn.live.stopping.load(Ordering::Acquire)
            && !turn.live.gate.submitted();
        eprintln!("ZZ turn over ending={ending:?} error={error:?} cut={cut} stopping={} submitted={}", turn.live.stopping.load(Ordering::Acquire), turn.live.gate.submitted());
        turn.cut.store(cut, Ordering::Release);
        // A module that stops has already handed the run to the runner as cut.
        let sealed = self.runner().is_some_and(|runner| {
            runner
                .waits_for_restart(&session.reference)
                .unwrap_or(false)
        });
        turn.shows_half_reply
            .store(!cut && !sealed, Ordering::Release);
        if ending != TurnEnding::Completed && !(error.is_some() && answered) {
            // No later delivery may be written to a connection with a stopped or
            // unproven turn. Retire it and resume its session on the next send.
            turn.live.stop().await;
            turn.agent_gone.store(true, Ordering::Release);
        }
        let unsent = turn.unsent.lock().unwrap().take();
        let refused_unsent = if let Some(unsent) = unsent {
            // The prompt never reached the agent, and can't any more: its process is gone.
            ending = TurnEnding::Failed(Box::new(unsent));
            Some(true)
        } else {
            error.map(|error| {
                ending = TurnEnding::Failed(Box::new(error));
                match self.refusal_landing(&session.journal, &turn) {
                    Ok(landed) => !landed,
                    Err(error) => {
                        tracing::warn!(target:"antigravity", %error, "could not verify whether the refused prompt landed");
                        false
                    }
                }
            })
        };
        if cut || sealed {
            turn.drop_held_words();
        } else {
            self.settle_words(&session, &turn).await;
        }
        if let Err(error) = self.sync(&session).await {
            tracing::warn!(target:"antigravity", %error, "Antigravity could not index the end of a turn");
        }
        if cut || sealed {
            if let Err(error) = self.seal_cut(&session, &turn).await {
                tracing::warn!(target:"antigravity", session = %session.reference, %error,
                    "the turn Antigravity's exit cut could not be recorded as cut");
            }
        }
        // The agent's journal says after a restart whether it has the prompt of a cut run.
        let goes_on = self.runner().is_some_and(|runner| {
            runner
                .waits_for_restart(&session.reference)
                .unwrap_or(false)
        });
        if refused_unsent.is_none() && !goes_on && !turn.landed.load(Ordering::Acquire) {
            if let Ok(mut ledger) = self.ledger.lock() {
                // A failed or killed process may have sent a request before it
                // committed the proof. Missing history doesn't prove non-delivery.
                let _ = ledger.transition(&turn.id, ReceiptState::OutcomeUnknown, crate::now());
            }
        }
        self.settle_unlanded(&turn);
        if let Some(runner) = self.runner() {
            if let Err(error) = self.release_notes(&session, &runner, |_| true).await {
                tracing::warn!(target: "antigravity", session = %session.reference, %error,
                    "the notes in the turn's last answers could not be settled");
            }
        }
        turn.live.gate.end();
        *turn.outcome.lock().unwrap() = Some(TurnOutcome {
            ending,
            usage: turn.steers.usage(),
            refused_unsent,
        });
        turn.sent.notify_one();
        if let Some(runner) = self.runner() {
            runner.host_reported(&session.reference).await;
            runner.note_agent_stream_change(
                &session.reference,
                crate::agent_streams::Change::RunEnded,
            );
        }
    }

    async fn watch_turn(
        &self,
        session: &Arc<Session>,
        turn: &Arc<Turn>,
        refusal: &mut TerminalRefusal,
    ) -> Result<Value, String> {
        // Resume can rewrite the recorded tip before the next prompt. Reconcile it
        // before the agent writes any newer steps.
        self.sync(session)
            .await
            .map_err(|error| error.to_string())?;
        session.blocks.lock().unwrap().begin(turn.floor);
        if let Some(runner) = self.runner() {
            runner
                .forget_unstored_blocks(&session.reference, None)
                .await
                .map_err(|error| error.to_string())?;
        }
        // The tools this run is offered, and a plan change due at its start, go on the agent
        // before its prompt. If the agent doesn't list the tools, the prompt isn't sent and the
        // run ends with the reason. A turn that goes on after a cut keeps the plan its run
        // started with.
        if let Some(runner) = self.runner().filter(|_| turn.trigger.is_none()) {
            if let Err(why) = self
                .install_due_change(&runner, &session.reference, &turn.live)
                .await
            {
                *turn.unsent.lock().unwrap() = Some(
                    RunError::new(
                        "runner",
                        why.clone(),
                        cortexkit_role_llm_runner::errors::run_error_classes::HOST_RELAUNCH_FAILED,
                    )
                    .with_reason(PLAN_TOOLS_UNLISTED.to_owned()),
                );
                return Err(why);
            }
        }
        #[cfg(test)]
        self.pause_at_gate(true).await;
        let mut steer = None;
        let reply = loop {
            let (reply, steered) = self
                .run_prompt(session, turn, steer.as_ref(), refusal)
                .await?;
            if refusal
                .as_ref()
                .is_some_and(|signal| signal.borrow().is_some())
            {
                return Ok(reply);
            }
            if !steered {
                break reply;
            }
            #[cfg(test)]
            self.pause_at_gate(false).await;
            // A stop that came meanwhile found no prompt running to cancel.
            steer = self.next_steer(session, turn)?;
            let Some(next) = &steer else {
                return Ok(json!({"stopReason":"cancelled"}));
            };
            tracing::info!(target: "antigravity", session = %session.reference, delivery = %next.id.0,
                "a message goes to the agent after its finished tool call, in the same run");
        };
        turn.hold_final_row.store(false, Ordering::Release);
        match reply["stopReason"].as_str() {
            Some("cancelled") if turn.stopping() => return Ok(reply),
            Some("end_turn") => (),
            _ => return Err("Antigravity did not finish its turn".into()),
        }
        // The agent also ends its turn once it gave up on a model request. It stores no answer
        // then, so there is none to wait for.
        if let Some(error) = turn.live.unanswered() {
            // An agent that is asked to end breaks off its model request, answers its prompt
            // and goes. That is no failure of the model: the turn was cut.
            let gone = tokio::time::timeout(LEAVES_WAIT, turn.live.acp.closed());
            if gone.await.is_ok() {
                return Err(acp::STDOUT_CLOSED.into());
            }
            *turn.unanswered.lock().unwrap() = Some(error);
            return Ok(reply);
        }
        let deadline = tokio::time::Instant::now() + JOURNAL_WAIT;
        let mut gone = false;
        loop {
            let rows = session.journal.newest(1)?;
            if rows
                .last()
                .is_some_and(|(idx, body)| *idx > turn.floor && history::finished_turn(body))
            {
                self.sync(session)
                    .await
                    .map_err(|error| error.to_string())?;
                if turn.landed.load(Ordering::Acquire) && turn.steers.landed() {
                    return Ok(reply);
                }
            } else if gone {
                return Err(acp::STDOUT_CLOSED.into());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err("Antigravity ended its turn without storing an answer.".into());
            }
            tokio::select! {
                _ = wait_for_refusal(refusal) => return Ok(reply),
                // An agent that is asked to end answers its prompt before it does. Without a
                // stored answer it was lost in the middle of its turn. It may have stored one
                // just before it went, so the journal is read once more.
                () = turn.live.acp.closed(), if !gone => gone = true,
                _ = tokio::time::sleep(JOURNAL_POLL) => (),
            }
        }
    }

    /// Write one native prompt of the turn, the run's own or `steer`, and wait until the
    /// agent answers it. Answers the agent's reply, and whether its turn was ended here for
    /// the next steer.
    async fn run_prompt(
        &self,
        session: &Arc<Session>,
        turn: &Arc<Turn>,
        steer: Option<&steers::Kept>,
        refusal: &mut TerminalRefusal,
    ) -> Result<(Value, bool), String> {
        // Never drop one: the words shown live have to be the stored ones. What waits here is
        // no longer than the model's reply.
        let (send, mut updates) = mpsc::unbounded_channel();
        let written = Notify::new();
        let resume = turn
            .trigger
            .as_deref()
            .map(crate::antigravity::resume::prompt);
        let (text, sent) = match steer {
            Some(steer) => (&steer.text, &written),
            None => (resume.as_ref().unwrap_or(&turn.text), &turn.sent),
        };
        // A photo sent without words is the whole message.
        let mut content = Vec::new();
        if !text.is_empty() {
            content.push(json!({"type":"text","text":text}));
        }
        // A turn that goes on after a restart has its message, and its pictures, already.
        let message = match steer {
            Some(steer) => Some(&steer.id),
            None => resume.is_none().then_some(&turn.id),
        };
        if let Some(message) = message {
            content.extend(self.pictures_sent_with(message)?);
        }
        let prompt = turn
            .live
            .acp
            .prompt(turn.native, content, sent, move |update| {
                let _ = send.send(update);
            });
        tokio::pin!(prompt);
        let pace = &turn.live.gate.pace;
        let poll = tokio::time::sleep(Duration::ZERO);
        tokio::pin!(poll);
        let mut steered_by = None;
        let reply = loop {
            tokio::select! {
                biased;
                _ = wait_for_refusal(refusal) => {
                    // Finish reading the cancelled prompt before reusing the ACP connection.
                    let (_, reply) = tokio::time::timeout(REFUSAL_CANCEL_WAIT, async {
                        tokio::join!(turn.interrupt(), &mut prompt)
                    }).await.map_err(|_| "Antigravity did not answer the refusal cancel")?;
                    break reply?;
                }
                _ = written.notified() => {
                    // A stop asked for while this prompt was being written cancelled the
                    // prompt before it, or nothing.
                    if turn.stopping() {
                        turn.live.acp.cancel(turn.native).await?;
                    }
                }
                _ = turn.steers.request_held(), if steered_by.is_none() => {
                    steered_by = Some(tokio::time::Instant::now() + STEER_CANCEL_WAIT);
                    turn.live.acp.cancel(turn.native).await?;
                }
                result = &mut prompt => break result?,
                Some(update) = updates.recv() => {
                    pace.heard();
                    self.take_updates(session, turn, update, &mut updates).await;
                }
                _ = turn.reported.notified(), if turn.before_start() => {
                    self.release_words(session, turn).await;
                }
                () = pace.woken.notified() => {
                    // A read that is due soon anyway stays as it is, or a stream of words
                    // would put off or repeat it with each piece.
                    let now = tokio::time::Instant::now();
                    if poll.deadline() > now + JOURNAL_POLL {
                        poll.as_mut().reset(now);
                    }
                }
                () = &mut poll => {
                    #[cfg(test)]
                    pace.reads.fetch_add(1, Ordering::Relaxed);
                    if steered_by.is_some_and(|by| tokio::time::Instant::now() >= by) {
                        return Err("Antigravity did not end its turn for a message".into());
                    }
                    if let Err(error) = self.sync(session).await {
                        tracing::debug!(target:"antigravity", %error, "Antigravity step journal is not ready");
                    }
                    self.release_words(session, turn).await;
                    // Nothing is indexed past the prompt before the run's start.
                    let wait = if turn.before_start() { JOURNAL_POLL } else { pace.wait() };
                    poll.as_mut().reset(tokio::time::Instant::now() + wait);
                }
            }
        };
        while let Ok(update) = updates.try_recv() {
            self.take_updates(session, turn, update, &mut updates).await;
        }
        turn.steers.part_ended(reply_usage(&reply));
        Ok((reply, steered_by.is_some()))
    }

    #[cfg(test)]
    async fn pause_at_gate(&self, before_prompt: bool) {
        let gate = self.steer_gate.lock().unwrap().clone();
        let closed =
            |gate: &Arc<steers::Gate>| gate.holds_prompt.load(Ordering::SeqCst) == before_prompt;
        if let Some(gate) = gate.filter(closed) {
            gate.reached.notify_one();
            gate.go.notified().await;
        }
    }

    /// The newest message that the runner has of the session, once it took in what the agent
    /// wrote by now.
    pub(in crate::antigravity) async fn newest_stored(
        &self,
        reference: &str,
    ) -> Result<Option<String>, crate::Error> {
        if let Some(session) = self.open_session(reference) {
            self.sync(&session).await?;
        }
        match self.runner() {
            Some(runner) => runner.newest_entry(reference),
            None => Ok(None),
        }
    }

    pub(super) async fn sync(&self, session: &Session) -> Result<(), crate::Error> {
        let Some(runner) = self.runner() else {
            return Ok(());
        };
        let _indexing = session.indexing.lock().await;
        let Some(record) = runner
            .session(&session.reference)
            .map_err(|error| error.message)?
        else {
            return Ok(());
        };
        let turn = session.turn.lock().unwrap().clone();
        // While a cut run waits for its turn, what its cut model request left behind is
        // still the end of the journal. No turn runs now, so it can be nothing else.
        if turn.as_ref().is_none_or(|turn| turn.ending().is_some())
            && runner.waits_for_restart(&session.reference)?
        {
            self.leave_out_cut_attempt(session, &runner).await?;
        }
        let mark = runner.dispatch_mark();
        let tip = runner.newest_stored_entry(&session.reference)?;
        let mut after = match tip.as_ref() {
            Some(tip) => session.journal.names().index(&tip.mid).ok_or_else(|| {
                format!(
                    "the index has message {}, which is no step of this Antigravity conversation",
                    tip.mid
                )
            })?,
            None => -1,
        };
        if let Some(turn) = turn.as_ref() {
            if !turn.landed.load(Ordering::Acquire) {
                self.prove_delivery(&session.journal, turn)?;
            }
            self.poll_steers(&session.journal, turn)?;
        }
        // Steps up to the turn's start are over. Without a turn, all are.
        self.release_notes(session, &runner, |idx| {
            turn.as_ref()
                .is_none_or(|turn| turn.ending().is_some() || idx <= turn.floor)
        })
        .await?;
        if let Some(tip) = tip {
            let point = session
                .journal
                .point(after)?
                .ok_or("Antigravity's recorded step is missing")?;
            if digest(&point) != tip.entry_digest {
                // Only the recorded tip can be rewritten. An older changed body
                // fails the runner's stored digest on a point read instead. The cut
                // counts the entries before the tip, from where the stored window starts,
                // which the index tells without reading its rows.
                let first = runner
                    .stored_entries_before(&session.reference, None, 0)?
                    .first_ordinal;
                let count = usize::try_from(
                    tip.ordinal
                        .checked_sub(first)
                        .ok_or("Antigravity index is unordered")?,
                )?;
                let pictures = step_pictures(&session.journal, &point)?;
                let mut replacement = batch(record.lineage.clone(), [point]);
                if let Some(facts) = pictures {
                    replacement.steps.push(Step {
                        step_facts: vec![facts],
                        ..Default::default()
                    });
                }
                runner
                    .replace_after_prefix(
                        &session.reference,
                        count,
                        replacement,
                        Default::default(),
                        mark,
                    )
                    .await?;
                runner
                    .record_transcript_change(&session.reference, tip.ordinal)
                    .await;
            }
        }
        let ordered = runner.block_order_on(HARNESS);
        let submit_active = runner
            .structured_submit_active(&session.reference)
            .map_err(|error| error.message)?;
        // The newest stopped reply that was looked at and stays in the chat.
        let mut kept = -1;
        loop {
            let page = session.journal.page(after)?;
            if page.is_empty() {
                break;
            }
            // Every step here is one the runner doesn't have yet, so leaving a reply out
            // moves no message that readers have.
            if self
                .leave_out_discarded(session, &runner, turn.as_deref(), &page)
                .await?
            {
                continue;
            }
            // One at a time, with the steps before it stored: a stopped reply is counted at
            // the place it would have had.
            let stopped = |kept: i64| {
                page.iter().position(|(idx, body)| {
                    *idx > kept && stopped_step(turn.as_deref(), *idx, body)
                })
            };
            if stopped(kept) == Some(0) {
                if self
                    .drop_stopped_reply(session, &runner, turn.as_deref(), &page, mark)
                    .await?
                {
                    continue;
                }
                kept = page[0].0;
            }
            let next_stopped = stopped(kept);
            let more = page.len() == history::PAGE || next_stopped.is_some();
            let mut page = page;
            if let Some(at) = next_stopped {
                page.truncate(at);
            }
            let count = page.len();
            let mut finished = Vec::new();
            let mut step_facts = Vec::new();
            let mut tool_steps = Vec::new();
            // Ordered readers know a reply's blocks before its message, and the runner gives the
            // message their places. A reply that nobody followed live has none.
            let mut block_frames = Vec::new();
            let mut unseen = Vec::new();
            for (idx, body) in page {
                if let Some(turn) = turn
                    .as_ref()
                    .filter(|turn| idx > turn.floor && turn.ending().is_none())
                {
                    // While a turn still writes its current model/tool row, do not
                    // claim that its transient digest has become history. The agent
                    // rewrites a model row in place as its reply streams, and a stored
                    // row that later changes reads as a rewrite of the session's
                    // history; the streaming words reach readers as live events instead.
                    // A tool row is final once the agent gives it a final status, a failed
                    // call's (ERROR) included, so the failure reaches readers while the turn
                    // goes on, as an answered call does.
                    if body["kind"] == "tool" && !history::written(&body) {
                        break;
                    }
                    if body["kind"] == "model" && !history::written(&body) {
                        break;
                    }
                    // A reply that was stopped half way is shown when a person stopped it,
                    // and left out when a restart cut it.
                    if history::stopped_reply(&body)
                        && !turn.shows_half_reply.load(Ordering::Acquire)
                    {
                        break;
                    }
                    // The agent can seal the final reply before ACP sends its last
                    // text chunk. Once indexed, the runner treats such chunks as
                    // late. Wait only for the existing ACP drain, not for tool replies.
                    if turn.hold_final_row.load(Ordering::Acquire) && history::finished_turn(&body)
                    {
                        break;
                    }
                    if body["kind"] == "prompt" && !turn.landed_rows.lock().unwrap().contains(&idx)
                    {
                        break;
                    }
                    // Only the prompt until the run has started: a step stored after it
                    // would end its live words before they went out, and its calls' events
                    // would come before the run's start.
                    let prompt = turn.landed_rows.lock().unwrap().first().copied();
                    if turn.before_start() && prompt.is_some_and(|prompt| idx > prompt) {
                        break;
                    }
                    if body["kind"] == "model" {
                        let thinking = if runner.serves_thinking() {
                            session.journal.thinking(&body)?
                        } else {
                            None
                        };
                        if turn.awaits_words(idx, &body, thinking.as_deref()) {
                            break;
                        }
                    }
                }
                let notes = if body["kind"] == "tool" {
                    self.settle_result(session, &runner, &body).await?
                } else {
                    0
                };
                let live = turn
                    .as_ref()
                    .is_some_and(|turn| idx > turn.floor && turn.ending().is_none());
                let mut facts = step_pictures(&session.journal, &body)?;
                let mut own = std::borrow::Cow::Borrowed(&body);
                if let Some(found) = facts.as_ref().and_then(|facts| facts.pictures.as_ref()) {
                    found.leave_out_lines(own.to_mut());
                }
                if live {
                    tool_steps.extend(stored_tools(&own, notes));
                }
                if submit_active && body["kind"] == "tool" {
                    if let Some(submit_step) =
                        tools::stored_submit(&session.journal, session.native, idx, &body)?
                    {
                        facts
                            .get_or_insert_with(|| StepFacts {
                                mid: session.journal.names().mid(idx),
                                ..Default::default()
                            })
                            .submit_step = Some(submit_step);
                    }
                }
                step_facts.extend(facts);
                // The agent marks a reply that Google cut before its first word as failed and
                // asks again.
                // Its request was answered all the same, and says why the reply ended.
                let answered =
                    [history::STEP_DONE, history::STEP_ERROR].map(|status| json!(status));
                if body["kind"] == "model" && answered.contains(&body["status"]) {
                    session.answer_check_step(&runner, idx)?;
                    if let Some(facts) = session.answered_step(idx)? {
                        let prompt = [facts.input_tokens, facts.cached_input_tokens];
                        if prompt.iter().any(Option::is_some) {
                            // Before the step is stored: the notice that tells the
                            // compaction provider of it carries its prompt size.
                            runner.request_answered(
                                &session.reference,
                                &facts.mid,
                                prompt.into_iter().flatten().sum(),
                            );
                        }
                        step_facts.push(facts);
                    }
                }
                if ordered && body["kind"] == "model" {
                    if live {
                        block_frames.extend(session.blocks.lock().unwrap().finish(idx, &body));
                    } else {
                        unseen.push(session.journal.names().mid(idx));
                    }
                }
                after = idx;
                finished.push(body);
            }
            if finished.is_empty() {
                break;
            }
            let took = finished.len();
            // A rewrite establishes a new lineage; read that index name back once
            // for the next page rather than handing it an old generation.
            let Some(record) = runner
                .session(&session.reference)
                .map_err(|error| error.message)?
            else {
                break;
            };
            let mut batch = batch(record.lineage, finished);
            if !step_facts.is_empty() {
                batch.steps.push(Step {
                    step_facts,
                    ..Default::default()
                });
            }
            if !block_frames.is_empty() {
                ingest(&runner, session, block_frames).await;
            }
            runner
                .batch_read_at(&session.reference, batch, mark)
                .await?;
            if !unseen.is_empty() {
                let mids = unseen.iter().map(String::as_str).collect();
                ingest(&runner, session, vec![display_drained(mids)]).await;
            }
            // The compaction provider hears of a chat's new messages only from here.
            runner.compaction_wrote(&session.reference);
            if let Some(turn) = turn.as_ref().filter(|_| !tool_steps.is_empty()) {
                // Once the assistant message is indexed, the subscription can read
                // the call's name and arguments from it even if ACP was early.
                let frames = tool_frames(&mut turn.tool_mids.lock().unwrap(), tool_steps);
                if !frames.is_empty() {
                    ingest(&runner, session, frames).await;
                }
            }
            if !more || took < count {
                break;
            }
        }
        Ok(())
    }

    fn prove_delivery(&self, journal: &history::Journal, turn: &Turn) -> Result<(), crate::Error> {
        #[cfg(test)]
        if self.gated(|gate| &gate.hides_start) {
            return Ok(());
        }
        let page = journal.page(turn.floor)?;
        let Some((idx, row)) = page.first() else {
            return Ok(());
        };
        if !matches_prompt(row, &turn.text)
            || !page.iter().skip(1).any(|(_, row)| row["kind"] == "model")
        {
            return Ok(());
        }
        self.land_start(journal, turn, *idx)
    }

    /// Land the turn's own prompt once its step is stored, as the agent asks for a model
    /// step with it. A restart then finds a run that has started, whatever came of the
    /// request.
    pub(super) fn prove_start(
        &self,
        journal: &history::Journal,
        turn: &Turn,
    ) -> Result<(), crate::Error> {
        #[cfg(test)]
        if self.gated(|gate| &gate.hides_start) {
            return Ok(());
        }
        match journal.page(turn.floor)?.first() {
            Some((idx, row)) if !turn.landed() && matches_prompt(row, &turn.text) => {
                self.land_start(journal, turn, *idx)
            }
            _ => Ok(()),
        }
    }

    fn refusal_landing(
        &self,
        journal: &history::Journal,
        turn: &Turn,
    ) -> Result<bool, crate::Error> {
        if turn.landed.load(Ordering::Acquire) {
            return Ok(true);
        }
        let mut after = turn.floor;
        loop {
            let page = journal.page(after)?;
            if let Some((idx, _)) = page.iter().find(|(_, row)| matches_prompt(row, &turn.text)) {
                self.land_start(journal, turn, *idx)?;
                return Ok(true);
            }
            if page.len() < history::PAGE {
                return Ok(false);
            }
            after = page.last().expect("full journal page").0;
        }
    }

    /// Land the prompt that started the turn on the stored step `idx`.
    fn land_start(
        &self,
        journal: &history::Journal,
        turn: &Turn,
        idx: i64,
    ) -> Result<(), crate::Error> {
        self.land(&turn.id, journal.names().mid(idx))?;
        turn.landed_on(idx);
        turn.landed.store(true, Ordering::Release);
        Ok(())
    }

    /// Publish `update` and the updates that already wait behind it, at most
    /// [`UPDATES_AT_ONCE`], or hold them until the run has started. Nothing is waited for, so
    /// a piece that comes alone goes out at once.
    async fn take_updates(
        &self,
        session: &Arc<Session>,
        turn: &Arc<Turn>,
        update: Value,
        waiting: &mut mpsc::UnboundedReceiver<Value>,
    ) {
        let thinking = self.runner().is_some_and(|runner| runner.serves_thinking());
        let events: Vec<Value> = std::iter::once(update)
            .chain(std::iter::from_fn(|| waiting.try_recv().ok()))
            .take(UPDATES_AT_ONCE)
            .filter_map(|update| live_event(session.journal.names(), &update, thinking))
            .collect();
        if events.is_empty() {
            return;
        }
        let first = match &mut *turn.words.lock().unwrap() {
            Words::Flow => None,
            Words::Dropped(count) => {
                *count += events.len();
                return;
            }
            Words::Held(held) => {
                let first = held.is_empty();
                held.extend(events.iter().cloned());
                Some(first)
            }
        };
        match first {
            None => {
                // One step at a time. The first words of the next step have the stored steps
                // read, and a step is indexed there only if `shown` has all its words.
                for step in events.chunk_by(|a, b| a["mid"] == b["mid"]) {
                    self.publish(session, step.to_vec()).await;
                    #[cfg(test)]
                    turn.handed_over.fetch_add(1, Ordering::Relaxed);
                    let mut shown = turn.shown.lock().unwrap();
                    step.iter().for_each(|event| shown.add(event));
                }
            }
            // The journal tells of the prompt by now. Don't wait for the next poll.
            Some(true) => {
                if let Err(error) = self.sync(session).await {
                    tracing::debug!(target:"antigravity", %error, "Antigravity step journal is not ready");
                }
                self.release_words(session, turn).await;
            }
            Some(false) => {}
        }
    }

    /// Publish the words held for the run's start once it is stored. Until then have the
    /// runner look at the session as soon as the prompt has landed.
    async fn release_words(&self, session: &Arc<Session>, turn: &Arc<Turn>) {
        let Some(runner) = self.runner().filter(|_| turn.before_start()) else {
            return;
        };
        match runner.run_start(
            &session.reference,
            turn.run_id.as_deref().unwrap_or_default(),
        ) {
            Ok(RunStart::Started) => {
                let held = match &mut *turn.words.lock().unwrap() {
                    Words::Held(held) => std::mem::take(held),
                    _ => Vec::new(),
                };
                self.publish(session, held.clone()).await;
                let mut shown = turn.shown.lock().unwrap();
                held.iter().for_each(|event| shown.add(event));
                // Only now may the steps they belong to be indexed.
                *turn.words.lock().unwrap() = Words::Flow;
            }
            Ok(RunStart::Pending) => {
                if turn.landed.load(Ordering::Acquire)
                    && !turn.reporting.swap(true, Ordering::AcqRel)
                {
                    // Not awaited here: the runner's pass can wait on this turn, when it
                    // hands over the message that stops it.
                    let (reference, turn) = (session.reference.clone(), turn.clone());
                    tokio::spawn(async move {
                        runner.host_reported(&reference).await;
                        turn.reporting.store(false, Ordering::Release);
                        turn.reported.notify_one();
                    });
                }
            }
            Ok(RunStart::Never) => {
                let mut words = turn.words.lock().unwrap();
                if let Words::Held(held) = &*words {
                    *words = Words::Dropped(held.len());
                }
            }
            Err(error) => {
                tracing::debug!(target:"antigravity", %error, "the run's start can't be read yet");
            }
        }
    }

    /// The turn is over: publish the words still held if the run has started, and drop them
    /// if it hasn't. A run whose prompt landed gets a moment to start.
    async fn settle_words(&self, session: &Arc<Session>, turn: &Arc<Turn>) {
        let deadline = tokio::time::Instant::now() + RUN_START_WAIT;
        while turn.before_start() {
            if let Err(error) = self.sync(session).await {
                tracing::debug!(target:"antigravity", %error, "Antigravity step journal is not ready");
            }
            self.release_words(session, turn).await;
            if !turn.before_start() {
                break;
            }
            if !turn.landed.load(Ordering::Acquire) || tokio::time::Instant::now() >= deadline {
                let mut words = turn.words.lock().unwrap();
                if let Words::Held(held) = &*words {
                    *words = Words::Dropped(held.len());
                }
                break;
            }
            let _ = tokio::time::timeout(JOURNAL_POLL, turn.reported.notified()).await;
        }
        if let Words::Dropped(count @ 1..) = *turn.words.lock().unwrap() {
            tracing::info!(target: "antigravity", session = %session.reference, delivery = %turn.id.0, count,
                "live words of a turn whose run never started were dropped");
        }
    }

    /// Leave out for good the replies of `page` that the agent threw away, and take their
    /// words back from live readers. Answers whether there were any.
    async fn leave_out_discarded(
        &self,
        session: &Session,
        runner: &Runner,
        turn: Option<&Turn>,
        page: &[(i64, Value)],
    ) -> Result<bool, crate::Error> {
        let discarded: Vec<_> = page
            .iter()
            .filter(|(_, body)| history::discarded(body))
            .collect();
        let Some((newest, _)) = discarded.last() else {
            return Ok(false);
        };
        let keys = discarded
            .iter()
            .map(|(_, body)| history::left_out_key(body).ok_or("a stored step has no id"))
            .collect::<Result<Vec<_>, _>>()?;
        runner
            .exclude_host_messages(&session.reference, &keys)
            .await?;
        session.discarded.fetch_max(*newest, Ordering::AcqRel);
        // Its request was answered all the same. Should the agent give up, the run still says
        // why its last reply ended.
        let run = turn.and_then(|turn| Some((turn.floor, turn.run_id.as_deref()?)));
        for (idx, _) in &discarded {
            let Some((_, run)) = run.filter(|(floor, _)| idx > floor) else {
                continue;
            };
            let facts = session.answered_step(*idx)?;
            if let Some(finish) = facts.and_then(|facts| facts.finish_reason) {
                runner.record_left_out_finish(&session.reference, run, &finish)?;
            }
        }
        tracing::info!(target: "antigravity", session = %session.reference, step = *newest,
            "a reply the agent threw away is left out of the chat");
        session.blocks.lock().unwrap().withdraw(*newest);
        let reset = json!({"kind":"display","event":{"type":"display_reset"}});
        ingest(runner, session, vec![reset]).await;
        let mids: Vec<_> = discarded
            .iter()
            .map(|(idx, _)| session.journal.names().mid(*idx))
            .collect();
        runner
            .forget_unstored_blocks(&session.reference, Some(&mids))
            .await?;
        Ok(true)
    }

    /// Leave the reply at the head of `page`, which a stop ended half way, out of the chat
    /// ([`Runner::drop_stopped_reply`]). Answers `false` for one that is stored like any
    /// other step.
    async fn drop_stopped_reply(
        &self,
        session: &Session,
        runner: &Runner,
        turn: Option<&Turn>,
        page: &[(i64, Value)],
        read_at: crate::runner::DispatchMark,
    ) -> Result<bool, crate::Error> {
        let Some(((idx, body), later)) = page.split_first() else {
            return Ok(false);
        };
        // The agent stores a tool step for a call it took up. It names a call of this reply,
        // and would stand in the chat without it.
        let answered = later
            .iter()
            .map(|(_, step)| step["kind"].as_str())
            .take_while(|kind| !matches!(kind, Some("prompt" | "model")))
            .any(|kind| kind == Some("tool"));
        if answered {
            return Ok(false);
        }
        let lineage = runner
            .session(&session.reference)
            .map_err(|error| error.message)?
            .ok_or("session_missing")?
            .lineage;
        let mut messages = batch(String::new(), [body.clone()]).messages;
        let reply = crate::runner::StoppedReply {
            lineage: &lineage,
            message: messages.pop().ok_or("a stored step has no message")?,
            facts: step_pictures(&session.journal, body)?,
            run: turn
                .filter(|turn| *idx > turn.floor)
                .and_then(|turn| turn.run_id.clone()),
            ids: vec![history::left_out_key(body).ok_or("a stored step has no id")?],
        };
        if !runner
            .drop_stopped_reply(&session.reference, reply, read_at)
            .await?
        {
            return Ok(false);
        }
        // Words of it that are still on their way aren't shown any more.
        session.discarded.fetch_max(*idx, Ordering::AcqRel);
        Ok(true)
    }

    /// Publish live words in their order.
    async fn publish(&self, session: &Session, events: Vec<Value>) {
        let Some(runner) = self.runner() else { return };
        let ordered = runner.block_order_on(HARNESS);
        for step in events.chunk_by(|a, b| a["mid"] == b["mid"]) {
            let idx = step[0]["mid"]
                .as_str()
                .and_then(|mid| session.journal.names().index(mid))
                .unwrap_or(-1);
            // The agent may start over after a reply it threw away. That reply's words are
            // taken back before the first words of the next one.
            if session.streaming.swap(idx, Ordering::AcqRel) != idx {
                if let Err(error) = self.sync(session).await {
                    tracing::debug!(target:"antigravity", %error, "Antigravity step journal is not ready");
                }
            }
            if idx <= session.discarded.load(Ordering::Acquire) {
                continue;
            }
            let mut batch = Vec::with_capacity(step.len());
            for event in step {
                if ordered {
                    batch.extend(session.blocks.lock().unwrap().before(idx, event));
                }
                batch.push(json!({"kind":"display","event":event}));
            }
            ingest(&runner, session, batch).await;
        }
    }
}

/// Whether step `idx` is a reply that a stop ended and that nothing changes any more: the
/// agent called it cancelled, or was gone before it finished it. While `turn` still runs, its
/// own steps aren't looked at.
fn stopped_step(turn: Option<&Turn>, idx: i64, body: &Value) -> bool {
    if body["kind"] != "model" {
        return false;
    }
    let turn = turn.filter(|turn| idx > turn.floor && turn.ending().is_none());
    let (over, agent_gone) = turn.map_or((true, true), |turn| {
        (
            turn.shows_half_reply.load(Ordering::Acquire),
            turn.agent_gone.load(Ordering::Acquire),
        )
    });
    (over && history::stopped_reply(body)) || (over && agent_gone && !history::written(body))
}

/// Hand live frames to the runner. They are best effort: readers get the stored steps anyway.
async fn ingest(runner: &Runner, session: &Session, batch: Vec<Value>) {
    let batch = EventBatch { batch, gap: false };
    if let Err(error) = runner.ingest_events(&session.reference, batch).await {
        tracing::debug!(target: "antigravity", session = %session.reference, error,
            "live frames of a turn weren't taken");
    }
}

/// Stop the agent's turn from inside one of its model requests, and wait until it is over.
async fn end_turn(turn: &Turn) {
    let _ = turn.interrupt().await;
    while turn.ending().is_none() {
        tokio::time::sleep(JOURNAL_POLL).await;
    }
}

/// Whether step `row` stores a prompt with the words `text`. A message of photos alone has no
/// words, and its step no text part.
pub(super) fn matches_prompt(row: &Value, text: &str) -> bool {
    let stored = row["parts"][0]["text"].as_str().unwrap_or_default();
    row["kind"] == "prompt" && stored == text
}

impl AntigravityHost {
    /// The pictures sent with message `id`, in the sender's order, as the agent takes them.
    fn pictures_sent_with(&self, id: &DeliveryId) -> Result<Vec<Value>, String> {
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        let runner = self.runner().ok_or("the runner isn't attached")?;
        let files = runner
            .delivery_uploads(&id.0)
            .map_err(|error| format!("a message's pictures couldn't be read: {error}"))?;
        Ok(files
            .into_iter()
            .map(|(mime, bytes)| {
                json!({"type":"image","mimeType":mime,"data":STANDARD.encode(bytes)})
            })
            .collect())
    }
}

async fn wait_for_refusal(refusal: &mut TerminalRefusal) {
    if let Some(signal) = refusal {
        if signal.wait_for(Option::is_some).await.is_ok() {
            return;
        }
    }
    std::future::pending().await
}

impl Session {
    fn answer_check_step(&self, runner: &Runner, idx: i64) -> Result<(), crate::Error> {
        let seen = self.answer_check.lock().unwrap();
        if !seen.is_empty() {
            if let Some(response) = self.journal.response_id(idx)? {
                if let Some(evidence) = seen.iter().rev().find(|entry| entry.response == response) {
                    runner.answer_check_reply(
                        &self.reference,
                        &evidence.run,
                        &self.journal.names().mid(idx),
                        evidence.users.clone(),
                    );
                }
            }
        }
        Ok(())
    }

    /// What the gateway saw of the request that step `idx` stores the reply of, once.
    /// `None` for a step whose request another module instance forwarded.
    fn answered_step(&self, idx: i64) -> Result<Option<StepFacts>, crate::Error> {
        if self.answers.lock().unwrap().is_empty() {
            return Ok(None);
        }
        let Some(response) = self.journal.response_id(idx)? else {
            return Ok(None);
        };
        let mut answers = self.answers.lock().unwrap();
        Ok(answers
            .iter()
            .position(|(id, _)| *id == response)
            .and_then(|at| answers.remove(at))
            .map(|(_, facts)| StepFacts {
                mid: self.journal.names().mid(idx),
                ..facts
            }))
    }
}

pub(super) fn digest(value: &Value) -> String {
    crate::runner::store::harness_content::entry_digest(value)
}

/// What the runner keeps of the pictures of step `body`.
fn step_pictures(journal: &history::Journal, body: &Value) -> Result<Option<StepFacts>, String> {
    Ok(journal.pictures(body)?.map(|pictures| StepFacts {
        mid: body["id"].as_str().unwrap_or_default().to_owned(),
        pictures: Some(pictures),
        ..Default::default()
    }))
}

fn batch(lineage: String, bodies: impl IntoIterator<Item = Value>) -> Batch {
    Batch {
        historical: false,
        lineage,
        base: None,
        messages: bodies
            .into_iter()
            .map(|body| Message {
                mid: body["id"].as_str().unwrap_or_default().into(),
                live: false,
                point_read: false,
                tag_rendered: None,
                digest: crate::runner::store::transcript::digest(&body),
                edit: None,
                tags: Vec::new(),
                message: body,
            })
            .collect(),
        steps: Vec::new(),
        refusal: None,
    }
}

fn reply_usage(reply: &Value) -> Option<Usage> {
    let usage = &reply["usage"];
    Some(Usage {
        input: usage["inputTokens"].as_u64()?,
        output: usage["outputTokens"].as_u64()?,
        cache_read: usage["cachedReadTokens"].as_u64(),
        cache_write: usage["cachedWriteTokens"].as_u64(),
    })
}

fn failed(reason: &str) -> TurnEnding {
    TurnEnding::Failed(Box::new(cortexkit_role_llm_runner::run::RunError::new(
        "runner",
        reason,
        "antigravity_turn_unconfirmed",
    )))
}

/// The live event of an update of the agent. Its thinking has a part of its own, as on the
/// stored step: under the answer's part a reader that joins late would get it as the start of
/// the answer. It is left out unless readers get it there too (`thinking`).
fn live_event(names: &StepNames, update: &Value, thinking: bool) -> Option<Value> {
    // ACP tool updates have no assistant message ID. Leave tool controls to the
    // journal poll so a tool update does not index past text ACP already queued.
    match update["sessionUpdate"].as_str()? {
        kind @ ("agent_message_chunk" | "agent_thought_chunk") => {
            // The agent's own name for a step has only the step's number.
            let step = StepNames::plain().index(update["messageId"].as_str()?)?;
            let mid = names.mid(step);
            let (event_type, part) = if kind == "agent_thought_chunk" {
                if !thinking {
                    return None;
                }
                ("reasoning_delta", thinking::PART)
            } else {
                ("text_delta", blocks::WORDS)
            };
            Some(
                json!({"type":event_type,"mid":mid,"part":part,"delta":update["content"]["text"].as_str()?}),
            )
        }
        _ => None,
    }
}

enum StoredTool {
    Call {
        mid: String,
        id: String,
        /// The module's lane runs the call: one of the plan's tools, which the agent calls
        /// through the module's MCP server, not one of its own.
        plan_tool: bool,
    },
    Result {
        id: String,
        outcome: &'static str,
        output_bytes: usize,
    },
}

/// The calls and the result in `row`, the last `notes` bytes of the result being no words of
/// its tool.
fn stored_tools(row: &Value, notes: usize) -> impl Iterator<Item = StoredTool> + '_ {
    row["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(move |part| {
            if let Some(call) = part.get("functionCall") {
                return Some(StoredTool::Call {
                    mid: row["id"].as_str()?.to_owned(),
                    id: call["id"].as_str()?.to_owned(),
                    plan_tool: call["name"]
                        .as_str()
                        .is_some_and(crate::antigravity::tools::is_plan_tool),
                });
            }
            let result = part.get("functionResponse")?;
            let response = &result["response"];
            let (outcome, content) = if let Some(error) = response["error"].as_str() {
                // The module's tool server refused the call before its tool saw it.
                let refused =
                    error.ends_with(crate::runner::store::entry_codec::NOT_EXECUTED_AT_STEP_LIMIT);
                let outcome = if refused {
                    tool_outcomes::DENIED
                } else {
                    tool_outcomes::ERROR
                };
                (outcome, error)
            } else {
                (tool_outcomes::OK, response["output"].as_str()?)
            };
            Some(StoredTool::Result {
                id: result["id"].as_str()?.to_owned(),
                outcome,
                output_bytes: content.len().saturating_sub(notes),
            })
        })
        .chain(
            crate::neutral::antigravity::answered_nothing(row).map(|id| StoredTool::Result {
                id: id.to_owned(),
                outcome: tool_outcomes::OK,
                output_bytes: 0,
            }),
        )
}

fn tool_frames(mids: &mut HashMap<String, String>, tools: Vec<StoredTool>) -> Vec<Value> {
    tools
        .into_iter()
        .filter_map(|tool| {
            let event = match tool {
                StoredTool::Call { mid, id, plan_tool } => {
                    mids.insert(id.clone(), mid.clone());
                    let mut started = json!({"type":"tool_started","mid":mid,"tool_call_id":id});
                    // The runner holds a plan call's start until the lane dispatches it,
                    // so the start carries the call's dispatch time and schema pin.
                    if plan_tool {
                        started["plan_tool"] = json!(true);
                    }
                    started
                }
                StoredTool::Result {
                    id,
                    outcome,
                    output_bytes,
                } => {
                    let mid = mids.remove(&id)?;
                    json!({"type":"tool_finished","mid":mid,"tool_call_id":id,
                        "outcome":outcome,"output_bytes":output_bytes})
                }
            };
            Some(json!({"kind":"control","role":"assistant","event":event}))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reply is stored before its last piece is sent. It waits for that piece, but not for
    /// one that never comes, and blank space at its ends doesn't count.
    #[test]
    fn antigravity_a_stored_reply_waits_for_its_last_live_words() {
        let mut shown = Shown::new(StepNames::plain());
        let piece = |part: &str, delta: &str| json!({"mid":"step-3","part":part,"delta":delta});
        let start = Instant::now();
        shown.add(&piece(thinking::PART, "First "));
        shown.add(&piece("0", "\n\nOne "));
        assert!(shown.missing(3, "One two.", "", start));
        shown.add(&piece("0", "two."));
        assert!(!shown.missing(3, "One two.", "", start));
        assert!(shown.missing(3, "One two.", "First this.", start));
        shown.add(&piece(thinking::PART, "this."));
        assert!(!shown.missing(3, "One two.", "First this.", start));
        // A call alone has no words to wait for.
        assert!(!shown.missing(5, "", "", start));
        assert!(shown.steps.is_empty());
        assert!(shown.missing(7, "Never sent.", "", start));
        assert!(!shown.missing(7, "Never sent.", "", start + LAST_WORDS_WAIT));
    }

    #[test]
    fn antigravity_a_photo_without_words_lands_on_a_step_without_words() {
        let step = |kind: &str, parts: Value| json!({"kind": kind, "parts": parts});
        let photo = json!({"inlineData": {"mimeType": "image/png", "data": "AA=="}});
        let words = json!({"text": "Look."});
        assert!(matches_prompt(&step("prompt", json!([])), ""));
        assert!(matches_prompt(&step("prompt", json!([photo])), ""));
        assert!(!matches_prompt(&step("prompt", json!([words, photo])), ""));
        assert!(!matches_prompt(&step("prompt", json!([photo])), "Look."));
        assert!(!matches_prompt(&step("model", json!([])), ""));
    }

    /// The agent names a step by its number alone in every conversation. Readers get the words
    /// under the id that the stored step will have in the chat.
    #[test]
    fn antigravity_live_words_have_the_id_of_the_stored_step() {
        let update = json!({"sessionUpdate":"agent_message_chunk","messageId":"step-3",
            "content":{"text":"Hello"}});
        let returned =
            StepNames::after_border("a0d2ad85-1f3b-4c5d-8e9f-001122334455".parse().unwrap());
        for (names, mid) in [
            (StepNames::plain(), "step-3"),
            (returned, "step-a0d2ad85-3"),
        ] {
            let event = live_event(&names, &update, false).unwrap();
            assert_eq!(event["mid"], mid);
            let mut shown = Shown::new(names);
            shown.add(&event);
            assert!(!shown.missing(3, "Hello", "", Instant::now()));
        }
    }

    /// Live pieces that wait together go to the runner together, and readers still get every
    /// one of them in order. Those of two replies are handed over apart, and each step's words
    /// count as shown once they are out.
    #[cfg(unix)]
    #[tokio::test]
    async fn antigravity_waiting_live_words_are_handed_over_together() {
        use crate::runner::stand_in::{fixture_for, owner};
        use crate::runner::tests::{send, worker_plan};

        let f = fixture_for(HARNESS);
        f.host.in_place.store(true, Ordering::SeqCst);
        let mut binding = owner();
        binding.identity = subc_protocol::BindIdentity::new(HARNESS, "s1");
        binding.set_folder("/tmp/project");
        let reference = binding.session_ref().unwrap();
        let mut first = send("hello", "first");
        first["plan"] = worker_plan();
        f.call(&binding, "session.send", first).await.unwrap();
        f.handover_finished(&reference).await;

        let config = Config {
            executable: Default::default(),
            version: crate::antigravity::PINNED_VERSION.into(),
            gateway: true,
        };
        let host = AntigravityHost::new(f.ledger.clone(), config, f._dir.path());
        host.attach_runner(&f.runner);
        let mut session = super::super::starts::tests::open_chat(f._dir.path());
        Arc::get_mut(&mut session).unwrap().reference = reference.clone();
        let mut agent = tokio::process::Command::new("cat")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let gate = Arc::new(tools::Gate::new(Vec::new()));
        let server = mcp::Server::new();
        let token = server.admit(&reference, gate.clone());
        let live = Arc::new(Live {
            acp: acp::Connection::new(agent.stdin.take().unwrap(), agent.stdout.take().unwrap()),
            stopping: AtomicBool::new(false),
            process: AsyncMutex::new(None),
            gateway: Mutex::new(None),
            gate,
            mcp: tools::Registration {
                reference: reference.clone(),
                server,
                token,
            },
            listed: AtomicBool::new(true),
            start_text: String::new(),
            folder: session.folder.clone(),
            mcp_url: String::new(),
            module: PathBuf::new(),
            no_tools: false,
            model: RunModel {
                provider: "google".into(),
                model: "model".into(),
                variant: None,
            },
        });
        let turn = Arc::new(Turn {
            id: DeliveryId("delivery".into()),
            run_id: None,
            native: session.native,
            text: "hello".into(),
            trigger: None,
            cut: AtomicBool::new(false),
            shows_half_reply: AtomicBool::new(false),
            agent_gone: AtomicBool::new(false),
            floor: -1,
            counts_from: -1,
            live,
            sent: Notify::new(),
            interrupting: AtomicBool::new(false),
            landed: AtomicBool::new(true),
            hold_final_row: AtomicBool::new(true),
            tool_mids: Mutex::default(),
            unsent: Mutex::default(),
            unanswered: Mutex::default(),
            outcome: Mutex::new(None),
            steers: Default::default(),
            landed_rows: Mutex::default(),
            words: Mutex::new(Words::Flow),
            shown: Mutex::new(Shown::new(session.journal.names().clone())),
            reporting: AtomicBool::new(false),
            reported: Notify::new(),
            handed_over: Default::default(),
        });

        // Ten goes take them all, and the last one holds pieces of both replies.
        let replies = [(3, 0..600), (4, 600..10 * UPDATES_AT_ONCE)];
        let (queue, mut updates) = mpsc::unbounded_channel();
        for (step, pieces) in replies.clone() {
            for piece in pieces {
                let update = json!({"sessionUpdate":"agent_message_chunk",
                    "messageId":format!("step-{step}"),"content":{"text":format!("{piece} ")}});
                queue.send(update).unwrap();
            }
        }
        while let Ok(update) = updates.try_recv() {
            host.take_updates(&session, &turn, update, &mut updates)
                .await;
        }
        assert_eq!(turn.handed_over.load(Ordering::Relaxed), 11);
        for (step, pieces) in replies {
            let words: String = pieces.map(|piece| format!("{piece} ")).collect();
            let live = f.runner.live_parts(&reference, &format!("step-{step}"));
            let live = live[0]["delta"].as_str().unwrap();
            assert_eq!(live.trim_end(), words.trim_end());
            assert_eq!(turn.shown.lock().unwrap().steps[&step].0, words);
        }
    }

    #[test]
    fn antigravity_tool_frames_join_stored_calls_and_measure_result_content() {
        let mut mids = HashMap::new();
        let assistant = json!({"id":"step-7","parts":[
            {"text":"Running two tools."},
            {"functionCall":{"id":"a","name":"mcp_thalamus_echo","args":{}}},
            {"functionCall":{"id":"b","name":"view_file","args":{}}},
        ]});
        assert_eq!(
            tool_frames(&mut mids, stored_tools(&assistant, 0).collect()),
            [
                json!({"kind":"control","role":"assistant","event":{
                    "type":"tool_started","mid":"step-7","tool_call_id":"a","plan_tool":true}}),
                json!({"kind":"control","role":"assistant","event":{
                    "type":"tool_started","mid":"step-7","tool_call_id":"b"}}),
            ]
        );

        for (mid, id, key, content, expected_outcome, bytes) in [
            ("step-8", "b", "error", "échec", "error", 6),
            ("step-9", "a", "output", "☀", "ok", 3),
        ] {
            let result = json!({"id":mid,"parts":[{"functionResponse":{
                "id":id,"name":"mcp_thalamus_echo","response":{(key):content}}}]});
            assert_eq!(
                tool_frames(&mut mids, stored_tools(&result, 0).collect()),
                [json!({"kind":"control","role":"assistant","event":{
                    "type":"tool_finished","mid":"step-7","tool_call_id":id,
                    "outcome":expected_outcome,"output_bytes":bytes}})]
            );
            assert!(tool_frames(&mut mids, stored_tools(&result, 0).collect()).is_empty());
        }
        assert!(mids.is_empty());

        mids.insert("c".to_owned(), "step-10".to_owned());
        let nothing = json!({"id":"step-11","kind":"tool","status":3,"toolCallId":"c","parts":[]});
        assert_eq!(
            tool_frames(&mut mids, stored_tools(&nothing, 0).collect()),
            [json!({"kind":"control","role":"assistant","event":{
                "type":"tool_finished","mid":"step-10","tool_call_id":"c",
                "outcome":"ok","output_bytes":0}})]
        );
    }
}
