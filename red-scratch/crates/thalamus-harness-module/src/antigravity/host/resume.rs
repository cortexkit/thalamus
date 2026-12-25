//! Going on with a turn that a restart cut.
//!
//! The agent runs under this module and sends its model requests through it, so a stop or a
//! crash of the module ends the agent in the middle of its turn, and so does an exit of the
//! agent itself. The runner keeps the run and asks for its turn again
//! ([`AntigravityHost::resume_turn`]). The host then resumes the agent's session and:
//!
//! 1. settles what the agent stored before it stopped: the run's own prompt, the steers it
//!    was given, and every finished step. What the cut model request left behind is left
//!    out for good ([`history::Journal::cut_attempt`]);
//! 2. ends the run when the journal holds a call without a result: nobody can say whether
//!    the tool ran, and no tool runs twice;
//! 3. sends the resume prompt ([`crate::antigravity::resume`]), which neither readers nor
//!    the model ever see. A run whose own prompt the agent never stored gets that prompt.
//!
//! The first model request then is the one that was cut. A steer that waited goes in at the
//! first request after finished results, as in any turn ([`super::steers`]).

use super::turns::{Begin, Turn};
use super::*;
use crate::runner::send::DeliveryPlace;

/// How long the turn before may take to end once its agent is gone or was told to stop.
const EARLIER_TURN_ENDS: Duration = Duration::from_secs(10);
/// The run's prompt has no delivery record, so its turn can't be started again.
const PROMPT_MISSING: &str = "restart_prompt_missing";
/// This release of the agent no longer serves the run's model.
const MODEL_UNAVAILABLE: &str = "restart_model_unavailable";

/// What the agent's journal says about a cut turn.
enum Cut {
    /// It goes on: the stored step of the run's own prompt, if the agent has stored it.
    GoesOn { prompt: Option<i64> },
    /// The run needs no turn any more.
    Over,
}

impl AntigravityHost {
    /// What a restart left behind in session `reference`, read from its record each time.
    pub(super) fn left_out(&self, reference: &str) -> history::LeftOut {
        let runner = self.runner.get().cloned();
        let reference = reference.to_owned();
        Arc::new(move || {
            let Some(runner) = &runner else {
                return Ok(Default::default());
            };
            runner
                .upgrade()
                .ok_or("the runner stopped")?
                .excluded_host_messages(&reference)
                .map_err(|error| error.to_string())
        })
    }

    /// The runner's name for the live session whose conversation is `native`.
    pub(super) fn reference_of(&self, native: &str) -> Option<String> {
        self.runner()?.live_native_session(HARNESS, native).ok()?
    }

    /// Start the cut turn of the waiting run again; `original` is the delivery that started
    /// it. `Ok(false)` when it can't be started now, or needn't be any more.
    pub(super) async fn resume_turn(
        &self,
        key: &str,
        id: &SessionId,
        trigger: &str,
        original: Option<&str>,
    ) -> Result<bool, &'static str> {
        let (Some(session), Some(runner), Some(host)) =
            (self.session(key, id), self.runner(), self.me.upgrade())
        else {
            return Ok(false);
        };
        let original = original
            .filter(|id| !id.is_empty())
            .map(|id| DeliveryId(id.to_owned()))
            .ok_or(PROMPT_MISSING)?;
        let receipt = match self.ledger.lock().map(|ledger| ledger.record(&original)) {
            Ok(Ok(Some(receipt))) => receipt,
            Ok(Ok(None)) => return Err(PROMPT_MISSING),
            _ => return Ok(false),
        };
        let failed = |what: &str, error: &str| {
            tracing::warn!(target: "antigravity", session = %session.reference, %error, what,
                "a turn cut by a restart can't go on yet");
            Ok(false)
        };
        if let Some(turn) = session.running_turn() {
            if turn.resumes(trigger) {
                return Ok(true);
            }
            if !end_earlier(&turn).await {
                return failed("earlier turn", "the turn before is still running");
            }
        }
        let Some(model) = session.model_of(&receipt.request).await else {
            return failed("model", "the session's model isn't known");
        };
        if !self.serves_provider(&model.provider) {
            return Err(MODEL_UNAVAILABLE);
        }
        let route_id = selected_route(&model).map_err(|error| {
            tracing::warn!(target: "antigravity", session = %session.reference, %error,
                "the model of a turn cut by a restart isn't served any more");
            MODEL_UNAVAILABLE
        })?;
        // The agent has to be back before its journal is read: until then the process that
        // was cut may still write to it.
        let live = match self.ensure_live(&session, &model, route_id).await {
            Ok(live) => live,
            Err(error) => return failed("agent", &error),
        };
        let prompt = match self.settle_cut(&session, &runner, &original, trigger).await {
            Ok(Cut::GoesOn { prompt }) => prompt,
            Ok(Cut::Over) => return Ok(false),
            Err(error) => return failed("journal", &error.to_string()),
        };
        // No reader indexes the journal while the turn is put in place: one that took the
        // new turn for the cut one would leave out its first reply.
        let _indexing = session.indexing.lock().await;
        let floor = match session.journal.newest(1) {
            Ok(rows) => rows.last().map_or(-1, |(idx, _)| *idx),
            Err(error) => return failed("journal", &error),
        };
        // A stop that came meanwhile has ended the run: nothing is written for it.
        let run = match (
            runner.restart_trigger_pending(&session.reference, trigger),
            runner.waiting_run(&session.reference),
        ) {
            (Ok(true), Ok(Some(run))) => run,
            (Ok(_), Ok(_)) => return Ok(false),
            (Err(error), _) | (_, Err(error)) => return failed("run", &error.to_string()),
        };
        let mut current = session.turn.lock().unwrap();
        if current.as_ref().is_some_and(|turn| turn.ending().is_none()) {
            return Ok(false);
        }
        // Under the turn's lock, as a steer that comes in: it is either taken here or finds
        // the new turn running.
        let steers = match self.steers_waiting(&session, &runner) {
            Ok(steers) => steers,
            Err(error) => return failed("steers", &error.to_string()),
        };
        tracing::info!(target: "antigravity", session = %session.reference, run = %run.run_id,
            prompt_stored = prompt.is_some(), steers = steers.len(), "a turn cut by a restart goes on");
        host.begin(
            &session,
            &mut current,
            Begin {
                id: original,
                text: receipt.request.text,
                trigger: prompt.is_some().then(|| trigger.to_owned()),
                run: Some(run),
                model,
                floor,
                // The run's step limit holds for all of it, before and after the restart.
                counts_from: prompt.unwrap_or(floor),
                live,
                steers,
            },
        );
        Ok(true)
    }

    /// Bring the runner up to date with what the agent stored before it stopped, and see
    /// how the cut turn stands.
    async fn settle_cut(
        &self,
        session: &Session,
        runner: &Runner,
        original: &DeliveryId,
        trigger: &str,
    ) -> Result<Cut, crate::Error> {
        let journal = &session.journal;
        self.land_stored_start(&session.reference, session.native, journal)?;
        self.land_stored_steers(session.native, journal)?;
        self.sync(session).await?;
        if runner
            .end_finished_cut_turn(&session.reference, trigger)
            .await?
        {
            return Ok(Cut::Over);
        }
        let landed = self
            .ledger
            .lock()
            .map_err(|_| "receipt ledger unavailable")?
            .record(original)?
            .filter(|receipt| matches!(receipt.state, ReceiptState::Landed { .. }))
            .and_then(|receipt| receipt.host_metadata)
            .and_then(|metadata| journal.names().index(&metadata.message_id.0));
        // The stored steps decide whether the agent has the prompt.
        let start = match landed {
            Some(idx) if journal.point(idx)?.is_some() => idx,
            _ => return Ok(Cut::GoesOn { prompt: None }),
        };
        let unanswered = journal.unanswered_calls(start)?;
        if unanswered.is_empty() {
            return Ok(Cut::GoesOn {
                prompt: Some(start),
            });
        }
        tracing::warn!(target: "antigravity", session = %session.reference, calls = ?unanswered,
            "a turn cut by a restart ends: the agent has no result of its last tool calls");
        runner
            .end_restart_unanswered(&session.reference, trigger, unanswered)
            .await?;
        Ok(Cut::Over)
    }

    /// Leave out for good what the model request the restart cut left behind: a half reply
    /// and the agent's report that the request broke off. A step readers have already stays.
    pub(super) async fn leave_out_cut_attempt(
        &self,
        session: &Session,
        runner: &Runner,
    ) -> Result<(), crate::Error> {
        let mut keys = Vec::new();
        for (idx, key) in session.journal.cut_attempt()? {
            if runner
                .stored_entry_by_mid(&session.reference, &session.journal.names().mid(idx))?
                .is_some()
            {
                break;
            }
            keys.push(key);
        }
        runner
            .exclude_host_messages(&session.reference, &keys)
            .await
    }

    /// The agent is gone in the middle of `turn`: leave out the reply it was receiving and,
    /// unless a stopping module has done so, hand the run to the runner as cut. The runner
    /// asks for its turn again once the agent can run.
    pub(super) async fn seal_cut(
        &self,
        session: &Session,
        turn: &Turn,
    ) -> Result<(), crate::Error> {
        let Some(runner) = self.runner() else {
            return Ok(());
        };
        if !turn.stopping() {
            self.leave_out_cut_attempt(session, &runner).await?;
        }
        if !turn.cut() {
            return Ok(());
        }
        // A run whose prompt has just landed is started first, so that its cuts are counted
        // from the same step every time.
        runner.host_reported(&session.reference).await;
        runner
            .seal_session_restart_if(&session.reference, HOST_EXITED, || {
                !self.closing.load(Ordering::Acquire)
            })
            .await
    }

    /// The steers of the waiting run that no agent has, in the order they came.
    fn steers_waiting(
        &self,
        session: &Session,
        runner: &Runner,
    ) -> Result<Vec<steers::Kept>, crate::Error> {
        let receipts = self
            .ledger
            .lock()
            .map_err(|_| "receipt ledger unavailable")?
            .session_receipts(&SessionId(session.native.to_string()))?;
        let mut waiting = Vec::new();
        for receipt in receipts {
            let request = receipt.request;
            if receipt.state == ReceiptState::Accepted
                && request.class == DeliveryClass::Steer
                && request.origin == DeliveryOrigin::Person
                && runner.delivery_place(&session.reference, &request.delivery_id)?
                    == Some(DeliveryPlace::JoinsRun)
            {
                let expires_at_ms =
                    runner.delivery_expiry(&session.reference, &request.delivery_id)?;
                waiting.push(steers::Kept {
                    id: request.delivery_id,
                    text: request.text,
                    expires_at_ms,
                });
            }
        }
        Ok(waiting)
    }
}

/// The reason a run cut by its agent's exit is sealed with, as on the other hosts.
const HOST_EXITED: &str = "host_exited";

/// Wait until `turn` is over. One whose agent still runs, as when a spending limit held its
/// request, is told to stop first.
async fn end_earlier(turn: &Turn) -> bool {
    if !turn.cut() {
        let _ = turn.interrupt().await;
    }
    let deadline = tokio::time::Instant::now() + EARLIER_TURN_ENDS;
    while turn.ending().is_none() {
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    true
}

impl Session {
    fn running_turn(&self) -> Option<Arc<Turn>> {
        self.turn
            .lock()
            .unwrap()
            .clone()
            .filter(|turn| turn.ending().is_none())
    }

    /// The model `request` runs under: its own, or the one the session's agent runs.
    pub(super) async fn model_of(&self, request: &DeliveryRequest) -> Option<RunModel> {
        match &request.model {
            Some(model) => Some(model.clone()),
            None => self
                .live
                .lock()
                .await
                .as_ref()
                .map(|live| live.model.clone()),
        }
    }
}
