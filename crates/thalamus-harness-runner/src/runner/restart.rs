use super::plan_pause::PlanPause;
use super::program_refusal::Wanted;
use super::spend_check::{RoutingPause, SpendPause, SpendPauseRef, VerdictPause};
use super::spend_resume::{ReaskSchedule, ResumeGrant};
use super::spend_wait::{self, UncheckedPause};
use super::{store, Error, RunRecord, Runner, SendRecord, SessionRecord};
use cortexkit_role_llm_runner::awaits::{AwaitParty, RunAwaits};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::atomic::Ordering;

pub(crate) const RESUME_AFTER_RESTART: bool = true;
/// For how long after its cut an answer still goes on by itself. In a chat that a person talks
/// to, that covers a computer that was shut down over a weekend or a holiday. A job that some
/// module started waits an hour: whoever wanted its answer has long given up after that.
const MAX_PAUSE_MS: u64 = 60 * 60 * 1_000;
pub(super) const MAX_CHAT_PAUSE_MS: u64 = 14 * 24 * MAX_PAUSE_MS;
const MAX_CUTS: u8 = 3;
pub(super) const REASON: &str = "restart";
pub(super) const LOOP: &str = "restart_loop";
const EXPIRED: &str = "restart_expired";

#[cfg(any(test, feature = "test-seams"))]
pub struct RestartOfferGate {
    pub arrived: tokio::sync::Notify,
    pub release: tokio::sync::watch::Receiver<bool>,
}

#[cfg(any(test, feature = "test-seams"))]
pub static RESTART_OFFER_GATES: std::sync::Mutex<
    std::collections::BTreeMap<String, std::sync::Arc<RestartOfferGate>>,
> = std::sync::Mutex::new(std::collections::BTreeMap::new());

/// Identifies the cut step by the last kept native entry, not by the abandoned
/// reply or the next trigger. Those IDs change every time this step is retried.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Restart {
    through: Option<String>,
    cuts: u8,
    #[serde(default, skip_serializing_if = "RestartKind::is_restart")]
    kind: RestartKind,
    // Keep the restart kind readable by a build that doesn't know about account waits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    plan: Option<Box<PlanPause>>,
    // Boxed like the members below: a run record is held by value in many futures, and
    // an inline pause made those futures overflow a 2 MiB stack.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    spend: Option<Box<VerdictPause>>,
    // Older builds decode `spend` as a budget verdict, so store the exact routing
    // request and its denial separately.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    routing_spend: Option<Box<RoutingPause>>,
    // Older builds require an estimate in the question of `spend` and `spend_grant`, so a
    // pause or a grant whose question has none is stored in a member of its own. Those
    // builds keep such a run paused, and resume a granted one like any restarted run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unpriced_spend: Option<Box<VerdictPause>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unchecked_spend: Option<Box<UncheckedPause>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) preflight_spend: Option<Box<spend_wait::Preflight>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unpriced_spend_grant: Option<Box<ResumeGrant>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) reask: Option<Box<ReaskSchedule>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    spend_grant: Option<Box<ResumeGrant>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    since_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trigger: Option<String>,
    /// The host has a resume trigger, but the replacement request has not asked
    /// for its plan yet. A trigger in the store or in the host is not a model step.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    awaiting_step: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) indeterminate_tool_calls: Vec<String>,
    /// The reply the restart cut, when it stays in the chat because it had sent a tool
    /// call. The host ended it as aborted, which says nothing about how this run ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kept_reply: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum RestartKind {
    #[default]
    Restart,
    Spend,
}

impl RestartKind {
    fn is_restart(&self) -> bool {
        *self == Self::Restart
    }
}

impl Restart {
    pub(super) fn cut(previous: Option<&Self>, through: Option<String>, now: u64) -> Self {
        let cuts = previous
            .filter(|previous| previous.through == through)
            .map_or(1, |previous| previous.cuts.saturating_add(1));
        let unclaimed = |grant: &Option<Box<ResumeGrant>>| {
            grant
                .clone()
                .filter(|grant| grant.request.is_none())
                .map(|mut grant| {
                    grant.armed = false;
                    grant
                })
        };
        Self {
            plan: previous
                .filter(|previous| previous.through == through)
                .and_then(|previous| previous.plan.clone()),
            through,
            cuts,
            kind: RestartKind::Restart,
            spend: None,
            routing_spend: None,
            unpriced_spend: None,
            unchecked_spend: None,
            preflight_spend: None,
            unpriced_spend_grant: previous
                .and_then(|previous| unclaimed(&previous.unpriced_spend_grant)),
            reask: None,
            spend_grant: previous.and_then(|previous| unclaimed(&previous.spend_grant)),
            since_ms: Some(now),
            trigger: None,
            awaiting_step: false,
            indeterminate_tool_calls: Vec::new(),
            kept_reply: previous.and_then(|previous| previous.kept_reply.clone()),
        }
    }

    pub(super) fn for_spend(
        tx: &store::Tx<'_>,
        run: &RunRecord,
        now: u64,
        pause: SpendPause,
    ) -> rusqlite::Result<Self> {
        let through = cut_through(tx, run)?;
        let cuts = run
            .restart
            .as_ref()
            .filter(|previous| previous.through == through)
            .map_or(0, |previous| previous.cuts);
        let mut restart = Self {
            through,
            cuts,
            kind: RestartKind::Spend,
            plan: None,
            spend: None,
            routing_spend: None,
            unpriced_spend: None,
            unchecked_spend: None,
            preflight_spend: None,
            unpriced_spend_grant: None,
            reask: None,
            spend_grant: None,
            since_ms: Some(now),
            trigger: None,
            awaiting_step: false,
            indeterminate_tool_calls: Vec::new(),
            kept_reply: run
                .restart
                .as_ref()
                .and_then(|previous| previous.kept_reply.clone()),
        };
        restart.update_spend_pause(pause);
        Ok(restart)
    }

    pub(super) fn for_plan(
        run: &RunRecord,
        through: Option<String>,
        now: u64,
        error: &Value,
    ) -> Self {
        let previous = run
            .restart
            .as_ref()
            .filter(|previous| previous.through == through);
        let mut restart = Self::cut(previous, through, now);
        // A provider refusal is not another interruption of the host.
        restart.cuts = previous.map_or(0, |previous| previous.cuts);
        let mut pause = PlanPause::new(error, now, restart.plan.as_deref());
        pause.spread_early_retry(&run.run_id);
        restart.plan = Some(Box::new(pause));
        restart.spend_grant = None;
        restart.unpriced_spend_grant = None;
        restart
    }

    pub(super) fn plan(&self) -> Option<&PlanPause> {
        self.plan.as_deref()
    }

    pub(super) fn plan_pause(&self) -> Option<&PlanPause> {
        self.plan().filter(|pause| !pause.going_on)
    }

    pub(super) fn plan_mut(&mut self) -> Option<&mut PlanPause> {
        self.plan.as_deref_mut()
    }

    pub(super) fn allow_plan(&mut self, now: u64) {
        self.since_ms = Some(now);
    }

    pub fn spend_pause(&self) -> Option<SpendPauseRef<'_>> {
        if !self.is_spend() {
            return None;
        }
        self.spend
            .as_deref()
            .or(self.unpriced_spend.as_deref())
            .map(SpendPause::Verdict)
            .or_else(|| self.routing_spend.as_deref().map(SpendPause::Routing))
            .or_else(|| self.unchecked_spend.as_deref().map(SpendPause::Unchecked))
    }

    /// The approval that the paused step waits for, when the runner asked for it itself: who
    /// was asked, and the question's id. An approval that routing asked for is routing's to
    /// take back (`routing::account_release`).
    pub(super) fn open_card(&self) -> Option<(&str, &str)> {
        let pause = self.spend_pause()?;
        let SpendPause::Verdict(verdict) = &pause else {
            return None;
        };
        Some((pause.approval_owner()?, verdict.question.request_id()))
    }

    pub(super) fn unchecked_spend(&self) -> Option<&UncheckedPause> {
        self.unchecked_spend.as_deref()
    }

    pub(super) fn before_delivery(wait: spend_wait::Preflight) -> Self {
        let mut restart = Self::cut(None, None, wait.since_ms);
        restart.since_ms = None;
        restart.preflight_spend = Some(Box::new(wait));
        restart
    }

    pub(super) fn update_spend_pause(&mut self, pause: SpendPause) {
        self.unchecked_spend = None;
        match pause {
            SpendPause::Verdict(pause) if pause.question.is_unpriced() => {
                self.unpriced_spend = Some(Box::new(pause));
            }
            SpendPause::Verdict(pause) => self.spend = Some(Box::new(pause)),
            SpendPause::Routing(pause) => self.routing_spend = Some(Box::new(pause)),
            SpendPause::Unchecked(pause) => self.unchecked_spend = Some(Box::new(pause)),
        }
    }

    pub(super) fn allow_spend(&mut self, now: u64, grant: ResumeGrant) {
        self.kind = RestartKind::Restart;
        self.since_ms = Some(now);
        self.trigger = None;
        self.awaiting_step = false;
        self.spend = None;
        self.routing_spend = None;
        self.unpriced_spend = None;
        self.unchecked_spend = None;
        self.reask = None;
        let grant = Some(Box::new(grant));
        (self.spend_grant, self.unpriced_spend_grant) =
            if grant.as_ref().is_some_and(|grant| grant.is_unpriced()) {
                (None, grant)
            } else {
                (grant, None)
            };
    }

    pub(super) fn spend_grant(&self) -> Option<&ResumeGrant> {
        self.spend_grant
            .as_deref()
            .or(self.unpriced_spend_grant.as_deref())
    }

    pub(super) fn spend_grant_mut(&mut self) -> Option<&mut ResumeGrant> {
        self.spend_grant
            .as_deref_mut()
            .or(self.unpriced_spend_grant.as_deref_mut())
    }

    fn arm_spend_grant(&mut self) {
        if let Some(grant) = self.spend_grant_mut() {
            grant.armed = true;
        }
    }

    /// The allowed step's own request is still open and goes on, so the run needs no resume.
    pub(super) fn go_on_with_held_step(&mut self) {
        self.arm_spend_grant();
        self.resumed();
    }

    /// Undo [`Self::go_on_with_held_step`] when nobody has used the allowance yet.
    pub(super) fn take_back_held_step(&mut self, now: u64) -> bool {
        let Some(grant) = self
            .spend_grant_mut()
            .filter(|grant| grant.armed && grant.request.is_none())
        else {
            return false;
        };
        grant.armed = false;
        self.since_ms = Some(now);
        true
    }

    fn is_spend(&self) -> bool {
        self.kind == RestartKind::Spend
    }

    fn awaits_restart(&self) -> bool {
        !self.is_spend() && self.since_ms.is_some()
    }

    pub fn too_many_cuts(&self) -> bool {
        !self.is_spend() && self.cuts >= MAX_CUTS
    }

    /// Whether the cut answer has waited too long, `in_chat` or in a module's job.
    pub fn expired(&self, now: u64, in_chat: bool) -> bool {
        let limit = if in_chat {
            MAX_CHAT_PAUSE_MS
        } else {
            MAX_PAUSE_MS
        };
        !self.is_spend()
            && self
                .since_ms
                .is_some_and(|since| now.saturating_sub(since) >= limit)
    }

    pub(super) fn exclude_hold_time(&mut self, held_since: u64, now: u64) -> bool {
        let mut changed = false;
        if let Some(since) = self.since_ms.as_mut() {
            super::hold::shift_since(since, held_since, now);
            changed = true;
        }
        if let Some(plan) = self.plan_mut() {
            plan.exclude_hold_time(held_since, now);
            changed = true;
        }
        changed
    }

    /// The id of the resume prompt chosen for this cut, once one was offered.
    pub(super) fn trigger(&self) -> Option<&str> {
        self.trigger.as_deref()
    }

    pub(super) fn resumed(&mut self) {
        self.since_ms = None;
        self.awaiting_step = false;
    }

    pub(super) fn awaits(&self) -> Option<RunAwaits> {
        if let Some(pause) = self.plan_pause() {
            return Some(pause.awaits());
        }
        let mut wait = RunAwaits::new(AwaitParty::Runner, self.since_ms?);
        if let Some(unchecked) = self.unchecked_spend() {
            wait.reason = Some(unchecked.reason().to_owned().into());
            wait.deadline_ms = unchecked.deadline_ms;
            return Some(wait);
        }
        wait.reason = Some(
            if self.is_spend() {
                cortexkit_role_llm_runner::live::run_reasons::SPEND_LIMIT
            } else {
                REASON
            }
            .to_owned()
            .into(),
        );
        Some(wait)
    }
}

impl RunRecord {
    /// The hidden prompt that resumed this run's cut step, and the last entry kept before
    /// the cut, once the replacement step has asked for its plan. From then on the run's
    /// turn is the one the trigger started. The cut turn before it ended under the restart
    /// (OpenCode 2 records it failed, "The operation was aborted.") and says nothing about
    /// how this run ends.
    pub(super) fn resumed_turn(&self) -> Option<(&str, Option<&str>)> {
        let restart = self.restart.as_ref().filter(|r| r.since_ms.is_none())?;
        Some((restart.trigger.as_deref()?, restart.through.as_deref()))
    }

    /// Whether `mid` is a reply that a restart cut and that stayed in the chat.
    pub(super) fn kept_cut_reply(&self, mid: &str) -> bool {
        self.restart
            .as_ref()
            .and_then(|restart| restart.kept_reply.as_deref())
            == Some(mid)
    }

    /// Whether `row` is the broken-off reply that stood last in the chat when a restart cut
    /// this run. A host that is told to end while it writes can still store that reply before
    /// the run is known to be cut (Pi, when its holder dies). The run goes on with another
    /// reply, and until that one is stored this one must not end the run.
    pub(super) fn broken_off_by_restart(&self, row: &super::read::Row) -> bool {
        !self.cancel_requested
            && self
                .restart
                .as_ref()
                .is_some_and(|restart| restart.through.as_deref() == Some(&row.id))
            && row
                .error
                .as_ref()
                .is_some_and(|error| error["name"] == "MessageAbortedError")
    }

    pub fn is_spend_paused(&self) -> bool {
        !self.terminal() && self.restart.as_ref().is_some_and(Restart::is_spend)
    }

    /// Whether the run was stopped before a step that goes out again later: for the answer about
    /// a spending limit or, where stopped runs are resumed, after a restart.
    pub(super) fn goes_on_later(&self, resumes: bool) -> bool {
        self.is_spend_paused() || (resumes && self.is_waiting_for_restart())
    }

    pub fn is_waiting_for_restart(&self) -> bool {
        self.restart.as_ref().is_some_and(Restart::awaits_restart)
    }

    pub fn restart_wait(&self) -> Option<RunAwaits> {
        if self.terminal() || !self.is_waiting_for_restart() {
            return None;
        }
        self.restart.as_ref()?.awaits()
    }
}

impl Runner {
    /// An idle or exited host cannot end a run held before forwarding a step.
    pub(super) fn observation_wait_in(
        tx: &store::Tx<'_>,
        session: Option<&SessionRecord>,
        resume: bool,
    ) -> rusqlite::Result<bool> {
        let Some(session) = session else {
            return Ok(false);
        };
        Ok(tx
            .live_runs_on::<RunRecord>(&session.lineage)?
            .iter()
            .any(|run| run.goes_on_later(resume)))
    }

    pub fn resume_after_restart(&self) -> bool {
        self.resume_after_restart.load(Ordering::Relaxed)
    }

    pub(super) fn fence_restart_triggers(&self) {
        if self.resume_after_restart() {
            self.restart_shutdown.store(true, Ordering::Release);
        }
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_resume_after_restart(&self, enabled: bool) {
        self.resume_after_restart.store(enabled, Ordering::Relaxed);
    }

    /// Seal a run whose host can no longer finish its step. The caller must fence
    /// that host first and only pass runs that reached it.
    pub(super) fn seal_restart_cut(
        &self,
        tx: &mut store::Tx<'_>,
        run: &mut RunRecord,
        now: u64,
        reason: &str,
    ) -> rusqlite::Result<()> {
        if run.is_spend_paused() {
            return Ok(());
        }
        if run.cancel_requested {
            return end(tx, run, now, "cancelled", None);
        }
        if run.reminder_open(tx)? {
            if super::answer_check::stored_reminder_failure(tx, run)? {
                return run.complete_reminder_in(tx);
            }
            // Observation recovers the reminder's own delivery instead of retrying a
            // request made before the reminder existed.
            return Ok(());
        }
        if run
            .restart
            .as_ref()
            .is_some_and(|restart| restart.since_ms.is_some())
        {
            // A stop and the holder's exit can report the same cut, including on
            // a later module start. Count only another attempt at the step.
            return Ok(());
        }
        let through = cut_through(tx, run)?;
        let mut restart = Restart::cut(run.restart.as_ref(), through, now);
        restart.indeterminate_tool_calls =
            indeterminate_calls(tx, run, now, self.shutdown_tools.fenced())?;
        let looped = restart.too_many_cuts();
        let has_unknown = !restart.indeterminate_tool_calls.is_empty();
        run.restart = Some(restart);
        if has_unknown {
            end(tx, run, now, "interrupted", Some(reason))
        } else if looped {
            end(tx, run, now, "interrupted", Some(LOOP))
        } else {
            // A run whose prompt the host had but never reported stored is still to start:
            // it starts when that prompt lands, in the resumed turn.
            if run.state != "pending" {
                run.state = "active".into();
            }
            tx.put_run(&run.run_id, run)
        }
    }

    /// The runs of `session` a restart cuts although they still read `pending`: the host was
    /// given the run's prompt and hadn't reported it stored. Only Antigravity's are, because
    /// its host tells from the agent's own journal, after the restart, whether the agent has
    /// the prompt. Every other host's pending run keeps to its delivery receipt.
    pub(super) fn cut_before_start(
        &self,
        session_ref: &str,
    ) -> Result<std::collections::BTreeSet<String>, Error> {
        if !self.resume_after_restart() {
            return Ok(Default::default());
        }
        let pending = self.store.snapshot(session_ref, |tx| {
            if tx
                .session::<SessionRecord>()?
                .is_none_or(|session| session.harness != super::host::ANTIGRAVITY)
            {
                return Ok(Vec::new());
            }
            let mut pending = Vec::new();
            for run in tx.live_runs::<RunRecord>()? {
                if run.state != "pending" {
                    continue;
                }
                if let Some(send) = tx.send::<SendRecord>(&run.send_id)? {
                    pending.push((run.run_id, send.delivery_id));
                }
            }
            Ok(pending)
        })?;
        let mut cut = std::collections::BTreeSet::new();
        for (run, delivery) in pending {
            let had = self
                .receipts
                .record(&thalamus_harness::contract::DeliveryId(delivery))?
                .is_some_and(|receipt| {
                    use thalamus_harness::ledger::ReceiptState;
                    matches!(
                        receipt.state,
                        ReceiptState::HandedToHost
                            | ReceiptState::OutcomeUnknown
                            | ReceiptState::Landed { .. }
                    )
                });
            if had {
                cut.insert(run);
            }
        }
        Ok(cut)
    }

    pub(super) fn publish_restart_wait(&self, session_ref: &str) -> Result<(), Error> {
        if !self.resume_after_restart() {
            return Ok(());
        }
        let (wait, names_steps) = self.store.snapshot(session_ref, |tx| {
            let wait = tx
                .live_runs::<RunRecord>()?
                .iter()
                .filter(|run| run.is_waiting_for_restart())
                .find_map(RunRecord::restart_wait);
            // Antigravity names a message by its place in the agent's journal, and another
            // message can take the place of a reply that was never stored. Its host leaves out
            // the cut reply itself, once it has found it stored.
            let names_steps = wait.is_some()
                && tx
                    .session::<SessionRecord>()?
                    .is_some_and(|session| session.harness == super::host::ANTIGRAVITY);
            Ok((wait, names_steps))
        })?;
        if wait.is_some() {
            let cut_ids = if names_steps {
                Vec::new()
            } else {
                self.restart_display_ids(session_ref)
            };
            if !cut_ids.is_empty() {
                self.store.write(session_ref, |tx| {
                    let Some(mut session) = tx.session::<SessionRecord>()? else {
                        return Ok(());
                    };
                    for id in cut_ids {
                        if tx.entry_by_mid(&session.lineage, &id)?.is_none()
                            && !tx.has_calls_of_reply(&id)?
                        {
                            session.excluded_message_ids.insert(id);
                        }
                    }
                    tx.put_session(&session, self.now())
                })?;
            }
            self.reset_restart_display(session_ref);
            self.publish_wait_status(session_ref, wait);
            self.wake.notify_one();
        }
        Ok(())
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub async fn seal_session_restart(&self, reference: &str, reason: &str) -> Result<(), Error> {
        self.seal_session_restart_if(reference, reason, || true)
            .await
    }

    pub async fn seal_session_restart_if(
        &self,
        reference: &str,
        reason: &str,
        current: impl FnOnce() -> bool,
    ) -> Result<(), Error> {
        if !self.resume_after_restart() {
            return Ok(());
        }
        let _guard = self.lock(reference).await;
        if !current() {
            return Ok(());
        }
        if self.block_order_on(super::host::CLAUDE_CODE) {
            self.abandon_ordered_display(reference, |_, _| true)?;
        }
        self.seal_session_restart_locked(reference, reason)
    }

    pub(super) fn seal_session_restart_locked(
        &self,
        reference: &str,
        reason: &str,
    ) -> Result<(), Error> {
        let now = self.now();
        let unstarted = self.cut_before_start(reference)?;
        self.store.write(reference, |tx| {
            for run in tx.live_runs::<RunRecord>()? {
                if run.state != "active" && !unstarted.contains(&run.run_id) {
                    continue;
                }
                let Some(mut run) = tx.run::<RunRecord>(&run.run_id)? else {
                    continue;
                };
                self.seal_restart_cut(tx, &mut run, now, reason)?;
            }
            Ok(())
        })?;
        self.publish_restart_wait(reference)
    }

    pub fn settle_restart_wait(
        &self,
        session_ref: &str,
        permanent_host_failure: Option<&str>,
    ) -> Result<bool, Error> {
        if !self.resume_after_restart() {
            return Ok(false);
        }
        let now = self.now();
        self.store.write(session_ref, |tx| {
            let mut waiting = false;
            let held = super::hold::in_store(tx)?;
            let harness = match self.any_switched_off() {
                true => tx
                    .session::<SessionRecord>()?
                    .map(|session| session.harness),
                false => None,
            };
            let off = harness.and_then(|name| self.switched_off_run_error(&name, Wanted::Answer));
            for mut run in tx.live_runs::<RunRecord>()? {
                let Some(restart) = run.restart.as_ref().filter(|r| r.since_ms.is_some()) else {
                    continue;
                };
                if held {
                    waiting |= restart.awaits_restart();
                    continue;
                }
                // Whatever the answer waits for, it can't go on without its harness.
                if let Some(error) = &off {
                    run = tx.run(&run.run_id)?.ok_or(rusqlite::Error::InvalidQuery)?;
                    run.error = Some(error.clone());
                    end(tx, &mut run, now, "error", None)?;
                    continue;
                }
                if !restart.awaits_restart() {
                    continue;
                }
                if run.is_plan_paused() {
                    waiting = true;
                    continue;
                }
                if let Some(plan) = restart.plan().filter(|plan| now >= plan.expiry()) {
                    let error = plan.error.clone();
                    run = tx.run(&run.run_id)?.ok_or(rusqlite::Error::InvalidQuery)?;
                    run.error = Some(error);
                    end(tx, &mut run, now, "error", None)?;
                    continue;
                }
                let session = tx.session::<SessionRecord>()?;
                let in_chat = session.is_some_and(|session| session.head_scope);
                if let Some(reason) = permanent_host_failure
                    .or_else(|| restart.expired(now, in_chat).then_some(EXPIRED))
                {
                    run = tx.run(&run.run_id)?.ok_or(rusqlite::Error::InvalidQuery)?;
                    end(tx, &mut run, now, "interrupted", Some(reason))?;
                } else {
                    waiting = true;
                }
            }
            Ok(waiting)
        })
    }

    pub fn cancel_restart_wait(
        &self,
        session_ref: &str,
        run: &mut RunRecord,
    ) -> Result<bool, Error> {
        if !self.resume_after_restart() || !run.is_waiting_for_restart() {
            return Ok(false);
        }
        self.store.write(session_ref, |tx| {
            end(tx, run, self.now(), "cancelled", None)
        })?;
        self.publish_wait_status(session_ref, None);
        self.wake.notify_one();
        Ok(true)
    }

    pub(super) fn cancel_spend_pause_in(
        &self,
        tx: &mut store::Tx<'_>,
        run: &mut RunRecord,
    ) -> rusqlite::Result<bool> {
        if !run.is_spend_paused() {
            return Ok(false);
        }
        end(tx, run, self.now(), "cancelled", None)?;
        Ok(true)
    }

    pub fn waits_for_restart(&self, reference: &str) -> Result<bool, Error> {
        if !self.resume_after_restart() {
            return Ok(false);
        }
        #[cfg(any(test, feature = "test-seams"))]
        super::tests_sweep_cost::count("standalone restart snapshot", 1);
        self.store.snapshot(reference, |tx| {
            Ok(tx
                .live_runs::<RunRecord>()?
                .iter()
                .any(RunRecord::is_waiting_for_restart))
        })
    }

    /// Whether the session's run stands before a step that was stopped and goes out again later:
    /// for the answer about a spending limit, or after a restart.
    pub fn repeats_a_step(&self, reference: &str) -> Result<bool, Error> {
        let resumes = self.resume_after_restart();
        self.store.snapshot(reference, |tx| {
            let runs = tx.live_runs::<RunRecord>()?;
            Ok(runs.iter().any(|run| run.goes_on_later(resumes)))
        })
    }

    /// Whether a step of a run resumed after a restart must ask the module for a full plan
    /// rather than join the request its plugin kept. That holds for the resumed request
    /// itself and any retry of it, while the run's restart record still names the cut
    /// point it resumes from (`through`). A new message the host stored after the cut
    /// (the model's first new reply) moves that point on, and later steps join as usual.
    /// The resume trigger and the reply the restart abandoned never move it: both are left
    /// out of every request, so they mark no progress. A steer can be taken in before the
    /// replacement step asks, so a recorded steer does not end the wait for that request.
    pub fn restart_needs_full_step(&self, reference: &str) -> Result<bool, Error> {
        if !self.resume_after_restart() {
            return Ok(false);
        }
        self.store.snapshot(reference, |tx| {
            for run in tx.live_runs::<RunRecord>()? {
                if let Some(restart) = run
                    .restart
                    .as_ref()
                    .filter(|r| !r.is_spend() && r.trigger.is_some())
                {
                    if restart.awaiting_step || restart.through == cut_through(tx, &run)? {
                        return Ok(true);
                    }
                }
            }
            Ok(false)
        })
    }

    /// The run of the session that waits to be resumed after a restart.
    pub fn waiting_run(&self, reference: &str) -> Result<Option<RunRecord>, Error> {
        if !self.resume_after_restart() {
            return Ok(None);
        }
        self.store.snapshot(reference, |tx| {
            Ok(tx
                .live_runs::<RunRecord>()?
                .into_iter()
                .find(RunRecord::is_waiting_for_restart))
        })
    }

    /// The host found calls of the cut step that its own history holds no result for, after
    /// the runner had let the run resume: end the run, naming them. The model can't be asked
    /// again with a call that may have run and no word of how it went.
    pub async fn end_restart_unanswered(
        &self,
        reference: &str,
        trigger: &str,
        calls: Vec<String>,
    ) -> Result<(), Error> {
        let _guard = self.lock(reference).await;
        let ended = self.store.write(reference, |tx| {
            for run in tx.live_runs::<RunRecord>()? {
                let named = run.restart.as_ref().is_some_and(|restart| {
                    restart.awaits_restart() && restart.trigger.as_deref() == Some(trigger)
                });
                let Some(mut run) = named
                    .then(|| tx.run::<RunRecord>(&run.run_id))
                    .transpose()?
                    .flatten()
                else {
                    continue;
                };
                if let Some(restart) = &mut run.restart {
                    let known = &mut restart.indeterminate_tool_calls;
                    known.extend(calls.iter().cloned());
                    known.sort();
                    known.dedup();
                }
                end(
                    tx,
                    &mut run,
                    self.now(),
                    "interrupted",
                    Some(super::HOST_EXITED),
                )?;
                return Ok(true);
            }
            Ok(false)
        })?;
        if ended {
            self.publish_wait_status(reference, None);
            self.wake.notify_one();
        }
        Ok(())
    }

    pub fn restart_trigger_pending(&self, reference: &str, trigger: &str) -> Result<bool, Error> {
        if !self.resume_after_restart() {
            return Ok(false);
        }
        self.store.snapshot(reference, |tx| {
            Ok(tx.live_runs::<RunRecord>()?.iter().any(|run| {
                run.restart.as_ref().is_some_and(|restart| {
                    restart.awaits_restart() && restart.trigger.as_deref() == Some(trigger)
                })
            }))
        })
    }

    /// End the wait only for a successfully planned step carrying the exact
    /// restart trigger.
    pub async fn confirm_restart_step(
        &self,
        reference: &str,
        triggers: &[&str],
    ) -> Result<(), Error> {
        let _guard = self.lock(reference).await;
        let confirmed = self.store.write(reference, |tx| {
            for mut run in tx.live_runs::<RunRecord>()? {
                if let Some(restart) = run.restart.as_mut().filter(|restart| {
                    !restart.is_spend()
                        && restart.awaiting_step
                        && restart
                            .trigger
                            .as_deref()
                            .is_some_and(|trigger| triggers.contains(&trigger))
                }) {
                    restart.arm_spend_grant();
                    restart.resumed();
                    tx.put_run_state(&run.run_id, &run)?;
                    return Ok(true);
                }
            }
            Ok(false)
        })?;
        if confirmed {
            self.publish_wait_status(reference, None);
            self.wake.notify_one();
        }
        Ok(())
    }

    /// Called by the watcher before it observes idle state or offers queued sends.
    /// The trigger is recorded before releasing the session lock to call the host.
    pub async fn try_restart_turn(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<bool, Error> {
        if self.store.snapshot(reference, |tx| {
            Ok(tx
                .live_runs::<RunRecord>()?
                .iter()
                .any(|run| run.is_spend_paused() || run.is_plan_paused()))
        })? {
            return Ok(true);
        }
        if self.restart_shutdown.load(Ordering::Acquire) {
            return self.waits_for_restart(reference);
        }
        if !self.waits_for_restart(reference)? {
            return Ok(false);
        }
        // A held chat stays quiet. And a provider that is still being asked to stop would stop
        // this turn's commands, too.
        if self.held(reference) || self.stops_everything(reference) {
            return Ok(true);
        }
        let offered = self.waiting_trigger(reference)?;
        if !self.settle_restart_wait(reference, None)? {
            if let (Some(trigger), Some(session)) = (
                offered,
                self.session(reference).map_err(|refusal| refusal.message)?,
            ) {
                drop(guard.take());
                self.take_back_trigger(&session, &trigger).await;
                *guard = Some(self.lock(reference).await);
            }
            return Ok(false);
        }
        let Some(session) = self
            .awaken_guarded(reference, guard)
            .await
            .map_err(|refusal| refusal.message)?
        else {
            return Ok(false);
        };
        if let Some(reason) = session.relaunch_failure.as_deref() {
            self.settle_restart_wait(reference, Some(reason))?;
            return Ok(false);
        }
        let Some(native) = &session.host else {
            return Ok(true);
        };
        if !Box::pin(self.parent_allows_start(reference, &session, guard)).await? {
            return Ok(true);
        }
        let host = match self.host_for(&session) {
            Ok(host) => host,
            Err(_) => {
                self.settle_restart_wait(reference, Some("host_unavailable"))?;
                return Ok(false);
            }
        };
        if self
            .end_turn_finished_before_cut(reference, guard, &session.key, &native.id, host)
            .await?
        {
            return Ok(false);
        }
        let Some((run_id, trigger, original_delivery, awaiting_step)) =
            self.store.write(reference, |tx| {
                if super::hold::in_store(tx)? {
                    return Ok(None);
                }
                let Some(mut run) = tx
                    .live_runs::<RunRecord>()?
                    .into_iter()
                    .find(RunRecord::is_waiting_for_restart)
                else {
                    return Ok(None);
                };
                let restart = run.restart.as_mut().expect("filtered");
                if restart.trigger.is_none() && host.restart_waits_for_step() {
                    restart.awaiting_step = true;
                }
                let trigger = restart
                    .trigger
                    .get_or_insert_with(
                        crate::runner::store::entry_codec::opencode2_protocol::message_id,
                    )
                    .clone();
                let awaiting_step = restart.awaiting_step;
                if !host.restart_waits_for_step() {
                    restart.arm_spend_grant();
                }
                tx.put_run_state(&run.run_id, &run)?;
                // These hosts store the trigger as a message of the session: it is left out
                // of everything the session shows from before it is written.
                if matches!(
                    session.harness.as_str(),
                    super::host::OPENCODE2 | super::host::ANTIGRAVITY
                ) {
                    let mut stored = tx
                        .session::<SessionRecord>()?
                        .ok_or(rusqlite::Error::InvalidQuery)?;
                    if stored.excluded_message_ids.insert(trigger.clone()) {
                        tx.put_session(&stored, self.now())?;
                    }
                }
                let send: Option<SendRecord> = tx.send(&run.send_id)?;
                Ok(Some((
                    run.run_id,
                    trigger,
                    send.map(|s| s.delivery_id),
                    awaiting_step,
                )))
            })?
        else {
            return Ok(self.held(reference));
        };
        if self.restart_shutdown.load(Ordering::Acquire)
            || self.held(reference)
            || self.stops_everything(reference)
        {
            return Ok(true);
        }
        drop(guard.take());
        #[cfg(any(test, feature = "test-seams"))]
        {
            let gate = RESTART_OFFER_GATES.lock().unwrap().get(reference).cloned();
            if let Some(gate) = gate {
                gate.arrived.notify_one();
                let _ = gate.release.clone().wait_for(|go| *go).await;
            }
        }
        if self.held(reference) {
            *guard = Some(self.lock(reference).await);
            return Ok(true);
        }
        let answer = host
            .restart_turn(
                &session.key,
                &native.id,
                &trigger,
                original_delivery.as_deref(),
            )
            .await;
        *guard = Some(self.lock(reference).await);
        match answer {
            Ok(taken) if awaiting_step || !taken => {
                let cancelled = self.store.snapshot(reference, |tx| {
                    Ok(tx
                        .run::<RunRecord>(&run_id)?
                        .is_some_and(|run| run.state == "cancelled"))
                })?;
                if cancelled {
                    // The run was stopped while the host was given its prompt, and the stop
                    // may have looked for the prompt before the host had it. An answer that
                    // got lost doesn't say that the host didn't take it.
                    drop(guard.take());
                    self.stop_trigger(reference, &session, &trigger).await;
                    *guard = Some(self.lock(reference).await);
                }
                return Ok(!taken || self.waits_for_restart(reference)?);
            }
            Ok(_) => {
                let stopped = self.store.write(reference, |tx| {
                    let Some(mut run): Option<RunRecord> = tx.run_state(&run_id)? else {
                        return Ok(false);
                    };
                    if run.terminal() {
                        return Ok(true);
                    }
                    if let Some(restart) = run
                        .restart
                        .as_mut()
                        .filter(|r| !r.is_spend() && r.trigger.as_deref() == Some(&trigger))
                    {
                        restart.resumed();
                        tx.put_run_state(&run_id, &run)?;
                    }
                    Ok(false)
                })?;
                self.publish_wait_status(reference, None);
                if stopped {
                    // The run was stopped while the host was starting its turn again. The
                    // stop found no turn to end, so the turn is ended here.
                    drop(guard.take());
                    if let Err(error) = host.interrupt(&session.key, &native.id).await {
                        tracing::warn!(target: "runner", session = %reference, run = %run_id, ?error,
                            "a run stopped while it was being resumed could not be stopped on its host");
                    }
                    *guard = Some(self.lock(reference).await);
                }
            }
            Err(reason) => {
                self.settle_restart_wait(reference, Some(reason))?;
            }
        }
        Ok(false)
    }

    /// The resume prompt recorded for the run of this session that waits after a restart.
    fn waiting_trigger(&self, reference: &str) -> Result<Option<String>, Error> {
        self.store.snapshot(reference, |tx| {
            Ok(tx
                .live_runs::<RunRecord>()?
                .into_iter()
                .find(RunRecord::is_waiting_for_restart)
                .and_then(|run| run.restart?.trigger))
        })
    }

    /// See to it that resume prompt `trigger` of a stopped run starts no turn: take it back, or
    /// end the turn when the host has taken it already. Called without the session's lock.
    pub(super) async fn stop_trigger(
        &self,
        reference: &str,
        session: &SessionRecord,
        trigger: &str,
    ) {
        if !self.take_back_trigger(session, trigger).await {
            self.end_trigger_turn(reference, session).await;
        }
    }

    /// For a host whose answer to resume prompt `trigger` got lost, and which finds later that
    /// it had taken the prompt: when the run no longer waits for it, end the turn that the
    /// prompt started. The stop came before the host had the prompt, so it found nothing to
    /// take back or to end. Called without the session's lock.
    pub async fn stop_late_trigger(&self, reference: &str, trigger: &str) {
        let pending = self.restart_trigger_pending(reference, trigger);
        if let (Ok(false), Ok(Some(session))) = (pending, self.session(reference)) {
            self.end_trigger_turn(reference, &session).await;
        }
    }

    /// End the turn that the resume prompt of a stopped run started, unless a message is there
    /// to be run: its turn must not be ended in the other's place, so the unwanted one runs on
    /// before it.
    async fn end_trigger_turn(&self, reference: &str, session: &SessionRecord) {
        // No message is accepted between the look and the interrupt. One that is being
        // accepted right now counts as there.
        let Ok(_sends) = self.send_mutex(reference).try_lock_owned() else {
            return;
        };
        let another = self
            .store
            .snapshot(reference, |tx| Ok(!tx.live_runs::<RunRecord>()?.is_empty()));
        let (Some(native), Ok(host), Ok(false)) = (&session.host, self.host_for(session), another)
        else {
            return;
        };
        if let Err(error) = host.interrupt(&session.key, &native.id).await {
            tracing::warn!(target: "runner", session = %reference, ?error,
                "the turn that a stopped run's resume prompt started could not be stopped on its host");
        }
    }

    /// Take back resume prompt `trigger` of a run that no longer waits for it. A host can
    /// hold the prompt without having run it (OpenCode 2, in the session's inbox), and would
    /// run it with the session's next message: one more turn that nobody asked for. `false`
    /// when the host may have run it already, or still can. Called without the session's lock.
    pub(super) async fn take_back_trigger(&self, session: &SessionRecord, trigger: &str) -> bool {
        let (Some(native), Ok(host)) = (&session.host, self.host_for(session)) else {
            return false;
        };
        let taken = host
            .withdraw_unstored(&session.key, &native.id, trigger)
            .await;
        if let Err(error) = &taken {
            tracing::warn!(target: "runner", session = %session.session, %error,
                "the resume prompt of a run that no longer waits could not be taken back; it may run with the next message");
        }
        taken.is_ok()
    }

    /// Before the first resume prompt is offered for a run a restart cut, check whether the
    /// host had already finished the run's turn. A crash can stop the runner after it took
    /// in the host's final answer but before an observation ended the run, or after the
    /// host took a tool result but before the runner took in the answer the host wrote
    /// next. Resuming that turn would start one more turn that nobody asked for.
    ///
    /// This check reads only what the runner's index already holds, and
    /// [`Self::end_proven_finished_turn`] judges it. It asks the host for nothing new, so
    /// the offer that follows reaches the host just as it did before this check existed. A
    /// host that can bring in what it stored since does so where it posts its resume
    /// prompt, and asks again there (OpenCode 2, [`Self::end_finished_cut_turn`]). Answers
    /// whether the run stopped waiting.
    async fn end_turn_finished_before_cut(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        key: &str,
        native: &thalamus_harness::contract::SessionId,
        host: &std::sync::Arc<dyn super::host::Host>,
    ) -> Result<bool, Error> {
        let waiting = self.store.snapshot(reference, |tx| {
            Ok(tx
                .live_runs::<RunRecord>()?
                .into_iter()
                .find(RunRecord::is_waiting_for_restart)
                .filter(|run| {
                    run.restart
                        .as_ref()
                        .is_some_and(|restart| unoffered(restart, None))
                })
                .map(|run| run.run_id))
        })?;
        let Some(run_id) = waiting else {
            return Ok(false);
        };
        self.end_proven_finished_turn(reference, guard, key, native, host, &run_id, None)
            .await
    }

    /// For a host whose resume prompt is a message it stores (OpenCode 2), called by its
    /// [`super::host::Host::restart_turn`] right before it posts `trigger`: once it has
    /// brought the runner up to date with what it stored, and found `trigger` not among
    /// it. The runner's own check before the offer can come while the host's server is
    /// still starting after the restart and can't be read; this one reads a running server.
    /// When the history proves the cut turn finished ([`Self::end_proven_finished_turn`]),
    /// the run stops waiting and forgets `trigger`, and the host must not post it. Answers
    /// whether it did.
    pub async fn end_finished_cut_turn(
        &self,
        reference: &str,
        trigger: &str,
    ) -> Result<bool, Error> {
        if !self.resume_after_restart() {
            return Ok(false);
        }
        let mut guard = Some(self.lock(reference).await);
        let Some(session) = self.session(reference).map_err(|refusal| refusal.message)? else {
            return Ok(false);
        };
        let Some(native) = &session.host else {
            return Ok(false);
        };
        let host = self.host_for(&session)?.clone();
        let waiting = self.store.snapshot(reference, |tx| {
            Ok(tx
                .live_runs::<RunRecord>()?
                .into_iter()
                .find(RunRecord::is_waiting_for_restart)
                .filter(|run| {
                    run.restart
                        .as_ref()
                        .is_some_and(|restart| unoffered(restart, Some(trigger)))
                })
                .map(|run| run.run_id))
        })?;
        let Some(run_id) = waiting else {
            return Ok(false);
        };
        self.end_proven_finished_turn(
            reference,
            &mut guard,
            &session.key,
            &native.id,
            &host,
            &run_id,
            Some(trigger),
        )
        .await
    }

    /// Whether the runner's index, kept current by the caller, proves that the host
    /// finished the turn of `run_id`, which a restart cut. The turn counts as finished only
    /// when the run's newest reply is the last entry the runner kept at the cut or comes
    /// after it, is the newest message the host
    /// stored, answers the run's newest prompt, and is a final answer (completed, or ended
    /// with an error the host reported), and every tool call of the run has its result.
    /// Then the run stops waiting, nothing is offered to the host, and the next observation
    /// ends the run from that history, as it would have ended without the restart. Without
    /// that proof (a failed read, a later message, a call without a result, a reply that
    /// isn't final), the run resumes as before. `offered` is a resume trigger the host
    /// proved it doesn't hold; any other recorded trigger keeps the run resuming.
    #[allow(clippy::too_many_arguments)]
    async fn end_proven_finished_turn(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        key: &str,
        native: &thalamus_harness::contract::SessionId,
        host: &std::sync::Arc<dyn super::host::Host>,
        run_id: &str,
        offered: Option<&str>,
    ) -> Result<bool, Error> {
        // Each way the proof fails is logged with its reason: the run then resumes, and the
        // reason says why a turn that looks finished was resumed all the same.
        let resume = |reason: &str| -> Result<bool, Error> {
            tracing::info!(target: "runner", session = %reference, run = %run_id, reason,
                "the history after a restart's cut doesn't prove the turn finished; the cut step resumes");
            Ok(false)
        };
        let candidate = self.store.snapshot(reference, |tx| {
            let Some(run) = tx.run_state::<RunRecord>(run_id)? else {
                return Ok(Err("run_gone"));
            };
            let Some(restart) = run
                .restart
                .as_ref()
                .filter(|restart| !run.terminal() && unoffered(restart, offered))
            else {
                return Ok(Err("wait_changed"));
            };
            finished_reply_after_cut(tx, &run, restart)
        })?;
        let FinishedCandidate {
            entry,
            read,
            through,
            latest_user,
            deliveries,
            cancel_requested,
        } = match candidate {
            Ok(candidate) => candidate,
            Err(reason) => return resume(reason),
        };
        let mid = entry.mid.clone();
        let filled = match self
            .fill_bodies_unlocked(
                reference,
                guard,
                vec![entry],
                read.map(|read| read.cached()),
            )
            .await?
        {
            Ok(mut filled) => filled.pop(),
            Err(error) => {
                tracing::info!(target: "runner", session = %reference, run = %run_id, %error,
                    "the newest reply after a restart's cut couldn't be read; the cut step resumes");
                return Ok(false);
            }
        };
        let Some(raw) = filled
            .filter(|entry| entry.mid == mid)
            .and_then(|entry| serde_json::value::RawValue::from_string(entry.raw).ok())
        else {
            return resume("reply_unreadable");
        };
        let mut rows = super::read::parse_indexed(vec![(mid.clone(), raw)]);
        let Some(row) = rows.first_mut().filter(|row| row.id == mid) else {
            return resume("reply_unreadable");
        };
        // The reply follows the run's newest prompt (checked against the index above), so
        // it answers that prompt, as an observation reads it.
        row.parent = latest_user.clone();
        if !row.tool_calls.is_empty() {
            return resume("reply_calls_tools");
        }
        let finished =
            match super::read::outcome(&[&*row], cancel_requested, latest_user.as_deref()) {
                Some((state, _)) if state == "completed" => Ok(()),
                // A reply cut at the reasoning deadline is never retried.
                Some((_, Some(error))) if super::persistent::cut_the_reply(&error) => Ok(()),
                // A host that retries a failed reply within its turn may still have been
                // retrying when the restart cut it: only its own report that the turn failed
                // proves the turn over.
                Some((state, _)) if state == "error" && host.retries_failed_replies() => {
                    let reported = if !host.reports_turn_endings() {
                        None
                    } else if host.turn_endings_local() {
                        host.local_turn_ending(key, native, &deliveries, latest_user.as_deref())
                    } else {
                        self.session_io(
                            reference,
                            guard,
                            host.turn_ending(key, native, &deliveries, latest_user.as_deref()),
                        )
                        .await?
                    };
                    match reported {
                        Some(super::host::TurnEnding::Failed(_)) => Ok(()),
                        _ => Err("failed_reply_without_turn_report"),
                    }
                }
                Some((state, _)) if state == "error" => Ok(()),
                Some(_) => Err("reply_interrupted"),
                None => Err("reply_not_final"),
            };
        if let Err(reason) = finished {
            return resume(reason);
        }
        // Nothing may have changed while the session's lock was released for the reads:
        // the run still waits, unoffered, at the same cut, and the reply is still the
        // newest message the host stored.
        let ended = self.store.write(reference, |tx| {
            let Some(mut run) = tx.run_state::<RunRecord>(run_id)? else {
                return Ok(false);
            };
            if run.terminal() || tx.newest_host_mid(&run.lineage)?.as_deref() != Some(&mid) {
                return Ok(false);
            }
            let Some(restart) = run
                .restart
                .as_mut()
                .filter(|restart| unoffered(restart, offered) && restart.through == through)
            else {
                return Ok(false);
            };
            // A trigger the host never stored starts nothing: forgotten, it can't make an
            // observation take the turn for a resumed one (`RunRecord::resumed_turn`).
            restart.trigger = None;
            restart.resumed();
            tx.put_run_state(run_id, &run)?;
            Ok(true)
        })?;
        if ended {
            tracing::info!(target: "runner", session = %reference, run = %run_id, reply = %mid,
                "the host finished the turn a restart cut before the runner read it; the run ends from the host's history without a resume");
            self.publish_wait_status(reference, None);
            self.wake.notify_one();
        }
        Ok(ended)
    }

    pub fn excluded_host_message(&self, reference: &str, mid: &str) -> Result<bool, Error> {
        Ok(self.excluded_host_messages(reference)?.contains(mid))
    }

    /// The messages in the harness's store that the session leaves out: what a restart left
    /// behind, and the unfinished reply of a stopped run (`stopped_reply`). The list counts
    /// also while runs aren't resumed after a restart: a message once left out stays so.
    pub fn excluded_host_messages(
        &self,
        reference: &str,
    ) -> Result<std::collections::BTreeSet<String>, Error> {
        // A step answer reads this on every asked step, so read only the one member: the
        // record of an agent's main session also holds its whole plan, hundreds of
        // kilobytes to decode.
        Ok(self
            .store
            .snapshot(reference, |tx| {
                // A projection reads at least two members; the second only fills the array.
                tx.session_projection::<(
                    Option<std::collections::BTreeSet<String>>,
                    serde::de::IgnoredAny,
                )>(&["$.excluded_message_ids", "$.lineage"])
            })?
            .and_then(|(excluded, _)| excluded)
            .unwrap_or_default())
    }

    /// Whether a tool call that host message `mid` asked for was sent. The reply a restart
    /// cut is left out of the resumed step only without one: the model has to see a call
    /// that may have run, with its result. For hosts whose call keys start with the
    /// message's id (OpenCode 2).
    pub fn reply_sent_calls(&self, reference: &str, mid: &str) -> Result<bool, Error> {
        self.store
            .snapshot(reference, |tx| tx.has_calls_of_reply(mid))
    }

    /// Keep reply `mid`, which the restart cut, in the chat, so that its end isn't taken for
    /// the end of the run that waits to be resumed.
    pub async fn keep_cut_reply(&self, reference: &str, mid: &str) -> Result<(), Error> {
        let _guard = self.lock(reference).await;
        self.store.write(reference, |tx| {
            for mut run in tx.live_runs::<RunRecord>()? {
                let Some(restart) = run.restart.as_mut().filter(|r| r.awaits_restart()) else {
                    continue;
                };
                restart.kept_reply = Some(mid.to_owned());
                tx.put_run_state(&run.run_id, &run)?;
            }
            Ok(())
        })
    }

    pub async fn exclude_host_message(&self, reference: &str, mid: &str) -> Result<(), Error> {
        self.exclude_host_messages(reference, &[mid.to_owned()])
            .await
    }

    pub async fn exclude_host_messages(
        &self,
        reference: &str,
        mids: &[String],
    ) -> Result<(), Error> {
        if mids.is_empty() {
            return Ok(());
        }
        let _guard = self.lock(reference).await;
        self.store.write(reference, |tx| {
            exclude_host_messages_in(tx, mids, self.now())
        })
    }

    /// Keep why a reply of run `run_id` ended that is left out of the session
    /// ([`Self::exclude_host_messages`]).
    pub fn record_left_out_finish(
        &self,
        reference: &str,
        run_id: &str,
        finish: &str,
    ) -> Result<(), Error> {
        self.store.write(reference, |tx| {
            let session = tx
                .session::<SessionRecord>()?
                .ok_or(rusqlite::Error::InvalidQuery)?;
            tx.note_left_out_finish(&session.lineage, run_id, finish)
        })
    }

    pub fn answer_message_exclusions(
        &self,
        session_ref: &str,
        answer: &mut Value,
    ) -> Result<(), Error> {
        let excluded = self.excluded_host_messages(session_ref)?;
        if !excluded.is_empty() {
            answer["excluded_message_ids"] = json!(excluded);
        }
        Ok(())
    }
}

fn exclude_host_messages_in(
    tx: &mut store::Tx<'_>,
    mids: &[String],
    now: u64,
) -> rusqlite::Result<()> {
    let mut session = tx
        .session::<SessionRecord>()?
        .ok_or(rusqlite::Error::InvalidQuery)?;
    let before = session.excluded_message_ids.len();
    session.excluded_message_ids.extend(mids.iter().cloned());
    if session.excluded_message_ids.len() != before {
        tx.put_session(&session, now)?;
    }
    Ok(())
}

/// Pi writes a tool-use reply before sending its execute. The reply may already be
/// indexed. If this execute was never recorded and its cut fenced it, the reply is
/// left out of the replay just like a reply Pi was still streaming when cut.
pub(super) fn exclude_unrun_pi_reply(
    tx: &mut store::Tx<'_>,
    step: Option<&str>,
    prefix: Option<&str>,
    now: u64,
) -> rusqlite::Result<()> {
    let (Some(mid), Some(prefix)) = (step, prefix) else {
        return Ok(());
    };
    if !tx.live_runs::<RunRecord>()?.iter().any(|run| {
        run.restart
            .as_ref()
            .is_some_and(|restart| restart.since_ms.is_some())
    }) || !tx
        .session::<SessionRecord>()?
        .is_some_and(|session| session.harness == crate::runner::host::PI)
        || tx.has_calls_of_reply(prefix)?
    {
        return Ok(());
    }
    exclude_host_messages_in(tx, &[mid.to_owned()], now)
}

/// Write that `run` ended as `state`. A restart's wait for its resume is over then.
pub(super) fn end(
    tx: &mut store::Tx<'_>,
    run: &mut RunRecord,
    now: u64,
    state: &str,
    reason: Option<&str>,
) -> rusqlite::Result<()> {
    run.state = state.into();
    run.reason = reason.map(str::to_owned);
    run.ended_at = Some(now);
    if let Some(restart) = &mut run.restart {
        restart.resumed();
    }
    tx.put_run(&run.run_id, run)?;
    tx.event(json!({"event": "run_ended", "run_id": run.run_id, "state": run.state, "reason": run.reason}));
    Ok(())
}

/// Whether `restart` is a restart's wait (not a spending limit's) that no resume reached
/// the host for: no trigger recorded, or only `offered`, which the host proved it doesn't
/// hold. A step a spending limit stopped never reached the model, so its history proves
/// nothing about the turn; and a host that holds a trigger may already run the resumed turn.
fn unoffered(restart: &Restart, offered: Option<&str>) -> bool {
    restart.awaits_restart()
        && restart.spend_grant().is_none()
        && restart.plan().is_none()
        && (restart.trigger.is_none() || restart.trigger.as_deref() == offered)
}

/// The run's newest reply, as its index row, when the runner's index shows it may end a
/// turn the host finished after a restart's cut, with what the caller needs to read and
/// judge it ([`Runner::end_turn_finished_before_cut`]).
struct FinishedCandidate {
    entry: store::entries::Entry,
    read: Option<store::entries::BodyRead>,
    through: Option<String>,
    latest_user: Option<String>,
    deliveries: Vec<thalamus_harness::contract::DeliveryId>,
    cancel_requested: bool,
}

/// [`FinishedCandidate`] for `run`, cut at `restart`, from the runner's index alone, or
/// the reason the index already rules a finished turn out. The run's newest reply must be
/// the cut's last kept entry or come after it, come after the run's newest prompt, and be
/// the newest message the host stored, with no later entry of any run. The cut's last
/// kept entry can itself be the final answer: the runner may have taken it in, and the
/// crash came before an observation ended the run. The run must have no tool call
/// without its result. A reply the restart left out (`excluded_message_ids`) proves
/// nothing.
fn finished_reply_after_cut(
    tx: &store::Tx<'_>,
    run: &RunRecord,
    restart: &Restart,
) -> rusqlite::Result<Result<FinishedCandidate, &'static str>> {
    let lineage = run.lineage.as_str();
    if !restart.indeterminate_tool_calls.is_empty()
        || run
            .calls
            .iter()
            .any(|call| call.call_key.is_some() && call.result_ordinal.is_none())
    {
        return Ok(Err("call_without_result"));
    }
    if !tx.open_tool_call_records()?.is_empty() {
        return Ok(Err("open_tool_call"));
    }
    let Some(through) = restart.through.as_deref() else {
        return Ok(Err("no_cut_point"));
    };
    let Some(cut) = tx.entry_ordinal(lineage, through)? else {
        return Ok(Err("cut_point_not_stored"));
    };
    let Some(mut entry) = tx.last_assistant_index_of_run(lineage, &run.run_id)? else {
        return Ok(Err("no_reply"));
    };
    if entry.origin != "host" || entry.ordinal < cut {
        return Ok(Err("no_reply_after_cut"));
    }
    if tx.newest_host_mid(lineage)?.as_deref() != Some(entry.mid.as_str())
        || tx.newest_entry_run(lineage)?.flatten().as_deref() != Some(run.run_id.as_str())
    {
        return Ok(Err("later_message"));
    }
    let latest_user = tx.latest_native_user_mid(lineage, &run.run_id)?;
    let asked = match &latest_user {
        Some(mid) => tx.entry_ordinal(lineage, mid)?,
        None => None,
    };
    if !asked.is_some_and(|asked| asked < entry.ordinal) {
        return Ok(Err("reply_before_newest_prompt"));
    }
    let excluded = tx
        .session_projection::<(
            Option<std::collections::BTreeSet<String>>,
            serde::de::IgnoredAny,
        )>(&["$.excluded_message_ids", "$.lineage"])?
        .and_then(|(excluded, _)| excluded)
        .unwrap_or_default();
    if excluded.contains(&entry.mid) {
        return Ok(Err("reply_left_out"));
    }
    let mut deliveries = Vec::new();
    for send_id in std::iter::once(&run.send_id)
        .chain(&run.steers)
        .filter(|id| !id.is_empty())
    {
        if let Some(send) = tx
            .send::<SendRecord>(send_id)?
            .filter(|send| !send.delivery_id.is_empty())
        {
            deliveries.push(thalamus_harness::contract::DeliveryId(send.delivery_id));
        }
    }
    let read = tx.body_read(std::slice::from_mut(&mut entry))?;
    Ok(Ok(FinishedCandidate {
        entry,
        read,
        through: restart.through.clone(),
        latest_user,
        deliveries,
        cancel_requested: run.cancel_requested,
    }))
}

fn cut_through(tx: &store::Tx<'_>, run: &RunRecord) -> rusqlite::Result<Option<String>> {
    let excluded = if run.restart.as_ref().and_then(Restart::plan).is_some() {
        tx.excluded_message_ids()?
    } else {
        Default::default()
    };
    kept_through(tx, run, &excluded)
}

pub(super) fn kept_through(
    tx: &store::Tx<'_>,
    run: &RunRecord,
    excluded: &std::collections::BTreeSet<String>,
) -> rusqlite::Result<Option<String>> {
    match tx.last_visible_run_ordinal(&run.lineage, &run.run_id, excluded)? {
        Some(ordinal) => Ok(tx
            .entry_index_at(&run.lineage, ordinal)?
            .map(|entry| entry.mid)),
        None => Ok(run.start_message.clone()),
    }
}

/// Whether a tool call of host message `step` (its key's prefix, when it has one) must not
/// be sent because a restart cut the step it belongs to. Before a resume is offered, every
/// new call can only be from the cut step. The host keeps that fence until a model-step
/// request names the restart trigger and is answered. `resume` says whether cut runs are
/// resumed at all. Calls from messages the session leaves out stay refused either way.
pub(super) fn fences_new_call(
    tx: &store::Tx<'_>,
    step: Option<&str>,
    resume: bool,
) -> rusqlite::Result<bool> {
    let waiting = resume
        && tx.live_runs::<RunRecord>()?.iter().any(|run| {
            run.restart.as_ref().is_some_and(|restart| {
                restart.awaits_restart() && (restart.trigger.is_none() || restart.awaiting_step)
            })
        });
    if waiting {
        return Ok(true);
    }
    let Some(step) = step else {
        return Ok(false);
    };
    // Read only the one member, as `Runner::excluded_host_messages` does.
    Ok(tx
        .session_projection::<(
            Option<std::collections::BTreeSet<String>>,
            serde::de::IgnoredAny,
        )>(&["$.excluded_message_ids", "$.lineage"])?
        .and_then(|(excluded, _)| excluded)
        .is_some_and(|excluded| excluded.contains(step)))
}

/// `run` as it is stored when it ended with its host: with the tool calls named whose outcome
/// nobody knows. `None` when it leaves none, or they are named already.
pub(super) fn with_open_calls(
    tx: &store::Tx<'_>,
    run: &RunRecord,
    now: u64,
) -> rusqlite::Result<Option<RunRecord>> {
    let ended = run.state == "interrupted" && run.reason.as_deref() == Some(super::HOST_EXITED);
    let named = |restart: &Restart| !restart.indeterminate_tool_calls.is_empty();
    if !ended || run.restart.as_ref().is_some_and(named) {
        return Ok(None);
    }
    // `run` comes from a pass that reads its runs without their calls.
    let Some(stored) = tx.run::<RunRecord>(&run.run_id)? else {
        return Ok(None);
    };
    let calls = indeterminate_calls(tx, &stored, now, false)?;
    if calls.is_empty() {
        return Ok(None);
    }
    let mut run = run.clone();
    let mut restart = Restart::cut(run.restart.as_ref(), None, now);
    restart.indeterminate_tool_calls = calls;
    run.restart = Some(restart);
    Ok(Some(run))
}

fn indeterminate_calls(
    tx: &store::Tx<'_>,
    run: &RunRecord,
    now: u64,
    daemon_shutdown: bool,
) -> rusqlite::Result<Vec<String>> {
    use store::tool_call_records::CallState;
    let mut ids = std::collections::BTreeSet::new();
    for call in tx.open_tool_call_records()? {
        if run
            .calls
            .iter()
            .any(|c| c.call_key.as_deref() == Some(&call.call_key) && c.result_ordinal.is_some())
        {
            continue;
        }
        if call.state == CallState::Dispatched {
            tx.lose_tool_call(&call.call_key, &call.incarnation, call.dispatches, now)?;
        } else if call.state == CallState::Held {
            if let Ok(scope) = serde_json::from_str(&call.scope) {
                let notice = crate::native_tools::HandedBack {
                    call: cortexkit_role_llm_runner::call_yield::YieldedCall::new(
                        crate::MODULE_ID,
                        &call.provider_key,
                    ),
                    provider: call.provider.clone(),
                    tool: call.tool.clone(),
                    scope,
                    dispatch_epoch: tx.late_dispatch_epoch(&call)?,
                };
                let interim = json!(crate::native_tools::Outcome::unknown(
                    "restart",
                    Value::Null
                ));
                tx.keep_cut_held_notice(&call, &interim, &notice, now)?;
            }
        }
        ids.insert(call.tool_call_id);
    }
    for call in run
        .calls
        .iter()
        .filter(|c| c.result_ordinal.is_none() && c.call_key.is_some())
    {
        let Some(record) = tx.tool_call_record(call.call_key.as_deref().expect("filtered"))? else {
            continue;
        };
        if record.state != CallState::Tombstone {
            ids.insert(record.tool_call_id);
        }
    }
    if let Some(started) = run.started_at.filter(|_| daemon_shutdown) {
        // A provider answer can commit before the host stores even the tool-use
        // entry. The durable answer is kept, but it does not prove that the next
        // model request will carry it. Replaying without it could repeat the tool.
        for (key, id) in tx.unjournaled_dispatches_since(started)? {
            if !run.calls.iter().any(|call| {
                call.call_key.as_deref() == Some(key.as_str()) && call.result_ordinal.is_some()
            }) {
                ids.insert(id);
            }
        }
    }
    Ok(ids.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::super::tests::{fixture, owner, send, Fixture};
    use super::*;

    async fn started(f: &Fixture) -> (super::super::Binding, String, Value) {
        f.runner.set_resume_after_restart(true);
        let binding = owner();
        let reference = binding.session_ref().unwrap();
        let sent = f
            .call(&binding, "session.send", send("initial prompt", "initial"))
            .await
            .unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        (binding, reference, sent["run_id"].clone())
    }

    #[tokio::test]
    async fn a_shutdown_restarts_its_hour_clock_only_if_the_step_starts_again() {
        let f = fixture();
        let (binding, reference, run) = started(&f).await;
        let first = f.runner.now();
        f.runner.shutdown().await.unwrap();
        f.clock.store(first + (MAX_PAUSE_MS - 1), Ordering::SeqCst);
        f.runner
            .seal_session_restart(&reference, "host_gone_at_start")
            .await
            .unwrap();
        assert!(f.runner.settle_restart_wait(&reference, None).unwrap());
        let status = f
            .call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(status["awaits"]["since_ms"], first);
        f.clock.store(first + MAX_PAUSE_MS, Ordering::SeqCst);
        assert!(!f.runner.settle_restart_wait(&reference, None).unwrap());
        let status = f
            .call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(status["state"], "interrupted", "{status}");
        assert_eq!(status["reason"], "restart_expired");
    }

    /// The computer was shut down in the evening while a Fonso wrote, and starts on Monday.
    #[tokio::test]
    async fn a_cut_answer_of_a_persons_chat_waits_for_two_weeks() {
        let f = fixture();
        let (binding, reference, run) = started(&f).await;
        f.runner
            .store
            .write(&reference, |tx| {
                let mut session: SessionRecord = tx.session()?.unwrap();
                session.head_scope = true;
                tx.put_session(&session, 0)
            })
            .unwrap();
        let first = f.runner.now();
        f.runner.shutdown().await.unwrap();
        for (waited, goes_on) in [
            (MAX_PAUSE_MS, true),
            (MAX_CHAT_PAUSE_MS - 1, true),
            (MAX_CHAT_PAUSE_MS, false),
        ] {
            f.clock.store(first + waited, Ordering::SeqCst);
            let waits = f.runner.settle_restart_wait(&reference, None).unwrap();
            assert_eq!(waits, goes_on, "after {waited} ms");
        }
        let status = f
            .call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(status["reason"], "restart_expired", "{status}");
    }

    /// A new tool call for a session whose run a restart cut, written while the run waits
    /// to take its step again, is never recorded, so it is never sent: the seal let the
    /// run resume because no call of the cut step had reached its provider. A call of a
    /// run no restart cut is recorded as usual.
    #[tokio::test]
    async fn a_new_call_of_a_cut_run_is_refused_in_the_write_that_would_record_it() {
        let call = |key: &str| store::tool_call_records::ToolCallRecord {
            tool_route: None,
            call_key: key.into(),
            tool_call_id: "call_1".into(),
            incarnation: "this-instance".into(),
            provider: "aft".into(),
            tool: "bash".into(),
            schema_pin: "pin".into(),
            args_digest: "digest".into(),
            args: None,
            execution_mode: Some("mutating".into()),
            scope: "{}".into(),
            deadline_at: u64::MAX / 2,
            state: store::tool_call_records::CallState::Dispatched,
            outcome: None,
            provider_key: key.into(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: None,
        };
        let uncut = fixture();
        let (_, reference, _) = started(&uncut).await;
        assert!(matches!(
            uncut
                .runner
                .record_new_tool_call(
                    &reference,
                    &call("msg_on/call_1"),
                    Some("msg_on"),
                    None,
                    None
                )
                .unwrap(),
            crate::runner::NewCall::Recorded(_)
        ));

        let f = fixture();
        let (_, reference, _) = started(&f).await;
        f.runner
            .seal_session_restart(&reference, "host_exited")
            .await
            .unwrap();
        assert!(f.runner.waits_for_restart(&reference).unwrap());
        assert!(matches!(
            f.runner
                .record_new_tool_call(
                    &reference,
                    &call("msg_cut/call_1"),
                    Some("msg_cut"),
                    None,
                    None
                )
                .unwrap(),
            crate::runner::NewCall::CutByRestart
        ));
        assert!(f
            .runner
            .tool_call_record(&reference, "msg_cut/call_1")
            .unwrap()
            .is_none());
    }

    /// The program ends and its run is set aside to go on while a look asks the host for its
    /// state. The answer comes after that and says idle.
    #[tokio::test]
    async fn a_look_that_began_before_the_cut_does_not_end_the_run() {
        let f = fixture();
        let (_, reference, _) = started(&f).await;
        let (asked, at_host) = tokio::sync::oneshot::channel();
        let (answer, answered) = tokio::sync::oneshot::channel();
        *f.host.pause_next_state.lock().unwrap() = Some((asked, answered));
        let cut = async {
            at_host.await.unwrap();
            let sealed = f.runner.seal_session_restart(&reference, "host_exited");
            sealed.await.unwrap();
            f.host.stop_turn(&f.host.only());
            f.host.program_ended.store(true, Ordering::SeqCst);
            answer.send(()).unwrap();
        };
        tokio::join!(f.observe(&reference), cut);
        assert!(f.runner.waits_for_restart(&reference).unwrap());
    }

    #[tokio::test]
    async fn a_restart_offer_keeps_tool_custody_closed_until_its_exact_step_is_planned() {
        let f = fixture();
        f.host.restart_waits_for_step.store(true, Ordering::SeqCst);
        let (_, reference, _) = started(&f).await;
        f.host.stop_turn(&f.host.only());
        f.runner
            .seal_session_restart(&reference, "host_exited")
            .await
            .unwrap();
        let mut guard = Some(f.runner.lock(&reference).await);
        assert!(f
            .runner
            .try_restart_turn(&reference, &mut guard)
            .await
            .unwrap());
        drop(guard);
        let trigger = f
            .runner
            .store
            .read(&reference, |tx| {
                let run = tx.live_runs::<RunRecord>()?.pop().unwrap();
                Ok(run.restart.unwrap().trigger.unwrap())
            })
            .unwrap();
        let fenced = |step| {
            f.runner
                .store
                .snapshot(&reference, |tx| fences_new_call(tx, Some(step), true))
                .unwrap()
        };
        assert!(fenced("unseen-cut-reply"));
        f.runner
            .confirm_restart_step(&reference, &["other-prompt", "newer-steer"])
            .await
            .unwrap();
        assert!(fenced("unseen-cut-reply"));
        assert!(f.runner.waits_for_restart(&reference).unwrap());
        f.runner
            .exclude_host_message(&reference, "cut-reply")
            .await
            .unwrap();
        f.runner
            .confirm_restart_step(&reference, &[&trigger, "newer-steer"])
            .await
            .unwrap();
        assert!(!f.runner.waits_for_restart(&reference).unwrap());
        assert!(fenced("cut-reply"));
        assert!(!fenced("resumed-reply"));
    }

    /// The reply that the restart broke off was stored before the run was cut, and the host
    /// stands idle a moment before the resumed step's reply is stored.
    #[tokio::test]
    async fn a_resumed_run_waits_for_its_new_reply_behind_the_broken_off_one() {
        for cancelled in [false, true] {
            let f = fixture();
            f.host.restart_waits_for_step.store(true, Ordering::SeqCst);
            let (binding, reference, run) = started(&f).await;
            // The dying host stores the reply, and the runner takes it in before it learns that
            // the host is gone.
            let native = thalamus_harness::SessionId(f.host.only());
            crate::runner::host::Host::interrupt(&*f.host, "", &native)
                .await
                .unwrap();
            f.host.start_turn(&native.0);
            f.observe(&reference).await;
            f.runner
                .seal_session_restart(&reference, "host_exited")
                .await
                .unwrap();
            let mut guard = Some(f.runner.lock(&reference).await);
            assert!(f
                .runner
                .try_restart_turn(&reference, &mut guard)
                .await
                .unwrap());
            drop(guard);
            let trigger = f
                .runner
                .store
                .read(&reference, |tx| {
                    let run = tx.live_runs::<RunRecord>()?.pop().unwrap();
                    Ok(run.restart.unwrap().trigger.unwrap())
                })
                .unwrap();
            f.runner
                .confirm_restart_step(&reference, &[&trigger])
                .await
                .unwrap();
            let status = async || {
                f.observe(&reference).await;
                f.call(&binding, "run.status", json!({"run_id": run}))
                    .await
                    .unwrap()
            };
            f.host.stop_turn(&f.host.only());
            if cancelled {
                f.call(&binding, "run.cancel", json!({"run_id": run}))
                    .await
                    .unwrap();
                assert_eq!(status().await["state"], "cancelled");
                continue;
            }
            let waiting = status().await;
            assert_eq!(waiting["state"], "active", "{waiting}");
            f.host.answer(&f.host.only(), "the whole answer");
            let ended = status().await;
            assert_eq!(ended["state"], "completed", "{ended}");
        }
    }

    /// OpenCode 2 ends a turn a restart cut with a failed `idle` row ("The operation was
    /// aborted."), kept under the run's original prompt. Once the run's resumed step has
    /// started, that failure belongs to the cut turn and must not end the run; a failure
    /// of the turn the resume trigger started still does.
    #[tokio::test]
    async fn a_resumed_run_is_ended_by_its_resumed_turn_not_by_the_cut_one() {
        let f = fixture();
        f.host.restart_waits_for_step.store(true, Ordering::SeqCst);
        let (binding, reference, run) = started(&f).await;
        let run_id = run.as_str().unwrap().to_owned();
        let cut_prompt = f
            .runner
            .store
            .snapshot(&reference, |tx| {
                let session = tx.session::<SessionRecord>()?.unwrap();
                tx.latest_native_user_mid(&session.lineage, &run_id)
            })
            .unwrap()
            .expect("the run's prompt is stored");
        f.host.stop_turn(&f.host.only());
        f.runner
            .seal_session_restart(&reference, "host_exited")
            .await
            .unwrap();
        let mut guard = Some(f.runner.lock(&reference).await);
        assert!(f
            .runner
            .try_restart_turn(&reference, &mut guard)
            .await
            .unwrap());
        drop(guard);
        let trigger = f
            .runner
            .store
            .read(&reference, |tx| {
                let run = tx.live_runs::<RunRecord>()?.pop().unwrap();
                Ok(run.restart.unwrap().trigger.unwrap())
            })
            .unwrap();
        f.runner
            .confirm_restart_step(&reference, &[&trigger])
            .await
            .unwrap();
        *f.host.failed_turn.lock().unwrap() =
            Some(json!({"type": "unknown", "message": "The operation was aborted."}));
        *f.host.failed_turn_prompt.lock().unwrap() = Some(cut_prompt);
        f.observe(&reference).await;
        let status = f
            .call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(status["state"], "active", "{status}");

        *f.host.failed_turn.lock().unwrap() =
            Some(json!({"type": "unknown", "message": "the resumed turn failed"}));
        *f.host.failed_turn_prompt.lock().unwrap() = Some(trigger);
        f.host.stop_turn(&f.host.only());
        f.observe(&reference).await;
        let status = f
            .call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(status["state"], "error", "{status}");
        assert_eq!(
            status["error"]["message"], "the resumed turn failed",
            "{status}"
        );
    }

    #[tokio::test]
    async fn the_third_cut_ends_the_original_run_after_two_resumes() {
        let f = fixture();
        let (binding, reference, run) = started(&f).await;
        let native = f.host.only();
        for _ in 0..2 {
            f.host.stop_turn(&native);
            f.runner
                .seal_session_restart(&reference, "host_exited")
                .await
                .unwrap();
            let paused = f
                .call(&binding, "run.status", json!({"run_id": run}))
                .await
                .unwrap();
            assert_eq!(paused["state"], "paused", "{paused}");
            let mut guard = Some(f.runner.lock(&reference).await);
            assert!(!f
                .runner
                .try_restart_turn(&reference, &mut guard)
                .await
                .unwrap());
            drop(guard);
            assert_eq!(f.runner.run_start_asks(&reference), Some("resume"));
            let mut surface = json!({});
            f.runner
                .answer_message_exclusions(&reference, &mut surface)
                .unwrap();
            assert!(surface["excluded_message_ids"]
                .as_array()
                .is_some_and(|ids| !ids.is_empty()));
            let status = f
                .call(&binding, "run.status", json!({"run_id": run}))
                .await
                .unwrap();
            assert_eq!(status["state"], "active", "{status}");
        }
        f.host.stop_turn(&native);
        f.runner
            .seal_session_restart(&reference, "host_exited")
            .await
            .unwrap();
        let status = f
            .call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(status["state"], "interrupted", "{status}");
        assert_eq!(status["reason"], "restart_loop");
        let ended: Vec<_> = f
            .runner
            .event_log(&reference)
            .into_iter()
            .filter(|e| e["event"] == "run_ended")
            .collect();
        assert_eq!(ended.len(), 1, "{ended:?}");
        assert_eq!(ended[0]["run_id"], run);
    }

    #[tokio::test]
    async fn a_cut_fences_unanswered_pure_calls_and_keeps_held_results_owed() {
        use store::tool_call_records::{CallState, ToolCallRecord};
        let f = fixture();
        let (binding, reference, run) = started(&f).await;
        let call = ToolCallRecord {
            call_key: "old-step/call-unknown".into(),
            tool_call_id: "call-unknown".into(),
            incarnation: "old-module".into(),
            provider: "aft".into(),
            tool_route: None,
            tool: "bash".into(),
            schema_pin: "test-pin".into(),
            args_digest: "args".into(),
            args: Some(json!({})),
            execution_mode: Some("pure".into()),
            scope:
                json!({"owner": "reserved:prefrontal-core", "ref": "tool-notice-test", "epoch": 1})
                    .to_string(),
            deadline_at: f.runner.now() + 100_000,
            state: CallState::Dispatched,
            outcome: None,
            provider_key: "old-step/call-unknown".into(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: None,
        };
        assert!(f.runner.record_tool_call(&reference, &call).unwrap());
        let held = ToolCallRecord {
            call_key: "old-step/call-held".into(),
            tool_call_id: "call-held".into(),
            provider_key: "old-step/call-held".into(),
            ..call.clone()
        };
        assert!(f.runner.record_tool_call(&reference, &held).unwrap());
        assert!(f
            .runner
            .tool_call_held(&reference, &held.call_key, &held.incarnation, 1)
            .unwrap());
        f.runner
            .seal_session_restart(&reference, "host_exited")
            .await
            .unwrap();
        let status = f
            .call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(status["state"], "interrupted", "{status}");
        assert_eq!(
            status["indeterminate_tool_calls"],
            json!(["call-held", "call-unknown"])
        );
        let record = f
            .runner
            .tool_call_record(&reference, &call.call_key)
            .unwrap()
            .unwrap();
        assert_eq!(record.state, CallState::Unknown);
        assert_eq!(record.dispatches, 1);
        let debts = f.runner.waiting_notices().unwrap();
        assert_eq!(debts.len(), 1);
        assert_eq!(debts[0].call_key, held.call_key);
    }

    /// Antigravity's agent can answer its prompt before it goes, so an ordinary pass sees the
    /// ended host first, and not the code that seals a cut.
    #[tokio::test]
    async fn a_run_that_ends_with_its_host_names_the_call_that_it_leaves_open() {
        use store::tool_call_records::{CallState, ToolCallRecord};
        let f = fixture();
        let (binding, reference, run) = started(&f).await;
        let call = ToolCallRecord {
            call_key: "step/call-open".into(),
            tool_call_id: "call-open".into(),
            incarnation: "this-module".into(),
            provider: "aft".into(),
            tool_route: None,
            tool: "bash".into(),
            schema_pin: "test-pin".into(),
            args_digest: "args".into(),
            args: Some(json!({})),
            execution_mode: Some("mutating".into()),
            scope: "{}".into(),
            deadline_at: f.runner.now() + 100_000,
            state: CallState::Dispatched,
            outcome: None,
            provider_key: "step/call-open".into(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: None,
        };
        assert!(f.runner.record_tool_call(&reference, &call).unwrap());
        for session in f.host.sessions.lock().unwrap().values_mut() {
            session.ended = true;
        }
        f.observe(&reference).await;
        let status = f
            .call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(status["state"], "interrupted", "{status}");
        assert_eq!(status["reason"], "host_exited", "{status}");
        assert_eq!(
            status["indeterminate_tool_calls"],
            json!(["call-open"]),
            "{status}"
        );
    }

    /// A host finds in its own history that the cut step made a call it holds no result
    /// for. The run ends and names the call; an offer of another trigger changes nothing.
    #[tokio::test]
    async fn a_call_the_host_finds_unanswered_ends_the_waiting_run() {
        let f = fixture();
        let (binding, reference, run) = started(&f).await;
        f.runner
            .seal_session_restart(&reference, "host_exited")
            .await
            .unwrap();
        *f.host.restart_answer.lock().unwrap() = Some(Ok(false));
        assert!(offer_restart(&f, &reference).await);
        let waiting = f.runner.waiting_run(&reference).unwrap().unwrap();
        assert_eq!(json!(waiting.run_id), run);
        let trigger = waiting.restart.unwrap().trigger.unwrap();
        let calls = || vec!["call-b".to_owned(), "call-a".to_owned()];
        f.runner
            .end_restart_unanswered(&reference, "another-trigger", calls())
            .await
            .unwrap();
        assert!(f.runner.waits_for_restart(&reference).unwrap());
        f.runner
            .end_restart_unanswered(&reference, &trigger, calls())
            .await
            .unwrap();
        assert!(f.runner.waiting_run(&reference).unwrap().is_none());
        let status = f
            .call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(status["state"], "interrupted", "{status}");
        assert_eq!(status["reason"], "host_exited", "{status}");
        assert_eq!(
            status["indeterminate_tool_calls"],
            json!(["call-a", "call-b"])
        );
    }

    #[tokio::test]
    async fn a_repeated_send_reports_the_parked_restart_wait_and_can_be_cancelled() {
        let f = fixture();
        f.runner.set_resume_after_restart(true);
        let owner = owner();
        let reference = owner.session_ref().unwrap();
        let request = send("keep this run id", "repeated-send");
        let sent = f
            .call(&owner, "session.send", request.clone())
            .await
            .unwrap();
        let run_id = sent["run_id"].as_str().unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        f.runner
            .seal_session_restart(&reference, "host_exited")
            .await
            .unwrap();
        f.runner
            .store
            .write(&reference, |tx| {
                let mut session = tx.session::<SessionRecord>()?.unwrap();
                session.parked = true;
                tx.put_session(&session, f.runner.now())
            })
            .unwrap();

        let repeated = f.call(&owner, "session.send", request).await.unwrap();
        assert_eq!(repeated["run_id"], run_id);
        assert_eq!(repeated["state"], "paused", "{repeated}");
        // llm-runner §9: a paused send reply names its reason `pause_reason`, never `reason`.
        assert_eq!(repeated["pause_reason"], "restart");
        assert!(repeated.get("reason").is_none(), "{repeated}");
        let status = f
            .call(&owner, "run.status", json!({"run_id": run_id}))
            .await
            .unwrap();
        assert_eq!(status["state"], "paused", "{status}");
        assert_eq!(status["reason"], "restart");
        assert_eq!(status["awaits"]["party"], "runner");
        if let Some(directory) = std::env::var_os("THALAMUS_TEST_RESTART_REPLY_SAMPLES_DIR") {
            let directory = std::path::PathBuf::from(directory);
            std::fs::create_dir_all(&directory).unwrap();
            for (file, reply) in [
                ("session-send.json", &repeated),
                ("run-status.json", &status),
            ] {
                let pretty = serde_json::to_string_pretty(reply).unwrap();
                std::fs::write(directory.join(file), format!("{pretty}\n")).unwrap();
            }
        }
        let head = f.call(&owner, "session.head", json!({})).await.unwrap();
        assert_eq!(head["last_run_state"]["run_id"], run_id, "{head}");
        assert_eq!(head["last_run_state"]["state"], "paused", "{head}");
        assert_eq!(head["last_run_state"]["awaits"], status["awaits"]);
        assert_eq!(
            f.call(&owner, "run.cancel", json!({"run_id": run_id}))
                .await
                .unwrap(),
            "ack"
        );
        let status = f
            .call(&owner, "run.status", json!({"run_id": run_id}))
            .await
            .unwrap();
        assert_eq!(status["state"], "cancelled", "{status}");
        let runs: Vec<RunRecord> = f.runner.store.read(&reference, |tx| tx.runs()).unwrap();
        assert_eq!(runs.len(), 1);
    }

    #[test]
    fn restart_wait_keeps_the_first_cut_time_through_persistence() {
        let cut = Restart::cut(None, Some("last-kept".into()), 17);
        let mut read: Restart = serde_json::from_value(serde_json::to_value(cut).unwrap()).unwrap();
        assert_eq!(
            json!(read.awaits()),
            json!({"party":"runner", "reason":"restart", "since_ms":17})
        );
        assert!(!read.expired(3_600_016, false));
        assert!(read.expired(3_600_017, false));
        read.resumed();
        assert!(read.awaits().is_none());
        assert!(!read.expired(u64::MAX, false));
    }

    #[test]
    fn third_cut_of_one_step_ends_but_a_new_step_starts_fresh() {
        let mut first = Restart::cut(None, Some("prompt".into()), 1);
        first.resumed();
        assert!(!first.too_many_cuts());
        let mut second = Restart::cut(Some(&first), Some("prompt".into()), 2);
        second.resumed();
        assert!(!second.too_many_cuts());
        assert!(Restart::cut(Some(&second), Some("prompt".into()), 3).too_many_cuts());
        assert!(!Restart::cut(Some(&second), Some("tool-result".into()), 3).too_many_cuts());
    }

    /// A run whose first step called a tool and got its result, both taken in by the
    /// runner, then cut by a restart that stopped its host. `after_cut` are the rows the
    /// host stored after that step, before it stopped, which the runner takes in only once
    /// the run waits.
    async fn cut_after_a_tool_step(
        f: &Fixture,
        after_cut: &[Value],
    ) -> (super::super::Binding, String, Value) {
        f.host.restart_waits_for_step.store(true, Ordering::SeqCst);
        let (binding, reference, run) = started(f).await;
        f.host.push(json!({"id": "step-1", "type": "assistant",
            "time": {"created": 1_000, "completed": 1_001}, "finish": "tool-calls",
            "content": [{"type": "tool", "id": "call_1", "name": "read", "state": {
                "status": "completed", "input": {"filePath": "/x"},
                "content": [{"type": "text", "text": "ok"}]}}]}));
        f.runner.catch_up(&reference).await;
        for row in after_cut {
            f.host.push(row.clone());
        }
        f.host.stop_turn(&f.host.only());
        f.runner
            .seal_session_restart(&reference, "host_exited")
            .await
            .unwrap();
        assert!(f.runner.waits_for_restart(&reference).unwrap());
        // The rows the host stored after the cut step reach the runner while the run
        // waits, as an OpenCode 2 driver pass over the replacement server brings them in.
        f.runner.catch_up(&reference).await;
        let through = f
            .runner
            .store
            .read(&reference, |tx| {
                let run = tx.live_runs::<RunRecord>()?.pop().unwrap();
                Ok(run.restart.unwrap().through)
            })
            .unwrap();
        assert_eq!(through.as_deref(), Some("step-1"));
        (binding, reference, run)
    }

    async fn offer_restart(f: &Fixture, reference: &str) -> bool {
        let mut guard = Some(f.runner.lock(reference).await);
        let offered = f
            .runner
            .try_restart_turn(reference, &mut guard)
            .await
            .unwrap();
        drop(guard);
        offered
    }

    /// A provider that is still being asked to stop its work would stop the commands of a turn
    /// that goes on meanwhile.
    #[tokio::test]
    async fn a_cut_turn_goes_on_only_after_everything_is_stopped() {
        let f = fixture();
        let (_, reference, _) = cut_after_a_tool_step(&f, &[]).await;
        let offers = || f.host.restart_offers.load(Ordering::SeqCst);
        let before = offers();
        let stopping = f.runner.stop_everything_turn(&reference, "stop").await;
        assert!(offer_restart(&f, &reference).await, "the turn still waits");
        assert_eq!(offers(), before);
        assert!(f.runner.waits_for_restart(&reference).unwrap());

        drop(stopping);
        offer_restart(&f, &reference).await;
        assert_eq!(offers(), before + 1);
    }

    /// The host finished the turn (its final answer is stored after the cut step) before
    /// the runner read it. The run ends `completed` with that answer, held once, and the
    /// host is never asked to resume the turn.
    #[tokio::test]
    async fn a_turn_the_host_finished_before_the_cut_ends_completed_without_a_resume() {
        let f = fixture();
        let (binding, reference, run) = cut_after_a_tool_step(
            &f,
            &[json!({"id": "final-reply", "type": "assistant",
                "time": {"created": 1_002, "completed": 1_003}, "finish": "stop",
                "content": [{"type": "text", "text": "the final answer"}]})],
        )
        .await;
        let rows = f.host.session(|s| s.rows.len());
        assert!(!offer_restart(&f, &reference).await);
        assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 0);
        assert!(!f.runner.waits_for_restart(&reference).unwrap());
        f.observe(&reference).await;
        let result = f
            .call(&binding, "run.result", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(result["state"], "completed", "{result}");
        assert_eq!(result["final_message"]["mid"], "final-reply", "{result}");
        assert_eq!(result["final_message"]["text"], "the final answer");
        let read = f
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": 1, "limit": 20}),
            )
            .await
            .unwrap();
        let held = read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| entry["mid"] == "final-reply")
            .count();
        assert_eq!(held, 1, "{read}");
        assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 0);
        assert_eq!(f.host.session(|s| s.rows.len()), rows, "nothing was posted");
    }

    /// The host stored a further step after the cut, but that step still waits on a tool
    /// call: the turn isn't over, so the cut step resumes as before.
    #[tokio::test]
    async fn a_cut_turn_whose_newest_step_still_calls_a_tool_resumes() {
        let f = fixture();
        let (binding, reference, run) = cut_after_a_tool_step(
            &f,
            &[json!({"id": "step-2", "type": "assistant",
                "time": {"created": 1_002, "completed": 1_003}, "finish": "tool-calls",
                "content": [{"type": "text", "text": "reading once more"},
                    {"type": "tool", "id": "call_2", "name": "read", "state": {
                        "status": "running", "input": {"filePath": "/y"}}}]})],
        )
        .await;
        assert!(offer_restart(&f, &reference).await);
        assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 1);
        assert!(f.runner.waits_for_restart(&reference).unwrap());
        let status = f
            .call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(status["state"], "paused", "{status}");
    }

    /// A person's stop can come before the host has the resume prompt, while its answer is on
    /// the way or lost, or after it. When the host has taken the prompt, its turn is ended. A
    /// prompt that is taken back starts none. The turn of a message that is being accepted
    /// isn't ended in its place.
    #[tokio::test]
    async fn a_stopped_runs_resume_prompt_starts_no_turn() {
        for (stop_first, answer, taken) in [
            (true, None, true),
            (true, None, false),
            (true, Some(Ok(false)), true),
            (false, None, true),
        ] {
            let case = format!("stop first {stop_first}, answer {answer:?}, taken {taken}");
            let f = fixture();
            let (binding, reference, run) = cut_after_a_tool_step(&f, &[]).await;
            *f.host.restart_answer.lock().unwrap() = answer;
            let before = f.host.session(|session| session.interrupts);
            let stop = async || {
                let stopped = f.call(&binding, "run.cancel", json!({"run_id": run})).await;
                assert_eq!(stopped.unwrap(), json!("ack"), "{case}");
            };
            if stop_first {
                let (release, fate) = tokio::sync::watch::channel(false);
                let gate = std::sync::Arc::new(RestartOfferGate {
                    arrived: Default::default(),
                    release: fate,
                });
                let gates = || RESTART_OFFER_GATES.lock().unwrap();
                gates().insert(reference.clone(), gate.clone());
                let stopped = async {
                    gate.arrived.notified().await;
                    stop().await;
                    *f.host.fail_withdraw.lock().unwrap() = taken;
                    release.send_replace(true);
                };
                tokio::join!(offer_restart(&f, &reference), stopped);
                gates().remove(&reference);
            } else {
                offer_restart(&f, &reference).await;
                *f.host.fail_withdraw.lock().unwrap() = taken;
                stop().await;
            }
            let interrupts = || f.host.session(|session| session.interrupts) - before;
            assert_eq!(interrupts(), u32::from(taken), "{case}");
            let status = f.call(&binding, "run.status", json!({"run_id": run})).await;
            assert_eq!(status.unwrap()["state"], "cancelled", "{case}");
            let sends = f.runner.send_gate(&reference).await;
            f.runner.stop_late_trigger(&reference, "late").await;
            assert_eq!(interrupts(), u32::from(taken), "{case}");
            drop(sends);
            f.runner.stop_late_trigger(&reference, "late").await;
            assert_eq!(interrupts(), u32::from(taken) + 1, "{case}");
        }
    }

    /// The runner's check before the first offer can come while the host can't be read yet
    /// (an OpenCode 2 server still starting after the restart), so the offer goes ahead
    /// and records a trigger the host doesn't take. A host that then brings in the finished
    /// turn right before posting that trigger asks again; the run then ends `completed`
    /// without it. Another trigger, which the host may hold, proves nothing.
    #[tokio::test]
    async fn a_turn_found_finished_right_before_the_resume_is_posted_ends_without_it() {
        let f = fixture();
        let (binding, reference, run) = cut_after_a_tool_step(&f, &[]).await;
        *f.host.restart_answer.lock().unwrap() = Some(Ok(false));
        assert!(offer_restart(&f, &reference).await);
        assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 1);
        let trigger = f
            .runner
            .store
            .read(&reference, |tx| {
                let run = tx.live_runs::<RunRecord>()?.pop().unwrap();
                Ok(run.restart.unwrap().trigger.unwrap())
            })
            .unwrap();
        f.host.push(json!({"id": "final-reply", "type": "assistant",
            "time": {"created": 1_002, "completed": 1_003}, "finish": "stop",
            "content": [{"type": "text", "text": "the final answer"}]}));
        f.runner.catch_up(&reference).await;
        assert!(!f
            .runner
            .end_finished_cut_turn(&reference, "another-trigger")
            .await
            .unwrap());
        assert!(f.runner.waits_for_restart(&reference).unwrap());
        assert!(f
            .runner
            .end_finished_cut_turn(&reference, &trigger)
            .await
            .unwrap());
        assert!(!f.runner.waits_for_restart(&reference).unwrap());
        let restart = f
            .runner
            .store
            .read(&reference, |tx| {
                let run = tx.live_runs::<RunRecord>()?.pop().unwrap();
                Ok(run.restart.unwrap())
            })
            .unwrap();
        assert!(restart.trigger.is_none(), "{restart:?}");
        f.observe(&reference).await;
        let result = f
            .call(&binding, "run.result", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(result["state"], "completed", "{result}");
        assert_eq!(result["final_message"]["mid"], "final-reply", "{result}");
    }

    /// The runner had already taken in the host's final answer when the crash came, but no
    /// observation had ended the run yet: the cut's last kept entry is that answer. The run
    /// ends `completed` with it, and the host is never asked to resume the turn.
    #[tokio::test]
    async fn a_final_answer_the_runner_took_in_before_the_cut_ends_the_run_completed() {
        let f = fixture();
        f.host.restart_waits_for_step.store(true, Ordering::SeqCst);
        let (binding, reference, run) = started(&f).await;
        f.host.push(json!({"id": "step-1", "type": "assistant",
            "time": {"created": 1_000, "completed": 1_001}, "finish": "tool-calls",
            "content": [{"type": "tool", "id": "call_1", "name": "read", "state": {
                "status": "completed", "input": {"filePath": "/x"},
                "content": [{"type": "text", "text": "ok"}]}}]}));
        f.host.push(json!({"id": "final-reply", "type": "assistant",
            "time": {"created": 1_002, "completed": 1_003}, "finish": "stop",
            "content": [{"type": "text", "text": "the final answer"}]}));
        f.runner.catch_up(&reference).await;
        f.host.stop_turn(&f.host.only());
        f.runner
            .seal_session_restart(&reference, "host_exited")
            .await
            .unwrap();
        let through = f
            .runner
            .store
            .read(&reference, |tx| {
                let run = tx.live_runs::<RunRecord>()?.pop().unwrap();
                Ok(run.restart.unwrap().through)
            })
            .unwrap();
        assert_eq!(through.as_deref(), Some("final-reply"));
        assert!(!offer_restart(&f, &reference).await);
        assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 0);
        f.observe(&reference).await;
        let result = f
            .call(&binding, "run.result", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(result["state"], "completed", "{result}");
        assert_eq!(result["final_message"]["mid"], "final-reply", "{result}");
        assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 0);
    }

    /// The host's turn ended with an error it stored before the cut. The run ends with
    /// that error, and the host is never asked to resume the turn.
    #[tokio::test]
    async fn a_turn_the_host_ended_with_an_error_before_the_cut_ends_with_that_error() {
        let f = fixture();
        let (binding, reference, run) = cut_after_a_tool_step(
            &f,
            &[json!({"id": "failed-reply", "type": "assistant",
                "time": {"created": 1_002, "completed": 1_003}, "finish": "error",
                "error": {"type": "provider.invalid-request", "status": 400,
                    "message": "the provider refused the request"},
                "content": []})],
        )
        .await;
        assert!(!offer_restart(&f, &reference).await);
        assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 0);
        f.observe(&reference).await;
        let status = f
            .call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(status["state"], "error", "{status}");
        assert_eq!(
            status["error"]["message"], "the provider refused the request",
            "{status}"
        );
        assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 0);
    }

    /// A host that retries a failed reply within its turn may have been retrying when the
    /// restart cut it. A failed reply alone doesn't prove the turn over: without the host's
    /// report that the turn failed, the cut step resumes. With it, the run ends with the
    /// error.
    #[tokio::test]
    async fn a_failed_reply_of_a_retrying_host_ends_the_run_only_with_the_hosts_report() {
        let failed = json!({"id": "failed-reply", "type": "assistant",
            "time": {"created": 1_002, "completed": 1_003}, "finish": "error",
            "error": {"type": "provider.invalid-request", "status": 400,
                "message": "the provider refused the request"},
            "content": []});

        let unreported = fixture();
        unreported.host.retries_failed.store(true, Ordering::SeqCst);
        let (_, reference, _) =
            cut_after_a_tool_step(&unreported, std::slice::from_ref(&failed)).await;
        assert!(offer_restart(&unreported, &reference).await);
        assert_eq!(unreported.host.restart_offers.load(Ordering::SeqCst), 1);

        let f = fixture();
        f.host.retries_failed.store(true, Ordering::SeqCst);
        let (binding, reference, run) = cut_after_a_tool_step(&f, &[failed]).await;
        *f.host.failed_turn.lock().unwrap() = Some(json!({"type": "provider.invalid-request",
            "status": 400, "message": "the provider refused the request"}));
        assert!(!offer_restart(&f, &reference).await);
        assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 0);
        f.observe(&reference).await;
        let status = f
            .call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(status["state"], "error", "{status}");
        assert_eq!(
            status["error"]["message"], "the provider refused the request",
            "{status}"
        );
    }
}
