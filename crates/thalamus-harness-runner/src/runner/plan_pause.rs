//! A turn that has already reached its host can wait for an account without ending its run.
use super::{
    plan_wait, provider_names, restart, send, store, Error, RunRecord, Runner, SessionRecord,
};
use crate::routing::PlanBlock;
use cortexkit_role_llm_runner::{
    awaits::{AwaitParty, RunAwaits},
    errors::provider_codes as codes,
    live::{LiveEvent, RunEnded},
    run::RunReason,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[cfg(test)]
mod tests;

const REASON: &str = "account_limit";

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct PlanPause {
    pub(super) error: Value,
    /// What routing needs if the module stops before releasing this attempt's admissions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) host_error: Option<Value>,
    #[serde(default)]
    failed_at_ms: u64,
    since_ms: u64,
    last_try_ms: u64,
    next_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cause_reset_at_ms: Option<u64>,
    tries: u32,
    proved_blocked: bool,
    pub(super) going_on: bool,
}

impl PlanPause {
    pub(super) fn recheck_number(&self) -> u32 {
        self.tries
    }

    pub(super) fn new(error: &Value, now: u64, previous: Option<&Self>) -> Self {
        let next_ms = error["resets_at_ms"].as_u64().or_else(|| {
            let secs = error["retry_after_secs"].as_f64().filter(|s| *s >= 0.0)?;
            Some(now.saturating_add((secs * 1000.0).ceil() as u64))
        });
        let mut pause = previous.cloned().unwrap_or_else(|| {
            let mut error = error.clone();
            if error["provider_code"] != codes::ACCOUNT_LIMIT_EXHAUSTED {
                if error["provider_detail_code"].is_null() {
                    error["provider_detail_code"] = error["provider_code"].clone();
                }
                error["provider_code"] = json!(codes::ACCOUNT_LIMIT_EXHAUSTED);
            }
            Self {
                error,
                host_error: None,
                failed_at_ms: now,
                since_ms: now,
                last_try_ms: now,
                next_ms: None,
                cause_reset_at_ms: None,
                tries: 0,
                proved_blocked: false,
                going_on: false,
            }
        });
        // A later refusal replaces only the display snapshot, not the original
        // provider error. A reply with no snapshot clears the earlier one.
        set_pool_reset(
            &mut pause.error,
            cortexkit_role_llm_runner::pool_reset::PoolReset::from_answer(error).as_ref(),
        );
        pause.next_ms = next_ms;
        pause.cause_reset_at_ms = error["resets_at_ms"].as_u64();
        pause.failed_at_ms = now;
        pause.going_on = false;
        // A block that lifted before this try says nothing about the new refusal.
        pause.proved_blocked = false;
        pause
    }

    fn retry_ms(&self) -> u64 {
        let minutes = [1, 5, 15, 30, 60][self.tries.min(4) as usize];
        self.last_try_ms.saturating_add(minutes * 60_000)
    }

    pub(super) fn resume_floor(&self) -> Option<u64> {
        // A fresh time from this attempt replaces the fallback delay. An old
        // reset repeated by the provider must not start a tight retry loop.
        self.next_ms.map(|next| {
            if next > self.failed_at_ms.max(self.last_try_ms) {
                next
            } else {
                self.retry_ms()
            }
        })
    }

    pub(super) fn spread_early_retry(&mut self, run_id: &str) {
        if let Some(at) = self.next_ms {
            if at > self.failed_at_ms && at < self.retry_ms() {
                // Many runs can share a reset. Keep the scheduling margin in
                // the saved wake time, never in the provider's limit evidence.
                let margin = 1 + super::spend_wait::jitter(run_id) * 15;
                self.next_ms = Some(at.saturating_add(margin).min(self.retry_ms()));
            }
        }
    }

    pub(super) fn cause_reset(&self) -> Option<u64> {
        self.cause_reset_at_ms.or_else(|| {
            if self.proved_blocked {
                self.next_ms
            } else {
                self.error["resets_at_ms"].as_u64()
            }
        })
    }

    pub(super) fn expiry(&self) -> u64 {
        self.since_ms.saturating_add(restart::MAX_CHAT_PAUSE_MS)
    }

    pub(super) fn exclude_hold_time(&mut self, held_since: u64, now: u64) {
        super::hold::shift_since(&mut self.since_ms, held_since, now);
    }

    pub(super) fn awaits(&self) -> RunAwaits {
        let mut wait = RunAwaits::new(AwaitParty::Runner, self.since_ms);
        wait.reason = Some(RunReason::AccountLimit);
        wait.next_ms = self.resume_floor();
        wait.pool_reset =
            cortexkit_role_llm_runner::pool_reset::PoolReset::from_answer(&self.error);
        wait
    }

    pub(super) fn event(&self, run_id: &str) -> Value {
        let mut paused = RunEnded::new(run_id, REASON).with_awaits(self.awaits());
        if let Some(next) = self.resume_floor() {
            paused = paused.with_resume_not_before_ms(next);
        }
        json!({"event": LiveEvent::RunPaused(paused)})
    }

    /// A request that races the pause must not acquire an account for the failed turn.
    pub(super) fn stop_request() -> super::spend_check::Stop {
        super::spend_check::Stop::Paused(json!({
            "code": super::spend_check::PLUGIN_STOP_CODE,
            "routing_code": REASON,
        }))
    }

    fn go_on(&mut self, now: u64) {
        self.tries = self.tries.saturating_add(1);
        self.last_try_ms = now;
        self.going_on = true;
    }

    /// An open reading is conclusive only if routing previously proved a block.
    /// Otherwise a missing or stale pool reading cannot bring the provider's reset forward.
    fn look(&mut self, answer: PlanBlock, now: u64) -> Look {
        let interval = match answer {
            PlanBlock::Blocked {
                retry_after_ms,
                resets_at_ms,
            } => {
                self.proved_blocked = true;
                self.cause_reset_at_ms = resets_at_ms;
                self.next_ms = resets_at_ms.filter(|at| *at > now);
                return Look::Again(
                    now.saturating_add(
                        retry_after_ms
                            .unwrap_or(plan_wait::LOOK_MS)
                            .clamp(1_000, plan_wait::LOOK_MS),
                    )
                    .min(self.next_ms.unwrap_or(u64::MAX)),
                );
            }
            PlanBlock::Open => {
                if self.proved_blocked {
                    // This is a transition, not just another inconclusive open
                    // reading. The next step still has to get an account.
                    return Look::Resume;
                }
                if now >= self.resume_floor().unwrap_or_else(|| self.retry_ms()) {
                    return Look::Resume;
                }
                plan_wait::LOOK_MS
            }
            PlanBlock::Unknown => {
                if self.resume_floor().is_some_and(|at| now >= at) {
                    return Look::Resume;
                }
                plan_wait::UNANSWERED_MS
            }
        };
        let next = if matches!(answer, PlanBlock::Open) {
            self.resume_floor().unwrap_or_else(|| self.retry_ms())
        } else {
            self.resume_floor().unwrap_or(u64::MAX)
        };
        Look::Again(now.saturating_add(interval).min(next))
    }
}

enum Look {
    Again(u64),
    Resume,
}

pub(super) fn proved_model_refusal(error: &Value) -> bool {
    usage_limit(error)
        && error
            .pointer("/detail/causes/0/started")
            .and_then(Value::as_str)
            == Some("no")
}

pub(super) fn usage_limit(error: &Value) -> bool {
    // A credit window denotes a spent balance even when routing used the general account code.
    if matches!(
        error["provider_code"].as_str(),
        Some(
            codes::ACCOUNT_SELECTION_FINAL
                | codes::BILLING_EXHAUSTED
                | codes::INSUFFICIENT_QUOTA
                | codes::CONCURRENCY_FULL
                | crate::routing::AUTH_REQUIRED
                | cortexkit_role_budget::SPEND_LIMIT_REACHED
        )
    ) || error["routing_code"] == cortexkit_role_budget::SPEND_LIMIT_REACHED
        || error["limit_window"] == "credit"
        || error["routing_code"] == "account_hold"
        || error["class"] == "auth_required"
    {
        return false;
    }
    error["provider_code"] == codes::ACCOUNT_LIMIT_EXHAUSTED
        || error["limit_window"].is_string()
        || error["provider_detail_code"] == "usage_limit_reached"
}

/// Some journals keep failure metadata beside the message body, not in it. Use
/// that evidence too, without mistaking a real reply or a tool call for the error.
pub(super) fn failed_reply(
    store: &store::Store,
    reference: &str,
    run: &RunRecord,
    rows: &[super::read::Row],
    owners: &[Option<String>],
) -> Result<Option<String>, Error> {
    let candidates: Vec<_> = rows
        .iter()
        .zip(owners)
        .rev()
        .filter(|(row, owner)| {
            owner.as_deref() == Some(run.run_id.as_str())
                && row.role == "assistant"
                && row.tool_calls.is_empty()
        })
        .map(|(row, _)| row)
        .collect();
    if let Some(row) = candidates.iter().find(|row| row.error.is_some()) {
        return Ok(Some(row.id.clone()));
    }
    let ids: Vec<_> = candidates.iter().map(|row| row.id.as_str()).collect();
    store.snapshot(reference, |tx| {
        if ids.is_empty() || tx.content_locator()?.is_none() {
            return Ok(None);
        }
        let facts = tx
            .content_reader()?
            .entry_facts(&ids)
            .map_err(rusqlite::Error::InvalidParameterName)?;
        Ok(ids
            .iter()
            .find(|id| {
                facts.get(**id).is_some_and(|fact| {
                    fact.row_kind == Some(crate::bridge::shim_v4::RowKind::ApiError)
                })
            })
            .map(|mid| (*mid).to_owned()))
    })
}

fn set_pool_reset(
    error: &mut Value,
    reset: Option<&cortexkit_role_llm_runner::pool_reset::PoolReset>,
) {
    if let Some(reset) = reset {
        error["pool_reset"] = json!(reset);
    } else if let Some(fields) = error.as_object_mut() {
        fields.remove("pool_reset");
    }
}

impl RunRecord {
    pub(super) fn plan_pause(&self) -> Option<&PlanPause> {
        if self.terminal() {
            return None;
        }
        self.restart.as_ref()?.plan_pause()
    }

    pub fn is_plan_paused(&self) -> bool {
        self.plan_pause().is_some()
    }
}

impl Runner {
    pub(super) fn takes_plan_pauses(&self) -> bool {
        self.plan_pauses.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn set_plan_pauses(&self, on: bool) {
        self.plan_pauses
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// Once the host has ended its turn, routing's refusal can name an account
    /// wait more precisely than the error the program wrote. Return the program's
    /// own error separately so routing still hears what happened on its account.
    pub(super) fn routing_ending(
        &self,
        relay: &crate::routing::Relay,
        reference: &str,
        run: &mut RunRecord,
    ) -> Option<Value> {
        if super::service_tier::name_refusal(run) {
            return None;
        }
        let error = run.error.as_mut()?;
        if relay.stopped_on_empty_key(reference, &run.run_id)
            && !matches!(
                relay.account_wait(reference, &run.run_id),
                Some(crate::routing::AccountEvent::Limit { .. })
            )
            && error["provider_code"] != cortexkit_role_budget::SPEND_LIMIT_REACHED
        {
            return run
                .error
                .replace(json!(crate::routing::prepaid::empty_balance()));
        }
        // Somebody who saved a key has nothing to sign in to again.
        if crate::routing::refuses_credential(error)
            && error["cause"].is_null()
            && relay.runs_on_key(reference, &run.run_id)
        {
            error["cause"] = json!(crate::routing::KEY_REFUSED);
            // The ending's wait goes by this code alone: only under it does a person hear that
            // it is theirs to end, by saving another key.
            error["provider_code"] = json!(crate::routing::AUTH_REQUIRED);
        }
        let event = relay.account_wait(reference, &run.run_id)?;
        // A limit that the provider itself named already has its code and the provider's reset,
        // which can differ from routing's.
        if super::read::is_chatgpt_usage_limit(error)
            || (matches!(event, crate::routing::AccountEvent::Limit { .. })
                && error["class"] == "provider_unavailable"
                && error["provider_code"] == codes::ACCOUNT_LIMIT_EXHAUSTED
                && error["routing_code"].is_null())
        {
            set_pool_reset(error, event.pool_reset());
            return None;
        }
        let mut built = event.run_error();
        if matches!(
            event,
            crate::routing::AccountEvent::Selection(_)
                | crate::routing::AccountEvent::Unreachable { .. }
        ) {
            let part = relay.unanswered_cause_part(reference, &run.run_id);
            super::causes::routing_unanswered_error(&mut built, part.as_deref());
        }
        tracing::info!(target: "runner", session = reference, run = %run.run_id,
            provider_code = %built.provider_code, routing_code = ?built.routing_code,
            host_error_code = error["provider_code"].as_str().unwrap_or("unknown"),
            host_error_class = error["class"].as_str().unwrap_or("unknown"),
            "the run ended for want of an account; its error says so by routing's answer in place of the host's");
        let mut rewritten = serde_json::to_value(built).expect("run error is JSON");
        // The account report supplies the limit, but the host's HTTP response is
        // evidence of a provider request. Keep the proof without copying the status.
        if super::causes::enabled()
            && matches!(event, crate::routing::AccountEvent::Limit { .. })
            && error["status"] == 429
        {
            let model = run.model.as_ref().map(|model| json!(model));
            if let Some(cause) = super::causes::run_cause(&rewritten, model.as_ref(), None) {
                super::causes::finish_run_error(
                    &mut rewritten,
                    cause,
                    cortexkit_causes::Started::YES.into(),
                );
            }
        }
        run.error.replace(rewritten)
    }

    pub(super) fn plan_pause_at_failure(
        &self,
        reference: &str,
        session: &SessionRecord,
        run: &RunRecord,
        now: u64,
        reply: Option<String>,
    ) -> Result<(restart::Restart, Option<String>), Error> {
        let mut excluded = session.excluded_message_ids.clone();
        excluded.extend(reply.iter().cloned());
        let through = self
            .store
            .snapshot(reference, |tx| restart::kept_through(tx, run, &excluded))?;
        let pause = restart::Restart::for_plan(
            run,
            through,
            now,
            run.error.as_ref().expect("plan limit has an error"),
        );
        Ok((pause, reply))
    }

    /// Ask about the plan without starting a request or admitting an account. A result
    /// of `Some` keeps the run paused until the given clock time.
    pub(super) async fn look_at_plan_pause(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Option<u64>, Error> {
        if self.held(reference) {
            return Ok(None);
        }
        let Some((run, model)) = self.store.snapshot(reference, |tx| {
            let Some(session) = tx.session::<SessionRecord>()? else {
                return Ok(None);
            };
            let run = tx
                .live_runs_on::<RunRecord>(&session.lineage)?
                .into_iter()
                .find(RunRecord::is_plan_paused);
            Ok(run.map(|run| {
                let model = send::asked_model(&session, run.model.as_ref());
                (run, model)
            }))
        })?
        else {
            return Ok(None);
        };
        let pause = run.plan_pause().expect("selected a paused run");
        let now = self.now();
        if now >= pause.expiry() {
            self.store
                .write(reference, |tx| finish(tx, &run.run_id, now))?;
            self.plan_looks.now(reference);
            return Ok(None);
        }
        if let Some(due) = self
            .plan_looks
            .due(reference, &run.run_id)
            .filter(|due| *due > now)
        {
            return Ok(Some(due));
        }
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let answer = match (relay, model) {
            (Some(relay), Some((provider, model))) => {
                let provider = provider_names::fleet_provider(&provider);
                self.session_io(
                    reference,
                    guard,
                    relay.shared_plan_block(provider, &model, now),
                )
                .await?
            }
            // Without a router there is no pool to prove blocked; the provider's time
            // (or the backoff for an untimed refusal) applies on its own.
            _ => PlanBlock::Open,
        };
        let now = self.now();
        let mut next = None;
        self.store.write(reference, |tx| {
            if super::hold::in_store(tx)? {
                return Ok(());
            }
            let Some(mut current) = tx
                .run_state::<RunRecord>(&run.run_id)?
                .filter(RunRecord::is_plan_paused)
            else {
                return Ok(());
            };
            let restart = current
                .restart
                .as_mut()
                .expect("a paused run has a restart record");
            let pause = restart.plan_mut().expect("a plan pause has its own record");
            if now >= pause.expiry() {
                return finish(tx, &run.run_id, now);
            }
            let before = (pause.next_ms, pause.proved_blocked);
            match pause.look(answer, now) {
                Look::Again(due) => {
                    next = Some(due.min(pause.expiry()));
                    if before != (pause.next_ms, pause.proved_blocked) {
                        if before.0 != pause.next_ms {
                            tx.event(pause.status_event(&run.run_id));
                        }
                        tx.put_run_state(&current.run_id, &current)?;
                    }
                }
                Look::Resume => next = self.go_on_after_plan(tx, &mut current, now)?,
            }
            Ok(())
        })?;
        if let Some(due) = next {
            self.plan_looks.schedule(reference, &run.run_id, due);
        } else {
            self.plan_looks.now(reference);
        }
        Ok(next)
    }

    /// The only transition from a plan pause into the restart path. Recheck that
    /// the host can start after the routing read, which releases the session lock.
    pub(super) fn go_on_after_plan(
        &self,
        tx: &mut store::Tx<'_>,
        run: &mut RunRecord,
        now: u64,
    ) -> rusqlite::Result<Option<u64>> {
        let restart = run
            .restart
            .as_mut()
            .expect("a paused run has a restart record");
        let pause = restart.plan_mut().expect("a plan pause has its own record");
        if self
            .restart_shutdown
            .load(std::sync::atomic::Ordering::Acquire)
            || self.store.cuts.gate.check_intake(tx.session_ref).is_err()
            || tx
                .session::<SessionRecord>()?
                .is_some_and(|session| self.host_drain_phase(&session).is_some())
        {
            return Ok(Some(
                now.saturating_add(plan_wait::UNANSWERED_MS)
                    .min(pause.expiry()),
            ));
        }
        pause.go_on(now);
        restart.allow_plan(now);
        tx.put_run_state(&run.run_id, run)?;
        Ok(None)
    }
}

impl PlanPause {
    fn status_event(&self, run_id: &str) -> Value {
        let mut status = json!({"event": "run_status", "run_id": run_id, "state": "paused", "reason": REASON, "awaits": self.awaits()});
        if let Some(next) = self.resume_floor() {
            status["resume_not_before_ms"] = json!(next);
        }
        status
    }
}

pub(super) fn finish(tx: &mut store::Tx<'_>, id: &str, now: u64) -> rusqlite::Result<()> {
    if let Some(mut run) = tx.run::<RunRecord>(id)?.filter(RunRecord::is_plan_paused) {
        run.error = Some(
            run.plan_pause()
                .expect("selected a paused run")
                .error
                .clone(),
        );
        restart::end(tx, &mut run, now, "error", None)?;
    }
    Ok(())
}

pub(super) fn finish_for_model(
    tx: &mut store::Tx<'_>,
    session: &SessionRecord,
    named: Option<&thalamus_harness::ledger::RunModel>,
    now: u64,
) -> rusqlite::Result<()> {
    let Some(named) = named else { return Ok(()) };
    for run in tx
        .live_runs_on::<RunRecord>(&session.lineage)?
        .iter()
        .filter(|run| run.is_plan_paused())
    {
        if send::asked_model(session, run.model.as_ref()).is_some_and(|(provider, model)| {
            provider_names::fleet_provider(&provider)
                != provider_names::fleet_provider(&named.provider)
                || model != named.model
        }) {
            finish(tx, &run.run_id, now)?;
        }
    }
    Ok(())
}
