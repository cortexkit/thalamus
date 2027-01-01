//! Recent plugin answers, kept per session, route and request id. A retry or duplicate
//! reuses an answer that is still stored and matches the current restore epoch and plan
//! identity. Otherwise the route runs again. Request payloads are not compared. The
//! table has its own namespace so a build without it can still open the store.
//!
//! The same table keeps each `session.promote` answer (llm-runner §9.24) under a route
//! naming its caller, with no epoch or plan, and never prunes it
//! ([`Tx::keep_promote_answer`]): a build that doesn't serve the op never asks for those
//! rows, so they need no schema change.
//!
//! The answers to OpenCode's model requests hold the whole plan, so a chat at rest doesn't keep
//! them for long ([`Runner::forget_old_step_answers`]).
use super::entry_codec::opencode2_protocol::SURFACE;
use super::*;
use crate::runner::Runner;
use crate::sqlite_integer::sql_i64;

/// How many answers are kept for each session and route, newest first: a request is
/// repeated only while its plugin waits for the reply, and a session's model requests go
/// one at a time, so only the latest few matter. Eight leaves room for the account
/// questions a session can have open together on its routing route.
pub(crate) const KEPT_PER_ROUTE: u32 = 8;

/// How many answers to an OpenCode session's model requests are kept, instead of
/// [`KEPT_PER_ROUTE`]. A session has one such request at a time, and each answer holds the whole
/// plan, about 50 KB for a chat with many tools. The questions about a request's pictures come
/// on the same route, and are kept beside them.
const KEPT_STEPS: u32 = 2;

/// No plugin waits this long for an answer, not even one whose request a restart cut off. A turn
/// that OpenCode goes on with after its run ended, which still reads the run's limits here, is
/// over by then, too.
const NOBODY_ASKS_AGAIN_MS: u64 = 60 * 60 * 1000;

/// The rest after each chat whose old answers are deleted.
const PAUSE: std::time::Duration = std::time::Duration::from_millis(5);

pub(super) const PLAN_CHECK_ROUTE: &str = "applied-plan/answer-check";
pub(super) const PLAN_CHECK_ID: &str = "current";

/// The route `caller`'s `session.promote` answers are kept under. Plugin routes are plain
/// names, so a JSON array never collides with one.
fn promote_route(caller: &str) -> String {
    serde_json::json!(["session.promote", caller]).to_string()
}

impl Tx<'_> {
    /// Keep the check beside the session, since older writers drop unknown record members.
    /// Keep only the applied generation so that reapplying a plan cannot revive an old check.
    pub(super) fn keep_plan_check(
        &self,
        old: &Value,
        next: &Value,
        now: u64,
    ) -> rusqlite::Result<()> {
        let generation = |record: &Value| {
            record["baseline"]["applied_generation"]
                .as_u64()
                .unwrap_or(0)
        };
        if old["plan_identity"] == next["plan_identity"] && generation(old) == generation(next) {
            return Ok(());
        }
        if let Some(plan) = next["plan_identity"]
            .as_str()
            .filter(|_| !next["answer_check"].is_null())
        {
            self.keep_request_answer(
                PLAN_CHECK_ROUTE,
                PLAN_CHECK_ID,
                &serde_json::json!({"generation": generation(next), "check": next["answer_check"]}),
                None,
                Some(plan),
                now,
            )
        } else if old["plan_identity"].is_string() {
            self.forget_request_answer(PLAN_CHECK_ROUTE, PLAN_CHECK_ID)
        } else {
            Ok(())
        }
    }

    #[cfg(any(unix, windows))]
    pub(crate) fn holds_pi_step_answer(&self) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_request_answers WHERE session_ref=?1 AND route=?2)",
            params![self.session_ref, crate::bridge::shim_v4::PI_STEP],
            |row| row.get(0),
        )
    }

    /// The answer kept for the session's request `request_id` on `route`, when it was kept
    /// under restore epoch `epoch` and plan generation `plan`; `None` otherwise, including
    /// for one kept under another epoch or plan.
    pub fn request_answer(
        &self,
        route: &str,
        request_id: &str,
        epoch: Option<&str>,
        plan: Option<&str>,
    ) -> rusqlite::Result<Option<Value>> {
        let stored: Option<(String, Option<String>, Option<String>)> = self
            .tx
            .query_row(
                "SELECT answer, restore_epoch, plan_identity FROM harness_runner_request_answers WHERE session_ref=?1 AND route=?2 AND request_id=?3",
                params![self.session_ref, route, request_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let Some((answer, kept_epoch, kept_plan)) = stored else {
            return Ok(None);
        };
        if kept_epoch.as_deref() != epoch || kept_plan.as_deref() != plan {
            return Ok(None);
        }
        serde_json::from_str(&answer).map(Some).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
        })
    }

    /// Keep `answer` as the session's answer to request `request_id` on `route`, under
    /// restore epoch `epoch` and plan generation `plan`, in place of any kept before; only
    /// the newest [`KEPT_PER_ROUTE`] of the session's answers on `route` are kept, or
    /// [`KEPT_STEPS`] of its model requests'.
    pub fn keep_request_answer(
        &self,
        route: &str,
        request_id: &str,
        answer: &Value,
        epoch: Option<&str>,
        plan: Option<&str>,
        now: u64,
    ) -> rusqlite::Result<()> {
        if route == SURFACE {
            self.keep_run_request_facts(answer, now)?;
        } else if route == crate::runner::store::entry_codec::opencode2_protocol::PRE_USER {
            self.clear_final_request_fact()?;
        }
        self.tx.execute(
            "INSERT OR REPLACE INTO harness_runner_request_answers(session_ref,route,request_id,answer,restore_epoch,plan_identity,stored_at) VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![self.session_ref, route, request_id, answer.to_string(), epoch, plan, now as i64],
        )?;
        // Only the answer to a model request names the run it counts for.
        let sorts: &[(&str, u32)] = match route == SURFACE {
            true => &[
                (
                    " AND json_extract(answer,'$.report.run_id') IS NOT NULL",
                    KEPT_STEPS,
                ),
                (
                    " AND json_extract(answer,'$.report.run_id') IS NULL",
                    KEPT_PER_ROUTE,
                ),
            ],
            false => &[("", KEPT_PER_ROUTE)],
        };
        for (sort, kept) in sorts {
            self.tx.execute(
                &format!("DELETE FROM harness_runner_request_answers WHERE session_ref=?1 AND route=?2{sort} AND request_id NOT IN (SELECT request_id FROM harness_runner_request_answers WHERE session_ref=?1 AND route=?2{sort} ORDER BY stored_at DESC, request_id DESC LIMIT ?3)"),
                params![self.session_ref, route, kept],
            )?;
        }
        Ok(())
    }

    /// Forget the session's answer to request `request_id` on `route`, if one is kept.
    pub(crate) fn forget_request_answer(
        &self,
        route: &str,
        request_id: &str,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_request_answers WHERE session_ref=?1 AND route=?2 AND request_id=?3",
            params![self.session_ref, route, request_id],
        )?;
        Ok(())
    }

    /// The first answer kept for `caller`'s `session.promote` request `request_id` in this
    /// session ([`Self::keep_promote_answer`]), if one was.
    pub(crate) fn promote_answer(
        &self,
        caller: &str,
        request_id: &str,
    ) -> rusqlite::Result<Option<Value>> {
        let stored: Option<String> = self
            .tx
            .query_row(
                "SELECT answer FROM harness_runner_request_answers WHERE session_ref=?1 AND route=?2 AND request_id=?3",
                params![self.session_ref, promote_route(caller), request_id],
                |r| r.get(0),
            )
            .optional()?;
        stored
            .map(|answer| {
                serde_json::from_str(&answer).map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        0,
                        rusqlite::types::Type::Text,
                        Box::new(e),
                    )
                })
            })
            .transpose()
    }

    /// Keep `answer` as `caller`'s first answer to `session.promote` request `request_id`,
    /// unless one is kept already: then that first one stays, and is returned. A promotion
    /// answer must be replayed unchanged for as long as the session lives (llm-runner
    /// §9.24), so unlike a plugin's request answer it is kept under no restore epoch or
    /// plan, and never pruned; it goes with the session's other rows. Its route names the
    /// caller, so two senders' request ids never meet.
    pub(crate) fn keep_promote_answer(
        &self,
        caller: &str,
        request_id: &str,
        answer: &Value,
        now: u64,
    ) -> rusqlite::Result<Value> {
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_request_answers(session_ref,route,request_id,answer,restore_epoch,plan_identity,stored_at) VALUES (?1,?2,?3,?4,NULL,NULL,?5)",
            params![self.session_ref, promote_route(caller), request_id, answer.to_string(), now as i64],
        )?;
        Ok(self
            .promote_answer(caller, request_id)?
            .unwrap_or_else(|| answer.clone()))
    }

    /// Keep `answer`, under plan generation `plan`, as the answer to the request of this
    /// session that [`crate::runner::Runner::answer_once`] is answering now, in this write:
    /// the effects the write commits and the answer that reports them are kept together,
    /// so a retry after the module stopped finds both or neither. `plan` is the plan the
    /// write leaves in effect, which a repeat of the request then runs under. Does nothing
    /// outside such a request.
    pub(crate) fn keep_answer_here(
        &self,
        answer: &Value,
        plan: Option<&str>,
        now: u64,
    ) -> rusqlite::Result<()> {
        let Some((route, request_id, epoch, kept)) =
            crate::runner::answers::answering(self.session_ref)
        else {
            return Ok(());
        };
        self.keep_request_answer(&route, &request_id, answer, epoch.as_deref(), plan, now)?;
        kept.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

impl Store {
    fn chats_with_step_answers(&self) -> Result<Vec<String>, Error> {
        Ok(self.db.with_read(|conn| {
            conn.prepare(
                "SELECT session_ref FROM harness_runner_session s WHERE EXISTS(
                     SELECT 1 FROM harness_runner_request_answers a
                     WHERE a.session_ref=s.session_ref AND a.route=?1)",
            )?
            .query_map([SURFACE], |row| row.get(0))?
            .collect()
        })?)
    }

    /// Delete the chat's answers from before `before`, unless one of its runs isn't over.
    fn forget_step_answers_before(&self, session_ref: &str, before: u64) -> Result<usize, Error> {
        Ok(self.db.with_conn_fenced(|tx| {
            tx.prepare_cached(concat!(
                "DELETE FROM harness_runner_request_answers
                 WHERE session_ref=?1 AND route=?2 AND stored_at<?3
                   AND NOT EXISTS(SELECT 1 FROM harness_runner_run WHERE session_ref=?1 AND ",
                include_str!("idle_run.sql"),
                ")"
            ))?
            .execute(params![session_ref, SURFACE, sql_i64(before)?])
        })?)
    }
}

impl Runner {
    pub(in crate::runner) fn forget_old_step_answers_later(&self) {
        use std::sync::atomic::Ordering;
        let (due, now) = (&self.store.step_answers_due, self.now());
        if now < due.load(Ordering::Relaxed) {
            return;
        }
        due.store(now + NOBODY_ASKS_AGAIN_MS, Ordering::Relaxed);
        if let Some(runner) = self.self_ref.upgrade() {
            let _task = tokio::spawn(async move { runner.forget_old_step_answers().await });
            #[cfg(test)]
            self.sweep_cleanups.lock().unwrap().push(_task);
        }
    }

    /// Delete the answers to model requests that chats at rest still keep, about 180 KB in each
    /// chat, one chat at a time.
    pub(in crate::runner) async fn forget_old_step_answers(&self) {
        let before = self.now().saturating_sub(NOBODY_ASKS_AGAIN_MS);
        let store = self.store.clone();
        let chats = match tokio::task::spawn_blocking(move || store.chats_with_step_answers()).await
        {
            Ok(Ok(chats)) => chats,
            Ok(Err(error)) => {
                tracing::warn!(target: "runner", %error, "old answers to model requests can't be looked for");
                return;
            }
            Err(_) => return,
        };
        let mut answers = 0;
        for chat in chats {
            let store = self.store.clone();
            let forget = move || store.forget_step_answers_before(&chat, before);
            match tokio::task::spawn_blocking(forget).await {
                Ok(Ok(forgotten)) => answers += forgotten,
                Ok(Err(error)) => {
                    tracing::warn!(target: "runner", %error, "old answers to model requests stay until the next pass");
                    return;
                }
                Err(_) => return,
            }
            tokio::time::sleep(PAUSE).await;
        }
        if answers > 0 {
            tracing::info!(target: "runner", answers, "deleted old answers to model requests");
        }
    }
}

#[cfg(test)]
mod tests;
