//! The answers to plugin requests that carry a request id, kept per session, route and
//! request id, so a repeat of one request (a retry after a lost reply, or a duplicate in
//! flight) is answered with the answer the module gave, without running its route again
//! (design §3, "Request ids"; rule 7). Each answer is kept with the store's restore epoch
//! and the session's plan generation (its plan identity) at the time, and is answered
//! again only while both are unchanged: an answer from before a restore, or from an
//! earlier plan, is never replayed, and the request is computed again. Payloads are never
//! compared. Its own namespace, so a build without it still opens the store and never
//! reads it.
//!
//! The same table keeps each `session.promote` answer (llm-runner §9.24) under a route
//! naming its caller, with no epoch or plan, and never prunes it
//! ([`Tx::keep_promote_answer`]): a build that doesn't serve the op never asks for those
//! rows, so they need no schema change.
use super::*;

pub(crate) const NAMESPACE: &str = "runner_request_answers";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_request_answers (session_ref TEXT NOT NULL, route TEXT NOT NULL, request_id TEXT NOT NULL CHECK(length(request_id) BETWEEN 1 AND 128), answer TEXT NOT NULL, restore_epoch TEXT, plan_identity TEXT, stored_at INTEGER NOT NULL, PRIMARY KEY(session_ref,route,request_id)) WITHOUT ROWID;",
}];

/// How many answers are kept for each session and route, newest first: a request is
/// repeated only while its plugin waits for the reply, and a session's model requests go
/// one at a time, so only the latest few matter. Eight leaves room for the account
/// questions a session can have open together on its routing route.
pub(crate) const KEPT_PER_ROUTE: u32 = 8;

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner request-answers schema ahead".into());
    }
    Ok(())
}

/// The route `caller`'s `session.promote` answers are kept under. Plugin routes are plain
/// names, so a JSON array never collides with one.
fn promote_route(caller: &str) -> String {
    serde_json::json!(["session.promote", caller]).to_string()
}

impl Tx<'_> {
    #[cfg(unix)]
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
    pub(crate) fn request_answer(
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
    /// the newest [`KEPT_PER_ROUTE`] of the session's answers on `route` are kept.
    pub(crate) fn keep_request_answer(
        &self,
        route: &str,
        request_id: &str,
        answer: &Value,
        epoch: Option<&str>,
        plan: Option<&str>,
        now: u64,
    ) -> rusqlite::Result<()> {
        if route == crate::opencode2::endpoint::SURFACE {
            self.keep_run_request_facts(answer, now)?;
        } else if route == crate::opencode2::endpoint::PRE_USER {
            self.clear_final_request_fact()?;
        }
        self.tx.execute(
            "INSERT OR REPLACE INTO harness_runner_request_answers(session_ref,route,request_id,answer,restore_epoch,plan_identity,stored_at) VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![self.session_ref, route, request_id, answer.to_string(), epoch, plan, now as i64],
        )?;
        self.tx.execute(
            "DELETE FROM harness_runner_request_answers WHERE session_ref=?1 AND route=?2 AND request_id NOT IN (SELECT request_id FROM harness_runner_request_answers WHERE session_ref=?1 AND route=?2 ORDER BY stored_at DESC, request_id DESC LIMIT ?3)",
            params![self.session_ref, route, KEPT_PER_ROUTE],
        )?;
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
