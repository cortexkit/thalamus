//! The answers to plugin requests that carry a request id, kept per session, route and
//! request id, so a repeat of one request (a retry after a lost reply, or a duplicate in
//! flight) is answered with the answer the module gave, without running its route again
//! (design §3, "Request ids"; rule 7). Each answer is kept with the store's restore epoch
//! and the session's plan generation (its plan identity) at the time, and is answered
//! again only while both are unchanged: an answer from before a restore, or from an
//! earlier plan, is never replayed, and the request is computed again. Payloads are never
//! compared. Its own namespace, so a build without it still opens the store and never
//! reads it.
use super::*;

pub(crate) const NAMESPACE: &str = "runner_request_answers";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_request_answers (session_ref TEXT NOT NULL, route TEXT NOT NULL, request_id TEXT NOT NULL CHECK(length(request_id) BETWEEN 1 AND 128), answer TEXT NOT NULL, restore_epoch TEXT, plan_identity TEXT, stored_at INTEGER NOT NULL, PRIMARY KEY(session_ref,route,request_id)) WITHOUT ROWID;",
}];

/// How many answers are kept for each session and route, newest first: a request is
/// repeated only while its plugin waits for the reply, so only the latest few matter.
pub(crate) const KEPT_PER_ROUTE: u32 = 32;

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner request-answers schema ahead".into());
    }
    Ok(())
}

impl Tx<'_> {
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
