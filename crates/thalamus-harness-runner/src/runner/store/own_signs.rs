//! From which message on a chat's replies keep their own section signs
//! ([`crate::neutral::reply_text`]).
//!
//! Every reply that was shown or sent keeps the form it had, so a chat takes the newer rule with
//! the first request after which nothing older can still arrive: the replies up to the newest
//! stored message stay as they are, and the next one is written under the newer rule.

use super::{params, Error, Store, Tx};
use crate::sqlite_integer::sql_i64;

impl Store {
    /// Whether the version that an undo would go back to can read such replies (`own_signs.sql`).
    fn may_keep_own_signs(&self) -> Result<bool, Error> {
        if let Some(allowed) = self.own_signs.get() {
            return Ok(*allowed);
        }
        let allowed = self.db.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_own_signs)",
                [],
                |row| row.get(0),
            )
        })?;
        Ok(*self.own_signs.get_or_init(|| allowed))
    }

    /// Let the replies after the newest message of `lineage` keep their own section signs, when
    /// this store may hold such replies. Answers the number of that message.
    pub(in crate::runner) fn begin_own_signs(
        &self,
        session_ref: &str,
        lineage: &str,
    ) -> Result<Option<u64>, Error> {
        if !self.may_keep_own_signs()? {
            return Ok(None);
        }
        let newest = self.write(session_ref, |tx| tx.begin_own_signs(lineage))?;
        // Its readers keep the rule beside the bodies they read.
        self.content.forget_replies(session_ref);
        Ok(newest)
    }
}

impl Tx<'_> {
    fn begin_own_signs(&self, lineage: &str) -> rusqlite::Result<Option<u64>> {
        let Some(session) = self.session::<crate::runner::SessionRecord>()? else {
            return Ok(None);
        };
        if session.lineage != lineage || session.signs_after.is_some() {
            return Ok(session.signs_after.filter(|_| session.lineage == lineage));
        }
        let newest: u64 = self
            .tx
            .prepare_cached(
                "SELECT COALESCE(MAX(ordinal),0) FROM harness_runner_entry
                 WHERE session_ref=?1 AND lineage=?2",
            )?
            .query_row(params![self.session_ref, lineage], |row| {
                crate::sqlite_integer::read_u64(row, 0)
            })?;
        self.change_session_record(
            self.session_ref,
            "UPDATE harness_runner_session SET record=json_set(record,'$.signs_after',?2)
             WHERE session_ref=?1",
            &[&sql_i64(newest)?],
        )?;
        Ok(Some(newest))
    }
}

#[cfg(test)]
mod tests;
