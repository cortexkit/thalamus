use super::*;
use crate::management::SessionScope;
use crate::runner::restart::Restart;

/// How long a withdrawal is tried when nobody answers. An approval that old has expired.
const GIVE_UP_MS: u64 = 30 * 24 * 60 * 60 * 1000;
const MAX_BACKOFF_MS: u64 = 300_000;

pub struct Withdrawal {
    pub owner: String,
    pub request_id: String,
    pub scope: Option<SessionScope>,
    pub due_ms: u64,
    owed: i64,
    backoff_ms: u64,
}

impl Tx<'_> {
    /// Called with the write that ends a run, while the row still has the pause that this
    /// write replaces. A pause kept for the way back from a newly picked model counts, too.
    pub(super) fn owe_terminal_card_withdrawal(
        &self,
        run_id: &str,
        run: &Value,
    ) -> rusqlite::Result<()> {
        let pauses: Option<(Option<String>, Option<String>)> = self
            .tx
            .prepare_cached(
                "SELECT json_extract(summary,'$.restart'),
                        json_extract(summary,'$.model_change.stage.previous_restart')
                 FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2",
            )?
            .query_row(params![self.session_ref, run_id], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .optional()?;
        let Some((current, previous)) = pauses else {
            return Ok(());
        };
        for pause in [current, previous].into_iter().flatten() {
            let pause: Restart = decode(&pause)?;
            let Some((owner, request_id)) = pause.open_card() else {
                continue;
            };
            let scope: Option<SessionScope> = serde_json::from_value(run["scope"].clone())
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            self.owe_card_withdrawal(owner, request_id, scope.as_ref())?;
        }
        Ok(())
    }

    /// Take the approval filed under `request_id` back. Owing it again starts anew, also while
    /// an earlier attempt is on its way: the question may have been asked again since.
    pub(in crate::runner) fn owe_card_withdrawal(
        &self,
        owner: &str,
        request_id: &str,
        scope: Option<&SessionScope>,
    ) -> rusqlite::Result<()> {
        let scope = scope.map(encode).transpose()?;
        self.tx.execute(
            "INSERT INTO harness_runner_card_withdrawal(owner, request_id, scope)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(owner, request_id) DO UPDATE SET scope=excluded.scope, owed=owed+1,
                 due_ms=excluded.due_ms, backoff_ms=excluded.backoff_ms, give_up_ms=NULL",
            params![owner, request_id, scope],
        )?;
        self.budget_release_added.set(true);
        Ok(())
    }
}

impl Store {
    pub fn next_card_withdrawal(&self) -> Result<Option<Withdrawal>, Error> {
        Ok(self.db.with_read(|conn| {
            conn.query_row(
                "SELECT owner, request_id, scope, due_ms, backoff_ms, owed
                 FROM harness_runner_card_withdrawal ORDER BY due_ms, owner, request_id LIMIT 1",
                [],
                |row| {
                    let scope: Option<String> = row.get(2)?;
                    Ok(Withdrawal {
                        owner: row.get(0)?,
                        request_id: row.get(1)?,
                        scope: scope.as_deref().map(decode).transpose()?,
                        due_ms: read_u64(row, 3)?,
                        backoff_ms: read_u64(row, 4)?,
                        owed: row.get(5)?,
                    })
                },
            )
            .optional()
        })?)
    }

    pub(in crate::runner) fn settle_card_withdrawal(
        &self,
        work: &Withdrawal,
        answered: bool,
        now_ms: u64,
    ) -> Result<(), Error> {
        let ms = |ms: u64| i64::try_from(ms).unwrap_or(i64::MAX);
        Ok(self.db.with_conn_fenced(|tx| {
            let settled = tx.execute(
                "DELETE FROM harness_runner_card_withdrawal
                 WHERE owner=?1 AND request_id=?2 AND owed=?3 AND (?4 OR give_up_ms<=?5)",
                params![work.owner, work.request_id, work.owed, answered, ms(now_ms)],
            )?;
            if settled == 0 && !answered {
                tx.execute(
                    "UPDATE harness_runner_card_withdrawal
                     SET due_ms=?4, backoff_ms=?5, give_up_ms=COALESCE(give_up_ms, ?6)
                     WHERE owner=?1 AND request_id=?2 AND owed=?3",
                    params![
                        work.owner,
                        work.request_id,
                        work.owed,
                        ms(now_ms.saturating_add(work.backoff_ms)),
                        ms((work.backoff_ms * 2).min(MAX_BACKOFF_MS)),
                        ms(now_ms.saturating_add(GIVE_UP_MS)),
                    ],
                )?;
            }
            Ok(())
        })?)
    }
}
