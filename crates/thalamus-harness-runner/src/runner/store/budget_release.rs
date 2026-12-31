use super::*;
use crate::{
    management::SessionScope,
    routing::{PlacedHold, LEGACY_BUDGET_OWNER},
};

pub struct Release {
    pub hold_id: String,
    pub owner: String,
    pub scope: Option<SessionScope>,
    /// The run that this was the last hold of, once that run is over for good.
    pub ended_run_id: Option<String>,
    /// No request went to a provider under this hold.
    pub nothing_sent: bool,
    pub expires_at_ms: u64,
    pub due_ms: u64,
    backoff_ms: u64,
}

impl Tx<'_> {
    pub(super) fn owe_terminal_budget_release(
        &self,
        run_id: &str,
        run: &Value,
    ) -> rusqlite::Result<()> {
        let parse_error = |error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
        if let Some(search) = run["spend_checks"]
            .get("other_key")
            .filter(|search| !search.is_null())
        {
            let search: super::super::spend_check::other_key::Step =
                serde_json::from_value(search.clone()).map_err(parse_error)?;
            let scope: Option<SessionScope> =
                serde_json::from_value(run["scope"].clone()).map_err(parse_error)?;
            if search.holds_candidate() {
                self.routing_release_added.set(true);
                search.release_candidate(self, run_id, scope.as_ref(), crate::now().0)?;
            }
        }
        if let Some(change) = run.get("model_change").filter(|change| !change.is_null()) {
            let change: super::super::model_change::OpenChange =
                serde_json::from_value(change.clone()).map_err(parse_error)?;
            if let Some(hold) = change.inactive_hold() {
                let active: Option<PlacedHold> =
                    serde_json::from_value(run["budget_hold"].clone()).map_err(parse_error)?;
                if !active
                    .as_ref()
                    .is_some_and(|active| active.same_reservation(hold))
                {
                    let scope: Option<SessionScope> =
                        serde_json::from_value(run["scope"].clone()).map_err(parse_error)?;
                    self.owe_budget_release(hold, scope.as_ref())?;
                }
            }
        }
        let Some(hold) = run.get("budget_hold").filter(|hold| !hold.is_null()) else {
            return Ok(());
        };
        // Routing refused because this hold was placed for another sign-in or cost. Whoever it
        // was placed for may be using it.
        if run["error"]["cause"] == crate::routing::SPENDING_PLACEMENT_CHANGED {
            return Ok(());
        }
        if run["lineage"]
            .as_str()
            .map(|lineage| self.last_step_stopped_after_reply(lineage, run_id))
            .transpose()?
            .unwrap_or(false)
        {
            return Ok(());
        }
        let hold: PlacedHold = serde_json::from_value(hold.clone()).map_err(parse_error)?;
        let scope: Option<SessionScope> =
            serde_json::from_value(run["scope"].clone()).map_err(parse_error)?;
        let nothing_sent = run["spend_checks"]["unsent_on"] == hold.hold_id;
        self.owe_last_release(&hold, scope.as_ref(), run_id, nothing_sent)
    }

    /// Give back the last hold of a run that is over for good, and say so: an approval that
    /// covers the run ends with it. A run that gives none back, because its last step could
    /// still be billed, says nothing; the budget owner reads its end in the turn events.
    pub(in crate::runner) fn owe_ended_budget_release(
        &self,
        hold: &PlacedHold,
        scope: Option<&SessionScope>,
        run_id: &str,
    ) -> rusqlite::Result<()> {
        self.owe_last_release(hold, scope, run_id, false)
    }

    fn owe_last_release(
        &self,
        hold: &PlacedHold,
        scope: Option<&SessionScope>,
        run_id: &str,
        nothing_sent: bool,
    ) -> rusqlite::Result<()> {
        self.owe_release(hold, scope, nothing_sent)?;
        self.tx.execute(
            "UPDATE harness_runner_budget_release SET ended_run_id=?2
             WHERE hold_id=?1 AND COALESCE(owner, ?4)=?3",
            params![hold.hold_id, run_id, hold.owner(), LEGACY_BUDGET_OWNER],
        )?;
        Ok(())
    }

    /// Give a hold back while its run goes on, or when it was never the run's own.
    pub(in crate::runner) fn owe_budget_release(
        &self,
        hold: &PlacedHold,
        scope: Option<&SessionScope>,
    ) -> rusqlite::Result<()> {
        self.owe_release(hold, scope, false)
    }

    /// Give back a hold that no step was ever let through on. Its owner otherwise counts it for a
    /// while longer, because a request under it could still be billed. A person who stops a
    /// message and asks again would then have less room under the limit than there is.
    pub(in crate::runner) fn owe_unused_budget_release(
        &self,
        hold: &PlacedHold,
        scope: Option<&SessionScope>,
    ) -> rusqlite::Result<()> {
        self.owe_release(hold, scope, true)
    }

    fn owe_release(
        &self,
        hold: &PlacedHold,
        scope: Option<&SessionScope>,
        nothing_sent: bool,
    ) -> rusqlite::Result<()> {
        let scope = scope.map(encode).transpose()?;
        let inserted = self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_budget_release(
                 hold_id, scope, expires_at_ms, owner, nothing_sent)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                hold.hold_id,
                scope,
                sqlite_ms(hold.expires_at_ms),
                hold.owner,
                nothing_sent.then_some(true)
            ],
        )?;
        if inserted != 0 {
            self.budget_release_added.set(true);
        } else if !nothing_sent {
            // This release can't say that nothing was sent, and the one that was already owed may
            // not have known of the request.
            self.tx.execute(
                "UPDATE harness_runner_budget_release SET nothing_sent=NULL WHERE hold_id=?1",
                [&hold.hold_id],
            )?;
        }
        Ok(())
    }
}

impl Store {
    pub fn next_budget_release(&self) -> Result<Option<Release>, Error> {
        Ok(self.db.with_read(|conn| {
            conn.query_row(
                "SELECT hold_id, scope, expires_at_ms, due_ms, backoff_ms, ended_run_id,
                        COALESCE(owner, ?1), COALESCE(nothing_sent, 0)
                 FROM harness_runner_budget_release ORDER BY due_ms, hold_id LIMIT 1",
                [LEGACY_BUDGET_OWNER],
                |row| {
                    let scope: Option<String> = row.get(1)?;
                    Ok(Release {
                        hold_id: row.get(0)?,
                        scope: scope.as_deref().map(decode).transpose()?,
                        expires_at_ms: read_u64(row, 2)?,
                        due_ms: read_u64(row, 3)?,
                        backoff_ms: read_u64(row, 4)?,
                        ended_run_id: row.get(5)?,
                        owner: row.get(6)?,
                        nothing_sent: row.get(7)?,
                    })
                },
            )
            .optional()
        })?)
    }

    pub(in crate::runner) fn settle_budget_release(
        &self,
        work: &Release,
        answered: bool,
        now_ms: u64,
    ) -> Result<(), Error> {
        Ok(self.db.with_conn_fenced(|tx| {
            if answered || now_ms >= work.expires_at_ms {
                tx.execute(
                    "DELETE FROM harness_runner_budget_release
                     WHERE hold_id=?1 AND COALESCE(owner, ?3)=?2",
                    params![work.hold_id, work.owner, LEGACY_BUDGET_OWNER],
                )?;
            } else {
                let due = now_ms
                    .saturating_add(work.backoff_ms)
                    .min(work.expires_at_ms);
                let backoff = (work.backoff_ms * 2).min(300_000);
                tx.execute(
                    "UPDATE harness_runner_budget_release SET due_ms=?2, backoff_ms=?3
                     WHERE hold_id=?1 AND COALESCE(owner, ?5)=?4",
                    params![
                        work.hold_id,
                        sqlite_ms(due),
                        sqlite_ms(backoff),
                        work.owner,
                        LEGACY_BUDGET_OWNER
                    ],
                )?;
            }
            Ok(())
        })?)
    }
}

fn sqlite_ms(ms: u64) -> i64 {
    i64::try_from(ms).unwrap_or(i64::MAX)
}
