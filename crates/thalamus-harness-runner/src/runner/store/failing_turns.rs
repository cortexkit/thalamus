//! The failed turns an agent's chat has had since its last completed one, kept with the
//! session's tally in [`super::refusal_health`] for `diagnostics.findings`.
//!
//! Only a run in the state `error` is a failed turn. A completed run clears the row. Every
//! other ending, and an error that says the person's account or money ran out
//! ([`person_limit`]), neither counts nor clears.
//!
//! Every ending is read from the stored run, never from the [`crate::routing::RunEnd`] the
//! write hands to routing: that one can carry the host's own error in place of the error the
//! run was stored with, so a tally built from it could change at the next start.
#[cfg(test)]
mod tests;

use super::*;
use std::collections::VecDeque;

/// How many of a row's newest turns are kept with their codes.
pub const KEPT: usize = 5;

/// How far before its newest completed run a chat's runs are still looked at. Runs mostly
/// end in the order they were made; one made earlier can end later when both were open.
const OVERLAP: i64 = 64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailedTurn {
    pub run_id: String,
    pub ended_at_ms: u64,
    /// The stored error's `provider_code` and `cause`, each only when it has the shape of a
    /// code ([`code`]).
    pub provider_code: Option<String>,
    pub cause: Option<String>,
    /// This module refused the turn's model step, so nothing was sent to the provider.
    pub never_sent: bool,
}

/// A run's place in its session's order of endings: when it ended, then its `seq`, which
/// decides between two endings in the same millisecond.
type Place = (u64, i64);

/// The row of failed turns at the end of one chat.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Row {
    count: u64,
    first_ended_at_ms: u64,
    /// The newest failed turns, oldest first, at most [`KEPT`].
    newest: VecDeque<FailedTurn>,
    /// The newest ending that counted or cleared.
    last: Option<Place>,
}

/// A chat whose two or more newest counted turns all failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailingChat {
    pub session_ref: String,
    pub agent: String,
    pub harness: String,
    /// How many turns failed in a row.
    pub count: u64,
    pub first_ended_at_ms: u64,
    /// At most [`KEPT`] of them, newest first. Never empty.
    pub newest: Vec<FailedTurn>,
}

enum Ending {
    Failed(FailedTurn),
    Completed,
    Neither,
}

impl Row {
    /// Whether the row is long enough to report.
    pub(super) fn failing(&self) -> bool {
        self.count >= 2
    }

    pub(super) fn chat(&self, session_ref: &str, agent: &str, harness: &str) -> FailingChat {
        FailingChat {
            session_ref: session_ref.to_owned(),
            agent: agent.to_owned(),
            harness: harness.to_owned(),
            count: self.count,
            first_ended_at_ms: self.first_ended_at_ms,
            newest: self.newest.iter().rev().cloned().collect(),
        }
    }

    /// Read the row from the session's stored runs: those since [`OVERLAP`] before its newest
    /// completed one. This runs for every agent's chat at each start, and a chat can have
    /// ten thousand runs.
    pub(super) fn load(conn: &rusqlite::Connection, session_ref: &str) -> rusqlite::Result<Self> {
        let from = conn
            .prepare_cached(
                "SELECT seq FROM harness_runner_run
                 WHERE session_ref=?1 AND json_extract(summary,'$.state')='completed'
                 ORDER BY seq DESC LIMIT 1",
            )?
            .query_row([session_ref], |row| row.get::<_, i64>(0))
            .optional()?
            .map_or(i64::MIN, |seq| seq.saturating_sub(OVERLAP));
        let completed: Option<(i64, i64)> = conn
            .prepare_cached(
                "SELECT COALESCE(CAST(json_extract(summary,'$.ended_at') AS INTEGER),0), seq FROM harness_runner_run
                 WHERE session_ref=?1 AND seq>=?2 AND json_extract(summary,'$.state')='completed'
                 ORDER BY 1 DESC, seq DESC LIMIT 1",
            )?
            .query_row(params![session_ref, from], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .optional()?;
        let mut row = Self {
            last: completed.map(|(at, seq)| (at.max(0) as u64, seq)),
            ..Self::default()
        };
        let (at, seq) = completed.unwrap_or((i64::MIN, i64::MIN));
        let mut query = conn.prepare_cached(
            "SELECT run_id, seq, 'error', COALESCE(CAST(json_extract(summary,'$.ended_at') AS INTEGER),0),
                    CAST(json_extract(summary,'$.error') AS TEXT)
             FROM harness_runner_run
             WHERE session_ref=?1 AND seq>=?4 AND json_extract(summary,'$.state')='error'
               AND (COALESCE(CAST(json_extract(summary,'$.ended_at') AS INTEGER),0), seq) > (?2, ?3)
             ORDER BY 4, seq",
        )?;
        for ending in query.query_map(params![session_ref, at, seq, from], ending)? {
            let (place, ending) = ending?;
            row.end(place, ending);
        }
        Ok(row)
    }

    /// Advance the row by the runs that just ended, in the order they were written. An
    /// ending that belongs before one already counted (a run whose recorded end is older)
    /// reads the row again, so the row is always what [`Self::load`] would answer.
    pub(super) fn advance<'a>(
        &mut self,
        conn: &rusqlite::Connection,
        session_ref: &str,
        runs: impl IntoIterator<Item = &'a str>,
    ) -> rusqlite::Result<()> {
        for run in runs {
            let (place, ending) = conn
                .prepare_cached(
                    "SELECT run_id, seq, COALESCE(json_extract(summary,'$.state'),''),
                            COALESCE(CAST(json_extract(summary,'$.ended_at') AS INTEGER),0),
                            CAST(json_extract(summary,'$.error') AS TEXT)
                     FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2",
                )?
                .query_row([session_ref, run], ending)?;
            if matches!(ending, Ending::Neither) {
                continue;
            }
            if self.last.is_some_and(|last| place < last) {
                *self = Self::load(conn, session_ref)?;
                return Ok(());
            }
            self.end(place, ending);
        }
        Ok(())
    }

    fn end(&mut self, place: Place, ending: Ending) {
        match ending {
            Ending::Neither => return,
            Ending::Completed => {
                self.count = 0;
                self.first_ended_at_ms = 0;
                self.newest.clear();
            }
            Ending::Failed(turn) => {
                if self.count == 0 {
                    self.first_ended_at_ms = turn.ended_at_ms;
                }
                self.count += 1;
                if self.newest.len() == KEPT {
                    self.newest.pop_front();
                }
                self.newest.push_back(turn);
            }
        }
        self.last = Some(place);
    }
}

/// One stored run: `run_id, seq, state, ended_at, error`. The casts in the queries keep a
/// member stored under another JSON type from failing the write that ends a run.
fn ending(row: &rusqlite::Row<'_>) -> rusqlite::Result<(Place, Ending)> {
    let ended_at_ms = row.get::<_, i64>(3)?.max(0) as u64;
    let place = (ended_at_ms, row.get(1)?);
    let ending = match row.get::<_, String>(2)?.as_str() {
        "completed" => Ending::Completed,
        "error" => {
            // A stored error that isn't an object names no code; the turn still failed.
            let error: Value = row
                .get::<_, Option<String>>(4)?
                .and_then(|text| decode(&text).ok())
                .unwrap_or(Value::Null);
            if person_limit(&error) {
                Ending::Neither
            } else {
                Ending::Failed(FailedTurn {
                    run_id: row.get(0)?,
                    ended_at_ms,
                    provider_code: code(&error["provider_code"]),
                    cause: code(&error["cause"]),
                    never_sent: error["provider_code"]
                        .as_str()
                        .is_some_and(super::super::steps::never_sent),
                })
            }
        }
        _ => Ending::Neither,
    };
    Ok((place, ending))
}

/// Whether a run's error says that a limit of the person's account or money ended the run.
/// The person sees that on the account and it lifts at its reset or when they pay, so it
/// isn't a chat that is stuck. The three ways a stored error says so:
///
/// - its `provider_code`: a usage limit, or spent billing under its current and legacy name;
/// - `spend_limit_reached`, the person's own spending limit. As routing's refusal it is in
///   `routing_code`, since the runner contract maps it to `account_selection_final`;
/// - the usage limit it names: `limit_window`, or the provider's `usage_limit_reached` in
///   `provider_detail_code`, which Claude Code reports under the plain `provider_error`.
///
/// A plain rate limit, a needed sign-in, full routing capacity and a router that gives no
/// account are not such limits.
fn person_limit(error: &Value) -> bool {
    use cortexkit_role_budget::SPEND_LIMIT_REACHED;
    use cortexkit_role_llm_runner::errors::provider_codes as codes;
    matches!(
        error["provider_code"].as_str(),
        Some(
            codes::ACCOUNT_LIMIT_EXHAUSTED
                | codes::BILLING_EXHAUSTED
                | codes::INSUFFICIENT_QUOTA
                | SPEND_LIMIT_REACHED
        )
    ) || error["routing_code"] == SPEND_LIMIT_REACHED
        || error["provider_detail_code"] == "usage_limit_reached"
        || error["limit_window"].is_string()
}

/// `value` when it has the shape of a code. Codes are open strings that a host can fill
/// with its own words, and those must not reach another agent's flow.
fn code(value: &Value) -> Option<String> {
    value
        .as_str()
        .filter(|code| {
            (1..=64).contains(&code.len())
                && code
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-.:".contains(&b))
        })
        .map(str::to_owned)
}
