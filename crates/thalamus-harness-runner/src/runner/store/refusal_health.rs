//! A committed, in-memory index of sessions unable to take a model step.
use super::*;
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub(super) struct Session {
    harness: String,
    native: String,
    reason: Option<String>,
    streak: u8,
}

impl Session {
    fn end(&mut self, state: &str, error: &Value) {
        match super::super::StepRefusal::ending_reason(state, error) {
            Some(reason) => {
                self.streak = if self.reason.as_deref() == Some(reason) {
                    (self.streak + 1).min(3)
                } else {
                    1
                };
                self.reason = Some(reason.to_owned());
            }
            None => {
                self.streak = 0;
                self.reason = None;
            }
        }
    }

    fn blocked_reason(&self) -> Option<&str> {
        (self.streak == 3)
            .then_some(self.reason.as_deref())
            .flatten()
    }
}

#[derive(Default)]
pub(super) struct Index {
    sessions: BTreeMap<String, Session>,
    reasons: BTreeMap<String, usize>,
    blocked: usize,
}

impl Index {
    pub(super) fn load(db: &SqliteStore) -> Result<Self, Error> {
        Ok(db.with_read(|conn| {
            let mut index = Self::default();
            let mut query = conn.prepare("SELECT session_ref FROM harness_runner_session s WHERE EXISTS(SELECT 1 FROM harness_runner_run r WHERE r.session_ref=s.session_ref)")?;
            let references = query.query_map([], |row| row.get::<_, String>(0))?;
            for reference in references {
                let reference = reference?;
                if let Some(next) = index.next_or_none(conn, &reference, &[]) {
                    index.insert(&reference, next);
                }
            }
            Ok(index)
        })?)
    }

    /// The session's next tally, as [`Self::next`] works it out, or `None` when that
    /// fails. This runs inside the store write that ended a run, and when the store
    /// opens: a health count must never be what fails either. A session whose tally
    /// can't be worked out leaves the count, with one line in the log.
    pub(super) fn next_or_none(
        &self,
        conn: &rusqlite::Connection,
        reference: &str,
        endings: &[&crate::routing::RunEnd],
    ) -> Option<Session> {
        self.next(conn, reference, endings).unwrap_or_else(|error| {
            tracing::warn!(target: "runner", session = reference, %error,
                "the count of sessions that cannot take a model step leaves this session out: its endings could not be read");
            None
        })
    }

    // Only startup or a newly live session needs to read old endings. Normal writes
    // advance the small tally in commit order, not the order runs were created in.
    // Two fields are read with a fallback. A session record that names no harness is
    // tallied under the harness `unknown`, which only its log line shows. A stored
    // error that is not JSON counts as an ending that was no refusal.
    fn next(
        &self,
        conn: &rusqlite::Connection,
        reference: &str,
        endings: &[&crate::routing::RunEnd],
    ) -> rusqlite::Result<Option<Session>> {
        let identity = conn.query_row(
            &format!("SELECT COALESCE(json_extract(s.record,'$.harness'),'unknown'), COALESCE(json_extract(s.record,'$.host.native_id'),json_extract(s.record,'$.host.id'),'unknown') FROM harness_runner_session s WHERE s.session_ref=?1 AND json_valid(s.record) AND {} AND json_extract(s.record,'$.ended_reason') IS NULL AND NOT EXISTS(SELECT 1 FROM harness_runner_tombstone t WHERE t.session_ref=s.session_ref AND t.lineage=json_extract(s.record,'$.lineage'))", dead_lines::LIVE),
            [reference],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        ).optional()?;
        let Some((harness, native)) = identity else {
            return Ok(None);
        };
        if let Some(previous) = self.sessions.get(reference) {
            let mut next = previous.clone();
            next.harness = harness;
            next.native = native;
            for ending in endings {
                next.end(&ending.state, ending.error.as_ref().unwrap_or(&Value::Null));
            }
            return Ok(Some(next));
        }
        // End timestamps reconstruct commit order after restart. If two endings share
        // a millisecond, the later-created run wins the tie; no extra stored clock is needed.
        let mut query = conn.prepare_cached("SELECT json_extract(summary,'$.state'),json_extract(summary,'$.error') FROM harness_runner_run WHERE session_ref=?1 AND json_extract(summary,'$.state') NOT IN ('pending','active') ORDER BY COALESCE(json_extract(summary,'$.ended_at'),0) DESC,seq DESC LIMIT 3")?;
        let endings = query.query_map([reference], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        })?;
        let mut recent = Vec::new();
        for ending in endings {
            let (state, error) = ending?;
            let error: Value = error
                .as_deref()
                .and_then(|text| decode(text).ok())
                .unwrap_or(Value::Null);
            recent.push((state, error));
        }
        // Three identical refusals distinguish a stuck session from a transient failure.
        let mut next = Session {
            harness,
            native,
            reason: None,
            streak: 0,
        };
        for (state, error) in recent.into_iter().rev() {
            next.end(&state, &error);
        }
        Ok(Some(next))
    }

    fn insert(&mut self, reference: &str, next: Session) {
        if let Some(reason) = next.blocked_reason() {
            *self.reasons.entry(reason.to_owned()).or_default() += 1;
            self.blocked += 1;
        }
        self.sessions.insert(reference.to_owned(), next);
    }

    pub(super) fn update(&mut self, reference: &str, next: Option<Session>) {
        if self
            .sessions
            .get(reference)
            .and_then(Session::blocked_reason)
            != next.as_ref().and_then(Session::blocked_reason)
        {
            if let Some(old) = self
                .sessions
                .get(reference)
                .filter(|old| old.blocked_reason().is_some())
            {
                tracing::info!(target: "runner", session = reference, host_session = %old.native,
                    harness = %old.harness, reason = old.blocked_reason().unwrap(),
                    "session no longer repeatedly blocked before a model step");
            }
            if let Some(next) = next.as_ref().filter(|next| next.blocked_reason().is_some()) {
                tracing::warn!(target: "runner", session = reference, host_session = %next.native,
                    harness = %next.harness, reason = next.blocked_reason().unwrap(),
                    "session cannot take a model step");
            }
        }
        if let Some(old) = self.sessions.remove(reference) {
            if let Some(reason) = old.blocked_reason() {
                self.blocked -= 1;
                let count = self.reasons.get_mut(reason).expect("indexed reason");
                *count -= 1;
                if *count == 0 {
                    self.reasons.remove(reason);
                }
            }
        }
        if let Some(next) = next {
            self.insert(reference, next);
        }
    }

    pub(super) fn snapshot(&self) -> (usize, Option<String>) {
        let count = self.blocked;
        // BTreeMap order makes a tie deterministic without walking the sessions.
        let common = self
            .reasons
            .iter()
            .max_by(|(a, ac), (b, bc)| ac.cmp(bc).then_with(|| b.cmp(a)));
        let reason = common
            .map(|(reason, _)| format!("{count} sessions cannot take a model step ({reason})"));
        (count, reason)
    }
}

impl super::super::Runner {
    pub(crate) fn refusing_steps_health(&self) -> (usize, Option<String>) {
        self.store
            .refusal_health
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .snapshot()
    }
}

#[cfg(test)]
mod tests;
