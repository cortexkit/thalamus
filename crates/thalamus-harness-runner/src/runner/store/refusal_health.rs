//! A committed, in-memory index of sessions unable to take a model step, and of agents'
//! chats whose turns keep failing ([`failing_turns`]).
use super::failing_turns::{FailingChat, Row};
use super::*;
use std::collections::{BTreeMap, BTreeSet};

/// An agent's own chat, with its failed turns. A chat of a worker or of no agent has none.
#[derive(Clone, Debug)]
pub struct AgentChat {
    agent: String,
    turns: Row,
}

#[derive(Clone, Debug, Default)]
pub struct Session {
    pub harness: String,
    pub native: String,
    pub reason: Option<String>,
    pub streak: u8,
    pub chat: Option<AgentChat>,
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

    fn failing(&self) -> bool {
        self.chat.as_ref().is_some_and(|chat| chat.turns.failing())
    }

    fn blocked_reason(&self) -> Option<&str> {
        (self.streak == 3)
            .then_some(self.reason.as_deref())
            .flatten()
    }
}

#[derive(Default)]
pub struct Index {
    sessions: BTreeMap<String, Session>,
    reasons: BTreeMap<String, usize>,
    blocked: usize,
    /// The sessions whose turns keep failing, so that a question reads only those.
    failing: BTreeSet<String>,
}

impl Index {
    pub(super) fn load(db: &SqliteStore) -> Result<Self, Error> {
        Ok(db.with_read(|conn| {
            let mut index = Self::default();
            let mut query = conn.prepare("SELECT session_ref FROM harness_runner_session s WHERE EXISTS(SELECT 1 FROM harness_runner_run r WHERE r.session_ref=s.session_ref)")?;
            let references = query.query_map([], |row| row.get::<_, String>(0))?;
            for reference in references {
                let reference = reference?;
                if let Some(next) = index.next_or_none(conn, &reference, &[], false) {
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
    ///
    /// `endings` names each run that just ended. `reread` says that the chat's failed turns
    /// can't be advanced from them, because an ended run's outcome or whose chat it is
    /// changed.
    pub(super) fn next_or_none(
        &self,
        conn: &rusqlite::Connection,
        reference: &str,
        endings: &[(&str, &crate::routing::RunEnd)],
        reread: bool,
    ) -> Option<Session> {
        self.next(conn, reference, endings, reread).unwrap_or_else(|error| {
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
        endings: &[(&str, &crate::routing::RunEnd)],
        reread: bool,
    ) -> rusqlite::Result<Option<Session>> {
        let identity = conn.query_row(
            &format!("SELECT COALESCE(json_extract(s.record,'$.harness'),'unknown'), COALESCE(json_extract(s.record,'$.host.native_id'),json_extract(s.record,'$.host.id'),'unknown'), CASE WHEN json_type(s.record,'$.head_scope')='true' AND json_type(s.record,'$.launch.agent')='text' THEN json_extract(s.record,'$.launch.agent') END, COALESCE(json_extract(s.record,'$.session'),'') FROM harness_runner_session s WHERE s.session_ref=?1 AND json_valid(s.record) AND {} AND json_extract(s.record,'$.ended_reason') IS NULL AND NOT EXISTS(SELECT 1 FROM harness_runner_tombstone t WHERE t.session_ref=s.session_ref AND t.lineage=json_extract(s.record,'$.lineage'))", dead_lines::LIVE),
            [reference],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<String>>(2)?, row.get::<_, String>(3)?)),
        ).optional()?;
        let Some((harness, native, agent, session)) = identity else {
            return Ok(None);
        };
        // A worker's scope can name the agent it works for, so the agent alone doesn't make
        // the chat that agent's own: its scope must be a head's. A fork is no chat either.
        let agent = agent.filter(|agent| {
            !agent.is_empty()
                && !crate::runner::fork::pi::is_fork_session(&session)
                && !crate::runner::fork::claude_code::is_fork_session(&session)
        });
        let chat = match agent {
            None => None,
            Some(agent) => {
                let known = self
                    .sessions
                    .get(reference)
                    .and_then(|session| session.chat.as_ref())
                    .filter(|_| !reread);
                let turns = match known {
                    Some(chat) => {
                        let mut turns = chat.turns.clone();
                        turns.advance(conn, reference, endings.iter().map(|(run, _)| *run))?;
                        turns
                    }
                    None => Row::load(conn, reference)?,
                };
                Some(AgentChat { agent, turns })
            }
        };
        if let Some(previous) = self.sessions.get(reference) {
            let mut next = previous.clone();
            next.harness = harness;
            next.native = native;
            next.chat = chat;
            for (_, ending) in endings {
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
            chat,
        };
        for (state, error) in recent.into_iter().rev() {
            next.end(&state, &error);
        }
        Ok(Some(next))
    }

    pub fn insert(&mut self, reference: &str, next: Session) {
        if let Some(reason) = next.blocked_reason() {
            *self.reasons.entry(reason.to_owned()).or_default() += 1;
            self.blocked += 1;
        }
        if next.failing() {
            self.failing.insert(reference.to_owned());
        }
        self.sessions.insert(reference.to_owned(), next);
    }

    pub fn update(&mut self, reference: &str, next: Option<Session>) {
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
        self.failing.remove(reference);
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

    pub fn snapshot(&self) -> (usize, Option<String>) {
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

    /// The agents' chats whose two or more newest counted turns all failed.
    fn failing_chats(&self) -> Vec<FailingChat> {
        self.failing
            .iter()
            .filter_map(|reference| {
                let session = self.sessions.get(reference)?;
                let chat = session.chat.as_ref()?;
                Some(chat.turns.chat(reference, &chat.agent, &session.harness))
            })
            .collect()
    }
}

impl super::super::Runner {
    pub fn refusing_steps_health(&self) -> (usize, Option<String>) {
        self.store
            .refusal_health
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .snapshot()
    }

    /// The agents' chats that are stuck: each one's two or more newest counted turns failed.
    /// Answered from memory; no run is read.
    pub fn failing_chats(&self) -> Vec<FailingChat> {
        self.store
            .refusal_health
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .failing_chats()
    }
}
