//! Process-local admission and the durable freeze share a single writer boundary.

use super::cuts;
use crate::{runner::Refusal, Error};
use cortexkit_role_llm_runner::{
    errors::SESSION_HELD_ELSEWHERE, session_retention::SessionHeldElsewhereDetail,
};
use cortexkit_store::SqliteStore;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard},
};

pub(crate) const CODE: &str = "session_moving";

#[derive(Clone, Debug)]
pub(crate) enum Frozen {
    Moving(String),
    Closed(SessionHeldElsewhereDetail),
}

impl Frozen {
    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::Moving(_) => CODE,
            Self::Closed(_) => SESSION_HELD_ELSEWHERE,
        }
    }
}

impl std::fmt::Display for Frozen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Moving(cut) => write!(f, "session is frozen for agent-data cut {cut}"),
            Self::Closed(detail) if detail.archive.is_some() => {
                write!(f, "session is held in an archive")
            }
            Self::Closed(_) => write!(f, "session lives on another computer"),
        }
    }
}

impl std::error::Error for Frozen {}

impl From<Frozen> for Refusal {
    fn from(frozen: Frozen) -> Self {
        match frozen {
            Frozen::Moving(cut) => Self::new(
                CODE,
                "This agent is being moved between computers or between harnesses. Try again when the move is complete.",
                Some(serde_json::json!({"cutId": cut})),
            ),
            Frozen::Closed(ref detail) => Self::new(
                frozen.code(),
                &frozen.to_string(),
                serde_json::to_value(detail).ok(),
            ),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Work {
    Write,
    Compaction,
    Tool,
}

#[derive(Clone, Default)]
pub(crate) struct Gate(Option<Arc<Mutex<State>>>);

#[derive(Default)]
struct State {
    frozen: BTreeMap<String, String>,
    holds: BTreeMap<String, String>,
    closed: BTreeMap<String, SessionHeldElsewhereDetail>,
    active: BTreeMap<Arc<str>, [usize; 3]>,
}

#[derive(Clone, Copy)]
pub(crate) enum Blocked {
    Frozen,
    Active(Work),
}

impl State {
    fn pending(&self, session: &str) -> Option<Work> {
        let counts = self.active.get(session)?;
        if counts[Work::Compaction as usize] > 0 {
            Some(Work::Compaction)
        } else if counts[Work::Tool as usize] > 0 {
            Some(Work::Tool)
        } else {
            Some(Work::Write)
        }
    }

    fn blocked(&self, session: &str, same_cut: Option<&str>) -> Option<Blocked> {
        if self.closed.contains_key(session)
            || self
                .frozen
                .get(session)
                .or_else(|| self.holds.get(session))
                .is_some_and(|cut| Some(cut.as_str()) != same_cut)
        {
            Some(Blocked::Frozen)
        } else {
            self.pending(session).map(Blocked::Active)
        }
    }

    fn check(&self, session: &str) -> Result<(), Frozen> {
        if let Some(detail) = self.closed.get(session) {
            Err(Frozen::Closed(detail.clone()))
        } else if let Some(cut) = self.frozen.get(session) {
            Err(Frozen::Moving(cut.clone()))
        } else {
            Ok(())
        }
    }

    fn check_intake(&self, session: &str) -> Result<(), Frozen> {
        self.check(session)?;
        match self.holds.get(session) {
            Some(cut) => Err(Frozen::Moving(cut.clone())),
            None => Ok(()),
        }
    }
}

impl Gate {
    pub(crate) fn load(store: &SqliteStore) -> Result<Self, Error> {
        let frozen = cuts::active_freezes(store)?;
        let holds = store.with_read(crate::runner::harness_move::active_holds)?;
        Ok(Self(Some(Arc::new(Mutex::new(State {
            frozen,
            holds,
            closed: cuts::closed_targets(store)?,
            active: Default::default(),
        })))))
    }

    fn lock(&self) -> Option<MutexGuard<'_, State>> {
        self.0
            .as_ref()
            .map(|state| state.lock().unwrap_or_else(|p| p.into_inner()))
    }

    pub(crate) fn has_freezes(&self) -> bool {
        self.lock().is_some_and(|state| !state.frozen.is_empty())
    }

    pub(crate) fn enabled(&self) -> bool {
        self.0.is_some()
    }

    pub(crate) fn closed(&self, session: &str) -> bool {
        self.lock()
            .is_some_and(|state| state.closed.contains_key(session))
    }

    pub(super) fn close<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a str>,
        detail: SessionHeldElsewhereDetail,
    ) {
        if let Some(mut state) = self.lock() {
            for key in keys {
                state.closed.insert(key.to_owned(), detail.clone());
            }
        }
    }

    pub(crate) fn blocked(&self, session: &str, same_cut: Option<&str>) -> Option<Blocked> {
        self.lock()?.blocked(session, same_cut)
    }

    /// Runner writes check this inside the store's writer, which also serializes freezes.
    pub(crate) fn check(&self, session: &str) -> Result<(), Frozen> {
        match self.lock() {
            Some(state) => state.check(session),
            None => Ok(()),
        }
    }

    /// A hold closes intake, but does not stop work already accepted by the runner.
    pub(crate) fn check_intake(&self, session: &str) -> Result<(), Frozen> {
        match self.lock() {
            Some(state) => state.check_intake(session),
            None => Ok(()),
        }
    }

    pub(crate) fn hold(&self, cut: &str, session: &str) -> Result<Reservation, Frozen> {
        let mut state = self
            .lock()
            .expect("only a move-enabled runner can hold intake");
        state.check_intake(session)?;
        state.holds.insert(session.to_owned(), cut.to_owned());
        Ok(Reservation {
            gate: self.clone(),
            added: vec![session.to_owned()],
            cut: cut.to_owned(),
            hold: true,
        })
    }

    /// An operation that can write outside a store transaction (for example, launch a
    /// harness run) remains visible to prepare across its awaits.
    pub(crate) fn enter(&self, session: &str, work: Work) -> Result<Activity, Frozen> {
        self.enter_work(session, work, false)
    }

    pub(crate) fn enter_intake(&self, session: &str, work: Work) -> Result<Activity, Frozen> {
        self.enter_work(session, work, true)
    }

    fn enter_work(&self, session: &str, work: Work, intake: bool) -> Result<Activity, Frozen> {
        let Some(state) = self.0.as_ref() else {
            return Ok(Activity(None));
        };
        let key: Arc<str> = session.into();
        let mut state = state.lock().unwrap_or_else(|p| p.into_inner());
        if intake {
            state.check_intake(session)?;
        } else {
            state.check(session)?;
        }
        state.active.entry(key.clone()).or_default()[work as usize] += 1;
        Ok(Activity(Some((self.clone(), key, work))))
    }

    /// Called only from the fenced writer, after checking durable busy state. Checking
    /// the in-memory activity counts and closing admission must be one critical section.
    pub(crate) fn reserve(
        &self,
        cut: &str,
        sessions: &[&str],
    ) -> Result<Reservation, Vec<(usize, Blocked)>> {
        let mut state = self
            .lock()
            .expect("only a move-enabled runner can reserve a freeze");
        let blocked: Vec<_> = sessions
            .iter()
            .enumerate()
            .filter_map(|(i, session)| state.blocked(session, Some(cut)).map(|reason| (i, reason)))
            .collect();
        if !blocked.is_empty() {
            return Err(blocked);
        }
        let mut added = Vec::new();
        for &session in sessions {
            if !state.frozen.contains_key(session) {
                state.frozen.insert(session.to_owned(), cut.to_owned());
                added.push(session.to_owned());
            }
        }
        Ok(Reservation {
            gate: self.clone(),
            added,
            cut: cut.to_owned(),
            hold: false,
        })
    }

    pub(crate) fn thaw<'a>(&self, cut: &str, sessions: impl IntoIterator<Item = &'a str>) {
        if let Some(mut state) = self.lock() {
            for session in sessions {
                if state.frozen.get(session).is_some_and(|owner| owner == cut) {
                    state.frozen.remove(session);
                    state.closed.remove(session);
                }
            }
        }
    }

    pub(crate) fn lift_hold(&self, cut: &str, session: &str) {
        if let Some(mut state) = self.lock() {
            if state.holds.get(session).is_some_and(|owner| owner == cut) {
                state.holds.remove(session);
            }
        }
    }
}

pub(crate) struct Activity(Option<(Gate, Arc<str>, Work)>);

impl Drop for Activity {
    fn drop(&mut self) {
        let Some((gate, session, work)) = &self.0 else {
            return;
        };
        let mut state = gate.lock().expect("entered move gate");
        let counts = state.active.get_mut(session).expect("entered move gate");
        counts[*work as usize] -= 1;
        if *counts == [0; 3] {
            state.active.remove(session);
        }
    }
}

/// A provisional freeze rolls back on a failed transaction, but must not reopen a
/// session whose freeze was already durable before the retry.
pub(crate) struct Reservation {
    gate: Gate,
    added: Vec<String>,
    cut: String,
    hold: bool,
}

impl Reservation {
    pub(crate) fn committed(mut self) {
        self.added.clear();
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.hold {
            for session in &self.added {
                self.gate.lift_hold(&self.cut, session);
            }
        } else if !self.added.is_empty() {
            self.gate
                .thaw(&self.cut, self.added.iter().map(String::as_str));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gate_check_and_activity_cost() {
        use std::{hint::black_box, time::Instant};

        if std::env::var_os("THALAMUS_MEASURE_MOVE_GATE").is_none() {
            return;
        }
        let enabled = Gate(Some(Arc::new(Mutex::new(State::default()))));
        let disabled = Gate::default();
        let key = "a0f4e704988dc2e82b6c3e2476ae9b7c";
        const ITERATIONS: u32 = 200_000;
        for (name, gate) in [("enabled", enabled), ("disabled", disabled)] {
            let gate = black_box(gate);
            let start = Instant::now();
            for _ in 0..ITERATIONS {
                black_box(gate.check(black_box(key))).unwrap();
            }
            let check = start.elapsed().as_nanos() / u128::from(ITERATIONS);
            let start = Instant::now();
            for _ in 0..ITERATIONS {
                drop(black_box(gate.enter(black_box(key), Work::Write).unwrap()));
            }
            let activity = start.elapsed().as_nanos() / u128::from(ITERATIONS);
            eprintln!("{name} gate: {ITERATIONS} calls each; check {check} ns, enter+drop {activity} ns per call (mean)");
        }
    }
}
