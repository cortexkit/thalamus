//! Process-local admission and the durable freeze share a single writer boundary.

use super::cuts;
use crate::{runner::Refusal, Error};
use cortexkit_store::SqliteStore;
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard},
};

pub(crate) const CODE: &str = "session_moving";

#[derive(Debug)]
pub(crate) struct Frozen(pub String);

impl std::fmt::Display for Frozen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "session is frozen for agent-data cut {}", self.0)
    }
}

impl std::error::Error for Frozen {}

impl From<Frozen> for Refusal {
    fn from(frozen: Frozen) -> Self {
        Self::new(
            CODE,
            &frozen.to_string(),
            Some(serde_json::json!({"cutId": frozen.0})),
        )
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Work {
    Write,
    Compaction,
    Tool,
}

#[derive(Clone, Default)]
pub(crate) struct Gate(Arc<RwLock<State>>);

#[derive(Default)]
pub(crate) struct State {
    pub frozen: BTreeMap<String, String>,
    active: BTreeMap<String, [usize; 3]>,
}

impl State {
    pub(crate) fn pending(&self, session: &str) -> Option<Work> {
        let counts = self.active.get(session)?;
        if counts[Work::Compaction as usize] > 0 {
            Some(Work::Compaction)
        } else if counts[Work::Tool as usize] > 0 {
            Some(Work::Tool)
        } else {
            Some(Work::Write)
        }
    }

    fn check(&self, session: &str) -> Result<(), Frozen> {
        match self.frozen.get(session) {
            Some(cut) => Err(Frozen(cut.clone())),
            None => Ok(()),
        }
    }
}

impl Gate {
    pub(crate) fn load(store: &SqliteStore) -> Result<Self, Error> {
        let frozen = cuts::active_freezes(store)?;
        Ok(Self(Arc::new(RwLock::new(State {
            frozen,
            active: Default::default(),
        }))))
    }

    pub(crate) fn read(&self) -> RwLockReadGuard<'_, State> {
        self.0.read().unwrap_or_else(|poison| poison.into_inner())
    }

    pub(crate) fn exclusive(&self) -> RwLockWriteGuard<'_, State> {
        self.0.write().unwrap_or_else(|poison| poison.into_inner())
    }

    /// Hold through the existing store transaction; no lookup against SQLite is needed.
    pub(crate) fn writer(&self, session: &str) -> Result<RwLockReadGuard<'_, State>, Frozen> {
        let gate = self.read();
        gate.check(session)?;
        Ok(gate)
    }

    /// An operation that can write outside a store transaction (for example, launch a
    /// harness run) remains visible to prepare across its awaits.
    pub(crate) fn enter(&self, session: &str, work: Work) -> Result<Activity, Frozen> {
        let mut gate = self.exclusive();
        gate.check(session)?;
        gate.active.entry(session.to_owned()).or_default()[work as usize] += 1;
        Ok(Activity(self.clone(), session.to_owned(), work))
    }
}

pub(crate) struct Activity(Gate, String, Work);

impl Drop for Activity {
    fn drop(&mut self) {
        let mut gate = self.0.exclusive();
        let counts = gate.active.get_mut(&self.1).expect("entered move gate");
        counts[self.2 as usize] -= 1;
        if *counts == [0; 3] {
            gate.active.remove(&self.1);
        }
    }
}
