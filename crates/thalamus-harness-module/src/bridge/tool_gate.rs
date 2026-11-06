//! The tool gate record the OpenCode plugin decides real tool calls from, and the
//! serving-lifetime facts the module checks again when it executes a native tool.
//!
//! The plugin does not ask the module before each tool call of a runner-managed
//! session. It reads this small record from the window's open and watch replies and
//! refuses a call at once when the record is missing or says the session may not run
//! tools. The record only lets the plugin refuse early: the module checks the same
//! facts again when it executes a native tool, so a record that arrives late can never
//! authorize a call.
use super::LaunchState;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

/// Whether the runner still serves a session's tool calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Serving {
    Live,
    /// Its retained native session is live, but its private process is stopped.
    Parked,
    /// The session ended for good (its host could not be re-admitted, or its history
    /// can no longer be read). Another run of a live session is not an end.
    Ended,
    /// The session's lifetime expired or was deleted: its record says so, or the
    /// current lineage has a tombstone.
    Retired,
    /// The runner holds no record of the session, its host is bound to another native
    /// session, or the record could not be read.
    Unbound,
}

impl Serving {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Parked => "parked",
            Self::Ended => "ended",
            Self::Retired => "retired",
            Self::Unbound => "unbound",
        }
    }

    /// What `lifetime` (the runner's record of the session, `None` when it holds none)
    /// says about the native session `native`. Retirement outranks an end, and both
    /// outrank a binding mismatch, so the strongest denial is the one published.
    pub fn of(lifetime: Option<&Lifetime>, native: &str) -> Self {
        match lifetime {
            None => Self::Unbound,
            Some(lifetime) if lifetime.retired => Self::Retired,
            Some(lifetime) if lifetime.ended => Self::Ended,
            Some(lifetime) if lifetime.native.as_deref() != Some(native) => Self::Unbound,
            Some(lifetime) if lifetime.parked => Self::Parked,
            Some(_) => Self::Live,
        }
    }
}

/// The lifetime facts of a runner session record, read without its transcript.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lifetime {
    pub retired: bool,
    pub ended: bool,
    pub parked: bool,
    /// The native session the record's host is bound to.
    pub native: Option<String>,
    /// Tools the host still registers but the owner's pending plan no longer offers,
    /// after restarting the host on that plan failed: each call is refused until the
    /// change applies.
    pub withheld: Vec<String>,
    /// Tools a pending `notes_until_rebuild` change removes: requests still offer them
    /// until the change applies, and each call is refused with the contract's removal
    /// sentence meanwhile.
    pub removed: Vec<String>,
}

/// The launch's side of the record. `revision` rises whenever the published facts
/// change and never falls, so the plugin can drop a reply that a newer one overtook.
#[derive(Default)]
pub(super) struct GateState {
    /// One random id per launch: a record from another launch never enables this one.
    epoch: String,
    revision: u64,
    /// Bumped by admission and revocation. The record's builder reads it before and
    /// after the runner read, so a launch change in between is never mixed with it.
    binding: u64,
    published: Option<(bool, bool, Serving, String)>,
    /// Woken by revocation, so a pending window watch answers with the denial at once.
    changed: Arc<Notify>,
}

impl GateState {
    pub(super) fn new() -> Self {
        Self {
            epoch: uuid::Uuid::new_v4().to_string(),
            ..Self::default()
        }
    }

    /// Record that admission or revocation changed the launch's binding.
    pub(super) fn rebound(&mut self) {
        self.binding = self.binding.wrapping_add(1);
        self.changed.notify_waiters();
    }

    pub(super) fn changed(&self) -> Arc<Notify> {
        self.changed.clone()
    }

    fn publish(&mut self, native: &str, active: bool, recorded: bool, serving: Serving) -> Value {
        let facts = (active, recorded, serving, native.to_owned());
        if self.published.as_ref() != Some(&facts) {
            self.revision += 1;
            self.published = Some(facts);
        }
        json!({
            "schema": 1,
            "launch_epoch": self.epoch,
            "revision": self.revision,
            "session_id": native,
            "active": active,
            "recorded": recorded,
            "serving": serving.as_str(),
        })
    }
}

/// The record for native session `native`, built from one consistent snapshot of the
/// launch and of the runner's lifetime facts. `lifetime` reads the runner's record;
/// the launch mutex is never held while it runs. A snapshot that keeps changing under
/// the read, or a poisoned launch, yields `null`, which the plugin treats as no record.
pub(super) fn record(
    launch: &Mutex<LaunchState>,
    native: &str,
    lifetime: impl Fn() -> Result<Option<Lifetime>, &'static str>,
) -> Value {
    for _ in 0..3 {
        let Ok(binding) = launch.lock().map(|state| state.gate.binding) else {
            return Value::Null;
        };
        // A lifetime the runner cannot read is published as a denial, never as live.
        let serving = lifetime()
            .map(|lifetime| Serving::of(lifetime.as_ref(), native))
            .unwrap_or(Serving::Unbound);
        let Ok(mut state) = launch.lock() else {
            return Value::Null;
        };
        if state.gate.binding != binding {
            continue;
        }
        let active = state.active;
        let recorded = state.recorded && state.session.as_deref() == Some(native);
        return state.gate.publish(native, active, recorded, serving);
    }
    Value::Null
}
