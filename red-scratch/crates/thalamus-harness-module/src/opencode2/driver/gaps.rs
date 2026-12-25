//! Pending stream recovery, separate from delivery of live events.

use std::collections::BTreeSet;

// A burst of scoped gaps collapses to one global catch-up rather than growing a worklist.
const MAX_SCOPES: usize = 128;

#[derive(Default)]
pub(super) enum Gaps {
    #[default]
    None,
    Scoped(BTreeSet<String>),
    All,
}

impl Gaps {
    fn add(&mut self, native: Option<&str>) {
        let Some(native) = native else {
            *self = Self::All;
            return;
        };
        match self {
            Self::All => {}
            Self::None => {
                *self = Self::Scoped(BTreeSet::from([native.to_owned()]));
            }
            Self::Scoped(sessions) => {
                sessions.insert(native.to_owned());
                if sessions.len() > MAX_SCOPES {
                    *self = Self::All;
                }
            }
        }
    }

    fn contains(&self, native: &str) -> bool {
        match self {
            Self::None => false,
            Self::Scoped(sessions) => sessions.contains(native),
            Self::All => true,
        }
    }
}

#[derive(Default)]
pub(super) struct Work {
    queued: Gaps,
    active: Gaps,
}

impl Work {
    pub(super) fn note(&mut self, native: Option<&str>) {
        self.queued.add(native);
    }

    pub(super) fn take(&mut self) -> Gaps {
        let queued = std::mem::take(&mut self.queued);
        self.active = match &queued {
            Gaps::None => Gaps::None,
            Gaps::Scoped(sessions) => Gaps::Scoped(sessions.clone()),
            Gaps::All => Gaps::All,
        };
        queued
    }

    pub(super) fn done(&mut self) {
        self.active = Gaps::None;
    }

    /// Put the active recovery back in the queue, unrun: no server could take its log
    /// reads yet, and its sessions stay pending until one can.
    pub(super) fn restore(&mut self) {
        match std::mem::take(&mut self.active) {
            Gaps::None => {}
            Gaps::All => self.queued = Gaps::All,
            Gaps::Scoped(sessions) => {
                for native in sessions {
                    self.queued.add(Some(&native));
                }
            }
        }
    }

    pub(super) fn contains(&self, native: &str) -> bool {
        self.active.contains(native) || self.queued.contains(native)
    }
}
