//! Who may change a part's files now.
//!
//! A cut copies the files of a part and names their digests, so nothing may change them until
//! the cut is over: no seal step, no cleanup of replaced files, no deletion. Whoever changes
//! files takes a turn first ([`Holds::enter`]), which a held part doesn't give. A cut takes the
//! part at once ([`Holds::hold`]) and then waits for the turn that is going to end; long work
//! looks at each step whether it has to ([`Turn::is_wanted`]).
//!
//! The holds themselves are the cuts in the store. What is here is their copy in memory.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};

use cortexkit_store::SqliteStore;
use thalamus_harness_archive::locator_address;

/// The holds and turns, by the part's folder in the archive. A part that arrives has no other
/// name yet that a seal step would know.
#[derive(Clone, Default)]
pub(crate) struct Holds(Arc<Inner>);

#[derive(Default)]
struct Inner {
    state: Mutex<State>,
    /// Woken when a turn ends and when a part is held.
    changed: tokio::sync::Notify,
}

#[derive(Default)]
struct State {
    held: BTreeMap<String, BTreeSet<String>>,
    /// How many turns are going on.
    turns: BTreeMap<String, usize>,
}

impl Holds {
    pub(crate) fn load(store: &SqliteStore) -> Result<Self, crate::Error> {
        let holds = Self::default();
        for (cut, locator) in store.with_read(super::held)? {
            holds.add(&cut, &locator);
        }
        Ok(holds)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn add(&self, cut: &str, locator: &str) -> bool {
        let Some(address) = locator_address(locator) else {
            return false;
        };
        let mut state = self.state();
        let cuts = state.held.entry(address.to_owned()).or_default();
        cuts.insert(cut.to_owned())
    }

    /// Hold the parts at `locators` for `cut`. They are given back when the answer is dropped,
    /// unless [`Held::keep`] is called: the cut may not get as far as its record.
    pub(crate) fn hold<'a>(&self, cut: &str, locators: impl IntoIterator<Item = &'a str>) -> Held {
        let locators = locators.into_iter().map(str::to_owned);
        let added = locators.filter(|locator| self.add(cut, locator)).collect();
        self.0.changed.notify_waiters();
        Held {
            holds: self.clone(),
            cut: cut.to_owned(),
            added,
        }
    }

    /// `cut` is over.
    pub(crate) fn end(&self, cut: &str) {
        self.state().held.retain(|_, cuts| {
            cuts.remove(cut);
            !cuts.is_empty()
        });
    }

    pub(crate) fn is_held(&self, address: &str) -> bool {
        self.state().held.contains_key(address)
    }

    pub(crate) fn holds_for(&self, cut: &str) -> bool {
        self.state().held.values().any(|cuts| cuts.contains(cut))
    }

    /// Whether a cut other than `cut` holds the part at `locator`.
    pub(crate) fn is_held_beside(&self, cut: &str, locator: &str) -> bool {
        let state = self.state();
        let cuts = locator_address(locator).and_then(|address| state.held.get(address));
        cuts.is_some_and(|cuts| cuts.iter().any(|other| other != cut))
    }

    /// A turn to change the files in folder `address`. `None` while a cut holds the part.
    pub(crate) fn enter(&self, address: &str) -> Option<Turn> {
        let mut state = self.state();
        if state.held.contains_key(address) {
            return None;
        }
        *state.turns.entry(address.to_owned()).or_default() += 1;
        Some(Turn {
            holds: self.clone(),
            address: address.to_owned(),
        })
    }

    /// Wait until nobody changes the files of the held part at `locator` any more.
    pub(crate) async fn at_rest(&self, locator: &str) {
        let Some(address) = locator_address(locator) else {
            return;
        };
        self.wait(|state| !state.turns.contains_key(address)).await;
    }

    async fn wait(&self, met: impl Fn(&State) -> bool) {
        loop {
            let changed = self.0.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if met(&self.state()) {
                return;
            }
            changed.await;
        }
    }
}

/// Parts that were just taken for a cut.
pub(crate) struct Held {
    holds: Holds,
    cut: String,
    added: Vec<String>,
}

impl Held {
    pub(crate) fn keep(mut self) {
        self.added.clear();
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        let mut state = self.holds.state();
        for address in self.added.iter().filter_map(|part| locator_address(part)) {
            if let Some(cuts) = state.held.get_mut(address) {
                cuts.remove(&self.cut);
                if cuts.is_empty() {
                    state.held.remove(address);
                }
            }
        }
    }
}

/// The right to change a part's files, until it is dropped.
pub(crate) struct Turn {
    holds: Holds,
    address: String,
}

impl Turn {
    /// Whether a cut waits for this turn to end.
    pub(crate) fn is_wanted(&self) -> bool {
        self.holds.is_held(&self.address)
    }

    /// Wait for that.
    pub(crate) async fn wanted(&self) {
        self.holds
            .wait(|state| state.held.contains_key(&self.address))
            .await;
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        let mut state = self.holds.state();
        if let Some(turns) = state.turns.get_mut(&self.address) {
            *turns -= 1;
            if *turns == 0 {
                state.turns.remove(&self.address);
            }
        }
        drop(state);
        self.holds.0.changed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOCATOR: &str = "p1.00000000000000aa.identity";
    const ADDRESS: &str = "00000000000000aa";

    #[tokio::test]
    async fn a_held_part_gives_no_turn_and_a_cut_waits_for_the_one_that_goes_on() {
        let holds = Holds::default();
        let turn = holds.enter(ADDRESS).unwrap();
        assert!(!turn.is_wanted());
        holds.hold("cut", [LOCATOR]).keep();
        assert!(turn.is_wanted());
        assert!(holds.enter(ADDRESS).is_none());
        let waits = tokio::spawn({
            let holds = holds.clone();
            async move { holds.at_rest(LOCATOR).await }
        });
        tokio::task::yield_now().await;
        assert!(!waits.is_finished());
        drop(turn);
        waits.await.unwrap();
        holds.end("cut");
        assert!(holds.enter(ADDRESS).is_some());
    }

    #[test]
    fn a_hold_that_was_not_kept_leaves_the_cuts_that_were_there() {
        let holds = Holds::default();
        drop(holds.hold("first", [LOCATOR]));
        assert!(!holds.is_held(ADDRESS));
        holds.hold("first", [LOCATOR]).keep();
        // The same cut again: what it held before stays.
        drop(holds.hold("first", [LOCATOR]));
        assert!(holds.is_held(ADDRESS));
        assert!(holds.is_held_beside("second", LOCATOR));
        assert!(!holds.is_held_beside("first", LOCATOR));
    }
}
