use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

pub const RESPONSE_OBSERVATION_CAPACITY: usize = 4096;

#[derive(Debug, Clone, Copy)]
struct Entry {
    latest_sequence: u64,
    completed_at_ms: Option<u64>,
    earlier_pending: bool,
    recency: u128,
}

#[derive(Debug)]
struct State {
    entries: HashMap<String, Entry>,
    recency: BTreeMap<u128, String>,
    tick: u128,
}

impl State {
    fn next_tick(&mut self) -> Option<u128> {
        self.tick = self.tick.checked_add(1)?;
        Some(self.tick)
    }

    fn touch(&mut self, key: &str) -> bool {
        let Some(previous) = self.entries.get(key).map(|entry| entry.recency) else {
            return false;
        };
        let Some(recency) = self.next_tick() else {
            return false;
        };
        self.recency.remove(&previous);
        if let Some(entry) = self.entries.get_mut(key) {
            entry.recency = recency;
        }
        self.recency.insert(recency, key.to_string());
        true
    }

    fn insert(&mut self, key: &str, sequence: u64, capacity: usize) -> bool {
        let Some(recency) = self.next_tick() else {
            return false;
        };
        if self.entries.len() == capacity {
            let Some((oldest_recency, oldest_key)) = self
                .recency
                .first_key_value()
                .map(|(recency, key)| (*recency, key.clone()))
            else {
                return false;
            };
            self.recency.remove(&oldest_recency);
            self.entries.remove(&oldest_key);
        }
        self.entries.insert(
            key.to_string(),
            Entry {
                latest_sequence: sequence,
                completed_at_ms: None,
                earlier_pending: false,
                recency,
            },
        );
        self.recency.insert(recency, key.to_string());
        true
    }
}

/// Exact-lineage response completion observations with bounded true-LRU retention.
#[derive(Debug, Clone)]
pub struct ResponseObservationStore {
    capacity: usize,
    state: Arc<Mutex<State>>,
}

impl ResponseObservationStore {
    pub fn new() -> Self {
        Self::with_capacity(RESPONSE_OBSERVATION_CAPACITY)
    }

    fn with_capacity(capacity: usize) -> Self {
        assert!(capacity > 0);
        Self {
            capacity,
            state: Arc::new(Mutex::new(State {
                entries: HashMap::new(),
                recency: BTreeMap::new(),
                tick: 0,
            })),
        }
    }

    /// Start one request incarnation and return an unambiguous predecessor completion.
    pub fn begin_request(&self, key: &str, sequence: u64) -> Option<u64> {
        if sequence == 0 {
            return None;
        }
        let mut state = self.state.lock().ok()?;
        if state.entries.contains_key(key) {
            if !state.touch(key) {
                return None;
            }
            let entry = state.entries.get_mut(key)?;
            if sequence <= entry.latest_sequence {
                entry.earlier_pending = true;
                return None;
            }
            let previous = (!entry.earlier_pending)
                .then_some(entry.completed_at_ms)
                .flatten()
                .filter(|timestamp| *timestamp > 0);
            if entry.completed_at_ms.is_none() {
                entry.earlier_pending = true;
            }
            entry.latest_sequence = sequence;
            entry.completed_at_ms = None;
            return previous;
        }

        state.insert(key, sequence, self.capacity);
        None
    }

    /// Record only the live latest incarnation. Evicted or superseded responses are inert.
    pub fn complete(&self, key: &str, sequence: u64, completed_at_ms: u64) -> bool {
        if sequence == 0 || completed_at_ms == 0 {
            return false;
        }
        let Ok(mut state) = self.state.lock() else {
            return false;
        };
        if state
            .entries
            .get(key)
            .is_none_or(|entry| entry.latest_sequence != sequence)
        {
            return false;
        }
        if !state.touch(key) {
            return false;
        }
        if let Some(entry) = state.entries.get_mut(key) {
            entry.completed_at_ms = Some(completed_at_ms);
            return true;
        }
        false
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.state
            .lock()
            .map(|state| state.entries.len())
            .unwrap_or(0)
    }

    #[cfg(test)]
    fn recency_len(&self) -> usize {
        self.state
            .lock()
            .map(|state| state.recency.len())
            .unwrap_or(0)
    }
}

impl Default for ResponseObservationStore {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completed_predecessor_is_returned_once() {
        let store = ResponseObservationStore::with_capacity(2);
        assert_eq!(store.begin_request("a", 1), None);
        assert!(store.complete("a", 1, 100));
        assert_eq!(store.begin_request("a", 2), Some(100));
        assert_eq!(store.begin_request("a", 3), None);
    }

    #[test]
    fn pending_overlap_fails_quiet_after_both_eofs() {
        let store = ResponseObservationStore::with_capacity(2);
        assert_eq!(store.begin_request("a", 1), None);
        assert_eq!(store.begin_request("a", 2), None);
        assert!(!store.complete("a", 1, 100));
        assert!(store.complete("a", 2, 200));
        assert_eq!(store.begin_request("a", 3), None);
    }

    #[test]
    fn read_touch_changes_the_true_lru_victim_without_metadata_growth() {
        let store = ResponseObservationStore::with_capacity(2);
        store.begin_request("a", 1);
        store.complete("a", 1, 10);
        store.begin_request("b", 2);
        store.complete("b", 2, 20);
        assert_eq!(store.begin_request("a", 3), Some(10));
        store.complete("a", 3, 30);
        store.begin_request("c", 4);
        assert_eq!(store.len(), 2);
        assert_eq!(store.recency_len(), 2);
        assert_eq!(store.begin_request("b", 5), None);
        assert_eq!(store.len(), 2);
        assert_eq!(store.recency_len(), 2);
    }

    #[test]
    fn eviction_makes_a_late_eof_permanently_inert() {
        let store = ResponseObservationStore::with_capacity(1);
        store.begin_request("a", 1);
        store.begin_request("b", 2);
        assert!(!store.complete("a", 1, 100));
        assert_eq!(store.begin_request("a", 3), None);
    }

    #[test]
    fn out_of_order_begin_cannot_replace_a_newer_incarnation() {
        let store = ResponseObservationStore::with_capacity(2);
        store.begin_request("a", 2);
        assert_eq!(store.begin_request("a", 1), None);
        assert!(store.complete("a", 2, 200));
        assert_eq!(store.begin_request("a", 3), None);
    }
}
