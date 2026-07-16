use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

pub const RESPONSE_OBSERVATION_CAPACITY: usize = 4096;

#[derive(Debug, Clone, Copy)]
struct Entry {
    latest_sequence: u64,
    completed_at_ms: Option<u64>,
    earlier_pending: bool,
}

#[derive(Debug)]
struct State {
    entries: HashMap<String, Entry>,
    lru: VecDeque<String>,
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
                lru: VecDeque::new(),
            })),
        }
    }

    /// Start one request incarnation and return an unambiguous predecessor completion.
    pub fn begin_request(&self, key: &str, sequence: u64) -> Option<u64> {
        if sequence == 0 {
            return None;
        }
        let mut state = self.state.lock().ok()?;
        touch(&mut state.lru, key);

        if let Some(entry) = state.entries.get_mut(key) {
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

        if state.entries.len() == self.capacity {
            if let Some(victim) = state.lru.pop_front() {
                state.entries.remove(&victim);
            }
        }
        state.entries.insert(
            key.to_string(),
            Entry {
                latest_sequence: sequence,
                completed_at_ms: None,
                earlier_pending: false,
            },
        );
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
        let Some(entry) = state.entries.get_mut(key) else {
            return false;
        };
        if entry.latest_sequence != sequence {
            return false;
        }
        entry.completed_at_ms = Some(completed_at_ms);
        touch(&mut state.lru, key);
        true
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.state
            .lock()
            .map(|state| state.entries.len())
            .unwrap_or(0)
    }
}

impl Default for ResponseObservationStore {
    fn default() -> Self {
        Self::new()
    }
}

fn touch(lru: &mut VecDeque<String>, key: &str) {
    if let Some(index) = lru.iter().position(|candidate| candidate == key) {
        lru.remove(index);
    }
    lru.push_back(key.to_string());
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
        assert_eq!(store.begin_request("b", 5), None);
        assert_eq!(store.len(), 2);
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
