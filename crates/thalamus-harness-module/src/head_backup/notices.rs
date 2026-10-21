//! Deduplicate by head and stable reason code, retaining at most 1,024 keys
//! rather than treating path-dependent error messages as distinct notices.
use std::collections::{HashSet, VecDeque};
const LIMIT: usize = 1024;
#[derive(Default)]
pub(super) struct Notices {
    keys: HashSet<(String, String)>,
    order: VecDeque<(String, String)>,
}
impl Notices {
    pub(super) fn insert(&mut self, head: &str, reason: &str) -> bool {
        let code = reason
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .find(|s| !s.is_empty())
            .unwrap_or("unknown");
        let key = (
            head.chars().take(256).collect(),
            code.chars().take(96).collect(),
        );
        if self.keys.contains(&key) {
            return false;
        }
        if self.order.len() == LIMIT {
            if let Some(old) = self.order.pop_front() {
                self.keys.remove(&old);
            }
        }
        self.keys.insert(key.clone());
        self.order.push_back(key);
        true
    }
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.keys.len()
    }
    #[cfg(test)]
    pub(super) fn contains(&self, key: &str) -> bool {
        key.rsplit_once(':')
            .is_some_and(|(head, code)| self.keys.contains(&(head.into(), code.into())))
    }
}
