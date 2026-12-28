use super::Attached;
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Bindings are owned by runner host key. OpenCode's events name the native session, so
/// their lookups use a secondary index maintained under the same lock as the bindings.
#[derive(Default)]
pub(super) struct Attachments {
    by_key: BTreeMap<String, Attached>,
    // When two keys name the same native session, keep finding the first key in order.
    by_native: HashMap<String, BTreeSet<String>>,
}

impl Attachments {
    pub(super) fn get(&self, key: &str) -> Option<&Attached> {
        self.by_key.get(key)
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&String, &Attached)> {
        self.by_key.iter()
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &Attached> {
        self.by_key.values()
    }

    pub(super) fn contains_native(&self, native: &str) -> bool {
        self.by_native.contains_key(native)
    }

    pub(super) fn by_native(&self, native: &str) -> Option<(&String, &Attached)> {
        let key = self.by_native.get(native)?.first()?;
        let entry = self.by_key.get(key)?;
        debug_assert!(entry.names(native));
        Some((key, entry))
    }

    pub(super) fn by_reference(&self, reference: &str) -> Option<&Attached> {
        self.values()
            .find(|attached| attached.reference == reference)
    }

    pub(super) fn insert(&mut self, key: String, entry: Attached) {
        self.remove(&key);
        self.by_native
            .entry(entry.session.0.clone())
            .or_default()
            .insert(key.clone());
        self.by_key.insert(key, entry);
    }

    pub(super) fn remove(&mut self, key: &str) -> Option<Attached> {
        let entry = self.by_key.remove(key)?;
        let native = &entry.session.0;
        if let Some(keys) = self.by_native.get_mut(native) {
            keys.remove(key);
            if keys.is_empty() {
                self.by_native.remove(native);
            }
        }
        Some(entry)
    }
}
