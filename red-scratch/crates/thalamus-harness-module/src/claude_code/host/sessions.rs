use super::*;

/// The host keys own the sessions. The two other names let gateway callbacks find a
/// session directly, with insertions and removals visible under the same lock.
#[derive(Default)]
pub(super) struct Sessions {
    by_key: HashMap<String, Arc<Session>>,
    by_reference: HashMap<String, Vec<String>>,
    by_claude_id: HashMap<String, Vec<String>>,
}

impl Sessions {
    pub(super) fn get(&self, key: &str) -> Option<&Arc<Session>> {
        self.by_key.get(key)
    }

    pub(super) fn by_reference(&self, reference: &str) -> Option<Arc<Session>> {
        self.lookup(self.by_reference.get(reference))
    }

    pub(super) fn by_claude_id(&self, id: &str) -> Option<Arc<Session>> {
        self.lookup(self.by_claude_id.get(id))
    }

    pub(super) fn has_reference(&self, reference: &str) -> bool {
        self.by_reference.contains_key(reference)
    }

    fn lookup(&self, keys: Option<&Vec<String>>) -> Option<Arc<Session>> {
        let session = self.by_key.get(keys?.last()?)?;
        #[cfg(test)]
        super::tests::lookup_visit();
        Some(session.clone())
    }

    pub(super) fn insert(&mut self, key: String, session: Arc<Session>) -> Option<Arc<Session>> {
        let replaced = self.remove(&key);
        // Another host key may still be retiring. Prefer the latest registration and
        // don't lose a remaining registration when the retiring one detaches.
        self.by_reference
            .entry(session.reference.clone())
            .or_default()
            .push(key.clone());
        self.by_claude_id
            .entry(session.id.to_string())
            .or_default()
            .push(key.clone());
        self.by_key.insert(key, session);
        replaced
    }

    pub(super) fn remove(&mut self, key: &str) -> Option<Arc<Session>> {
        let session = self.by_key.remove(key)?;
        unindex(&mut self.by_reference, &session.reference, key);
        unindex(&mut self.by_claude_id, &session.id.to_string(), key);
        Some(session)
    }

    /// The references of the sessions whose Claude Code runs.
    pub(super) fn with_a_process(&self) -> Vec<String> {
        let runs = |session: &&Arc<Session>| {
            let process = session.process.lock().unwrap_or_else(|p| p.into_inner());
            process.is_some()
        };
        let running = self.by_key.values().filter(runs);
        running.map(|session| session.reference.clone()).collect()
    }

    pub(super) fn take(&mut self) -> Vec<Arc<Session>> {
        std::mem::take(self).by_key.into_values().collect()
    }
}

fn unindex(index: &mut HashMap<String, Vec<String>>, name: &str, key: &str) {
    if let Some(keys) = index.get_mut(name) {
        keys.retain(|candidate| candidate != key);
        if keys.is_empty() {
            index.remove(name);
        }
    }
}
