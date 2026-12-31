use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

#[derive(Default)]
pub(super) struct ChatLocks(Mutex<BTreeMap<String, Arc<AsyncMutex<()>>>>);

pub(super) struct ChatGuard<'a> {
    locks: &'a ChatLocks,
    chat: String,
    lock: Arc<AsyncMutex<()>>,
    held: Option<OwnedMutexGuard<()>>,
}

impl ChatLocks {
    fn for_chat(&self, chat: &str) -> ChatGuard<'_> {
        let lock = self
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(chat.into())
            .or_default()
            .clone();
        ChatGuard {
            locks: self,
            chat: chat.into(),
            lock,
            held: None,
        }
    }

    pub(super) async fn lock(&self, chat: &str) -> ChatGuard<'_> {
        let mut guard = self.for_chat(chat);
        guard.held = Some(guard.lock.clone().lock_owned().await);
        guard
    }

    pub(super) fn try_lock(&self, chat: &str) -> Option<ChatGuard<'_>> {
        let mut guard = self.for_chat(chat);
        guard.held = Some(guard.lock.clone().try_lock_owned().ok()?);
        Some(guard)
    }
}

impl Drop for ChatGuard<'_> {
    fn drop(&mut self) {
        drop(self.held.take());
        let mut locks = self.locks.0.lock().unwrap_or_else(|p| p.into_inner());
        // The map and this guard are the last two references when nobody is waiting.
        if Arc::strong_count(&self.lock) == 2 {
            locks.remove(&self.chat);
        }
    }
}
