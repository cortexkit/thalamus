use super::{gone, io_error, DoorError, Fragment, SavedFile};
use crate::private_fs;
use std::collections::HashMap;
use std::io::{Read, Seek};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::NamedTempFile;
use tokio::time::Instant;

const LIFETIME: Duration = Duration::from_secs(60 * 60);

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub(super) struct Key {
    session: String,
    part: String,
    lifetime: String,
}

impl Key {
    pub fn new(session: &str, part: &str, lifetime: &str) -> Self {
        Self {
            session: session.into(),
            part: part.into(),
            lifetime: lifetime.into(),
        }
    }

    pub fn matches(&self, row: &Fragment) -> bool {
        self.session == row.session_ref
            && self.part == row.part
            && row.lifetime.as_deref() == Some(&self.lifetime)
    }

    pub fn session(&self) -> &str {
        &self.session
    }

    pub fn part(&self) -> &str {
        &self.part
    }
}

struct Entry {
    file: SavedFile,
    source_digest: String,
    path: PathBuf,
    expires: Instant,
}

#[derive(Default)]
struct State {
    entries: HashMap<Key, Entry>,
    pending: HashMap<Key, Arc<tokio::sync::Notify>>,
    stopped: bool,
}

impl State {
    fn remove(&mut self, key: &Key) -> Result<(), DoorError> {
        if let Some(entry) = self.entries.get(key) {
            private_fs::remove_regular(&entry.path).map_err(io_error)?;
            self.entries.remove(key);
        }
        Ok(())
    }

    fn valid(&mut self, key: &Key, source_digest: &str) -> Result<Option<&mut Entry>, DoorError> {
        if self.entries.get(key).is_some_and(|entry| {
            entry.expires <= Instant::now() || entry.source_digest != source_digest
        }) {
            self.remove(key)?;
        }
        Ok(self.entries.get_mut(key))
    }
}

#[derive(Clone, Default)]
pub(super) struct Cache(Arc<Mutex<State>>);

impl Cache {
    pub fn begin(&self, key: &Key) -> Result<Pending, DoorError> {
        let mut state = self.0.lock().unwrap();
        if state.stopped {
            return Err(DoorError::new("unavailable", "the file service stopped"));
        }
        if state.pending.contains_key(key) {
            return Err(not_ready());
        }
        let token = Arc::new(tokio::sync::Notify::new());
        state.pending.insert(key.clone(), token.clone());
        Ok(Pending {
            cache: self.clone(),
            key: key.clone(),
            token,
        })
    }

    pub fn invalidate(&self, key: &Key) -> Result<(), DoorError> {
        let mut state = self.0.lock().unwrap();
        // A save already in flight must not publish after an observed removal.
        if let Some(token) = state.pending.remove(key) {
            token.notify_one();
        }
        state.remove(key)
    }

    pub fn stop(&self) {
        let mut state = self.0.lock().unwrap();
        state.stopped = true;
        for (_, pending) in state.pending.drain() {
            pending.notify_one();
        }
    }

    pub fn prepared(&self, key: &Key, source_digest: &str) -> Result<Option<SavedFile>, DoorError> {
        let mut state = self.0.lock().unwrap();
        Ok(state
            .valid(key, source_digest)?
            .map(|entry| entry.file.clone()))
    }

    pub fn read(
        &self,
        key: &Key,
        source_digest: &str,
        sha256: &str,
        offset: u64,
        bytes: &mut [u8],
    ) -> Result<(usize, u64), DoorError> {
        let mut state = self.0.lock().unwrap();
        let entry = state.valid(key, source_digest)?.ok_or_else(not_ready)?;
        if offset > entry.file.size {
            return Err(DoorError::new(
                "offset_out_of_range",
                "the offset is past the file's end",
            ));
        }
        if entry.file.sha256 != sha256 {
            return Err(DoorError::new(
                "kept_part_changed",
                "the prepared file changed",
            ));
        }
        let mut file = private_fs::open_regular(&entry.path).map_err(io_error)?;
        file.seek(std::io::SeekFrom::Start(offset))
            .map_err(io_error)?;
        let count = bytes
            .len()
            .min(usize::try_from(entry.file.size - offset).unwrap_or(usize::MAX));
        file.read_exact(&mut bytes[..count]).map_err(io_error)?;
        if count != 0 {
            entry.expires = Instant::now() + LIFETIME;
        }
        Ok((count, entry.file.size))
    }

    fn expire(&self, key: Key, path: PathBuf, mut deadline: Instant) {
        let cache = Arc::downgrade(&self.0);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep_until(deadline).await;
                let Some(cache) = cache.upgrade() else { return };
                let mut state = cache.lock().unwrap();
                let Some(entry) = state.entries.get(&key).filter(|entry| entry.path == path) else {
                    return;
                };
                if entry.expires > Instant::now() {
                    deadline = entry.expires;
                    continue;
                }
                if let Err(why) = state.remove(&key) {
                    super::log_cleanup(super::super::door::fragment_error_code(&why.code));
                }
                return;
            }
        });
    }
}

pub(super) struct Pending {
    cache: Cache,
    key: Key,
    token: Arc<tokio::sync::Notify>,
}

impl Pending {
    pub async fn invalidated(&self) {
        self.token.notified().await;
    }

    pub fn check(&self) -> Result<(), DoorError> {
        if self.valid(&self.cache.0.lock().unwrap()) {
            Ok(())
        } else {
            Err(gone())
        }
    }

    fn valid(&self, state: &State) -> bool {
        state
            .pending
            .get(&self.key)
            .is_some_and(|token| Arc::ptr_eq(token, &self.token))
    }

    pub fn publish(
        &self,
        root: &Path,
        staged: NamedTempFile,
        file: SavedFile,
        source_digest: String,
    ) -> Result<SavedFile, DoorError> {
        let mut state = self.cache.0.lock().unwrap();
        if !self.valid(&state) {
            return Err(gone());
        }
        let path = root.join(format!("{}.md", uuid::Uuid::new_v4()));
        staged
            .persist_noclobber(&path)
            .map_err(|why| io_error(why.error))?;
        let expires = Instant::now() + LIFETIME;
        state.entries.insert(
            self.key.clone(),
            Entry {
                file: file.clone(),
                path: path.clone(),
                source_digest,
                expires,
            },
        );
        self.cache.expire(self.key.clone(), path, expires);
        Ok(file)
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        let mut state = self.cache.0.lock().unwrap();
        if self.valid(&state) {
            state.pending.remove(&self.key);
        }
    }
}

fn not_ready() -> DoorError {
    DoorError::new("kept_part_not_ready", "no prepared file matches this part")
}
