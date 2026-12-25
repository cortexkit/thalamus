//! The numbered vault keys used by sealed session archives.

use crate::runner::closed::files::ClosedKeys;
use cortexkit_claustrum_client::CredentialResolver;
use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex},
    time::Duration,
};
use thalamus_harness_archive::DeploymentKey;
use tokio::{sync::Mutex as AsyncMutex, time::Instant};
use zeroize::Zeroizing;

// Setup gives this module `read` on the category that holds these keys. The module can't
// declare it itself: it hosts third-party programs, and the vault takes such declarations
// only from modules that don't.
const PREFIX: &str = "opaque:broca-deployment:";
const RETRY_DELAY: Duration = Duration::from_secs(30);
// Match the budget for scoped vault reads in the Claude Code gateway.
const VAULT_BUDGET: Duration = Duration::from_secs(5);

/// A key for one file header's key number. Dropping the key wipes its bytes.
#[derive(Clone)]
pub struct ArchiveKey {
    pub id: u64,
    bytes: Zeroizing<[u8; 32]>,
}

impl ArchiveKey {
    pub fn bytes(&self) -> &[u8; 32] {
        &self.bytes
    }
}

impl fmt::Debug for ArchiveKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ArchiveKey")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

/// Whether the vault cannot supply a key now or supplied an invalid value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyError {
    Unavailable,
    Broken,
}

impl fmt::Display for KeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unavailable => "the archive key is unavailable from the vault",
            Self::Broken => "the archive key is not 64 lowercase hex characters",
        })
    }
}

impl std::error::Error for KeyError {}

/// Reads the module's scoped vault keys on demand and keeps them in memory only.
pub struct ArchiveKeys {
    resolver: Arc<dyn CredentialResolver>,
    keys: Mutex<HashMap<u64, Entry>>,
    selection: AsyncMutex<Load<u64>>,
}

type Entry = Arc<AsyncMutex<Load<ArchiveKey>>>;

impl fmt::Debug for ArchiveKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ArchiveKeys").finish_non_exhaustive()
    }
}

impl ArchiveKeys {
    pub fn new(resolver: Arc<dyn CredentialResolver>) -> Self {
        Self {
            resolver,
            keys: Mutex::default(),
            selection: AsyncMutex::default(),
        }
    }

    /// Reads only the number in the file's header. Rotation cannot replace that key.
    pub async fn key(&self, id: u64) -> Result<ArchiveKey, KeyError> {
        if id == 0 {
            return Err(KeyError::Unavailable);
        }
        // Only callers for this number wait for its vault read. A cached key never
        // needs a lock held by a pending read for another number.
        let entry = self.keys.lock().unwrap().entry(id).or_default().clone();
        let mut state = entry.lock().await;
        if let Some(result) = state.cached() {
            return result;
        }
        let result = self.read(id).await;
        match result {
            Ok(_) => tracing::info!(target: "archive_key", id, "loaded an archive key"),
            Err(error) => {
                tracing::warn!(target: "archive_key", id, %error, "could not load an archive key")
            }
        }
        state.remember(&result);
        result
    }

    /// Selects the lowest listed readable number and keeps the first successful choice.
    pub async fn key_for_new_part(&self) -> Result<ArchiveKey, KeyError> {
        let mut selection = self.selection.lock().await;
        if let Some(result) = selection.cached() {
            let id = result?;
            drop(selection);
            return self.key(id).await;
        }

        let result = match self.lowest_readable().await {
            Ok(id) => self.key(id).await,
            Err(error) => {
                tracing::warn!(target: "archive_key", %error, "could not select an archive key");
                Err(error)
            }
        };
        selection.remember(&result.as_ref().map(|key| key.id).map_err(|error| *error));
        result
    }

    /// Every number that the vault lets this module read.
    async fn readable(&self) -> Result<Vec<u64>, KeyError> {
        let listing = tokio::time::timeout(VAULT_BUDGET, self.resolver.list_scoped())
            .await
            .map_err(|_| KeyError::Unavailable)?
            .map_err(|_| KeyError::Unavailable)?;
        Ok(listing
            .credentials
            .iter()
            .filter(|row| row.operations.iter().any(|op| op == "read"))
            .filter_map(|row| number(&row.id))
            .collect())
    }

    async fn read(&self, id: u64) -> Result<ArchiveKey, KeyError> {
        let name = format!("{PREFIX}{id}");
        let read = tokio::time::timeout(VAULT_BUDGET, self.resolver.get_scoped(&name))
            .await
            .map_err(|_| KeyError::Unavailable)?
            .map_err(|_| KeyError::Unavailable)?;
        decode(id, read.expose())
    }

    async fn lowest_readable(&self) -> Result<u64, KeyError> {
        self.readable()
            .await?
            .into_iter()
            .min()
            .ok_or(KeyError::Unavailable)
    }
}

#[async_trait::async_trait]
impl ClosedKeys for ArchiveKeys {
    async fn load(&self, ring: &DeploymentKey, every: bool) -> Result<(), String> {
        let add = |key: ArchiveKey, write| {
            // The files name a key by a 16-bit number.
            let id = u16::try_from(key.id).map_err(|_| KeyError::Broken)?;
            thalamus_harness_archive::add_key(ring, id, key.bytes(), write);
            Ok(())
        };
        let text = |error: KeyError| error.to_string();
        if !every {
            return add(self.key_for_new_part().await.map_err(text)?, true).map_err(text);
        }
        let mut found = false;
        for id in self.readable().await.map_err(text)? {
            if let Ok(key) = self.key(id).await {
                found |= add(key, false).is_ok();
            }
        }
        found
            .then_some(())
            .ok_or_else(|| text(KeyError::Unavailable))
    }
}

#[derive(Default)]
enum Load<T> {
    #[default]
    Untried,
    Ready(T),
    Failed {
        error: KeyError,
        retry_at: Instant,
    },
}

impl<T: Clone> Load<T> {
    fn cached(&self) -> Option<Result<T, KeyError>> {
        match self {
            Self::Ready(value) => Some(Ok(value.clone())),
            Self::Failed { error, retry_at } if Instant::now() < *retry_at => Some(Err(*error)),
            _ => None,
        }
    }

    fn remember(&mut self, result: &Result<T, KeyError>) {
        *self = match result {
            Ok(value) => Self::Ready(value.clone()),
            Err(error) => Self::Failed {
                error: *error,
                retry_at: Instant::now() + RETRY_DELAY,
            },
        };
    }
}

fn number(name: &str) -> Option<u64> {
    let digits = name.strip_prefix(PREFIX)?;
    // The vault names each number with its ordinary decimal representation.
    if digits.starts_with('0') || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

fn decode(id: u64, text: &[u8]) -> Result<ArchiveKey, KeyError> {
    if text.len() != 64 {
        return Err(KeyError::Broken);
    }
    let mut bytes = Zeroizing::new([0; 32]);
    let (pairs, _) = text.as_chunks::<2>();
    for (byte, &[high, low]) in bytes.iter_mut().zip(pairs) {
        *byte = (nibble(high)? << 4) | nibble(low)?;
    }
    Ok(ArchiveKey { id, bytes })
}

fn nibble(digit: u8) -> Result<u8, KeyError> {
    match digit {
        b'0'..=b'9' => Ok(digit - b'0'),
        b'a'..=b'f' => Ok(digit - b'a' + 10),
        _ => Err(KeyError::Broken),
    }
}

#[cfg(test)]
mod tests;
