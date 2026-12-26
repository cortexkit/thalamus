//! Broca's local filesystem backend is synchronous under its async interface. These methods
//! need no Tokio reactor, but can block on filesystem I/O and should run off an async worker's
//! latency-sensitive threads.

mod carried;
mod copied;
#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) mod watched;
mod write;

use std::path::{Path, PathBuf};

use broca_session_store::backend::{BackendError, SessionAddr, SessionBackend};
use broca_session_store::head::{stored_pending, HeadError, SessionTriple};
use broca_session_store::session::{collect_stored, Session, SessionError, GRACE_MS};
use cortexkit_lease::{FileLeaseStore, LeaseError, LeaseHandle, LeaseKey, LeaseStore};

use crate::{ArchiveError, DeploymentKey, Reader, SealedPart};
pub use carried::{locator_address, part_address, Contents, PartFile, Standing};
pub use write::{Writer, MAX_STEP_MESSAGES};

/// The files of a store. This crate's own tests count what is read, and stop the process at a
/// write.
#[cfg(not(test))]
pub(crate) type Files = broca_session_store::backend::LocalBackend;
#[cfg(test)]
pub(crate) type Files = watched::Files;

/// How long files stay after a seal step replaced them: a read or a backup that began before the
/// step can still need them.
pub const REPLACED_KEPT_MS: u64 = GRACE_MS;

/// A session's bind triple, not a path to any store file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartName {
    pub project_root: String,
    pub harness: String,
    pub session: String,
}

impl PartName {
    fn location(&self) -> Result<(SessionAddr, SessionTriple, String), ArchiveError> {
        if [&self.project_root, &self.harness, &self.session]
            .iter()
            .any(|field| field.is_empty() || field.contains('\u{1f}'))
        {
            return Err(unreadable("invalid sealed session bind identity"));
        }
        let scope = format!(
            "{}\u{1f}{}\u{1f}{}",
            self.project_root, self.harness, self.session
        );
        // Model Runner addresses its local session folders this way. The authenticated bind
        // triple, not this folder name, is the check that the head belongs to the caller.
        let hash = scope.bytes().fold(0xcbf2_9ce4_8422_2325u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
        });
        let triple = SessionTriple {
            project_root: self.project_root.clone(),
            harness: self.harness.clone(),
            session: self.session.clone(),
        };
        Ok((SessionAddr(format!("{hash:016x}")), triple, scope))
    }
}

/// Access to one module's Broca-format archive directory. Opening the handle touches no files.
/// The async methods use blocking local filesystem operations and do not require a Tokio runtime.
pub struct Store {
    root: PathBuf,
    key: DeploymentKey,
}

/// A set of keys without any key yet. Every part created with it is encrypted.
pub fn no_keys() -> DeploymentKey {
    DeploymentKey::unloaded(None).creating(broca_session_store::keys::Cipher::XChaCha20Poly1305)
}

/// Add key `id` to `keys`. With `write`, new parts are encrypted under it; otherwise it only
/// opens the parts that were written under it.
pub fn add_key(keys: &DeploymentKey, id: u16, key: &[u8; 32], write: bool) {
    keys.install(DeploymentKey::new(id, key));
    if write {
        keys.set_granted([id].into());
    }
}

impl Store {
    pub fn open(root: impl AsRef<Path>, key: DeploymentKey) -> Self {
        Self {
            root: root.as_ref().to_owned(),
            key,
        }
    }

    /// The keys this store encrypts and reads with. More can be added while it is in use.
    pub fn keys(&self) -> &DeploymentKey {
        &self.key
    }

    /// Continue the harness-owned part `name`, or create it when it has no files yet, as
    /// [`Store::create_part`] does.
    pub async fn open_writer(
        &self,
        name: PartName,
        first: u64,
        tag_before: u64,
    ) -> Result<Writer, ArchiveError> {
        if self.version(&name).await?.is_some() {
            self.reopen_writer(name).await
        } else {
            self.create_part(name, first, tag_before).await
        }
    }

    /// Delete the harness-owned part `name` with all its files. One that has none is gone
    /// already.
    pub async fn remove_part(&self, name: PartName) -> Result<(), ArchiveError> {
        let (addr, _, scope) = name.location()?;
        let _lease = self.acquire(&scope)?;
        match self.version(&name).await? {
            Some(at) => Session::delete(self.backend(), &addr, at)
                .await
                .map_err(storage),
            None => Ok(()),
        }
    }

    /// Delete the files of part `name` that its seal steps replaced and that are old enough at
    /// `now_ms` ([`REPLACED_KEPT_MS`]). Answers when the next ones will be, `None` when no
    /// others are left. Most of a part's size is such files: a step first writes its messages to
    /// a log, and sealing them copies the log.
    pub async fn collect(&self, name: PartName, now_ms: u64) -> Result<Option<u64>, ArchiveError> {
        let (addr, _, scope) = name.location()?;
        let _lease = self.acquire(&scope)?;
        let backend = self.backend();
        collect_stored(&backend, &addr, &self.key, now_ms)
            .await
            .map_err(storage)?;
        let head = backend.read_head(&addr).await;
        let Some((head, _)) = head.map_err(SessionError::from).map_err(storage)? else {
            return Ok(None);
        };
        let left = stored_pending(&head).map_err(|error| storage(SessionError::Head(error)))?;
        let due = left.iter().map(|left| left.unreferenced_at_ms);
        Ok(due
            .min()
            .map(|since| since.saturating_add(REPLACED_KEPT_MS)))
    }

    async fn version(&self, name: &PartName) -> Result<Option<u64>, ArchiveError> {
        let (addr, _, _) = name.location()?;
        Ok(self
            .backend()
            .read_head(&addr)
            .await
            .map_err(SessionError::from)
            .map_err(storage)?
            .map(|(_, version)| version))
    }

    /// Create a harness-owned part that starts at message `first` of the chat. `tag_before` is
    /// the highest `§N§` number of any message before it, 0 when `first` is 1. The lease is held
    /// until the returned writer is dropped.
    pub async fn create_part(
        &self,
        name: PartName,
        first: u64,
        tag_before: u64,
    ) -> Result<Writer, ArchiveError> {
        let (addr, triple, scope) = name.location()?;
        let lease = self.acquire(&scope)?;
        let backend = self.backend();
        if backend
            .read_head(&addr)
            .await
            .map_err(SessionError::from)
            .map_err(storage)?
            .is_some()
        {
            return Err(unreadable("a part with this name already exists"));
        }
        let created =
            Session::create_at_ordinal(backend, addr, triple, &self.key, false, first, tag_before);
        let session = created.await.map_err(|error| match error {
            // Nothing is written then: no session can start there.
            SessionError::Head(HeadError::Decode(why)) => {
                crate::unsupported(first, why.to_string())
            }
            error => storage(error),
        })?;
        let start = session.session_start().ok_or_else(not_an_archive)?;
        Ok(Writer::new(session, lease, start))
    }

    /// Reopen a harness-owned part. Any complete pages of the pending step are durable; resume
    /// with the same step manifest and start at the writer's next ordinal.
    pub async fn reopen_writer(&self, name: PartName) -> Result<Writer, ArchiveError> {
        let (addr, triple, scope) = name.location()?;
        let lease = self.acquire(&scope)?;
        // Opening a Broca writer commits a new head generation. Determine that it is an
        // archive before doing that, so a native session cannot be changed by this writer.
        match Session::view(self.backend(), addr.clone(), &triple, &self.key).await {
            Ok(view) if view.head().start.is_none() => return Err(not_an_archive()),
            Ok(view) => match view.import_receipt().await.map_err(storage)? {
                Some(receipt) if receipt.shape == write::RECEIPT_SHAPE => {}
                None if view.entries(1, 1).await.map_err(storage)?.is_empty() => {}
                _ => return Err(not_an_archive()),
            },
            // Creation may have crashed before it published the initial checkpoint. The
            // writer opener finishes it; an actually absent session still refuses there.
            Err(SessionError::Missing) => {}
            Err(error) => return Err(storage(error)),
        }
        let session = Session::load(self.backend(), addr, &triple, &self.key)
            .await
            .map_err(storage)?;
        let start = session.session_start().ok_or_else(not_an_archive)?;
        Writer::recover(session, lease, start).await
    }

    /// Open a part of this folder by its reference, for reading only.
    pub async fn open_reader(&self, part: &SealedPart) -> Result<Reader, ArchiveError> {
        Reader::open(&self.root, &self.key, part).await
    }

    fn backend(&self) -> Files {
        Files::new(&self.root)
    }

    fn acquire(&self, scope: &str) -> Result<Box<dyn LeaseHandle>, ArchiveError> {
        if !self.key.is_loaded() {
            return Err(ArchiveError::KeyUnavailable);
        }
        FileLeaseStore::new(self.root.join("leases"))
            .acquire(&LeaseKey::new("broca", "wal", scope))
            .map_err(|error| match error {
                LeaseError::Held { .. } => ArchiveError::Fenced,
                LeaseError::Io(error) => ArchiveError::Io(error),
            })
    }
}

fn storage(error: SessionError) -> ArchiveError {
    match error {
        SessionError::Backend(BackendError::Fenced) => ArchiveError::Fenced,
        SessionError::Backend(BackendError::Io(error))
            if error.kind() != std::io::ErrorKind::UnexpectedEof =>
        {
            ArchiveError::Io(error)
        }
        SessionError::Head(HeadError::NotLoaded | HeadError::NoKey) => ArchiveError::KeyUnavailable,
        other => unreadable(format!("{other:?}")),
    }
}

fn not_an_archive() -> ArchiveError {
    unreadable("the named session is not a harness archive")
}

fn unreadable(reason: impl Into<String>) -> ArchiveError {
    ArchiveError::Unreadable(reason.into())
}
