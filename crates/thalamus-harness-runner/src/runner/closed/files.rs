//! The files that hold closed messages, and the key they are written under.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use thalamus_harness_archive::{
    no_keys, open_part, part_folders, part_formats, ArchiveError, DeploymentKey, PartName, Reader,
    SealedPart, Store, Writer, HARNESSES,
};

/// Reads the keys of sealed history from the vault into `ring`.
#[async_trait::async_trait]
pub trait ClosedKeys: Send + Sync {
    /// Load the key that new files are written under. With `every`, load all keys that this
    /// computer may read: a file is opened with the key it was written under.
    async fn load(&self, ring: &DeploymentKey, every: bool) -> Result<(), String>;
}

/// The folder beside the archive where parts from another computer wait until their move goes on.
const ARRIVING: &str = "closed-history-arriving";

pub(crate) fn arriving_root(data: &Path) -> PathBuf {
    data.join(ARRIVING)
}

/// How many readers are kept.
const READERS: usize = 32;
/// Of how many parts the format names are kept.
const NAMED: usize = 1024;
/// Sealing in the background, which prepares every chat, leaves this much of the disk free.
const SPACE_FLOOR: u64 = 5 << 30;
/// A change of harness that somebody waits for seals a single chat, so it may go down to this.
pub(in crate::runner) const MOVE_SPACE_FLOOR: u64 = 512 << 20;
pub(in crate::runner) const LOW_SPACE: &str = "the sealed history disk has less than 5 GiB free";

/// The parts of closed history on this computer: this module's own, which it also writes, and
/// Model Runner's, which it only reads. Making this reads nothing.
pub struct ClosedFiles {
    /// This module's data folder.
    data: PathBuf,
    root: PathBuf,
    store: Arc<Store>,
    keys: Arc<dyn ClosedKeys>,
    /// The newest reader of each part, by the part's store and locator. A reader keeps the
    /// indexes that it has read.
    readers: Mutex<HashMap<(String, String), Arc<Reader>>>,
    /// The format names of parts, by store, locator and position. A part at one position never
    /// changes.
    formats: Mutex<HashMap<[String; 3], Arc<[String]>>>,
    low_space: AtomicBool,
    #[cfg(any(test, feature = "test-seams"))]
    test_available: std::sync::atomic::AtomicU64,
}

impl ClosedFiles {
    /// `data` is this module's data folder.
    pub fn new(data: &Path, keys: Arc<dyn ClosedKeys>) -> Self {
        let own = part_folders(data, HARNESSES);
        Self {
            data: data.to_owned(),
            root: own[0].clone(),
            store: Arc::new(Store::open(&own[0], no_keys())),
            keys,
            readers: Mutex::default(),
            formats: Mutex::default(),
            low_space: AtomicBool::new(false),
            #[cfg(any(test, feature = "test-seams"))]
            test_available: std::sync::atomic::AtomicU64::new(u64::MAX),
        }
    }

    /// The free bytes when they are too few to seal more, `None` when there is room. `for_move`
    /// says that a change of harness waits for it.
    pub(in crate::runner) fn lacks_space(&self, for_move: bool) -> io::Result<Option<u64>> {
        let available = self.available_space()?;
        let low = available < SPACE_FLOOR;
        let was_low = self.low_space.swap(low, Ordering::Relaxed);
        if low && !was_low {
            tracing::warn!(target: "closed", available_bytes = available, minimum_bytes = SPACE_FLOOR,
                "closed messages can't be sealed: {LOW_SPACE}");
        } else if !low && was_low {
            tracing::info!(target: "closed", "the sealed history disk has room again; sealing can go on");
        }
        let floor = if for_move {
            MOVE_SPACE_FLOOR
        } else {
            SPACE_FLOOR
        };
        Ok((available < floor).then_some(available))
    }

    fn available_space(&self) -> io::Result<u64> {
        #[cfg(any(test, feature = "test-seams"))]
        {
            let available = self.test_available.load(Ordering::Relaxed);
            if available != u64::MAX {
                return Ok(available);
            }
        }
        // The archive may be on a separate mount. Before its directory is made, it will
        // be on the existing parent volume. Propagate errors other than an absent path.
        for folder in self.root.ancestors() {
            match thalamus_harness::background::available_bytes(folder) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                answer => return answer,
            }
        }
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            "the archive disk was not found",
        ))
    }

    pub(in crate::runner) fn space_warning(&self) -> Option<&'static str> {
        self.low_space.load(Ordering::Relaxed).then_some(LOW_SPACE)
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_available_space_for_test(&self, bytes: u64) {
        self.test_available.store(bytes, Ordering::Relaxed);
    }

    /// Continue part `name`, which starts at message `first` of the chat, or create its files.
    /// `tag_before` is the highest part number given before that message.
    pub(super) async fn writer(
        &self,
        name: &str,
        first: u64,
        tag_before: u64,
    ) -> Result<Writer, ArchiveError> {
        self.writing_key().await?;
        let (store, name) = (self.store.clone(), part_name(name));
        let runtime_store = store.clone();
        let again = name.clone();
        let opened =
            blocking(
                move || async move { runtime_store.open_writer(name, first, tag_before).await },
            )
            .await;
        match opened {
            Err(ArchiveError::KeyUnavailable) => {
                self.every_key().await?;
                blocking(move || async move { store.open_writer(again, first, tag_before).await })
                    .await
            }
            opened => opened,
        }
    }

    /// The reader of `part` as its reference names it, whichever module wrote it.
    pub async fn reader(&self, part: &SealedPart) -> Result<Arc<Reader>, ArchiveError> {
        let name = (part.store.clone(), part.locator.clone());
        if let Some(reader) = self.kept().get(&name) {
            if reader.part() == part {
                return Ok(reader.clone());
            }
        }
        self.writing_key().await?;
        let reader = match self.open(part).await {
            Err(ArchiveError::KeyUnavailable) => {
                self.every_key().await?;
                self.open(part).await?
            }
            opened => opened?,
        };
        let mut kept = self.kept();
        if kept.len() >= READERS && !kept.contains_key(&name) {
            kept.clear();
        }
        kept.insert(name, reader.clone());
        Ok(reader)
    }

    /// The names of the formats that a reader of `part` needs. Reads one small file, the first
    /// time.
    pub(super) async fn formats(&self, part: &SealedPart) -> Result<Arc<[String]>, ArchiveError> {
        let name = [&part.store, &part.locator, &part.position].map(Clone::clone);
        let named = || self.formats.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(names) = named().get(&name) {
            return Ok(names.clone());
        }
        self.writing_key().await?;
        let names = match self.read_formats(part).await {
            Err(ArchiveError::KeyUnavailable) => {
                self.every_key().await?;
                self.read_formats(part).await?
            }
            read => read?,
        };
        let mut named = named();
        if named.len() >= NAMED {
            named.clear();
        }
        named.insert(name, names.clone());
        Ok(names)
    }

    async fn read_formats(&self, part: &SealedPart) -> Result<Arc<[String]>, ArchiveError> {
        let (data, part, store) = (self.data.clone(), part.clone(), self.store.clone());
        blocking(move || async move {
            let names = part_formats(&data, store.keys(), &part).await?;
            Ok(names.into())
        })
        .await
    }

    async fn open(&self, part: &SealedPart) -> Result<Arc<Reader>, ArchiveError> {
        let (data, part, store) = (self.data.clone(), part.clone(), self.store.clone());
        blocking(move || async move {
            let reader = match open_part(&data, store.keys(), &part).await {
                Err(ArchiveError::Part(_)) if part.store == HARNESSES => {
                    let reader = store.open_reader_of_copy(&part).await?;
                    tracing::warn!(target: "closed", locator = %part.locator,
                        "the last step of a sealed part wasn't in the backup; the step before it is used");
                    reader
                }
                opened => opened?,
            };
            Ok(Arc::new(reader))
        })
        .await
    }

    /// The folder of this module's parts, for a move that takes them to another computer or
    /// brings them here.
    pub(crate) fn archive(&self) -> Arc<Store> {
        self.store.clone()
    }

    /// Where the parts wait that a move brings here. It lies on the archive's own disk, so that
    /// a finished file only has to be renamed into its place.
    pub(crate) fn arriving(&self) -> PathBuf {
        arriving_root(&self.data)
    }

    /// A folder with the archive's layout at `root`, opened with the archive's keys.
    pub(crate) fn beside(&self, root: &Path) -> Store {
        Store::open(root, self.store.keys().duplicate_for_worker())
    }

    /// The first of the keys numbered `keys` that this computer can't get now.
    pub(crate) async fn missing_key(&self, keys: &[u16]) -> Option<u16> {
        let missing = |key: &&u16| !self.store.keys().has_key(**key);
        keys.iter().find(missing)?;
        if let Err(error) = self.every_key().await {
            tracing::debug!(target: "closed", %error, "a key for an arriving part can't be loaded");
        }
        keys.iter().find(missing).copied()
    }

    /// The files of the part at `locator` changed under its readers.
    pub(crate) fn changed(&self, locator: &str) {
        self.kept().retain(|(_, kept), _| kept != locator);
        let mut formats = self.formats.lock().unwrap_or_else(|p| p.into_inner());
        formats.retain(|[_, kept, _], _| kept != locator);
    }

    /// Delete part `name` with its files.
    pub(in crate::runner) async fn remove(&self, name: &str) -> Result<(), ArchiveError> {
        self.writing_key().await?;
        self.kept().clear();
        let (store, name) = (self.store.clone(), part_name(name));
        blocking(move || async move { store.remove_part(name).await }).await
    }

    /// Delete the files of part `name` that newer ones replaced a while ago. Answers when the
    /// next ones can go.
    pub(super) async fn collect(&self, name: &str, now: u64) -> Result<Option<u64>, ArchiveError> {
        self.writing_key().await?;
        match self.collect_with_keys(name, now).await {
            Err(ArchiveError::KeyUnavailable) => {
                self.every_key().await?;
                self.collect_with_keys(name, now).await
            }
            collected => collected,
        }
    }

    async fn collect_with_keys(&self, name: &str, now: u64) -> Result<Option<u64>, ArchiveError> {
        let (store, name) = (self.store.clone(), part_name(name));
        blocking(move || async move { store.collect(name, now).await }).await
    }

    fn kept(&self) -> std::sync::MutexGuard<'_, HashMap<(String, String), Arc<Reader>>> {
        self.readers.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(crate) async fn writing_key(&self) -> Result<(), ArchiveError> {
        if self.store.keys().is_loaded() {
            return Ok(());
        }
        self.load(false).await
    }

    async fn every_key(&self) -> Result<(), ArchiveError> {
        self.load(true).await
    }

    async fn load(&self, every: bool) -> Result<(), ArchiveError> {
        self.keys
            .load(self.store.keys(), every)
            .await
            .map_err(|why| {
                tracing::debug!(target: "closed", %why, "no key for sealed history");
                ArchiveError::KeyUnavailable
            })
    }
}

pub(crate) fn part_name(name: &str) -> PartName {
    PartName {
        project_root: "closed-history".into(),
        harness: "thalamus-harness".into(),
        session: name.into(),
    }
}

/// Run `work` where it may block: the archive's file access is synchronous.
pub(crate) async fn blocking<T, F, W>(work: W) -> Result<T, ArchiveError>
where
    T: Send + 'static,
    F: Future<Output = Result<T, ArchiveError>>,
    W: FnOnce() -> F + Send + 'static,
{
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || runtime.block_on(work()))
        .await
        .map_err(|error| ArchiveError::Io(std::io::Error::other(error)))?
}
