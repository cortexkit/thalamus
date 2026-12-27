//! OpenCode billing declarations and the read-watermark fence on erasure.
//!
//! The version 1 roots file lists one entry per private server's data folder and one
//! `kind: "shared"` entry per shared OpenCode 2 store, listing that store's sessions.
//! A finished session is marked `done`. Unless the daemon catalog confirms Astrocyte
//! is not installed, removing a folder or a session on the workers server requires its
//! read watermark to reach `done_at_ms` plus the grace period. Sessions on the default
//! shared server (the heads server) require a watermark strictly past `done_at_ms`.
use super::host::ServerRole;
use super::store::harness_content::ContentLocator;
use super::*;
use crate::compaction::client::Transport;
use std::{
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};

const GRACE_MS: u64 = 60_000;
const OVERDUE_MS: u64 = 24 * 60 * 60 * 1000;
const REQUEST_BUDGET: Duration = Duration::from_secs(2);
/// How long the retention checks reuse a watermark result, including a failed lookup.
/// Reuse keeps the watcher from contacting Astrocyte on every pass; a newer watermark
/// can take until the next lookup to be seen.
const WATERMARK_REUSE_MS: u64 = GRACE_MS;

#[cfg(test)]
mod tests;

/// The kit owns a file-driven Astrocyte stand-in. It exercises the ordinary billing
/// publication and watermark decoder without a live reader or live data.
#[cfg(feature = "test-support")]
struct TestReader(PathBuf);

#[cfg(feature = "test-support")]
#[async_trait::async_trait]
impl Transport for TestReader {
    async fn request(
        &self,
        body: Vec<u8>,
        _budget: Duration,
    ) -> Result<Vec<u8>, crate::compaction::client::Error> {
        use crate::compaction::client::Error;
        let request: Value = serde_json::from_slice(&body).map_err(|_| Error::Malformed)?;
        if request != json!({"method":"watermark.get","params":{}}) {
            return Err(Error::Invalid(
                "unexpected call to the test log reader".into(),
            ));
        }
        let watermark = std::fs::read_to_string(&self.0)
            .ok()
            .and_then(|text| text.trim().parse::<u64>().ok());
        serde_json::to_vec(&json!({"result":{"watermark_ms":watermark}}))
            .map_err(|_| Error::Malformed)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Root {
    path: PathBuf,
    session_ref: String,
    owner_principal: String,
    state: String,
    done_at_ms: Option<u64>,
}

/// The shared OpenCode 2 store's entry: the store is always active, and each of its
/// sessions carries its own state.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Shared {
    path: PathBuf,
    kind: String,
    sessions: Vec<SharedSession>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct SharedSession {
    /// OpenCode's own session id, as the store holds it.
    session: String,
    session_ref: String,
    owner_principal: String,
    state: String,
    done_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    imported_through_seq: Option<u64>,
}

/// A roots file entry. A shared entry is told apart by its `kind` and `sessions`, which
/// a folder entry never has.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
enum Entry {
    Shared(Shared),
    Folder(Root),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Document {
    version: u32,
    roots: Vec<Entry>,
}

impl Document {
    fn folders(&self) -> impl Iterator<Item = &Root> {
        self.roots.iter().filter_map(|entry| match entry {
            Entry::Folder(root) => Some(root),
            Entry::Shared(_) => None,
        })
    }

    fn shared_stores(&self) -> impl Iterator<Item = &Shared> {
        self.roots.iter().filter_map(|entry| match entry {
            Entry::Shared(shared) => Some(shared),
            Entry::Folder(_) => None,
        })
    }

    fn shared_sessions(&self) -> impl Iterator<Item = &SharedSession> {
        self.shared_stores().flat_map(|shared| &shared.sessions)
    }

    /// When the session `reference` was first published done, folder or shared.
    fn done_at(&self, reference: &str) -> Option<u64> {
        self.folders()
            .find(|root| root.session_ref == reference)
            .map(|root| root.done_at_ms)
            .or_else(|| {
                self.shared_sessions()
                    .find(|item| item.session_ref == reference)
                    .map(|item| item.done_at_ms)
            })
            .flatten()
    }
}

/// A fork's child session on the shared OpenCode 2 server (`runner::fork`), as the roots
/// file declares it: an item of its own under the fork's id, so its spend is never the
/// head's, owned by the head's owner, and done once the fork has finished. The item is
/// listed from before the child session exists until the session is deleted.
#[derive(Clone, Debug, PartialEq)]
pub struct ForkItem {
    /// The child session's OpenCode id.
    pub child: String,
    pub fork_id: String,
    /// The head's owner, as the bare module id the roots file records.
    pub owner_principal: String,
    /// The fork takes no more questions and has none in flight.
    pub finished: bool,
    pub parent: String,
    pub content: Option<ContentLocator>,
}

#[cfg(any(test, feature = "test-seams"))]
pub const SHARED_STORE: &str = "opencode2-server/data/opencode";

struct SharedStore {
    server: PathBuf,
    path: PathBuf,
}

struct Published {
    document: Document,
    missing_worker_store: bool,
}

type RefreshResult = Result<(), Arc<dyn std::error::Error + Send + Sync>>;

#[derive(Default)]
struct RefreshQueue {
    running: bool,
    waiting: Vec<tokio::sync::oneshot::Sender<RefreshResult>>,
}

/// The folder the published roots file lives in, created owner-only on first use.
fn sessions_directory(root: &Path) -> std::io::Result<PathBuf> {
    let directory = root.join("opencode-sessions");
    #[cfg(unix)]
    std::fs::create_dir_all(&directory)?;
    #[cfg(windows)]
    {
        broca_owner_only::create_dir_all(&directory)?;
        broca_owner_only::repair(&directory)?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(directory)
}

pub struct Billing {
    module_root: PathBuf,
    pub directory: PathBuf,
    published: Mutex<Published>,
    heads: SharedStore,
    workers: SharedStore,
    publication: Mutex<()>,
    refreshes: Mutex<RefreshQueue>,
    transport: Option<Arc<dyn Transport>>,
    watermark: tokio::sync::Mutex<(Option<u64>, Option<u64>)>,
    #[cfg(any(test, feature = "test-seams"))]
    pub publish_reads: std::sync::atomic::AtomicUsize,
    #[cfg(any(test, feature = "test-seams"))]
    publish_writes: std::sync::atomic::AtomicUsize,
    #[cfg(any(test, feature = "test-seams"))]
    pub after_read: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(any(test, feature = "test-seams"))]
    pub writer_hold: Mutex<Duration>,
}

/// Only these session facts affect a billing declaration. Keep entry construction
/// and send's change detection on this projection so they cannot drift apart.
#[derive(Debug, PartialEq)]
pub struct DeclaredPart {
    harness: String,
    native: Option<String>,
    server: Option<String>,
    folder: Option<String>,
    head: bool,
    owner: Principal,
}

pub fn declared_part(session: &SessionRecord) -> DeclaredPart {
    let shared = session.harness == crate::runner::host::OPENCODE2;
    DeclaredPart {
        harness: session.harness.clone(),
        native: shared
            .then(|| {
                session
                    .host
                    .as_ref()
                    .map(|host| host.native_id.0.clone())
                    .or_else(|| session.launch.native_id.as_ref().map(|id| id.0.clone()))
            })
            .flatten(),
        server: session
            .content
            .as_ref()
            .and_then(ContentLocator::server)
            .map(str::to_owned),
        folder: (!shared)
            .then(|| session.host.as_ref().map(|host| host.host.id.0.clone()))
            .flatten(),
        head: shared && session.exempts_host_from_retirement(),
        owner: session.owner.principal.clone(),
    }
}

impl DeclaredPart {
    fn owner_principal(&self) -> Result<String, Error> {
        match &self.owner {
            Principal::Reserved { module_id } => Ok(module_id.clone()),
            Principal::Direct => Ok(crate::MODULE_ID.to_owned()),
            Principal::Unverified => Err("OpenCode billing owner is not attested".into()),
        }
    }
}

pub(crate) type MoveCuts = BTreeMap<String, (String, u64)>;

pub(crate) type BillingSnapshot = (
    Vec<(String, SessionRecord)>,
    Vec<ForkItem>,
    Vec<super::store::scenario_copies::Copy>,
    MoveCuts,
    MoveCuts,
    // The chats that a move once brought and whose data are missing here now.
    std::collections::BTreeSet<String>,
);

impl Billing {
    pub fn open(module_root: &Path, transport: Option<Arc<dyn Transport>>) -> Result<Self, Error> {
        let directory = sessions_directory(module_root)?;
        let directory = directory.canonicalize()?;
        let document = match std::fs::read(directory.join("roots.json")) {
            Ok(bytes) => serde_json::from_slice::<Document>(&bytes)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Document {
                version: 1,
                roots: vec![],
            },
            Err(error) => return Err(error.into()),
        };
        if document.version != 1 {
            return Err("unsupported OpenCode billing roots version".into());
        }
        let canonical_root = module_root.canonicalize()?;
        let shared_store = |role: ServerRole| SharedStore {
            server: module_root.join(role.handle_id()),
            path: canonical_root.join(role.handle_id()).join("data/opencode"),
        };
        Ok(Self {
            heads: shared_store(ServerRole::Heads),
            workers: shared_store(ServerRole::Workers),
            module_root: canonical_root,
            directory,
            published: Mutex::new(Published {
                document,
                missing_worker_store: false,
            }),
            publication: Mutex::new(()),
            refreshes: Mutex::new(RefreshQueue::default()),
            transport,
            watermark: tokio::sync::Mutex::new((None, None)),
            #[cfg(any(test, feature = "test-seams"))]
            publish_reads: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-seams"))]
            publish_writes: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-seams"))]
            after_read: Mutex::new(None),
            #[cfg(any(test, feature = "test-seams"))]
            writer_hold: Mutex::new(Duration::ZERO),
        })
    }

    fn shared_path(&self, server: Option<&str>) -> Option<&Path> {
        let Some(server) = server else {
            // Old records and unadopted heads copies have no separate server locator.
            return Some(&self.heads.path);
        };
        [&self.heads, &self.workers]
            .into_iter()
            .find(|store| store.server == Path::new(server))
            .map(|store| store.path.as_path())
    }

    async fn refresh(self: Arc<Self>, store: &Store, clock: &Clock) -> Result<(), Error> {
        let (complete, receipt) = tokio::sync::oneshot::channel();
        {
            let mut queue = self.refreshes.lock().unwrap_or_else(|p| p.into_inner());
            queue.waiting.push(complete);
            if !queue.running {
                queue.running = true;
                tokio::spawn(self.clone().drain_refreshes(store.clone(), clock.clone()));
            }
        }
        receipt.await?.map_err(|error| Box::new(error) as Error)
    }

    async fn drain_refreshes(self: Arc<Self>, store: Store, clock: Clock) {
        loop {
            let batch = {
                let mut queue = self.refreshes.lock().unwrap_or_else(|p| p.into_inner());
                if queue.waiting.is_empty() {
                    queue.running = false;
                    return;
                }
                // Take the waiters before reading. Commits submitted from now on need
                // a follow-up snapshot even if they happen to land before this read.
                std::mem::take(&mut queue.waiting)
            };
            let (billing, store, clock) = (self.clone(), store.clone(), clock.clone());
            let outcome: RefreshResult = match tokio::task::spawn_blocking(move || {
                store.publish_billing(&billing, None, None, clock.as_ref())
            })
            .await
            {
                Ok(result) => result.map(|_| ()).map_err(Arc::from),
                Err(error) => Err(Arc::new(error)),
            };
            for complete in batch {
                let _ = complete.send(outcome.clone());
            }
        }
    }

    /// Serialize publications before taking their read snapshots, so an earlier
    /// picture cannot overwrite a later one. Readers of the last document never
    /// take this lock. Only installing prepared bytes needs the store's writer fence.
    pub fn publish(
        &self,
        read: impl FnOnce() -> Result<BillingSnapshot, Error>,
        install: impl FnOnce(&Path) -> Result<(), Error>,
        done: Option<&str>,
        required_return: Option<(&str, &str, u64)>,
        clock: &dyn Fn() -> u64,
    ) -> Result<Option<u64>, Error> {
        let _publication = self.publication.lock().unwrap_or_else(|p| p.into_inner());
        let (sessions, forks, copies, received, pending_returns, awaited) = read()?;
        #[cfg(any(test, feature = "test-seams"))]
        if let Some(hook) = self.after_read.lock().unwrap().take() {
            hook();
        }
        let document = self
            .published
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .document
            .clone();
        let previous_shared: BTreeMap<_, _> = document
            .shared_stores()
            .flat_map(|store| {
                store
                    .sessions
                    .iter()
                    .map(|item| ((store.path.as_path(), item.session_ref.as_str()), item))
            })
            .collect();
        let mut previous_folders: BTreeMap<&str, Vec<&Root>> = BTreeMap::new();
        let mut previous_paths = BTreeMap::new();
        for root in document.folders() {
            previous_folders
                .entry(&root.session_ref)
                .or_default()
                .push(root);
            previous_paths.insert((root.path.as_path(), root.session_ref.as_str()), root);
        }
        let mut roots = BTreeMap::new();
        let mut folder_done_at = None;
        let mut shared: BTreeMap<&Path, Vec<SharedSession>> = BTreeMap::new();
        let session_servers: BTreeMap<_, _> = sessions
            .iter()
            .filter_map(|(reference, session)| {
                Some((reference.as_str(), session.content.as_ref()?.server()?))
            })
            .collect();
        let mut copies: BTreeMap<_, _> = copies
            .into_iter()
            .map(|copy| (copy.session_ref.clone(), copy))
            .collect();
        for (reference, record) in &sessions {
            let session = declared_part(record);
            if session.harness == crate::runner::host::OPENCODE2 {
                let copy = copies.remove(reference);
                let server = session
                    .server
                    .as_deref()
                    .or_else(|| copy.as_ref()?.content.as_ref()?.server());
                let Some(path) = self.shared_path(server) else {
                    continue;
                };
                let previous = previous_shared.get(&(path, reference.as_str()));
                // The limit of what was counted where the chat came from is a sequence number,
                // and the server gives its messages new ones when they come back.
                if previous.is_none() && awaited.contains(reference) {
                    continue;
                }
                // OpenCode's own id: the live handle's, else the one published before
                // (a host being relaunched has no handle until it is back).
                let Some(native) = session
                    .native
                    .as_ref()
                    .cloned()
                    .or_else(|| copy.as_ref().map(|copy| copy.native.clone()))
                    .or_else(|| previous.map(|item| item.session.clone()))
                    .or_else(|| match &record.content {
                        Some(ContentLocator::Opencode2 { session, .. }) => Some(session.clone()),
                        _ => None,
                    })
                else {
                    continue;
                };
                let previous = previous.filter(|item| item.session == native);
                let imported_through_seq = received
                    .get(reference)
                    .filter(|(id, _)| id == &native)
                    .filter(|_| path == self.heads.path)
                    .map(|(_, seq)| *seq)
                    .or_else(|| copy.map(|copy| copy.imported_through_seq))
                    .max(previous.and_then(|item| item.imported_through_seq));
                // An agent's long-lived head stays active on the default keep-forever policy.
                let timestamp = previous
                    .filter(|_| !session.head)
                    .and_then(|item| item.done_at_ms);
                shared.entry(path).or_default().push(SharedSession {
                    session: native,
                    session_ref: reference.clone(),
                    owner_principal: session.owner_principal()?,
                    state: if timestamp.is_some()
                        || (!session.head && done == Some(reference.as_str()))
                    {
                        "done"
                    } else {
                        "active"
                    }
                    .into(),
                    done_at_ms: timestamp,
                    imported_through_seq,
                });
                continue;
            }
            let Some(name) = session.folder.as_deref() else {
                // Restarting a host to apply a changed plan clears its handle until
                // relaunch succeeds. Keep its last store-derived declaration meanwhile.
                for previous in previous_folders
                    .get(reference.as_str())
                    .into_iter()
                    .flatten()
                {
                    if previous.path.exists() {
                        let mut root = (*previous).clone();
                        let head = root
                            .path
                            .strip_prefix(&self.module_root)
                            .ok()
                            .and_then(|path| path.components().next())
                            .is_some_and(|name| {
                                name.as_os_str()
                                    .to_string_lossy()
                                    .starts_with("launch-head-")
                            });
                        if done == Some(reference.as_str()) && !head {
                            root.state = "done".into();
                            folder_done_at = root.done_at_ms;
                        }
                        if roots.insert(root.path.clone(), root).is_some() {
                            return Err("duplicate OpenCode billing folder".into());
                        }
                    }
                }
                continue;
            };
            if !name.starts_with("launch-") || Path::new(name).components().count() != 1 {
                continue;
            }
            let head = name.starts_with("launch-head-");
            let tree = if head {
                self.module_root.join(name)
            } else {
                self.directory.join(name)
            };
            // Existence checks validate store-derived paths; no directory is scanned.
            // Legacy worker trees outside the billing directory are not declared.
            if !tree.exists() {
                continue;
            }
            let path = tree.join("data/opencode");
            if !path.exists() {
                return Err(
                    format!("OpenCode billing data folder missing: {}", path.display()).into(),
                );
            }
            let path = path.canonicalize()?;
            let expected = if head {
                self.module_root.join(name).join("data/opencode")
            } else {
                self.directory.join(name).join("data/opencode")
            };
            if path != expected {
                return Err("OpenCode billing folder contains a symlink".into());
            }
            let previous = previous_paths.get(&(path.as_path(), reference.as_str()));
            let timestamp = if head {
                None
            } else {
                previous.and_then(|root| root.done_at_ms)
            };
            if done == Some(reference.as_str()) {
                folder_done_at = timestamp;
            }
            let root = Root {
                path: path.clone(),
                session_ref: reference.clone(),
                owner_principal: session.owner_principal()?,
                state: if timestamp.is_some() || (!head && done == Some(reference.as_str())) {
                    "done"
                } else {
                    "active"
                }
                .into(),
                done_at_ms: timestamp,
            };
            if roots.insert(path, root).is_some() {
                return Err("duplicate OpenCode billing folder".into());
            }
        }
        // A rebuilt return removes the closed runner record at activation. Keep its
        // already-published entry while the rebuilt copy waits for re-admission.
        for (reference, (native, seq)) in pending_returns {
            let Some(previous) =
                previous_shared.get(&(self.heads.path.as_path(), reference.as_str()))
            else {
                continue;
            };
            if previous.session == native && previous.imported_through_seq == Some(seq) {
                copies.remove(&reference);
                shared
                    .entry(&self.heads.path)
                    .or_default()
                    .push((**previous).clone());
            }
        }
        for (reference, copy) in copies {
            let Some(path) =
                self.shared_path(copy.content.as_ref().and_then(ContentLocator::server))
            else {
                continue;
            };
            let owner_principal = match copy.caller_principal {
                Principal::Direct => crate::MODULE_ID.to_owned(),
                Principal::Reserved { module_id } => module_id,
                Principal::Unverified => return Err("scenario copy owner is not attested".into()),
            };
            shared.entry(path).or_default().push(SharedSession {
                session: copy.native,
                session_ref: reference,
                owner_principal,
                state: "active".into(),
                done_at_ms: None,
                imported_through_seq: Some(copy.imported_through_seq),
            });
        }
        // A fork's child is done once the fork has finished, in its parent's store.
        for fork in forks {
            let server = fork
                .content
                .as_ref()
                .and_then(ContentLocator::server)
                .or_else(|| session_servers.get(fork.parent.as_str()).copied());
            let Some(path) = self.shared_path(server) else {
                continue;
            };
            let timestamp = previous_shared
                .get(&(path, fork.fork_id.as_str()))
                .and_then(|item| item.done_at_ms);
            shared.entry(path).or_default().push(SharedSession {
                session: fork.child,
                session_ref: fork.fork_id,
                owner_principal: fork.owner_principal,
                state: if timestamp.is_some() || fork.finished {
                    "done"
                } else {
                    "active"
                }
                .into(),
                done_at_ms: timestamp,
                imported_through_seq: None,
            });
        }
        let mut entries: Vec<Entry> = roots.into_values().map(Entry::Folder).collect();
        // A missing or redirected store is never declared. Check each path on its
        // own so a workers-store problem cannot suppress the heads declaration.
        let mut missing_worker_store = false;
        for (expected, mut sessions) in shared {
            if !expected.canonicalize().is_ok_and(|path| path == expected) {
                missing_worker_store |= expected == self.workers.path;
                continue;
            }
            sessions.sort_by(|a, b| a.session_ref.cmp(&b.session_ref));
            entries.push(Entry::Shared(Shared {
                path: expected.to_owned(),
                kind: "shared".into(),
                sessions,
            }));
        }
        let mut next = Document {
            version: 1,
            roots: entries,
        };
        if let Some((reference, native, seq)) = required_return {
            let same_entry = previous_shared
                .get(&(self.heads.path.as_path(), reference))
                .is_some_and(|item| item.session == native);
            let present = next.shared_stores().any(|store| {
                store.path == self.heads.path
                    && store.sessions.iter().any(|item| {
                        item.session_ref == reference
                            && item.session == native
                            && item.imported_through_seq == Some(seq)
                    })
            });
            if !same_entry || !present {
                return Err("the returning OpenCode session's cutoff cannot be published without changing its billing identity or decreasing its cutoff".into());
            }
        }
        // Take the timestamp only after collecting the snapshot and resolving paths,
        // immediately before the write that first publishes the finished session.
        let now = clock();
        for entry in &mut next.roots {
            match entry {
                Entry::Folder(root) => {
                    if root.state == "done" && root.done_at_ms.is_none() {
                        root.done_at_ms = Some(now);
                        if done == Some(root.session_ref.as_str()) {
                            folder_done_at = root.done_at_ms;
                        }
                    }
                }
                Entry::Shared(shared) => {
                    for item in &mut shared.sessions {
                        if item.state == "done" && item.done_at_ms.is_none() {
                            item.done_at_ms = Some(now);
                        }
                    }
                }
            }
        }
        // A timestamp from a dropped entry cannot authorize an erase. Astrocyte
        // may not have read the rows while that store was missing from the file.
        let done_at = folder_done_at.or_else(|| {
            next.shared_sessions()
                .find(|item| done == Some(item.session_ref.as_str()))
                .and_then(|item| item.done_at_ms)
        });
        if document != next || !self.directory.join("roots.json").exists() {
            self.write(&serde_json::to_vec(&next)?, install)?;
            #[cfg(any(test, feature = "test-seams"))]
            self.publish_writes
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        *self.published.lock().unwrap_or_else(|p| p.into_inner()) = Published {
            document: next,
            missing_worker_store,
        };
        Ok(done_at)
    }

    fn write(
        &self,
        bytes: &[u8],
        install: impl FnOnce(&Path) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let temporary = self
            .directory
            .join(format!(".roots-{}.tmp", uuid::Uuid::new_v4()));
        let result = (|| -> Result<(), Error> {
            #[cfg(unix)]
            let mut options = std::fs::OpenOptions::new();
            #[cfg(windows)]
            let mut options = broca_owner_only::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
            }
            let mut file = options.open(&temporary)?;
            file.write_all(bytes)?;
            file.sync_all()?;
            install(&temporary)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(temporary);
        }
        result
    }

    async fn permits(&self, done_at: u64, now: u64) -> bool {
        self.permits_with(done_at, now, |watermark| {
            watermark >= done_at.saturating_add(GRACE_MS)
        })
        .await
    }

    async fn permits_with(&self, done_at: u64, now: u64, covers: impl Fn(u64) -> bool) -> bool {
        // The watcher wakes every second and on delivery receipt changes. One answer,
        // a refusal or an unreachable Astrocyte included, serves every folder for
        // `WATERMARK_REUSE_MS`.
        let mut cached = self.watermark.lock().await;
        if cached
            .0
            .is_some_and(|last| now >= last && now - last < WATERMARK_REUSE_MS)
        {
            return cached.1.is_some_and(covers);
        }
        cached.0 = Some(now);
        let Some(transport) = &self.transport else {
            cached.1 = None;
            tracing::info!(target: "runner", "Astrocyte unavailable; keeping OpenCode folder until next retention sweep");
            return false;
        };
        let request = serde_json::to_vec(&json!({"method":"watermark.get","params":{}}))
            .expect("JSON request");
        let response =
            tokio::time::timeout(REQUEST_BUDGET, transport.request(request, REQUEST_BUDGET)).await;
        // Astrocyte's management surface wraps every answer in `result`.
        let watermark = match response {
            Ok(Ok(bytes)) => serde_json::from_slice::<Value>(&bytes)
                .ok()
                .and_then(|v| v["result"]["watermark_ms"].as_u64()),
            _ => None,
        };
        cached.1 = watermark;
        if watermark.is_some_and(covers) {
            return true;
        }
        tracing::info!(target: "runner", ?watermark, done_at_ms = done_at, "Astrocyte watermark not ready; keeping OpenCode folder until next retention sweep");
        false
    }

    fn health(&self, now: u64) -> Option<(String, &'static str, BillingHealth)> {
        let published = self.published.lock().unwrap_or_else(|p| p.into_inner());
        if published.missing_worker_store {
            return Some((
                format!(
                    "OpenCode 2 workers billing store is unavailable: {}",
                    self.workers.path.display()
                ),
                "The OpenCode workers' billing store is unavailable",
                BillingHealth::WorkersStoreClosed,
            ));
        }
        let document = &published.document;
        let overdue =
            |done: Option<u64>| done.is_some_and(|done| now.saturating_sub(done) > OVERDUE_MS);
        (document.folders().any(|root| overdue(root.done_at_ms))
            || document
                .shared_sessions()
                .any(|item| overdue(item.done_at_ms)))
        .then(|| {
            (
                "OpenCode billing erasure has waited over 24 hours for Astrocyte".into(),
                "OpenCode billing data is overdue for cleanup",
                BillingHealth::OpenCodeCleanup,
            )
        })
    }
}

/// The module that started `session`, as the bare module id the roots file records.
pub(super) fn owner_principal(session: &SessionRecord) -> Result<String, Error> {
    declared_part(session).owner_principal()
}

mod tracker_catalog;
pub(super) use tracker_catalog::TrackerCatalog;
#[cfg(any(test, feature = "test-seams"))]
pub use tracker_catalog::TrackerInstallation;

/// The observation that selected the billing health detail and summary.
pub enum BillingHealth {
    WorkersStoreClosed,
    HostCleanup,
    OpenCodeCleanup,
}

impl Runner {
    /// Keep a daemon catalog watch even when no session is asking for tool discovery.
    pub fn watch_tracker_catalog(&self, connection: std::path::PathBuf) {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            self.tracker_catalog.get_or_init(|| {
                TrackerCatalog::start(&runtime, connection, self.daemon_upgrade.clone())
            });
        }
    }

    /// Only a live catalog listing that omits Astrocyte permits cleanup without it.
    pub fn tracker_absent(&self) -> bool {
        self.tracker_catalog
            .get()
            .is_some_and(|catalog| catalog.absent(&self.daemon_upgrade))
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn watch_tracker_catalog_for_test(
        &self,
    ) -> tokio::sync::watch::Sender<(u64, TrackerInstallation)> {
        let (source, catalog) = TrackerCatalog::channel();
        assert!(self.tracker_catalog.set(catalog).is_ok());
        source
    }

    /// Publish a quiescent session as done before checking whether it can be erased.
    pub async fn billing_permits_shared_retirement(
        &self,
        reference: &str,
        role: ServerRole,
    ) -> Result<bool, Error> {
        let billing = self
            .billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        // Use the in-memory copy of the last published `roots.json`. Once a session
        // is marked done there, its timestamp stays fixed while it remains listed.
        // Publishing again would read every session record for each waiting session
        // on every retention pass. The sweep still refreshes the publication at the
        // start of each pass, so a dropped store is absent before its sessions are
        // checked.
        let published = billing.as_ref().and_then(|billing| {
            billing
                .published
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .document
                .shared_sessions()
                .find(|item| item.session_ref == reference && item.state == "done")
                .and_then(|item| item.done_at_ms)
        });
        let done_at = match published {
            Some(done_at) => Some(done_at),
            None => self.publish_billing(Some(reference))?,
        };
        if done_at.is_some() && self.tracker_absent() {
            return Ok(true);
        }
        match (billing, done_at) {
            // Give the workers-store reader its full visibility grace period. Preserve
            // explicit heads release's existing strict watermark, which assumes the
            // reader has already accounted for that grace period.
            (Some(billing), Some(done_at)) if role == ServerRole::Workers => {
                Ok(billing.permits(done_at, self.now()).await)
            }
            (Some(billing), Some(done_at)) => Ok(billing
                .permits_with(done_at, self.now(), |watermark| watermark > done_at)
                .await),
            _ => Ok(false),
        }
    }

    pub fn billing_allows_worker_delivery(&self, reference: &str, native: &str) -> bool {
        let billing = self
            .billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let Some(billing) = billing else {
            return false;
        };
        let declared = || {
            billing
                .published
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .document
                .shared_stores()
                .find(|store| store.path == billing.workers.path)
                .is_some_and(|store| {
                    store
                        .sessions
                        .iter()
                        .any(|item| item.session_ref == reference && item.session == native)
                })
        };
        if declared() {
            return true;
        }
        // Refresh on a retry so a repaired store does not need another send or sweep.
        match self.publish_billing(None) {
            Ok(_) => declared(),
            Err(error) => {
                tracing::warn!(target: "runner", %error, "worker prompt is waiting for billing publication");
                false
            }
        }
    }

    /// With the session lock still held, wait for the publication covering this write.
    /// Different sessions can share a snapshot, but the lock keeps a later change to
    /// the same session from overtaking a declaration the next publication may need.
    /// Retention sweeps reconcile writes that missed this call. The comparison runs
    /// before the future is built, and the wait is boxed, so the large send and install
    /// futures that await it don't grow by the publication's state (a Pi install test
    /// overflowed its 2 MiB test stack when they did).
    pub(super) fn publish_billing_change<'a>(
        &'a self,
        before: Option<DeclaredPart>,
        session: &SessionRecord,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        if before == Some(declared_part(session)) {
            return Box::pin(std::future::ready(Ok(())));
        }
        let billing = self
            .billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        Box::pin(async move {
            if let Some(billing) = billing {
                billing.refresh(&self.store, &self.clock).await?;
            }
            Ok(())
        })
    }

    pub fn enable_billing(
        &self,
        module_root: &Path,
        transport: Option<Arc<dyn Transport>>,
    ) -> Result<(), Error> {
        #[cfg(feature = "test-support")]
        let transport = std::env::var_os("THALAMUS_TEST_READER_WATERMARK_FILE")
            .map(|path| Arc::new(TestReader(path.into())) as Arc<dyn Transport>)
            .or(transport);
        let billing = Arc::new(Billing::open(module_root, transport)?);
        *self.billing.write().unwrap_or_else(|p| p.into_inner()) = Some(billing);
        self.publish_billing(None)?;
        Ok(())
    }

    pub fn publish_billing(&self, done: Option<&str>) -> Result<Option<u64>, Error> {
        let billing = self
            .billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        match billing {
            Some(billing) => self
                .store
                .publish_billing(&billing, done, None, self.clock.as_ref()),
            None => Ok(None),
        }
    }

    pub(crate) fn publish_return_billing_cut(
        &self,
        reference: &str,
        native: &str,
        seq: u64,
    ) -> Result<(), Error> {
        let billing = self
            .billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .ok_or("OpenCode billing is not configured")?;
        self.store.publish_billing(
            &billing,
            None,
            Some((reference, native, seq)),
            self.clock.as_ref(),
        )?;
        Ok(())
    }

    /// A finished fork's child can be deleted after it is published done and any
    /// installed Tracker has had a chance to read it, with the usual watermark grace.
    /// A child that was never published done is kept.
    pub async fn billing_permits_fork_delete(&self, fork_id: &str) -> Result<bool, Error> {
        let done_at = self.publish_billing(Some(fork_id))?;
        let billing = self
            .billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        Ok(match (billing, done_at) {
            (Some(_), Some(_)) if self.tracker_absent() => true,
            (Some(billing), Some(done_at)) => billing.permits(done_at, self.now()).await,
            _ => false,
        })
    }

    /// Drop the cached watermark answer, so the next erasure check asks Astrocyte again
    /// instead of waiting out [`WATERMARK_REUSE_MS`].
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn billing_watermark_forget(&self) {
        let billing = self
            .billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if let Some(billing) = billing {
            *billing.watermark.lock().await = (None, None);
        }
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn billing_health_reason(&self) -> Option<String> {
        self.billing_health().map(|(detail, _)| detail)
    }

    pub fn billing_health(&self) -> Option<(String, &'static str)> {
        self.billing_health_facts()
            .map(|(detail, summary, _)| (detail, summary))
    }

    pub fn billing_health_facts(&self) -> Option<(String, &'static str, BillingHealth)> {
        let now = self.now();
        if self
            .store
            .policy_host_cleanup_overdue(now.saturating_sub(OVERDUE_MS))
            .unwrap_or(false)
        {
            return Some((
                "a retired session's host copy has waited over 24 hours for cleanup".into(),
                "A retired session is overdue for cleanup on its host",
                BillingHealth::HostCleanup,
            ));
        }
        self.billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(|billing| billing.health(now))
    }

    pub(super) fn billing_waiting(&self, reference: &str, lineage: &str) -> Option<u64> {
        if self
            .store
            .snapshot(reference, |tx| tx.cleanup_pending(lineage))
            .ok()?
            != [false, false, true]
        {
            return None;
        }
        let billing = self
            .billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()?;
        let published = billing.published.lock().unwrap_or_else(|p| p.into_inner());
        published.document.done_at(reference)
    }

    pub(super) async fn billing_permits_delete(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<bool, Error> {
        let done_at = self.publish_billing(Some(reference))?;
        if self.tracker_absent() {
            return Ok(true);
        }
        let billing = self
            .billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        match (billing, done_at) {
            (Some(billing), Some(done_at)) => Ok(billing.permits(done_at, self.now()).await),
            // A shared OpenCode 2 session that was never declared done (billing isn't
            // configured, or the store isn't there) keeps its rows: they may hold calls
            // Astrocyte has never read.
            _ if session.harness == crate::runner::host::OPENCODE2 => Ok(false),
            // Legacy workers (and folders already gone) have no billing entry.
            _ => Ok(true),
        }
    }
}
