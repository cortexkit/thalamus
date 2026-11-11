//! OpenCode billing declarations and the read-watermark fence on erasure.
//!
//! The roots file follows Astrocyte's contract for Thalamus's OpenCode sessions
//! (`docs/thalamus-opencode-sessions-contract.md` in astrocyte, version 1): one entry per
//! private server's data folder, and one `kind: "shared"` entry for the shared
//! OpenCode 2 server's store, listing that store's sessions. A finished session is
//! marked `done`, and its folder or its rows in the shared store are erased only once
//! Astrocyte's read watermark is past its `done_at_ms` plus the grace period.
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
/// How long one watermark answer serves, whatever it said. The retention watcher ticks
/// every second, and a folder is erased only a grace period after its run, so asking
/// once a minute delays no erasure that matters and never loops on a refusal.
const WATERMARK_REUSE_MS: u64 = GRACE_MS;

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

    fn shared_sessions(&self) -> impl Iterator<Item = &SharedSession> {
        self.roots.iter().flat_map(|entry| match entry {
            Entry::Shared(shared) => shared.sessions.as_slice(),
            Entry::Folder(_) => &[],
        })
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
pub(crate) struct ForkItem {
    /// The child session's OpenCode id.
    pub(crate) child: String,
    pub(crate) fork_id: String,
    /// The head's owner, as the bare module id the roots file records.
    pub(crate) owner_principal: String,
    /// The fork takes no more questions and has none in flight.
    pub(crate) finished: bool,
}

/// Where the shared OpenCode 2 server keeps its store, under the module root.
const SHARED_STORE: &str = "opencode2-server/data/opencode";

/// The folder the published roots file lives in, created owner-only on first use.
fn sessions_directory(root: &Path) -> std::io::Result<PathBuf> {
    let directory = root.join("opencode-sessions");
    std::fs::create_dir_all(&directory)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(directory)
}

pub(crate) struct Billing {
    module_root: PathBuf,
    directory: PathBuf,
    document: Mutex<Document>,
    transport: Option<Arc<dyn Transport>>,
    watermark: tokio::sync::Mutex<(Option<u64>, Option<u64>)>,
}

impl Billing {
    fn open(module_root: &Path, transport: Option<Arc<dyn Transport>>) -> Result<Self, Error> {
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
        Ok(Self {
            module_root: module_root.canonicalize()?,
            directory,
            document: Mutex::new(document),
            transport,
            watermark: tokio::sync::Mutex::new((None, None)),
        })
    }

    /// Called under the store's writer fence. The file remembers only publication
    /// timestamps; membership and ownership always come from the runner's records.
    pub(crate) fn publish(
        &self,
        sessions: Vec<(String, SessionRecord)>,
        forks: Vec<ForkItem>,
        copies: Vec<super::store::scenario_copies::Copy>,
        done: Option<&str>,
        clock: &dyn Fn() -> u64,
    ) -> Result<Option<u64>, Error> {
        let mut document = self.document.lock().unwrap_or_else(|p| p.into_inner());
        let mut roots = BTreeMap::new();
        let mut done_at = None;
        let mut shared: Vec<SharedSession> = Vec::new();
        let mut copies: BTreeMap<_, _> = copies
            .into_iter()
            .map(|copy| (copy.session_ref.clone(), copy))
            .collect();
        for (reference, session) in sessions {
            if session.harness == crate::opencode2::HARNESS {
                // OpenCode's own id: the live handle's, else the one published before
                // (a host being relaunched has no handle until it is back).
                let Some(native) = session
                    .host
                    .as_ref()
                    .map(|host| host.native_id.0.clone())
                    .or_else(|| copies.get(&reference).map(|copy| copy.native.clone()))
                    .or_else(|| {
                        document
                            .shared_sessions()
                            .find(|item| item.session_ref == reference)
                            .map(|item| item.session.clone())
                    })
                else {
                    continue;
                };
                let previous = document
                    .shared_sessions()
                    .find(|item| item.session_ref == reference);
                // A head's session is the head's; it is never finished here.
                let timestamp = previous
                    .filter(|_| !session.head)
                    .and_then(|item| item.done_at_ms);
                if done == Some(reference.as_str()) && !session.head {
                    done_at = timestamp;
                }
                shared.push(SharedSession {
                    session: native,
                    session_ref: reference.clone(),
                    owner_principal: owner_principal(&session)?,
                    state: if timestamp.is_some()
                        || (!session.head && done == Some(reference.as_str()))
                    {
                        "done"
                    } else {
                        "active"
                    }
                    .into(),
                    done_at_ms: timestamp,
                    imported_through_seq: copies
                        .remove(&reference)
                        .map(|copy| copy.imported_through_seq),
                });
                continue;
            }
            let Some(host) = &session.host else {
                // Restarting a host to apply a changed plan clears its handle until
                // relaunch succeeds. Keep its last store-derived declaration meanwhile.
                for previous in document
                    .folders()
                    .filter(|root| root.session_ref == reference)
                {
                    if previous.path.exists() {
                        let mut root = previous.clone();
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
                            done_at = root.done_at_ms;
                        }
                        if roots.insert(root.path.clone(), root).is_some() {
                            return Err("duplicate OpenCode billing folder".into());
                        }
                    }
                }
                continue;
            };
            let name = &host.host.id.0;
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
            let previous = document
                .folders()
                .find(|root| root.path == path && root.session_ref == reference);
            let timestamp = if head {
                None
            } else {
                previous.and_then(|root| root.done_at_ms)
            };
            if done == Some(reference.as_str()) {
                done_at = timestamp;
            }
            let root = Root {
                path: path.clone(),
                session_ref: reference.clone(),
                owner_principal: owner_principal(&session)?,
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
        for (reference, copy) in copies {
            let owner_principal = match copy.caller_principal {
                Principal::Direct => crate::MODULE_ID.to_owned(),
                Principal::Reserved { module_id } => module_id,
                Principal::Unverified => return Err("scenario copy owner is not attested".into()),
            };
            shared.push(SharedSession {
                session: copy.native,
                session_ref: reference,
                owner_principal,
                state: "active".into(),
                done_at_ms: None,
                imported_through_seq: Some(copy.imported_through_seq),
            });
        }
        // A fork's child is done once the fork has finished; `done` naming a fork only
        // asks when it was first published done.
        for fork in forks {
            let timestamp = document
                .shared_sessions()
                .find(|item| item.session_ref == fork.fork_id)
                .and_then(|item| item.done_at_ms);
            if done == Some(fork.fork_id.as_str()) {
                done_at = timestamp;
            }
            shared.push(SharedSession {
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
        // The shared store is declared while it holds a session of ours and exists.
        // It is resolved like a folder, so a symlink can't point the entry elsewhere.
        if !shared.is_empty() {
            let expected = self.module_root.join(SHARED_STORE);
            if let Ok(path) = expected.canonicalize() {
                if path != expected {
                    return Err("the shared OpenCode 2 store's path contains a symlink".into());
                }
                shared.sort_by(|a, b| a.session_ref.cmp(&b.session_ref));
                entries.push(Entry::Shared(Shared {
                    path,
                    kind: "shared".into(),
                    sessions: shared,
                }));
            }
        }
        let mut next = Document {
            version: 1,
            roots: entries,
        };
        // Take the timestamp only after collecting the snapshot and resolving paths,
        // immediately before the write that first publishes the finished session.
        let now = clock();
        for entry in &mut next.roots {
            match entry {
                Entry::Folder(root) => {
                    if root.state == "done" && root.done_at_ms.is_none() {
                        root.done_at_ms = Some(now);
                        if done == Some(root.session_ref.as_str()) {
                            done_at = root.done_at_ms;
                        }
                    }
                }
                Entry::Shared(shared) => {
                    for item in &mut shared.sessions {
                        if item.state == "done" && item.done_at_ms.is_none() {
                            item.done_at_ms = Some(now);
                            if done == Some(item.session_ref.as_str()) {
                                done_at = item.done_at_ms;
                            }
                        }
                    }
                }
            }
        }
        if *document != next || !self.directory.join("roots.json").exists() {
            self.write(&next)?;
            *document = next;
        }
        Ok(done_at)
    }

    fn write(&self, document: &Document) -> Result<(), Error> {
        let temporary = self
            .directory
            .join(format!(".roots-{}.tmp", uuid::Uuid::new_v4()));
        let result = (|| -> Result<(), Error> {
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
            }
            let mut file = options.open(&temporary)?;
            file.write_all(&serde_json::to_vec(document)?)?;
            file.sync_all()?;
            std::fs::rename(&temporary, self.directory.join("roots.json"))?;
            std::fs::File::open(&self.directory)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(temporary);
        }
        result
    }

    async fn permits(&self, done_at: u64, now: u64) -> bool {
        // The watcher wakes every second and on delivery receipt changes. One answer,
        // a refusal or an unreachable Astrocyte included, serves every folder for
        // `WATERMARK_REUSE_MS`.
        let mut cached = self.watermark.lock().await;
        if cached
            .0
            .is_some_and(|last| now >= last && now - last < WATERMARK_REUSE_MS)
        {
            return cached
                .1
                .is_some_and(|watermark| watermark >= done_at.saturating_add(GRACE_MS));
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
        if watermark.is_some_and(|watermark| watermark >= done_at.saturating_add(GRACE_MS)) {
            return true;
        }
        tracing::info!(target: "runner", ?watermark, done_at_ms = done_at, "Astrocyte watermark not ready; keeping OpenCode folder until next retention sweep");
        false
    }

    fn health_reason(&self, now: u64) -> Option<String> {
        let document = self.document.lock().unwrap_or_else(|p| p.into_inner());
        let overdue = |done: Option<u64>| {
            done.is_some_and(|done| now >= done.saturating_add(GRACE_MS).saturating_add(OVERDUE_MS))
        };
        (document.folders().any(|root| overdue(root.done_at_ms))
            || document
                .shared_sessions()
                .any(|item| overdue(item.done_at_ms)))
        .then(|| "OpenCode billing erasure has waited over 24 hours for Astrocyte".into())
    }
}

/// The module that started `session`, as the bare module id the roots file records.
pub(super) fn owner_principal(session: &SessionRecord) -> Result<String, Error> {
    match &session.owner.principal {
        Principal::Reserved { module_id } => Ok(module_id.clone()),
        Principal::Direct => Ok(crate::MODULE_ID.to_owned()),
        Principal::Unverified => Err("OpenCode billing owner is not attested".into()),
    }
}

impl Runner {
    pub(crate) fn enable_billing(
        &self,
        module_root: &Path,
        transport: Option<Arc<dyn Transport>>,
    ) -> Result<(), Error> {
        let billing = Arc::new(Billing::open(module_root, transport)?);
        *self.billing.write().unwrap_or_else(|p| p.into_inner()) = Some(billing);
        self.publish_billing(None)?;
        Ok(())
    }

    pub(super) fn publish_billing(&self, done: Option<&str>) -> Result<Option<u64>, Error> {
        let billing = self
            .billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        match billing {
            Some(billing) => self
                .store
                .publish_billing(&billing, done, self.clock.as_ref()),
            None => Ok(None),
        }
    }

    /// Whether fork `fork_id`'s child session may be deleted: the fork has finished, its
    /// item was published done, and Astrocyte's read watermark is at least that time plus
    /// the grace period. A child never declared done (billing isn't configured, or the
    /// shared store isn't there) is kept: its rows may hold calls Astrocyte never read.
    pub(super) async fn billing_permits_fork_delete(&self, fork_id: &str) -> Result<bool, Error> {
        let done_at = self.publish_billing(Some(fork_id))?;
        let billing = self
            .billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        Ok(match (billing, done_at) {
            (Some(billing), Some(done_at)) => billing.permits(done_at, self.now()).await,
            _ => false,
        })
    }

    /// Drop the cached watermark answer, so the next erasure check asks Astrocyte again
    /// instead of waiting out [`WATERMARK_REUSE_MS`].
    #[cfg(test)]
    pub(crate) async fn billing_watermark_forget(&self) {
        let billing = self
            .billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if let Some(billing) = billing {
            *billing.watermark.lock().await = (None, None);
        }
    }

    pub(crate) fn billing_health_reason(&self) -> Option<String> {
        self.billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(|billing| billing.health_reason(self.now()))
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
        let document = billing.document.lock().unwrap_or_else(|p| p.into_inner());
        document.done_at(reference)
    }

    pub(super) async fn billing_permits_delete(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<bool, Error> {
        let done_at = self.publish_billing(Some(reference))?;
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
            _ if session.harness == crate::opencode2::HARNESS => Ok(false),
            // Legacy workers (and folders already gone) have no billing entry.
            _ => Ok(true),
        }
    }
}
