//! OpenCode billing declarations and the read-watermark fence on folder erasure.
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

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Document {
    version: u32,
    roots: Vec<Root>,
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
        let directory = crate::opencode::worker_directory(module_root)?;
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
        done: Option<&str>,
        clock: &dyn Fn() -> u64,
    ) -> Result<Option<u64>, Error> {
        let mut document = self.document.lock().unwrap_or_else(|p| p.into_inner());
        let mut roots = BTreeMap::new();
        let mut done_at = None;
        for (reference, session) in sessions {
            let Some(host) = &session.host else {
                // Restarting a host to apply a changed plan clears its handle until
                // relaunch succeeds. Keep its last store-derived declaration meanwhile.
                for previous in document
                    .roots
                    .iter()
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
                .roots
                .iter()
                .find(|root| root.path == path && root.session_ref == reference);
            let timestamp = if head {
                None
            } else {
                previous.and_then(|root| root.done_at_ms)
            };
            if done == Some(reference.as_str()) {
                done_at = timestamp;
            }
            let owner = match &session.owner.principal {
                Principal::Reserved { module_id } => module_id.clone(),
                Principal::Direct => crate::MODULE_ID.to_owned(),
                Principal::Unverified => {
                    return Err("OpenCode billing owner is not attested".into())
                }
            };
            let root = Root {
                path: path.clone(),
                session_ref: reference.clone(),
                owner_principal: owner,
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
        let mut next = Document {
            version: 1,
            roots: roots.into_values().collect(),
        };
        // Take the timestamp only after collecting the snapshot and resolving paths,
        // immediately before the write that first publishes the finished folder.
        for root in &mut next.roots {
            if root.state == "done" && root.done_at_ms.is_none() {
                root.done_at_ms = Some(clock());
                done_at = root.done_at_ms;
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
        self.document
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .roots
            .iter()
            .any(|root| {
                root.done_at_ms.is_some_and(|done| {
                    now >= done.saturating_add(GRACE_MS).saturating_add(OVERDUE_MS)
                })
            })
            .then(|| {
                "OpenCode billing folder erasure has waited over 24 hours for Astrocyte".into()
            })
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
        document
            .roots
            .iter()
            .find(|root| root.session_ref == reference)?
            .done_at_ms
    }

    pub(super) async fn billing_permits_delete(&self, reference: &str) -> Result<bool, Error> {
        let done_at = self.publish_billing(Some(reference))?;
        let billing = self
            .billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        match (billing, done_at) {
            (Some(billing), Some(done_at)) => Ok(billing.permits(done_at, self.now()).await),
            // Legacy workers (and folders already gone) have no billing entry.
            _ => Ok(true),
        }
    }
}
