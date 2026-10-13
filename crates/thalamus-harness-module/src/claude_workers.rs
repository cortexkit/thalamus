//! Declare private worker transcripts for Astrocyte, the usage reader, using its v1
//! roots format. Retain finished transcripts until its read acknowledgement or the cap.
use crate::Error;
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};
use thalamus_harness::ledger::Timestamp;
use uuid::Uuid;

const HOUR_MS: u64 = 3_600_000;
const WEEK_MS: u64 = 7 * 24 * HOUR_MS;

#[derive(Clone, Serialize, Deserialize)]
pub struct Root {
    pub worker_id: String,
    pub path: PathBuf,
    pub work_class: String,
    pub state: String,
    pub done_at_ms: Option<u64>,
    pub account_ref: Option<String>,
}
#[derive(Clone, Serialize, Deserialize)]
struct Roots {
    version: u32,
    roots: Vec<Root>,
}
#[derive(Deserialize)]
struct Acks {
    version: u32,
    read_through: Vec<Ack>,
}
#[derive(Deserialize)]
struct Ack {
    worker_id: String,
    at_ms: u64,
}

pub struct Workers {
    parent: PathBuf,
    ack: PathBuf,
    roots: Roots,
}

pub(crate) fn private_dir(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true).mode(0o700).create(path)?;
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(std::io::Error::other(
            "private directory is not a real directory",
        ));
    }
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
}

impl Workers {
    pub fn open(module_data: &Path) -> Result<Self, Error> {
        let parent = module_data.join("claude-workers");
        private_dir(&parent)?;
        let parent = parent.canonicalize()?;
        // The descriptor selects this module's data directory; Astrocyte owns its
        // adjacent ack directory and the harness only reads it.
        let ack = module_data
            .parent()
            .ok_or("module data has no parent")?
            .join("astrocyte/acks/claude-workers.json");
        let roots = match fs::read(parent.join("roots.json")) {
            Ok(bytes) => serde_json::from_slice::<Roots>(&bytes)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Roots {
                version: 1,
                roots: vec![],
            },
            Err(e) => return Err(e.into()),
        };
        if roots.version != 1 {
            return Err("unsupported worker roots version".into());
        }
        let this = Self { parent, ack, roots };
        for root in &this.roots.roots {
            this.validate(root)?;
        }
        Ok(this)
    }
    fn validate(&self, root: &Root) -> Result<(), Error> {
        let hex = root
            .worker_id
            .strip_prefix("w-")
            .ok_or("invalid worker id")?;
        if hex.len() != 32
            || !hex
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
            || root.path != self.parent.join(&root.worker_id)
            || root.work_class != "claude-code-worker"
            || root.account_ref.is_some()
            || !matches!(
                (root.state.as_str(), root.done_at_ms),
                ("active", None) | ("done", Some(_))
            )
        {
            return Err("invalid worker root".into());
        }
        if root.path.exists() && root.path.canonicalize()? != root.path {
            return Err("worker root resolves outside its declared directory".into());
        }
        Ok(())
    }
    fn save(&mut self, roots: Roots) -> Result<(), Error> {
        use std::os::unix::fs::OpenOptionsExt;
        let path = self.parent.join("roots.json");
        let tmp = self.parent.join(format!(".roots-{}.tmp", Uuid::new_v4()));
        let result = (|| -> Result<(), Error> {
            let mut file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&tmp)?;
            let mut bytes = serde_json::to_vec_pretty(&roots)?;
            bytes.push(b'\n');
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::rename(&tmp, &path)?;
            fs::File::open(&self.parent)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(tmp);
        }
        result?;
        self.roots = roots;
        Ok(())
    }
    pub fn create(&mut self) -> Result<Root, Error> {
        let worker_id = format!("w-{}", Uuid::new_v4().simple());
        let root = Root {
            path: self.parent.join(&worker_id),
            worker_id,
            work_class: "claude-code-worker".into(),
            state: "active".into(),
            done_at_ms: None,
            account_ref: None,
        };
        private_dir(&root.path)?;
        let mut roots = self.roots.clone();
        roots.roots.push(root.clone());
        if let Err(error) = self.save(roots) {
            let _ = fs::remove_dir(&root.path);
            return Err(error);
        }
        Ok(root)
    }
    pub fn done(&mut self, id: &str, now: Timestamp) -> Result<(), Error> {
        let mut roots = self.roots.clone();
        let root = roots
            .roots
            .iter_mut()
            .find(|r| r.worker_id == id)
            .ok_or("unknown worker")?;
        if root.state == "done" {
            return Ok(());
        }
        root.state = "done".into();
        root.done_at_ms = Some(now.0);
        self.save(roots)
    }
    /// Run only after process-record recovery has stopped leftover workers and no
    /// live records remain. Persisted active roots then refer to confirmed dead workers.
    pub fn recover(&mut self, now: Timestamp) -> Result<(), Error> {
        let ids: Vec<_> = self
            .roots
            .roots
            .iter()
            .filter(|r| r.state == "active")
            .map(|r| r.worker_id.clone())
            .collect();
        for id in ids {
            self.done(&id, now)?;
        }
        Ok(())
    }
    pub fn collect(&mut self, now: Timestamp) -> Result<(), Error> {
        let acks = fs::read(&self.ack)
            .ok()
            .and_then(|b| serde_json::from_slice::<Acks>(&b).ok())
            .filter(|a| a.version == 1);
        let mut roots = self.roots.clone();
        let mut deleted = Vec::new();
        for root in &roots.roots {
            self.validate(root)?;
            let Some(done) = root.done_at_ms else {
                continue;
            };
            let acknowledged = acks.as_ref().is_some_and(|a| {
                a.read_through
                    .iter()
                    .any(|ack| ack.worker_id == root.worker_id && ack.at_ms >= done)
            });
            let age = now.0.saturating_sub(done);
            if (acknowledged && age >= HOUR_MS) || age >= WEEK_MS {
                match fs::remove_dir_all(&root.path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
                deleted.push(root.worker_id.clone());
            }
        }
        if !deleted.is_empty() {
            roots.roots.retain(|r| !deleted.contains(&r.worker_id));
            self.save(roots)?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "claude_workers_tests.rs"]
mod tests;
