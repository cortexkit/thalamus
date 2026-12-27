//! Claude Code billing declarations and cleanup of finished sessions' folders.
//!
//! Astrocyte bills a session's model calls by reading its private config folder
//! (`CLAUDE_CONFIG_DIR`), which it finds in the roots file kept here,
//! `<module root>/claude-code/roots.json`. The version 1 roots file follows these rules:
//!
//! - a session's entry is written before its first `claude` process starts, and stays
//!   `active` while the session may still write; a head is never anything else;
//! - a session the runner retires for good becomes `done`, with `done_at_ms` the time of
//!   the write that first says so;
//! - its folder is deleted once [`DELETE_AFTER_MS`] has passed since it became done;
//!   its entry goes with it. Unless the catalog confirms Astrocyte is not installed,
//!   `<data home>/astrocyte/acks/claude-code.json` must list it as read through;
//! - a required acknowledgement still missing after [`OVERDUE_MS`] is named in
//!   the module's health, which reports Degraded.
//!
//! The module root is the store's folder, `<data home>/thalamus-harness`, the folder the
//! OpenCode billing roots live under too (`runner::billing`), so the data home is its
//! parent.
use crate::billing_roots::{self, ResolveError, Source};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// The roots file's name, in the host's folder.
pub use billing_roots::ROOTS;

pub(crate) use crate::runner::step_events::STEP_KEY_AND_OWNER_SESSION;

/// How long after a session became done its folder is kept, even once Astrocyte has
/// acknowledged reading it.
pub use billing_roots::DELETE_AFTER_MS;

/// How long after a session became done Astrocyte's acknowledgement may stay missing
/// before the module's health names the session.
pub use billing_roots::OVERDUE_MS;

/// Whether a session may still write.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Active,
    Done,
}

/// One session in the roots file.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Root {
    /// Claude Code's own session id, which the host passes with `--session-id`.
    pub session: String,
    /// The runner's opaque reference for the session.
    pub session_ref: String,
    /// The runner session name carried by step events, for transcript usage rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_session: Option<String>,
    /// The session's config folder, symlinks resolved:
    /// `<module root>/claude-code/sessions/<session>/config`.
    pub path: PathBuf,
    /// The module that owns the session, as its attested module id.
    pub owner_principal: String,
    pub state: State,
    pub done_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub imported_through_bytes: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Document {
    version: u32,
    roots: Vec<Root>,
}

/// Astrocyte's acknowledgement file. Only the sessions it lists are read; other fields
/// are ignored, as Astrocyte may add some.
#[derive(Deserialize)]
struct Acks {
    version: u64,
    read_through: Vec<Read>,
}

#[derive(Deserialize)]
struct Read {
    session: String,
}

/// What a deletion check did with a done session's folder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Deletion {
    /// The folder is gone and the session has no entry left.
    Deleted,
    /// The folder is kept: Astrocyte hasn't acknowledged reading it, or it became done
    /// less than [`DELETE_AFTER_MS`] ago.
    Waiting,
}

/// The module that owns a session, as the bare module id the roots file records: the
/// rule the OpenCode billing roots follow (`runner::billing`).
pub fn owner_principal(principal: &subc_protocol::Principal) -> Result<String, String> {
    match principal {
        subc_protocol::Principal::Reserved { module_id } => Ok(module_id.clone()),
        subc_protocol::Principal::Direct => Ok(crate::MODULE_ID.to_owned()),
        subc_protocol::Principal::Unverified => {
            Err("the Claude Code session's owner is not attested".into())
        }
    }
}

/// The roots file of the Claude Code host whose folder is `folder`, and its deletion rule.
pub struct Billing {
    /// `<module root>/claude-code`: the roots file and the `sessions` folder are in it.
    folder: PathBuf,
    /// Astrocyte's acknowledgement file, under the data home (the module root's parent).
    acks: Option<PathBuf>,
    #[cfg(feature = "test-support")]
    test_reader_watermark: Option<PathBuf>,
    /// The roots file as last written, read from disk on first use. A file that can't be
    /// read is never written over, since it may list done sessions still waiting for
    /// Astrocyte.
    document: Source<Document>,
    /// Whether entries are written with `owner_session`: [`STEP_KEY_AND_OWNER_SESSION`],
    /// which a test may switch off to prove the earlier file shape.
    owner_session: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    fail_session_directory_sync: std::sync::atomic::AtomicBool,
}

impl Billing {
    /// The billing of the Claude Code host keeping its sessions under `folder`, which is
    /// `<module root>/claude-code`.
    pub fn new(folder: &Path) -> Self {
        let acks = folder
            .parent()
            .and_then(Path::parent)
            .map(|home| home.join("astrocyte").join("acks").join("claude-code.json"));
        Self {
            folder: folder.to_path_buf(),
            acks,
            #[cfg(feature = "test-support")]
            test_reader_watermark: std::env::var_os("THALAMUS_TEST_READER_WATERMARK_FILE")
                .map(PathBuf::from),
            document: Source::new("Claude Code", folder),
            owner_session: std::sync::atomic::AtomicBool::new(STEP_KEY_AND_OWNER_SESSION),
            #[cfg(test)]
            fail_session_directory_sync: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// The roots file Astrocyte reads.
    pub fn roots_file(&self) -> PathBuf {
        self.document.file()
    }

    #[cfg(test)]
    pub(crate) fn set_owner_session(&self, on: bool) {
        self.owner_session
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// The roots file's entries, as last written.
    pub fn roots(&self) -> Result<Vec<Root>, String> {
        let mut document = self.lock();
        Ok(self.loaded(&mut document)?.roots.clone())
    }

    /// Give every active entry written before `owner_session` existed its name. The host
    /// calls this once, when the runner attaches at start, so a session that stays idle
    /// across the restart is named without being started again. `resolve` answers the
    /// runner's own name for a `session_ref` from its stored record (`None` when it holds
    /// no record); the name is never derived from Claude Code's session id. All names
    /// found are written in one atomic rewrite, an error from `resolve` writes nothing,
    /// and a file that needs no change is left untouched.
    pub(crate) fn refresh_owner_sessions(
        &self,
        mut resolve: impl FnMut(&str) -> Result<Option<String>, String>,
    ) -> Result<(), String> {
        if !self
            .owner_session
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Ok(());
        }
        let mut document = self.lock();
        let current = self.loaded(&mut document)?;
        let mut next = current.clone();
        for root in &mut next.roots {
            if root.state == State::Active && root.owner_session.is_none() {
                root.owner_session = resolve(&root.session_ref)?;
            }
        }
        if next != *current {
            self.write(&next)?;
            *current = next;
        }
        Ok(())
    }

    /// Declare `session` active, owned by `owner_principal`, writing the roots file and
    /// syncing it before this returns. The host calls this before each start of the
    /// session's process (and when the runner records a head), so Astrocyte knows the
    /// folder before Claude Code writes a call into it. An entry already written as it
    /// would be is left alone. A session retired as done never runs again, so declaring
    /// one is refused.
    pub fn declare(
        &self,
        session: uuid::Uuid,
        session_ref: &str,
        owner_principal: &str,
        owner_session: &str,
    ) -> Result<(), String> {
        self.declare_with_cut(session, session_ref, owner_principal, owner_session, None)
    }

    pub(crate) fn declare_with_cut(
        &self,
        session: uuid::Uuid,
        session_ref: &str,
        owner_principal: &str,
        owner_session: &str,
        imported_through_bytes: Option<u64>,
    ) -> Result<(), String> {
        let mut document = self.lock();
        let current = self.loaded(&mut document)?;
        let mut entry = Root {
            session: session.to_string(),
            session_ref: session_ref.to_owned(),
            owner_session: self
                .owner_session
                .load(std::sync::atomic::Ordering::Relaxed)
                .then(|| owner_session.to_owned()),
            path: self.config_path(session)?,
            owner_principal: owner_principal.to_owned(),
            state: State::Active,
            done_at_ms: None,
            imported_through_bytes,
        };
        let mut next = current.clone();
        match next
            .roots
            .iter_mut()
            .find(|root| root.session == entry.session)
        {
            Some(root) if root.state == State::Done => {
                return Err(format!(
                    "Claude Code session {session} was retired and never runs again"
                ));
            }
            Some(root) => {
                if root.session_ref == entry.session_ref && root.path == entry.path {
                    entry.imported_through_bytes = entry
                        .imported_through_bytes
                        .max(root.imported_through_bytes);
                }
                if *root == entry && self.roots_file().exists() {
                    return Ok(());
                }
                *root = entry;
            }
            None => next.roots.push(entry),
        }
        self.write(&next)?;
        *current = next;
        Ok(())
    }

    pub(crate) fn advance_return_cut(
        &self,
        journal: &Path,
        key: &str,
        native: &str,
        bytes: u64,
    ) -> Result<(), String> {
        let mut document = self.lock();
        let current = self.loaded(&mut document)?;
        let mut next = current.clone();
        let root = next
            .roots
            .iter_mut()
            .find(|root| {
                root.session_ref == key
                    && root.session == native
                    && journal.starts_with(&root.path)
                    && root.state == State::Active
            })
            .ok_or(
                "no matching active Claude Code billing declaration for the returning journal",
            )?;
        root.imported_through_bytes = Some(bytes).max(root.imported_through_bytes);
        if next != *current || !self.roots_file().exists() {
            self.write(&next)?;
            *current = next;
        }
        Ok(())
    }

    /// Mark `session` done: the runner retired it for good, and it never writes again.
    /// The write that first says so stamps `done_at_ms` with `now`; a later call keeps
    /// that time. Answers the session's done time, or `None` when it has no entry.
    pub fn retire(&self, session: uuid::Uuid, now: u64) -> Result<Option<u64>, String> {
        let mut document = self.lock();
        let current = self.loaded(&mut document)?;
        let id = session.to_string();
        let Some(at) = current.roots.iter().position(|root| root.session == id) else {
            return Ok(None);
        };
        let root = &current.roots[at];
        if let (State::Done, Some(done)) = (root.state, root.done_at_ms) {
            return Ok(Some(done));
        }
        let mut next = current.clone();
        next.roots[at].state = State::Done;
        next.roots[at].done_at_ms = Some(now);
        self.write(&next)?;
        *current = next;
        Ok(Some(now))
    }

    /// Delete a done session's folder after [`DELETE_AFTER_MS`], then drop its entry.
    /// Unless the catalog confirms Astrocyte is not installed, the folder also needs an
    /// acknowledgement. An active session is never deleted, and a session without an
    /// entry counts as deleted only when it has no folder either.
    pub fn delete_when_ready(
        &self,
        session: uuid::Uuid,
        now: u64,
        tracker_absent: bool,
    ) -> Result<Deletion, String> {
        let acknowledged = (!tracker_absent).then(|| self.acknowledged());
        let mut document = self.lock();
        let current = self.loaded(&mut document)?;
        let id = session.to_string();
        let folder = self.session_folder(session)?;
        let Some(at) = current.roots.iter().position(|root| root.session == id) else {
            return match folder {
                None => Ok(Deletion::Deleted),
                Some(_) => Err(format!(
                    "Claude Code session {session} isn't declared to Astrocyte; its folder is kept"
                )),
            };
        };
        if !self.ready(&current.roots[at], acknowledged.as_ref(), now)? {
            return Ok(Deletion::Waiting);
        }
        if let Some(folder) = folder {
            billing_roots::remove_folder(&folder).map_err(|error| match error {
                ResolveError::Redirected(path) => format!(
                    "Claude Code session {session}'s folder resolves to {}; it is kept",
                    path.display()
                ),
                ResolveError::Io(error) => {
                    format!("Claude Code session {session}'s folder wasn't removed: {error}")
                }
            })?;
        }
        // The roots file is in a different directory. Its durable replacement must not
        // get ahead of the unlink, including when a retry finds the folder already gone.
        self.sync_session_directory()?;
        let mut next = current.clone();
        next.roots.remove(at);
        self.write(&next)?;
        *current = next;
        Ok(Deletion::Deleted)
    }

    pub fn reader_ready(
        &self,
        session: uuid::Uuid,
        now: u64,
        tracker_absent: bool,
    ) -> Result<bool, String> {
        let acknowledged = (!tracker_absent).then(|| self.acknowledged());
        let mut document = self.lock();
        let current = self.loaded(&mut document)?;
        let id = session.to_string();
        match current.roots.iter().find(|root| root.session == id) {
            Some(root) => self.ready(root, acknowledged.as_ref(), now),
            None => Ok(self.session_folder(session)?.is_none()),
        }
    }

    fn ready(
        &self,
        root: &Root,
        acknowledged: Option<&std::collections::BTreeSet<String>>,
        now: u64,
    ) -> Result<bool, String> {
        let done = match (root.state, root.done_at_ms) {
            (State::Done, Some(done)) => done,
            _ => {
                return Err(format!(
                    "Claude Code session {} isn't done; its folder is kept",
                    root.session,
                ))
            }
        };
        let safe_at = done.saturating_add(DELETE_AFTER_MS);
        // The test reader's watermark stands in for acknowledgement and elapsed grace,
        // and for elapsed grace alone when no Tracker is installed: the conformance
        // kit advances retention through it, not through the wall clock. Shipping builds
        // use the session acknowledgement and elapsed wall time.
        #[cfg(feature = "test-support")]
        if let Some(path) = &self.test_reader_watermark {
            return Ok(std::fs::read_to_string(path)
                .ok()
                .and_then(|text| text.trim().parse::<u64>().ok())
                .is_some_and(|watermark| watermark >= safe_at));
        }
        let Some(acknowledged) = acknowledged else {
            return Ok(now >= safe_at);
        };
        Ok(acknowledged.contains(&root.session) && now >= safe_at)
    }

    fn sync_session_directory(&self) -> Result<(), String> {
        #[cfg(test)]
        if self
            .fail_session_directory_sync
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err("the Claude Code sessions directory could not be synced".into());
        }
        billing_roots::sync_directory(&self.folder.join("sessions")).map_err(|error| {
            format!("the Claude Code sessions directory could not be synced: {error}")
        })
    }

    /// Why Claude Code billing puts the module's health in Degraded, if it does: the done
    /// sessions Astrocyte still hasn't acknowledged more than [`OVERDUE_MS`] after they
    /// became done, each by its id, or a roots file that can't be read.
    #[cfg(test)]
    pub fn health_reason(&self, now: u64, tracker_absent: bool) -> Option<String> {
        self.health_facts(now, tracker_absent)
            .map(|(detail, _)| detail)
    }

    /// The health detail and whether the billing records couldn't be read.
    pub(super) fn health_facts(&self, now: u64, tracker_absent: bool) -> Option<(String, bool)> {
        let acknowledged = (!tracker_absent).then(|| self.acknowledged());
        let mut document = self.lock();
        let current = match self.loaded(&mut document) {
            Ok(current) => current,
            Err(error) => return Some((error, true)),
        };
        let acknowledged = acknowledged?;
        let overdue: Vec<&str> = current
            .roots
            .iter()
            .filter(|root| {
                root.state == State::Done
                    && root
                        .done_at_ms
                        .is_some_and(|done| now.saturating_sub(done) > OVERDUE_MS)
                    && !acknowledged.contains(&root.session)
            })
            .map(|root| root.session.as_str())
            .collect();
        (!overdue.is_empty()).then(|| {
            let detail = format!(
                "Astrocyte hasn't acknowledged reading Claude Code session(s) {} more than 24 hours after they ended; their folders are kept",
                overdue.join(", ")
            );
            (detail, false)
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Document>> {
        self.document.lock()
    }

    /// The roots file's document, read from disk into `slot` the first time. A missing
    /// file is an empty document; one that can't be read or is another version is an
    /// error, and stays unread, so it is never written over.
    fn loaded<'a>(&self, slot: &'a mut Option<Document>) -> Result<&'a mut Document, String> {
        let document = match slot.take() {
            Some(document) => document,
            None => {
                let document = match std::fs::read(self.roots_file()) {
                    Ok(bytes) => serde_json::from_slice::<Document>(&bytes).map_err(|error| {
                        format!("Claude Code's billing roots file can't be read: {error}")
                    })?,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => Document {
                        version: 1,
                        roots: Vec::new(),
                    },
                    Err(error) => {
                        return Err(format!(
                            "Claude Code's billing roots file can't be read: {error}"
                        ))
                    }
                };
                if document.version != 1 {
                    return Err(format!(
                        "Claude Code's billing roots file is version {}; this module writes version 1",
                        document.version
                    ));
                }
                document
            }
        };
        Ok(slot.insert(document))
    }

    /// Session `session`'s config folder with symlinks resolved, which must be exactly
    /// `<host folder resolved>/sessions/<session>/config`: Astrocyte refuses any other.
    fn config_path(&self, session: uuid::Uuid) -> Result<PathBuf, String> {
        let folder = self.folder.canonicalize().map_err(|error| {
            format!(
                "Claude Code's folder {} can't be resolved: {error}",
                self.folder.display()
            )
        })?;
        let expected = folder
            .join("sessions")
            .join(session.to_string())
            .join("config");
        let resolved = expected.canonicalize().map_err(|error| {
            format!("Claude Code session {session}'s config folder can't be resolved: {error}")
        })?;
        if resolved != expected {
            return Err(format!(
                "Claude Code session {session}'s config folder resolves to {}, not {}",
                resolved.display(),
                expected.display()
            ));
        }
        Ok(resolved)
    }

    /// Session `session`'s private folder, `<host folder>/sessions/<session>`, when there
    /// is one. A folder a symlink takes anywhere else is refused, never deleted.
    pub fn session_folder(&self, session: uuid::Uuid) -> Result<Option<PathBuf>, String> {
        let folder = match self.folder.canonicalize() {
            Ok(folder) => folder,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(format!("Claude Code's folder can't be resolved: {error}")),
        };
        let expected = folder.join("sessions").join(session.to_string());
        match billing_roots::confined_folder(&expected) {
            Ok(resolved) => Ok(resolved),
            Err(ResolveError::Redirected(resolved)) => Err(format!(
                "Claude Code session {session}'s folder resolves to {}; it is kept",
                resolved.display()
            )),
            Err(ResolveError::Io(error)) => Err(format!(
                "Claude Code session {session}'s folder can't be resolved: {error}"
            )),
        }
    }

    /// The sessions Astrocyte's acknowledgement file lists as read through. A file that is
    /// missing, can't be read or isn't version 1 lists none, so nothing is deleted on it.
    fn acknowledged(&self) -> BTreeSet<String> {
        let Some(path) = &self.acks else {
            return BTreeSet::new();
        };
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return BTreeSet::new(),
            Err(error) => {
                tracing::debug!(target: "claude_code", %error, "Astrocyte's acknowledgement file can't be read; no Claude Code folder is deleted");
                return BTreeSet::new();
            }
        };
        match serde_json::from_slice::<Acks>(&bytes) {
            Ok(acks) if acks.version == 1 => acks
                .read_through
                .into_iter()
                .map(|read| read.session)
                .collect(),
            Ok(acks) => {
                tracing::debug!(target: "claude_code", version = acks.version, "Astrocyte's acknowledgement file is another version; no Claude Code folder is deleted");
                BTreeSet::new()
            }
            Err(error) => {
                tracing::debug!(target: "claude_code", %error, "Astrocyte's acknowledgement file can't be decoded; no Claude Code folder is deleted");
                BTreeSet::new()
            }
        }
    }

    /// Replace the roots file with `document` the way the OpenCode billing roots are
    /// written (`runner::billing`): a new owner-only temporary file beside it, synced,
    /// renamed over it, then the folder synced. A reader sees the old file or the new one,
    /// never part of one, and an entry this returned for survives a crash.
    fn write(&self, document: &Document) -> Result<(), String> {
        let mut wire = document.clone();
        if !self
            .owner_session
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            for root in &mut wire.roots {
                root.owner_session = None;
            }
        }
        self.document.write(&wire)
    }
}

#[cfg(test)]
mod tests;
