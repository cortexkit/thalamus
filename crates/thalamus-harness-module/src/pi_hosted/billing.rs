//! Declarations read by Astrocyte for Pi journals outside Pi's own session root.

use crate::billing_roots::{self, ResolveError, Source, DELETE_AFTER_MS, OVERDUE_MS};
use crate::runner::host::{Launch, PrivateHostPaths};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
#[cfg(unix)]
use std::fs::{DirBuilder, OpenOptions};
use std::io;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

const JOURNAL: &str = "session.jsonl";
const PROMPT: &str = ".prompt-handed";
pub(super) const HEALTH: &str = "pi_billing";

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum State {
    Active,
    Done,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Root {
    path: PathBuf,
    session: Option<String>,
    session_ref: String,
    owner_session: String,
    owner_principal: String,
    state: State,
    done_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    imported_through_bytes: Option<u64>,
}

#[derive(Clone, Deserialize, Serialize)]
struct Document {
    version: u32,
    roots: Vec<Root>,
}

#[derive(Debug)]
pub(super) enum DeclareError {
    Taken,
    OwnerTaken,
    Unavailable(String),
}

impl DeclareError {
    pub(super) fn reply(self) -> serde_json::Value {
        use serde_json::json;
        match self {
            Self::Taken => json!({"ok":false,"error":"pi_session_path_taken"}),
            Self::OwnerTaken => json!({"ok":false,"error":"pi_owner_session_taken"}),
            Self::Unavailable(message) => {
                json!({"ok":false,"error":"pi_billing_unavailable","message":message})
            }
        }
    }
}

pub(super) struct Billing {
    data: PathBuf,
    source: Source<Document>,
    acks: Option<PathBuf>,
    #[cfg(feature = "test-support")]
    test_reader_watermark: Option<PathBuf>,
}

impl Billing {
    pub(super) fn new(data: &Path) -> Self {
        Self {
            data: data.to_owned(),
            source: Source::new("Pi", &data.join("pi")),
            acks: data
                .parent()
                .map(|home| home.join("astrocyte/acks/pi.json")),
            #[cfg(feature = "test-support")]
            test_reader_watermark: std::env::var_os("THALAMUS_TEST_READER_WATERMARK_FILE")
                .map(PathBuf::from),
        }
    }

    fn loaded<'a>(&self, slot: &'a mut Option<Document>) -> Result<&'a mut Document, String> {
        if slot.is_none() {
            let read_error = |error| format!("Pi's billing roots file can't be read: {error}");
            let file = self.source.file();
            let source_dir = file.parent().expect("billing source directory");
            if fs::symlink_metadata(source_dir).is_ok_and(|meta| !meta.is_dir())
                || fs::symlink_metadata(&file).is_ok_and(|meta| !meta.is_file())
            {
                return Err(read_error(
                    "expected a regular roots file in a real directory".into(),
                ));
            }
            let mut document = match fs::read(file) {
                Ok(bytes) => serde_json::from_slice::<Document>(&bytes)
                    .map_err(|error| read_error(error.to_string()))?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => Document {
                    version: 1,
                    roots: Vec::new(),
                },
                Err(error) => return Err(read_error(error.to_string())),
            };
            if document.version != 1 {
                return Err(read_error(format!("unknown version {}", document.version)));
            }
            // The data folder can have come to another path since. The reader of this file
            // finds the journals only at today's paths, so they are written back.
            let mut moved = false;
            for root in &mut document.roots {
                let today = self.current_dir(&root.path);
                moved |= today != root.path;
                root.path = today;
            }
            if moved {
                self.write(&document)?;
            }
            *slot = Some(document);
        }
        Ok(slot.as_mut().expect("document loaded"))
    }

    fn current_dir(&self, stored: &Path) -> PathBuf {
        super::sessions::current_dir(&self.data, stored)
    }

    pub(super) fn declare(
        &self,
        paths: &PrivateHostPaths,
        launch: &Launch,
    ) -> Result<(), DeclareError> {
        self.declare_inner(paths, launch, false, None)
    }

    pub(super) fn declare_imported(
        &self,
        paths: &PrivateHostPaths,
        launch: &Launch,
        imported_through_bytes: Option<u64>,
    ) -> Result<(), DeclareError> {
        self.declare_inner(paths, launch, true, imported_through_bytes)
    }

    fn declare_inner(
        &self,
        paths: &PrivateHostPaths,
        launch: &Launch,
        pending_move: bool,
        imported_through_bytes: Option<u64>,
    ) -> Result<(), DeclareError> {
        let path = &paths.session_dir;
        let (Some(owner), Some(principal)) = (&launch.owner_session, &launch.owner_principal)
        else {
            return Err(DeclareError::Unavailable(
                "the Pi launch has no stored owner".into(),
            ));
        };
        let mut slot = self.source.lock();
        let current = self.loaded(&mut slot).map_err(DeclareError::Unavailable)?;
        let folder = self.check_path(path).map_err(|_| DeclareError::Taken)?;
        let existing = current.roots.iter().position(|root| &root.path == path);
        let mut goes_on = false;
        if let Some(at) = existing {
            let root = &current.roots[at];
            // The start of this module ends the folder of a chat that went to the archive. When
            // the chat comes back before the folder is deleted, the same Pi session goes on in it.
            // Another session has to wait until the old journal is read and deleted.
            let native = launch.native_id.as_ref().map(|id| id.0.as_str());
            goes_on =
                root.state == State::Done && native.is_some() && root.session.as_deref() == native;
            if !root.owned_by(launch) || root.state == State::Done && !goes_on {
                return Err(DeclareError::Taken);
            }
        }
        if current
            .roots
            .iter()
            .any(|root| &root.owner_session == owner && &root.path != path)
        {
            return Err(DeclareError::OwnerTaken);
        }
        let journal = path.join(JOURNAL);
        // A new declaration normally owns an empty path. A pending move or import
        // can declare the path where it staged the journal for this native id.
        let imported = pending_move
            && fs::symlink_metadata(&journal).is_ok_and(|meta| meta.is_file())
            && launch.native_id.as_ref().is_some_and(|id| {
                thalamus_harness_pi::session_file::read_header(&journal)
                    .is_some_and(|header| header["id"] == id.0)
            });
        if (existing.is_none() || launch.native_id.is_none()) && !missing(&journal) && !imported {
            return Err(DeclareError::Taken);
        }
        if imported_through_bytes.is_some() && !imported {
            return Err(DeclareError::Taken);
        }
        if !folder {
            let tree = path.parent().expect("checked session tree");
            private_dir(tree)
                .and_then(|()| private_dir(path))
                .and_then(|()| billing_roots::sync_directory(tree))
                .map_err(|error| {
                    DeclareError::Unavailable(format!(
                        "Pi's session folder couldn't be created: {error}"
                    ))
                })?;
            if !self.check_path(path).map_err(|_| DeclareError::Taken)? {
                return Err(DeclareError::Taken);
            }
        }
        if let Some(at) = existing {
            if goes_on || imported_through_bytes > current.roots[at].imported_through_bytes {
                let mut next = current.clone();
                let root = &mut next.roots[at];
                root.imported_through_bytes =
                    imported_through_bytes.max(root.imported_through_bytes);
                root.state = State::Active;
                root.done_at_ms = None;
                return self
                    .replace(current, next)
                    .map_err(DeclareError::Unavailable);
            }
            if !self.source.file().exists() {
                self.write(current).map_err(DeclareError::Unavailable)?;
            }
            return Ok(());
        }
        let mut next = current.clone();
        next.roots.push(Root {
            path: path.clone(),
            session: None,
            session_ref: launch.session_ref.clone(),
            owner_session: owner.clone(),
            owner_principal: principal.clone(),
            state: State::Active,
            done_at_ms: None,
            imported_through_bytes,
        });
        self.replace(current, next)
            .map_err(DeclareError::Unavailable)?;
        Ok(())
    }

    pub(super) fn advance_return_cut(
        &self,
        journal: &Path,
        key: &str,
        native: &str,
        bytes: u64,
    ) -> Result<(), String> {
        let mut slot = self.source.lock();
        let current = self.loaded(&mut slot)?;
        let at = current
            .roots
            .iter()
            .position(|root| {
                root.session_ref == key
                    && root.session.as_deref() == Some(native)
                    && root.path.join(JOURNAL) == journal
                    && root.state == State::Active
            })
            .ok_or("no matching active Pi billing declaration for the returning journal")?;
        let mut next = current.clone();
        next.roots[at].imported_through_bytes =
            Some(bytes).max(current.roots[at].imported_through_bytes);
        if next.roots[at].imported_through_bytes != current.roots[at].imported_through_bytes
            || !self.source.file().exists()
        {
            self.replace(current, next)?;
        }
        Ok(())
    }

    pub(super) fn workdir_cut(
        &self,
        journal: &Path,
        key: &str,
        native: &str,
    ) -> Result<Option<u64>, String> {
        let mut slot = self.source.lock();
        let current = self.loaded(&mut slot)?;
        Ok(current
            .roots
            .iter()
            .find(|root| root.names_journal(journal, key, native))
            .and_then(|root| root.imported_through_bytes))
    }

    /// Set an absolute offset so recovering a journal on either side of a rename is idempotent.
    pub(super) fn set_workdir_cut(
        &self,
        journal: &Path,
        key: &str,
        native: &str,
        bytes: u64,
    ) -> Result<(), String> {
        let mut slot = self.source.lock();
        let current = self.loaded(&mut slot)?;
        let at = current
            .roots
            .iter()
            .position(|root| root.names_journal(journal, key, native))
            .ok_or("no matching active Pi billing declaration for the journal")?;
        if current.roots[at].imported_through_bytes != Some(bytes) {
            let mut next = current.clone();
            next.roots[at].imported_through_bytes = Some(bytes);
            self.replace(current, next)?;
        }
        Ok(())
    }

    pub(super) fn bind(&self, launch: &Launch, id: &str, rebind: bool) -> Result<(), String> {
        let mut slot = self.source.lock();
        let current = self.loaded(&mut slot)?;
        let at = Self::active(current, launch)?;
        let root = &current.roots[at];
        match &root.session {
            Some(previous) if previous == id => return Ok(()),
            Some(_) if !rebind => {
                return Err("Pi's billing declaration has another native id".into())
            }
            _ => {}
        }
        let mut next = current.clone();
        next.roots[at].session = Some(id.to_owned());
        self.replace(current, next)
    }

    fn active(document: &Document, launch: &Launch) -> Result<usize, String> {
        let paths = launch
            .private_host_paths
            .as_ref()
            .ok_or("no private Pi path")?;
        document
            .roots
            .iter()
            .position(|root| {
                root.path == paths.session_dir
                    && root.owned_by(launch)
                    && root.state == State::Active
            })
            .ok_or_else(|| "no matching active Pi billing declaration".into())
    }

    /// Remember the first handoff before sending anything across the pipe. Even a crash
    /// between sending and receiving Pi's answer must not make the binding look unused.
    pub(super) fn mark_prompt(&self, launch: &Launch, session: &str) -> Result<bool, String> {
        let mut slot = self.source.lock();
        let current = self.loaded(&mut slot)?;
        let root = &current.roots[Self::active(current, launch)?];
        if root.session.as_deref() != Some(session) || !self.check_path(&root.path)? {
            return Err("Pi's prompt does not match an active billing folder".into());
        }
        #[cfg(unix)]
        let mark = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(root.path.join(PROMPT));
        #[cfg(windows)]
        let mark = broca_owner_only::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(root.path.join(PROMPT));
        match mark {
            Ok(file) => {
                file.sync_all()
                    .and_then(|()| billing_roots::sync_directory(&root.path))
                    .map_err(|error| error.to_string())?;
                Ok(true)
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(false),
            Err(error) => Err(error.to_string()),
        }
    }

    /// Only the task that made the first mark may undo it, and only on proof that no
    /// bytes were written. Callers serialize prompt handoffs for the binding.
    pub(super) fn undo_prompt_mark(&self, launch: &Launch, session: &str) -> Result<(), String> {
        let mut slot = self.source.lock();
        let current = self.loaded(&mut slot)?;
        let Ok(at) = Self::active(current, launch) else {
            return Ok(());
        };
        let root = &current.roots[at];
        if root.session.as_deref() == Some(session) && self.check_path(&root.path)? {
            fs::remove_file(root.path.join(PROMPT))
                .and_then(|()| billing_roots::sync_directory(&root.path))
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }

    /// The caller must first prove the holder is gone. An unproven handoff or any
    /// journal (including a link) is enough to require normal read acknowledgement.
    pub(super) fn finish(&self, launch: &Launch, now: u64) -> Result<bool, String> {
        let Some(paths) = &launch.private_host_paths else {
            return Ok(true);
        };
        let mut slot = self.source.lock();
        let current = self.loaded(&mut slot)?;
        let session_dir = self.current_dir(&paths.session_dir);
        let Some(at) = current
            .roots
            .iter()
            .position(|root| root.path == session_dir)
        else {
            return Ok(!self.check_path(&session_dir)?);
        };
        if !current.roots[at].owned_by(launch) {
            return Err("the Pi folder is declared for another owner".into());
        }
        self.finish_at(current, at, now)
    }

    /// Drop the declaration for `folder`, whose journal was deleted before the session that
    /// declared it had a record. Nothing in it was ever billed. The caller has proved the
    /// holder gone.
    pub(super) fn forget_unstarted(&self, folder: &Path) -> Result<(), String> {
        let mut slot = self.source.lock();
        let current = self.loaded(&mut slot)?;
        let Some(at) = current.roots.iter().position(|root| root.path == folder) else {
            return Ok(());
        };
        if !missing(&folder.join(JOURNAL)) || !missing(&folder.join(PROMPT)) {
            return Err(format!("{} still holds a session", folder.display()));
        }
        self.remove(current, at)
    }

    fn finish_at(&self, current: &mut Document, at: usize, now: u64) -> Result<bool, String> {
        let root = &current.roots[at];
        if root.state == State::Done {
            return Ok(false);
        }
        // If the path is unsafe or its status can't be read, retire but never unlink it.
        if self.check_path(&root.path).is_ok()
            && missing(&root.path.join(JOURNAL))
            && missing(&root.path.join(PROMPT))
        {
            self.remove(current, at)?;
            return Ok(true);
        }
        let mut next = current.clone();
        next.roots[at].state = State::Done;
        next.roots[at].done_at_ms = Some(now);
        self.replace(current, next)?;
        Ok(false)
    }

    /// Take back that the chats in `folders` have ended. They wait for their first start, and
    /// before 0.1.6 the start of this module took one whose first start had failed for ended:
    /// it couldn't start again, and its folder was deleted later.
    pub(super) fn reopen(&self, folders: &[PathBuf]) -> Result<(), String> {
        let folders: Vec<_> = folders.iter().map(|path| self.current_dir(path)).collect();
        let mut slot = self.source.lock();
        let current = self.loaded(&mut slot)?;
        let mut next = current.clone();
        let mut ended: Vec<_> = next
            .roots
            .iter_mut()
            .filter(|root| root.state == State::Done && folders.contains(&root.path))
            .collect();
        if ended.is_empty() {
            return Ok(());
        }
        for root in &mut ended {
            root.state = State::Active;
            root.done_at_ms = None;
        }
        self.replace(current, next)
    }

    /// Paths are compared to the stored launches and holder records, not regenerated
    /// from current launch inputs. Unreadable holder inventories must skip reconciliation.
    pub(super) fn reconcile(
        &self,
        keep: &std::collections::BTreeSet<PathBuf>,
        now: u64,
    ) -> Result<(), String> {
        let keep: std::collections::BTreeSet<_> =
            keep.iter().map(|path| self.current_dir(path)).collect();
        let mut slot = self.source.lock();
        let current = self.loaded(&mut slot)?;
        for at in (0..current.roots.len()).rev() {
            let root = &current.roots[at];
            if root.state == State::Active && !keep.contains(&root.path) {
                self.finish_at(current, at, now)?;
            }
        }
        Ok(())
    }

    /// Whether Astrocyte no longer needs the journal of `launch`, whose Pi has ended for
    /// good ([`Self::finish`]): it acknowledged a read made since then, or isn't installed,
    /// and the grace time has passed. True as well once the folder is gone.
    pub(super) fn reader_ready(
        &self,
        launch: &Launch,
        now: u64,
        tracker_absent: bool,
    ) -> Result<bool, String> {
        let Some(paths) = &launch.private_host_paths else {
            return Ok(true);
        };
        let acks = (!tracker_absent).then(|| self.acknowledged());
        let mut slot = self.source.lock();
        let current = self.loaded(&mut slot)?;
        let root = current
            .roots
            .iter()
            .find(|root| root.path == paths.session_dir);
        match root {
            Some(root) => Ok(self.released(root, acks.as_ref(), now)),
            None => Ok(!self.check_path(&paths.session_dir)?),
        }
    }

    /// [`Root::released_by`], unless a test's reader answers in its place.
    fn released(&self, root: &Root, acks: Option<&BTreeMap<String, u64>>, now: u64) -> bool {
        #[cfg(feature = "test-support")]
        if let Some(released) = self.released_by_test_reader(root) {
            return released;
        }
        root.released_by(acks, now)
    }

    /// What the test reader's watermark says of `root`, when a test names one. It stands in
    /// for the acknowledgement and for elapsed grace, as it does for Claude Code's sessions
    /// (`claude_code::billing`): the conformance kit advances retention without the wall
    /// clock.
    #[cfg(feature = "test-support")]
    fn released_by_test_reader(&self, root: &Root) -> Option<bool> {
        let watermark = fs::read_to_string(self.test_reader_watermark.as_ref()?)
            .ok()
            .and_then(|text| text.trim().parse::<u64>().ok());
        Some(
            root.state == State::Done
                && watermark
                    .zip(root.done_at_ms)
                    .is_some_and(|(read, done)| read >= done.saturating_add(DELETE_AFTER_MS)),
        )
    }

    /// The folder and session reference of each session whose Pi has ended for good and
    /// whose folder is still here.
    pub(super) fn done(&self) -> Vec<(PathBuf, String)> {
        self.folders(State::Done)
    }

    /// The same for each session that goes on and was given a prompt, so its folder holds words.
    pub(super) fn begun(&self) -> Vec<(PathBuf, String)> {
        let mut folders = self.folders(State::Active);
        folders.retain(|(folder, _)| folder.join(PROMPT).exists());
        folders
    }

    fn folders(&self, state: State) -> Vec<(PathBuf, String)> {
        let mut slot = self.source.lock();
        self.loaded(&mut slot).map_or_else(
            |_| Vec::new(),
            |current| {
                current
                    .roots
                    .iter()
                    .filter(|root| root.state == state)
                    .map(|root| (root.path.clone(), root.session_ref.clone()))
                    .collect()
            },
        )
    }

    /// Sweep past-due folders that no reader still needs, and report the ones kept. The
    /// folders in `served` stay: the runner still serves their sessions' reads from the
    /// journals in them, and has each deleted when it erases the session.
    pub(super) fn maintain(
        &self,
        health: Option<&crate::health::Health>,
        now: u64,
        tracker_absent: bool,
        served: &std::collections::BTreeSet<PathBuf>,
    ) {
        let acks = (!tracker_absent).then(|| self.acknowledged());
        let mut slot = self.source.lock();
        let current = match self.loaded(&mut slot) {
            Ok(current) => current,
            Err(error) => {
                if let Some(health) = health {
                    health.host_for(
                        HEALTH,
                        Some(error),
                        crate::causes::HarnessCause::UsageRecordsClosed {
                            program: Some(crate::causes::Thing("pi")),
                        },
                    );
                }
                return;
            }
        };
        let mut failures = Vec::new();
        let mut overdue = Vec::new();
        for at in (0..current.roots.len()).rev() {
            let root = &current.roots[at];
            let (State::Done, Some(done)) = (root.state, root.done_at_ms) else {
                continue;
            };
            if root.acknowledged_by(acks.as_ref()) {
                if self.released(root, acks.as_ref(), now) && !served.contains(&root.path) {
                    if let Err(error) = self.remove(current, at) {
                        failures.push(error);
                    }
                }
            } else if now.saturating_sub(done) > OVERDUE_MS {
                overdue.push(root.owner_session.clone());
            }
        }
        if !overdue.is_empty() {
            failures.push(format!("Astrocyte hasn't acknowledged reading Pi session(s) {} more than 24 hours after they ended; their folders are kept", overdue.join(", ")));
        }
        if let Some(health) = health {
            let kept = current
                .roots
                .iter()
                .filter(|root| root.state == State::Done)
                .count();
            health.pi_billing(
                kept,
                (!failures.is_empty()).then(|| failures.join("; ")),
                crate::causes::HarnessCause::CleanupWaits {
                    program: Some(crate::causes::Thing("pi")),
                },
            );
        }
    }

    fn replace(&self, current: &mut Document, next: Document) -> Result<(), String> {
        self.write(&next)?;
        *current = next;
        Ok(())
    }

    fn write(&self, next: &Document) -> Result<(), String> {
        let source_dir = self.data.join("pi");
        private_dir(&source_dir)
            .and_then(|()| billing_roots::sync_directory(&self.data))
            .map_err(|error| {
                format!("Pi's billing source directory could not be prepared: {error}")
            })?;
        self.source.write(next)
    }

    fn remove(&self, current: &mut Document, at: usize) -> Result<(), String> {
        let path = &current.roots[at].path;
        self.check_path(path)?;
        billing_roots::remove_folder(path).map_err(|error| path_error(path, error))?;
        // Do not durably erase the entry before the unlink is durable, even on retry.
        let tree = path.parent().expect("checked path");
        if !missing(tree) {
            billing_roots::sync_directory(tree)
                .map_err(|error| format!("Pi's session directory could not be synced: {error}"))?;
        }
        let mut next = current.clone();
        next.roots.remove(at);
        self.replace(current, next)
    }

    fn check_path(&self, path: &Path) -> Result<bool, String> {
        let tree = super::session_tree(
            &self
                .data
                .canonicalize()
                .map_err(|error| error.to_string())?,
        );
        if path.parent() != Some(tree.as_path()) || path.file_name().is_none() {
            return Err(format!(
                "{} is not in Pi's private session tree",
                path.display()
            ));
        }
        for component in [&tree, path] {
            match fs::symlink_metadata(component) {
                Ok(meta) if !meta.is_dir() => {
                    return Err(format!("{} is not a real directory", component.display()))
                }
                Err(error) if error.kind() != io::ErrorKind::NotFound => {
                    return Err(error.to_string())
                }
                _ => {}
            }
        }
        billing_roots::confined_folder(path)
            .map(|folder| folder.is_some())
            .map_err(|error| path_error(path, error))
    }

    fn acknowledged(&self) -> BTreeMap<String, u64> {
        let Some(path) = &self.acks else {
            return BTreeMap::new();
        };
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return BTreeMap::new(),
            Err(error) => {
                tracing::debug!(target: "pi_hosted", %error, "Astrocyte's acknowledgement file can't be read; no Pi folder is deleted");
                return BTreeMap::new();
            }
        };
        parse_acks(&bytes)
    }

    /// Move the time each finished session ended back by `ms`, so that a test needn't wait
    /// out the grace time.
    #[cfg(all(test, unix))]
    pub(super) fn backdate_done(&self, ms: u64) {
        let mut slot = self.source.lock();
        let current = self.loaded(&mut slot).unwrap();
        let mut next = current.clone();
        for done in next
            .roots
            .iter_mut()
            .filter_map(|root| root.done_at_ms.as_mut())
        {
            *done -= ms;
        }
        self.replace(current, next).unwrap();
    }

    /// Read the declarations from disk again, as the next start of the module does.
    #[cfg(all(test, unix))]
    pub(super) fn forget_loaded(&self) {
        *self.source.lock() = None;
    }

    #[cfg(all(test, unix))]
    pub(super) fn move_fixture_binding(&self, from: &Path, to: &Path) {
        let mut slot = self.source.lock();
        let current = self.loaded(&mut slot).unwrap();
        let mut next = current.clone();
        next.roots
            .iter_mut()
            .find(|root| root.path == from)
            .unwrap()
            .path = to.to_owned();
        fs::rename(from, to).unwrap();
        self.replace(current, next).unwrap();
    }
}

impl Root {
    fn names_journal(&self, journal: &Path, key: &str, native: &str) -> bool {
        self.session_ref == key
            && self.session.as_deref() == Some(native)
            && self.path.join(JOURNAL) == journal
            && self.state == State::Active
    }
}

fn path_error(path: &Path, error: ResolveError) -> String {
    match error {
        ResolveError::Redirected(resolved) => format!(
            "Pi's folder {} resolves to {}; it is kept",
            path.display(),
            resolved.display()
        ),
        ResolveError::Io(error) => format!(
            "Pi's folder {} could not be removed or resolved: {error}",
            path.display()
        ),
    }
}

fn parse_acks(bytes: &[u8]) -> BTreeMap<String, u64> {
    #[derive(Deserialize)]
    struct Acks {
        version: u64,
        read_through: Vec<ReadThrough>,
    }

    #[derive(Deserialize)]
    struct ReadThrough {
        session: String,
        at_ms: u64,
    }

    match serde_json::from_slice::<Acks>(bytes) {
        Ok(acks) if acks.version == 1 => {
            let mut read = BTreeMap::<_, u64>::new();
            for entry in acks.read_through {
                read.entry(entry.session)
                    .and_modify(|at| *at = (*at).max(entry.at_ms))
                    .or_insert(entry.at_ms);
            }
            read
        }
        Ok(acks) => {
            tracing::debug!(target: "pi_hosted", version = acks.version, "Astrocyte's acknowledgement file is another version; no Pi folder is deleted");
            BTreeMap::new()
        }
        Err(error) => {
            tracing::debug!(target: "pi_hosted", %error, "Astrocyte's acknowledgement file can't be decoded; no Pi folder is deleted");
            BTreeMap::new()
        }
    }
}

impl Root {
    /// Whether `acks` say that Astrocyte read the journal after its Pi had ended for good.
    /// No `acks` at all means that Astrocyte isn't installed, and nothing waits for it.
    fn acknowledged_by(&self, acks: Option<&BTreeMap<String, u64>>) -> bool {
        self.done_at_ms.is_some_and(|done| {
            acks.is_none_or(|acks| {
                acks.get(&self.owner_session)
                    .is_some_and(|at_ms| *at_ms >= done)
            })
        })
    }

    /// Whether the folder may go: read by Astrocyte, and past the grace time.
    fn released_by(&self, acks: Option<&BTreeMap<String, u64>>, now: u64) -> bool {
        self.state == State::Done
            && self.acknowledged_by(acks)
            && self
                .done_at_ms
                .is_some_and(|done| now >= done.saturating_add(DELETE_AFTER_MS))
    }

    fn owned_by(&self, launch: &Launch) -> bool {
        self.session_ref == launch.session_ref
            && launch.owner_session.as_ref() == Some(&self.owner_session)
            && launch.owner_principal.as_ref() == Some(&self.owner_principal)
    }
}

fn missing(path: &Path) -> bool {
    matches!(fs::symlink_metadata(path), Err(error) if error.kind() == io::ErrorKind::NotFound)
}

#[cfg(all(test, unix))]
mod tests;

#[cfg(unix)]
pub(super) fn private_dir(path: &Path) -> io::Result<()> {
    match DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => Ok(()),
        Err(error)
            if error.kind() == io::ErrorKind::AlreadyExists
                && fs::symlink_metadata(path)?.is_dir() =>
        {
            Ok(())
        }
        Err(error) => Err(error),
    }
}

#[cfg(windows)]
pub(super) fn private_dir(path: &Path) -> io::Result<()> {
    match broca_owner_only::create_dir(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            broca_owner_only::validate_inheritable_directory(path)
        }
        Err(error) => Err(error),
    }
}
