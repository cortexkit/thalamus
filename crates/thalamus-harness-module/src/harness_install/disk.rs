use std::{
    collections::BTreeMap,
    ffi::OsStr,
    fs::{self, File, Metadata},
    io::{self, BufReader, Write},
    path::{Path, PathBuf},
    sync::Mutex,
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thalamus_harness::files;
use thalamus_harness_support::private_fs;

use crate::harness_versions::{safe_version_component, Harness as ListedHarness};

use super::{Activity, ArtifactId, ErrorCode, Harness, InstallError, Phase, Result, SignInPlugin};

const STATE_FILE: &str = ".install-state.json";

/// A directory's inode, or its file ID on Windows. The device number is deliberately
/// absent: macOS and Linux can give the same disk another one at each boot. `child_id`
/// checks instead that the directory is on its parent's volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DirectoryId(u64);

type Inventory = BTreeMap<String, InventoryFile>;

// Record file contents, not permission bits. The native probe and launch exercise the
// entry's executable permission; other inventory files are not invoked by the installer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InventoryFile {
    size: u64,
    sha256: String,
}

/// Where one of OpenCode's sign-in plugins lies in the version's folder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SignInFolder {
    pub plugin: String,
    pub folder: String,
    /// The SHA-256 of each package's download by the folder it was unpacked into. It tells an
    /// installed set from one that a list gives under the same name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub packages: BTreeMap<String, String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    pub artifact: ArtifactId,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sign_ins: Vec<SignInFolder>,
    inventory: Inventory,
    pub directory: DirectoryId,
    pub phase: Phase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staging_name: Option<String>,
}

impl Record {
    /// The sign-in plugins of the version installed in `folder`.
    pub fn sign_ins_in(&self, folder: &Path) -> Vec<SignInPlugin> {
        self.sign_ins
            .iter()
            .map(|sign_in| SignInPlugin {
                plugin: sign_in.plugin.clone(),
                folder: folder.join(&sign_in.folder),
            })
            .collect()
    }

    pub fn from_stage(
        path: &Path,
        directory: DirectoryId,
        artifact: ArtifactId,
        sign_ins: Vec<SignInFolder>,
        name: String,
    ) -> Result<Self> {
        let (files, directories) = walk(path)?;
        let inventory = hash(path, &files, true)?;
        for directory in directories.iter().rev() {
            check_tree_directories(path, directory)?;
            files::sync_dir(directory)
                .map_err(|error| InstallError::io(ErrorCode::InstallFailed, directory, error))?;
        }
        if !inventory.contains_key(&artifact.entry) {
            return Err(InstallError::at(
                ErrorCode::UnsafePath,
                path,
                "staged entry is not a regular file",
            ));
        }
        Ok(Self {
            artifact,
            sign_ins,
            inventory,
            directory,
            phase: Phase::Placed,
            staging_name: Some(name),
        })
    }
}

#[derive(Default, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct State {
    pub selected: Option<String>,
    pub rollback: Option<String>,
    pub versions: BTreeMap<String, Record>,
}

impl State {
    pub fn into_selected(mut self) -> Option<(String, Record)> {
        let version = self.selected?;
        let record = self.versions.remove(&version)?;
        Some((version, record))
    }

    /// Take out the record of `version`, and the selection or rollback that names it.
    pub fn forget(&mut self, version: &str) -> Option<Record> {
        let record = self.versions.remove(version)?;
        if self.selected.as_deref() == Some(version) {
            // A state without a selection can't name a rollback either.
            self.selected = None;
            self.rollback = None;
        } else if self.rollback.as_deref() == Some(version) {
            self.rollback = None;
        }
        Some(record)
    }

    fn validate(&self, path: &Path) -> Result<()> {
        let invalid_slot = |slot: Option<&String>| {
            slot.is_some_and(|version| {
                !self
                    .versions
                    .get(version)
                    .is_some_and(|record| record.phase == Phase::Committed)
            })
        };
        if invalid_slot(self.selected.as_ref())
            || invalid_slot(self.rollback.as_ref())
            || self.rollback.is_some()
                && (self.selected.is_none() || self.selected == self.rollback)
        {
            return Err(InstallError::at(
                ErrorCode::InstallStateDamaged,
                path,
                "invalid selected or rollback version",
            ));
        }
        for (version, record) in &self.versions {
            check_version(version)?;
            check_relative(&record.artifact.entry)?;
            for name in record.inventory.keys() {
                check_relative(name)?;
            }
            if let Some(name) = &record.staging_name {
                if record.phase == Phase::Committed
                    || !name.strip_prefix(".install-").is_some_and(is_stage_id)
                {
                    return Err(InstallError::at(
                        ErrorCode::UnsafePath,
                        path,
                        "invalid staging directory name",
                    ));
                }
            }
            for sign_in in &record.sign_ins {
                check_relative(&sign_in.folder)?;
                let inside = format!("{}/", sign_in.folder);
                if !record
                    .inventory
                    .keys()
                    .any(|name| name.starts_with(&inside))
                {
                    return Err(InstallError::at(
                        ErrorCode::InstallStateDamaged,
                        path,
                        format!(
                            "{version} has no files of sign-in plugin {}",
                            sign_in.plugin
                        ),
                    ));
                }
            }
            if !record.inventory.contains_key(&record.artifact.entry)
                || !is_digest(&record.artifact.sha256)
                || record
                    .inventory
                    .values()
                    .any(|file| !is_digest(&file.sha256))
            {
                return Err(InstallError::at(
                    ErrorCode::InstallStateDamaged,
                    path,
                    format!("invalid inventory or artifact identity for {version}"),
                ));
            }
        }
        Ok(())
    }
}

/// Folders whose complete contents matched their record, with the state of every file at
/// that moment. Kept in memory so that a status read or a launch doesn't hash several
/// hundred megabytes again while nothing has changed.
#[derive(Default)]
pub(super) struct Verified(Mutex<BTreeMap<PathBuf, (Inventory, Files)>>);

pub(super) struct Layout<'a> {
    data: &'a Path,
    verified: &'a Verified,
    harnesses: PathBuf,
    harness: PathBuf,
}

impl<'a> Layout<'a> {
    pub fn new(data: &'a Path, verified: &'a Verified, harness: Harness) -> Self {
        let harnesses = data.join("harnesses");
        let harness = harnesses.join(match harness {
            Harness::OpenCodeSignIns => "opencode-sign-ins",
            program => ListedHarness::from(program).as_str(),
        });
        Self {
            data,
            verified,
            harnesses,
            harness,
        }
    }

    fn chain(&self) -> Result<Option<(u64, u64)>> {
        for path in [self.data, &self.harnesses] {
            if directory_metadata(path)?.is_none() {
                return Ok(None);
            }
        }
        live_directory(&self.harness)
    }

    pub fn create_harness(&self) -> Result<()> {
        if directory_metadata(self.data)?.is_none() {
            return Err(InstallError::at(
                ErrorCode::UnsafePath,
                self.data,
                "data root is missing",
            ));
        }
        for path in [&self.harnesses, &self.harness] {
            if directory_metadata(path)?.is_none() {
                match private_fs::create_dir(path) {
                    Ok(()) => files::sync_dir(path.parent().expect("managed path has a parent"))
                        .map_err(|error| InstallError::io(ErrorCode::InstallFailed, path, error))?,
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
                    Err(error) => {
                        return Err(InstallError::io(ErrorCode::InstallFailed, path, error))
                    }
                }
                if directory_metadata(path)?.is_none() {
                    return Err(InstallError::at(
                        ErrorCode::UnsafePath,
                        path,
                        "directory disappeared",
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn read(&self) -> Result<State> {
        if self.chain()?.is_none() {
            return Ok(State::default());
        }
        let path = self.harness.join(STATE_FILE);
        match fs::symlink_metadata(&path) {
            Ok(metadata) if private_fs::regular(&metadata) => (),
            Ok(_) => {
                return Err(InstallError::at(
                    ErrorCode::UnsafePath,
                    &path,
                    "install state is not a regular file",
                ))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(State::default()),
            Err(error) => {
                return Err(InstallError::at(
                    ErrorCode::InstallStateDamaged,
                    &path,
                    error,
                ))
            }
        }
        let file = private_fs::open_regular(&path)
            .map_err(|error| InstallError::at(ErrorCode::InstallStateDamaged, &path, error))?;
        let state: State = serde_json::from_reader(BufReader::new(file))
            .map_err(|error| InstallError::at(ErrorCode::InstallStateDamaged, &path, error))?;
        state.validate(&path)?;
        Ok(state)
    }

    pub fn write(&self, state: &State) -> Result<()> {
        let path = self.harness.join(STATE_FILE);
        state.validate(&path)?;
        let parent = self.chain()?.ok_or_else(|| {
            InstallError::at(
                ErrorCode::UnsafePath,
                &self.harness,
                "install directory disappeared",
            )
        })?;
        let failed = |error| InstallError::io(ErrorCode::InstallFailed, &path, error);
        let mut staged = private_fs::temp_file_in(&self.harness).map_err(failed)?;
        serde_json::to_writer(&mut staged, state).map_err(|error| failed(error.into()))?;
        staged.write_all(b"\n").map_err(failed)?;
        staged.as_file().sync_all().map_err(failed)?;
        if self.chain()? != Some(parent) {
            return Err(InstallError::at(
                ErrorCode::UnsafePath,
                &self.harness,
                "install directory was replaced",
            ));
        }
        match fs::symlink_metadata(&path) {
            Ok(metadata) if private_fs::regular(&metadata) => (),
            Ok(_) => {
                return Err(InstallError::at(
                    ErrorCode::UnsafePath,
                    &path,
                    "install state is not a regular file",
                ))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(failed(error)),
        }
        staged.persist(&path).map_err(|error| failed(error.error))?;
        if let Err(error) = files::sync_dir(&self.harness) {
            // The new state is already visible. Reporting that the switch did not
            // happen could make the job try to roll back a committed selection.
            tracing::warn!(%error, path = %path.display(), "could not sync published install state");
        }
        Ok(())
    }

    pub fn child(&self, name: &str) -> PathBuf {
        self.harness.join(name)
    }

    pub fn child_id(&self, name: &str) -> Result<Option<DirectoryId>> {
        if !self
            .names()?
            .iter()
            .any(|actual| actual == OsStr::new(name))
        {
            // A case-insensitive lookup is not proof of the recorded spelling.
            return Ok(None);
        }
        let path = self.child(name);
        let (Some((parent, _)), Some((volume, file))) = (self.chain()?, live_directory(&path)?)
        else {
            return Ok(None);
        };
        if volume != parent {
            return Err(InstallError::at(
                ErrorCode::UnsafePath,
                &path,
                "directory is on another volume",
            ));
        }
        Ok(Some(DirectoryId(file)))
    }

    pub fn names(&self) -> Result<Vec<std::ffi::OsString>> {
        if self.chain()?.is_none() {
            return Ok(Vec::new());
        }
        fs::read_dir(&self.harness)
            .and_then(|items| {
                items
                    .map(|item| item.map(|item| item.file_name()))
                    .collect()
            })
            .map_err(|error| InstallError::at(ErrorCode::UnsafePath, &self.harness, error))
    }

    /// The version's folder, when it is ours: the directory this module renamed into place,
    /// or a selected version's exact files in another directory. Restoring a backup or
    /// moving to another computer gives every directory a new number. Fails when the files
    /// can't be compared: a folder nobody could look into isn't somebody else's.
    pub fn owned(&self, version: &str, record: &Record) -> Result<Option<DirectoryId>> {
        let Some(current) = self.child_id(version)? else {
            return Ok(None);
        };
        let ours = current == record.directory
            || record.phase == Phase::Committed && self.holds(&self.child(version), record)?;
        Ok(ours.then_some(current))
    }

    pub fn check_owned(&self, state: &State) -> Result<()> {
        for (version, record) in &state.versions {
            if self.owned(version, record)?.is_some() {
                walk(&self.child(version))?;
            }
            if let Some(name) = &record.staging_name {
                if self.child_id(name)? == Some(record.directory) {
                    walk(&self.child(name))?;
                }
            }
        }
        Ok(())
    }

    /// Prove that the folder still holds exactly the recorded files, and return the
    /// directory that was checked.
    pub fn agree(&self, version: &str, record: &Record) -> Result<DirectoryId> {
        let path = self.child(version);
        let Some(current) = self
            .child_id(version)?
            .filter(|id| *id == record.directory || record.phase == Phase::Committed)
        else {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &path,
                "recorded directory is missing or has a different identity",
            ));
        };
        if !self.holds(&path, record)? || self.child_id(version)? != Some(current) {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &path,
                "installed directory no longer matches its recorded inventory or identity",
            ));
        }
        Ok(current)
    }

    fn holds(&self, path: &Path, record: &Record) -> Result<bool> {
        let recorded = &record.inventory;
        // Finder writes its own file into a folder that somebody looks at. No program reads it.
        let listed = || -> Result<Files> {
            let (mut files, _) = walk(path)?;
            files.retain(|name, _| {
                recorded.contains_key(name) || name.rsplit('/').next() != Some(".DS_Store")
            });
            Ok(files)
        };
        let files = listed()?;
        if !files
            .iter()
            .map(|(name, stamp)| (name, stamp.size))
            .eq(recorded.iter().map(|(name, file)| (name, file.size)))
        {
            return Ok(false);
        }
        let known = || {
            self.verified
                .0
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        };
        if known()
            .get(path)
            .is_some_and(|(inventory, then)| inventory == recorded && *then == files)
        {
            return Ok(true);
        }
        // Scan again after hashing: a file rewritten meanwhile must not be remembered.
        if hash(path, &files, false)? != *recorded || listed()? != files {
            return Ok(false);
        }
        known().insert(path.to_owned(), (recorded.clone(), files));
        Ok(true)
    }

    /// The version's folder, when its files aren't the recorded ones any more. A folder with
    /// another number than the recorded one is taken for ours, brought back from a backup, only
    /// if one of its files still is.
    pub fn damaged(&self, version: &str, record: &Record) -> Result<Option<DirectoryId>> {
        match self.agree(version, record) {
            Ok(_) => return Ok(None),
            Err(error) if error.kind == ErrorCode::Conflict => (),
            Err(error) => return Err(error),
        }
        let Some(current) = self.child_id(version)? else {
            return Ok(None);
        };
        let ours = current == record.directory
            || record.phase == Phase::Committed && holds_any(&self.child(version), record)?;
        Ok(ours.then_some(current))
    }

    pub fn delete_version(&self, version: &str, record: &Record, active: &Activity) -> Result<()> {
        if active.pins.contains_key(version) {
            return Err(InstallError::busy());
        }
        if let Some(current) = self.owned(version, record)? {
            self.delete_owned_tree(version, current)?;
        }
        if let Some(name) = &record.staging_name {
            self.delete_owned_tree(name, record.directory)?;
        }
        Ok(())
    }

    pub fn delete_owned_tree(&self, name: &str, identity: DirectoryId) -> Result<()> {
        if self.child_id(name)? != Some(identity) {
            return Ok(());
        }
        let path = self.child(name);
        walk(&path)?;
        if self.child_id(name)? == Some(identity) {
            fs::remove_dir_all(&path)
                .and_then(|()| files::sync_dir(&self.harness))
                .map_err(|error| InstallError::io(ErrorCode::InstallFailed, &path, error))?;
        }
        Ok(())
    }

    /// Delete the staging and work folders that no record names. Only for a moment without a
    /// running install, whose folders have no record either until it is unpacked.
    pub fn delete_leftovers(&self) -> Result<()> {
        let state = self.read()?;
        for name in self.names()? {
            let Some(name) = name.to_str().filter(|name| {
                name.strip_prefix(".install-")
                    .is_some_and(|id| is_stage_id(id.strip_prefix("work-").unwrap_or(id)))
            }) else {
                continue;
            };
            let recorded = state
                .versions
                .values()
                .any(|record| record.staging_name.as_deref() == Some(name));
            if recorded || self.child_id(name)?.is_none() {
                continue;
            }
            // A stopped program may have left anything in its work folder. Links in it are
            // removed, never followed.
            let path = self.child(name);
            fs::remove_dir_all(&path)
                .and_then(|()| files::sync_dir(&self.harness))
                .map_err(|error| InstallError::io(ErrorCode::InstallFailed, &path, error))?;
        }
        Ok(())
    }

    pub fn sync_publication(&self) -> Result<()> {
        if self.chain()?.is_none() {
            return Err(InstallError::at(
                ErrorCode::UnsafePath,
                &self.harness,
                "install directory disappeared",
            ));
        }
        files::sync_dir(&self.harness)
            .map_err(|error| InstallError::io(ErrorCode::InstallFailed, &self.harness, error))
    }
}

fn holds_any(path: &Path, record: &Record) -> Result<bool> {
    let (files, _) = walk(path)?;
    for (name, recorded) in &record.inventory {
        let Some(stamp) = files.get(name).filter(|it| it.size == recorded.size) else {
            continue;
        };
        let one = Files::from([(name.clone(), stamp.clone())]);
        if hash(path, &one, false)?.get(name) == Some(recorded) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The unique end of a staging or work folder's name.
fn is_stage_id(id: &str) -> bool {
    uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.hyphenated().to_string() == id)
}

fn directory_metadata(path: &Path) -> Result<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if private_fs::directory(&metadata) => Ok(Some(metadata)),
        Ok(_) => Err(
            InstallError::at(ErrorCode::UnsafePath, path, "not a real directory").with_fact(
                crate::causes::HarnessCause::InstallFolderUnsafe {
                    folder: path.display().to_string(),
                },
            ),
        ),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(InstallError::at(ErrorCode::UnsafePath, path, error)),
    }
}

fn live_directory(path: &Path) -> Result<Option<(u64, u64)>> {
    if directory_metadata(path)?.is_none() {
        return Ok(None);
    }
    let result = (|| {
        let mut options = File::options();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW);
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            const BACKUP_SEMANTICS: u32 = 0x0200_0000;
            const OPEN_REPARSE_POINT: u32 = 0x0020_0000;
            options.custom_flags(BACKUP_SEMANTICS | OPEN_REPARSE_POINT);
        }
        let handle = options.open(path)?;
        if !private_fs::directory(&handle.metadata()?) {
            return Err(io::Error::other("not a real directory"));
        }
        files::volume_identity(&handle).map(Some)
    })();
    result.map_err(|error| InstallError::at(ErrorCode::UnsafePath, path, error))
}

pub(super) fn check_version(version: &str) -> Result<()> {
    if safe_version_component(version) {
        Ok(())
    } else {
        Err(InstallError::new(
            ErrorCode::UnsafePath,
            format!("not a safe private version name: {version:?}"),
        ))
    }
}

pub(super) fn check_relative(name: &str) -> Result<()> {
    if name.split('/').any(|part| {
        part.is_empty() || part.ends_with(['.', ' ']) || part.contains(['\\', ':', '\0'])
    }) {
        return Err(InstallError::new(
            ErrorCode::UnsafePath,
            format!("not a safe relative install path: {name:?}"),
        ));
    }
    Ok(())
}

pub(super) fn is_digest(text: &str) -> bool {
    text.len() == 64 && text.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub(super) fn staged_entry(root: &Path, entry: &str) -> Result<PathBuf> {
    walk(root)?;
    let path = root.join(entry);
    check_tree_directories(root, path.parent().expect("relative entry has a parent"))?;
    match fs::symlink_metadata(&path) {
        Ok(metadata) if private_fs::regular(&metadata) => Ok(path),
        Ok(_) => Err(InstallError::at(
            ErrorCode::UnsafePath,
            &path,
            "staged entry is not a regular file",
        )),
        Err(error) => Err(InstallError::at(ErrorCode::UnsafePath, &path, error)),
    }
}

/// Create the folder `name` below `root` and those on the way to it. Refuses one that is
/// there already, so that what is unpacked into it mixes with nothing.
pub(super) fn create_below(root: &Path, name: &str) -> Result<()> {
    check_relative(name)?;
    let mut path = root.to_owned();
    let mut parts = name.split('/').peekable();
    while let Some(part) = parts.next() {
        path.push(part);
        if parts.peek().is_some() && directory_metadata(&path)?.is_some() {
            continue;
        }
        private_fs::create_dir(&path)
            .map_err(|error| InstallError::io(ErrorCode::InstallFailed, &path, error))?;
    }
    Ok(())
}

type Files = BTreeMap<String, Stamp>;

/// What changes when a regular file is written, replaced or restored.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Stamp {
    size: u64,
    #[cfg(unix)]
    written: [i64; 6],
    #[cfg(windows)]
    written: [u64; 2],
    #[cfg(not(any(unix, windows)))]
    written: Option<std::time::SystemTime>,
}

impl Stamp {
    fn new(metadata: &Metadata) -> Self {
        #[cfg(unix)]
        let written = {
            use std::os::unix::fs::MetadataExt;
            [
                metadata.dev() as i64,
                metadata.ino() as i64,
                metadata.mtime(),
                metadata.mtime_nsec(),
                metadata.ctime(),
                metadata.ctime_nsec(),
            ]
        };
        #[cfg(windows)]
        let written = {
            use std::os::windows::fs::MetadataExt;
            [metadata.creation_time(), metadata.last_write_time()]
        };
        #[cfg(not(any(unix, windows)))]
        let written = metadata.modified().ok();
        Self {
            size: metadata.len(),
            written,
        }
    }
}

/// List every regular file and every directory without following a link. Anything else in
/// the tree is refused.
fn walk(root: &Path) -> Result<(Files, Vec<PathBuf>)> {
    let mut files = Files::new();
    let mut directories = vec![(String::new(), root.to_owned())];
    let mut visited = Vec::new();
    while let Some((prefix, path)) = directories.pop() {
        let unsafe_path = |error| InstallError::at(ErrorCode::UnsafePath, &path, error);
        check_tree_directories(root, &path)?;
        for item in fs::read_dir(&path).map_err(unsafe_path)? {
            let item = item.map_err(unsafe_path)?;
            let path = item.path();
            let name = item.file_name().into_string().map_err(|_| {
                InstallError::at(ErrorCode::UnsafePath, &path, "file name is not UTF-8")
            })?;
            let relative = format!("{prefix}{name}");
            check_relative(&relative)?;
            let metadata = fs::symlink_metadata(&path)
                .map_err(|error| InstallError::at(ErrorCode::UnsafePath, &path, error))?;
            if private_fs::directory(&metadata) {
                directories.push((format!("{relative}/"), path));
            } else if private_fs::regular(&metadata) {
                files.insert(relative, Stamp::new(&metadata));
            } else {
                return Err(InstallError::at(
                    ErrorCode::UnsafePath,
                    &path,
                    "not a real directory or regular file",
                )
                .with_fact(crate::causes::HarnessCause::InstallFolderUnsafe {
                    folder: root.display().to_string(),
                }));
            }
        }
        visited.push(path);
    }
    Ok((files, visited))
}

#[cfg(test)]
thread_local! {
    pub(super) static HASHED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn hash(root: &Path, files: &Files, sync: bool) -> Result<Inventory> {
    let mut inventory = Inventory::new();
    for name in files.keys() {
        #[cfg(test)]
        HASHED.set(HASHED.get() + 1);
        let path = root.join(name);
        check_tree_directories(root, path.parent().expect("a listed file has a parent"))?;
        let unsafe_path = |error| InstallError::at(ErrorCode::UnsafePath, &path, error);
        let mut file = private_fs::open_regular(&path).map_err(unsafe_path)?;
        let mut digest = Sha256::new();
        let size = io::copy(&mut file, &mut digest).map_err(unsafe_path)?;
        // Windows refuses to flush a handle that was opened for reading.
        if sync && cfg!(unix) {
            file.sync_all()
                .map_err(|error| InstallError::io(ErrorCode::InstallFailed, &path, error))?;
        }
        inventory.insert(
            name.clone(),
            InventoryFile {
                size,
                sha256: format!("{:x}", digest.finalize()),
            },
        );
    }
    Ok(inventory)
}

fn check_tree_directories(root: &Path, leaf: &Path) -> Result<()> {
    let mut components: Vec<_> = leaf.ancestors().take_while(|path| *path != root).collect();
    components.push(root);
    for path in components.into_iter().rev() {
        if directory_metadata(path)?.is_none() {
            return Err(InstallError::at(
                ErrorCode::UnsafePath,
                path,
                "directory disappeared",
            ));
        }
    }
    Ok(())
}
