use std::{
    collections::BTreeMap,
    ffi::OsStr,
    fs::{self, File, Metadata},
    io::{self, BufReader, Write},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thalamus_harness::files;
use thalamus_harness_support::private_fs;

use crate::harness_versions::{safe_version_component, Harness as ListedHarness};

use super::{Activity, ArtifactId, ErrorCode, Harness, InstallError, Phase, Result};

const STATE_FILE: &str = ".install-state.json";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectoryId {
    volume: u64,
    file: u64,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InventoryFile {
    size: u64,
    sha256: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    pub artifact: ArtifactId,
    inventory: BTreeMap<String, InventoryFile>,
    pub directory: DirectoryId,
    pub phase: Phase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staging_name: Option<String>,
}

impl Record {
    pub fn from_stage(
        path: &Path,
        directory: DirectoryId,
        artifact: ArtifactId,
        name: String,
    ) -> Result<Self> {
        let inventory = inventory(path, Scan::Seal)?;
        if !inventory.contains_key(&artifact.entry) {
            return Err(InstallError::at(
                ErrorCode::UnsafePath,
                path,
                "staged entry is not a regular file",
            ));
        }
        Ok(Self {
            artifact,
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
                    || !name.strip_prefix(".install-").is_some_and(|id| {
                        uuid::Uuid::parse_str(id)
                            .is_ok_and(|uuid| uuid.hyphenated().to_string() == id)
                    })
                {
                    return Err(InstallError::at(
                        ErrorCode::UnsafePath,
                        path,
                        "invalid staging directory name",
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

pub(super) struct Layout<'a> {
    data: &'a Path,
    harnesses: PathBuf,
    harness: PathBuf,
}

impl<'a> Layout<'a> {
    pub fn new(data: &'a Path, harness: Harness) -> Self {
        let harnesses = data.join("harnesses");
        let harness = harnesses.join(ListedHarness::from(harness).as_str());
        Self {
            data,
            harnesses,
            harness,
        }
    }

    fn chain(&self) -> Result<Option<DirectoryId>> {
        for path in [self.data, &self.harnesses] {
            if directory_metadata(path)?.is_none() {
                return Ok(None);
            }
        }
        directory_id(&self.harness)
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
                        .map_err(|error| InstallError::at(ErrorCode::InstallFailed, path, error))?,
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
                    Err(error) => {
                        return Err(InstallError::at(ErrorCode::InstallFailed, path, error))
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
        let failed = |error| InstallError::at(ErrorCode::InstallFailed, &path, error);
        let mut staged = private_fs::temp_file_in(&self.harness).map_err(failed)?;
        serde_json::to_writer(&mut staged, state)
            .map_err(|error| InstallError::at(ErrorCode::InstallFailed, &path, error))?;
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
        directory_id(&self.child(name))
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

    pub fn owns(&self, version: &str, record: &Record) -> Result<bool> {
        Ok(self.child_id(version)? == Some(record.directory))
    }

    pub fn check_owned(&self, state: &State) -> Result<()> {
        for (version, record) in &state.versions {
            if self.owns(version, record)? {
                inventory(&self.child(version), Scan::Containment)?;
            }
            if let Some(name) = &record.staging_name {
                if self.child_id(name)? == Some(record.directory) {
                    inventory(&self.child(name), Scan::Containment)?;
                }
            }
        }
        Ok(())
    }

    pub fn agree(&self, version: &str, record: &Record) -> Result<()> {
        let path = self.child(version);
        if !self.owns(version, record)? {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &path,
                "recorded directory is missing or has a different identity",
            ));
        }
        let actual = inventory(&path, Scan::Hash)?;
        if actual != record.inventory || !self.owns(version, record)? {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &path,
                "installed directory no longer matches its recorded inventory or identity",
            ));
        }
        Ok(())
    }

    pub fn delete_version(&self, version: &str, record: &Record, active: &Activity) -> Result<()> {
        if active.pins.contains_key(version) {
            return Err(InstallError::busy());
        }
        self.delete_owned_tree(version, record.directory)?;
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
        inventory(&path, Scan::Containment)?;
        if self.child_id(name)? == Some(identity) {
            fs::remove_dir_all(&path)
                .and_then(|()| files::sync_dir(&self.harness))
                .map_err(|error| InstallError::at(ErrorCode::InstallFailed, &path, error))?;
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
            .map_err(|error| InstallError::at(ErrorCode::InstallFailed, &self.harness, error))
    }
}

fn directory_metadata(path: &Path) -> Result<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if private_fs::directory(&metadata) => Ok(Some(metadata)),
        Ok(_) => Err(InstallError::at(
            ErrorCode::UnsafePath,
            path,
            "not a real directory",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(InstallError::at(ErrorCode::UnsafePath, path, error)),
    }
}

fn directory_id(path: &Path) -> Result<Option<DirectoryId>> {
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
        let (volume, file) = files::volume_identity(&handle)?;
        Ok(Some(DirectoryId { volume, file }))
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
    inventory(root, Scan::Containment)?;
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scan {
    Containment,
    Hash,
    Seal,
}

fn inventory(root: &Path, scan: Scan) -> Result<BTreeMap<String, InventoryFile>> {
    let mut files = BTreeMap::new();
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
            let unsafe_path = |error| InstallError::at(ErrorCode::UnsafePath, &path, error);
            let metadata = fs::symlink_metadata(&path).map_err(unsafe_path)?;
            if private_fs::directory(&metadata) {
                directories.push((format!("{relative}/"), path));
            } else if private_fs::regular(&metadata) {
                if scan != Scan::Containment {
                    let mut file = private_fs::open_regular(&path).map_err(unsafe_path)?;
                    let mut digest = Sha256::new();
                    let size = io::copy(&mut file, &mut digest).map_err(unsafe_path)?;
                    files.insert(
                        relative,
                        InventoryFile {
                            size,
                            sha256: format!("{:x}", digest.finalize()),
                        },
                    );
                    #[cfg(unix)]
                    if scan == Scan::Seal {
                        file.sync_all().map_err(|error| {
                            InstallError::at(ErrorCode::InstallFailed, &path, error)
                        })?;
                    }
                }
            } else {
                return Err(InstallError::at(
                    ErrorCode::UnsafePath,
                    &path,
                    "not a real directory or regular file",
                ));
            }
        }
        if scan == Scan::Seal {
            visited.push(path);
        }
    }
    for path in visited.iter().rev() {
        check_tree_directories(root, path)?;
        files::sync_dir(path)
            .map_err(|error| InstallError::at(ErrorCode::InstallFailed, path, error))?;
    }
    Ok(files)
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

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(super) fn publish_new(from: &Path, to: &Path) -> io::Result<()> {
    use rustix::fs::{renameat_with, RenameFlags, CWD};
    renameat_with(CWD, from, CWD, to, RenameFlags::NOREPLACE).map_err(Into::into)
}

#[cfg(windows)]
pub(super) fn publish_new(from: &Path, to: &Path) -> io::Result<()> {
    if files::move_new(from, to)? {
        Ok(())
    } else {
        Err(io::ErrorKind::AlreadyExists.into())
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
pub(super) fn publish_new(_from: &Path, _to: &Path) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "exclusive directory rename is unavailable",
    ))
}
