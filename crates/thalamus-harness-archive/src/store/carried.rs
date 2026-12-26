//! A part's files when its chat moves to another computer: which ones there are, whether what
//! arrives goes on from what is here, and putting it in place.
//!
//! The files travel as they are. Nothing here decrypts a message, and a file is read in small
//! pieces, because a part can have several hundred megabytes. The caller keeps
//! other writers away meanwhile; [`Store::place`] also takes the lease that every writer takes.

use std::collections::BTreeSet;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

use broca_session_store::backend::{BackendError, LocalBackend, SessionAddr, SessionBackend};
use broca_session_store::head::{self, Head};
use broca_session_store::session::{PartError, PartSession};
use sha2::{Digest, Sha256};

use super::{storage, unreadable, PartName, SessionError, Store};
use crate::{ArchiveError, DeploymentKey, Reader, SealedPart};

/// How much of a file is held in memory at once.
const PIECE: usize = 1 << 20;
/// Each part has a folder of its own in every one of these.
const FOLDERS: [&str; 3] = ["objects", "logs", "heads"];
/// Where a deletion that was cut short is marked.
const DELETING: &str = "head.deleting";

/// One file of a part.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct PartFile {
    /// Its place in the archive folder, with `/` between the folders.
    pub name: String,
    pub len: u64,
    pub sha256: String,
}

/// The files of a part and what a reader of them needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Contents {
    pub name: PartName,
    /// The numbers of the storage keys that lock the part.
    pub keys: Vec<u16>,
    /// The names of the formats that its records are in.
    pub formats: Vec<String>,
    /// Every file, the head last.
    pub files: Vec<PartFile>,
}

/// What this computer has of a part that arrives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// No part. Files without a head can lie there, left by a deletion that was cut short.
    Absent,
    Same,
    /// An earlier state of the same part.
    Older,
    /// Another part, or something that what arrives doesn't hold.
    Differs,
}

/// The folder name that a part named `name` has in the archive.
pub fn part_address(name: &PartName) -> Result<String, ArchiveError> {
    Ok(name.location()?.0 .0)
}

/// The same for the part that a reference names by `locator`. `None` for a text that is no
/// locator.
pub fn locator_address(locator: &str) -> Option<&str> {
    let (_, rest) = locator.split_once('.')?;
    let address = rest.split_once('.')?.0;
    let hex = |byte: u8| matches!(byte, b'0'..=b'9' | b'a'..=b'f');
    (address.len() == 16 && address.bytes().all(hex)).then_some(address)
}

fn backend(error: BackendError) -> ArchiveError {
    storage(error.into())
}

/// Read the head stored for the part's session, and check that it is that session's.
fn head_of(
    root: &Path,
    keys: &DeploymentKey,
    session: &PartSession,
) -> Result<Option<(Head, u64)>, ArchiveError> {
    let stored = LocalBackend::new(root).read_stored_head(session.addr());
    let Some((stored, version)) = stored.map_err(backend)? else {
        return Ok(None);
    };
    let (head, _) =
        head::open(&stored, keys).map_err(|error| storage(SessionError::Head(error)))?;
    if !session.is_of(&head.triple) {
        return Err(PartError::Mismatch.into());
    }
    Ok(Some((head, version)))
}

fn incarnation(head: &Head) -> String {
    let bytes = head.incarnation.0.iter();
    bytes.map(|byte| format!("{byte:02x}")).collect()
}

/// The digest of the first `limit` bytes of the file, and how many there were.
fn digest(path: &Path, limit: u64) -> std::io::Result<(String, u64)> {
    let mut file = File::open(path)?.take(limit);
    let (mut hash, mut len) = (Sha256::new(), 0);
    let mut piece = vec![0; PIECE];
    loop {
        let read = file.read(&mut piece)?;
        if read == 0 {
            return Ok((format!("{:x}", hash.finalize()), len));
        }
        hash.update(&piece[..read]);
        len += read as u64;
    }
}

fn is(path: &Path, file: &PartFile) -> std::io::Result<bool> {
    match std::fs::metadata(path) {
        Ok(found) if !found.is_file() || found.len() != file.len => Ok(false),
        Ok(_) => Ok(digest(path, u64::MAX)? == (file.sha256.clone(), file.len)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

/// Make the names in `folder` survive a loss of power.
fn sync(folder: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    File::open(folder)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = folder;
    Ok(())
}

fn create_folders(folder: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(folder)
}

/// Whether `name` is a file that a part in the folder `address` can have. Anything else could
/// lie outside the part.
fn belongs(name: &str, address: &str) -> bool {
    let parts: Vec<&str> = name.split('/').collect();
    let safe = |part: &&str| {
        !part.is_empty()
            && !part.starts_with('.')
            && part
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    };
    let digits = |text: &str| text.bytes().all(|byte| byte.is_ascii_digit());
    if parts.len() < 3 || parts[1] != address || !parts.iter().all(safe) {
        return false;
    }
    match (parts[0], &parts[2..]) {
        ("objects", _) => true,
        ("logs", [log]) => log.len() == 32 && !log.contains(['.', '_', '-']),
        ("heads", ["head"]) => true,
        ("heads", ["v", version]) => digits(version),
        _ => false,
    }
}

impl Store {
    /// Where the archive keeps the file `name` of the part at `locator`.
    pub fn file(&self, locator: &str, name: &str) -> Result<PathBuf, ArchiveError> {
        match locator_address(locator) {
            Some(address) if belongs(name, address) => Ok(self.root.join(name)),
            _ => Err(unreadable("a file name that no sealed part has")),
        }
    }

    /// The names of the files that the part in folder `address` has, the head last. What a
    /// write left unfinished isn't one of them.
    fn names(&self, address: &SessionAddr) -> std::io::Result<Vec<String>> {
        let mut names = Vec::new();
        let mut folders: Vec<String> = FOLDERS
            .iter()
            .map(|folder| format!("{folder}/{}", address.0))
            .collect();
        while let Some(folder) = folders.pop() {
            let entries = match std::fs::read_dir(self.root.join(&folder)) {
                Ok(entries) => entries,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            for entry in entries {
                let entry = entry?;
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                let name = format!("{folder}/{name}");
                if entry.file_type()?.is_dir() {
                    folders.push(name);
                } else if belongs(&name, &address.0) {
                    names.push(name);
                }
            }
        }
        names.sort_by_key(|name| (name.ends_with("/head"), name.clone()));
        Ok(names)
    }

    /// The name of the sealed session that `part` is.
    pub fn name_of(&self, part: &SealedPart) -> Result<PartName, ArchiveError> {
        let session = PartSession::of(&part.locator, &part.incarnation)?;
        let (head, _) = head_of(&self.root, &self.key, &session)?
            .ok_or(ArchiveError::Part(PartError::Missing))?;
        Ok(PartName {
            project_root: head.triple.project_root,
            harness: head.triple.harness,
            session: head.triple.session,
        })
    }

    /// The files of `part` as they are now, each with its digest.
    pub fn contents(&self, part: &SealedPart) -> Result<Contents, ArchiveError> {
        let session = PartSession::of(&part.locator, &part.incarnation)?;
        let (head, _) = head_of(&self.root, &self.key, &session)?
            .ok_or(ArchiveError::Part(PartError::Missing))?;
        if incarnation(&head) != part.incarnation {
            return Err(PartError::Mismatch.into());
        }
        let mut files = Vec::new();
        for name in self.names(session.addr())? {
            let (sha256, len) = digest(&self.root.join(&name), u64::MAX)?;
            files.push(PartFile { name, len, sha256 });
        }
        Ok(Contents {
            keys: head.keys.iter().map(|key| key.deployment).collect(),
            formats: head.features,
            name: PartName {
                project_root: head.triple.project_root,
                harness: head.triple.harness,
                session: head.triple.session,
            },
            files,
        })
    }

    /// What this archive has of the part whose `files` lie complete in `staged`. `known` is the
    /// part as this computer recorded it: all of it has to be in what arrives.
    pub async fn standing(
        &self,
        staged: &Store,
        part: &SealedPart,
        files: &[PartFile],
        known: Option<&SealedPart>,
    ) -> Result<Standing, ArchiveError> {
        let session = PartSession::of(&part.locator, &part.incarnation)?;
        let here = match head_of(&self.root, &self.key, &session) {
            Ok(None) => return Ok(Standing::Absent),
            Ok(Some(here)) => here,
            Err(ArchiveError::Part(_) | ArchiveError::Unreadable(_)) => {
                return Ok(Standing::Differs)
            }
            Err(error) => return Err(error),
        };
        let (coming, version) = head_of(&staged.root, &staged.key, &session)?
            .ok_or_else(|| unreadable("the part that arrived has no head"))?;
        let earlier = here.0.session_id == coming.session_id
            && here.0.incarnation == coming.incarnation
            && here.1 < version;
        let mut standing = Standing::Same;
        for file in files {
            let path = self.root.join(&file.name);
            if !path.exists() || is(&path, file)? {
                continue;
            }
            let grown = file.name.starts_with("logs/") && {
                let (sha256, len) = digest(&path, u64::MAX)?;
                len < file.len && digest(&staged.root.join(&file.name), len)?.0 == sha256
            };
            if !grown && !(file.name.ends_with("/head") && earlier) {
                return Ok(Standing::Differs);
            }
            standing = Standing::Older;
        }
        // A part of which this computer has a later head went on here.
        let versions = LocalBackend::new(&self.root).head_versions(session.addr());
        if versions.map_err(backend)?.last() > Some(&version) || here.1 > version {
            return Ok(Standing::Differs);
        }
        if let Some(known) = known {
            match Reader::open(&staged.root, &staged.key, known).await {
                Ok(_) => {}
                Err(ArchiveError::Part(_)) => return Ok(Standing::Differs),
                Err(error) => return Err(error),
            }
        }
        Ok(standing)
    }

    /// Put the `files` of `part` from `staged` in their places, and delete what the part had
    /// beside them. They count from the moment the head is there, which goes last, after every
    /// other file is safe on the disk. A call after a stop goes on: what `staged` no longer has
    /// must be in its place already.
    ///
    /// `before` is told each file before it is moved, and can stop the work there.
    pub fn place(
        &self,
        staged: &Store,
        part: &SealedPart,
        files: &[PartFile],
        before: &mut dyn FnMut(&str) -> std::io::Result<()>,
    ) -> Result<(), ArchiveError> {
        let session = PartSession::of(&part.locator, &part.incarnation)?;
        let head = match head_of(&staged.root, &staged.key, &session)? {
            Some((head, _)) => head,
            None => {
                head_of(&self.root, &self.key, &session)?
                    .ok_or_else(|| unreadable("the part that arrived has no head"))?
                    .0
            }
        };
        let name = &head.triple;
        let scope = [&name.project_root, &name.harness, &name.session].map(String::as_str);
        let _lease = self.acquire(&scope.join("\u{1f}"))?;
        let mut waiting = Vec::new();
        for file in files {
            if !belongs(&file.name, &session.addr().0) {
                return Err(unreadable("a file name that no sealed part has"));
            }
            let from = staged.root.join(&file.name);
            if from.exists() {
                if !is(&from, file)? {
                    return Err(unreadable("a file that arrived has changed since"));
                }
                waiting.push((from, file));
            } else if !is(&self.root.join(&file.name), file)? {
                return Err(unreadable("a file that arrived is gone"));
            }
        }
        waiting.sort_by_key(|(_, file)| (file.name.ends_with("/head"), file.name.clone()));
        let mut changed = BTreeSet::new();
        for (from, file) in waiting {
            before(&file.name)?;
            let to = self.root.join(&file.name);
            let folder = to.parent().unwrap_or(&self.root);
            create_folders(folder)?;
            if file.name.ends_with("/head") {
                sync_all(&mut changed)?;
                let formats: Vec<&str> = head.features.iter().map(String::as_str).collect();
                let files = LocalBackend::new(&self.root);
                files.require_features(&formats).map_err(backend)?;
            }
            std::fs::rename(&from, &to)?;
            let above = folder.ancestors();
            let above = above.take_while(|folder| folder.starts_with(&self.root));
            changed.extend(above.map(Path::to_owned));
        }
        sync_all(&mut changed)?;
        self.drop_others(session.addr(), files)
    }

    /// Delete the files of the part in folder `address` that aren't in `files`: an earlier state
    /// of the part named them.
    fn drop_others(&self, address: &SessionAddr, files: &[PartFile]) -> Result<(), ArchiveError> {
        let named: BTreeSet<&str> = files.iter().map(|file| file.name.as_str()).collect();
        let mut others = self.names(address)?;
        others.retain(|name| !named.contains(name.as_str()));
        others.push(format!("heads/{}/{DELETING}", address.0));
        for name in others {
            match std::fs::remove_file(self.root.join(name)) {
                Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                    return Err(error.into())
                }
                _ => {}
            }
        }
        Ok(())
    }
}

/// Sync `folders`, the deepest first, and forget them.
fn sync_all(folders: &mut BTreeSet<PathBuf>) -> std::io::Result<()> {
    while let Some(folder) = folders.pop_last() {
        sync(&folder)?;
    }
    Ok(())
}
