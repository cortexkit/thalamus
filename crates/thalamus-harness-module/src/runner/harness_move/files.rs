use super::{unavailable, Direction, Intent, Refusal};
use crate::agent_data::receive::stage::{mkdir, sync_directory};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

pub(super) struct Files {
    pub file: Option<PathBuf>,
    pub list: PathBuf,
    pub staged_file: PathBuf,
    pub staged_list: PathBuf,
}

impl Files {
    pub fn new(root: &Path, intent: &Intent) -> Self {
        if intent.direction() == Direction::ToOpenCode {
            let session = root.join("harness-moves").join(intent.native());
            return Self {
                file: None,
                list: session.join("move-list.json"),
                staged_file: session.join(".harness-move-import"),
                staged_list: session.join(".harness-move-list"),
            };
        }
        let session = root
            .join("claude-code/sessions")
            .join(intent.id.to_string());
        let file = crate::claude_code::process::session_file(
            &session,
            Path::new(&intent.folder),
            intent.id,
        );
        Self {
            list: file.with_extension("move-list.json"),
            file: Some(file),
            staged_file: session.join(".harness-move-journal"),
            staged_list: session.join(".harness-move-list"),
        }
    }

    pub fn prepare(&self) -> Result<(), Refusal> {
        parents(&self.list)
    }

    pub fn publish(&self, journal: &str, list: &str) -> Result<(), Refusal> {
        if let Some(file) = &self.file {
            publish(&self.staged_file, file, journal)?;
        }
        publish(&self.staged_list, &self.list, list)
    }

    pub fn discard(&self, digests: Option<(&str, &str)>) -> Result<(), Refusal> {
        if let Some((journal, list)) = digests {
            if let Some(file) = &self.file {
                remove_owned(file, journal)?;
            }
            remove_owned(&self.list, list)?;
        }
        self.clear_staging()
    }

    pub fn clear_staging(&self) -> Result<(), Refusal> {
        remove(&self.staged_file)?;
        remove(&self.staged_list)
    }
}

fn parents(path: &Path) -> Result<(), Refusal> {
    let parents: Vec<_> = path.ancestors().skip(1).collect();
    for dir in parents.into_iter().rev() {
        match fs::symlink_metadata(dir) {
            Ok(meta) if meta.is_dir() => (),
            Ok(_) => return Err(unavailable(format!("{} is not a directory", dir.display()))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                mkdir(dir).map_err(|e| unavailable(e.message))?
            }
            Err(error) => return Err(unavailable(error)),
        }
    }
    Ok(())
}

pub(super) fn persist(file: tempfile::NamedTempFile, path: &Path) -> Result<(), Refusal> {
    file.as_file().sync_all().map_err(unavailable)?;
    file.persist(path).map_err(unavailable)?;
    sync_directory(path.parent().expect("move output has a parent"))
        .map_err(|e| unavailable(e.message))
}

pub(super) fn write<T: serde::Serialize>(path: &Path, body: &T) -> Result<(), Refusal> {
    parents(path)?;
    let mut file =
        crate::private_fs::temp_file_in(path.parent().expect("move output has a parent"))
            .map_err(unavailable)?;
    serde_json::to_writer(&mut file, body).map_err(unavailable)?;
    file.write_all(b"\n").map_err(unavailable)?;
    persist(file, path)
}

pub(super) fn digest(path: &Path) -> Result<String, Refusal> {
    let mut file = fs::File::open(path).map_err(unavailable)?;
    let mut digest = Sha256::new();
    io::copy(&mut file, &mut digest).map_err(unavailable)?;
    Ok(format!("{:x}", digest.finalize()))
}

fn publish(from: &Path, to: &Path, expected: &str) -> Result<(), Refusal> {
    match fs::hard_link(from, to) {
        Ok(()) => (),
        // A crash can leave the journal linked but not yet admitted. Never replace
        // an existing journal; only recognize the exact bytes staged for this move.
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => check_owned(to, expected)?,
        Err(error) => return Err(unavailable(error)),
    }
    sync_directory(to.parent().expect("move output has a parent"))
        .map_err(|e| unavailable(e.message))
}

fn check_owned(path: &Path, expected: &str) -> Result<(), Refusal> {
    if !fs::symlink_metadata(path).is_ok_and(|meta| meta.is_file()) || digest(path)? != expected {
        return Err(unavailable(format!(
            "move output path {} is occupied",
            path.display()
        )));
    }
    Ok(())
}

fn remove_owned(path: &Path, expected: &str) -> Result<(), Refusal> {
    if fs::symlink_metadata(path).is_err_and(|e| e.kind() == io::ErrorKind::NotFound) {
        return Ok(());
    }
    check_owned(path, expected)?;
    remove(path)
}

fn remove(path: &Path) -> Result<(), Refusal> {
    match fs::remove_file(path) {
        Ok(()) => sync_directory(path.parent().expect("move output has a parent"))
            .map_err(|e| unavailable(e.message)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(unavailable(error)),
    }
}
