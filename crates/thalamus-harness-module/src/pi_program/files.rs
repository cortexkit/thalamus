//! The folders below `hosts/pi`: made whole, kept while a Pi uses them, then deleted.

use std::{
    collections::BTreeSet,
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use thalamus_harness::files::retry_held;
use thalamus_holder::record::{self, Absence};

use super::own_copy::is_copy;
use crate::{private_fs, publish_new::publish_new};

/// Files beside a holder's record that say what its Pi runs from. Not `.json`: every such
/// file there is read as a holder's record.
const NOTE: &str = "pi-files";
/// Folders that aren't finished, or are being deleted. No Pi uses them.
const UNFINISHED: &str = ".unfinished-";
/// In a copy or a set of plugins: how many files it has, and their size.
const COUNT: &str = "copied.json";

/// The folders a Pi runs from, by their names in `hosts/pi`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Uses {
    pub copy: String,
    pub sign_ins: String,
}

impl Uses {
    pub fn names(&self) -> [&str; 2] {
        [&self.copy, &self.sign_ins]
    }

    pub fn note(&self, root: &Path, holder: &str) -> io::Result<()> {
        let holders = thalamus_holder::holders_dir(root);
        record::private_dir(&holders)?;
        record::write_private_atomically(
            &holders.join(format!("{holder}.{NOTE}")),
            &serde_json::to_vec(self)?,
        )
    }
}

/// The folders from which Pis run, and `starting`, those of the Pis being started. Notes of
/// Pis that are gone are removed.
///
/// An error when one can't be told: then nothing may be deleted.
pub(super) fn in_use(root: &Path, starting: Vec<String>) -> io::Result<Vec<String>> {
    let holders = thalamus_holder::holders_dir(root);
    let entries = match fs::read_dir(&holders) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(starting),
        Err(error) => return Err(error),
    };
    let mut used: BTreeSet<_> = starting.iter().cloned().collect();
    for entry in entries {
        let name = entry?.file_name();
        let Some(holder) = name
            .to_str()
            .and_then(|name| name.strip_suffix(NOTE)?.strip_suffix('.'))
        else {
            continue;
        };
        let note = holders.join(&name);
        let uses: Uses = serde_json::from_slice(&fs::read(&note)?)?;
        let gone = record::read_record(&record::record_path(&holders, holder))?
            .is_none_or(|record| record::absence(&record) == Absence::Gone);
        if gone {
            // The note of a Pi being started is written before its holder's record.
            if !uses
                .names()
                .iter()
                .any(|name| starting.iter().any(|it| it == name))
            {
                fs::remove_file(&note)?;
            }
            continue;
        }
        used.extend(uses.names().map(str::to_owned));
    }
    Ok(used.into_iter().collect())
}

/// Delete every folder in `folder` that this module made, except `keep`. One that can't be
/// deleted doesn't keep the others; calling it again tries that one again.
pub(super) fn delete_others(folder: &Path, keep: &[String]) -> io::Result<()> {
    let entries = match fs::read_dir(folder) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let mut result = Ok(());
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let unfinished = name.starts_with(UNFINISHED);
        let ours = unfinished || is_copy(name) || name.starts_with("sign-ins-");
        if !ours || keep.iter().any(|kept| kept == name) || !entry.file_type()?.is_dir() {
            continue;
        }
        // Under its own name a folder is always whole, also when the computer stops while
        // this one is deleted.
        let doomed = if unfinished {
            entry.path()
        } else {
            let doomed = unfinished_path(folder);
            if let Err(error) = fs::rename(entry.path(), &doomed) {
                result = Err(error);
                continue;
            }
            doomed
        };
        if let Err(error) = fs::remove_dir_all(&doomed) {
            result = Err(error);
        }
    }
    result
}

fn unfinished_path(folder: &Path) -> PathBuf {
    folder.join(format!("{UNFINISHED}{}", uuid::Uuid::new_v4()))
}

/// A folder while it is filled. It gets its name once it is whole; until then dropping it
/// deletes it.
pub(super) struct Stage(Option<PathBuf>);

impl Stage {
    pub fn new(folder: &Path) -> io::Result<Self> {
        let path = unfinished_path(folder);
        private_fs::create_dir(&path)?;
        Ok(Self(Some(path)))
    }

    pub fn path(&self) -> &Path {
        self.0.as_deref().expect("published once")
    }

    /// Its name in the folder of all the others.
    pub fn name(&self) -> Option<String> {
        Some(self.path().file_name()?.to_str()?.to_owned())
    }

    /// Put the folder at `to`, in place of a damaged one that is there. It can block for some
    /// seconds: a virus scanner may still look at the new files.
    pub fn publish(mut self, to: &Path) -> io::Result<()> {
        let from = self.path();
        let publish = || retry_held(|| publish_new(from, to));
        if let Err(error) = publish() {
            if error.kind() != io::ErrorKind::AlreadyExists {
                return Err(error);
            }
            let damaged = unfinished_path(to.parent().expect("a folder of the module"));
            retry_held(|| fs::rename(to, &damaged))?;
            publish()?;
            let _ = retry_held(|| fs::remove_dir_all(&damaged));
        }
        self.0 = None;
        Ok(())
    }
}

impl Drop for Stage {
    // Tried once: it runs on whatever thread drops the stage, and the next clean-up deletes
    // what is left.
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            if let Err(error) = fs::remove_dir_all(&path) {
                tracing::warn!(path = %path.display(), %error, "an unfinished folder can't be deleted yet");
            }
        }
    }
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
struct Count {
    files: u64,
    bytes: u64,
}

/// Record in `folder` how many files it has. Its files aren't flushed one by one, so a
/// computer that loses power can leave some of them empty. The record itself is flushed.
pub(super) fn count(folder: &Path) -> io::Result<()> {
    let count = counted(folder)?;
    let mut file = fs::File::create(folder.join(COUNT))?;
    file.write_all(&serde_json::to_vec(&count)?)?;
    file.sync_all()
}

/// Whether the set of sign-in plugins in `folder` still has the files it was made with. Earlier
/// versions of CortexKit recorded no count. Such a set is used while each of `plugins`, the
/// plugins' folders in it, has a readable `package.json`, because fetching it again needs the
/// network.
pub(super) fn is_complete_set(folder: &Path, plugins: &[PathBuf]) -> bool {
    if folder.join(COUNT).exists() {
        return is_complete(folder);
    }
    folder.is_dir()
        && plugins.iter().all(|plugin| {
            fs::read(folder.join(plugin).join("package.json"))
                .is_ok_and(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).is_ok())
        })
}

/// Whether `folder` still has the files it was made with.
pub(super) fn is_complete(folder: &Path) -> bool {
    fs::read(folder.join(COUNT))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Count>(&bytes).ok())
        .zip(counted(folder).ok())
        .is_some_and(|(then, now)| then == now)
}

fn counted(folder: &Path) -> io::Result<Count> {
    let mut count = Count { files: 0, bytes: 0 };
    let mut waiting = vec![folder.to_owned()];
    while let Some(dir) = waiting.pop() {
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            // Finder adds its own file to a folder that somebody looks at.
            if dir == folder && name == COUNT || name == ".DS_Store" {
                continue;
            }
            let kind = entry.file_type()?;
            if kind.is_dir() {
                waiting.push(entry.path());
            } else if kind.is_file() {
                count.files += 1;
                count.bytes += entry.metadata()?.len();
            }
        }
    }
    Ok(count)
}
