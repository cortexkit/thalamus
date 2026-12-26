use super::{antigravity, claude_code, pi, ForkRecord, Runner};
use crate::runner::store::harness_content::ContentLocator;
use std::{fs, io, path::Path};

/// A startup pass over recorded head folders, spread over watcher ticks so a large
/// install doesn't have to scan every journal directory or load every fork at once.
#[derive(Default)]
pub(in crate::runner) struct BaseReconciliation {
    after: String,
    folder: Option<(Kind, fs::ReadDir)>,
    done: bool,
}

#[derive(Clone, Copy)]
enum Kind {
    Pi,
    Claude,
    Antigravity,
}

impl Kind {
    fn id(self, name: &str) -> Option<&str> {
        let id = match self {
            Self::Pi => {
                let name = name.strip_prefix(".thalamus-")?;
                name.strip_suffix(".json")
                    .or_else(|| name.strip_suffix(".json.tmp"))?
            }
            Self::Claude => name.strip_suffix(".base-v1")?,
            Self::Antigravity => antigravity::FILE_ENDINGS
                .iter()
                .find_map(|ending| name.strip_suffix(ending))?,
        };
        let nonce = id.strip_prefix("fork_")?;
        (nonce.len() == 32
            && nonce
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
        .then_some(id)
    }

    fn still_live(self, fork: &ForkRecord) -> bool {
        !fork.child_deleted
            && match self {
                Self::Pi => pi::is_fork_session(&fork.child),
                Self::Claude => claude_code::is_fork_session(&fork.child),
                Self::Antigravity => antigravity::is_fork_session(&fork.child),
            }
    }
}

impl Runner {
    pub(in crate::runner) fn reconcile_fork_bases(&self) {
        let mut pass = self
            .fork_base_reconciliation
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if pass.done {
            return;
        }
        for _ in 0..128 {
            if let Some((kind, folder)) = &mut pass.folder {
                match folder.next() {
                    Some(Ok(entry)) => self.reconcile_fork_base(*kind, &entry),
                    Some(Err(error)) => {
                        tracing::warn!(target: "runner", %error, "could not read a fork sidecar directory entry")
                    }
                    None => pass.folder = None,
                }
                continue;
            }
            let next = self
                .store
                .read("", |tx| tx.next_fork_base_locator(&pass.after));
            let (reference, locator) = match next {
                Ok(Some(row)) => row,
                Ok(None) => {
                    pass.done = true;
                    break;
                }
                Err(error) => {
                    tracing::warn!(target: "runner", %error, "could not read the next fork sidecar locator");
                    break;
                }
            };
            pass.after = reference;
            // Forks this store doesn't know may still be another module's.
            let file = match &locator {
                Some(
                    ContentLocator::Pi { file, .. }
                    | ContentLocator::ClaudeCode { file, .. }
                    | ContentLocator::Antigravity { file, .. },
                ) => Some(file),
                _ => None,
            };
            if file.is_some_and(|file| self.outside_data(file)) {
                continue;
            }
            pass.folder = match locator {
                Some(ContentLocator::Pi { file, .. }) => file
                    .parent()
                    .and_then(read_folder)
                    .map(|dir| (Kind::Pi, dir)),
                Some(ContentLocator::ClaudeCode { file, .. }) => {
                    crate::runner::store::claude_paths::session_folder(&file)
                        .and_then(|path| read_folder(&path))
                        .map(|dir| (Kind::Claude, dir))
                }
                Some(ContentLocator::Antigravity { file, .. }) => antigravity::chat_folder(&file)
                    .and_then(read_folder)
                    .map(|dir| (Kind::Antigravity, dir)),
                _ => None,
            };
        }
    }

    fn reconcile_fork_base(&self, kind: Kind, entry: &fs::DirEntry) {
        let name = entry.file_name();
        let Some(id) = name.to_str().and_then(|name| kind.id(name)) else {
            return;
        };
        // IDs are never reassigned. A missing or child-deleted row cannot turn
        // into a new prepare that might be saving to this same name.
        let orphan = self
            .store
            .read("", |tx| tx.fork::<ForkRecord>(id))
            .is_ok_and(|row| row.is_none_or(|fork| !kind.still_live(&fork)));
        if orphan {
            if let Err(error) = fs::remove_file(entry.path()) {
                if error.kind() != io::ErrorKind::NotFound {
                    tracing::warn!(target: "runner", fork = id, %error, "could not remove an orphan fork sidecar");
                }
            }
        }
    }
}

fn read_folder(path: &Path) -> Option<fs::ReadDir> {
    match path.symlink_metadata().and_then(|stat| {
        #[cfg(windows)]
        let is_link = {
            use std::os::windows::fs::MetadataExt;
            const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
            stat.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
        };
        #[cfg(not(windows))]
        let is_link = stat.file_type().is_symlink();
        if stat.is_dir() && !is_link {
            fs::read_dir(path)
        } else {
            Err(io::Error::other("not a plain directory"))
        }
    }) {
        Ok(folder) => Some(folder),
        Err(error) => {
            if error.kind() != io::ErrorKind::NotFound {
                tracing::warn!(target: "runner", %error, "could not scan a fork sidecar directory");
            }
            None
        }
    }
}
