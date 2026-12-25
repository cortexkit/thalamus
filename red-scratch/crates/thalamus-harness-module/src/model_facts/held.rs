//! The catalog files a holder-managed process was launched with.

use super::Paths;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs, io,
    path::{Path, PathBuf},
    sync::{Mutex, MutexGuard},
};
use thalamus_harness::process_identity::ProcessIdentity;
use thalamus_holder::record::{self, Absence, HolderRecord};

// Older builds scan *.json for holder records, so use a separate extension.
const EXTENSION: &str = "model-facts";
static UPDATE: Mutex<()> = Mutex::new(());

#[derive(Serialize, Deserialize)]
struct Sidecar {
    holder: ProcessIdentity,
    paths: Paths,
}

// Don't let a sidecar appear between the prune scan and its removals.
pub(super) fn lock() -> MutexGuard<'static, ()> {
    UPDATE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn path(dir: &Path, record: &HolderRecord) -> PathBuf {
    dir.join(format!("{}.{EXTENSION}", record.host_id))
}

fn load(path: &Path) -> io::Result<Sidecar> {
    Ok(serde_json::from_reader(crate::private_fs::open_regular(
        path,
    )?)?)
}

pub(crate) fn write(dir: &Path, record: &HolderRecord, paths: Paths) -> io::Result<()> {
    let _guard = lock();
    let bytes = serde_json::to_vec(&Sidecar {
        holder: record.holder.identity.clone(),
        paths,
    })?;
    record::write_private_atomically(&path(dir, record), &bytes)
}

pub(crate) fn read(dir: &Path, record: &HolderRecord) -> Option<Paths> {
    if !record::valid_host_id(&record.host_id) {
        return None;
    }
    let sidecar = load(&path(dir, record)).ok()?;
    (sidecar.holder == record.holder.identity).then_some(sidecar.paths)
}

pub(super) fn paths_in_use(dir: &Path) -> io::Result<BTreeSet<PathBuf>> {
    let mut paths = BTreeSet::new();
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(paths),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let path = entry?.path();
        if path.extension().is_none_or(|ext| ext != EXTENSION) {
            continue;
        }
        let Some(host) = path.file_stem().and_then(|stem| stem.to_str()) else {
            continue;
        };
        if !record::valid_host_id(host) {
            continue;
        }
        // A missing record has already been retired. An unreadable record is not proof
        // that its processes are gone: stop pruning rather than dropping its files.
        if let Some(record) = record::read_record(&record::record_path(dir, host))? {
            if record::absence(&record) != Absence::Gone {
                let sidecar = load(&path)?;
                if sidecar.holder == record.holder.identity {
                    paths.insert(sidecar.paths.facts);
                    paths.extend(sidecar.paths.models);
                    continue;
                }
            }
        }
        fs::remove_file(path)?;
    }
    Ok(paths)
}
