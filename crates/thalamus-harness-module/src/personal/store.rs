use crate::{management::SharedLedger, private_fs, Error, MODULE_ID};
use cortexkit_store::{Isolation, SqliteStore, StorageBackend, StorageDescriptor};
use std::{
    fs,
    path::Path,
    sync::{Arc, Mutex},
};
use thalamus_harness::ledger::{HoldLimit, Ledger};
use thalamus_high_water::HighWater;

/// The number of `personal/personal.db` in the release manifest: the lowest version of the store
/// that a program must read to open it.
pub(crate) const NUMBER: u64 = 1;

const FOLDER: &str = "personal";
const FILE: &str = "personal.db";

/// Whether this computer has a personal store. One that can't be looked at counts: opening it
/// says what is wrong.
pub(super) fn exists(root: &Path) -> bool {
    let found = fs::symlink_metadata(root.join(FOLDER).join(FILE));
    !found.is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
}

pub(crate) fn open(root: &Path) -> Result<(Arc<SqliteStore>, SharedLedger, Arc<HighWater>), Error> {
    let folder = root.join(FOLDER);
    match private_fs::create_dir(&folder) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            if !private_fs::directory(&fs::symlink_metadata(&folder)?) {
                return Err("the personal store folder is not a real directory".into());
            }
        }
        Err(error) => return Err(error.into()),
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&folder, fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(windows)]
    broca_owner_only::repair(&folder)?;

    let path = folder.join(FILE);
    match fs::symlink_metadata(&path) {
        Ok(metadata) => {
            if !private_fs::regular(&metadata) {
                return Err("personal.db is not a regular file".into());
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if metadata.nlink() != 1 {
                    return Err("personal.db must not be a hard link".into());
                }
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let store = Arc::new(crate::removals::open(&StorageDescriptor {
        module_id: MODULE_ID.into(),
        storage_namespace: format!("{MODULE_ID}-personal"),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.to_string_lossy().into_owned(),
        },
    })?);
    // Keep the managed store's schema checks and migrations: shared runner transactions
    // can touch auxiliary tables even when no service reads those tables here.
    crate::preflight::recheck_store(&store)?;
    crate::store_schema::migrate_main(&store)?;
    super::profiles::migrate(&store)?;
    super::tasks::db::migrate(&store)?;
    super::notices::db::migrate(&store)?;
    let ledger = Ledger::open(store.clone(), HoldLimit(60_000))?;
    let high_water = crate::high_water::open(store.clone(), &path)?;
    let ledger = Arc::new(Mutex::new(ledger.with_high_water(high_water.clone())));
    Ok((store, ledger, high_water))
}
