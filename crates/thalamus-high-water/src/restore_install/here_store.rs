//! Look into a store of this computer while its module may be running.
//!
//! `ck restore` asks what a restore would find here before anything is stopped, so this reads
//! beside a module that writes. Reading only the main file, as for a store under our own lease,
//! would miss what still lies in the write-ahead log and could meet a page that is being replaced.

use super::{copy_file, create_private_dir, open_read_only, progress, uri_path, with_suffix};
use rusqlite::{Connection, OpenFlags};
use std::path::{Path, PathBuf};
use std::time::Duration;

pub(crate) struct HereStore {
    pub db: Connection,
    // Dropped after the connection that reads from it.
    _copy: Option<PrivateCopy>,
}

struct PrivateCopy(PathBuf);

impl Drop for PrivateCopy {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Open `path` and leave nothing new beside it. The error says why it can't be read.
///
/// The files beside it say who has it open: a module that runs keeps the write-ahead log and its
/// index there, one that closed its store removes both, and one that was killed can leave them.
/// An ordinary reader would make them anew.
pub(crate) fn open(path: &Path) -> Result<HereStore, String> {
    let said = |error: rusqlite::Error| error.to_string();
    let journals = super::payer_carry::journals(path);
    let mut copy = None;
    let db = if journals.is_empty() {
        open_read_only(path).map_err(said)?
    } else if super::placing::present(&with_suffix(path, "-shm")) {
        open_shared(path).map_err(said)?
    } else {
        let (db, folder) = copied(path, &journals)?;
        copy = Some(folder);
        db
    };
    // SQLite opens any file, and looks into it only for the first question.
    db.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))
        .map_err(said)?;
    Ok(HereStore { db, _copy: copy })
}

/// SQLite's own locks keep this reader and the module's writer apart.
fn open_shared(path: &Path) -> rusqlite::Result<Connection> {
    let db = Connection::open_with_flags(
        format!("file:{}?mode=ro", uri_path(path)),
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    db.busy_timeout(Duration::from_secs(5))?;
    Ok(db)
}

/// The log is there without its index, which only a writer may make. So it is taken in on a copy.
fn copied(
    path: &Path,
    journals: &[(&'static str, PathBuf)],
) -> Result<(Connection, PrivateCopy), String> {
    let folder =
        std::env::temp_dir().join(format!("thalamus-look-{:032x}", rand::random::<u128>()));
    create_private_dir(&folder).map_err(|error| error.to_string())?;
    let copy = PrivateCopy(folder);
    let to = copy.0.join("store.db");
    let quiet = progress::silent();
    let files = std::iter::once((path, to.clone())).chain(
        journals
            .iter()
            .map(|(end, from)| (from.as_path(), with_suffix(&to, end))),
    );
    for (from, to) in files {
        copy_file(from, &to, &quiet).map_err(|error| error.to_string())?;
    }
    let db = Connection::open(&to).map_err(|error| error.to_string())?;
    cortexkit_store::prepare_sqlite_connection(&db).map_err(|error| error.to_string())?;
    Ok((db, copy))
}
