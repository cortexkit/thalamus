//! The backup catalog Engram reads to decide what a fleet backup contains.
//!
//! Engram walks `<data home>/cortexkit/<module>/engram-catalog.json` for every
//! module and backs up only what the file names. Nothing else produces that file:
//! a module that never writes one is silently absent from every backup. So the
//! module writes its own catalog at startup, which is also the only way the file
//! stays true across a fresh install.
//!
//! The harness store is one SQLite file holding the delivery ledger and the
//! llm-runner's state: all of it portable to another machine. `config.json` is
//! operator-written, `logs/` and `backups/` are this machine's diagnostics, and the
//! writer lease describes one boot; none of them belong in an off-machine snapshot.

use std::path::Path;

/// The file Engram looks for inside a module's data directory.
pub const FILE_NAME: &str = "engram-catalog.json";

/// The one canonical byte form of the catalog.
///
/// Pinned rather than serialized at runtime: a fixed byte string is what makes the
/// startup write comparable to the file already on disk, so a restart of an
/// unchanged module does no work and no diff appears. Keys follow the descriptor
/// schema's order and there is no trailing newline, so `write` has one form to compare
/// against. Excluded files omit `mechanism`, as Engram's catalog contract permits.
///
/// The store is captured page by page inside a read transaction (`page-db`), which is
/// safe against this process's live writer and uploads only the pages that changed since
/// the last capture. It needs the database in WAL mode with its `-wal` file present,
/// which both databases here always are. The entry names a path so a rename shows up as
/// drift instead of a silent gap in what a backup claims to hold.
///
/// Capture the payer database after the runner store: restoring the pair may replay
/// an outbox entry already in the payer database. Its unique `attempt_id` makes that
/// insert a no-op, then the outbox entry is dropped. The reverse order could lose a
/// row whose outbox entry was drained between captures. Engram captures page-db entries
/// in catalog order, so listing the store first is what keeps that order.
/// The payer lease and high-water guard stay local and are not captured.
///
/// `removals/` holds the store's removals journal: the record of every deletion that
/// must stay deleted when an older `store.db` is restored. It is a file tree captured
/// with `"capture": "after_databases"`, so Engram copies it only after `store.db`. A
/// journal copied first could miss a removal the copied database already applied, and
/// the store refuses to open a database that is ahead of its journal.
///
/// `closed-history/` holds the sealed old messages of chats that changed their harness,
/// encrypted under a key that only the vault has. Its files are written before a row of
/// the store names them, so a copy taken after `store.db` holds every part the copied
/// rows name. A copied head can be newer than its row: a reader only wants the part to
/// reach the row's last message. Engram lists the folder, then reads each file once, and
/// a chat can be sealed meanwhile. What that does to each kind of file:
///
/// - `heads/`: renamed into place, always whole. A copied head can name files that the
///   list didn't have. The files a seal step replaces, and every earlier head (`heads/*/v/`),
///   stay for a day, longer than a capture takes, and a reader then takes the newest
///   earlier head whose files are all there (`Store::open_reader_of_copy`).
/// - `objects/`: written in place under a new name, before a head names them. A half
///   copied one belongs to a step whose head is newer than the list, as above.
/// - `logs/`: grow in place. A reader never opens one. A writer needs the log that the
///   head names, and cuts off a last record that isn't whole.
/// - `feature-floor` and `format-floor.json`: renamed into place. Their `.lock` file is
///   empty, and temporary files of any of them are never read.
/// - `leases/` is left out. It says who writes on this computer now, and a writer makes
///   its lease file anew.
pub const CATALOG_JSON: &str = concat!(
    r#"{"schema_version":1,"module_id":"thalamus-harness","entries":["#,
    r#"{"entry_id":"thalamus-harness/store","class":"portable","mechanism":"page-db","#,
    r#""path":"store.db","writer_interaction":"read-transaction-live"},"#,
    r#"{"entry_id":"thalamus-harness/payer","class":"portable","mechanism":"page-db","#,
    r#""path":"payer/payer.db","writer_interaction":"read-transaction-live"},"#,
    r#"{"entry_id":"thalamus-harness/store-high-water","class":"excluded","path":"store.high-water","reason":"rewind detector; must describe the live store, never a restored one"},"#,
    r#"{"entry_id":"thalamus-harness/removals","class":"portable","mechanism":"filetree","path":"removals","capture":"after_databases"},"#,
    r#"{"entry_id":"thalamus-harness/closed-history","class":"portable","mechanism":"filetree","path":"closed-history","capture":"after_databases"},"#,
    r#"{"entry_id":"thalamus-harness/closed-history-leases","class":"device-local","mechanism":"filetree","path":"closed-history/leases"}]}"#
);

/// What [`write`] did to the data directory.
#[derive(Debug, PartialEq, Eq)]
pub enum WriteOutcome {
    /// The file was missing or held other bytes, and now holds [`CATALOG_JSON`].
    Written,
    /// The file already held exactly these bytes and was left untouched, mtime
    /// included, so a restart is invisible to anything watching the directory.
    Unchanged,
}

/// Publish the catalog in `data_dir`, atomically and owner-only.
///
/// A temp file in the same directory is written 0600, flushed to disk, then
/// renamed over the target. Renaming is what keeps a reader from ever seeing a
/// half-written catalog, and a fresh inode is what keeps an inherited mode from
/// outliving a previous file. The failure is returned as a local label: an I/O
/// error can carry a path or unrelated file content, so the caller reports the
/// label and the log line names the directory.
pub fn write(data_dir: &Path) -> Result<WriteOutcome, String> {
    let path = data_dir.join(FILE_NAME);
    if std::fs::read(&path).is_ok_and(|existing| existing == CATALOG_JSON.as_bytes()) {
        return Ok(WriteOutcome::Unchanged);
    }
    replace_private(&path, CATALOG_JSON.as_bytes()).map_err(|error| failure_label(&error))?;
    Ok(WriteOutcome::Written)
}

/// Writes the backup catalog into the module's data directory at startup. A write
/// failure is returned as `Some(reason)` and never propagated as an error.
///
/// The directory is the one the daemon reported beside `store.db`, which is where
/// Engram reads the catalog from. It is passed in rather than derived from the
/// environment so this behaviour can be tested against a directory the test chose.
///
/// It also makes an empty `closed-history/` where no chat has sealed messages yet. Engram
/// reports a folder that the catalog names and that isn't there as missing data.
pub fn write_at_start_in(data_dir: &Path) -> Option<String> {
    let folder = data_dir.join(CLOSED_HISTORY);
    if let Err(error) = private_folder(&folder) {
        tracing::warn!(target: "engram", path = %folder.display(), %error, "the folder of closed messages wasn't made");
    }
    match write(data_dir) {
        Ok(WriteOutcome::Written) => {
            tracing::info!(target: "engram", path = %data_dir.join(FILE_NAME).display(), reason = "catalog_written", "backup catalog written");
            None
        }
        Ok(WriteOutcome::Unchanged) => None,
        Err(reason) => {
            tracing::warn!(target: "engram", path = %data_dir.display(), reason = %reason, "backup catalog not written");
            Some(reason)
        }
    }
}

const CLOSED_HISTORY: &str = "closed-history";

fn private_folder(path: &Path) -> std::io::Result<()> {
    if path.is_dir() {
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new().mode(0o700).create(path)
    }
    #[cfg(windows)]
    broca_owner_only::create_dir(path)
}

/// Publish a fresh owner-only inode atomically, never opening an existing
/// destination: the catalog must not inherit a stale mode or follow a symlink.
fn replace_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let temporary = path.with_extension(format!("tmp-{:016x}", rand::random::<u64>()));
    let result = (|| {
        #[cfg(unix)]
        let mut options = std::fs::OpenOptions::new();
        #[cfg(windows)]
        let mut options = broca_owner_only::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut fresh = options.open(&temporary)?;
        fresh.write_all(bytes)?;
        fresh.sync_all()?;
        std::fs::rename(&temporary, path)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    result
}

/// The health-detail label for a failed write.
fn failure_label(error: &std::io::Error) -> String {
    let kind = match error.kind() {
        std::io::ErrorKind::PermissionDenied => "permission_denied",
        std::io::ErrorKind::NotFound => "not_found",
        _ => "io_error",
    };
    format!("engram_catalog_write_failed: {kind}")
}

#[cfg(all(any(test, feature = "test-seams"), unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn scratch(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir()
            .join("thalamus-tests")
            .join(format!("catalog-{label}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        dir
    }

    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    /// The exact bytes are the contract: Engram parses this file, and a rewrite only
    /// stays cheap while one canonical form exists.
    #[test]
    fn writes_the_pinned_catalog_bytes() {
        let dir = scratch("bytes");
        assert_eq!(write(&dir).unwrap(), WriteOutcome::Written);
        let written = std::fs::read(dir.join(FILE_NAME)).unwrap();
        let text = String::from_utf8(written.clone()).unwrap();
        assert_eq!(
            text,
            concat!(
                r#"{"schema_version":1,"module_id":"thalamus-harness","entries":["#,
                r#"{"entry_id":"thalamus-harness/store","class":"portable","mechanism":"page-db","#,
                r#""path":"store.db","writer_interaction":"read-transaction-live"},"#,
                r#"{"entry_id":"thalamus-harness/payer","class":"portable","mechanism":"page-db","#,
                r#""path":"payer/payer.db","writer_interaction":"read-transaction-live"},"#,
                r#"{"entry_id":"thalamus-harness/store-high-water","class":"excluded","path":"store.high-water","reason":"rewind detector; must describe the live store, never a restored one"},"#,
                r#"{"entry_id":"thalamus-harness/removals","class":"portable","mechanism":"filetree","path":"removals","capture":"after_databases"},"#,
                r#"{"entry_id":"thalamus-harness/closed-history","class":"portable","mechanism":"filetree","path":"closed-history","capture":"after_databases"},"#,
                r#"{"entry_id":"thalamus-harness/closed-history-leases","class":"device-local","mechanism":"filetree","path":"closed-history/leases"}]}"#
            )
        );
        let parsed: serde_json::Value = serde_json::from_slice(&written).unwrap();
        assert_eq!(parsed["schema_version"], 1);
        assert_eq!(parsed["module_id"], "thalamus-harness");
        println!("catalog bytes: {text}");
        assert_eq!(parsed["entries"].as_array().unwrap().len(), 6);
        assert_eq!(
            parsed["entries"][1],
            serde_json::json!({
                "entry_id": "thalamus-harness/payer", "class": "portable",
                "mechanism": "page-db", "path": "payer/payer.db",
                "writer_interaction": "read-transaction-live"
            })
        );
        // The removals journal is backed up as its own directory, copied after the
        // database: a journal older than the database it is restored with would make
        // the store refuse to open (its applied removals would be ahead of it).
        assert_eq!(
            parsed["entries"][3]["entry_id"],
            "thalamus-harness/removals"
        );
        assert_eq!(parsed["entries"][3]["class"], "portable");
        assert_eq!(parsed["entries"][3]["mechanism"], "filetree");
        assert_eq!(parsed["entries"][3]["path"], "removals");
        assert_eq!(parsed["entries"][3]["capture"], "after_databases");
        assert_eq!(
            parsed["entries"][2]["entry_id"],
            "thalamus-harness/store-high-water"
        );
        assert_eq!(parsed["entries"][2]["class"], "excluded");
        assert_eq!(parsed["entries"][2]["path"], "store.high-water");
        assert!(parsed["entries"][2].get("mechanism").is_none());
        assert_eq!(parsed["entries"][0]["entry_id"], "thalamus-harness/store");
        assert_eq!(parsed["entries"][0]["class"], "portable");
        assert_eq!(parsed["entries"][0]["mechanism"], "page-db");
        assert_eq!(parsed["entries"][0]["path"], "store.db");
        assert_eq!(
            parsed["entries"][4],
            serde_json::json!({
                "entry_id": "thalamus-harness/closed-history", "class": "portable",
                "mechanism": "filetree", "path": "closed-history",
                "capture": "after_databases"
            })
        );
        // Engram leaves the path of an entry that isn't portable out of the tree around it.
        assert_eq!(
            parsed["entries"][5],
            serde_json::json!({
                "entry_id": "thalamus-harness/closed-history-leases", "class": "device-local",
                "mechanism": "filetree", "path": "closed-history/leases"
            })
        );
        // Portable entries need a capture mechanism. Excluded entries deliberately
        // omit one because Engram must never capture or install their bytes.
        for entry in parsed["entries"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["class"] == "portable")
        {
            assert!(
                entry["mechanism"].is_string(),
                "entry without a mechanism: {entry}"
            );
        }
        // Nothing this machine keeps only for itself may be declared as backed up:
        // the operator's config.json, the logs, the backups directory and the store's
        // writer lease.
        for absent in [
            "config.json",
            "logs",
            "backups",
            "store.db.lease",
            "payer/store.high-water",
        ] {
            assert!(!text.contains(absent), "{absent} must not be declared");
        }
    }

    /// A restart of an unchanged module must not touch the file. The inode and mtime
    /// comparison proves no rename happened: rewriting identical content through the
    /// temp file would pass a bytes-only check while churning the file every launch.
    #[test]
    fn second_write_leaves_the_file_alone() {
        let dir = scratch("idempotent");
        assert_eq!(write(&dir).unwrap(), WriteOutcome::Written);
        let path = dir.join(FILE_NAME);
        // A known old timestamp makes even an in-place rewrite distinguishable,
        // without depending on the filesystem clock's resolution.
        std::fs::File::open(&path)
            .unwrap()
            .set_times(
                std::fs::FileTimes::new()
                    .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1)),
            )
            .unwrap();
        let first = std::fs::metadata(&path).unwrap();
        assert_eq!(write(&dir).unwrap(), WriteOutcome::Unchanged);
        let second = std::fs::metadata(&path).unwrap();
        use std::os::unix::fs::MetadataExt;
        assert_eq!(first.ino(), second.ino(), "the file was replaced");
        assert_eq!(
            first.modified().unwrap(),
            second.modified().unwrap(),
            "the file was rewritten"
        );
        assert_eq!(std::fs::read(&path).unwrap(), CATALOG_JSON.as_bytes());
    }

    /// The catalog is readable by this user only.
    #[test]
    fn catalog_is_owner_only() {
        let dir = scratch("mode");
        assert_eq!(write(&dir).unwrap(), WriteOutcome::Written);
        assert_eq!(mode(&dir.join(FILE_NAME)), 0o600);
    }

    #[test]
    fn the_folder_of_closed_messages_is_there_from_the_first_start() {
        let dir = scratch("folder");
        assert_eq!(write_at_start_in(&dir), None);
        assert_eq!(mode(&dir.join("closed-history")), 0o700);
        std::fs::write(dir.join("closed-history/part"), b"kept").unwrap();
        assert_eq!(write_at_start_in(&dir), None);
        assert_eq!(
            std::fs::read(dir.join("closed-history/part")).unwrap(),
            b"kept"
        );
    }

    /// A catalog that cannot be written is reported, not fatal: the module keeps
    /// serving its host.
    #[test]
    fn read_only_data_dir_reports_instead_of_aborting() {
        let dir = scratch("read-only");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o500)).unwrap();
        // Whether the mode bits refuse anything depends on the user: root writes to a
        // read-only directory. Probe the directory first so the assertion is made only
        // where a refusal was possible.
        let refusal_possible = std::fs::write(dir.join("probe"), b"x").is_err();
        let reason = write_at_start_in(&dir);
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        if refusal_possible {
            assert_eq!(
                reason.as_deref(),
                Some("engram_catalog_write_failed: permission_denied"),
                "a failed catalog write must be reported, not abort startup"
            );
            assert!(!dir.join(FILE_NAME).exists());
        }
    }
}
