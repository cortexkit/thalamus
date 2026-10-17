//! The backup catalog Engram reads to decide what a fleet backup contains.
//!
//! Engram walks `<data home>/cortexkit/<module>/engram-catalog.json` for every
//! module and backs up only what the file names. Nothing else produces that file:
//! a module that never writes one is silently absent from every backup. So the
//! module writes its own catalog at startup, which is also the only way the file
//! stays true across a fresh install.
//!
//! The harness store is one SQLite file holding enrollments, the delivery ledger,
//! `agent-data` state and the receipt outbox: all of it portable to another
//! machine. `user-bridge/` is declared as a deliberate exclusion rather than left
//! unmentioned, because it holds the per-start bridge secret and session tokens,
//! and the descriptor is where that decision is written down. `config.json` is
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
/// schema's order (which requires `mechanism` on every entry, excluded ones
/// included) and there is no trailing newline, so `write` has one form to compare
/// against.
///
/// The store is captured through the SQLite backup API, which is safe against this
/// process's live writer. The excluded entry names a path so a rename shows up as
/// drift instead of a silent gap in what a backup claims to hold.
pub const CATALOG_JSON: &str = concat!(
    r#"{"schema_version":1,"module_id":"thalamus-harness","entries":["#,
    r#"{"entry_id":"thalamus-harness/store","class":"portable","mechanism":"whole-db","#,
    r#""path":"store.db","writer_interaction":"backup-api-live"},"#,
    r#"{"entry_id":"thalamus-harness/user-bridge","class":"excluded","mechanism":"filetree","#,
    r#""path":"user-bridge","reason":"per-start secret and session tokens; "#,
    r#"must never leave this machine"}]}"#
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
pub fn write_at_start_in(data_dir: &Path) -> Option<String> {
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

/// Publish a fresh owner-only inode atomically, never opening an existing
/// destination: the catalog must not inherit a stale mode or follow a symlink.
fn replace_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let temporary = path.with_extension(format!("tmp-{:016x}", rand::random::<u64>()));
    let result = (|| {
        let mut options = std::fs::OpenOptions::new();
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

#[cfg(all(test, unix))]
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
                r#"{"entry_id":"thalamus-harness/store","class":"portable","mechanism":"whole-db","#,
                r#""path":"store.db","writer_interaction":"backup-api-live"},"#,
                r#"{"entry_id":"thalamus-harness/user-bridge","class":"excluded","mechanism":"filetree","#,
                r#""path":"user-bridge","reason":"per-start secret and session tokens; "#,
                r#"must never leave this machine"}]}"#
            )
        );
        let parsed: serde_json::Value = serde_json::from_slice(&written).unwrap();
        assert_eq!(parsed["schema_version"], 1);
        assert_eq!(parsed["module_id"], "thalamus-harness");
        assert_eq!(parsed["entries"].as_array().unwrap().len(), 2);
        assert_eq!(parsed["entries"][0]["entry_id"], "thalamus-harness/store");
        assert_eq!(parsed["entries"][0]["class"], "portable");
        assert_eq!(parsed["entries"][0]["mechanism"], "whole-db");
        assert_eq!(parsed["entries"][0]["path"], "store.db");
        // Every entry carries the mechanism Engram requires, excluded ones included:
        // a descriptor missing it is refused outright, and the fleet capture fails.
        for entry in parsed["entries"].as_array().unwrap() {
            assert!(
                entry["mechanism"].is_string(),
                "entry without a mechanism: {entry}"
            );
        }
        // Nothing this machine keeps only for itself may be declared as backed up:
        // the operator's config.json, the logs, the backups directory and the writer
        // lease.
        for absent in ["config.json", "logs", "backups", "lease"] {
            assert!(!text.contains(absent), "{absent} must not be declared");
        }
    }

    /// `user-bridge/` holds the per-start bridge secret and session tokens, so it may
    /// only ever appear as a deliberate exclusion. A class that made it capturable
    /// would put those secrets in an off-machine snapshot.
    #[test]
    fn user_bridge_is_declared_excluded_and_never_capturable() {
        let parsed: serde_json::Value = serde_json::from_str(CATALOG_JSON).unwrap();
        let entries: Vec<&serde_json::Value> = parsed["entries"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| {
                entry["path"] == "user-bridge"
                    || entry["entry_id"] == "thalamus-harness/user-bridge"
            })
            .collect();
        assert_eq!(
            entries.len(),
            1,
            "user-bridge must be declared exactly once"
        );
        let entry = entries[0];
        assert_eq!(
            entry["class"], "excluded",
            "user-bridge must be declared excluded"
        );
        // Engram refuses an excluded entry without a reason and a path, and both are
        // also what makes the exclusion readable in `backup.status`.
        assert!(entry["reason"]
            .as_str()
            .is_some_and(|r| r.contains("secret")));
        assert_eq!(entry["mechanism"], "filetree");
        for entry in parsed["entries"].as_array().unwrap() {
            if entry["path"] == "user-bridge" {
                assert_eq!(entry["class"], "excluded");
            }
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
        let first = std::fs::metadata(&path).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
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

    /// The failure has to be readable from health, not only from a log line nobody may
    /// have enabled, and it must not turn a serving module into a degraded one.
    #[test]
    fn failed_write_is_reported_without_degrading_health() {
        let health = crate::health::Health::default();
        health.storage(None);
        health.connected(true);
        health.engram_catalog(Some(
            "engram_catalog_write_failed: permission_denied".into(),
        ));
        let (status, detail, metrics) = health.report();
        assert_eq!(
            metrics["components"]["engram_catalog"]["reason"],
            "engram_catalog_write_failed: permission_denied"
        );
        // Serving is unaffected, so supervision must not see a failure to restart over.
        assert_eq!(status, subc_protocol::session::HealthStatus::Ok);
        assert_eq!(detail, None);
    }
}
