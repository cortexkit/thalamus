//! The backup catalog Engram reads to decide what a fleet backup contains.
//!
//! Engram walks `<data home>/cortexkit/<module>/engram-catalog.json` for every
//! module and backs up only what the file names. Nothing else produces that file:
//! a module that never writes one is silently absent from every backup, and a
//! hand-written one describes the machine someone typed it on rather than the
//! machines the module runs on. So the module writes its own catalog at startup.
//!
//! Only `store.db` is captured; `store.high-water` is explicitly excluded. The decision log, request captures, the durable
//! failure-state file and the log segments stay off backups on purpose: they are
//! diagnostics for this machine, containing conversations and paths, and an
//! immutable off-machine snapshot would outlive any promise about them.

use std::path::Path;

/// The file Engram looks for inside a module's data directory.
pub const FILE_NAME: &str = "engram-catalog.json";

/// The one canonical byte form of the catalog.
///
/// Pinned rather than serialized at runtime: a fixed byte string is what makes
/// the startup write comparable to the file already on disk, so a restart of an
/// unchanged module does no work and no diff appears. Keys follow the descriptor
/// schema's order and there is no trailing newline, so `write` has one form to
/// compare against. The portable entry is the SQLite store, captured through the
/// backup API, which is safe against this gateway's live writer. The sidecar must
/// remain excluded: restoring it with the database would hide a rewind.
pub const CATALOG_JSON: &str = concat!(
    r#"{"schema_version":1,"module_id":"thalamus","entries":["#,
    r#"{"entry_id":"thalamus/store","class":"portable","mechanism":"whole-db","#,
    r#""path":"store.db","writer_interaction":"backup-api-live"},"#,
    r#"{"entry_id":"thalamus/store-high-water","class":"excluded","path":"store.high-water","reason":"rewind detector; must describe the live store, never a restored one"}]}"#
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
/// outliving a previous file. A failure is returned as a short label from
/// [`failure_label`] rather than as the full I/O error, because that error's
/// message can carry a path or the content of an unrelated file; the caller logs
/// the label and the directory together.
pub fn write(data_dir: &Path) -> Result<WriteOutcome, String> {
    let path = data_dir.join(FILE_NAME);
    if std::fs::read(&path).is_ok_and(|existing| existing == CATALOG_JSON.as_bytes()) {
        return Ok(WriteOutcome::Unchanged);
    }
    thalamus_core::private_fs::replace_private(&path, CATALOG_JSON.as_bytes())
        .map_err(|error| failure_label(&error))?;
    Ok(WriteOutcome::Written)
}

/// Write the catalog for the module whose data directory is `data_dir`, or report
/// why it could not be written.
///
/// Startup never fails over this. A gateway that cannot declare its backup
/// catalog still serves traffic, and refusing to boot would turn a missing file
/// in one operator's directory into an outage; the loss this really causes is a
/// backup that will not contain the store, which is worth reporting and not worth
/// stopping for.
pub fn write_at_start(data_dir: &Path) -> Option<String> {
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

/// The health-detail label for a failed write.
///
/// The I/O error's own message can carry a path or the content of an unrelated
/// file, so only its kind is reported; the reason string names the failure and
/// the log line names the directory.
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
        let dir = thalamus_core::test_scratch_dir(label).join("data");
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    /// The exact bytes are the contract: Engram parses this file, and a rewrite
    /// only stays cheap while one canonical form exists.
    #[test]
    fn writes_the_pinned_catalog_bytes() {
        let dir = scratch("catalog-bytes");
        assert_eq!(write(&dir).unwrap(), WriteOutcome::Written);
        let written = std::fs::read(dir.join(FILE_NAME)).unwrap();
        let text = String::from_utf8(written.clone()).unwrap();
        assert_eq!(
            text,
            concat!(
                r#"{"schema_version":1,"module_id":"thalamus","entries":["#,
                r#"{"entry_id":"thalamus/store","class":"portable","mechanism":"whole-db","#,
                r#""path":"store.db","writer_interaction":"backup-api-live"},"#,
                r#"{"entry_id":"thalamus/store-high-water","class":"excluded","path":"store.high-water","reason":"rewind detector; must describe the live store, never a restored one"}]}"#
            )
        );
        // The pinned string also has to be the document Engram is promised: one
        // portable entry, and nothing from this machine's diagnostics.
        let parsed: serde_json::Value = serde_json::from_slice(&written).unwrap();
        assert_eq!(parsed["schema_version"], 1);
        assert_eq!(parsed["module_id"], "thalamus");
        assert_eq!(parsed["entries"].as_array().unwrap().len(), 2);
        assert_eq!(
            parsed["entries"][1]["entry_id"],
            "thalamus/store-high-water"
        );
        assert_eq!(parsed["entries"][1]["class"], "excluded");
        assert_eq!(parsed["entries"][1]["path"], "store.high-water");
        assert!(parsed["entries"][1].get("mechanism").is_none());
        assert_eq!(parsed["entries"][0]["entry_id"], "thalamus/store");
        assert_eq!(parsed["entries"][0]["class"], "portable");
        assert_eq!(parsed["entries"][0]["mechanism"], "whole-db");
        assert_eq!(parsed["entries"][0]["path"], "store.db");
        assert_eq!(
            parsed["entries"][0]["writer_interaction"],
            "backup-api-live"
        );
        assert!(!text.contains("decisions"));
        assert!(!text.contains("captures"));
        assert!(!text.contains("failure-state"));
    }

    /// A restart of an unchanged module must not touch the file. Comparing the
    /// inode as well as the bytes proves no rename happened: rewriting identical
    /// content through the temp file would pass a bytes-only check while churning
    /// the mtime every launch.
    #[test]
    fn second_write_leaves_the_file_alone() {
        let dir = scratch("catalog-idempotent");
        assert_eq!(write(&dir).unwrap(), WriteOutcome::Written);
        let path = dir.join(FILE_NAME);
        let first = std::fs::metadata(&path).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert_eq!(write(&dir).unwrap(), WriteOutcome::Unchanged);
        let second = std::fs::metadata(&path).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(first.ino(), second.ino(), "the file was replaced");
        }
        assert_eq!(
            first.modified().unwrap(),
            second.modified().unwrap(),
            "the file was rewritten"
        );
        assert_eq!(std::fs::read(&path).unwrap(), CATALOG_JSON.as_bytes());
    }

    /// The catalog names what leaves this machine, so only this user may read it.
    #[test]
    fn catalog_is_owner_only() {
        let dir = scratch("catalog-mode");
        assert_eq!(write(&dir).unwrap(), WriteOutcome::Written);
        assert_eq!(mode(&dir.join(FILE_NAME)), 0o600);
    }

    /// A catalog that cannot be written is reported, not fatal: the gateway keeps
    /// serving and the reason reaches health.
    #[test]
    fn read_only_data_dir_reports_instead_of_aborting() {
        let dir = scratch("catalog-read-only");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o500)).unwrap();
        // Whether the mode bits actually refuse anything depends on the user: root
        // writes to a read-only directory. Probe the directory first so the
        // assertion below is made only where a refusal was possible.
        let refusal_possible = std::fs::write(dir.join("probe"), b"x").is_err();
        let reason = write_at_start(&dir);
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        if refusal_possible {
            assert_eq!(
                reason.as_deref(),
                Some("engram_catalog_write_failed: permission_denied")
            );
            assert!(!dir.join(FILE_NAME).exists());
        } else {
            eprintln!("SKIP read_only_data_dir_reports_instead_of_aborting: permission denial is unsupported when the write probe succeeds (for example, running as root)");
        }
    }

    /// A failed write has to be readable from the status surface, not only from a log
    /// line nobody may have enabled.
    #[test]
    fn failed_write_is_reported_without_degrading_health() {
        let mut status = crate::tests::status_with_storage(None);
        status.catalog_failure = Some("engram_catalog_write_failed: permission_denied".into());
        let snapshot = status.snapshot();
        assert_eq!(snapshot["engram_catalog"]["ok"], false);
        assert_eq!(
            snapshot["engram_catalog"]["reason"],
            "engram_catalog_write_failed: permission_denied"
        );
        // The gateway still serves, so none of this may reach the supervision verdict:
        // a degraded report can drive a restart that would cut off live traffic.
        assert_eq!(
            status.health(),
            (subc_protocol::session::HealthStatus::Ok, None)
        );
    }
}
