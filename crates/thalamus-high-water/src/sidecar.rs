//! The sidecar file: its format, its digest and its durable, owner-only write.
//!
//! The file must describe the live store, never a restored one. That holds only while
//! Engram never captures it: each module's backup catalog names `store.high-water` as an
//! excluded entry, and its `store` entry captures the path `store.db` alone. Widening that
//! entry to the whole data directory would make a restore install an old sidecar beside
//! an old store, the two would agree, and no rewind would ever be detected.

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// The file name beside `store.db`.
pub const SIDECAR_FILE: &str = "store.high-water";

/// The format tag. A file with any other tag is not usable.
pub(crate) const FORMAT: &str = "thalamus-store-high-water/v1";

/// The sidecar's path for a store at `store_path`: the same directory, so it lives and
/// dies with the data directory but stays outside the database file Engram captures.
pub fn sidecar_path(store_path: &Path) -> PathBuf {
    store_path
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(SIDECAR_FILE)
}

/// The identity of the `store.db` file a run opened. A restore that renames a copy over
/// the store gives the path a different file, while the running process keeps writing
/// to the one it opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileId {
    /// Unix device number, or the Windows volume serial number.
    pub dev: u64,
    /// Unix inode number, or the Windows file index.
    pub ino: u64,
}

impl FileId {
    #[cfg(unix)]
    pub fn of(path: &Path) -> std::io::Result<Self> {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(path)?;
        Ok(Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
        })
    }

    #[cfg(windows)]
    pub fn of(path: &Path) -> std::io::Result<Self> {
        match file_id::get_low_res_file_id(path)? {
            file_id::FileId::LowRes {
                volume_serial_number,
                file_index,
            } => Ok(Self {
                dev: u64::from(volume_serial_number),
                ino: file_index,
            }),
            _ => Err(std::io::Error::other(
                "expected a Windows volume and file index",
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum State {
    /// Written at open and at every reservation: the module is running, or died.
    Open,
    /// Written after the last write of a clean stop, with each clock's exact value.
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FamilyRecord {
    /// The highest value the clock may reach before the sidecar is written again.
    pub reserved_end: u64,
    /// The clock when that reservation was written. A live store's clock never goes
    /// below it, so a lower clock means the store file changed under the sidecar.
    pub reserved_at: u64,
    /// The clock's exact value at a clean stop; absent while open.
    pub closed_value: Option<u64>,
}

/// Everything the digest covers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Body {
    pub format: String,
    pub module_id: String,
    /// Equals the store's marker row, so a sidecar from another store is not trusted.
    pub store_uuid: String,
    pub store_file: FileId,
    /// This boot's identity, or empty when the system offers none.
    pub boot: String,
    /// Raised on every open; the store's marker carries the same value.
    pub generation: u64,
    /// The store's writer-fence epoch when this file was written. A store whose fence
    /// is lower at the next open came from an earlier run; this is only cross-checked.
    pub fence_epoch: u64,
    pub state: State,
    pub families: BTreeMap<String, FamilyRecord>,
}

impl Body {
    /// SHA-256 over the canonical serialization: the struct's own field order and
    /// sorted family names, independent of how the file was laid out.
    fn digest(&self) -> String {
        let bytes = serde_json::to_vec(self).expect("the sidecar body is JSON");
        Sha256::digest(&bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }
}

/// What reading the sidecar found.
#[derive(Debug)]
pub(crate) enum Found {
    Missing,
    /// Present but not trustworthy: torn, edited, another format or another module's.
    Unusable(&'static str),
    Usable(Body),
}

pub(crate) fn read(path: &Path, module_id: &str) -> io::Result<Found> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Found::Missing),
        Err(error) => return Err(error),
    };
    let Ok(serde_json::Value::Object(mut object)) = serde_json::from_slice(&bytes) else {
        return Ok(Found::Unusable("not_json"));
    };
    let Some(serde_json::Value::String(digest)) = object.remove("digest") else {
        return Ok(Found::Unusable("no_digest"));
    };
    let Ok(body) = serde_json::from_value::<Body>(serde_json::Value::Object(object)) else {
        return Ok(Found::Unusable("bad_shape"));
    };
    if body.digest() != digest {
        return Ok(Found::Unusable("digest_mismatch"));
    }
    if body.format != FORMAT {
        return Ok(Found::Unusable("other_format"));
    }
    if body.module_id != module_id {
        return Ok(Found::Unusable("other_module"));
    }
    Ok(Found::Usable(body))
}

#[derive(Debug, Default)]
pub(crate) struct Writer {
    #[cfg(test)]
    replacements: AtomicU64,
    #[cfg(test)]
    fail_directory_sync: std::sync::atomic::AtomicBool,
}

impl Writer {
    #[cfg(test)]
    pub(crate) fn replacements(&self) -> u64 {
        self.replacements.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn fail_next_directory_sync(&self) {
        self.fail_directory_sync.store(true, Ordering::Relaxed);
    }

    pub(crate) fn write(&self, path: &Path, body: &Body) -> std::io::Result<()> {
        let mut value = serde_json::to_value(body).expect("the sidecar body is JSON");
        value
            .as_object_mut()
            .expect("the sidecar body is an object")
            .insert("digest".into(), serde_json::Value::String(body.digest()));
        let mut bytes = serde_json::to_vec_pretty(&value).expect("the sidecar is JSON");
        bytes.push(b'\n');
        replace_private(path, &bytes, self)
    }
}

/// On Unix, publish a fresh file with mode at most 0600, removing any group and other
/// permissions from its directory. Flush the file before renaming it over the old one,
/// then flush the directory to make the rename durable. Windows
/// uses a protected owner+SYSTEM DACL and flushes file contents, but cannot fsync
/// directory entries, so a published rename may not survive power loss. Rust's `sync_all`
/// issues `F_FULLFSYNC` on macOS, where plain `fsync` leaves data in the drive's cache.
fn replace_private(path: &Path, bytes: &[u8], _writer: &Writer) -> std::io::Result<()> {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let dir = path
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    #[cfg(unix)]
    std::fs::create_dir_all(&dir)?;
    #[cfg(windows)]
    {
        broca_owner_only::create_dir_all(&dir)?;
        broca_owner_only::repair(&dir)?;
    }
    // The data directory is created owner-only by cortexkit-store; tighten one that is
    // not, so the file's own mode is not the only thing keeping it private.
    #[cfg(unix)]
    {
        let mode = std::fs::metadata(&dir)?.permissions().mode();
        if mode & 0o077 != 0 {
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(mode & 0o700))?;
        }
    }
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| SIDECAR_FILE.into());
    let temporary = dir.join(format!(
        ".{name}.tmp-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    publish_private(path, &dir, &temporary, bytes, _writer)
}

fn publish_private(
    path: &Path,
    dir: &Path,
    temporary: &Path,
    bytes: &[u8],
    _writer: &Writer,
) -> std::io::Result<()> {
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
    // A failed create does not make the existing entry ours to clean up.
    let mut file = options.open(temporary)?;
    let result = (|| {
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(temporary, path)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(temporary);
    }
    result?;
    #[cfg(test)]
    {
        _writer.replacements.fetch_add(1, Ordering::Relaxed);
        if _writer.fail_directory_sync.swap(false, Ordering::Relaxed) {
            return Err(std::io::Error::other("injected directory sync failure"));
        }
    }
    crate::restore_install::sync_dir(dir)
}

#[test]
fn a_preexisting_temporary_sidecar_is_not_removed() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(SIDECAR_FILE);
    let temporary = root.path().join("sidecar.tmp");
    std::fs::write(&temporary, b"other writer").unwrap();

    let error = publish_private(
        &path,
        root.path(),
        &temporary,
        b"new sidecar",
        &Writer::default(),
    )
    .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read(temporary).unwrap(), b"other writer");
    assert!(!path.exists());
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;

    #[test]
    fn sidecar_replacements_keep_owner_only_acls() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("data");
        let path = dir.join(SIDECAR_FILE);
        let writer = Writer::default();
        replace_private(&path, b"first", &writer).unwrap();
        broca_owner_only::validate_inheritable_directory(&dir).unwrap();
        broca_owner_only::validate(&path).unwrap();
        replace_private(&path, b"second", &writer).unwrap();
        broca_owner_only::validate(&path).unwrap();
        assert_eq!(std::fs::read(path).unwrap(), b"second");
    }
}
