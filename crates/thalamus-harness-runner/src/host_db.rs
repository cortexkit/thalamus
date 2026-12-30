//! A host's own SQLite database (OpenCode 2's message store, say), opened read-only.
//!
//! The runner never writes a host's database and never takes its locks for longer
//! than one read. A database whose write-ahead log and shared-memory files are both
//! present is live: it is opened normally, read-only. One with neither is closed: it
//! is opened with `immutable=1`, so SQLite reads it without creating either file, and
//! reads check that the database's identity, length and modification time match the
//! opening stamp and that neither companion has appeared. Live reads compare the
//! identities of the database and both companions, not their sizes or timestamps.
//! Opening with exactly one companion fails with `database_wal_pair_incomplete`; a read
//! whose validation fails returns `database_read_busy`.
use rusqlite::{Connection, OpenFlags};
use std::path::{Path, PathBuf};
use std::time::Duration;

pub type Result<T> = std::result::Result<T, crate::Error>;

/// How long a read waits on the host's own write lock before it is refused.
const BUSY_TIMEOUT: Duration = Duration::from_millis(1000);

/// Open `path` read-only by the rules above.
pub fn open_readonly(path: &Path) -> Result<Reader> {
    open_readonly_with(path, |_| Ok(()))
}

/// [`open_readonly`], with temporary tables that `prepare` makes on the connection first:
/// after it, not even those can be written.
pub fn open_readonly_with(
    path: &Path,
    prepare: impl FnOnce(&Connection) -> rusqlite::Result<()>,
) -> Result<Reader> {
    let guard = ReadGuard::capture(path)?;
    let mut uri = readonly_uri(guard.path())?;
    // The live log check and SQLite's open are not atomic: SQLite can recreate the
    // companion files if the host removes them between the two. Validation refuses a
    // change to their pair or identities. A closed read uses immutable mode only after
    // seeing both absent, and validates again.
    if guard.immutable() {
        uri.push_str("&immutable=1");
    }
    let conn = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.execute_batch("PRAGMA cache_size=-2048; PRAGMA temp_store=FILE;")?;
    prepare(&conn)?;
    conn.execute_batch("PRAGMA query_only=ON;")?;
    Reader::opened(conn, guard)
}

fn readonly_uri(path: &Path) -> Result<String> {
    let path = if path.is_absolute() {
        path.to_owned()
    } else {
        std::env::current_dir()?.join(path)
    };
    Ok(format!(
        "file:{}?mode=ro",
        escape(path.to_str().ok_or("non-UTF-8 database path")?.as_bytes())
    ))
}

/// Percent-encode everything but RFC 3986's unreserved characters, for a file URI.
fn escape(value: &[u8]) -> String {
    let mut result = String::new();
    for &byte in value {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            result.push(byte as char);
        } else {
            result.push_str(&format!("%{byte:02X}"));
        }
    }
    result
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FileIdentity {
    dev: u64,
    ino: u64,
    // When the filesystem provides it, creation time also distinguishes a new file
    // that reused the inode of a removed database while no connection was open.
    created: Option<std::time::SystemTime>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FileStamp {
    identity: FileIdentity,
    size: u64,
    modified_seconds: i64,
    modified_nanos: i64,
}
impl FileStamp {
    #[cfg(unix)]
    pub(crate) fn capture(path: &Path) -> Result<Self> {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(path)?;
        Ok(Self {
            identity: FileIdentity {
                dev: metadata.dev(),
                ino: metadata.ino(),
                created: metadata.created().ok(),
            },
            size: metadata.len(),
            modified_seconds: metadata.mtime(),
            modified_nanos: metadata.mtime_nsec(),
        })
    }

    #[cfg(windows)]
    pub(crate) fn capture(path: &Path) -> Result<Self> {
        use std::os::windows::fs::MetadataExt;

        let file = std::fs::File::open(path)?;
        let (dev, ino) = thalamus_harness::files::volume_identity(&file)?;
        let metadata = file.metadata()?;
        // FILETIME counts 100 ns intervals since 1601, not seconds since Unix epoch.
        let ticks = metadata.last_write_time();
        Ok(Self {
            identity: FileIdentity {
                dev,
                ino,
                created: metadata.created().ok(),
            },
            size: metadata.len(),
            modified_seconds: (ticks / 10_000_000) as i64 - 11_644_473_600,
            modified_nanos: (ticks % 10_000_000) as i64 * 100,
        })
    }
}
fn companions(path: &Path) -> (bool, bool) {
    let exists = |suffix: &str| {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        Path::new(&name).is_file()
    };
    (exists("-wal"), exists("-shm"))
}

pub(crate) struct ReadGuard {
    path: PathBuf,
    requested: PathBuf,
    stamp: FileStamp,
    immutable: bool,
    live_companions: Option<[FileStamp; 2]>,
}
impl ReadGuard {
    pub(crate) fn capture(path: &Path) -> Result<Self> {
        let requested = path.to_owned();
        let path = std::fs::canonicalize(path)?;
        let immutable = match companions(&path) {
            (true, true) => false,
            (false, false) => true,
            _ => return Err("database_wal_pair_incomplete".into()),
        };
        let live_companions = if immutable {
            None
        } else {
            Some(Self::companion_stamps(&path)?)
        };
        let guard = Self {
            stamp: FileStamp::capture(&path)?,
            path,
            requested,
            immutable,
            live_companions,
        };
        guard.validate()?;
        Ok(guard)
    }
    pub(crate) fn immutable(&self) -> bool {
        self.immutable
    }
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
    fn companion_stamps(path: &Path) -> Result<[FileStamp; 2]> {
        let read = |suffix: &str| {
            let mut name = path.as_os_str().to_owned();
            name.push(suffix);
            FileStamp::capture(Path::new(&name))
        };
        Ok([read("-wal")?, read("-shm")?])
    }
    pub(crate) fn validate(&self) -> Result<()> {
        if std::fs::canonicalize(&self.requested).ok().as_ref() != Some(&self.path) {
            return Err("database_read_busy".into());
        }
        let current = FileStamp::capture(&self.path).map_err(|_| "database_read_busy")?;
        let pair = companions(&self.path);
        let valid = if self.immutable {
            pair == (false, false) && current == self.stamp
        } else {
            let same_companions = Self::companion_stamps(&self.path)
                .ok()
                .zip(self.live_companions.as_ref())
                .is_some_and(|(now, old)| {
                    now.iter().zip(old).all(|(a, b)| a.identity == b.identity)
                });
            pair == (true, true) && same_companions && current.identity == self.stamp.identity
        };
        if !valid {
            return Err("database_read_busy".into());
        }
        Ok(())
    }
}

pub struct Reader {
    conn: Connection,
    guard: Option<ReadGuard>,
}
impl Reader {
    /// Identity of the database at open, independent of the current WAL epoch.
    pub(crate) fn file_identity(&self) -> Option<FileIdentity> {
        self.guard
            .as_ref()
            .map(|guard| guard.stamp.identity.clone())
    }

    pub(crate) fn opened(conn: Connection, guard: ReadGuard) -> Result<Self> {
        guard.validate()?;
        Ok(Self {
            conn,
            guard: Some(guard),
        })
    }
    pub(crate) fn validate(&self) -> Result<()> {
        if let Some(guard) = &self.guard {
            guard.validate()?;
        }
        Ok(())
    }
    pub fn read<T>(&self, op: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        self.validate()?;
        let value = op(&self.conn);
        self.validate()?;
        value
    }
}
