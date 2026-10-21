//! Native read validation. Immutable results are usable only while the
//! checkpointed main file and absence of WAL companions remain unchanged.
use super::*;
use std::ops::Deref;
#[cfg(test)]
thread_local! { static OPEN_COUNT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }
#[cfg(test)]
pub(crate) fn record_open() {
    OPEN_COUNT.with(|count| count.set(count.get() + 1));
}
#[cfg(test)]
pub(crate) fn open_count() -> u64 {
    OPEN_COUNT.with(std::cell::Cell::get)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct FileStamp {
    dev: u64,
    ino: u64,
    size: u64,
    modified_seconds: i64,
    modified_nanos: i64,
}
impl FileStamp {
    pub(crate) fn capture(path: &Path) -> Result<Self> {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(path)?;
        Ok(Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
            size: metadata.len(),
            modified_seconds: metadata.mtime(),
            modified_nanos: metadata.mtime_nsec(),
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
            _ => return Err("opencode_wal_pair_incomplete".into()),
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
    pub(crate) fn closed_stamp(&self) -> Option<FileStamp> {
        self.immutable.then(|| self.stamp.clone())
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
            return Err("opencode_read_busy".into());
        }
        let current = FileStamp::capture(&self.path).map_err(|_| "opencode_read_busy")?;
        let pair = companions(&self.path);
        let valid = if self.immutable {
            pair == (false, false) && current == self.stamp
        } else {
            let same_companions = Self::companion_stamps(&self.path)
                .ok()
                .zip(self.live_companions.as_ref())
                .is_some_and(|(now, old)| {
                    now.iter()
                        .zip(old)
                        .all(|(a, b)| a.dev == b.dev && a.ino == b.ino)
                });
            pair == (true, true)
                && same_companions
                && current.dev == self.stamp.dev
                && current.ino == self.stamp.ino
        };
        if !valid {
            return Err("opencode_read_busy".into());
        }
        Ok(())
    }
}

pub(crate) struct Reader {
    conn: Connection,
    guard: Option<ReadGuard>,
}
impl Reader {
    pub(crate) fn opened(conn: Connection, guard: ReadGuard) -> Result<Self> {
        guard.validate()?;
        Ok(Self {
            conn,
            guard: Some(guard),
        })
    }
    /// Only for a receiver connection already holding SQLite's exclusive lock;
    /// the writer transaction, rather than immutable metadata, protects its reads.
    pub(crate) fn exclusive_writer(conn: Connection) -> Self {
        Self { conn, guard: None }
    }
    pub(crate) fn validate(&self) -> Result<()> {
        if let Some(guard) = &self.guard {
            guard.validate()?;
        }
        Ok(())
    }
    pub(crate) fn read<T>(&self, op: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        self.validate()?;
        let value = op(&self.conn);
        self.validate()?;
        value
    }
    pub(crate) fn closed_stamp(&self) -> Option<FileStamp> {
        self.guard.as_ref().and_then(ReadGuard::closed_stamp)
    }
}
impl Deref for Reader {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        &self.conn
    }
}
