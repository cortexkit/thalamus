//! Checksums of program files, kept for the life of the process.
//!
//! A held host is judged several times at a start, each time over the same large files, and
//! the last time inside the exchange with its holder, which waits only a few seconds for
//! the answer. A file is therefore read once and read again only after it changed.

use super::hex;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::{File, Metadata};
use std::io;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

/// How long a file must have been unchanged before its checksum is kept. Some file systems
/// stamp two changes a few milliseconds apart with the same time, so the checksum of a file
/// that has only just changed could hide the next change.
const SETTLED: Duration = Duration::from_secs(3);

/// What tells one state of a file from another without reading it. The change time can't be
/// set back by a tool that preserves a file's modification time.
#[cfg(unix)]
type State = (u64, u64, u64, i64, i64, i64, i64);
/// Windows has no change time in the standard library, and no file number: the path stands
/// for the file, with its size and its write and creation times.
#[cfg(windows)]
type State = (std::path::PathBuf, u64, u64, u64);

#[cfg(unix)]
fn state(_path: &Path, meta: &Metadata) -> io::Result<State> {
    use std::os::unix::fs::MetadataExt;
    Ok((
        meta.dev(),
        meta.ino(),
        meta.size(),
        meta.mtime(),
        meta.mtime_nsec(),
        meta.ctime(),
        meta.ctime_nsec(),
    ))
}

#[cfg(windows)]
fn state(path: &Path, meta: &Metadata) -> io::Result<State> {
    use std::os::windows::fs::MetadataExt;
    Ok((
        std::fs::canonicalize(path)?,
        meta.file_size(),
        meta.last_write_time(),
        meta.creation_time(),
    ))
}

/// When the file last changed, as far as the platform says.
#[cfg(unix)]
fn changed(meta: &Metadata) -> Option<SystemTime> {
    use std::os::unix::fs::MetadataExt;
    let seconds = u64::try_from(meta.ctime()).ok()?;
    let nanos = u32::try_from(meta.ctime_nsec()).ok()?;
    SystemTime::UNIX_EPOCH.checked_add(Duration::new(seconds, nanos))
}

#[cfg(windows)]
fn changed(meta: &Metadata) -> Option<SystemTime> {
    meta.modified().ok()
}

/// The checksums kept, by file state.
#[derive(Default)]
pub(super) struct Kept(Mutex<HashMap<State, String>>);

impl Kept {
    /// The checksum of the file at `path`, and whether the file was read for it.
    pub(super) fn digest(&self, path: &Path, now: SystemTime) -> io::Result<(String, bool)> {
        let mut file = File::open(path)?;
        let before = file.metadata()?;
        let key = state(path, &before)?;
        if let Some(digest) = self.0.lock().unwrap_or_else(|p| p.into_inner()).get(&key) {
            return Ok((digest.clone(), false));
        }
        let mut hasher = Sha256::new();
        io::copy(&mut file, &mut hasher)?;
        let digest = format!("sha256:{}", hex(&hasher.finalize()));
        let settled = changed(&before)
            .and_then(|at| now.duration_since(at).ok())
            .is_some_and(|age| age >= SETTLED);
        if settled && state(path, &file.metadata()?)? == key {
            self.0
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(key, digest.clone());
        }
        Ok((digest, true))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file is read once while it stays the same, and again after it changed, even when
    /// the change keeps its size and its modification time.
    #[test]
    fn a_file_is_read_again_only_after_it_changed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("program");
        std::fs::write(&path, "one").unwrap();
        let kept = Kept::default();
        let later = SystemTime::now() + SETTLED * 2;
        let (first, read) = kept.digest(&path, later).unwrap();
        assert!(read);
        assert_eq!(kept.digest(&path, later).unwrap(), (first.clone(), false));

        #[cfg(unix)]
        {
            let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
            // The clock behind a file's change time can stand still for some milliseconds.
            std::thread::sleep(Duration::from_millis(50));
            std::fs::write(&path, "two").unwrap();
            let file = File::options().write(true).open(&path).unwrap();
            file.set_modified(modified).unwrap();
            let (second, read) = kept.digest(&path, later).unwrap();
            assert!(read, "a change that kept size and modification time");
            assert_ne!(second, first);
        }
    }

    /// The checksum of a file that changed a moment ago isn't kept, since another change
    /// could carry the same time.
    #[test]
    fn a_file_that_has_just_changed_is_read_each_time() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("program");
        std::fs::write(&path, "one").unwrap();
        let kept = Kept::default();
        for _ in 0..2 {
            assert!(kept.digest(&path, SystemTime::now()).unwrap().1);
        }
    }
}
