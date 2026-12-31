//! Checksums of program files, kept for the life of the process and, in a file of the module's
//! data folder, for its next start.
//!
//! A held host is judged several times at a start, each time over the same large files, and
//! the last time inside the exchange with its holder, which waits only a few seconds for
//! the answer. A file is therefore read once and read again only after it changed. After the
//! computer started, no file is in memory yet: reading some hundred megabytes of programs
//! again took a small computer 13 seconds before it opened its first chat.

use super::hex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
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

/// The same for the next start, without the device: its number can change when the computer
/// starts anew. The path stands in for it.
fn lasting(meta: &Metadata) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let (modified, changed) = (meta.mtime(), meta.ctime());
        format!(
            "{} {} {modified}.{} {changed}.{}",
            meta.ino(),
            meta.size(),
            meta.mtime_nsec(),
            meta.ctime_nsec()
        )
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        format!(
            "{} {} {}",
            meta.file_size(),
            meta.last_write_time(),
            meta.creation_time()
        )
    }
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

/// A file's checksum in the state `file` ([`lasting`]).
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Lasting {
    file: String,
    sha256: String,
}

#[derive(Default)]
struct Known {
    /// The checksums kept, by file state.
    now: HashMap<State, String>,
    /// What an earlier start left, by path.
    earlier: BTreeMap<String, Lasting>,
    /// What this process leaves: the files it asked for.
    asked: BTreeMap<String, Lasting>,
}

#[derive(Default)]
pub(super) struct Kept(Mutex<Known>);

impl Kept {
    fn known(&self) -> std::sync::MutexGuard<'_, Known> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Take over what an earlier start left in `file`. Without it, or with one that can't be
    /// read, every file is read once more.
    pub(super) fn take_over(&self, file: &Path) {
        let left = std::fs::read(file)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok());
        self.known().earlier = left.unwrap_or_default();
    }

    /// Leave the checksums of the files this process asked for in `file`, for the next start.
    pub(super) fn leave(&self, file: &Path) -> io::Result<()> {
        let mut known = self.known();
        if known.asked == known.earlier {
            return Ok(());
        }
        thalamus_holder::record::write_private_atomically(
            file,
            &serde_json::to_vec(&known.asked)?,
        )?;
        known.earlier = known.asked.clone();
        Ok(())
    }

    /// The checksum of the file at `path`, and whether the file was read for it.
    pub(super) fn digest(&self, path: &Path, now: SystemTime) -> io::Result<(String, bool)> {
        let mut file = File::open(path)?;
        let before = file.metadata()?;
        let key = state(path, &before)?;
        let lasting = lasting(&before);
        // A path that isn't text can't be written down.
        let name = path.to_str().map(str::to_owned);
        let keep = |known: &mut Known, key: State, digest: &str| {
            known.now.insert(key, digest.to_owned());
            if let Some(name) = &name {
                let entry = Lasting {
                    file: lasting.clone(),
                    sha256: digest.to_owned(),
                };
                known.asked.insert(name.clone(), entry);
            }
        };
        {
            let mut known = self.known();
            let earlier = || {
                let left = known.earlier.get(name.as_ref()?)?;
                (left.file == lasting).then(|| left.sha256.clone())
            };
            if let Some(digest) = known.now.get(&key).cloned().or_else(earlier) {
                keep(&mut known, key, &digest);
                return Ok((digest, false));
            }
        }
        let mut hasher = Sha256::new();
        io::copy(&mut file, &mut hasher)?;
        let digest = format!("sha256:{}", hex(&hasher.finalize()));
        let settled = changed(&before)
            .and_then(|at| now.duration_since(at).ok())
            .is_some_and(|age| age >= SETTLED);
        if settled && state(path, &file.metadata()?)? == key {
            keep(&mut self.known(), key, &digest);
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

    /// The next start reads only what changed, and forgets the files nobody asks for any more.
    #[test]
    fn the_next_start_reads_only_what_changed() {
        let dir = tempfile::tempdir().unwrap();
        let left = dir.path().join("left.json");
        let paths = ["same", "changed", "gone"].map(|name| dir.path().join(name));
        for path in &paths {
            std::fs::write(path, "one").unwrap();
        }
        let later = SystemTime::now() + SETTLED * 2;
        let first = Kept::default();
        first.take_over(&left);
        let digest = first.digest(&paths[0], later).unwrap().0;
        for path in &paths[1..] {
            assert!(first.digest(path, later).unwrap().1);
        }
        first.leave(&left).unwrap();

        std::fs::write(&paths[1], "another").unwrap();
        let next = Kept::default();
        next.take_over(&left);
        assert_eq!(
            next.digest(&paths[0], later).unwrap(),
            (digest.clone(), false)
        );
        let (changed, read) = next.digest(&paths[1], later).unwrap();
        assert!(read && changed != digest);
        next.leave(&left).unwrap();

        let third = Kept::default();
        third.take_over(&left);
        assert!(!third.digest(&paths[1], later).unwrap().1);
        assert!(
            third.digest(&paths[2], later).unwrap().1,
            "it was forgotten"
        );

        // A damaged file costs only the reading.
        std::fs::write(&left, "{").unwrap();
        let damaged = Kept::default();
        damaged.take_over(&left);
        assert_eq!(damaged.digest(&paths[0], later).unwrap(), (digest, true));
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
