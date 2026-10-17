//! Finds a thread's rollout file under a private Codex home.

use super::{Result, TranscriptError};
use std::fs;
use std::path::{Path, PathBuf};

/// Returns the thread id from a rollout file name
/// `rollout-YYYY-MM-DDTHH-MM-SS-<thread-id>.jsonl`, or `None` for any other
/// name.
pub fn rollout_thread_id(name: &str) -> Option<&str> {
    let rest = name.strip_prefix("rollout-")?.strip_suffix(".jsonl")?;
    let (time, thread) = (rest.get(..19)?, rest.get(19..)?.strip_prefix('-')?);
    // Local time with dashes in place of colons, as Codex writes it.
    let time_shape = time.bytes().enumerate().all(|(i, b)| match i {
        4 | 7 | 13 | 16 => b == b'-',
        10 => b == b'T',
        _ => b.is_ascii_digit(),
    });
    (time_shape && is_thread_id(thread)).then_some(thread)
}

/// Codex thread ids are hyphenated UUIDs.
fn is_thread_id(id: &str) -> bool {
    id.len() == 36
        && id.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
}

/// Finds the one rollout file for `thread_id` under
/// `codex_home/sessions/YYYY/MM/DD/`.
///
/// Symbolic links are never followed, so a link planted in the home cannot
/// point the reader at a file outside it. Two files claiming the same thread
/// are refused rather than picking one.
pub fn locate(codex_home: &Path, thread_id: &str) -> Result<PathBuf> {
    if !is_thread_id(thread_id) {
        return Err(TranscriptError::InvalidThreadId {
            thread_id: thread_id.to_string(),
        });
    }
    let mut found = Vec::new();
    for year in date_dirs(&codex_home.join("sessions"), 4)? {
        for month in date_dirs(&year, 2)? {
            for day in date_dirs(&month, 2)? {
                for entry in read_dir(&day)? {
                    let name = entry.file_name();
                    let named = name.to_str().and_then(rollout_thread_id);
                    if named == Some(thread_id) && is_plain(&entry, false) {
                        found.push(entry.path());
                    }
                }
            }
        }
    }
    found.sort();
    match found.len() {
        0 => Err(TranscriptError::NotFound {
            thread_id: thread_id.to_string(),
        }),
        1 => Ok(found.remove(0)),
        _ => Err(TranscriptError::Ambiguous {
            thread_id: thread_id.to_string(),
            paths: found,
        }),
    }
}

/// Real subdirectories of `dir` whose names are `digits` decimal digits.
fn date_dirs(dir: &Path, digits: usize) -> Result<Vec<PathBuf>> {
    Ok(read_dir(dir)?
        .into_iter()
        .filter(|entry| {
            let name = entry.file_name();
            let numeric = name
                .to_str()
                .is_some_and(|n| n.len() == digits && n.bytes().all(|b| b.is_ascii_digit()));
            numeric && is_plain(entry, true)
        })
        .map(|entry| entry.path())
        .collect())
}

/// A missing directory has no entries; any other failure is an error.
fn read_dir(dir: &Path) -> Result<Vec<fs::DirEntry>> {
    let io = |error: std::io::Error| TranscriptError::Io {
        path: dir.to_path_buf(),
        message: error.to_string(),
    };
    match fs::read_dir(dir) {
        Ok(entries) => entries.collect::<std::io::Result<Vec<_>>>().map_err(io),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(io(error)),
    }
}

/// True for a real directory (`dir`) or regular file, never a symbolic link.
fn is_plain(entry: &fs::DirEntry, dir: bool) -> bool {
    entry
        .file_type()
        .is_ok_and(|kind| if dir { kind.is_dir() } else { kind.is_file() })
}
