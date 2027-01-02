//! Local evidence of which paths a fetch made, not of which paths a backup names.

use super::{producer::Head, sources::Source};
use crate::runner::{store::session_parts::decode_record_row, SessionRecord};
use rusqlite::{params, Connection};
use std::{
    fs, io,
    path::{Component, Path, PathBuf},
};

pub(crate) fn record(
    conn: &Connection,
    root: Option<&Path>,
    head: &Head,
    at: u64,
) -> rusqlite::Result<()> {
    let place = root.and_then(|root| new_place(root, head));
    let at = i64::try_from(at).unwrap_or(i64::MAX);
    conn.execute(
        "INSERT OR REPLACE INTO harness_runner_fetched(session_ref,harness,place,native,fetched_at_ms)
         VALUES (?1,?2,?3,?4,?5)",
        params![head.session_ref, head.harness, place.as_deref().and_then(Path::to_str).unwrap_or(""), head.native, at],
    )?;
    Ok(())
}

pub(crate) fn forget(conn: &Connection, session: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM harness_runner_fetched WHERE session_ref=?1",
        [session],
    )?;
    Ok(())
}

fn new_place(root: &Path, head: &Head) -> Option<PathBuf> {
    let paths = paths(root, &head.harness, &head.native, &head.source).ok()?;
    if metadata(root, &paths.journal).ok()?.is_some() {
        return None;
    }
    if let Some(folder) = paths.folder {
        if metadata(root, &folder).ok()?.is_none() {
            return Some(folder);
        }
    }
    // Pi can create a new journal inside an existing directory. Its neighbors are
    // not part of this chat, even if they are in a directory under the private tree.
    (head.harness == "pi").then_some(paths.journal)
}

/// Compare the current content locator and recent local sends/runs with the fetch's record.
/// A reason to keep the files is returned in place of a name to move.
pub fn undo_place(
    conn: &Connection,
    root: &Path,
    session: &str,
    claim: (&str, &str, &str, i64),
    record: Option<&str>,
) -> Result<PathBuf, String> {
    let (harness, native, place, at) = claim;
    if super::bring_back::written_since(conn, session, at).map_err(|why| why.to_string())? {
        return Err("someone wrote in it after the fetch".into());
    }
    let changed = || "the chat's files are not where the fetch recorded them".to_owned();
    let record: SessionRecord =
        decode_record_row(conn, record.ok_or_else(changed)?).map_err(|why| why.to_string())?;
    let (source, id) = record
        .content
        .as_ref()
        .and_then(Source::of)
        .ok_or_else(changed)?;
    if record.harness != harness || id != native {
        return Err(changed());
    }
    let paths = paths(root, harness, native, &source)?;
    if place.is_empty() {
        return Err("the fetch could not establish that it made this path".into());
    }
    let place = Path::new(place);
    if !metadata(root, &paths.journal).is_ok_and(|entry| entry.is_some_and(|meta| meta.is_file())) {
        return Err(changed());
    }
    if paths.folder.as_deref() == Some(place) || (harness == "pi" && paths.journal == place) {
        Ok(place.to_path_buf())
    } else {
        Err(changed())
    }
}

struct Paths {
    journal: PathBuf,
    folder: Option<PathBuf>,
}

fn paths(root: &Path, harness: &str, native: &str, source: &Source) -> Result<Paths, String> {
    let file = match source {
        Source::File { path } | Source::Journal { file: path, .. } => path,
        Source::Records { .. } => return Err("the chat has no private file here".into()),
    };
    // Records normally use the canonical data directory, even when the caller uses an
    // alias for it. Never canonicalize the journal itself; it may not even exist yet.
    let resolved = fs::canonicalize(root).map_err(|why| why.to_string())?;
    let journal = file
        .strip_prefix(root)
        .or_else(|_| file.strip_prefix(&resolved))
        .map_err(|_| "the chat's path is outside the data folder".to_owned())?;
    if journal.as_os_str().is_empty()
        || !journal
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err("the chat's path is outside the data folder".into());
    }
    let parent = journal.parent().expect("a relative file has a parent");
    let unrecognized = || "the chat's path is not a private session path".to_owned();
    let folder = match harness {
        "pi" if matches!(source, Source::File { .. }) => (parent.parent()
            == Some(Path::new("pi-sessions"))
            && journal.ends_with("session.jsonl"))
        .then(|| parent.to_path_buf()),
        "claude-code" if matches!(source, Source::File { .. }) => {
            let id = uuid::Uuid::parse_str(native).map_err(|_| unrecognized())?;
            let folder = Path::new("claude-code/sessions").join(id.to_string());
            if !journal.starts_with(&folder) || !journal.ends_with(format!("{id}.jsonl")) {
                return Err(unrecognized());
            }
            Some(folder)
        }
        "antigravity" if matches!(source, Source::Journal { .. }) => {
            let id = uuid::Uuid::parse_str(native).map_err(|_| unrecognized())?;
            let tail =
                Path::new("home/.gemini/antigravity-cli/conversations").join(format!("{id}.db"));
            let folder = journal.ancestors().nth(5).ok_or_else(unrecognized)?;
            if folder.parent() != Some(Path::new("antigravity")) || journal != folder.join(tail) {
                return Err(unrecognized());
            }
            Some(folder.to_path_buf())
        }
        _ => return Err(unrecognized()),
    };
    Ok(Paths {
        journal: journal.to_path_buf(),
        folder,
    })
}

#[cfg(test)]
mod tests;

// Lack of permission is not proof of absence. Neither is a broken link.
fn metadata(root: &Path, name: &Path) -> io::Result<Option<fs::Metadata>> {
    let mut path = root.to_path_buf();
    let mut parts = name.components().peekable();
    while let Some(part) = parts.next() {
        path.push(part);
        match fs::symlink_metadata(&path) {
            Ok(meta) if !meta.is_symlink() && parts.peek().is_none() => return Ok(Some(meta)),
            Ok(meta) if !meta.is_symlink() && meta.is_dir() => (),
            Err(why) if why.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(why) => return Err(why),
            _ => {
                return Err(io::Error::other(format!(
                    "unsafe chat path {}",
                    path.display()
                )))
            }
        }
    }
    Err(io::Error::other("empty chat path"))
}
