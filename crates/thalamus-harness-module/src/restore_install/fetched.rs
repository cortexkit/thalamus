//! Files that a fetch made belong with the store that asked for them.

use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};
use thalamus_high_water::restore_install::{sync_dir, Refusal, Stayed, UndoPhase, UndoSelection};

const NOTE: &str = "undone-fetches.json";

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Note {
    paths: BTreeSet<PathBuf>,
    // Keep the entire entry. The byte position where billing begins and the chat's
    // retirement state still apply if a second undo puts the folder back.
    kept: BTreeMap<PathBuf, Value>,
}

pub(super) fn clear_copied_provenance(store: &Path) -> Result<(), Refusal> {
    let remove = || -> rusqlite::Result<()> {
        let conn = Connection::open(store)?;
        conn.execute("DELETE FROM harness_runner_fetched", [])?;
        Ok(())
    };
    remove().map_err(|why| Refusal::VerifyFailed(why.to_string()))
}

pub(super) fn undo_files(root: &Path, phase: UndoPhase<'_>) -> Result<(), Refusal> {
    match phase {
        UndoPhase::Select(conn, answer) => {
            select_files(root, conn).map(|selection| *answer = selection)
        }
        UndoPhase::Prepare(names) => prepare_billing(root, names, || {}),
        UndoPhase::RolledBack => clean_billing(root),
    }
    .map_err(|why| Refusal::VerifyFailed(why.to_string()))
}

fn select_files(root: &Path, conn: &Connection) -> Result<UndoSelection, crate::Error> {
    let available: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='harness_runner_fetched' AND type='table')",
        [], |row| row.get(0),
    )?;
    let mut answer = UndoSelection::default();
    if !available {
        return Ok(answer);
    }
    let mut read = conn.prepare(
        "SELECT f.session_ref, f.harness, f.native, f.place, f.fetched_at_ms, s.record
         FROM harness_runner_fetched f LEFT JOIN harness_runner_session s USING(session_ref)
         WHERE f.harness IN ('claude-code','pi','antigravity') ORDER BY f.session_ref",
    )?;
    let mut rows = read.query([])?;
    let mut candidates = Vec::new();
    while let Some(row) = rows.next()? {
        let session: String = row.get(0)?;
        let claim = (
            row.get_ref(1)?.as_str()?,
            row.get_ref(2)?.as_str()?,
            row.get_ref(3)?.as_str()?,
            row.get(4)?,
        );
        let record: Option<String> = row.get(5)?;
        match thalamus_harness_runner::agent_streams::fetched::undo_place(
            conn,
            root,
            &session,
            claim,
            record.as_deref(),
        ) {
            Ok(path) => candidates.push((session, path)),
            Err(reason) => answer.stayed.push(Stayed {
                name: session,
                reason,
            }),
        }
    }
    for (at, (session, path)) in candidates.iter().enumerate() {
        let overlaps = candidates
            .iter()
            .enumerate()
            .any(|(other, (_, candidate))| {
                other != at && (candidate.starts_with(path) || path.starts_with(candidate))
            });
        if let (false, Some(name)) = (overlaps, path.to_str()) {
            answer.paths.push(name.to_owned());
        } else {
            answer.stayed.push(Stayed {
                name: session.clone(),
                reason: "the path is shared or cannot be recorded".into(),
            });
        }
    }
    Ok(answer)
}

fn read_note(root: &Path) -> Result<Option<Note>, crate::Error> {
    let path = root.join(NOTE);
    match fs::symlink_metadata(&path) {
        Ok(meta) if meta.is_file() => Ok(Some(serde_json::from_slice(&fs::read(path)?)?)),
        Ok(_) => Err(format!("{} is not a regular file", path.display()).into()),
        Err(why) if why.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(why) => Err(why.into()),
    }
}

pub(super) fn prepare_billing(
    root: &Path,
    names: &[String],
    saved: impl FnOnce(),
) -> Result<(), crate::Error> {
    if names.is_empty() {
        return Ok(());
    }
    let leaving = names.iter().map(PathBuf::from).collect();
    let note = read_note(root)?.unwrap_or_default();
    reconcile(root, note, Some(leaving), saved)
}

fn write_note(root: &Path, note: &Note) -> Result<(), crate::Error> {
    let mut temp = crate::private_fs::temp_file_in(root)?;
    temp.write_all(&serde_json::to_vec(note)?)?;
    temp.as_file().sync_all()?;
    temp.persist(root.join(NOTE))?;
    sync_dir(root)?;
    Ok(())
}

/// A stopped or reversed undo can leave a note with paths that are now present.
/// Only an entry for a named, missing folder may go; a Pi file in a shared folder
/// does not stand for that folder. Each registry is replaced atomically.
pub(crate) fn clean_billing(root: &Path) -> Result<(), crate::Error> {
    let note = match read_note(root) {
        Ok(Some(note)) => note,
        Ok(None) => return Ok(()),
        Err(why) => {
            tracing::warn!(target: "billing", %why, "could not read the undo's billing note; left it alone");
            return Ok(());
        }
    };
    reconcile(root, note, None, || {})
}

fn reconcile(
    root: &Path,
    mut note: Note,
    leaving: Option<BTreeSet<PathBuf>>,
    saved: impl FnOnce(),
) -> Result<(), crate::Error> {
    let root = root.canonicalize()?;
    if let Some(paths) = &leaving {
        note.paths.extend(paths.iter().cloned());
    }
    let mut changes = Changes::default();
    reconcile_roots(
        &root,
        Registry {
            harness: "claude-code",
            label: "Claude Code",
            tree: "claude-code/sessions",
        },
        &mut note,
        leaving.as_ref(),
        &mut changes,
        |path| {
            if path.file_name()? == "config" {
                path.parent()
            } else {
                None
            }
        },
    )?;
    reconcile_roots(
        &root,
        Registry {
            harness: "pi",
            label: "Pi",
            tree: "pi-sessions",
        },
        &mut note,
        leaving.as_ref(),
        &mut changes,
        |path| path.file_name().map(|_| path),
    )?;
    // Both registries' old entries are durable before either replacement. A stop here
    // leaves a copy in both places, which the next start can reconcile with the files.
    write_note(&root, &note)?;
    saved();
    for (source, document) in changes.writes {
        source.write(&document)?;
    }
    if leaving.is_some() {
        return Ok(());
    }
    // An entry being put back stays in the note until its registry has it durably.
    for path in changes.restored {
        note.kept.remove(&path);
    }
    note.paths.clear();
    if note.kept.is_empty() {
        fs::remove_file(root.join(NOTE))?;
        sync_dir(&root)?;
    } else {
        write_note(&root, &note)?;
    }
    Ok(())
}

struct Registry {
    harness: &'static str,
    label: &'static str,
    tree: &'static str,
}

#[derive(Default)]
struct Changes {
    writes: Vec<(crate::billing_roots::Source<Value>, Value)>,
    restored: Vec<PathBuf>,
}

fn reconcile_roots(
    root: &Path,
    registry: Registry,
    note: &mut Note,
    leaving: Option<&BTreeSet<PathBuf>>,
    changes: &mut Changes,
    folder_of: impl Fn(&Path) -> Option<&Path>,
) -> Result<(), crate::Error> {
    let in_tree = |path: &Path| path.parent() == Some(Path::new(registry.tree));
    let needed = match leaving {
        Some(paths) => paths.iter().any(|path| in_tree(path)),
        None => note
            .paths
            .iter()
            .chain(note.kept.keys())
            .any(|path| in_tree(path)),
    };
    if !needed {
        return Ok(());
    }
    let dir = root.join(registry.harness);
    let source = crate::billing_roots::Source::<Value>::new(registry.label, &dir);
    let file = source.file();
    if fs::symlink_metadata(&dir).is_ok_and(|meta| !meta.is_dir())
        || fs::symlink_metadata(&file).is_ok_and(|meta| !meta.is_file())
    {
        return Err(format!(
            "{} is not a regular roots file in a real directory",
            file.display()
        )
        .into());
    }
    let mut document: Value = match fs::read(&file) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(why) if why.kind() == io::ErrorKind::NotFound => {
            serde_json::json!({"version":1,"roots":[]})
        }
        Err(why) => return Err(why.into()),
    };
    if document["version"].as_u64() != Some(1) {
        return Err(format!("{} is not a version 1 roots file", file.display()).into());
    }
    let roots = document["roots"]
        .as_array_mut()
        .ok_or("roots is not an array")?;
    let relative_of = |entry: &Value| {
        let folder = folder_of(Path::new(entry["path"].as_str()?))?;
        let relative = folder.strip_prefix(root).ok()?;
        in_tree(relative).then(|| relative.to_path_buf())
    };
    let mut removed = false;
    roots.retain(|entry| {
        if let Some(path) = relative_of(entry).filter(|path| match leaving {
            Some(paths) => paths.contains(path),
            None => note.paths.contains(path) && folder_present(root, path) == Some(false),
        }) {
            note.kept.insert(path, entry.clone());
            removed = true;
            return false;
        }
        true
    });
    let mut inserted = false;
    for (path, entry) in note.kept.iter().filter(|_| leaving.is_none()) {
        if relative_of(entry).as_ref() == Some(path) && folder_present(root, path) == Some(true) {
            if !roots
                .iter()
                .any(|entry| relative_of(entry).as_ref() == Some(path))
            {
                roots.push(entry.clone());
                inserted = true;
            }
            changes.restored.push(path.clone());
        }
    }
    if removed || inserted {
        changes.writes.push((source, document));
    }
    Ok(())
}

fn folder_present(root: &Path, relative: &Path) -> Option<bool> {
    use std::path::Component::Normal;
    if !relative.components().all(|part| matches!(part, Normal(_))) {
        return None;
    }
    let mut path = root.to_path_buf();
    for part in relative.components() {
        path.push(part);
        match fs::symlink_metadata(&path) {
            Err(why) if why.kind() == io::ErrorKind::NotFound => return Some(false),
            Ok(meta) if meta.is_dir() => (),
            _ => return None,
        }
    }
    Some(true)
}
