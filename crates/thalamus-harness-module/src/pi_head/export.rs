//! A Pi head's journal, copied for `session.export`. Pi is the only writer of its session
//! journal and appends a line at a time, so a line it is still writing may sit at the end
//! of the file without its newline. The copy takes the journal as it stands when the copy
//! starts, up to its last complete line, and never writes to or moves the live file.
use crate::runner::export::ExportFile;
use crate::runner::host::ExportError;
use std::io::{BufRead, Read};
use std::path::Path;
use thalamus_harness_pi::content::MAX_LINE_BYTES;

/// Copy session `session`'s journal `journal` into `file`, up to its last complete line.
/// The journal's first line must be that session's header, as for every read of it.
/// `newest` is the newest entry the runner holds: a copy holding no entry by that id was
/// taken from a journal that changed under the runner ([`ExportError::Changed`]).
pub(crate) fn copy_journal(
    journal: &Path,
    session: &str,
    newest: Option<&str>,
    file: &mut ExportFile,
) -> Result<(), ExportError> {
    let unreadable = |error: std::io::Error| {
        ExportError::Unavailable(format!("the journal is unreadable: {error}"))
    };
    let live = match std::fs::File::open(journal) {
        Ok(live) => live,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(ExportError::Gone)
        }
        Err(error) => return Err(unreadable(error)),
    };
    // Only the bytes there now: lines Pi appends while the copy runs belong to a later
    // export, and the newest of them may be half written.
    let length = live.metadata().map_err(unreadable)?.len();
    let mut lines = std::io::BufReader::with_capacity(1 << 20, live.take(length));
    let mut line = Vec::new();
    let mut first = true;
    let mut found = newest.is_none();
    loop {
        line.clear();
        // One extra byte permits a newline after a line of exactly MAX_LINE_BYTES.
        (&mut lines)
            .take(MAX_LINE_BYTES as u64 + 1)
            .read_until(b'\n', &mut line)
            .map_err(unreadable)?;
        if line.len() > MAX_LINE_BYTES && line.last() != Some(&b'\n') {
            return Err(ExportError::Unavailable(
                "the journal has a line larger than 64 MiB".into(),
            ));
        }
        // The end, or a last line without its newline: Pi is still writing it.
        if line.last() != Some(&b'\n') {
            break;
        }
        let fields = serde_json::from_slice::<Fields<'_>>(&line).ok();
        if first {
            let header = fields
                .as_ref()
                .filter(|fields| fields.kind.as_deref() == Some("session"));
            if header.and_then(|fields| fields.id.as_deref()) != Some(session) {
                return Err(ExportError::Gone);
            }
            first = false;
        } else if !found {
            found = fields.as_ref().and_then(|fields| fields.id.as_deref()) == newest;
        }
        file.write_all(&line).map_err(unreadable)?;
    }
    if first {
        // Pi writes a session's journal only once its first reply ends: an empty journal
        // holds nothing the runner could have stored.
        return Err(ExportError::Gone);
    }
    if !found {
        return Err(ExportError::Changed);
    }
    Ok(())
}

/// The members of a journal line the copy reads.
#[derive(serde::Deserialize)]
struct Fields<'a> {
    #[serde(borrow, default, rename = "type")]
    kind: Option<std::borrow::Cow<'a, str>>,
    #[serde(borrow, default)]
    id: Option<std::borrow::Cow<'a, str>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEADER: &str = r#"{"type":"session","version":3,"id":"pi-session","timestamp":"2026-11-07T00:00:00.000Z","cwd":"/scratch"}"#;

    fn journal(dir: &Path, text: &str) -> std::path::PathBuf {
        let path = dir.join("journal.jsonl");
        std::fs::write(&path, text).unwrap();
        path
    }

    fn entry(id: &str, parent: &str) -> String {
        format!(
            r#"{{"type":"message","id":"{id}","parentId":"{parent}","timestamp":"2026-11-07T00:00:01.000Z","message":{{"role":"user","content":[{{"type":"text","text":"hi {id}"}}]}}}}"#
        )
    }

    /// Copies `path` into a fresh staged file in `dir`, answering what was written.
    fn copy(dir: &Path, path: &Path, newest: Option<&str>) -> Result<Vec<u8>, ExportError> {
        let mut file = ExportFile::stage_for_test(dir);
        copy_journal(path, "pi-session", newest, &mut file)?;
        Ok(file.written_for_test())
    }

    #[test]
    fn a_copy_ends_at_the_last_complete_line() {
        let dir = tempfile::tempdir().unwrap();
        let whole = format!("{HEADER}\n{}\n{}\n", entry("a1", "x"), entry("a2", "a1"));
        let torn = format!("{whole}{}", &entry("a3", "a2")[..40]);
        let path = journal(dir.path(), &torn);
        let copied = copy(dir.path(), &path, Some("a2")).unwrap();
        assert_eq!(String::from_utf8(copied).unwrap(), whole);
        // The live journal is as it was.
        assert_eq!(std::fs::read_to_string(&path).unwrap(), torn);
    }

    #[test]
    fn a_whole_journal_is_copied_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let whole = format!("{HEADER}\n{}\n", entry("a1", "x"));
        let path = journal(dir.path(), &whole);
        let copied = copy(dir.path(), &path, Some("a1")).unwrap();
        assert_eq!(copied, whole.as_bytes());
    }

    #[test]
    fn a_copy_refuses_an_oversized_torn_line() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let path = journal(dir.path(), &format!("{HEADER}\n"));
        let mut live = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        let bytes = vec![b' '; 1 << 20];
        for _ in 0..=64 {
            live.write_all(&bytes).unwrap();
        }
        assert!(
            matches!(copy(dir.path(), &path, None), Err(ExportError::Unavailable(reason)) if reason.contains("larger than 64 MiB"))
        );
    }

    #[test]
    fn a_copy_missing_the_newest_entry_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = journal(dir.path(), &format!("{HEADER}\n{}\n", entry("a1", "x")));
        assert!(matches!(
            copy(dir.path(), &path, Some("a9")),
            Err(ExportError::Changed)
        ));
    }

    #[test]
    fn another_sessions_journal_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let other = HEADER.replace("pi-session", "other-session");
        let path = journal(dir.path(), &format!("{other}\n{}\n", entry("a1", "x")));
        assert!(matches!(
            copy(dir.path(), &path, None),
            Err(ExportError::Gone)
        ));
    }

    #[test]
    fn a_missing_or_empty_journal_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        assert!(matches!(
            copy(dir.path(), &dir.path().join("absent.jsonl"), None),
            Err(ExportError::Gone)
        ));
        let path = journal(dir.path(), &HEADER[..20]);
        assert!(matches!(
            copy(dir.path(), &path, None),
            Err(ExportError::Gone)
        ));
    }
}
