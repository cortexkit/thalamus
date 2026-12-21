use super::*;
use crate::antigravity::{descriptor, history};
use crate::runner::store::harness_content::HarnessContent;
use std::sync::Arc;

const RUNNING: u8 = 2;
const DONE: u8 = 3;
const CLEARED: u8 = 5;

/// A prompt step in the synthetic descriptor's fields.
fn step(status: u8, text: &str) -> Vec<u8> {
    let size = text.len() as u8;
    let mut bytes = vec![0xd8, 1, 14, 0xe0, 1, status, 0xea, 1, size + 2, 0x72, size];
    bytes.extend(text.as_bytes());
    bytes
}

struct Chat {
    dir: tempfile::TempDir,
    agent: Connection,
}

impl Chat {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let file = history::path(&dir.path().join("home"), uuid::Uuid::nil());
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        let agent = Connection::open(&file).unwrap();
        agent
            .execute_batch("CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_payload BLOB)")
            .unwrap();
        Self { dir, agent }
    }

    fn put(&self, idx: i64, status: u8, text: &str) {
        self.agent
            .execute(
                "INSERT OR REPLACE INTO steps VALUES (?1, ?2)",
                rusqlite::params![idx, step(status, text)],
            )
            .unwrap();
    }

    /// Opened again for every use, as after a restart.
    fn journal(&self) -> Journal {
        Journal::new(
            history::path(&self.dir.path().join("home"), uuid::Uuid::nil()),
            Arc::new(descriptor::synthetic_decoder()),
        )
    }

    fn texts(&self) -> Vec<String> {
        let rows = self.journal().page(-1).unwrap();
        let ids: Vec<_> = rows.iter().map(|(idx, _)| history::mid(*idx)).collect();
        let ids: Vec<_> = ids.iter().map(String::as_str).collect();
        let points = self.journal().messages(&ids).unwrap();
        rows.iter()
            .map(|(idx, row)| {
                assert_eq!(row, &points[&history::mid(*idx)]);
                assert_eq!(row, &self.journal().point(*idx).unwrap().unwrap());
                row["parts"][0]["text"].as_str().unwrap_or("").to_owned()
            })
            .collect()
    }
}

#[test]
fn emptied_steps_read_as_they_were_saved() {
    let chat = Chat::new();
    for (idx, text) in ["first", "second", "third"].into_iter().enumerate() {
        chat.put(idx as i64, DONE, text);
    }
    let before = chat.journal().page(-1).unwrap();
    assert_eq!(chat.journal().keep().unwrap(), 2);
    let copy = chat
        .dir
        .path()
        .join(format!("kept-steps-{}.db", uuid::Uuid::nil()));
    assert!(copy.is_file(), "the copy is not in the session's folder");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(copy.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
    chat.put(0, CLEARED, "");
    chat.put(1, CLEARED, "");
    assert_eq!(chat.journal().page(-1).unwrap(), before);
    assert_eq!(chat.texts(), ["first", "second", "third"]);

    // Saving again after steps were emptied must not replace the originals.
    chat.put(3, DONE, "fourth");
    assert_eq!(chat.journal().keep().unwrap(), 3);
    chat.put(2, CLEARED, "");
    chat.put(3, CLEARED, "");
    assert_eq!(chat.texts(), ["first", "second", "third", "fourth"]);
}

#[test]
fn a_step_emptied_before_it_was_saved_stays_a_placeholder() {
    let chat = Chat::new();
    chat.put(0, CLEARED, "");
    chat.put(1, DONE, "second");
    assert_eq!(chat.journal().keep().unwrap(), 1);
    chat.put(1, CLEARED, "");
    assert_eq!(chat.texts(), ["", "second"]);
    let row = chat.journal().point(0).unwrap().unwrap();
    assert_eq!(row["status"], STEP_CLEARED);
}

#[test]
fn saving_stops_at_an_unfinished_or_missing_step() {
    let chat = Chat::new();
    assert_eq!(chat.journal().keep().unwrap(), -1);
    chat.put(0, DONE, "first");
    chat.put(1, RUNNING, "sec");
    chat.put(2, DONE, "third");
    assert_eq!(chat.journal().keep().unwrap(), 0);
    chat.put(1, DONE, "second");
    assert_eq!(chat.journal().keep().unwrap(), 2);
    chat.put(4, DONE, "fifth");
    assert_eq!(chat.journal().keep().unwrap(), 2);
    for idx in 0..3 {
        chat.put(idx, CLEARED, "");
    }
    assert_eq!(chat.texts()[..3], ["first", "second", "third"]);
}

#[test]
fn a_rewritten_end_replaces_the_saved_steps() {
    let chat = Chat::new();
    for idx in 0..5 {
        chat.put(idx, DONE, &format!("old {idx}"));
    }
    assert_eq!(chat.journal().keep().unwrap(), 4);
    // An undo to step 2, then a different and shorter continuation.
    chat.agent
        .execute("DELETE FROM steps WHERE idx>=2", [])
        .unwrap();
    chat.put(2, DONE, "new 2");
    assert_eq!(chat.journal().keep().unwrap(), 2);
    chat.put(3, DONE, "new 3");
    assert_eq!(chat.journal().keep().unwrap(), 3);
    for idx in 0..4 {
        chat.put(idx, CLEARED, "");
    }
    assert_eq!(chat.texts(), ["old 0", "old 1", "new 2", "new 3"]);
}

#[test]
fn a_damaged_copy_is_an_error_not_a_placeholder() {
    let chat = Chat::new();
    chat.put(0, DONE, "first");
    assert_eq!(chat.journal().keep().unwrap(), 0);
    chat.put(0, CLEARED, "");
    std::fs::write(file(&chat.journal().file), b"not a database at all").unwrap();
    assert!(chat.journal().point(0).is_err());
    assert!(chat.journal().messages(&["step-0"]).is_err());
    assert!(chat.journal().keep().is_err());
}
