use super::*;
use crate::antigravity::{descriptor, history};
use crate::runner::store::harness_content::HarnessContent;
use std::sync::Arc;

const RUNNING: u8 = 2;
const DONE: u8 = 3;
const CLEARED: u8 = 5;

const CANCELED: u8 = 6;
const FAILED: u8 = 7;
const STREAMING: u8 = 8;
const PROMPT: u8 = 14;
const MODEL: u8 = 15;
const ERROR: u8 = 17;
const CHECKPOINT: u8 = 23;
const NOTICE: u8 = 101;
const TOOL: u8 = 132;

/// A prompt step in the synthetic descriptor's fields.
fn step(status: u8, text: &str) -> Vec<u8> {
    typed(PROMPT, status, text)
}

/// A step of type `kind`. Only a prompt's text is read back.
fn typed(kind: u8, status: u8, text: &str) -> Vec<u8> {
    let kind = if kind < 128 {
        vec![kind]
    } else {
        vec![kind, 1]
    };
    let size = text.len() as u8;
    [
        [0xd8, 1].as_slice(),
        &kind,
        &[0xe0, 1, status, 0xea, 1, size + 2, 0x72, size],
        text.as_bytes(),
    ]
    .concat()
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
        self.put_typed(idx, PROMPT, status, text);
    }

    fn put_typed(&self, idx: i64, kind: u8, status: u8, text: &str) {
        self.agent
            .execute(
                "INSERT OR REPLACE INTO steps VALUES (?1, ?2)",
                rusqlite::params![idx, typed(kind, status, text)],
            )
            .unwrap();
    }

    /// The journal of a session whose record names `ids`.
    fn leaving_out(&self, ids: &[&str]) -> Journal {
        let ids: std::collections::BTreeSet<String> =
            ids.iter().map(|id| (*id).to_owned()).collect();
        self.journal()
            .leaving_out(Arc::new(move || Ok(ids.clone())))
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

fn places(rows: &[(i64, serde_json::Value)]) -> Vec<i64> {
    rows.iter().map(|(idx, _)| *idx).collect()
}

/// A turn cut twice, once in a reply, and a person who typed a trigger's words.
fn cut_chat() -> Chat {
    let chat = Chat::new();
    chat.put(0, DONE, "go");
    chat.put_typed(1, MODEL, DONE, "");
    chat.put_typed(2, TOOL, DONE, "");
    chat.put_typed(3, MODEL, CANCELED, "");
    chat.put(4, DONE, "thalamus-resume:msg_a");
    chat.put_typed(5, NOTICE, DONE, "");
    chat.put(6, DONE, "thalamus-resume:msg_b");
    chat.put_typed(7, NOTICE, DONE, "");
    chat.put_typed(8, MODEL, DONE, "");
    chat.put(9, DONE, "thalamus-resume:msg_typed");
    chat.put_typed(10, NOTICE, DONE, "");
    chat.put_typed(11, MODEL, CANCELED, "");
    chat
}

const LEFT: [&str; 3] = ["msg_a", "msg_b", "step-3@null"];

#[test]
fn no_read_shows_what_a_restart_left_behind() {
    let chat = cut_chat();
    let journal = chat.leaving_out(&LEFT);
    let shown = [0, 1, 2, 8, 9, 10, 11];
    assert_eq!(places(&journal.page(-1).unwrap()), shown);
    assert_eq!(places(&journal.page(2).unwrap()), shown[3..]);
    assert_eq!(places(&journal.newest(3).unwrap()), [9, 10, 11]);
    assert_eq!(places(&journal.newest(5).unwrap()), [2, 8, 9, 10, 11]);
    assert_eq!(places(&journal.before(9, -1).unwrap()), [8, 2, 1, 0]);
    assert_eq!(places(&journal.before(9, 1).unwrap()), [8, 2]);
    let ids: Vec<_> = (0..12).map(history::mid).collect();
    let ids: Vec<_> = ids.iter().map(String::as_str).collect();
    let points = journal.messages(&ids).unwrap();
    for idx in 0..12 {
        let seen = shown.contains(&idx);
        assert_eq!(journal.point(idx).unwrap().is_some(), seen, "{idx}");
        assert_eq!(points.contains_key(&history::mid(idx)), seen, "{idx}");
    }
    let rows = journal.transcript_after(None).unwrap().unwrap();
    assert_eq!(rows.len(), shown.len());
    let after = journal.transcript_after(Some("step-2")).unwrap().unwrap();
    assert_eq!(after[0]["id"], "step-8");
    // Without a record of them, every step is a message like any other.
    assert_eq!(chat.journal().page(-1).unwrap().len(), 12);
    assert_eq!(chat.leaving_out(&["msg_c"]).page(-1).unwrap().len(), 12);
}

/// What the agent emptied reads as it was saved, so a trigger stays out.
#[test]
fn an_emptied_trigger_stays_left_out() {
    let chat = cut_chat();
    assert_eq!(chat.leaving_out(&LEFT).keep().unwrap(), 11);
    for idx in 0..9 {
        chat.put(idx, CLEARED, "");
    }
    let shown = chat.leaving_out(&LEFT).page(-1).unwrap();
    assert_eq!(places(&shown), [0, 1, 2, 8, 9, 10, 11]);
}

/// A page is full or the last one, however many of its steps are left out: its readers stop
/// at the first page that isn't full.
#[test]
fn a_page_is_filled_past_what_is_left_out() {
    let chat = Chat::new();
    let page = history::PAGE as i64;
    let mut ids = Vec::new();
    let mut idx = 0;
    // The notice of the last trigger of the first page starts the second.
    while idx < 2 * page {
        if (page - 7..page).contains(&idx) && (page - idx) % 2 == 1 {
            ids.push(format!("msg_{idx}"));
            chat.put(idx, DONE, &format!("thalamus-resume:msg_{idx}"));
            chat.put_typed(idx + 1, NOTICE, DONE, "");
            idx += 2;
        } else {
            chat.put(idx, DONE, "words");
            idx += 1;
        }
    }
    let ids: Vec<_> = ids.iter().map(String::as_str).collect();
    assert_eq!(ids.len(), 4);
    let journal = chat.leaving_out(&ids);
    let first = journal.page(-1).unwrap();
    assert_eq!(first.len(), history::PAGE);
    assert_eq!(journal.newest(history::PAGE).unwrap().len(), history::PAGE);
    assert_eq!(journal.before(2 * page, -1).unwrap().len(), history::PAGE);
    let rows = journal.transcript_after(None).unwrap().unwrap();
    assert_eq!(rows.len() as i64, 2 * page - 8);
    assert!(rows.iter().all(|row| row["parts"][0]["text"] == "words"));
}

/// Where a cut turn stands: what its cut model request left behind, and the newest step
/// the model was sent.
#[test]
fn a_cut_turn_is_read_from_its_newest_steps() {
    let chat = cut_chat();
    let journal = chat.leaving_out(&["msg_a", "msg_b"]);
    assert_eq!(
        journal.cut_attempt().unwrap(),
        [(11, "step-11@null".to_owned())]
    );

    let chat = Chat::new();
    chat.put(0, DONE, "go");
    chat.put_typed(1, MODEL, DONE, "");
    chat.put_typed(2, TOOL, DONE, "");
    assert!(chat.journal().cut_attempt().unwrap().is_empty());
    // The agent's checkpoint and a trigger after it hide no finished result.
    chat.put_typed(3, CHECKPOINT, DONE, "");
    chat.put(4, DONE, "thalamus-resume:msg_a");
    chat.put_typed(5, NOTICE, DONE, "");
    let journal = chat.leaving_out(&["msg_a"]);
    assert_eq!(journal.newest_sent().unwrap().unwrap().0, 2);
    chat.put_typed(6, MODEL, STREAMING, "");
    let left = |journal: &Journal| -> Vec<i64> {
        let left = journal.cut_attempt().unwrap();
        left.into_iter().map(|(idx, _)| idx).collect()
    };
    assert_eq!(left(&journal), [6]);
    // The agent's connection broke before the agent went: it reports a failed request.
    chat.put_typed(6, MODEL, FAILED, "");
    chat.put_typed(7, ERROR, DONE, "");
    assert_eq!(left(&journal), [7, 6]);
    let journal = chat.leaving_out(&["msg_a", "step-6@null", "step-7@null"]);
    assert!(left(&journal).is_empty());
    assert_eq!(places(&journal.page(-1).unwrap()), [0, 1, 2, 3]);
    // A failed request that the agent got over is history.
    chat.put_typed(8, MODEL, DONE, "");
    assert!(left(&chat.leaving_out(&["msg_a"])).is_empty());
    assert!(journal.all_left_out_between(3, 6).unwrap());
    assert!(!journal.all_left_out_between(2, 6).unwrap());
    chat.agent
        .execute("DELETE FROM steps WHERE idx=4", [])
        .unwrap();
    assert!(!journal.all_left_out_between(3, 6).unwrap());
}

/// Of the replies the agent never sends again, the ones it threw away by itself are never
/// shown. One a stop ended is shown, unless a restart was what ended it.
#[test]
fn only_a_reply_the_agent_threw_away_by_itself_is_never_shown() {
    let chat = Chat::new();
    chat.put(0, DONE, "go");
    for (idx, status) in [(1, DONE), (2, 4), (3, CANCELED), (4, FAILED), (5, 12)] {
        chat.put_typed(idx, MODEL, status, "");
    }
    chat.put_typed(6, ERROR, DONE, "");
    let rows = chat.journal().page(-1).unwrap();
    let discarded: Vec<_> = rows
        .iter()
        .filter(|(_, body)| history::discarded(body))
        .collect();
    assert_eq!(
        discarded.iter().map(|(idx, _)| *idx).collect::<Vec<_>>(),
        [2, 4, 5]
    );
    let keys: Vec<_> = discarded
        .iter()
        .map(|(_, body)| history::left_out_key(body).unwrap())
        .collect();
    let keys: Vec<_> = keys.iter().map(String::as_str).collect();
    let journal = chat.leaving_out(&keys);
    assert_eq!(places(&journal.page(-1).unwrap()), [0, 1, 3, 6]);
    // A reply with a call stays: a tool step can name the call.
    let with_call = |part: serde_json::Value| {
        history::discarded(&serde_json::json!({"kind":"model","status":FAILED,"parts":[part]}))
    };
    assert!(with_call(serde_json::json!({"text":"x"})));
    assert!(!with_call(serde_json::json!({"functionCall":{"id":"c"}})));
}

/// The runner's reader is told anew what to leave out before each use.
#[test]
fn the_runners_reader_leaves_out_what_it_was_last_told() {
    let chat = cut_chat();
    let reader = history::Reader::new(chat.journal());
    assert!(reader.leaves_out());
    let count = || reader.transcript_after(None).unwrap().unwrap().len();
    assert_eq!(count(), 12);
    reader.leave_out(LEFT.iter().map(|id| (*id).to_owned()).collect());
    assert_eq!(count(), 7);
    assert!(reader.messages(&["step-4"]).unwrap().is_empty());
}
