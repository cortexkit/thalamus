use super::*;
use serde_json::json;
use std::io::Write;

const SESSION: &str = "pi-session";

fn header() -> Value {
    json!({"type": "session", "version": 3, "id": SESSION, "cwd": "/project"})
}

fn message(id: &str, parent: Option<&str>, text: &str) -> Value {
    json!({"type": "message", "id": id, "parentId": parent, "timestamp": "2026-10-31T10:00:00.000Z",
        "message": {"role": "user", "content": text}})
}

fn edit(id: &str, parent: &str, target: &str, replacement: Value) -> Value {
    json!({"type": "context_edit", "id": id, "parentId": parent, "targetId": target, "replacement": replacement})
}

fn write(path: &Path, lines: &[Value]) {
    let mut file = File::create(path).unwrap();
    for line in lines {
        writeln!(file, "{line}").unwrap();
    }
}

fn append(path: &Path, lines: &[Value]) {
    let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    for line in lines {
        writeln!(file, "{line}").unwrap();
    }
}

#[test]
fn reads_active_path_entries_with_their_last_edit_and_never_an_abandoned_branch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let a = message("a", None, "one");
    let b = message("b", Some("a"), "two");
    // An abandoned branch from `a`, with an edit of `a` that the active path never saw.
    let x = message("x", Some("a"), "abandoned");
    let x_edit = edit("xe", "x", "a", json!({"content": "abandoned edit"}));
    let first = edit("e1", "b", "a", json!({"content": "first"}));
    let last = edit("e2", "e1", "a", json!({"content": "last"}));
    let c = message("c", Some("e2"), "three");
    write(
        &path,
        &[
            header(),
            a.clone(),
            x.clone(),
            x_edit,
            b.clone(),
            first,
            last.clone(),
            c.clone(),
        ],
    );
    let mut journal = Journal::new(&path, SESSION);
    let found = journal.entries(&["a", "b", "c", "x", "missing"]).unwrap();
    assert_eq!(
        found["a"],
        Found {
            entry: a,
            last_edit: Some(last)
        }
    );
    assert_eq!(
        found["b"],
        Found {
            entry: b,
            last_edit: None
        }
    );
    assert_eq!(
        found["c"],
        Found {
            entry: c,
            last_edit: None
        }
    );
    assert!(
        !found.contains_key("x"),
        "an abandoned branch's entry was served"
    );
    assert!(!found.contains_key("missing"));
}

#[test]
fn appends_extend_the_path_and_a_branch_switch_rebuilds_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let a = message("a", None, "one");
    let b = message("b", Some("a"), "two");
    write(&path, &[header(), a.clone(), b.clone()]);
    let mut journal = Journal::new(&path, SESSION);
    assert_eq!(journal.entries(&["b"]).unwrap()["b"].entry, b);
    let c = message("c", Some("b"), "three");
    append(&path, std::slice::from_ref(&c));
    assert_eq!(journal.entries(&["c"]).unwrap()["c"].entry, c);
    // Pi moves to a branch from `a`: `b` and `c` leave the active path.
    let d = message("d", Some("a"), "branch");
    append(&path, std::slice::from_ref(&d));
    let found = journal.entries(&["a", "b", "c", "d"]).unwrap();
    assert_eq!(
        found.keys().map(String::as_str).collect::<HashSet<_>>(),
        HashSet::from(["a", "d"])
    );
}

#[test]
fn a_rewritten_journal_is_read_from_its_new_offsets() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let a = message("a", None, "one");
    let b = message("b", Some("a"), "two");
    write(&path, &[header(), a.clone(), b.clone()]);
    let mut journal = Journal::new(&path, SESSION);
    assert_eq!(journal.entries(&["a", "b"]).unwrap().len(), 2);
    // A migration rewrites every line with a new header and padding, so offsets move.
    let mut migrated = header();
    migrated["version"] = json!(4);
    let mut a2 = a.clone();
    a2["note"] = json!("x".repeat(100));
    write(&path, &[migrated, a2.clone(), b.clone()]);
    let found = journal.entries(&["a", "b"]).unwrap();
    assert_eq!(found["a"].entry, a2);
    assert_eq!(found["b"].entry, b);
}

#[test]
fn a_torn_last_line_is_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let a = message("a", None, "one");
    write(&path, &[header(), a.clone()]);
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    write!(file, "{}", message("b", Some("a"), "torn")).unwrap();
    let mut journal = Journal::new(&path, SESSION);
    let found = journal.entries(&["a", "b"]).unwrap();
    assert_eq!(found["a"].entry, a);
    assert!(!found.contains_key("b"));
}

#[test]
fn another_sessions_file_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    write(&path, &[header(), message("a", None, "one")]);
    let mut journal = Journal::new(&path, "other-session");
    assert!(matches!(journal.entries(&["a"]), Err(Error::Invalid(_))));
}

/// Reading entries near the leaf reads about a block, not the journal, however long it is.
#[test]
fn reads_near_the_leaf_never_read_older_history() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let mut lines = vec![header()];
    let mut parent: Option<String> = None;
    for index in 0..20_000 {
        let id = format!("m{index}");
        lines.push(message(&id, parent.as_deref(), &"text ".repeat(20)));
        parent = Some(id);
    }
    write(&path, &lines);
    let size = std::fs::metadata(&path).unwrap().len();
    let mut journal = Journal::new(&path, SESSION);
    let found = journal.entries(&["m19999", "m19990"]).unwrap();
    assert_eq!(found.len(), 2);
    assert!(
        journal.bytes_read() < 4 * BLOCK_BYTES as u64,
        "read {} of {size} bytes for two entries near the leaf",
        journal.bytes_read()
    );
    // A walk back to the oldest entry reads each byte about once, not once per step.
    let before = journal.bytes_read();
    assert!(journal.entries(&["m0"]).unwrap().contains_key("m0"));
    assert!(
        journal.bytes_read() - before < 3 * size,
        "walking back read {} bytes of a {size}-byte journal",
        journal.bytes_read() - before
    );
}

/// The whole active path comes back oldest first, control entries included and an
/// abandoned branch left out. A window reads only the lines after its start, and a
/// later read after Pi appended reads only the new one, never the whole journal.
#[test]
fn the_path_reads_in_order_and_a_window_reads_only_its_lines() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let long = "x".repeat(2_000);
    let mut lines = vec![
        header(),
        message("a", None, "one"),
        message("x", Some("a"), "abandoned"),
    ];
    let mut parent = "a".to_owned();
    for n in 0..300 {
        let id = format!("m{n}");
        lines.push(message(&id, Some(&parent), &long));
        parent = id;
    }
    lines.push(json!({"type": "compaction", "id": "c", "parentId": parent,
        "summary": "s", "firstKeptEntryId": "m299", "tokensBefore": 1}));
    lines.push(message("d", Some("c"), "three"));
    write(&path, &lines);
    let total = std::fs::metadata(&path).unwrap().len();
    let ids = |found: &[Found]| -> Vec<String> {
        found
            .iter()
            .map(|f| f.entry["id"].as_str().unwrap().to_owned())
            .collect()
    };
    let first = ids(&Journal::new(&path, SESSION).path().unwrap());
    assert_eq!(first.len(), 303);
    assert_eq!(&first[..2], ["a", "m0"], "the abandoned branch is left out");
    assert_eq!(
        &first[first.len() - 2..],
        ["c", "d"],
        "control entries stay in place"
    );

    let mut journal = Journal::new(&path, SESSION);
    let window = ids(&journal.path_after(Some("m290")).unwrap().unwrap());
    assert_eq!(window.first().map(String::as_str), Some("m291"));
    assert_eq!(&window[window.len() - 2..], ["c", "d"]);
    let read = journal.bytes_read();
    assert!(
        read < total / 2,
        "the first window read read {read} of {total} bytes"
    );
    append(&path, &[message("e", Some("d"), "four")]);
    let again = ids(&journal.path_after(Some("m290")).unwrap().unwrap());
    assert_eq!(again.last().map(String::as_str), Some("e"));
    assert_eq!(again.len(), window.len() + 1);
    let more = journal.bytes_read() - read;
    assert!(
        more < total / 2,
        "a read after one append read {more} of the journal's {total} bytes"
    );
    assert!(
        journal.path_after(Some("x")).unwrap().is_none(),
        "an entry off the active path starts no window"
    );
}

/// Pi writes a session's file only once its first reply ends: before then the path is
/// empty, not an error.
#[test]
fn a_session_pi_has_not_written_yet_has_an_empty_path() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = Journal::new(&dir.path().join("session.jsonl"), SESSION);
    assert!(journal.path().unwrap().is_empty());
}
