use crate::runner::store::harness_content::pi_reader;
use crate::runner::store::harness_content::*;
use serde_json::json;
use serde_json::Value;
use std::io::Write;

/// A Pi session's entries come back from its journal as the contract serves them:
/// unedited entries exactly as stored, an edited one under the active path's last edit.
#[test]
fn pi_entries_are_read_from_the_journal_under_their_last_edit() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("session.jsonl");
    let user = json!({"type":"message","id":"u","parentId":null,"timestamp":"2026-10-31T10:00:00.000Z",
        "message":{"role":"user","content":[{"type":"text","text":"hello"}]}});
    let reply = json!({"type":"message","id":"a","parentId":"u","timestamp":"2026-10-31T10:00:01.000Z",
        "message":{"role":"assistant","content":[{"type":"text","text":"hi"}],"stopReason":"stop"}});
    let edit = json!({"type":"context_edit","id":"e","parentId":"a","targetId":"u",
        "replacement":{"content":[{"type":"text","text":"edited"}]}});
    let mut out = std::fs::File::create(&file).unwrap();
    for line in [
        json!({"type":"session","version":3,"id":"pi-1","cwd":"/p"}),
        user.clone(),
        reply.clone(),
        edit,
    ] {
        writeln!(out, "{line}").unwrap();
    }
    let locator = ContentLocator::Pi {
        file,
        session: "pi-1".into(),
    };
    let reader = ContentSources::new(crate::runner_assembly::adapters())
        .reader("ref", &locator, 0, false)
        .unwrap();
    assert_eq!(reader.profile(), "pi");
    let found = reader.messages(&["u", "a", "absent"]).unwrap();
    assert_eq!(found["a"], reply, "an unedited entry is served as stored");
    let mut edited = user;
    edited["message"]["content"] = json!([{"type":"text","text":"edited"}]);
    assert_eq!(found["u"], edited);
    assert!(!found.contains_key("absent"));
}

#[test]
fn a_pi_window_from_kept_rows_is_the_window_read_afresh() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = Journal {
        file: dir.path().join("session.jsonl"),
        lines: vec![header(3)],
    };
    journal.write();
    let mut leaf = journal.turns(0, 60, "root".into());
    // The first entry has no parent.
    journal.lines[1]["parentId"] = Value::Null;
    journal.write();
    let file = journal.file.clone();
    let kept = pi_reader(crate::runner_assembly::adapters(), &file, SESSION);
    let mut previous: Vec<Row> = Vec::new();
    // The window after `cut` from the reader that keeps its rows, checked against a
    // fresh reader's. Answers how many rows the kept read handed back as the same
    // shared rows the read before it did.
    let mut check = |cut: &str, label: &str| -> usize {
        let rows = kept
            .read_within(Some(cut), KEPT_WINDOWS_HEAP_BYTES)
            .unwrap()
            .unwrap_or_else(|| panic!("{label}: the cut is off the path"));
        let fresh = pi_reader(crate::runner_assembly::adapters(), &file, SESSION)
            .read_within(Some(cut), KEPT_WINDOWS_HEAP_BYTES)
            .unwrap()
            .unwrap();
        assert_eq!(bytes(&rows), bytes(&fresh), "{label}: the windows differ");
        let shared = rows
            .iter()
            .filter(|row| previous.iter().any(|before| Row::ptr_eq(before, row)))
            .count();
        previous = rows;
        shared
    };
    assert_eq!(check("e10", "the first read"), 0);
    // New entries: everything read before is handed back as it was.
    leaf = journal.turns(60, 8, leaf);
    assert_eq!(
        check("e10", "appended"),
        49,
        "rows read before were served again"
    );
    // Pi edits an entry inside the window, then removes another: only they change.
    journal.append(vec![edit("x1", &leaf, "e20", Some("edited"))]);
    assert_eq!(check("e10", "an entry edited"), 56);
    journal.append(vec![edit("x2", "x1", "e22", None)]);
    assert_eq!(check("e10", "an entry removed"), 57);
    // The provider's cut moves on.
    assert_eq!(check("e30", "a later cut"), 39);
    // A fork: the next entry continues from an earlier one, and Pi goes on there.
    journal.append(vec![entry(100, Some("e40"), "forked")]);
    journal.turns(101, 3, "e100".into());
    assert_eq!(check("e30", "a fork"), 0, "rows were kept across a fork");
    // Pi rewrites the file shorter, an entry inside the window with other text: the
    // entry starts where it did, so only a copy dropped with the file can tell.
    journal.lines.truncate(46);
    journal.lines[36] = entry(35, Some("e34"), "y");
    journal.write();
    assert_eq!(
        check("e30", "a shortened file"),
        0,
        "rows were kept across a shorter file"
    );
    // Pi writes the file anew under a header of a later version.
    journal.lines[0] = header(4);
    journal.lines[37] = entry(36, Some("e35"), "z");
    journal
        .lines
        .extend((45..51).map(|n| entry(n, Some(&format!("e{}", n - 1)), "x")));
    journal.write();
    assert_eq!(
        check("e30", "a replaced file"),
        0,
        "rows were kept across a new file"
    );
    assert!(check("e30", "read again") > 0);
    // The budget can't hold the rows: they are dropped, and served afresh next time.
    kept.read_within(Some("e30"), 0).unwrap();
    assert_eq!(check("e30", "after the budget dropped them"), 0);
    // Another reader's read pushes this one's rows out, the one read longest ago.
    let other = pi_reader(crate::runner_assembly::adapters(), &file, SESSION);
    let heap = kept.journal.lock().unwrap().served_heap();
    assert!(heap > 0);
    other.read_within(Some("e40"), heap).unwrap();
    assert_eq!(kept.journal.lock().unwrap().served_heap(), 0);
    assert_eq!(check("e30", "after another reader's read"), 0);
}

/// The rows kept for an idle chat go once none was read for the time given.
#[tokio::test(start_paused = true)]
async fn an_idle_pi_chats_rows_are_let_go() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = Journal {
        file: dir.path().join("session.jsonl"),
        lines: vec![header(3)],
    };
    journal.write();
    journal.turns(0, 20, "root".into());
    journal.lines[1]["parentId"] = Value::Null;
    journal.write();
    let reader = pi_reader(crate::runner_assembly::adapters(), &journal.file, SESSION);
    let minutes = |minutes: u64| std::time::Duration::from_secs(60 * minutes);
    let kept = || reader.journal.lock().unwrap().served_heap();
    let first = reader.transcript_after(Some("e10")).unwrap().unwrap();
    tokio::time::advance(minutes(9)).await;
    reader.let_go(minutes(10));
    assert!(kept() > 0);
    tokio::time::advance(minutes(1)).await;
    reader.let_go(minutes(10));
    assert_eq!(kept(), 0);
    let again = reader.transcript_after(Some("e10")).unwrap().unwrap();
    assert_eq!(bytes(&again), bytes(&first));
}

const SESSION: &str = "pi-kept";

/// The journal's header, `version` as Pi writes it.
fn header(version: u64) -> Value {
    json!({"type": "session", "version": version, "id": SESSION,
        "timestamp": "2026-11-06T10:00:00.000Z", "cwd": "/project"})
}

/// Entry `n` of a turn of four (a prompt, a tool call, its result and a reply) after
/// `parent`, with `text` in it; every tenth is a model change, an entry Pi keeps for
/// itself.
fn entry(n: usize, parent: Option<&str>, text: &str) -> Value {
    let id = format!("e{n}");
    let at = format!("2026-11-06T10:{:02}:{:02}.000Z", n / 60 % 60, n % 60);
    if n % 10 == 9 {
        return json!({"type": "model_change", "id": id, "parentId": parent, "timestamp": at,
            "provider": "test", "modelId": format!("model-{n}")});
    }
    let message = match n % 4 {
        0 => json!({"role": "user", "content": format!("prompt {n} {text}"), "timestamp": 1}),
        1 => {
            json!({"role": "assistant", "content": [{"type": "toolCall", "id": format!("call{n}"),
            "name": "read", "arguments": {"path": format!("f{n}")}}], "stopReason": "toolUse",
            "provider": "test", "model": "pi-model", "timestamp": 2,
            "usage": {"input": 10, "output": 5, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 15}})
        }
        2 => {
            json!({"role": "toolResult", "toolCallId": format!("call{}", n - 1), "toolName": "read",
            "content": [{"type": "text", "text": format!("result {n} {text}")}], "isError": false,
            "timestamp": 3})
        }
        _ => {
            json!({"role": "assistant", "content": [{"type": "text", "text": format!("reply {n} {text}")}],
            "stopReason": "stop", "provider": "test", "model": "pi-model", "timestamp": 4,
            "usage": {"input": 10, "output": 5, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 15}})
        }
    };
    json!({"type": "message", "id": id, "parentId": parent, "timestamp": at, "message": message})
}

/// An edit of entry `target` after `parent`: its content replaced, or removed.
fn edit(id: &str, parent: &str, target: &str, replacement: Option<&str>) -> Value {
    json!({"type": "context_edit", "id": id, "parentId": parent, "targetId": target,
        "timestamp": "2026-11-06T11:00:00.000Z",
        "replacement": replacement.map(|text| json!({"content": [{"type": "text", "text": text}]}))})
}

/// The journal: its lines, written whole or appended.
struct Journal {
    file: std::path::PathBuf,
    lines: Vec<Value>,
}

impl Journal {
    fn write(&self) {
        let mut out = std::fs::File::create(&self.file).unwrap();
        for line in &self.lines {
            writeln!(out, "{line}").unwrap();
        }
    }

    fn append(&mut self, lines: Vec<Value>) {
        let mut out = std::fs::OpenOptions::new()
            .append(true)
            .open(&self.file)
            .unwrap();
        for line in lines {
            writeln!(out, "{line}").unwrap();
            self.lines.push(line);
        }
    }

    /// Append `count` entries from `from` on, after `parent`; answers the newest id.
    fn turns(&mut self, from: usize, count: usize, mut parent: String) -> String {
        let mut lines = Vec::new();
        for n in from..from + count {
            lines.push(entry(n, Some(&parent), "x"));
            parent = format!("e{n}");
        }
        self.append(lines);
        parent
    }
}

/// Each row's JSON.
fn bytes(rows: &[Row]) -> Vec<String> {
    rows.iter().map(|row| row.to_string()).collect()
}

/// A chat's start must not read its host's history. The guard that tests hold over a start
/// refuses the read that follows an attach as well, but doesn't blame the start for it.
#[tokio::test]
async fn the_history_guard_does_not_count_a_read_that_catches_up() {
    let _guard = HistoryReadGuard::arm("catches-up");
    let read = catching_up(async { check_history_read("catches-up") }).await;
    assert!(read.is_err());
}

#[tokio::test]
#[should_panic(expected = "host history reads during admission: admission-reads")]
async fn the_history_guard_counts_a_read_of_the_admission() {
    let _guard = HistoryReadGuard::arm("admission-reads");
    let _ = check_history_read("admission-reads");
}
