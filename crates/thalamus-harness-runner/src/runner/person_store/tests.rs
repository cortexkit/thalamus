use super::*;
use rusqlite::Connection;
use std::cell::Cell;

const DDL: &str = "
CREATE TABLE session_v2(id TEXT PRIMARY KEY, directory TEXT NOT NULL, parent_id TEXT,
                        fork_session_id TEXT, fork_boundary TEXT, revert TEXT, version TEXT NOT NULL);
CREATE TABLE session_message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                             seq INTEGER NOT NULL, time_created INTEGER DEFAULT 1,
                             time_updated INTEGER DEFAULT 1, data TEXT NOT NULL);
CREATE UNIQUE INDEX session_message_session_seq_idx ON session_message(session_id,seq);
CREATE INDEX session_message_session_type_seq_idx ON session_message(session_id,type,seq);
CREATE TABLE session_part(session_id TEXT NOT NULL, message_id TEXT NOT NULL, ordinal INTEGER NOT NULL,
                          type TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY(message_id,ordinal));
CREATE INDEX session_part_session_message_idx ON session_part(session_id,message_id,ordinal);
CREATE TABLE event_sequence(aggregate_id TEXT NOT NULL PRIMARY KEY, seq INTEGER NOT NULL);
CREATE TABLE blob(hash TEXT PRIMARY KEY, data BLOB NOT NULL);
CREATE TABLE blob_v2(id TEXT PRIMARY KEY,hash TEXT NOT NULL);
CREATE INDEX blob_v2_hash_idx ON blob_v2(hash);
";

struct Fixture {
    home: tempfile::TempDir,
    writer: Connection,
}

impl Fixture {
    fn new(version: &str) -> Self {
        let home = tempfile::tempdir().unwrap();
        let writer = Connection::open(home.path().join("opencode.db")).unwrap();
        writer.execute_batch(DDL).unwrap();
        if version == "2.7.0" {
            writer.execute_batch("CREATE TABLE tool_blob(hash TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE tool_state(session_id TEXT NOT NULL, model TEXT NOT NULL, baseline TEXT NOT NULL,
                                        changes TEXT NOT NULL, PRIMARY KEY(session_id, model));").unwrap();
        }
        writer
            .execute(
                "INSERT INTO session_v2 VALUES ('chat','/place',NULL,NULL,NULL,NULL,?1)",
                [version],
            )
            .unwrap();
        writer
            .execute("INSERT INTO event_sequence VALUES ('chat',100)", [])
            .unwrap();
        Self { home, writer }
    }

    fn path(&self) -> PathBuf {
        self.home.path().join("opencode.db")
    }

    fn store(&self) -> OpenCodeStore {
        OpenCodeStore::open(&self.path()).unwrap_or_else(|e| panic!("{e}"))
    }

    fn message(&self, id: &str, kind: &str, seq: i64, data: &str) {
        self.writer.execute("INSERT INTO session_message(id,session_id,type,seq,data) VALUES (?1,'chat',?2,?3,?4)",
            params![id,kind,seq,data]).unwrap();
    }
}

#[test]
fn stock_layouts_read_known_rows_and_keep_opaque_field_order() {
    for version in ["2.6.7", "2.7.0", "3.4.5-unknown"] {
        let f = Fixture::new(version);
        f.writer
            .execute_batch("ALTER TABLE session_v2 ADD COLUMN future_member TEXT")
            .unwrap();
        let rows = [
            ("agent-switched", r#""agent":"build""#),
            (
                "model-switched",
                r#""model":{"providerID":"probe","id":"small"}"#,
            ),
            (
                "location-switched",
                r#""location":{"directory":"/place","workspaceID":"one"}"#,
            ),
            (
                "user",
                r#""text":"person","files":[{"mime":"text/plain","source":{"type":"inline"},"data":"YQ==","name":"a.txt"}]"#,
            ),
            ("synthetic", r#""text":"summary""#),
            ("system", r#""text":"guidance""#),
            (
                "skill",
                r#""skill":"skl_example","name":"example","text":"help""#,
            ),
            (
                "shell",
                r#""shellID":"shl_example","command":"true","status":"running""#,
            ),
            ("idle", r#""outcome":"succeeded""#),
            (
                "assistant",
                r#""agent":"build","model":{"providerID":"probe","id":"small"},"content":[{"type":"text","text":"inline tail"}]"#,
            ),
            (
                "compaction",
                r#""metadata":{"keepID":"user"},"status":"completed","reason":"manual","summary":"summary""#,
            ),
        ];
        for (index, (kind, data)) in rows.into_iter().enumerate() {
            f.message(
                kind,
                kind,
                index as i64 * 3,
                &format!(r#"{{{data},"time":{{"created":1}}}}"#),
            );
        }
        for (ordinal, kind, data) in [
            (
                14,
                "tool",
                r#"{"type":"tool","id":"fail","name":"read","state":{"status":"error","input":{"z":2,"a":1},"error":{"message":"absent","type":"Error"}},"time":{"created":1}}"#,
            ),
            (
                11,
                "tool",
                r#"{"type":"tool","id":"pass","name":"read","state":{"status":"completed","input":{"z":2,"a":1},"content":[{"type":"text","text":"ok"}]},"time":{"created":1}}"#,
            ),
            (
                5,
                "reasoning",
                r#"{"type":"reasoning","text":"thought","native":{"sig":"SIGNATURE"}}"#,
            ),
            (1, "text", r#"{"type":"text","text":"first"}"#),
        ] {
            f.writer
                .execute(
                    "INSERT INTO session_part VALUES ('chat','assistant',?1,?2,?3)",
                    params![ordinal, kind, data],
                )
                .unwrap();
        }
        let chat = f.store().chat("chat");
        assert_eq!(chat.info().unwrap().unwrap().version, version);
        let found = chat.raw_after(Some("user"), 2).unwrap().unwrap();
        assert_eq!(
            found
                .rows
                .iter()
                .map(|r| (r.id.as_str(), r.seq))
                .collect::<Vec<_>>(),
            [("synthetic", 12), ("system", 15)]
        );
        assert!(found.has_more);
        let assistant = chat.raw_messages(&["assistant"]).unwrap().pop().unwrap();
        assert!(!assistant.finished);
        assert_eq!(
            assistant.json.as_deref().unwrap(),
            concat!(
                r#"{"id":"assistant","time":{"created":1},"type":"assistant","agent":"build","model":{"id":"small","providerID":"probe"},"content":["#,
                r#"{"type":"text","text":"first"},{"type":"reasoning","text":"thought","native":{"sig":"SIGNATURE"}},"#,
                r#"{"type":"tool","id":"pass","name":"read","state":{"status":"completed","input":{"z":2,"a":1},"content":[{"type":"text","text":"ok"}]},"time":{"created":1}},"#,
                r#"{"type":"tool","id":"fail","name":"read","state":{"status":"error","input":{"z":2,"a":1},"error":{"type":"Error","message":"absent"}},"time":{"created":1}},"#,
                r#"{"type":"text","text":"inline tail"}]}"#,
            )
        );
        assert_eq!(chat.transcript().unwrap().len(), rows.len());
        assert_eq!(
            chat.latest_compaction()
                .unwrap()
                .unwrap()
                .keep_id
                .as_deref(),
            Some("user")
        );
        assert_eq!(chat.newest().unwrap().unwrap().id, "compaction");
        assert!(chat.raw_after(Some("not-present"), 1).unwrap().is_none());
    }
}

#[test]
fn a_legacy_compaction_upgrades_recent_text_and_its_inline_media_window() {
    let f = Fixture::new("2.6.7");
    f.message("compact", "compaction", 7, concat!(
        r#"{"time":{"created":1},"status":"completed","reason":"manual","summary":"summary","recent":"tail","metadata":{"z":2,"a":1},"#,
        r#""providerContext":{"messages":[{"role":"user","content":[{"type":"media","mediaType":"image/png","data":"YXo=","z":2,"a":1}]}]}}"#,
    ));
    let chat = f.store().chat("chat");
    assert_eq!(
        chat.newest().unwrap().unwrap().json.unwrap(),
        concat!(
            r#"{"type":"compaction","id":"compact","metadata":{"recent":"tail","z":2,"a":1},"time":{"created":1},"status":"completed","reason":"manual","#,
            r#""native":{"messages":[{"role":"user","content":[{"type":"media","z":2,"a":1,"media":{"source":{"type":"base64","data":"YXo=","mediaType":"image/png"}}}]}]},"summary":"summary"}"#,
        )
    );
}

#[test]
fn staged_undo_keeps_rows_confirmed_undo_removes_the_boundary_and_fork_reports_source() {
    let f = Fixture::new("2.7.0");
    for (seq, mid) in [(0, "first"), (13, "keep"), (40, "cut"), (75, "tail")] {
        f.message(mid, "user", seq, r#"{"text":"t","time":{"created":1}}"#);
    }
    f.writer
        .execute(
            "UPDATE session_v2 SET revert=?1 WHERE id='chat'",
            [r#"{"messageID":"cut"}"#],
        )
        .unwrap();
    f.writer
        .execute(
            "INSERT INTO session_v2 VALUES ('fork','/fork','parent','chat',?1,NULL,'2.7.0')",
            [r#"{"type":"before","messageID":"cut"}"#],
        )
        .unwrap();
    let store = f.store();
    let chat = store.chat("chat");
    assert_eq!(
        chat.info().unwrap().unwrap().staged_undo.as_deref(),
        Some("cut")
    );
    assert_eq!(chat.newest().unwrap().unwrap().id, "tail");
    assert_eq!(
        chat.transcript_after(Some("keep")).unwrap().unwrap().len(),
        2
    );
    let fork = store.chat("fork").info().unwrap().unwrap();
    assert_eq!(fork.parent_id.as_deref(), Some("parent"));
    assert_eq!(fork.directory, Path::new("/fork"));
    assert_eq!(
        fork.fork.unwrap(),
        Fork {
            session_id: "chat".into(),
            boundary: ForkBoundary::Before {
                message_id: "cut".into()
            },
        }
    );
    assert_eq!(
        store
            .missing_chats(&["fork", "gone", "chat", "never"])
            .unwrap(),
        ["gone", "never"]
    );
    f.writer
        .execute_batch(
            "BEGIN; DELETE FROM session_message WHERE session_id='chat' AND seq>=40;
          UPDATE session_v2 SET revert=NULL; UPDATE event_sequence SET seq=101; COMMIT;",
        )
        .unwrap();
    assert_eq!(chat.newest().unwrap().unwrap().id, "keep");
    assert!(chat.info().unwrap().unwrap().staged_undo.is_none());
    assert!(chat.transcript_after(Some("cut")).unwrap().is_none());
    assert!(chat.messages(&["cut", "tail"]).unwrap().is_empty());
}

// Windows doesn't let anybody move a database that a reader has open.
#[cfg(unix)]
#[test]
fn missing_replaced_and_unsupported_stores_are_not_deletions() {
    let f = Fixture::new("2.6.7");
    let path = f.path();
    let store = f.store();
    let Fixture { home, writer } = f;
    drop(writer);
    let other = home.path().join("old.db");
    std::fs::rename(&path, &other).unwrap();
    assert_eq!(
        store.missing_chats(&["chat"]).unwrap_err().code,
        "opencode_database_missing"
    );
    assert_eq!(
        OpenCodeStore::open(&path).err().unwrap().code,
        "opencode_database_missing"
    );
    std::fs::copy(&other, &path).unwrap();
    assert_eq!(
        store.missing_chats(&["chat"]).unwrap_err().code,
        "opencode_database_replaced"
    );
    let writer = Connection::open(&path).unwrap();
    writer
        .execute_batch("ALTER TABLE session_message RENAME COLUMN data TO future_data")
        .unwrap();
    let error = OpenCodeStore::open(&path).err().unwrap();
    assert_eq!(error.code, "opencode_layout_unsupported");
    assert_eq!(error.detail, "missing column session_message.data");
}

#[test]
fn a_personal_missing_chat_page_holds_five_hundred_ids_without_serving_messages() {
    let f = Fixture::new("2.7.0");
    f.message("future", "unknown_kind", 1, r#"{"future":"format"}"#);
    let names = (0..499)
        .map(|id| format!("missing_{id}"))
        .collect::<Vec<_>>();
    let mut ids = names.iter().map(String::as_str).collect::<Vec<_>>();
    ids.insert(100, "chat");
    let store = f.store();
    assert_eq!(store.missing_chats(&ids).unwrap(), names);
    ids.push("overflow");
    assert_eq!(
        store.missing_chats(&ids).unwrap_err().code,
        "opencode_page_too_large"
    );
}

#[test]
fn the_newest_model_is_that_of_a_chat_and_not_of_a_subagent() {
    let f = Fixture::new("2.7.0");
    assert!(f.store().newest_model().is_err(), "an unknown layout");
    f.writer
        .execute_batch(
            "ALTER TABLE session_v2 ADD COLUMN model TEXT;
             ALTER TABLE session_v2 ADD COLUMN time_updated INTEGER NOT NULL DEFAULT 0;",
        )
        .unwrap();
    assert_eq!(f.store().newest_model().unwrap(), None);
    for (id, parent, model, updated) in [
        (
            "old",
            None,
            Some(r#"{"id":"first","providerID":"anthropic"}"#),
            1,
        ),
        (
            "new",
            None,
            Some(r#"{"id":"second","providerID":"openai","variant":"high"}"#),
            2,
        ),
        (
            "sub",
            Some("new"),
            Some(r#"{"id":"small","providerID":"openai"}"#),
            3,
        ),
        ("empty", None, None, 4),
    ] {
        f.writer
            .execute(
                "INSERT INTO session_v2(id,directory,parent_id,version,model,time_updated)
                 VALUES (?1,'/place',?2,'2.7.0',?3,?4)",
                params![id, parent, model, updated],
            )
            .unwrap();
    }
    assert_eq!(
        f.store().newest_model().unwrap(),
        Some(("openai".into(), "second".into()))
    );
}

#[test]
fn an_unknown_message_type_names_its_id_without_poisoning_other_ids() {
    let f = Fixture::new("2.7.0");
    f.message("safe", "user", 1, r#"{"text":"hi","time":{"created":1}}"#);
    f.message("future", "new-type", 4, "{}");
    let chat = f.store().chat("chat");
    let error = chat.raw_messages(&["future"]).unwrap_err();
    assert_eq!(error.code, "opencode_row_unsupported");
    assert_eq!(error.detail, "future: message type new-type");
    assert_eq!(chat.raw_messages(&["safe"]).unwrap().len(), 1);
}

#[cfg(unix)]
#[test]
fn media_hydrates_from_both_sqlite_and_files_by_hash() {
    let f = Fixture::new("2.7.0");
    let legacy = "a".repeat(64);
    let external = "b".repeat(64);
    let missing = "c".repeat(64);
    f.writer
        .execute("INSERT INTO blob VALUES (?1,x'4142')", [&legacy])
        .unwrap();
    f.writer
        .execute("INSERT INTO blob_v2 VALUES ('media-id',?1)", [&external])
        .unwrap();
    std::fs::create_dir(f.home.path().join("blobs")).unwrap();
    std::fs::write(f.home.path().join("blobs").join(&external), b"CD").unwrap();
    f.message("photo", "user", 1, &format!(r#"{{"text":"hi","time":{{"created":1}},"files":[{{"uri":"media:{legacy}","source":{{"type":"inline"}},"mime":"image/png"}}]}}"#));
    f.message("tool", "assistant", 2, &format!(concat!(
        r#"{{"agent":"build","model":{{"id":"m","providerID":"p"}},"time":{{"created":1,"completed":2}},"content":["#,
        r#"{{"type":"tool","id":"c","name":"read","time":{{"created":1}},"state":{{"status":"completed","input":{{}},"content":["#,
        r#"{{"type":"file","uri":"media:{}","mime":"image/png"}},{{"type":"file","uri":"media:{}","mime":"image/png","name":"gone"}}]}}}}]}}"#,
    ), external, missing));
    let chat = f.store().chat("chat");
    let rows = chat.raw_messages(&["photo", "tool"]).unwrap();
    assert!(rows[0]
        .json
        .as_deref()
        .unwrap()
        .contains(r#""files":[{"data":"QUI=","mime":"image/png","source":{"type":"inline"}}]"#));
    assert!(rows[1]
        .json
        .as_deref()
        .unwrap()
        .contains(r#""uri":"data:image/png;base64,Q0Q=""#));
    assert!(rows[1]
        .json
        .as_deref()
        .unwrap()
        .contains("[media unavailable: gone (image/png)]"));
    assert!(rows[1].finished);
}

fn media_prompt(reference: &str) -> String {
    format!(
        r#"{{"text":"attachment","time":{{"created":1}},"files":[{{"uri":{},"source":{{"type":"inline"}},"mime":"image/png"}}]}}"#,
        serde_json::to_string(reference).unwrap()
    )
}

#[cfg(unix)]
#[test]
fn a_moved_database_uses_the_named_blob_directory() {
    let f = Fixture::new("2.7.0");
    let blob_directory = tempfile::tempdir().unwrap();
    let hash = "a".repeat(64);
    std::fs::write(blob_directory.path().join(&hash), b"AB").unwrap();
    f.writer
        .execute("INSERT INTO blob_v2 VALUES ('media-id',?1)", [&hash])
        .unwrap();
    f.message(
        "with-file",
        "user",
        1,
        &media_prompt(&format!("media:{hash}")),
    );
    let stock = f.store().chat("chat");
    assert_eq!(
        stock.newest().unwrap().unwrap().json.unwrap_err().code,
        "opencode_media_file_unavailable"
    );
    let store = OpenCodeStore::open_with_blob_directory(&f.path(), blob_directory.path()).unwrap();
    assert!(store
        .chat("chat")
        .newest()
        .unwrap()
        .unwrap()
        .json
        .unwrap()
        .contains(r#""data":"QUI=""#));
}

#[test]
fn a_missing_external_blob_reports_one_row_without_losing_its_neighbours() {
    let f = Fixture::new("2.7.0");
    let hash = "a".repeat(64);
    f.writer
        .execute("INSERT INTO blob_v2 VALUES ('media-id',?1)", [&hash])
        .unwrap();
    let reference = format!("media:{hash}");
    f.message("with-file", "user", 2, &media_prompt(&reference));
    for (id, seq) in [("before", 1), ("after", 3)] {
        f.message(
            id,
            "user",
            seq,
            r#"{"text":"still here","time":{"created":1}}"#,
        );
    }
    let chat = f.store().chat("chat");
    let page = chat.raw_after(None, 3).unwrap().unwrap();
    assert_eq!(page.rows.len(), 3);
    assert_eq!(page.rows[1].id, "with-file");
    assert_eq!(
        page.rows[1].json.as_ref().unwrap_err(),
        &MediaError {
            code: "opencode_media_file_unavailable",
            reference
        }
    );
    assert_eq!(
        chat.messages(&["with-file", "before", "after"])
            .unwrap()
            .len(),
        2
    );
}

#[cfg(unix)]
#[test]
fn media_cannot_read_a_traversal_name_or_follow_a_symlink() {
    let f = Fixture::new("2.7.0");
    let hash = "a".repeat(64);
    let outside = f.home.path().join("outside");
    let blob_directory = f.home.path().join("blobs");
    std::fs::create_dir(&blob_directory).unwrap();
    std::fs::write(&outside, b"outside blob directory").unwrap();
    std::os::unix::fs::symlink(&outside, blob_directory.join(&hash)).unwrap();
    f.writer
        .execute("INSERT INTO blob_v2 VALUES ('media-id',?1)", [&hash])
        .unwrap();
    f.message("traversal", "user", 1, &media_prompt("media:../outside"));
    f.message(
        "symlink",
        "user",
        2,
        &media_prompt(&format!("media:{hash}")),
    );
    let chat = f.store().chat("chat");
    let page = chat.raw_after(None, 2).unwrap().unwrap();
    assert_eq!(
        page.rows[0].json.as_ref().unwrap_err().code,
        "opencode_media_ref_invalid"
    );
    assert_eq!(
        page.rows[1].json.as_ref().unwrap_err().code,
        "opencode_media_file_unavailable"
    );
}

#[test]
fn each_page_releases_its_wal_snapshot_while_a_writer_is_alive() {
    let f = Fixture::new("2.7.0");
    f.message("old", "user", 1, r#"{"text":"old","time":{"created":1}}"#);
    let store = f.store();
    let chat = store.chat("chat");
    assert_eq!(chat.change_mark().unwrap().event_seq, Some(100));
    let path = f.path();
    f.writer
        .query_row("PRAGMA journal_mode=WAL", [], |row| row.get::<_, String>(0))
        .unwrap();
    f.writer
        .execute_batch("PRAGMA wal_autocheckpoint=0")
        .unwrap();
    // Switching the journal mode alone can leave both sidecars absent. Start the
    // log before racing a writer so the page begins in live, not immutable, mode.
    f.writer
        .execute_batch("UPDATE session_v2 SET version='after-open' WHERE id='chat'")
        .unwrap();
    let writer = Connection::open(&path).unwrap();
    writer.execute_batch("PRAGMA wal_autocheckpoint=0").unwrap();
    let (begin, await_begin) = std::sync::mpsc::channel();
    let (done, await_done) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        for i in 0..8 {
            await_begin.recv().unwrap();
            writer.execute_batch(&format!("BEGIN; UPDATE session_message SET data='{{\"text\":\"write {i}\",\"time\":{{\"created\":1}}}}'; UPDATE event_sequence SET seq=seq+1; COMMIT")).unwrap();
            done.send(()).unwrap();
        }
    });
    for i in 0..8 {
        // Hold one page's snapshot while the writer commits through another connection.
        store
            .0
            .read(|conn, layout, epoch| {
                let before = db::mark(conn, layout, epoch, "chat")?;
                begin.send(()).unwrap();
                await_done
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .unwrap();
                assert_eq!(
                    db::mark(conn, layout, epoch, "chat")?.event_seq,
                    before.event_seq
                );
                Ok(())
            })
            .unwrap();
        let (busy, log, unflushed): (i64, i64, i64) = f
            .writer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .unwrap();
        assert_eq!((busy, log, unflushed), (0, 0, 0));
        let page = chat.raw_after(None, 1).unwrap().unwrap();
        assert_eq!(page.mark.event_seq, Some(101 + i));
        assert!(page.rows[0]
            .json
            .as_deref()
            .unwrap()
            .contains(&format!("write {i}")));
    }
    thread.join().unwrap();
    let Fixture { home, writer } = f;
    drop(writer);
    assert!(chat
        .newest()
        .unwrap()
        .unwrap()
        .json
        .as_deref()
        .unwrap()
        .contains("write 7"));
    drop(home);
}

#[test]
fn a_change_mark_distinguishes_own_events_from_unrelated_writes_and_has_a_fallback() {
    let f = Fixture::new("2.7.0");
    f.writer
        .query_row("PRAGMA journal_mode=WAL", [], |row| row.get::<_, String>(0))
        .unwrap();
    f.writer
        .execute_batch("INSERT INTO event_sequence VALUES ('other',15)")
        .unwrap();
    let chat = f.store().chat("chat");
    let first = chat.change_mark().unwrap();
    assert_eq!(first.compare(first), Change::Unchanged);
    f.writer
        .execute_batch("UPDATE event_sequence SET seq=16 WHERE aggregate_id='other'")
        .unwrap();
    let second = chat.change_mark().unwrap();
    assert_eq!(second.compare(first), Change::CheckBoundary);
    f.writer
        .execute_batch("UPDATE event_sequence SET seq=101 WHERE aggregate_id='chat'")
        .unwrap();
    assert_eq!(chat.change_mark().unwrap().compare(second), Change::Changed);
    f.writer.execute_batch("DROP TABLE event_sequence").unwrap();
    let first = chat.change_mark().unwrap();
    assert!(!first.has_event_counter);
    f.writer
        .execute_batch("UPDATE session_v2 SET version='new'")
        .unwrap();
    assert_eq!(chat.change_mark().unwrap().compare(first), Change::Changed);
}

#[test]
fn a_same_counter_write_rechecks_the_boundary_in_the_next_snapshot() {
    let f = Fixture::new("2.7.0");
    f.writer
        .query_row("PRAGMA journal_mode=WAL", [], |row| row.get::<_, String>(0))
        .unwrap();
    f.message(
        "anchor",
        "user",
        3,
        r#"{"text":"old","time":{"created":1}}"#,
    );
    f.message("next", "user", 6, r#"{"text":"next","time":{"created":1}}"#);
    let chat = f.store().chat("chat");
    let first = chat.raw_after(None, 1).unwrap().unwrap();
    let boundary = &first.rows[0];
    f.writer
        .execute_batch("INSERT INTO event_sequence VALUES ('other',15)")
        .unwrap();
    let next = chat
        .page(Some(&boundary.id), 1, Some((first.mark, boundary)))
        .unwrap()
        .unwrap();
    assert_eq!(next.rows[0].id, "next");
    f.writer
        .execute(
            "UPDATE session_message SET data=?1 WHERE id='anchor'",
            [r#"{"text":"changed","time":{"created":1}}"#],
        )
        .unwrap();
    let error = chat
        .page(Some(&boundary.id), 1, Some((first.mark, boundary)))
        .unwrap_err();
    assert_eq!(error.code, "opencode_chat_changed");
}

#[derive(Clone, Copy, Debug, Default)]
struct Work {
    pages: usize,
    rows: usize,
    vm_steps: i32,
}

thread_local! { static WORK: Cell<Work> = Cell::new(Work::default()); }

fn count(f: impl FnOnce(&mut Work)) {
    WORK.with(|cell| {
        let mut work = cell.get();
        f(&mut work);
        cell.set(work);
    });
}

pub(super) fn count_page() {
    count(|work| work.pages += 1);
}
pub(super) fn count_row() {
    count(|work| work.rows += 1);
}
pub(super) fn count_steps(query: &rusqlite::Statement<'_>) {
    count(|work| work.vm_steps += query.get_status(rusqlite::StatementStatus::VmStep));
}

fn measure(label: &str, rows: usize, op: impl FnOnce()) -> i32 {
    WORK.set(Work::default());
    op();
    let work = WORK.get();
    println!(
        "{label}: {} page, {} message rows, {} SQLite VM steps",
        work.pages, work.rows, work.vm_steps
    );
    assert_eq!((work.pages, work.rows), (1, rows));
    assert!(work.vm_steps > 0 && work.vm_steps < 300, "{work:?}");
    work.vm_steps
}

#[test]
fn reading_one_newest_and_ten_new_messages_does_not_walk_the_chat() {
    let f = Fixture::new("2.7.0");
    let populate = |first, last| {
        f.writer
            .execute_batch(&format!(
                r#"
        WITH RECURSIVE n(i) AS (VALUES ({first}) UNION ALL SELECT i+1 FROM n WHERE i<{last})
        INSERT INTO session_message(id,session_id,type,seq,data)
        SELECT 'm'||i,'chat','user',i*3,'{{"time":{{"created":1}},"text":"t"}}' FROM n;
    "#
            ))
            .unwrap()
    };
    let check = |size: i64| {
        let chat = f.store().chat("chat");
        let one = measure("one", 1, || {
            assert_eq!(chat.raw_messages(&["m5"]).unwrap()[0].seq, 15)
        });
        let last = measure("newest", 1, || {
            assert_eq!(chat.newest().unwrap().unwrap().seq, size * 3)
        });
        let ten = measure("ten new", 10, || {
            let page = chat
                .raw_after(Some(&format!("m{}", size - 10)), 10)
                .unwrap()
                .unwrap();
            assert_eq!(page.rows.len(), 10);
            assert!(!page.has_more);
        });
        [one, last, ten]
    };
    populate(1, 20);
    let small = check(20);
    populate(21, 100_000);
    assert_eq!(check(100_000), small);
}
