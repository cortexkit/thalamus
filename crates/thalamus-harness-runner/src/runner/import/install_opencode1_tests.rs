use super::*;
use crate::runner::import::opencode1_store as store;
use rusqlite::{params, types::Value as Sql};
use std::collections::BTreeMap;

struct Rig {
    dir: tempfile::TempDir,
    conn: Connection,
}

/// Every row of each table that has any, with its row id first.
fn contents(path: &Path) -> BTreeMap<String, Vec<Vec<Sql>>> {
    let conn = Connection::open(path).unwrap();
    let mut tables = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type='table'")
        .unwrap();
    let tables = tables.query_map([], |row| row.get(0)).unwrap();
    let mut found = BTreeMap::new();
    for table in tables {
        let table: String = table.unwrap();
        let mut rows = conn
            .prepare(&format!("SELECT rowid, * FROM \"{table}\" ORDER BY rowid"))
            .unwrap();
        let columns = rows.column_count();
        let rows: Vec<Vec<Sql>> = rows
            .query_map([], |row| (0..columns).map(|at| row.get(at)).collect())
            .unwrap()
            .map(Result::unwrap)
            .collect();
        if !rows.is_empty() {
            found.insert(table, rows);
        }
    }
    found
}

fn schema(path: &Path) -> Vec<(String, String)> {
    Connection::open(path)
        .unwrap()
        .prepare("SELECT name, sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY name")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

impl Rig {
    fn new(schema: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let conn = store::create(&dir.path().join("opencode.db"), schema);
        Self { dir, conn }
    }

    fn store(&self) -> PathBuf {
        self.dir.path().join("opencode.db")
    }

    fn copy_path(&self) -> PathBuf {
        self.dir.path().join("copy.db")
    }

    fn copy_as(&self, native: &str, job: &Job, stop: &Stop, free: u64) -> Result<(), Refusal> {
        copy_chat(&self.store(), native, &self.copy_path(), job, stop, |_| {
            Ok(free)
        })
    }

    fn copy(&self, native: &str) -> Result<(), Refusal> {
        let (_keep, stop) = Stop::new();
        self.copy_as(native, &Job::new("request"), &stop, u64::MAX)
    }
}

/// OpenCode converts every chat of the store that it is given, so a second one in the copy
/// would be converted too.
#[test]
fn the_copy_has_the_chosen_chat_and_nothing_else() {
    for schema_sql in [store::SCHEMA_1_19, store::SCHEMA_1_2] {
        let rig = Rig::new(schema_sql);
        store::project(&rig.conn, "other");
        for id in ["ses_before", "ses_a", "ses_z"] {
            store::chat(&rig.conn, id, "Title", "1.19.6", 1);
            store::turns(&rig.conn, id, 3);
        }
        rig.conn
            .execute("UPDATE session SET parent_id='ses_a' WHERE id='ses_z'", [])
            .unwrap();
        // The row ids decide the order in which the converter sees rows of one time.
        rig.conn
            .execute_batch(
                "UPDATE message SET rowid=-rowid; UPDATE part SET rowid=1000-rowid;
                UPDATE part SET data=x'00ff' WHERE message_id='msg_ses_a_000001_b'",
            )
            .unwrap();
        rig.conn.pragma_update(None, "user_version", 7).unwrap();
        let before = fs::read(rig.store()).unwrap();
        rig.copy("ses_a").unwrap();
        assert_eq!(
            fs::read(rig.store()).unwrap(),
            before,
            "the store was written"
        );

        let (all, mut copied) = (contents(&rig.store()), contents(&rig.copy_path()));
        let own = |table: &str, column: usize, value: &str| -> Vec<Vec<Sql>> {
            let rows = all[table]
                .iter()
                .filter(|row| row[column] == Sql::Text(value.into()));
            rows.cloned().collect()
        };
        assert_eq!(copied.remove("message"), Some(own("message", 2, "ses_a")));
        assert_eq!(copied.remove("part"), Some(own("part", 3, "ses_a")));
        for (table, id) in [("session", "ses_a"), ("project", "prj")] {
            let rows = copied.remove(table).unwrap();
            assert_eq!(rows.len(), 1, "{table}");
            assert_eq!(rows[0][1..], own(table, 1, id)[0][1..], "{table}");
        }
        let migrations = if schema_sql == store::SCHEMA_1_2 {
            "__drizzle_migrations"
        } else {
            "migration"
        };
        assert_eq!(copied.remove(migrations).unwrap().len(), 2);
        assert_eq!(copied, BTreeMap::new(), "another table has rows");
        assert_eq!(schema(&rig.copy_path()), schema(&rig.store()));
        let version: i64 = Connection::open(rig.copy_path())
            .unwrap()
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, 7);
    }
}

/// A plugin of the person's can need parts of SQLite that this module doesn't have.
#[test]
fn what_a_plugin_added_to_the_store_does_not_stop_the_copy() {
    let rig = Rig::new(store::SCHEMA_1_19);
    store::chat(&rig.conn, "ses_a", "Title", "1.19.6", 1);
    store::turns(&rig.conn, "ses_a", 2);
    let own = schema(&rig.store());
    rig.conn
        .execute_batch(
            "CREATE TABLE plugin_notes (text TEXT);
             CREATE INDEX plugin_order ON plugin_notes (text);
             CREATE VIEW plugin_view AS SELECT * FROM plugin_notes;
             CREATE TRIGGER plugin_trigger AFTER INSERT ON message
                BEGIN INSERT INTO plugin_notes VALUES (new.id); END;
             PRAGMA writable_schema=ON;
             UPDATE sqlite_schema SET sql='CREATE INDEX plugin_order ON plugin_notes (text COLLATE plugin)'
                WHERE name='plugin_order';
             INSERT INTO sqlite_schema VALUES ('table', 'plugin_search', 'plugin_search', 0,
                'CREATE VIRTUAL TABLE plugin_search USING plugin_module(text)');
             PRAGMA writable_schema=RESET;",
        )
        .unwrap();
    rig.copy("ses_a").unwrap();
    let mut expected = own;
    expected.push((
        "plugin_notes".into(),
        "CREATE TABLE plugin_notes (text TEXT)".into(),
    ));
    expected.sort();
    assert_eq!(schema(&rig.copy_path()), expected);
    let copied = contents(&rig.copy_path());
    assert_eq!((copied["message"].len(), copied["part"].len()), (4, 4));
    assert!(!copied.contains_key("plugin_notes"));
}

/// The copy is one state of the chat, however much OpenCode 1 writes meanwhile.
#[test]
fn the_copy_is_one_state_of_a_store_that_is_being_written() {
    let rig = Rig::new(store::SCHEMA_1_19);
    store::chat(&rig.conn, "ses_a", "Title", "1.19.6", 1);
    store::turns(&rig.conn, "ses_a", 2);
    let (_keep, stop) = Stop::new();
    let job = Job::new("request");
    // The space is asked for after the first read, so what is written then comes too late.
    copy_chat(&rig.store(), "ses_a", &rig.copy_path(), &job, &stop, |_| {
        store::message(&rig.conn, "ses_a", "msg_late", "user", 1_000);
        rig.conn.execute("DELETE FROM part", []).unwrap();
        Ok(u64::MAX)
    })
    .unwrap();
    let copied = contents(&rig.copy_path());
    assert_eq!((copied["message"].len(), copied["part"].len()), (4, 4));
    assert_eq!(job.answer()["progress"], json!({"done": 4, "total": 4}));
}

/// Each message's parts are found by the message. The other index would read all parts of the
/// chat again for each message.
#[test]
fn the_parts_of_a_message_are_read_through_the_index_on_the_message() {
    for (schema, index) in [
        (store::SCHEMA_1_19, "part_message_id_id_idx"),
        (store::SCHEMA_1_2, "part_message_idx"),
    ] {
        let rig = Rig::new(schema);
        let plan: String = rig
            .conn
            .query_row(
                &format!(
                    "EXPLAIN QUERY PLAN SELECT rowid, * FROM main.\"part\" {PARTS_OF_MESSAGE}"
                ),
                ["m", "s"],
                |row| row.get(3),
            )
            .unwrap();
        assert!(plan.contains(index), "{plan}");
    }
}

#[test]
fn a_chat_with_messages_of_the_newer_api_alone_brings_them_along() {
    let rig = Rig::new(store::SCHEMA_1_19);
    for id in ["ses_api", "ses_both", "ses_other"] {
        store::chat(&rig.conn, id, "Title", "1.19.6", 1);
        rig.conn
            .execute(
                "INSERT INTO session_message (id, session_id, type, seq, time_created, time_updated, data)
                 VALUES (?1, ?2, 'user', 0, 1, 1, '{\"text\":\"Hello\"}')",
                params![format!("msg_{id}"), id],
            )
            .unwrap();
        rig.conn
            .execute(
                "INSERT INTO event_sequence (aggregate_id, seq) VALUES (?1, 4)",
                [id],
            )
            .unwrap();
    }
    store::turns(&rig.conn, "ses_both", 1);
    rig.copy("ses_api").unwrap();
    let copied = contents(&rig.copy_path());
    assert_eq!(copied["session_message"].len(), 1);
    assert_eq!(
        copied["session_message"][0][1],
        Sql::Text("msg_ses_api".into())
    );
    assert_eq!(copied["event_sequence"].len(), 1);

    // OpenCode 2 ignores them for a chat that has rows in `message`.
    fs::remove_file(rig.copy_path()).unwrap();
    rig.copy("ses_both").unwrap();
    assert!(!contents(&rig.copy_path()).contains_key("session_message"));
}

#[test]
fn too_little_free_space_is_refused_before_anything_is_written() {
    let rig = Rig::new(store::SCHEMA_1_19);
    store::chat(&rig.conn, "ses_a", "Title", "1.19.6", 1);
    store::message(&rig.conn, "ses_a", "msg", "user", 1);
    store::part(
        &rig.conn,
        "ses_a",
        "msg",
        "prt",
        json!("x".repeat(1_000_000)),
    );
    let (_keep, stop) = Stop::new();
    let job = Job::new("request");
    let refusal = rig.copy_as("ses_a", &job, &stop, 100_000_000).unwrap_err();
    assert_eq!(refusal.code, "not_enough_space");
    let detail = refusal.detail.unwrap();
    let needed = detail["needed_bytes"].as_u64().unwrap();
    // Three times the million bytes of the part, and a little for the rows themselves.
    assert!((203_000_000..203_010_000).contains(&needed), "{needed}");
    assert_eq!(detail["available_bytes"], 100_000_000);
    assert_eq!(
        refusal.message,
        "Preparing this chat needs 0.2 GB of free disk space, and only 0.1 GB are free."
    );
    assert!(!rig.copy_path().exists());
    rig.copy_as("ses_a", &job, &stop, needed).unwrap();
}

#[test]
fn a_copy_is_refused_for_a_chat_that_can_not_be_converted() {
    let rig = Rig::new(store::SCHEMA_1_19);
    store::chat(&rig.conn, "ses_a", "Title", "1.19.6", 1);
    store::chat(&rig.conn, "ses_sub", "Title", "1.19.6", 1);
    store::chat(&rig.conn, "ses_old", "Title", "0.15.31", 1);
    rig.conn
        .execute(
            "UPDATE session SET parent_id='ses_a' WHERE id='ses_sub'",
            [],
        )
        .unwrap();
    for (native, code) in [
        ("ses_none", "not_found"),
        ("ses_sub", "not_found"),
        ("ses_old", "unsupported"),
    ] {
        assert_eq!(rig.copy(native).unwrap_err().code, code, "{native}");
        assert!(!rig.copy_path().exists());
    }
}

#[test]
fn a_copy_that_is_stopped_gives_up() {
    let rig = Rig::new(store::SCHEMA_1_19);
    store::chat(&rig.conn, "ses_a", "Title", "1.19.6", 1);
    store::turns(&rig.conn, "ses_a", 2);
    let (keep, stop) = Stop::new();
    drop(keep);
    let refusal = rig.copy_as("ses_a", &Job::new("request"), &stop, u64::MAX);
    assert_eq!(refusal.unwrap_err().code, "cancelled");
}

/// The chats of one store are of every kind, so the copy goes by the chat.
#[test]
fn a_store_that_opencode_2_converted_gives_only_the_chats_that_opencode_1_has_newer() {
    let rig = Rig::new(store::SCHEMA_1_19);
    for id in ["ses_same", "ses_on_in_1", "ses_on_in_2"] {
        store::chat(&rig.conn, id, "Title", "1.19.6", 1);
        store::turns(&rig.conn, id, 2);
    }
    store::open_opencode_2(&rig.conn);
    store::go_on(&rig.conn, "ses_on_in_1", 20_000);
    store::go_on_in_2(&rig.conn, "ses_on_in_2", 20_000);
    store::chat(&rig.conn, "ses_new", "Title", "1.19.6", 20_000);
    store::turns(&rig.conn, "ses_new", 1);
    for (id, messages) in [
        ("ses_same", None),
        ("ses_on_in_2", None),
        ("ses_unknown", None),
        ("ses_on_in_1", Some(6)),
        ("ses_new", Some(2)),
    ] {
        assert_eq!(
            is_source(&rig.store(), id).unwrap(),
            messages.is_some(),
            "{id}"
        );
        let copied = rig.copy(id);
        let Some(messages) = messages else {
            assert_eq!(copied.unwrap_err().code, "source_changed", "{id}");
            continue;
        };
        copied.unwrap();
        let copied = contents(&rig.copy_path());
        // With the record of the conversion or a chat of OpenCode 2, OpenCode would not
        // convert the copy.
        let tables: Vec<_> = copied.keys().map(String::as_str).collect();
        assert_eq!(
            tables,
            ["message", "migration", "part", "project", "session"]
        );
        assert_eq!(copied["message"].len(), messages, "{id}");
        fs::remove_file(rig.copy_path()).unwrap();
    }
}
