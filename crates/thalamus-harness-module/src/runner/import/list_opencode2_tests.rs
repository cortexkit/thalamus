use crate::runner::import::list::opencode2::PAGE_QUERY;
use crate::runner::import::list::opencode2::USER_TEXT_PARTS_QUERY;
use crate::runner::import::list::opencode2::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde_json::json;
use serde_json::Value;

const SCHEMA: &str = "
    CREATE TABLE session_v2 (
        id TEXT PRIMARY KEY, parent_id TEXT, title TEXT, directory TEXT,
        time_created INTEGER, time_updated INTEGER, version TEXT
    );
    INSERT INTO session_v2 VALUES
        ('main_a', NULL, '  <!-- migrated from OpenCode session ses_old at yesterday -->
          Example
          More details', '/work/a', 1, 200, '2.4.6'),
        ('main_b', NULL, NULL, '/work/b', 2, 200, '2.3.2'),
        ('pre', NULL, 'Prerelease', '/work/c', 3, 199, '2.4.6-alpha'),
        ('null', NULL, 'Unknown', '/work/d', 4, 198, NULL),
        ('future', NULL, 'Future', '/work/e', 5, 197, '2.7.0'),
        ('child', 'main_a', 'Child', '/work/f', 6, 201, '2.4.6');
    INSERT INTO session_message(id,session_id,type,seq,time_created,time_updated,data) VALUES
        ('u1', 'main_a', 'user', 1, 1, 1, 'not json'),
        ('s2', 'main_a', 'system', 2, 1, 1, '{}'),
        ('m3', 'main_a', 'model-switched', 3, 1, 1, '{}'),
        ('a4', 'main_a', 'assistant', 4, 1, 1, '{}'),
        ('l5', 'main_a', 'location-switched', 5, 1, 1, 'not json');";

#[test]
fn import_list_opencode_classifies_by_proven_release() {
    for version in ["2.4.0", "2.4.6", "2.5.0", "2.5.12", "2.6.0", "2.6.9"] {
        assert!(classify_native(Some(version)).is_ok(), "{version}");
    }
    for version in [
        None,
        Some("2.3.2"),
        Some("2.4.6-alpha"),
        Some("2.5."),
        Some("2.6.0-beta"),
        Some("2.7.0"),
    ] {
        assert!(classify_native(version).is_err(), "{version:?}");
    }
}

#[test]
fn import_list_opencode_pages_main_sessions_without_reading_message_data() {
    let rig = tempfile::tempdir().unwrap();
    let db_path = rig.path().join("opencode.db");
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.execute_batch(crate::opencode2::stored_media::TEST_SCHEMA)
        .unwrap();
    conn.execute_batch(SCHEMA).unwrap();
    let mut plan = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {PAGE_QUERY}"))
        .unwrap();
    let steps: Vec<String> = plan
        .query_map((None::<i64>, None::<String>, 2), |row| row.get(3))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert!(
        steps
            .iter()
            .any(|step| step.contains("COVERING INDEX session_message_session_type_seq_idx")),
        "{steps:?}"
    );

    let first = serde_json::to_value(list(&db_path, None, None, 1)).unwrap();
    assert_eq!(
        first["source"],
        json!({"state":"ok", "location":db_path, "skipped":0})
    );
    assert_eq!(
        first["sessions"],
        json!([{
            "session":"main_a", "title":"Example", "folder":"/work/a",
            "created_at_ms":1, "updated_at_ms":200, "message_count":2,
            "subagent":"no", "writer_version":"2.4.6", "supported":true,
            "unsupported":null, "installed":null
        }])
    );
    let (time, id): (u64, String) = serde_json::from_slice(
        &URL_SAFE_NO_PAD
            .decode(first["next"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap();
    let second = serde_json::to_value(list(&db_path, None, Some((time, &id)), 4)).unwrap();
    let rows = second["sessions"].as_array().unwrap();
    let ids: Vec<_> = rows
        .iter()
        .map(|r| r["session"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["main_b", "pre", "null", "future"]);
    assert_eq!(rows[0]["title"], "");
    assert_eq!(rows[2]["writer_version"], Value::Null);
    for row in rows {
        assert_eq!(row["supported"], false);
        assert_eq!(
            row["unsupported"],
            json!({"code":"unproven_version", "entry":null})
        );
    }
    assert_eq!(second["next"], Value::Null);
}

#[test]
fn import_list_opencode_admits_converted_chat_without_reading_parts() {
    let rig = tempfile::tempdir().unwrap();
    let db_path = rig.path().join("opencode.db");
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.execute_batch(crate::opencode2::stored_media::TEST_SCHEMA)
        .unwrap();
    conn.execute_batch(SCHEMA).unwrap();
    // Make any query of the parts table fail, but leave the first prompt available.
    conn.execute_batch(r#"
        DROP TABLE session_part;
        CREATE VIEW session_part AS SELECT no_such_column FROM session_message;
        UPDATE session_v2 SET version = '1.2.21', title = NULL WHERE id = 'main_a';
        UPDATE session_message SET data = '{"text":"First prompt"}' WHERE id = 'u1';
        UPDATE session_message SET data = '{"content":[{"type":"text","state":{}}]}' WHERE id = 'a4';
    "#).unwrap();

    let page = serde_json::to_value(list(&db_path, None, None, 1)).unwrap();
    assert_eq!(page["source"]["state"], "ok");
    assert_eq!(
        page["sessions"],
        json!([{
            "session":"main_a", "title":"First prompt", "folder":"/work/a",
            "created_at_ms":1, "updated_at_ms":200, "message_count":2,
            "subagent":"no", "writer_version":"1.2.21", "supported":true,
            "unsupported":null, "installed":null
        }])
    );
}

#[test]
fn import_list_opencode_empty_cleaned_titles_use_only_the_first_user_message() {
    let rig = tempfile::tempdir().unwrap();
    let db_path = rig.path().join("opencode.db");
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.execute_batch(crate::opencode2::stored_media::TEST_SCHEMA)
        .unwrap();
    conn.execute_batch(SCHEMA).unwrap();
    conn.execute_batch(r#"
        DROP INDEX session_part_session_message_idx;
        UPDATE session_v2 SET title = '  <!-- just a marker -->  ' WHERE id = 'main_a';
        UPDATE session_message SET data = '{"content":[]}' WHERE id = 'u1';
        INSERT INTO session_message(id,session_id,type,seq,time_created,time_updated,data) VALUES
            ('later', 'main_a', 'user', 6, 1, 1, '{"text":"Not the first message"}'),
            ('before', 'main_b', 'assistant', 1, 1, 1, '{"text":"Not a user message"}'),
            ('inline', 'main_b', 'user', 2, 1, 1, '{"text":"  # Inline title\nMore details"}'),
            ('only_file', 'pre', 'user', 1, 1, 1, '{"content":[{"type":"file"}]}'),
            ('later_pre', 'pre', 'user', 2, 1, 1, '{"text":"Not the first message"}');
        UPDATE session_v2 SET title = '' WHERE id = 'pre';
        INSERT INTO session_part(message_id,session_id,ordinal,type,time_created,time_updated,data) VALUES
            ('u1','main_a',3,'text',1,1,'{"type":"text","text":"More details"}'),
            ('u1','main_a',2,'text',1,1,'{"type":"text","text":" **First split prompt** "}'),
            ('u1','main_a',1,'file',1,1,'{"type":"file","text":"Not a text part"}'),
            ('u1','main_a',0,'text',1,1,'{"type":"text","text":"<!-- prompt marker -->"}');
    "#).unwrap();

    let mut plan = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {USER_TEXT_PARTS_QUERY}"))
        .unwrap();
    let steps: Vec<String> = plan
        .query_map(("main_a", "u1"), |row| row.get(3))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert!(
        steps
            .iter()
            .any(|step| step.contains("USING INDEX") && step.contains("message_id=?")),
        "{steps:?}"
    );

    let reply = serde_json::to_value(list(&db_path, None, None, 3)).unwrap();
    assert_eq!(reply["sessions"][0]["title"], "**First split prompt**");
    assert_eq!(reply["sessions"][1]["title"], "# Inline title");
    assert_eq!(reply["sessions"][2]["title"], "");
}

/// OpenCode 1 keeps its chats in a store at the same path. Whoever has only that one has no
/// OpenCode 2 chats, which isn't a store that can't be read.
#[test]
fn a_store_that_only_opencode_1_opened_has_no_opencode_2_chats() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("opencode.db");
    let conn = rusqlite::Connection::open(&store).unwrap();
    conn.execute_batch(
        "CREATE TABLE session (id TEXT PRIMARY KEY, title TEXT, version TEXT);
         CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT, data TEXT);
         CREATE TABLE part (id TEXT PRIMARY KEY, message_id TEXT, data TEXT);
         CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT, data TEXT);
         INSERT INTO session VALUES ('ses_one', 'An old chat', '1.19.6');",
    )
    .unwrap();
    let state = || json!(list(&store, None, None, 10))["source"]["state"].clone();
    assert_eq!(state(), "none");

    conn.execute_batch("CREATE TABLE session_v2 (id TEXT PRIMARY KEY);")
        .unwrap();
    assert_eq!(state(), "unreadable", "OpenCode 2 has opened it");
}

#[test]
fn import_list_opencode_distinguishes_absent_own_and_unknown_databases() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("opencode.db");
    let state = |path| {
        serde_json::to_value(list(path, Some(root.path()), None, 1)).unwrap()["source"]["state"]
            .clone()
    };
    assert_eq!(state(&source), "none");
    std::fs::write(&source, "not sqlite").unwrap();
    assert_eq!(state(&source), "unreadable");
    std::fs::remove_file(&source).unwrap();
    rusqlite::Connection::open(&source)
        .unwrap()
        .execute("CREATE TABLE wrong_schema(id)", [])
        .unwrap();
    assert_eq!(state(&source), "unreadable");

    let own = root
        .path()
        .join("opencode2-server/data/opencode/opencode.db");
    std::fs::create_dir_all(own.parent().unwrap()).unwrap();
    std::fs::rename(&source, &own).unwrap();
    assert_eq!(state(&own), "none");
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&own, &source).unwrap();
        assert_eq!(state(&source), "none");
        std::fs::remove_file(&source).unwrap();
        std::fs::hard_link(&own, &source).unwrap();
        assert_eq!(state(&source), "none");
    }
}
