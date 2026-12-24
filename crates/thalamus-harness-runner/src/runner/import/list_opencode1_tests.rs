use super::*;
use crate::runner::import::{list::opencode2::list, opencode1_store as store};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use rusqlite::params;
use serde_json::{json, Value};
use std::path::PathBuf;

const SCHEMAS: [&str; 2] = [store::SCHEMA_1_19, store::SCHEMA_1_2];

struct Rig {
    _dir: tempfile::TempDir,
    path: PathBuf,
    conn: Connection,
}

impl Rig {
    fn new(schema: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("opencode.db");
        let conn = store::create(&path, schema);
        Self {
            _dir: dir,
            path,
            conn,
        }
    }

    fn page(&self, after: Option<&Value>, limit: u16) -> Value {
        let after: Option<(u64, String)> = after.map(|next| {
            let next = URL_SAFE_NO_PAD.decode(next.as_str().unwrap()).unwrap();
            serde_json::from_slice(&next).unwrap()
        });
        let after = after.as_ref().map(|(time, id)| (*time, id.as_str()));
        let page = json!(list(&self.path, None, after, limit));
        assert_eq!(page["source"]["state"], "ok", "{page}");
        assert_eq!(page["source"]["location"], json!(self.path));
        page
    }

    fn sessions(&self) -> Vec<Value> {
        let page = self.page(None, 500);
        page["sessions"].as_array().unwrap().clone()
    }
}

#[test]
fn chats_of_opencode_1_are_listed_newest_first_page_by_page() {
    for schema in SCHEMAS {
        let rig = Rig::new(schema);
        for (id, updated) in [
            ("ses_b", 20),
            ("ses_c", 20),
            ("ses_a", 20),
            ("ses_d", 30),
            ("ses_e", 5),
        ] {
            store::chat(&rig.conn, id, "Title", "1.19.6", updated);
        }
        store::turns(&rig.conn, "ses_a", 3);
        // The parent's work, not a chat of the person.
        store::chat(&rig.conn, "ses_sub", "Sub-chat", "1.19.6", 40);
        rig.conn
            .execute(
                "UPDATE session SET parent_id='ses_a' WHERE id='ses_sub'",
                [],
            )
            .unwrap();

        let mut found = Vec::new();
        let mut page = rig.page(None, 2);
        loop {
            let rows = page["sessions"].as_array().unwrap();
            assert!(rows.len() <= 2);
            found.extend(
                rows.iter()
                    .map(|row| row["session"].as_str().unwrap().to_owned()),
            );
            if page["next"].is_null() {
                break;
            }
            page = rig.page(Some(&page["next"]), 2);
        }
        assert_eq!(found, ["ses_d", "ses_a", "ses_b", "ses_c", "ses_e"]);
        assert_eq!(
            rig.sessions()[1],
            json!({
                "session": "ses_a", "title": "Title", "folder": "/work/chat",
                "created_at_ms": 1, "updated_at_ms": 20, "message_count": 6,
                "subagent": "no", "writer_version": "1.19.6", "supported": true,
                "unsupported": null, "installed": null
            })
        );
    }
}

/// One person's store holds 57 GB, nearly all of it in `message` and `part`.
#[test]
fn a_page_of_opencode_1_chats_reads_no_message_but_through_the_index() {
    for (schema, index) in SCHEMAS
        .into_iter()
        .zip(["message_session_time_created_id_idx", "message_session_idx"])
    {
        let rig = Rig::new(schema);
        let query = page_query(&message_index(&rig.conn).unwrap());
        let plan: Vec<String> = rig
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {query}"))
            .unwrap()
            .query_map(params![None::<i64>, None::<String>, 2], |row| row.get(3))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let plan = plan.join("\n");
        let covered = format!("SEARCH message USING COVERING INDEX {index} (session_id=?)");
        assert!(plan.contains(&covered), "{plan}");
        assert!(
            !plan.contains("SCAN message") && !plan.contains("SCAN session"),
            "{plan}"
        );

        // Without such an index a count would read the whole table.
        rig.conn
            .execute_batch(&format!("DROP INDEX {index}"))
            .unwrap();
        let page = json!(list(&rig.path, None, None, 1));
        assert_eq!(page["source"]["state"], "unreadable");
    }
}

#[test]
fn an_opencode_1_chat_without_a_title_is_named_after_its_first_prompt() {
    for schema in SCHEMAS {
        let rig = Rig::new(schema);
        store::chat(&rig.conn, "ses_a", " ", "1.2.21", 30);
        store::message(&rig.conn, "ses_a", "msg_9_first", "user", 1);
        store::message(&rig.conn, "ses_a", "msg_1_second", "user", 2);
        store::message(&rig.conn, "ses_a", "msg_0_reply", "assistant", 0);
        for (message, id, data) in [
            (
                "msg_9_first",
                "prt_1",
                json!({"type": "text", "text": "Added", "synthetic": true}),
            ),
            (
                "msg_9_first",
                "prt_2",
                json!({"type": "file", "text": "Not text"}),
            ),
            (
                "msg_9_first",
                "prt_3",
                json!({"type": "text", "text": "\n  The first prompt \nMore"}),
            ),
            (
                "msg_1_second",
                "prt_4",
                json!({"type": "text", "text": "The second prompt"}),
            ),
            (
                "msg_0_reply",
                "prt_5",
                json!({"type": "text", "text": "A reply"}),
            ),
        ] {
            store::part(&rig.conn, "ses_a", message, id, data);
        }
        store::chat(&rig.conn, "ses_b", "", "1.2.21", 20);
        let titles: Vec<_> = rig
            .sessions()
            .iter()
            .map(|row| row["title"].clone())
            .collect();
        assert_eq!(titles, ["The first prompt", ""]);
    }
}

#[test]
fn a_chat_that_no_stable_opencode_1_wrote_is_listed_as_unsupported() {
    let rig = Rig::new(store::SCHEMA_1_19);
    let versions = ["0.15.31", "1.4.0-beta.1", "local", "1.4.0"];
    for (at, version) in versions.into_iter().enumerate() {
        store::chat(
            &rig.conn,
            &format!("ses_{at}"),
            "Title",
            version,
            9 - at as i64,
        );
    }
    let rows = rig.sessions();
    for row in &rows[..3] {
        assert_eq!(row["supported"], false);
        assert_eq!(
            row["unsupported"],
            json!({"code": "unproven_version", "entry": null})
        );
    }
    assert_eq!(rows[3]["supported"], true);
}

/// Such a chat has no row in `message`: OpenCode 2 takes its messages from `session_message`.
#[test]
fn a_chat_made_through_the_newer_api_of_opencode_1_shows_its_messages() {
    let rig = Rig::new(store::SCHEMA_1_19);
    store::chat(&rig.conn, "ses_a", "", "1.19.6", 1);
    for (seq, kind, data) in [
        (0, "user", r#"{"text":"Asked through the API"}"#),
        (1, "model-switched", "{}"),
        (2, "assistant", r#"{"content":[]}"#),
    ] {
        rig.conn
            .execute(
                "INSERT INTO session_message (id, session_id, type, seq, time_created, time_updated, data)
                 VALUES (?1, 'ses_a', ?2, ?3, 1, 1, ?4)",
                params![format!("msg_{seq}"), kind, seq, data],
            )
            .unwrap();
    }
    let row = &rig.sessions()[0];
    assert_eq!(row["message_count"], 2);
    assert_eq!(row["title"], "Asked through the API");
}

/// OpenCode 2 has converted such a store and keeps its chats in tables of its own.
#[test]
fn a_store_that_opencode_2_opened_is_not_read_as_one_of_opencode_1() {
    let rig = Rig::new(store::SCHEMA_1_19);
    store::chat(&rig.conn, "ses_a", "Title", "1.19.6", 1);
    assert!(is_store(&rig.conn).unwrap());
    rig.conn
        .execute_batch(
            "CREATE TABLE session_v2 (id TEXT PRIMARY KEY, parent_id TEXT, title TEXT,
                directory TEXT, time_created INTEGER, time_updated INTEGER, version TEXT)",
        )
        .unwrap();
    assert!(!is_store(&rig.conn).unwrap());
    assert_eq!(rig.page(None, 10)["sessions"], json!([]));
}
