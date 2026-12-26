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

/// The store has OpenCode 2's tables, but this chat isn't in them, and OpenCode 2 won't convert
/// it any more.
#[test]
fn a_chat_that_opencode_2_did_not_convert_is_listed_like_one_of_opencode_1_alone() {
    let rig = Rig::new(store::SCHEMA_1_19);
    store::open_opencode_2(&rig.conn);
    assert!(!is_store(&rig.conn).unwrap());
    store::chat(&rig.conn, "ses_a", "", "1.19.6", 20_000);
    store::turns(&rig.conn, "ses_a", 3);
    assert_eq!(origin(&rig.conn, "ses_a").unwrap(), Origin::OpenCode1);
    assert_eq!(
        rig.sessions(),
        [json!({
            "session": "ses_a", "title": "user 0 of ses_a", "folder": "/work/chat",
            "created_at_ms": 1, "updated_at_ms": 20_000, "message_count": 6,
            "subagent": "no", "writer_version": "1.19.6", "supported": true,
            "unsupported": null, "installed": null
        })]
    );
    store::chat(&rig.conn, "ses_b", "Beta", "1.4.0-beta.1", 1);
    assert_eq!(rig.sessions()[1]["unsupported"]["code"], "unproven_version");
}

impl Rig {
    /// Chats of two turns each that OpenCode 2 has converted.
    fn converted(chats: &[&str]) -> Self {
        let rig = Self::new(store::SCHEMA_1_19);
        for (at, id) in chats.iter().enumerate() {
            store::chat(&rig.conn, id, "Title", "1.19.6", at as i64);
            store::turns(&rig.conn, id, 2);
        }
        store::open_opencode_2(&rig.conn);
        rig
    }

    /// The id, the state it is read from, the time and the number of messages of each row.
    fn found(&self, limit: u16) -> Vec<(String, bool, i64, i64)> {
        let mut found = Vec::new();
        let mut page = self.page(None, limit);
        loop {
            for row in page["sessions"].as_array().unwrap() {
                let read_from = row.get("read_from");
                assert!(read_from.is_none_or(|from| from == "opencode1"), "{row}");
                found.push((
                    row["session"].as_str().unwrap().to_owned(),
                    read_from.is_some(),
                    row["updated_at_ms"].as_i64().unwrap(),
                    row["message_count"].as_i64().unwrap(),
                ));
            }
            if page["next"].is_null() {
                return found;
            }
            page = self.page(Some(&page["next"]), limit);
        }
    }
}

#[test]
fn a_chat_that_went_on_is_listed_once_with_the_state_that_has_the_newer_last_message() {
    let rig = Rig::converted(&[
        "as_converted",
        "on_in_1",
        "on_in_2",
        "both_1_last",
        "both_2_last",
        "both_1_last_then_named_in_2",
        "named_in_1",
        "on_in_2_then_named_in_1",
    ]);
    let conn = &rig.conn;
    store::go_on(conn, "on_in_1", 20_000);
    store::go_on_in_2(conn, "on_in_2", 21_000);
    store::go_on_in_2(conn, "both_1_last", 22_000);
    store::go_on(conn, "both_1_last", 23_000);
    store::go_on(conn, "both_2_last", 24_000);
    store::go_on_in_2(conn, "both_2_last", 25_000);
    store::go_on(conn, "both_1_last_then_named_in_2", 26_000);
    store::touch(conn, "session_v2", "both_1_last_then_named_in_2", 27_000);
    store::touch(conn, "session", "named_in_1", 28_000);
    store::go_on_in_2(conn, "on_in_2_then_named_in_1", 29_000);
    store::touch(conn, "session", "on_in_2_then_named_in_1", 30_000);
    store::chat(conn, "new_in_1", "Title", "1.19.6", 28_500);
    let expected = [
        ("on_in_2_then_named_in_1", false, 29_000, 5),
        ("new_in_1", false, 28_500, 0),
        ("named_in_1", true, 28_000, 4),
        ("both_1_last_then_named_in_2", true, 26_006, 6),
        ("both_2_last", false, 25_000, 5),
        ("both_1_last", true, 23_006, 6),
        ("on_in_2", false, 21_000, 5),
        ("on_in_1", true, 20_006, 6),
        ("as_converted", false, 0, 4),
    ];
    for limit in [1, 2, 500] {
        let found = rig.found(limit);
        let found: Vec<_> = found
            .iter()
            .map(|(id, from_1, updated, count)| (id.as_str(), *from_1, *updated, *count))
            .collect();
        assert_eq!(found, expected, "{limit} on a page");
    }
}

/// OpenCode 2 leaves some messages out when it converts a chat. At the end of a chat that looks
/// as if the chat had gone on in OpenCode 1. OpenCode 1 has all of it, so it is read there. But
/// if the person undid the end in OpenCode 2, the chat must not come back with it.
#[test]
fn an_end_that_opencode_2_lacks_is_no_new_message_if_the_person_undid_it() {
    let rig = Rig::converted(&["ses_a"]);
    let from_1 = || rig.sessions()[0].get("read_from").is_some();
    assert!(!from_1());
    rig.conn
        .execute(
            "DELETE FROM session_message WHERE id LIKE 'msg_ses_a_000001_%'",
            [],
        )
        .unwrap();
    assert!(from_1());
    store::touch(&rig.conn, "session_v2", "ses_a", 20_000);
    assert!(!from_1());
    assert_eq!(rig.sessions()[0]["message_count"], 2);

    store::go_on(&rig.conn, "ses_a", 21_000);
    store::touch(&rig.conn, "session_v2", "ses_a", 22_000);
    assert!(from_1());
    assert_eq!(rig.sessions()[0]["message_count"], 6);
}

/// The ids decide, not the times alone.
#[test]
fn a_message_that_opencode_2_has_is_not_new_whatever_its_time() {
    let rig = Rig::converted(&["ses_a"]);
    rig.conn
        .execute("UPDATE message SET time_created=time_created+50000", [])
        .unwrap();
    store::touch(&rig.conn, "session", "ses_a", 60_000);
    assert_eq!(rig.found(10), [("ses_a".to_owned(), false, 0, 4)]);
}

/// Every chat that changed since the conversion is looked at for a page. One with 100,000
/// messages must not take longer than the others, nor may a message be read for it.
#[test]
fn the_end_of_a_chat_is_found_through_the_indexes() {
    let rig = Rig::converted(&["ses_a"]);
    for (query, index) in [
        (NEWEST_IN_1, "message_session_time_created_id_idx"),
        (NEWEST_IN_2, "session_message_session_time_created_id_idx"),
    ] {
        let plan: Vec<String> = rig
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {query}"))
            .unwrap()
            .query_map(["ses_a"], |row| row.get(3))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(plan.len(), 1, "{plan:?}");
        assert!(
            plan[0].starts_with("SEARCH") && plan[0].contains(&format!("COVERING INDEX {index}")),
            "{plan:?}"
        );
    }
}
