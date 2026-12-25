use super::*;
use crate::runner::import::opencode1_store as store;
use serde_json::json;
use std::collections::BTreeMap;

/// What OpenCode 2.6.7 stored for each of the store's prompts. The real test
/// `real_opencode2_import_keeps_the_prompts_that_a_plugin_marked` compares it with OpenCode.
const STORED: &str = include_str!("testdata/prompts-by-opencode-2.6.7.json");

const CHAT: &str = "ses_a";

struct Rig {
    _dir: tempfile::TempDir,
    conn: Connection,
}

impl Rig {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let conn = store::create(&dir.path().join("opencode.db"), store::SCHEMA_1_19);
        Self { _dir: dir, conn }
    }

    /// With one message that has the plugin's marker beside `parts`.
    fn marked(parts: &[Value]) -> Self {
        let rig = Self::new();
        store::chat(&rig.conn, CHAT, "Title", "1.19.6", 1);
        store::message(&rig.conn, CHAT, "msg", "user", 7);
        for (at, data) in parts.iter().enumerate() {
            store::part(&rig.conn, CHAT, "msg", &format!("prt_{at}"), data.clone());
        }
        store::compact(&rig.conn, CHAT, "msg", 8, store::PLUGIN_SUMMARY);
        rig
    }

    fn original(&self) -> Option<String> {
        original(&self.conn, CHAT, "msg", &compaction(store::PLUGIN_SUMMARY)).unwrap()
    }
}

fn compaction(summary: &str) -> String {
    json!({"status": "completed", "reason": "auto", "summary": summary, "time": {"created": 7}})
        .to_string()
}

fn text(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

#[test]
fn a_prompt_has_the_bytes_that_opencode_stores_for_it() {
    let stored: BTreeMap<String, String> = serde_json::from_str(STORED).unwrap();
    let rig = Rig::new();
    store::prompt_chat(&rig.conn, "ses_ordinary", false);
    store::prompt_chat(&rig.conn, "ses_marked", true);
    let mut compared = 0;
    for (at, prompt) in store::prompts().into_iter().enumerate() {
        let expected = stored.get(prompt.name);
        let id = store::prompt_id("ses_ordinary", at);
        if expected.is_some() {
            let ordinary = ordinary_for_test(&rig.conn, "ses_ordinary", &id);
            assert_eq!(ordinary.as_ref(), expected, "{}", prompt.name);
            compared += 1;
        }
        let marked = original(
            &rig.conn,
            "ses_marked",
            &store::prompt_id("ses_marked", at),
            &compaction(store::PLUGIN_SUMMARY),
        );
        let expected = expected.filter(|_| prompt.own);
        assert_eq!(marked.unwrap().as_ref(), expected, "{}", prompt.name);
        assert_eq!(expected.is_some(), prompt.own, "{}", prompt.name);
    }
    assert_eq!(compared, stored.len());
}

#[test]
fn only_the_plugins_marker_gives_way() {
    let rig = Rig::marked(&[text("Water them")]);
    let expected = r#"{"text":"Water them","time":{"created":7}}"#;
    let with = |data: &str| original(&rig.conn, CHAT, "msg", data).unwrap();
    assert_eq!(rig.original().as_deref(), Some(expected));
    // Later releases of the plugin may end the line in another way.
    assert_eq!(
        with(&compaction("[Compacted by magic-context]")).as_deref(),
        Some(expected)
    );
    for other in [
        compaction("The person waters roses."),
        compaction("Earlier: [Compacted by magic-context]"),
        compaction(""),
        json!({"status": "failed", "error": store::PLUGIN_SUMMARY}).to_string(),
        "not JSON".into(),
    ] {
        assert_eq!(with(&other), None, "{other}");
    }
}

#[test]
fn a_marker_stays_where_the_store_has_nothing_of_the_persons_for_it() {
    for change in [
        "DELETE FROM message",
        "DELETE FROM part WHERE json_extract(data, '$.type')='text'",
        "UPDATE message SET session_id='ses_b'",
        "UPDATE part SET session_id='ses_b'",
        "UPDATE message SET data=json_set(data, '$.role', 'assistant')",
        "UPDATE message SET data='not JSON'",
        "UPDATE message SET data=x'00'",
        "UPDATE part SET data='not JSON'",
        "UPDATE part SET data=x'00'",
        // Half of a letter, which can't be kept in a text here.
        r#"UPDATE part SET data='{"type":"text","text":"\ud83d"}'"#,
        r#"UPDATE part SET data='{"type":"file","mime":"text/plain","url":"data:,%zz"}'"#,
        r#"UPDATE part SET data='{"type":"file","mime":"text/plain","url":"data:,%ff"}'"#,
    ] {
        let rig = Rig::marked(&[text("Water them")]);
        rig.conn.pragma_update(None, "foreign_keys", false).unwrap();
        rig.conn.execute(change, []).unwrap();
        assert_eq!(rig.original(), None, "{change}");
    }
}

/// OpenCode wrote the marker's own part away when the plugin moved it to a later message.
#[test]
fn a_message_comes_back_also_when_its_marker_has_moved_on() {
    let rig = Rig::marked(&[text("Water them")]);
    rig.conn
        .execute("DELETE FROM part WHERE id='prt_msg_marker'", [])
        .unwrap();
    assert!(rig.original().is_some());
}

/// A person's store can have tens of gigabytes in `part`.
#[test]
fn the_parts_are_read_through_the_index_on_the_message() {
    let rig = Rig::new();
    let plan: String = rig
        .conn
        .query_row(
            &format!("EXPLAIN QUERY PLAN {PARTS}"),
            ["msg", CHAT],
            |row| row.get(3),
        )
        .unwrap();
    assert!(plan.contains("part_message_id_id_idx"), "{plan}");
}

/// The marked prompts of the chat that have no row, each with its text and the place of the
/// row it stood before.
fn lost_prompts(conn: &Connection) -> Vec<(String, String, Option<i64>)> {
    let lost = lost(conn, CHAT).unwrap().into_iter().map(|lost| {
        let data: Value = serde_json::from_str(&lost.data).unwrap();
        let text = data["text"].as_str().unwrap().to_owned();
        (lost.id, text, lost.before)
    });
    lost.collect()
}

/// Three turns, each prompt marked by a release of the plugin whose summary OpenCode takes for
/// unfinished, and the rows OpenCode 2 stores for them: the three answers, places 0 to 2.
fn unfinished_summaries() -> Rig {
    let rig = Rig::new();
    store::chat(&rig.conn, CHAT, "Title", "1.19.6", 1);
    store::turns(&rig.conn, CHAT, 3);
    for turn in 0..3 {
        let id = format!("msg_{CHAT}_{turn:06}_a");
        store::compact(&rig.conn, CHAT, &id, 101 + 10 * turn, store::PLUGIN_SUMMARY);
        store::uncompleted(&rig.conn, &id);
        row(
            &rig.conn,
            &format!("msg_{CHAT}_{turn:06}_b"),
            "assistant",
            turn,
            105 + 10 * turn,
        );
    }
    rig
}

fn row(conn: &Connection, id: &str, kind: &str, seq: i64, at: i64) {
    conn.execute(
        "INSERT INTO session_message (id, session_id, type, seq, time_created, time_updated, data)
         VALUES (?1, ?2, ?3, ?4, ?5, ?5, '{}')",
        rusqlite::params![id, CHAT, kind, seq, at],
    )
    .unwrap();
}

fn prompt(turn: usize) -> (String, String, Option<i64>) {
    let id = format!("msg_{CHAT}_{turn:06}_a");
    (id, format!("user {turn} of {CHAT}"), Some(turn as i64))
}

#[test]
fn a_prompt_without_a_row_is_found_at_its_place() {
    let rig = unfinished_summaries();
    assert_eq!(lost_prompts(&rig.conn), [prompt(0), prompt(1), prompt(2)]);
    // OpenCode 2 wrote on in the chat.
    row(&rig.conn, "msg_new", "user", 9, 1_000);
    assert_eq!(lost_prompts(&rig.conn), [prompt(0), prompt(1), prompt(2)]);

    // One that OpenCode 2 has a row of isn't lost.
    row(&rig.conn, &prompt(1).0, "compaction", 5, 110);
    assert_eq!(lost_prompts(&rig.conn), [prompt(0), prompt(2)]);
}

#[test]
fn the_newest_message_of_the_chat_comes_last() {
    let rig = unfinished_summaries();
    let answer = format!("msg_{CHAT}_000002_b");
    for table in ["part", "message", "session_message"] {
        let id = if table == "part" { "message_id" } else { "id" };
        let gone = format!("DELETE FROM {table} WHERE {id}=?1");
        assert_eq!(rig.conn.execute(&gone, [&answer]).unwrap(), 1);
    }
    let mut last = prompt(2);
    last.2 = None;
    assert_eq!(
        lost_prompts(&rig.conn),
        [prompt(0), prompt(1), last.clone()]
    );
    // What OpenCode 2 wrote afterwards comes after it.
    row(&rig.conn, "msg_new", "user", 9, 1_000);
    last.2 = Some(9);
    assert_eq!(lost_prompts(&rig.conn), [prompt(0), prompt(1), last]);
}

/// Undoing a part of the chat deletes its rows, but not OpenCode 1's messages.
#[test]
fn what_the_person_undid_in_opencode_2_stays_away() {
    let rig = unfinished_summaries();
    let undo = "DELETE FROM session_message WHERE seq>=1";
    assert_eq!(rig.conn.execute(undo, []).unwrap(), 2);
    assert_eq!(lost_prompts(&rig.conn), [prompt(0)]);
    row(&rig.conn, "msg_new", "user", 1, 1_000);
    assert_eq!(lost_prompts(&rig.conn), [prompt(0)]);
}

#[test]
fn a_message_that_the_plugin_had_not_marked_is_not_brought_back() {
    let id = prompt(1).0;
    for change in [
        // No summary, a real one, and one that answers another message.
        format!("DELETE FROM message WHERE id='{id}_summary'"),
        format!("UPDATE part SET data=json_set(data, '$.text', 'The person waters roses.') WHERE message_id='{id}_summary'"),
        format!("UPDATE message SET data=json_set(data, '$.parentID', 'msg_other') WHERE id='{id}_summary'"),
        format!("UPDATE message SET data=json_set(data, '$.summary', json('false')) WHERE id='{id}_summary'"),
        format!("DELETE FROM part WHERE id='prt_{id}_marker'"),
        format!("DELETE FROM part WHERE id='prt_{id}'"),
        format!("UPDATE message SET data='not JSON' WHERE id='{id}'"),
    ] {
        let rig = unfinished_summaries();
        rig.conn.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
        assert_eq!(rig.conn.execute(&change, []).unwrap(), 1, "{change}");
        assert_eq!(lost_prompts(&rig.conn), [prompt(0), prompt(2)], "{change}");
    }
}

/// A person's chat can have more than a hundred thousand messages. Only the ones without a row
/// are read.
#[test]
fn the_search_for_lost_messages_uses_the_indexes() {
    let rig = Rig::new();
    let plan = |query: &str| {
        let mut plan = rig
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {query}"))
            .unwrap();
        let bound = plan.parameter_count();
        let rows = plan.query_map(rusqlite::params_from_iter(vec![CHAT; bound]), |row| {
            row.get::<_, String>(3)
        });
        let rows: Vec<String> = rows.unwrap().collect::<rusqlite::Result<_>>().unwrap();
        rows.join("; ")
    };
    let unconverted = plan(UNCONVERTED);
    assert!(
        unconverted.contains("old USING INDEX message_session_time_created_id_idx"),
        "{unconverted}"
    );
    assert!(!unconverted.contains("SCAN"), "{unconverted}");
}
