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
