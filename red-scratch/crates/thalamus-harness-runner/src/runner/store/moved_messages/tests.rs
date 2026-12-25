use super::*;
use crate::StoreAssembly;
use serde_json::json;

fn store() -> (tempfile::TempDir, super::super::Store) {
    let dir = tempfile::tempdir().unwrap();
    let (db, _) = crate::tests::open(&dir.path().join("store.db"));
    (dir, super::super::Store::open(db).unwrap())
}

fn moved(mid: &str, facts: serde_json::Value) -> MovedMessage {
    MovedMessage {
        mid: mid.into(),
        written_at: 7,
        beside: Some(Beside {
            facts: serde_json::from_value(facts).unwrap(),
            ..Beside::default()
        }),
    }
}

/// A rewrite of the history's end removes messages and stores some of them again in one write.
/// Those keep their rows; a message that an undo removed has none when it comes back later.
#[test]
fn a_row_goes_with_its_message_and_returns_only_in_the_same_write() {
    let (_dir, store) = store();
    let kept = moved("kept", json!({"sender":"module"}));
    store
        .write("chat", |tx| {
            kept.insert(tx.tx, "chat")?;
            moved("gone", json!({"sender":"module"})).insert(tx.tx, "chat")
        })
        .unwrap();
    let rows = |mids: &[&str]| store.read("chat", |tx| tx.moved_messages(mids)).unwrap();
    assert_eq!(rows(&["kept", "gone", "other"]).len(), 2);
    store
        .write("chat", |tx| {
            tx.cut_moved_messages(&["kept", "gone"])?;
            tx.return_moved_messages(&["new", "kept"])
        })
        .unwrap();
    let left = rows(&["kept", "gone"]);
    assert_eq!(left.values().collect::<Vec<_>>(), [&kept]);

    store
        .write("chat", |tx| tx.cut_moved_messages(&["kept"]))
        .unwrap();
    store
        .write("chat", |tx| tx.return_moved_messages(&["kept"]))
        .unwrap();
    assert_eq!(rows(&["kept"]).len(), 0);
}

/// A send that a caller repeats finds the message it already wrote by its sender and its own
/// key, or by the id that the app gave the message, without reading the session's other rows.
#[test]
fn a_message_is_found_by_its_sends_keys_through_an_index() {
    let (_dir, store) = store();
    let facts = json!({"sender":"module","send_id":"sent","client_message_id":"typed"});
    store
        .write("chat", |tx| moved("m", facts).insert(tx.tx, "chat"))
        .unwrap();
    for (column, value, index) in [
        ("send_id", "sent", "harness_runner_moved_message_send"),
        (
            "client_message_id",
            "typed",
            "harness_runner_moved_message_client",
        ),
    ] {
        let sql = format!(
            "SELECT mid FROM harness_runner_moved_message
             WHERE session_ref='chat' AND sender='module' AND {column}='{value}'"
        );
        let (found, plan): (String, String) = store
            .read("chat", |tx| {
                let plan = format!("EXPLAIN QUERY PLAN {sql}");
                Ok((
                    tx.tx.query_row(&sql, [], |row| row.get(0))?,
                    tx.tx.query_row(&plan, [], |row| row.get(3))?,
                ))
            })
            .unwrap();
        assert_eq!(found, "m");
        let whole = format!("{index} (session_ref=? AND sender=? AND {column}=?)");
        assert!(plan.contains(&whole), "{plan}");
    }
}

/// A member that a later build adds beside the facts doesn't keep this build from reading them,
/// and rows without it still read there.
#[test]
fn a_row_with_a_member_of_a_later_build_still_reads() {
    let text = json!({"facts":{"sender":"module"},"display_reasoning":[]}).to_string();
    let beside: Beside = serde_json::from_str(&text).unwrap();
    assert_eq!(beside.facts.sender.as_deref(), Some("module"));
}
