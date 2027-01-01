use super::super::dead_lines::tests::{database, session, CURRENT};
use super::*;
use serde_json::json;

const HOUR: u64 = 60 * 60 * 1000;

/// The answers of one chat to OpenCode's model requests, by request id.
fn kept(store: &Store, chat: &str) -> Vec<String> {
    store
        .db
        .with_read(|conn| {
            conn.prepare(
                "SELECT request_id FROM harness_runner_request_answers
                 WHERE session_ref=?1 AND route=?2 ORDER BY request_id",
            )?
            .query_map(params![chat, SURFACE], |row| row.get(0))?
            .collect()
        })
        .unwrap()
}

/// A chat at rest drops its answers after an hour. A chat with a run that isn't over keeps them,
/// because the run's limits are read from them, and the small answers of other routes stay.
#[test]
fn a_chat_at_rest_forgets_its_old_step_answers() {
    let (_, db, store) = database("old-step-answers");
    let now = 10 * HOUR;
    for (chat, state) in [
        ("rest", "completed"),
        ("busy", "active"),
        ("wait", "paused"),
    ] {
        session(&db, chat, json!({"lineage": CURRENT}));
        store
            .write(chat, |tx| {
                tx.put_run(
                    "run",
                    &json!({"run_id": "run", "lineage": CURRENT, "state": state}),
                )?;
                for (route, id, run, at) in [
                    (SURFACE, "old", Some("run"), now - HOUR - 1),
                    (SURFACE, "old-question", None, now - HOUR - 1),
                    (SURFACE, "recent", Some("run"), now - HOUR),
                    ("/oc2/routing", "account", None, now - HOUR - 1),
                ] {
                    let answer = json!({"report": {"run_id": run}});
                    tx.keep_request_answer(route, id, &answer, None, None, at)?;
                }
                Ok(())
            })
            .unwrap();
    }
    let mut chats = store.chats_with_step_answers().unwrap();
    chats.sort();
    assert_eq!(chats, ["busy", "rest", "wait"]);
    for chat in &chats {
        let forgotten = store.forget_step_answers_before(chat, now - HOUR).unwrap();
        let all = ["old", "old-question", "recent"];
        let (count, left) = match chat.as_str() {
            "rest" => (2, &all[2..]),
            _ => (0, &all[..]),
        };
        assert_eq!(forgotten, count, "{chat}");
        assert_eq!(kept(&store, chat), left, "{chat}");
        let account = store
            .read(chat, |tx| {
                tx.request_answer("/oc2/routing", "account", None, None)
            })
            .unwrap();
        assert!(account.is_some(), "{chat}");
    }
}
