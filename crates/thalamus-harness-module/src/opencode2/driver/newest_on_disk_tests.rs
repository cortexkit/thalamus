//! New messages are taken in while the server is busy with the turns of its other chats.

use serde_json::{json, Value};

use super::*;
use crate::runner::stand_in::{fixture, owner};

const SCHEMA: &str = "
    CREATE TABLE session_v2(id TEXT PRIMARY KEY, directory TEXT NOT NULL, parent_id TEXT,
        fork_session_id TEXT, fork_boundary TEXT, revert TEXT, version TEXT NOT NULL);
    INSERT INTO session_v2 VALUES('ses_test_driver','/place',NULL,NULL,NULL,NULL,'2.7.0');";

/// The server doesn't answer for the messages, and not whether the chat is at work.
#[tokio::test]
async fn a_pass_stores_new_messages_while_the_server_answers_nothing() {
    let fixture = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let first = json!({"prompt": "first", "send_id": "first",
        "model": {"provider": "anthropic", "model": "claude-opus-5"}});
    let sent = fixture.call(&binding, "session.send", first).await;
    sent.unwrap();
    fixture.handover_finished(&reference).await;
    let hosted = TestDriver::hosting(&fixture.runner, &reference);
    let (driver, native) = (&hosted.driver, hosted.native.as_str());
    let server = super::super::prompt_tests::server_replying(6, true, false, |_| (200, json!({})));
    let server = server.await;
    assert!(driver.event_client.set(server.client.clone()).is_ok());

    let database = crate::opencode2::stored_media::database(&driver.host.server_key());
    std::fs::create_dir_all(database.parent().unwrap()).unwrap();
    let database = rusqlite::Connection::open(&database).unwrap();
    database
        .execute_batch(crate::opencode2::stored_media::TEST_SCHEMA)
        .unwrap();
    database.execute_batch(SCHEMA).unwrap();
    let write = |id: &str, kind: &str, seq: i64, data: Value| {
        let row = rusqlite::params![id, native, kind, seq, data.to_string()];
        let insert = "INSERT INTO session_message VALUES(?1,?2,?3,?4,1,1,?5)";
        database.execute(insert, row).unwrap();
    };
    let model = json!({"providerID": "anthropic", "id": "claude-opus-5"});
    let text = json!([{"type": "text", "text": "Done."}]);
    let asked = json!({"text": "one more thing", "time": {"created": 3}});
    write("msg_asked", "user", 1, asked);
    let reply = json!({"agent": "build", "model": model, "content": text, "finish": "stop",
        "time": {"created": 4, "completed": 5}});
    write("msg_reply", "assistant", 2, reply);
    let writing = json!({"agent": "build", "model": model, "content": [], "time": {"created": 6}});
    write("msg_writing", "assistant", 3, writing);
    let behind = json!({"text": "behind it", "time": {"created": 7}});
    write("msg_behind", "user", 4, behind);

    driver.event(
        native,
        &json!({"type": "session.inbox.delivered", "data": {}}),
    );
    let holds = |mid: &str| fixture.runner.message_stored(&reference, mid).unwrap();
    let both = async {
        while !(holds("msg_asked") && holds("msg_reply")) {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    };
    let waited = tokio::time::timeout(std::time::Duration::from_secs(10), both).await;
    assert!(waited.is_ok(), "the pass waited for the server");
    // A reply that is being written isn't taken in, and neither is what follows it.
    assert!(!holds("msg_writing") && !holds("msg_behind"));

    // What OpenCode rewrote is read again the same way, unless the server knows more of it.
    let rewritten = async |mid| driver.finished_on_disk(native, mid).await;
    assert_eq!(
        rewritten("msg_asked").await.unwrap()["text"],
        "one more thing"
    );
    assert!(rewritten("msg_reply").await.is_some());
    assert!(rewritten("msg_writing").await.is_none());
    driver.forget(native);
}
