use crate::runner::tests::*;
use serde_json::json;

/// A store that `made` prepared before this chain was applied. Answers whether it may hold replies
/// with signs of their own.
fn applied_to(made: &str) -> bool {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE TABLE cortexkit_schema_version (namespace TEXT, version INTEGER);
         CREATE TABLE harness_runner_session (session_ref TEXT);",
    )
    .unwrap();
    conn.execute_batch(made).unwrap();
    conn.execute_batch(include_str!("../own_signs.sql"))
        .unwrap();
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_own_signs)",
        [],
        |row| row.get(0),
    )
    .unwrap()
}

#[test]
fn a_store_takes_the_newer_rule_only_when_an_undo_finds_a_version_that_knows_it() {
    const CHAT: &str = "INSERT INTO harness_runner_session VALUES ('chat');";
    const OF_018: &str = "INSERT INTO cortexkit_schema_version VALUES ('thalamus_head_backup',1);";
    assert!(applied_to(""), "a new installation");
    const OF_017: &str = "INSERT INTO cortexkit_schema_version VALUES ('thalamus_runner',9);";
    let older = format!("{CHAT}{OF_017}");
    assert!(!applied_to(&older), "chats of a version before 0.1.8");
    assert!(applied_to(&format!("{CHAT}{OF_018}")), "chats of 0.1.8");
}

#[tokio::test]
async fn a_chat_keeps_its_older_replies_and_changes_with_the_next_one() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    f.call(
        &binding,
        "session.send",
        json!({"prompt": "hello", "send_id": "one", "plan": worker_plan()}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "first answer");
    f.observe(&reference).await;
    let record = || f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(record().signs_after, None);
    let newest = f.call(&binding, "session.head", json!({})).await.unwrap()["last_ordinal"]
        .as_u64()
        .unwrap();
    assert!(newest >= 2);

    let store = &f.runner.store;
    let lineage = record().lineage;
    assert_eq!(
        store.begin_own_signs(&reference, "another line").unwrap(),
        None
    );
    assert_eq!(record().signs_after, None);
    store
        .content
        .remember_replies(&reference, record().replies());
    assert_eq!(
        store.begin_own_signs(&reference, &lineage).unwrap(),
        Some(newest)
    );
    assert_eq!(record().signs_after, Some(newest));
    assert!(
        store.content.replies(&reference).is_none(),
        "the next read asks the record for the new rule"
    );

    f.call(
        &binding,
        "session.send",
        json!({"prompt": "again", "send_id": "two"}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "second answer");
    f.observe(&reference).await;
    assert_eq!(
        store.begin_own_signs(&reference, &lineage).unwrap(),
        Some(newest),
        "the number never moves"
    );
}
