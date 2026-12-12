//! Data that must remain readable when the runner is reopened.
use super::*;
use crate::runner::stand_in::{fixture, owner};
#[tokio::test]
async fn a_store_holding_a_signed_floor_is_opened_and_its_session_served() {
    let mut f = fixture();
    let mut params = send("hello", "first");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await.unwrap();
    f.host.answer(&f.host.only(), "answer");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    f.store
        .with_conn(|conn| {
            conn.execute(
                "INSERT OR REPLACE INTO harness_runner_signed_floor VALUES (?1,'m0002',2,'sha256:rollback-check')",
                [&reference],
            )
        })
        .unwrap();
    // A start over that store.
    f.restart();
    let session = f
        .runner
        .session(&reference)
        .unwrap_or_else(|refusal| panic!("the session can't be read: {refusal:?}"))
        .expect("the session");
    assert_eq!(session.session, "s1");
    let baseline = f
        .call(&owner(), "session.baseline", json!({}))
        .await
        .unwrap_or_else(|refusal| panic!("the session isn't served: {refusal:?}"));
    assert!(baseline["baseline"].is_object(), "{baseline}");
    f.call(&owner(), "session.send", send("again", "second"))
        .await
        .unwrap_or_else(|refusal| panic!("the session takes no send: {refusal:?}"));
    // Its writes leave the floor where it was.
    let kept: i64 = f
        .store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM harness_runner_signed_floor WHERE session_ref=?1",
                [&reference],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(kept, 1);
}

#[tokio::test]
async fn a_store_holding_a_tool_catalog_is_opened_and_the_catalog_preserved() {
    let mut f = fixture();
    let mut params = send("hello", "first");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await.unwrap();
    f.host.answer(&f.host.only(), "answer");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    f.store.with_conn(|conn| {
        conn.execute(
            "INSERT OR REPLACE INTO harness_runner_tool_catalog VALUES (?1,'aft',0,?2,'new-digest')",
            rusqlite::params![reference, r#"{"params":{},"composition":{}}"#],
        )
    }).unwrap();
    f.restart();
    let baseline = f
        .call(&owner(), "session.baseline", json!({}))
        .await
        .unwrap();
    assert!(baseline["baseline"].is_object(), "{baseline}");
    f.call(&owner(), "session.send", send("again", "second"))
        .await
        .unwrap();
    let digest: String = f.store.with_conn(|conn| {
        conn.query_row(
            "SELECT digest FROM harness_runner_tool_catalog WHERE session_ref=?1 AND provider='aft'",
            [&reference], |row| row.get(0),
        )
    }).unwrap();
    assert_eq!(digest, "new-digest");
}
