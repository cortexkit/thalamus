//! A store that a build keeping signed floors opened, read by a build from before floors:
//! the floor's chain and table are ones it doesn't know, which it ignores, so it opens the
//! store and serves the session. This file uses only what that build has, and creates the
//! chain itself, so the same test runs against it.
use super::*;
use crate::runner::stand_in::{fixture, owner};

/// The signed floor's chain as the build that keeps floors applies it.
const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: 1,
    statements: "CREATE TABLE harness_runner_signed_floor (session_ref TEXT PRIMARY KEY, through_mid TEXT NOT NULL CHECK(length(through_mid)>0), through_ordinal INTEGER NOT NULL CHECK(through_ordinal>=0), tools_digest TEXT NOT NULL) WITHOUT ROWID;",
}];

#[tokio::test]
async fn a_store_holding_a_signed_floor_is_opened_and_its_session_served() {
    let mut f = fixture();
    let mut params = send("hello", "first");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await.unwrap();
    f.host.answer(&f.host.only(), "answer");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    f.store.migrate("runner_signed_floor", MIGRATIONS).unwrap();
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

/// Apply the `runner_tool_catalogs` migration directly so the same test compiles
/// on an older runner that lacks the catalog discovery store helpers.
#[tokio::test]
async fn reconcile_discovery_namespace_is_ignored_by_an_older_runner() {
    let mut f = fixture();
    let mut params = send("hello", "first");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await.unwrap();
    f.host.answer(&f.host.only(), "answer");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    f.store
        .migrate(
            "runner_tool_catalogs",
            &[cortexkit_store::Migration {
                version: 1,
                statements: include_str!("store/tool_catalogs.sql"),
            }],
        )
        .unwrap();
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
