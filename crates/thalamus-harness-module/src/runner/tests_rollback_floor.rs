//! A session record carrying a signed floor, as this build stores it, read by a build from
//! before floors existed. The record keeps the member only when it is set, so a rollback
//! build meets it exactly on the sessions whose tools changed. This file uses only what
//! that build has, so the same test runs against it: the floor must not make the record
//! unreadable, which would leave the rollback serving no session.
use super::*;
use crate::runner::stand_in::{fixture, owner};

/// The floor this build writes, by its stored form.
const STORED_FLOOR: &str =
    r#"{"through_mid":"m0002","through_ordinal":2,"tools_digest":"sha256:rollback-check"}"#;

#[tokio::test]
async fn a_record_with_a_signed_floor_is_read_and_served() {
    let f = fixture();
    let mut params = send("hello", "first");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await.unwrap();
    f.host.answer(&f.host.only(), "answer");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    let changed = f
        .store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE harness_runner_session SET record=json_set(record,'$.signed_floor',json(?2)) WHERE session_ref=?1",
                rusqlite::params![reference, STORED_FLOOR],
            )
        })
        .unwrap();
    assert_eq!(changed, 1);
    let session = f
        .runner
        .session(&reference)
        .unwrap_or_else(|refusal| panic!("a record with a floor can't be read: {refusal:?}"))
        .expect("the session");
    assert_eq!(session.session, "s1");
    // The session is served: its baseline reads, and a turn runs on it.
    let baseline = f
        .call(&owner(), "session.baseline", json!({}))
        .await
        .unwrap_or_else(|refusal| panic!("a session with a floor isn't served: {refusal:?}"));
    assert!(baseline["baseline"].is_object(), "{baseline}");
    f.call(&owner(), "session.send", send("again", "second"))
        .await
        .unwrap_or_else(|refusal| panic!("a session with a floor takes no send: {refusal:?}"));
}
