//! Retiring a session's lifetime.
use super::*;
use crate::runner::stand_in::{fixture, owner};

/// Two callers that both read the session before either expired it (the sweep, and a
/// send that arrived meanwhile) retire its lifetime once. The second finds the cleanup
/// the first started, inside its own removal transaction, and leaves the session as the
/// first retired it instead of retiring it again.
#[tokio::test]
async fn a_lifetime_two_callers_both_saw_live_is_retired_once() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello there", "first"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "general kenobi");
    f.call(&owner(), "session.read", json!({})).await.unwrap();
    let key = owner().session_ref().unwrap();
    let live = f.runner.session(&key).unwrap().unwrap();
    let mut first = live.clone();
    f.runner.retire(&key, &mut first, 1_000).unwrap();
    let retired = f.runner.session(&key).unwrap().unwrap();
    assert_eq!(retired.expired_at, Some(1_000));
    let mut second = live.clone();
    f.runner
        .retire(&key, &mut second, 2_000)
        .expect("the second retirement failed");
    let after = f.runner.session(&key).unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(&after).unwrap(),
        serde_json::to_value(&retired).unwrap(),
        "the lifetime was retired a second time"
    );
}
