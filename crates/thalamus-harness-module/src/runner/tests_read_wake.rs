//! Reads that wake a parked host. A read is not activity for a session's expiry
//! (llm-runner §9.1): waking the host to answer it leaves the session's `last_activity`,
//! and so when it expires, as it was.
use super::*;
use crate::runner::stand_in::{fixture, owner};

/// A session with retention, its first turn answered, parked as an idle host is, its
/// last activity `ago_ms` before now. Returns its reference and that last activity.
async fn parked_with_retention(f: &crate::runner::stand_in::Fixture, ago_ms: u64) -> (String, u64) {
    let mut sent = send("hello", "kept");
    sent["retention"] = json!(3600);
    f.call(&owner(), "session.send", sent).await.unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    f.host.answer(&f.host.only(), "answer");
    f.observe(&key).await;
    let mut session = f.runner.session(&key).unwrap().unwrap();
    let last_activity = f.runner.now().saturating_sub(ago_ms);
    session.last_activity = last_activity;
    session.parked = true;
    f.runner
        .store
        .write(&key, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    (key, last_activity)
}

#[tokio::test]
async fn a_head_or_history_read_that_wakes_a_parked_host_leaves_the_expiry_as_it_was() {
    for method in ["session.head", "session.history"] {
        let f = fixture();
        let (key, last_activity) = parked_with_retention(&f, 1_000_000).await;
        let before = f.runner.session(&key).unwrap().unwrap();
        let expires_at = before.last_activity + 3_600_000;
        f.call(&owner(), method, json!({}))
            .await
            .unwrap_or_else(|refusal| panic!("{method} was refused: {refusal:?}"));
        let after = f.runner.session(&key).unwrap().unwrap();
        assert!(!after.parked, "{method} didn't wake the host");
        assert_eq!(
            after.last_activity,
            last_activity,
            "{method} counted as activity: the session now expires at {} rather than {expires_at}",
            after.last_activity + 3_600_000
        );
    }
}
