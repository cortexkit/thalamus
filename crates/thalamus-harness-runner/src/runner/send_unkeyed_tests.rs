use super::*;
use crate::runner::stand_in::{binding_as, fixture, owner, Fixture};

/// Everything a refused send could have left behind: the session's send records and
/// the host's stored messages.
fn traces(f: &Fixture, reference: &str) -> (usize, usize) {
    let sends: Vec<Value> = f.runner.store.read(reference, |tx| tx.sends()).unwrap();
    (sends.len(), f.host.session(|s| s.rows.len()))
}

/// This runner admits no unkeyed send. One from anyone but the session's owner is
/// refused `scope_owner_mismatch`, as llm-runner §9 lets a runner refuse an unkeyed
/// non-owner send, even from a sender the plan names; the owner's own send without
/// its key is refused naming `send_id`. Both come before anything is written: a send
/// that would create the session leaves no session, and one to a running session
/// leaves no send record, no host message and no run. The same sender's keyed send is
/// still taken.
#[tokio::test]
async fn an_unkeyed_send_is_the_owners_malformed_send_and_anyone_elses_mismatch() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    let aft = binding_as("aft");
    let unkeyed = json!({"prompt": "hello", "delivery": ["idle_start"]});
    let refused = f
        .call(&owner(), "session.send", json!({"prompt": "hello"}))
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::INVALID_PARAMS, "{refused:?}");
    assert_eq!(refused.detail.unwrap()["field"], "send_id");
    let refused = f
        .call(&aft, "session.send", unkeyed.clone())
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::SCOPE_OWNER_MISMATCH, "{refused:?}");
    assert!(f.runner.session(&reference).unwrap().is_none());

    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "first", "send_id": "a",
            "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "done");
    f.runner
        .store
        .write(&reference, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.senders =
                serde_json::from_value(json!([{"module": "aft", "idle_start": true}])).unwrap();
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
    f.observe(&reference).await;
    let before = traces(&f, &reference);
    let mut null_key = unkeyed.clone();
    null_key["send_id"] = Value::Null;
    for params in [unkeyed.clone(), null_key] {
        let refused = f
            .call(&aft, "session.send", params.clone())
            .await
            .unwrap_err();
        assert_eq!(
            refused.code,
            errors::SCOPE_OWNER_MISMATCH,
            "{params}: {refused:?}"
        );
        assert_eq!(refused.detail.unwrap()["owner"], json!(owner().principal));
    }
    let refused = f
        .call(&owner(), "session.send", unkeyed.clone())
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::INVALID_PARAMS, "{refused:?}");
    assert_eq!(refused.detail.unwrap()["field"], "send_id");
    assert_eq!(traces(&f, &reference), before);
    assert!(!f.host.session(|s| s.busy), "a refused send started a run");

    let mut keyed = unkeyed;
    keyed["send_id"] = json!("wake-1");
    f.call(&aft, "session.send", keyed).await.unwrap();
    assert_eq!(traces(&f, &reference).0, before.0 + 1);
}
