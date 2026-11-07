//! Who a route acts for: a session's routes bind its own harness and session, and a
//! route a flow or run carries is never the session's owner. Admission refuses before
//! anything is observed or written.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use std::sync::atomic::Ordering;

/// A session's routes bind its own harness and session, the identity its compaction route
/// binds, whether or not its plan names a compaction provider.
#[tokio::test]
async fn a_sessions_bind_is_its_own_harness_and_session() {
    let f = fixture();
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "hi", "send_id": "s1"}),
    )
    .await
    .unwrap();
    let session = f
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap();
    let bind = session.session_bind();
    assert_eq!(
        (
            bind.identity.harness.as_str(),
            bind.identity.session.as_str()
        ),
        (session.harness.as_str(), session.session.as_str()),
        "the identity compaction_route binds"
    );
}

fn writes(f: &Fixture) -> (u64, u64) {
    (
        f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
        // Read after this call's own two statements, so that counting does not itself
        // change the store's change count.
        f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
    )
}

async fn refused_without_effects(f: &Fixture, binding: &Binding, method: &str, params: Value) {
    let observed = f.host.observations.load(Ordering::SeqCst);
    let before = writes(f);
    let error = if method == "session.subscribe" {
        f.runner.subscribe(binding, &params).await.err()
    } else {
        f.call(binding, method, params).await.err()
    };
    assert_eq!(
        f.host.observations.load(Ordering::SeqCst),
        observed,
        "a refused session operation observed the host: {method}"
    );
    assert_eq!(
        writes(f),
        before,
        "a refused session operation wrote: {method}"
    );
    assert_eq!(
        error
            .expect("a forbidden session operation was accepted")
            .code,
        errors::SCOPE_OWNER_MISMATCH,
        "{method}"
    );
}

async fn refused_reads(f: &Fixture, binding: &Binding, run_id: &Value) {
    for (method, params) in [
        ("session.read", json!({})),
        ("session.head", json!({})),
        ("session.resolve", json!({"tag": "\u{a7}1\u{a7}"})),
        ("session.subscribe", json!({"from": "start"})),
        ("run.status", json!({"run_id": run_id})),
        ("run.result", json!({"run_id": run_id})),
        ("run.tool_calls", json!({"run_id": run_id})),
        ("send.status", json!({"send_id": "first"})),
    ] {
        refused_without_effects(f, binding, method, params).await;
    }
}

/// A route a flow or run carries acts for that flow or run, never as the scope's owner,
/// even when it attests the owner's own principal: it may neither read nor act on the
/// owner's session, and nothing is observed or written for it. The same principal on a
/// plain route is still the owner.
#[tokio::test]
async fn the_owners_principal_on_a_flow_or_run_route_is_not_the_owner() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("hello there", "first"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "general kenobi");
    for (flow_id, run_id) in [(Some("flow-1"), None), (None, Some("run-1"))] {
        let mut carried = owner();
        let attributes = &mut carried.stamp.as_mut().unwrap().attributes;
        attributes.flow_id = flow_id.map(str::to_owned);
        attributes.run_id = run_id.map(str::to_owned);
        refused_reads(&f, &carried, &reply["run_id"]).await;
        for (method, params) in [
            (
                "session.send",
                json!({"send_id": "carried", "prompt": "hi"}),
            ),
            ("run.cancel", json!({"run_id": reply["run_id"]})),
            ("session.refresh", json!({})),
        ] {
            refused_without_effects(&f, &carried, method, params).await;
        }
    }
    f.call(&owner(), "session.head", json!({}))
        .await
        .expect("the owner on a plain route reads its session");
}

/// Every `run.cancel` admission lets through logs one line naming the session, the caller,
/// the run it named and the answer, whether it stopped a run or named one that isn't
/// running, so a Stop that named the wrong run can be told from one that never arrived. A
/// caller admission refuses never reaches it; the caller sees that refusal by code.
#[tokio::test]
async fn every_run_cancel_logs_the_run_it_named_and_the_answer() {
    let (lines, _guard) = crate::logging::tests::Lines::of(&["run.cancel"]);
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("hello there", "first"))
        .await
        .unwrap();
    let running = reply["run_id"].as_str().unwrap().to_owned();
    f.call(
        &owner(),
        "run.cancel",
        json!({"run_id": "run_not_this_one"}),
    )
    .await
    .unwrap();
    f.call(&owner(), "run.cancel", json!({"run_id": running}))
        .await
        .unwrap();
    let logged: Vec<(String, String)> = lines
        .taken()
        .into_iter()
        .map(|line| {
            assert_eq!(line.target, "runner", "{line:?}");
            assert_eq!(
                line.fields["session"],
                owner().session_ref().unwrap(),
                "{line:?}"
            );
            assert!(line.fields.contains_key("caller"), "{line:?}");
            (
                line.fields["run_id"].clone(),
                line.fields["outcome"].clone(),
            )
        })
        .collect();
    assert_eq!(
        logged,
        [
            ("run_not_this_one".to_owned(), "not_active".to_owned()),
            (running, "ack".to_owned()),
        ]
    );
}
