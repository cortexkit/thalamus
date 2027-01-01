//! A turn whose spending was checked for another sign-in or cost than the request that would go
//! out now. Routing says so once; the turn ends with that cause, asks nobody again and leaves
//! the hold of the earlier check alone. `spend_resume::tests` has the turn that comes back from
//! a pause at a spending limit and the first question of a turn.
use super::*;
use crate::routing::PlacedHold;

const CHANGED: &str = "spending_placement_changed";

fn detail() -> Value {
    json!({"reason": CHANGED})
}

fn refusal() -> Value {
    json!({"code": "account_unservable", "detail": detail(),
        "message": "The spending check was for a different key or cost."})
}

/// Give the run of `session` the hold that its earlier check had placed.
fn hold(f: &crate::runner::stand_in::Fixture, session: &str) -> String {
    let run = f.runner.active_run_id(session).unwrap();
    f.runner
        .store
        .write(session, |tx| {
            let mut run = tx.run::<RunRecord>(&run)?.unwrap();
            run.budget_hold = Some(PlacedHold {
                hold_id: "earlier-hold".into(),
                expires_at_ms: 4_000_000_000_000,
                admission_id: "earlier-admission".into(),
                owner: None,
                first_step: None,
            });
            tx.put_run_state(&run.run_id, &run)
        })
        .unwrap();
    run
}

/// The plugin is told to stop, its host's turn fails, and the run ends with the cause.
async fn ends_with_the_cause(
    f: &crate::runner::stand_in::Fixture,
    session: &str,
    run: &str,
    reply: &Value,
) {
    assert_eq!(reply["choice"], Value::Null, "{reply}");
    assert_eq!(
        reply["refused"]["code"], "account_selection_final",
        "{reply}"
    );
    assert_eq!(reply["refused"]["routing_code"], "account_unservable");
    assert_eq!(reply["refused"]["reason"], CHANGED);
    assert!(
        f.runner.store.next_budget_release().unwrap().is_none(),
        "the earlier hold was given back though its check may stand"
    );
    let failed = json!({"type": "unknown", "message": "no account"});
    let ended = fail(f, session, failed).await;
    assert_eq!(ended.run_id, run);
    assert_eq!(ended.state, "error");
    let error = ended.error.unwrap();
    assert_eq!(error["provider_code"], "account_selection_final", "{error}");
    assert_eq!(error["cause"], CHANGED, "{error}");
}

/// An account ran dry in the middle of a turn, and the question for another one is answered with
/// the word.
#[tokio::test]
async fn a_turn_that_looks_for_another_account_ends_when_its_spending_check_no_longer_fits() {
    let (f, session, fake, _, _) = continuation_rig(false, true).await;
    let run = hold(&f, &session);
    exhausted(&f, &session, "a", "c", 1).await;
    *fake.answer.lock().unwrap() = Ok(json!({"kind": "refuse",
        "routing_code": "account_unservable", "detail": detail()}));
    let before = fake.account_requests().len();
    let mut question = continuation_ask();
    question["step"] = json!("main");
    let reply = f.runner.route_account_reply(&session, &question).await;
    assert_eq!(fake.account_requests().len(), before + 1);
    ends_with_the_cause(&f, &session, &run, &reply).await;
}

/// The module restarted in the middle of a turn, and the turn's next step asks anew.
#[tokio::test]
async fn a_turn_ends_after_a_restart_when_its_spending_check_no_longer_fits() {
    let (mut f, session, fake, store, _) = continuation_rig(false, true).await;
    let run = hold(&f, &session);
    f.restart();
    f.runner
        .set_routing(Relay::open(fake.clone(), store, None).unwrap());
    *fake.answer.lock().unwrap() = Err(refusal());
    let before = fake.account_requests().len();
    let mut question = account_for("after-the-restart");
    question["step"] = json!("main");
    question["refusals"] = json!(true);
    let reply = f.runner.route_account_reply(&session, &question).await;
    assert_eq!(fake.account_requests().len(), before + 1);
    ends_with_the_cause(&f, &session, &run, &reply).await;
}

/// A side question is refused at once, for good, and sends nothing.
#[tokio::test]
async fn a_side_question_ends_when_its_spending_check_no_longer_fits() {
    use crate::runner::fork::stand_in::StandInForks;
    use cortexkit_role_llm_runner::ops;

    let f = crate::runner::stand_in::fixture();
    assert!(f.host.forks.set(Arc::new(StandInForks::default())).is_ok());
    let owner = crate::runner::stand_in::owner();
    let session = owner.session_ref().unwrap();
    let mut first = crate::runner::tests::send("hello", "first");
    first["plan"] = crate::runner::tests::worker_plan();
    first["plan"]["fork_callers"] = json!(["prefrontal-core"]);
    f.call(&owner, ops::SESSION_SEND, first).await.unwrap();
    f.handover_finished(&session).await;
    f.host.answer(&f.host.only(), "answer");
    f.observe(&session).await;
    let prepared = f
        .call(&owner, ops::SESSION_FORK_PREPARE, json!({}))
        .await
        .unwrap();
    f.runner.set_fork_tools_on(owner.harness(), true);
    let fake = Fake::new();
    *fake.answer.lock().unwrap() = Err(refusal());
    f.runner
        .set_routing(Relay::open(fake.clone(), f.store.clone(), None).unwrap());
    let ask = json!({"fork_id": prepared["fork_id"], "ask_id": "side", "question": "side",
        "allowed_tools": ["test"]});
    let refused = f
        .call(&owner, ops::SESSION_FORK_ASK, ask)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "fork_account_blocked", "{refused:?}");
    let told = refused.detail.unwrap();
    assert_eq!(told["routing_code"], "account_unservable");
    assert_eq!(fake.account_requests().len(), 1);
}
