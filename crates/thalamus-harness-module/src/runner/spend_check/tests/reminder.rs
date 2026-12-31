//! The step that a reminder to answer the person adds to a turn: it is asked about like any
//! other, but it files no card and never makes the turn wait.
use super::*;

/// The run's reminder has been sent, and its step has not asked for an account yet.
fn reminded(rig: &Rig) {
    rig.f
        .runner
        .store
        .write(&rig.session, |tx| {
            let mut run: Value = tx.run_state(&rig.run)?.unwrap();
            run["reminded"] = json!({"send_id": "answer-check", "after_reply": 1_000, "at": 1});
            let run: RunRecord = serde_json::from_value(run).unwrap();
            tx.put_run_state(&rig.run, &run)
        })
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_plugins_reminder_step_is_checked_and_never_waits() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.first_step().await;
    reminded(&rig);
    let asked = rig.fake.account_requests().len();
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    let [allowed] = rig.calls("budget.verdict").try_into().unwrap();
    assert_eq!(allowed["card"], "never");
    assert_eq!(allowed["est_cost_nanos"], 86_000);

    *rig.fake.verdict_reply.lock().unwrap() = Ok(refused());
    assert_eq!(rig.main("three").await, ended());
    let calls = rig.calls("budget.verdict");
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1]["card"], "never");
    assert!(!rig.stored().is_spend_paused());
    // The reminder stays with its turn's account.
    assert_eq!(rig.fake.account_requests().len(), asked);
}
