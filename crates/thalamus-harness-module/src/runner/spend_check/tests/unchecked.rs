use super::claude_gate::{claude_rig, digest};
use super::resume::{settle, trigger, trigger_id};
use super::*;
use crate::routing::BudgetCatalog;

const UNAVAILABLE: &str = "spend_check_unavailable";

#[tokio::test(start_paused = true)]
async fn spend_check_routing_continuation_reuses_its_unanswered_selection() {
    use cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE;

    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.f.runner.set_spend_check_waits(true);
    rig.first_step().await;
    *rig.fake.capabilities.lock().unwrap() = Some([ACCOUNT_CONTINUE.into()].into());
    rig.ask(&json!({"op":"report","sequence":1,"report":{
        "outcome":"exhausted","account_id":"a","credential_id":"key-a",
        "window":"5h","pool":"opus","resets_at":9_000_000,"retry_after_s":60
    }}))
    .await;
    *rig.fake.answer.lock().unwrap() = Err(json!({"code":UNAVAILABLE}));
    let mut ask = request("continuation-wait");
    ask["mode"] = json!("continue");
    assert_eq!(rig.ask(&ask).await["refused"]["routing_code"], UNAVAILABLE);
    let original = rig.fake.account_requests()[1].clone();
    assert_eq!(original["mode"], "continue");
    assert!(original["selection_id"].is_string());
    rig.f.clock.fetch_add(2_000, SeqCst);
    rig.f.runner.schedule_spend_reask(&rig.session).unwrap();
    rig.fake.account_asks(3).await;
    assert_eq!(rig.fake.account_requests()[2], original);
    assert_eq!(rig.stored().budget_hold.unwrap().hold_id, "hold-a");
}

#[tokio::test(start_paused = true)]
async fn spend_check_opencode_held_step_is_not_sent_while_the_tracker_is_away() {
    held_step_is_not_sent(host::OPENCODE2).await;
}

#[tokio::test(start_paused = true)]
async fn spend_check_pi_held_step_is_not_sent_while_the_tracker_is_away() {
    held_step_is_not_sent(host::PI).await;
}

async fn held_step_is_not_sent(harness: &str) {
    let mut owner = stand_in::owner();
    owner.identity.harness = harness.into();
    let rig = Rig::start(owner, false, true).await;
    rig.f.runner.set_spend_check_waits(true);
    rig.first_step().await;
    *rig.fake.budget_catalog.lock().unwrap() = BudgetCatalog::Away;
    rig.fake.budget_missing.store(true, SeqCst);
    let answer = rig.main("two").await;
    assert!(
        answer["choice"].is_null(),
        "{harness} was given permission to send: {answer}"
    );
    assert_eq!(answer["refused"]["routing_code"], UNAVAILABLE, "{harness}");
    assert!(answer["refused"].get("spend_limit").is_none());
}

#[tokio::test(start_paused = true)]
async fn spend_check_paid_step_with_no_estimate_or_hold_still_waits() {
    let rig = Rig::start_on(stand_in::owner(), false, false, |fake| {
        fake.answer.lock().unwrap().as_mut().unwrap()["account"]["method"] = json!("apikey");
    })
    .await;
    rig.f.runner.set_spend_check_waits(true);
    *rig.fake.budget_catalog.lock().unwrap() = BudgetCatalog::Away;
    rig.fake.budget_missing.store(true, SeqCst);
    assert_eq!(
        rig.main("first-step").await["refused"]["routing_code"],
        UNAVAILABLE
    );
    let status = rig
        .f
        .call(&rig.owner, "run.status", json!({"run_id":rig.run}))
        .await
        .unwrap();
    assert_eq!(status["deadline_ms"], rig.f.runner.now() + 60_000);
}

#[tokio::test(start_paused = true)]
async fn spend_check_goes_on_without_a_limit_or_a_supporting_tracker() {
    for (catalog, heard_none) in [
        (BudgetCatalog::Away, true),
        (BudgetCatalog::NotOffered, false),
    ] {
        let rig = Rig::start(stand_in::owner(), false, true).await;
        rig.f.runner.set_spend_check_waits(true);
        rig.first_step().await;
        if heard_none {
            *rig.fake.verdict_reply.lock().unwrap() =
                Ok(json!({"decision":"allow","limits":"none"}));
            assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
            rig.counted("step-two");
        }
        *rig.fake.budget_catalog.lock().unwrap() = catalog;
        rig.fake.budget_missing.store(true, SeqCst);
        assert_eq!(rig.main("three").await["choice"]["credential_id"], "key-a");
        assert!(!rig.stored().is_spend_paused());
    }
}

#[tokio::test(start_paused = true)]
async fn spend_check_an_outage_does_not_replace_a_limit_pause_or_its_card() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.f.runner.set_spend_check_waits(true);
    rig.pause().await;
    let parked = || async {
        rig.f
            .call(&rig.owner, "run.status", json!({"run_id":rig.run}))
            .await
            .unwrap()
    };
    let first = parked().await;
    assert_eq!(first["spend_limit"]["card_id"], "card-a");
    *rig.fake.budget_catalog.lock().unwrap() = BudgetCatalog::Away;
    *rig.fake.verdict_reply.lock().unwrap() = Err(CallFailure::Unreachable);
    for delay in [30_000, 60_000, 120_000] {
        let asked = rig.calls("budget.verdict").len();
        rig.f.clock.fetch_add(delay, SeqCst);
        rig.f.runner.schedule_spend_reask(&rig.session).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while rig.calls("budget.verdict").len() == asked {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let answer = parked().await;
        assert_eq!(answer["awaits"], first["awaits"]);
        assert_eq!(answer["spend_limit"], first["spend_limit"]);
    }
}

#[tokio::test(start_paused = true)]
async fn spend_check_resumed_paid_step_keeps_its_hold_and_payer_row() {
    use crate::runner::spend_check::Answer;

    let rig = claude_rig(true).await;
    rig.f.runner.set_spend_check_waits(true);
    rig.f.host.restart_waits_for_step.store(true, SeqCst);
    let first = digest("first");
    rig.claude_admit(&first, false).await;
    assert!(matches!(
        rig.f
            .runner
            .check_claude_spend(&rig.session, &rig.run, &first, Some("key-a"))
            .await,
        Answer::Forward {
            step_token: Some(_)
        }
    ));
    let placement = rig.stored().budget_hold.unwrap();
    rig.gate_predecessor_on(1, "opus");
    *rig.fake.budget_catalog.lock().unwrap() = BudgetCatalog::Away;
    *rig.fake.verdict_reply.lock().unwrap() = Err(CallFailure::Unreachable);
    let later = digest("later");
    assert!(!matches!(
        rig.f
            .runner
            .check_claude_spend(&rig.session, &rig.run, &later, Some("key-a"))
            .await,
        Answer::Forward { .. }
    ));
    assert_eq!(rig.stored().budget_hold.as_ref(), Some(&placement));

    *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow","limits":"set"}));
    rig.f.clock.fetch_add(2_000, SeqCst);
    rig.f.runner.schedule_spend_reask(&rig.session).unwrap();
    settle(&rig, || !rig.stored().is_spend_paused()).await;
    trigger(&rig).await;
    rig.f
        .runner
        .confirm_restart_step(&rig.session, &[&trigger_id(&rig)])
        .await
        .unwrap();
    let replacement = digest("replacement");
    let Answer::Forward {
        step_token: Some(token),
    } = rig
        .f
        .runner
        .check_claude_spend(&rig.session, &rig.run, &replacement, Some("key-a"))
        .await
    else {
        panic!("the replay must use the held step")
    };
    assert_eq!(rig.stored().budget_hold.as_ref(), Some(&placement));
    let mut report = crate::payer::report::stand_in("checked-step", "primary", "completed");
    report["credential_id"] = json!("key-a");
    report["step_token"] = json!(token);
    rig.f
        .runner
        .take_gateway_report(&rig.session, report, Some(&rig.run));
    let rows = rig
        .f
        .runner
        .store
        .read(&rig.session, |tx| tx.payer_outbox(10))
        .unwrap();
    let paid: Vec<_> = rows
        .into_iter()
        .filter(|(_, row)| row.attempt_id == "checked-step")
        .collect();
    assert_eq!(paid.len(), 1);
    assert_eq!(
        paid[0].1.admission_id.as_deref(),
        Some(placement.admission_id.as_str())
    );
    assert!(rig.f.runner.store.next_budget_release().unwrap().is_none());
}
