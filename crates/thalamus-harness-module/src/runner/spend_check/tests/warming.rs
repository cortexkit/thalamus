//! A request that only keeps a chat's cache alive, on a sign-in that costs money.
use super::claude_gate::claude_rig;
use super::*;
use crate::routing::Choice;
use crate::runner::spend_check::WarmSpend;
use cortexkit_role_budget::{BUDGET_RUN_APPROVAL_CAPABILITY, BUDGET_UNPRICED_CAPABILITY};

pub(super) async fn ask(rig: &Rig, method: &str, cached_tokens: Option<u64>) -> WarmSpend {
    ask_on(rig, method, false, cached_tokens).await
}

async fn ask_on(
    rig: &Rig,
    method: &str,
    paid_credits: bool,
    cached_tokens: Option<u64>,
) -> WarmSpend {
    let choice = Choice {
        account_id: "a".into(),
        credential_id: "key-a".into(),
        paid_credits,
        method: Some(method.into()),
        provider: Some("anthropic".into()),
    };
    rig.pricing.no_request_waits.store(true, SeqCst);
    rig.f
        .runner
        .ask_warm_spend(&rig.session, &choice, "anthropic", "opus", cached_tokens)
        .await
}

fn owner_lists(rig: &Rig, capability: &str) {
    let mut lists = rig.fake.budget_lists.lock().unwrap();
    lists.insert(capability.into());
}

/// The chat's run has a hold of its own. The warm is no step of it, so it gets another one, and
/// an approval for the run doesn't cover it.
#[tokio::test(start_paused = true)]
async fn a_warm_has_a_hold_of_its_own_that_its_row_names_and_that_goes_back() {
    let rig = claude_rig(true).await;
    owner_lists(&rig, BUDGET_RUN_APPROVAL_CAPABILITY);
    *rig.fake.verdict_reply.lock().unwrap() =
        Ok(json!({"decision":"allow","hold_id":"hold-warm","hold_expires_at_ms":9_000_000}));
    let WarmSpend::Go(Some(hold)) = ask(&rig, "apikey", Some(40_000)).await else {
        panic!("a limit applies and has room");
    };
    assert_eq!(hold.hold_id, "hold-warm");
    ask(&rig, "apikey", Some(80_000)).await;
    let asked = rig.calls("budget.verdict");
    assert_eq!(asked.len(), 2);
    assert_eq!(asked[0]["request_id"], hold.admission_id);
    assert!(hold.admission_id.starts_with("warm-"));
    assert_ne!(asked[1]["request_id"], asked[0]["request_id"]);
    assert_eq!(asked[0]["credential_id"], "key-a");
    assert_eq!(asked[0]["card"], "never");
    for absent in ["hold_id", "run_id"] {
        assert!(asked[0].get(absent).is_none(), "{absent}");
    }
    let price = |ask: &Value| ask["est_cost_nanos"].as_u64().unwrap();
    assert!(price(&asked[0]) > 0);
    assert_eq!(price(&asked[1]), 2 * price(&asked[0]));

    let report = crate::payer::report::stand_in("warm-row", "keep_warm", "completed");
    let runner = &rig.f.runner;
    runner.take_warm_report(&rig.session, report, None, Some(&hold.admission_id));
    let stamped: Option<String> = runner
        .store
        .snapshot(&rig.session, |tx| {
            tx.tx.query_row(
                "SELECT json_extract(row,'$.admission_id') FROM harness_runner_payer_outbox
                 WHERE attempt_id='warm-row'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(stamped.as_ref(), Some(&hold.admission_id));
    assert!(runner.store.next_budget_release().unwrap().is_none());
    runner.give_back_warm_hold(&rig.session, &hold);
    let owed = runner.store.next_budget_release().unwrap().unwrap();
    assert_eq!(owed.hold_id, "hold-warm");
    assert_eq!(owed.ended_run_id, None);
}

#[tokio::test(start_paused = true)]
async fn a_warm_on_a_subscription_asks_nothing() {
    let rig = claude_rig(false).await;
    for method in ["oauth", "chatgpt", "antigravity"] {
        assert_eq!(ask(&rig, method, Some(40_000)).await, WarmSpend::Go(None));
    }
    assert!(rig.calls("budget.verdict").is_empty());
    // The plan's included use is spent, and what it covers no more is paid beside it.
    ask_on(&rig, "oauth", true, Some(40_000)).await;
    assert_eq!(rig.calls("budget.verdict").len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_used_up_limit_refuses_a_warm_and_silence_is_told_apart() {
    let rig = claude_rig(false).await;
    for denial in [refused(), pending()] {
        *rig.fake.verdict_reply.lock().unwrap() = Ok(denial);
        assert_eq!(ask(&rig, "apikey", Some(40_000)).await, WarmSpend::Refused);
    }
    *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow"}));
    assert_eq!(ask(&rig, "apikey", Some(40_000)).await, WarmSpend::Go(None));
    // Its owner doesn't have to say how long it keeps a hold.
    *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow","hold_id":"open"}));
    let open = ask(&rig, "apikey", Some(40_000)).await;
    assert!(matches!(open, WarmSpend::Go(Some(hold)) if hold.hold_id == "open"));
    let _stalled = rig.stall_owner();
    assert_eq!(ask(&rig, "apikey", Some(40_000)).await, WarmSpend::Unknown);
}

#[tokio::test(start_paused = true)]
async fn spend_check_warming_skips_an_outage_instead_of_stopping_at_a_limit() {
    let rig = claude_rig(false).await;
    rig.f.runner.set_spend_check_waits(true);
    *rig.fake.budget_catalog.lock().unwrap() = crate::routing::BudgetCatalog::Away;
    rig.fake.budget_missing.store(true, SeqCst);
    assert_eq!(ask(&rig, "apikey", Some(40_000)).await, WarmSpend::Unknown);
    assert!(!rig.f.runner.stopped_at_spending_limit(&rig.session));
}

#[tokio::test(start_paused = true)]
async fn spend_check_warming_skips_an_unanswered_check_even_when_a_step_can_go_on() {
    let rig = claude_rig(false).await;
    rig.f.runner.set_spend_check_waits(true);
    *rig.fake.budget_catalog.lock().unwrap() = crate::routing::BudgetCatalog::NotOffered;
    rig.fake.budget_missing.store(true, SeqCst);
    assert_eq!(ask(&rig, "apikey", Some(40_000)).await, WarmSpend::Unknown);
    assert!(!rig.f.runner.stopped_at_spending_limit(&rig.session));
}

#[tokio::test(start_paused = true)]
async fn spend_check_warming_uses_readable_verdicts_with_waits_enabled() {
    let rig = claude_rig(false).await;
    rig.f.runner.set_spend_check_waits(true);
    *rig.fake.verdict_reply.lock().unwrap() = Ok(refused());
    assert_eq!(ask(&rig, "apikey", Some(40_000)).await, WarmSpend::Refused);
    rig.fake.budget_missing.store(false, SeqCst);
    *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow","limits":"set"}));
    assert_eq!(ask(&rig, "apikey", Some(40_000)).await, WarmSpend::Go(None));
}

/// A warming that an older build saved doesn't say how much its warms read.
#[tokio::test(start_paused = true)]
async fn a_warm_of_unknown_size_asks_without_an_amount_if_the_owner_reads_that() {
    let rig = claude_rig(false).await;
    *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow"}));
    assert_eq!(ask(&rig, "apikey", None).await, WarmSpend::Unknown);
    assert!(rig.calls("budget.verdict").is_empty());
    owner_lists(&rig, BUDGET_UNPRICED_CAPABILITY);
    assert_eq!(ask(&rig, "apikey", None).await, WarmSpend::Go(None));
    let asked = rig.calls("budget.verdict");
    assert_eq!(asked.len(), 1);
    assert!(asked[0].get("est_cost_nanos").is_none());
}
