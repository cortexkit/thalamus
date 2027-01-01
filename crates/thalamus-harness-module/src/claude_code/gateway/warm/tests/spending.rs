//! A warm on a sign-in that costs money asks the spending limits first.
use super::*;
use crate::routing::{Choice, PlacedHold};

/// On a plan whose included use is spent, so that the request is paid beside it.
fn paid_request() -> Arc<KeptRequest> {
    request_on(Some(Choice {
        account_id: "acct-1".to_owned(),
        credential_id: ONE.to_owned(),
        paid_credits: true,
        method: Some("oauth".to_owned()),
        provider: Some("anthropic".to_owned()),
    }))
}

fn hold() -> PlacedHold {
    PlacedHold {
        hold_id: "hold-warm".into(),
        expires_at_ms: START_MS + LONG_MS,
        admission_id: "warm-one".into(),
        owner: None,
        first_step: None,
    }
}

async fn paid(mode: KeepWarm, answer: WarmSpend) -> Rig {
    let rig = rig(mode).await;
    *rig.sessions.spend.lock().unwrap() = Some(answer);
    rig.warmer.real(SESSION, paid_request(), &read_cache());
    rig.clock
        .store(rig.clock_of().unwrap().due(), Ordering::SeqCst);
    rig
}

impl Rig {
    fn sent(&self) -> usize {
        self.provider.received.lock().unwrap().len()
    }

    fn spending(&self) -> Vec<String> {
        self.sessions.spending.lock().unwrap().clone()
    }
}

/// The provider refuses the token once, so the warm goes out twice. Both rows name the one hold,
/// which goes back after them.
#[tokio::test]
async fn a_paid_warm_is_billed_on_its_hold_and_gives_it_back() {
    let rig = paid(KeepWarm::Auto, WarmSpend::Go(Some(hold()))).await;
    let mut refused = answer(0);
    refused.status = 401;
    let replies = [refused, answer(100_000)];
    rig.provider.replies.lock().unwrap().extend(replies);
    rig.fire().await;
    assert_eq!(rig.sent(), 2);
    let asked = format!("asked {ONE} claude-opus-5-5 100000");
    assert_eq!(
        rig.spending(),
        [
            &asked,
            "billed warm-one",
            "billed warm-one",
            "gave back hold-warm"
        ]
    );
    assert_eq!(rig.clock_of().unwrap().warms, 1);
    for row in rig.sessions.billed.lock().unwrap().iter() {
        assert_eq!(row["paid_credits"], true);
    }
}

#[tokio::test]
async fn a_used_up_limit_ends_warming_without_a_request() {
    let rig = paid(KeepWarm::Auto, WarmSpend::Refused).await;
    rig.fire().await;
    assert_eq!(rig.sent(), 0);
    assert!(rig.clock_of().is_none());
    assert_eq!(rig.spending().len(), 1);
}

#[tokio::test]
async fn a_budget_owner_that_does_not_answer_is_asked_again() {
    let rig = paid(KeepWarm::Auto, WarmSpend::Unknown).await;
    rig.fire().await;
    assert_eq!(rig.sent(), 0);
    assert_eq!(rig.clock_of().unwrap().retries, 1);
}

/// The run ends while the limits are asked.
#[tokio::test]
async fn a_warm_that_does_not_go_out_after_all_gives_its_hold_back() {
    let rig = paid(KeepWarm::ToolWaits, WarmSpend::Go(Some(hold()))).await;
    rig.sessions.running.store(true, Ordering::SeqCst);
    rig.sessions.ends_when_seen.store(true, Ordering::SeqCst);
    rig.fire().await;
    assert_eq!(rig.sent(), 0);
    assert_eq!(rig.spending()[1..], ["gave back hold-warm"]);
}

/// Without a choice of routing's, the account is one of the vault's subscriptions.
#[tokio::test]
async fn a_warm_on_an_account_of_the_vault_asks_nothing() {
    let rig = rig_with(KeepWarm::Auto).await;
    *rig.sessions.spend.lock().unwrap() = Some(WarmSpend::Refused);
    rig.provider.replies.lock().unwrap().push_back(answer(10));
    rig.fire().await;
    assert_eq!(rig.sent(), 1);
    assert!(rig.spending().is_empty());
}
