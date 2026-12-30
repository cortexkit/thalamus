//! An approval that an ended run left open goes away, whichever way the run ended.
use super::*;
use crate::routing::{tests::Fake, CallFailure};
use std::sync::atomic::Ordering::SeqCst;
use tokio::sync::oneshot;

struct Paused {
    f: stand_in::Fixture,
    owner: Binding,
    fake: Arc<Fake>,
    relay: Arc<Relay>,
    session: String,
    run: String,
    /// The question that the approval answers.
    card: String,
}

fn pending() -> Value {
    json!({"decision":"pending", "card_id":"card-a", "limit":{"scope":"overall",
        "period":"month", "limit_nanos":80_000, "spent_nanos":80_000, "resets_at_ms":2_000_000}})
}

impl Paused {
    /// A run whose first step waits for the approval that the runner asked for.
    async fn start() -> Self {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let session = owner.session_ref().unwrap();
        let fake = Fake::new();
        let relay = Relay::open(fake.clone(), f.store.clone(), None).unwrap();
        f.runner.set_routing(relay.clone());
        f.runner.set_spend_check_waits(true);
        f.call(
            &owner,
            "session.send",
            json!({"send_id":"card-test", "prompt":"hello",
                "model":{"provider":"anthropic","model":"opus"}}),
        )
        .await
        .unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        *fake.answer.lock().unwrap() =
            Ok(json!({"account":{"account_id":"a","credential_id":"a-key","method":"apikey"}}));
        *fake.verdict_reply.lock().unwrap() = Ok(pending());
        let reply = f
            .runner
            .route_account_reply(
                &session,
                &json!({"op":"account_for", "provider":"anthropic", "model":"opus",
                    "request_id":"first", "step":"main", "refusals":true}),
            )
            .await;
        assert_eq!(reply["refused"]["routing_code"], "spend_limit", "{reply}");
        let run = f.runner.admitted_run(&session).unwrap().unwrap();
        let card = run.restart.as_ref().unwrap().open_card().unwrap();
        assert_eq!(card.0, "astrocyte");
        let card = card.1.to_owned();
        assert!(f.runner.store.next_card_withdrawal().unwrap().is_none());
        Self {
            run: run.run_id,
            f,
            owner,
            fake,
            relay,
            session,
            card,
        }
    }

    async fn cancel(&self) {
        let answer = self
            .f
            .call(&self.owner, "run.cancel", json!({"run_id": self.run}))
            .await
            .unwrap();
        assert_eq!(answer, "ack");
        let run = self
            .f
            .runner
            .store
            .read(&self.session, |tx| tx.run_state::<RunRecord>(&self.run));
        assert_eq!(run.unwrap().unwrap().state, "cancelled");
    }

    async fn work(&self) -> Option<Duration> {
        withdraw_once(&self.f.runner.store, &self.relay, &self.f.runner.clock)
            .await
            .unwrap()
    }

    fn sent(&self, method: &str) -> Vec<(String, Value)> {
        self.fake
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, sent, _)| sent == method)
            .map(|(module, _, body)| (module.clone(), body.clone()))
            .collect()
    }

    fn withdrawals(&self) -> Vec<(String, Value)> {
        self.sent("budget.withdraw")
    }

    fn owed(&self) -> Option<String> {
        self.f
            .runner
            .store
            .next_card_withdrawal()
            .unwrap()
            .map(|work| work.request_id)
    }
}

#[tokio::test]
async fn card_withdrawal_is_owed_when_a_spend_paused_run_is_interrupted() {
    let paused = Paused::start().await;
    paused
        .f
        .call(
            &paused.owner,
            "session.send",
            json!({
                "send_id":"replacement", "prompt":"different work", "delivery":"interrupt"
            }),
        )
        .await
        .unwrap();
    let run = paused
        .f
        .runner
        .store
        .read(&paused.session, |tx| tx.run_state::<RunRecord>(&paused.run))
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "cancelled");
    assert_eq!(paused.owed().as_deref(), Some(paused.card.as_str()));
    assert!(paused.withdrawals().is_empty());
}

#[tokio::test]
async fn card_withdrawal_follows_a_cancelled_run_until_an_answer_can_be_read() {
    let paused = Paused::start().await;
    let asked = paused.sent("budget.verdict").len();
    paused.cancel().await;
    // The run is over although nobody has been told yet.
    assert!(paused.withdrawals().is_empty());
    assert_eq!(paused.owed().as_ref(), Some(&paused.card));

    let sent = ("astrocyte".to_owned(), json!({"request_id": paused.card}));
    for unreadable in [
        Ok(json!({"withdrawn": "maybe"})),
        Err(CallFailure::Unreachable),
        Err(CallFailure::Daemon(json!({"code": "module_warming"}))),
    ] {
        let before = paused.withdrawals().len();
        *paused.fake.budget_withdraw_reply.lock().unwrap() = unreadable;
        assert_eq!(paused.work().await, Some(Duration::ZERO));
        assert_eq!(paused.withdrawals().len(), before + 1);
        assert_eq!(paused.withdrawals()[before], sent);
        // It waits a while before it asks again.
        assert!(paused.work().await.unwrap() > Duration::ZERO);
        assert_eq!(paused.withdrawals().len(), before + 1);
        paused.f.clock.fetch_add(600_000, SeqCst);
    }
    // Answered already counts, too: the run asks nothing more.
    *paused.fake.budget_withdraw_reply.lock().unwrap() = Ok(json!({"withdrawn": false}));
    paused.work().await;
    assert_eq!(paused.withdrawals().len(), 4);
    assert_eq!(paused.owed(), None);
    assert_eq!(paused.work().await, None);
    assert_eq!(paused.sent("budget.verdict").len(), asked);
}

#[tokio::test]
async fn card_withdrawal_falls_back_when_the_runs_scope_has_ended() {
    let paused = Paused::start().await;
    paused.cancel().await;
    let scope = crate::native_tools::tests::scope();
    paused
        .f
        .runner
        .store
        .write(&paused.session, |tx| {
            tx.owe_card_withdrawal("astrocyte", &paused.card, Some(&scope))
        })
        .unwrap();
    paused.fake.scope_ended.store(true, SeqCst);
    paused.work().await;
    assert_eq!(paused.withdrawals().len(), 1);
    assert_eq!(paused.owed(), None);
}

#[tokio::test]
async fn card_withdrawal_isnt_owed_by_a_run_that_was_allowed_to_go_on() {
    let paused = Paused::start().await;
    *paused.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow"}));
    paused.f.clock.fetch_add(60_000, SeqCst);
    paused
        .f
        .runner
        .schedule_spend_reask(&paused.session)
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while run_of(&paused).is_spend_paused() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the approval lets the run go on");
    paused.cancel().await;
    assert_eq!(paused.owed(), None);
}

fn run_of(paused: &Paused) -> RunRecord {
    let runner = &paused.f.runner;
    runner.admitted_run(&paused.session).unwrap().unwrap()
}

#[tokio::test]
async fn card_withdrawal_takes_back_a_first_card_during_or_after_cancel() {
    for before_end in [true, false] {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let session = owner.session_ref().unwrap();
        let fake = Fake::new();
        let relay = Relay::open(fake.clone(), f.store.clone(), None).unwrap();
        f.runner.set_routing(relay.clone());
        f.runner.set_spend_check_waits(true);
        f.call(
            &owner,
            "session.send",
            json!({"send_id":"late-card", "prompt":"hello",
            "model":{"provider":"anthropic","model":"opus"}}),
        )
        .await
        .unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        let run = f.runner.admitted_run(&session).unwrap().unwrap().run_id;

        *fake.answer.lock().unwrap() =
            Ok(json!({"account":{"account_id":"a","credential_id":"a-key","method":"apikey"}}));
        *fake.verdict_reply.lock().unwrap() = Ok(pending());
        let (entered, asking) = oneshot::channel();
        let (answer, unblock) = oneshot::channel();
        *fake.verdict_gate.lock().unwrap() = Some((entered, unblock));
        let routing = tokio::spawn({
            let (runner, session) = (f.runner.clone(), session.clone());
            async move {
                runner
                    .route_account_reply(
                        &session,
                        &json!({"op":"account_for",
                "provider":"anthropic", "model":"opus", "request_id":"first", "step":"main",
                "refusals":true}),
                    )
                    .await
            }
        });
        asking.await.unwrap();
        let (entered, stopping) = oneshot::channel();
        let (end_turn, unstop) = oneshot::channel();
        *f.host.pause_next_interrupt.lock().unwrap() = Some((entered, unstop));
        let stop = tokio::spawn({
            let runner = f.runner.clone();
            let request = json!({"method":"run.cancel", "params":{"run_id":run}}).to_string();
            async move { runner.dispatch(&owner, request.as_bytes()).await }
        });
        stopping.await.unwrap();
        routing.await.unwrap();

        let stored = || {
            f.runner
                .store
                .read(&session, |tx| tx.run_state::<RunRecord>(&run))
                .unwrap()
                .unwrap()
        };
        assert!(stored().cancel_requested);
        assert!(!stored().terminal());
        assert!(f.runner.store.next_card_withdrawal().unwrap().is_none());

        let end = async {
            end_turn.send(()).unwrap();
            stop.await.unwrap().unwrap();
            f.observe(&session).await;
            assert!(stored().terminal());
        };
        tokio::pin!(end);
        if !before_end {
            end.as_mut().await;
        }
        answer.send(()).unwrap();
        let withdrawal = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let Some(work) = f.runner.store.next_card_withdrawal().unwrap() {
                    break work;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("late approval must be withdrawn even before the host ends");
        assert_eq!(withdrawal.owner, "astrocyte");
        assert_eq!(
            withdraw_once(&f.runner.store, &relay, &f.runner.clock)
                .await
                .unwrap(),
            Some(Duration::ZERO)
        );
        if before_end {
            end.as_mut().await;
        }
        assert_eq!(
            withdraw_once(&f.runner.store, &relay, &f.runner.clock)
                .await
                .unwrap(),
            None
        );
        let calls = fake.calls.lock().unwrap();
        let mut withdrawals = calls
            .iter()
            .filter(|(_, method, _)| method == "budget.withdraw");
        let (_, _, body) = withdrawals.next().unwrap();
        assert_eq!(body["request_id"], withdrawal.request_id);
        assert!(withdrawals.next().is_none());
    }
}

/// The question is asked again while the run ends. What comes back afterwards belongs to nobody:
/// a new approval is taken back and money that was set aside is returned.
#[tokio::test]
async fn card_withdrawal_and_hold_release_follow_an_answer_that_came_after_the_end() {
    for (answer, slow) in [
        (pending(), false),
        (pending(), true),
        (json!({"decision":"allow", "hold_id":"late-hold"}), false),
        (json!({"decision":"allow", "hold_id":"late-hold"}), true),
    ] {
        let paused = Paused::start().await;
        let (entered, waits) = tokio::sync::oneshot::channel();
        let (release, unblock) = tokio::sync::oneshot::channel();
        *paused.fake.verdict_reply.lock().unwrap() = Ok(answer.clone());
        *paused.fake.verdict_gate.lock().unwrap() = Some((entered, unblock));
        paused.f.clock.fetch_add(60_000, SeqCst);
        paused
            .f
            .runner
            .schedule_spend_reask(&paused.session)
            .unwrap();
        waits.await.unwrap();
        paused.cancel().await;
        // The approval that the run waited for is settled before the late answer comes.
        paused.work().await;
        assert_eq!(paused.owed(), None);
        if slow {
            tokio::time::sleep(crate::routing::VERDICT_WAIT * 2).await;
        }
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let held = paused.f.runner.store.next_budget_release().unwrap();
                let done = if answer["decision"] == "pending" {
                    paused.owed().as_ref() == Some(&paused.card)
                } else {
                    held.is_some_and(|held| held.hold_id == "late-hold")
                };
                if done {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{answer} was forgotten, slow: {slow}"));
    }
}

#[tokio::test]
async fn card_withdrawal_survives_a_restart_and_a_second_debt_during_an_attempt() {
    let paused = Paused::start().await;
    paused.cancel().await;
    let first = paused
        .f
        .runner
        .store
        .next_card_withdrawal()
        .unwrap()
        .unwrap();
    // The same question is owed again while the first attempt is on its way.
    paused
        .f
        .runner
        .store
        .write(&paused.session, |tx| {
            tx.owe_card_withdrawal("astrocyte", &paused.card, None)
        })
        .unwrap();
    paused
        .f
        .runner
        .store
        .settle_card_withdrawal(&first, true, 1)
        .unwrap();
    assert_eq!(paused.owed().as_ref(), Some(&paused.card));
    // The worker of the next start finds the row by itself.
    paused
        .f
        .runner
        .start_budget_release_worker(paused.relay.clone());
    tokio::time::timeout(Duration::from_secs(3), async {
        while paused.owed().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the worker withdraws what an earlier start owed");
    assert_eq!(paused.withdrawals().len(), 1);
}

#[tokio::test]
async fn card_withdrawal_gives_up_after_the_approval_must_have_expired() {
    let paused = Paused::start().await;
    paused.cancel().await;
    *paused.fake.budget_withdraw_reply.lock().unwrap() = Err(CallFailure::Unreachable);
    paused.work().await;
    assert!(paused.owed().is_some());
    paused.f.clock.fetch_add(31 * 24 * 60 * 60 * 1000, SeqCst);
    paused.work().await;
    assert_eq!(paused.owed(), None);
}
