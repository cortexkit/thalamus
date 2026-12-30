use super::*;
use crate::routing::{tests::Fake, Relay};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::{sync::Notify, time::Instant};

struct Turn {
    fixture: super::super::stand_in::Fixture,
    owner: Binding,
    session: String,
    run: String,
    peer: Arc<Fake>,
    relay: Arc<Relay>,
}

impl Turn {
    async fn start() -> Self {
        let fixture = super::super::stand_in::fixture();
        let owner = super::super::stand_in::owner();
        let session = owner.session_ref().unwrap();
        let peer = Fake::new();
        peer.capabilities
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .insert("account_for_card".into());
        let relay = Relay::open(peer.clone(), fixture.store.clone(), None).unwrap();
        relay.set_account_reuse(false);
        fixture.runner.set_routing(relay.clone());
        fixture
            .call(
                &owner,
                "session.send",
                json!({"send_id":"s", "prompt":"model work",
            "model":{"provider":"anthropic","model":"opus"}}),
            )
            .await
            .unwrap();
        fixture.handover_finished(&session).await;
        fixture.observe(&session).await;
        let run = fixture
            .runner
            .admitted_run(&session)
            .unwrap()
            .unwrap()
            .run_id;
        Self {
            fixture,
            owner,
            session,
            run,
            peer,
            relay,
        }
    }

    fn hold_answer(&self) -> Arc<Notify> {
        let release = Arc::new(Notify::new());
        *self.peer.account_release.lock().unwrap() = Some(release.clone());
        release
    }

    async fn ask(&self, id: &str) -> Value {
        self.ask_before(id, None).await
    }

    async fn ask_before(&self, id: &str, deadline_ms: Option<u64>) -> Value {
        let mut question = json!({"op":"account_for", "provider":"anthropic", "model":"opus",
            "request_id":id, "step":"main", "refusals":true});
        if let Some(deadline_ms) = deadline_ms {
            question["deadline_ms"] = json!(deadline_ms);
        }
        self.fixture
            .runner
            .route_account_reply(&self.session, &question)
            .await
    }

    async fn start_first(&self, f: std::pin::Pin<&mut impl Future<Output = Value>>) {
        tokio::select! {
            biased;
            reply = f => panic!("the first payment check did not wait for routing: {reply}"),
            () = self.peer.account_asks(1) => {},
        }
    }

    async fn cancel(&self) {
        self.fixture
            .call(&self.owner, "run.cancel", json!({"run_id":self.run}))
            .await
            .unwrap();
    }

    fn refuse_limit(&self, no_card: bool) {
        self.fixture
            .runner
            .store
            .write(&self.session, |tx| {
                let mut run = tx.run_state::<RunRecord>(&self.run)?.unwrap();
                run.refuses_limit = no_card;
                tx.put_run_state(&self.run, &run)
            })
            .unwrap();
    }
}

async fn stays_pending<F: Future<Output = Value>>(f: std::pin::Pin<&mut F>) {
    tokio::select! {
        biased;
        reply = f => panic!("a payment check bypassed the in-flight question: {reply}"),
        () = tokio::task::yield_now() => {},
    }
}

#[tokio::test]
async fn card_withdrawal_overlapping_steps_share_the_pause_and_release_only_its_admission() {
    let turn = Turn::start().await;
    turn.peer
        .capabilities
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .insert("account_release".into());
    *turn.peer.answer.lock().unwrap() = Err(json!({"code":"spend_limit_reached", "detail":{
        "card_id":"routed-card", "limit":{"scope":"overall", "period":"month", "limit_nanos":4, "spent_nanos":4,
            "resets_at_ms":2_000_000}
    }}));
    let release = turn.hold_answer();
    let mut first = Box::pin(turn.ask("first"));
    turn.start_first(first.as_mut()).await;
    let mut second = Box::pin(turn.ask("second"));
    stays_pending(second.as_mut()).await;
    let questions = turn.peer.account_requests();
    assert_eq!(questions.len(), 1, "{questions:?}");
    release.notify_one();
    let first = first.await;
    assert_eq!(first["refused"]["routing_code"], "spend_limit", "{first}");
    assert_eq!(second.await["refused"], first["refused"]);
    turn.refuse_limit(true);
    let no_card = tokio::time::timeout(Duration::from_secs(3), turn.ask("no-card"))
        .await
        .unwrap();
    assert_eq!(no_card["refused"], first["refused"]);
    turn.refuse_limit(false);
    assert_eq!(turn.peer.account_requests().len(), 1);
    turn.cancel().await;
    turn.relay
        .drain(Instant::now() + Duration::from_secs(3))
        .await;
    let calls = turn.peer.calls.lock().unwrap();
    let releases: Vec<_> = calls
        .iter()
        .filter(|(_, method, _)| method == "route.account_release")
        .map(|(_, _, args)| &args["admission_id"])
        .collect();
    assert_eq!(releases, [&questions[0]["admission_id"]]);
}

#[tokio::test]
async fn card_withdrawal_later_step_asks_after_an_allow() {
    let turn = Turn::start().await;
    let release = turn.hold_answer();
    let mut first = Box::pin(turn.ask("first"));
    turn.start_first(first.as_mut()).await;
    let mut second = Box::pin(turn.ask("second"));
    stays_pending(second.as_mut()).await;
    assert_eq!(turn.peer.account_requests().len(), 1);
    release.notify_one();
    assert_eq!(first.await["choice"]["credential_id"], "c");
    assert_eq!(second.await["choice"]["credential_id"], "c");
    let requests = turn.peer.account_requests();
    assert_eq!(requests.len(), 2);
    assert_ne!(requests[0]["admission_id"], requests[1]["admission_id"]);
}

#[tokio::test]
async fn card_withdrawal_dropped_question_does_not_hold_up_the_next_step() {
    let turn = Turn::start().await;
    let _never_answered = turn.hold_answer();
    let mut first = Box::pin(turn.ask("first"));
    turn.start_first(first.as_mut()).await;
    let mut second = Box::pin(turn.ask("second"));
    stays_pending(second.as_mut()).await;
    assert_eq!(turn.peer.account_requests().len(), 1);
    drop(first);
    let answer = tokio::time::timeout(Duration::from_secs(3), second)
        .await
        .unwrap();
    assert_eq!(answer["choice"]["credential_id"], "c");
    assert_eq!(turn.peer.account_requests().len(), 2);
}

#[tokio::test]
async fn card_withdrawal_no_card_question_does_not_wait_for_the_first_step() {
    let turn = Turn::start().await;
    let release = turn.hold_answer();
    let mut first = Box::pin(turn.ask("first"));
    turn.start_first(first.as_mut()).await;
    let mut second = Box::pin(turn.ask("second"));
    stays_pending(second.as_mut()).await;
    // Set the stored policy only for the third request. Its explicit no-card
    // question must get through while the earlier card-capable requests wait.
    turn.refuse_limit(true);
    let answer = tokio::time::timeout(Duration::from_secs(3), turn.ask("no-card"))
        .await
        .unwrap();
    assert_eq!(answer["choice"]["credential_id"], "c");
    turn.refuse_limit(false);
    let requests = turn.peer.account_requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1]["card"], "never");
    release.notify_one();
    assert_eq!(first.await["choice"]["credential_id"], "c");
    assert_eq!(second.await["choice"]["credential_id"], "c");
}

#[tokio::test]
async fn card_withdrawal_cancelled_run_wakes_a_waiting_question() {
    let turn = Turn::start().await;
    let _never_answered = turn.hold_answer();
    let mut first = Box::pin(turn.ask("first"));
    turn.start_first(first.as_mut()).await;
    let mut second = Box::pin(turn.ask("second"));
    stays_pending(second.as_mut()).await;
    tokio::time::timeout(Duration::from_secs(3), turn.cancel())
        .await
        .expect("cancelling the turn must not wait for an account answer");
    let reply = tokio::time::timeout(Duration::from_secs(3), second)
        .await
        .unwrap();
    assert!(reply["choice"].is_null(), "{reply}");
    assert_eq!(turn.peer.account_requests().len(), 1);
}

#[tokio::test]
async fn card_withdrawal_replacement_run_does_not_wait_for_the_old_run() {
    let turn = Turn::start().await;
    let _never_answered = turn.hold_answer();
    let mut first = Box::pin(turn.ask("first"));
    turn.start_first(first.as_mut()).await;
    let mut second = Box::pin(turn.ask("second"));
    stays_pending(second.as_mut()).await;
    let runner = &turn.fixture.runner;
    runner
        .store
        .write(&turn.session, |tx| {
            let mut replacement = tx.run_state::<RunRecord>(&turn.run)?.unwrap();
            replacement.run_id = "new-live-run".into();
            tx.put_run_state(&replacement.run_id, &replacement)
        })
        .unwrap();
    // Publishing the new turn wakes readers of the previously admitted run.
    runner.store.window_changed(&turn.session);
    let stale = tokio::time::timeout(Duration::from_secs(3), second)
        .await
        .unwrap();
    assert!(stale["choice"].is_null(), "{stale}");
    assert_eq!(stale["refused"]["routing_code"], "run_ended");
    let fresh = tokio::time::timeout(Duration::from_secs(3), turn.ask("fresh"))
        .await
        .unwrap();
    assert_eq!(fresh["choice"]["credential_id"], "c");
    assert_eq!(turn.peer.account_requests().len(), 2);
}

#[tokio::test]
async fn card_withdrawal_waiter_uses_its_own_deadline() {
    let turn = Turn::start().await;
    let release = turn.hold_answer();
    let mut first = Box::pin(turn.ask("first"));
    turn.start_first(first.as_mut()).await;
    let reply = tokio::time::timeout(Duration::from_secs(3), turn.ask_before("second", Some(500)))
        .await
        .unwrap();
    assert!(reply["choice"].is_null(), "{reply}");
    assert_eq!(turn.peer.account_requests().len(), 1);
    release.notify_one();
    assert_eq!(first.await["choice"]["credential_id"], "c");
}
