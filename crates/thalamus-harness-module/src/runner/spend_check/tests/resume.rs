use super::*;
use crate::routing::Relay;
use crate::runner::spend_check::Stop;
use crate::runner::stand_in;
use cortexkit_role_routing::capabilities::ACCOUNT_HEAD_TURN;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
use tokio::time::Instant;

pub(super) fn durable_relay(rig: &Rig, reuse: bool) -> Arc<Relay> {
    let relay = Relay::open(rig.fake.clone(), rig.f.store.clone(), None).unwrap();
    rig.f.runner.set_routing(relay.clone());
    rig.f.runner.set_account_reuse(reuse);
    relay
}

pub(super) async fn settle(rig: &Rig, mut until: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !until() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("spend re-ask settled");
    assert_eq!(rig.stored().run_id, rig.run);
}

fn wake(rig: &Rig) -> Option<u64> {
    rig.f.runner.schedule_spend_reask(&rig.session).unwrap()
}

fn past_reset() -> Value {
    let mut denial = pending();
    denial["limit"]["resets_at_ms"] = json!(17);
    denial
}

pub(super) async fn trigger(rig: &Rig) {
    let runner = &rig.f.runner;
    let mut guard = Some(runner.lock(&rig.session).await);
    runner
        .try_restart_turn(&rig.session, &mut guard)
        .await
        .unwrap();
}

pub(super) fn trigger_id(rig: &Rig) -> String {
    serde_json::to_value(rig.stored().restart.unwrap()).unwrap()["trigger"]
        .as_str()
        .unwrap()
        .into()
}

#[tokio::test(start_paused = true)]
async fn spend_reask_routing_body_after_restart_and_confirmed_grant() {
    let mut owner = stand_in::owner();
    owner.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    let mut rig = Rig::start(owner, false, false).await;
    rig.f.host.restart_waits_for_step.store(true, SeqCst);
    *rig.fake.capabilities.lock().unwrap() = Some([ACCOUNT_HEAD_TURN.into()].into());
    *rig.fake.answer.lock().unwrap() =
        Err(json!({"code":"spend_limit_reached", "detail":{"limit":pending()["limit"]}}));
    let mut request = request("original");
    request["hold_wait_max_s"] = json!(17);
    let denial = rig.ask(&request).await;
    let sent = rig.fake.account_requests()[0].clone();
    assert_eq!(sent["head_turn"], true);
    assert!(sent.get("warm_credential").is_none());
    assert_eq!(wake(&rig), Some(1_030_000));
    assert_eq!(rig.fake.account_requests().len(), 1);

    rig.restart(false);
    *rig.fake.capabilities.lock().unwrap() = Some(Default::default());
    rig.f
        .runner
        .set_routing(Relay::open(rig.fake.clone(), rig.f.store.clone(), None).unwrap());
    select(&rig.fake, "b", None);
    wake(&rig);
    settle(&rig, || !rig.stored().is_spend_paused()).await;
    assert_eq!(rig.fake.account_requests(), [sent.clone(), sent.clone()]);
    assert_eq!(
        rig.main("replay").await,
        denial,
        "pre-trigger calls are withheld"
    );

    // Drop the runner after the allow commit, then again with the offered trigger
    // still waiting for the host's confirmation.
    rig.restart(false);
    trigger(&rig).await;
    let offered = trigger_id(&rig);
    rig.restart(false);
    trigger(&rig).await;
    assert_eq!(trigger_id(&rig), offered);
    let runner = &rig.f.runner;
    runner
        .confirm_restart_step(&rig.session, &[&offered])
        .await
        .unwrap();
    runner
        .confirm_restart_step(&rig.session, &[&offered])
        .await
        .unwrap();
    assert_eq!(
        rig.ask(&request).await,
        denial,
        "a resend cannot claim the grant"
    );
    let resumed = rig.main("replay").await;
    assert_eq!(resumed["choice"]["credential_id"], "key-b");
    assert_eq!(resumed["ask"], sent["admission_id"]);
    assert_eq!(rig.fake.account_requests().len(), 2);
    assert!(rig.calls("budget.verdict").is_empty());
}

#[tokio::test(start_paused = true)]
async fn spend_reask_verdict_is_single_flight_and_grant_keeps_the_ordinal() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.f.host.restart_waits_for_step.store(true, SeqCst);
    rig.pause().await;
    let denied = rig.main("two").await;
    let (entered, release) = rig.stall_owner();
    *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow"}));
    rig.f.clock.fetch_add(30_000, SeqCst);
    wake(&rig);
    entered.await.unwrap();
    assert!(rig.stored().is_spend_paused());
    // Advance into the next tick while the first call is still outstanding.
    rig.f.clock.fetch_add(60_000, SeqCst);
    wake(&rig);
    assert_eq!(rig.main("replay").await, denied);
    release.send(()).unwrap();
    settle(&rig, || !rig.stored().is_spend_paused()).await;
    let questions = rig.calls("budget.verdict");
    assert_eq!(questions.len(), 2);
    assert_eq!(questions[0], questions[1]);
    trigger(&rig).await;
    let offered = trigger_id(&rig);
    rig.f
        .runner
        .confirm_restart_step(&rig.session, &[&offered])
        .await
        .unwrap();
    assert_eq!(rig.main("two").await, denied);
    assert_eq!(rig.main("replay").await["choice"]["credential_id"], "key-a");
    assert_eq!(rig.main("replay").await["choice"]["credential_id"], "key-a");
    assert_eq!(rig.calls("budget.verdict"), questions);
    assert_eq!(rig.stored().spend_checks.unwrap().ordinal, 2);
    assert!(rig.f.runner.store.next_budget_release().unwrap().is_none());
}

/// The person allowed the step for the account that the run's hold is for. After a restart of the
/// runner, routing isn't asked for one again: its answer would need another hold and, at a
/// limit, another yes.
#[tokio::test(start_paused = true)]
async fn spend_reask_an_allowed_step_keeps_its_account_over_a_restart() {
    for harness in [host::OPENCODE2, host::PI] {
        let mut owner = stand_in::owner();
        owner.identity.harness = harness.into();
        let mut rig = Rig::start(owner, false, true).await;
        rig.f.host.restart_waits_for_step.store(true, SeqCst);
        durable_relay(&rig, true);
        rig.pause().await;
        let asked = rig.fake.account_requests().len();

        rig.restart(true);
        durable_relay(&rig, true);
        // Whatever routing would say now, it says about a new placement.
        select(&rig.fake, "b", Some("hold-b"));
        *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow"}));
        rig.f.clock.fetch_add(30_000, SeqCst);
        wake(&rig);
        settle(&rig, || !rig.stored().is_spend_paused()).await;
        trigger(&rig).await;
        rig.f
            .runner
            .confirm_restart_step(&rig.session, &[&trigger_id(&rig)])
            .await
            .unwrap();
        let resumed = rig.main("replay").await;
        assert_eq!(
            resumed["choice"]["credential_id"], "key-a",
            "{harness}: {resumed}"
        );
        assert_eq!(rig.fake.account_requests().len(), asked, "{harness}");
        assert_eq!(rig.stored().budget_hold.unwrap().hold_id, "hold-a");
        // The turn's next step is on the same account, too.
        rig.counted("step-two");
        let next = rig.main("three").await;
        assert_eq!(
            next["choice"]["credential_id"], "key-a",
            "{harness}: {next}"
        );
        assert_eq!(rig.fake.account_requests().len(), asked, "{harness}");
    }
}

/// The owner keeps the hold that an open card names, also past its time. Another hold would
/// leave the card without its target, so the paused step looks first and asks on what it finds.
#[tokio::test(start_paused = true)]
async fn spend_reask_looks_the_placement_up_before_it_asks_for_the_step() {
    for (kept, step_hold) in [("hold-a", "hold-a"), ("hold-b", "hold-b")] {
        let rig = Rig::start(stand_in::owner(), false, true).await;
        rig.f.host.restart_waits_for_step.store(true, SeqCst);
        rig.pause().await;
        let run = rig.stored();
        let placement = run.budget_hold.unwrap();
        assert_eq!(placement.hold_id, "hold-a");
        rig.fake
            .budget_lists
            .lock()
            .unwrap()
            .insert(cortexkit_role_budget::BUDGET_RUN_APPROVAL_CAPABILITY.into());
        let asked = rig.calls("budget.verdict").pop().unwrap();
        *rig.fake.verdict_reply.lock().unwrap() =
            Ok(json!({"decision": "allow", "hold_id": kept, "hold_expires_at_ms": u64::MAX >> 12}));
        rig.f.clock.fetch_add(30_000, SeqCst);
        wake(&rig);
        settle(&rig, || !rig.stored().is_spend_paused()).await;

        let questions = rig.calls("budget.verdict");
        let [_, lookup, step] = questions.as_slice() else {
            panic!("{questions:#?}");
        };
        let only_the_placement = json!({"kind": "model", "request_id": placement.admission_id,
            "est_cost_nanos": 0, "card": "never"});
        assert_eq!(*lookup, only_the_placement);
        assert_eq!(step["request_id"], asked["request_id"]);
        assert_eq!(step["credential_id"], asked["credential_id"]);
        assert_eq!(step["hold_id"], step_hold);
        assert_eq!(step["run_id"], json!(rig.run));
        let held = rig.stored().budget_hold.unwrap();
        assert_eq!(held.hold_id, step_hold);
        assert_eq!(held.admission_id, placement.admission_id);

        // The step goes out on that answer, and the next one is asked about on the same hold.
        trigger(&rig).await;
        let offered = trigger_id(&rig);
        rig.f
            .runner
            .confirm_restart_step(&rig.session, &[&offered])
            .await
            .unwrap();
        assert_eq!(rig.main("replay").await["choice"]["credential_id"], "key-a");
        assert_eq!(rig.calls("budget.verdict"), questions);
        rig.counted_on("step-two", "opus");
        rig.main("three").await;
        let next = rig.calls("budget.verdict").pop().unwrap();
        assert_ne!(next["request_id"], step["request_id"]);
        assert_eq!(next["hold_id"], step_hold);
        let checks = json!(rig.stored().spend_checks).to_string();
        assert_eq!(checks.contains("hold-a"), kept == "hold-a", "{checks}");
    }
}

/// Without an answer to the lookup nobody knows which hold counts, so the step waits on.
#[tokio::test(start_paused = true)]
async fn spend_reask_waits_when_the_lookup_gets_no_answer() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.pause().await;
    let paused = rig.stored();
    rig.fake
        .budget_lists
        .lock()
        .unwrap()
        .insert(cortexkit_role_budget::BUDGET_RUN_APPROVAL_CAPABILITY.into());
    let before = rig.calls("budget.verdict").len();
    *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision": "no such word"}));
    rig.f.clock.fetch_add(30_000, SeqCst);
    wake(&rig);
    settle(&rig, || rig.calls("budget.verdict").len() > before).await;
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert_eq!(rig.calls("budget.verdict").len(), before + 1);
    assert!(rig.stored().is_spend_paused());
    assert_eq!(rig.stored().budget_hold, paused.budget_hold);
}

#[tokio::test(start_paused = true)]
async fn spend_reask_changed_denial_fires_each_past_reset_once() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.first_step().await;
    *rig.fake.verdict_reply.lock().unwrap() = Ok(past_reset());
    assert_eq!(
        rig.main("two").await["refused"]["routing_code"],
        "spend_limit"
    );
    let mut changed = past_reset();
    changed["card_id"] = json!("replacement-card");
    changed["limit"]["resets_at_ms"] = json!(18);
    *rig.fake.verdict_reply.lock().unwrap() = Ok(changed);
    wake(&rig);
    settle(&rig, || {
        rig.stored()
            .restart
            .as_ref()
            .unwrap()
            .spend_pause()
            .unwrap()
            .limit()
            .expect("a readable pending verdict has a limit")
            .card_id
            .as_deref()
            == Some("replacement-card")
    })
    .await;
    settle(&rig, || {
        wake(&rig);
        rig.calls("budget.verdict").len() == 3
    })
    .await;
    for _ in 0..5 {
        wake(&rig);
        tokio::task::yield_now().await;
    }
    assert_eq!(rig.calls("budget.verdict").len(), 3);
    // The card is open, so the next question comes within seconds.
    assert_eq!(wake(&rig), Some(1_003_000));
}

#[tokio::test(start_paused = true)]
async fn spend_reask_continuation_keeps_its_form_and_only_skips_routing() {
    use cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE;
    let mut rig = Rig::start(stand_in::owner(), true, true).await;
    durable_relay(&rig, false);
    rig.f.host.restart_waits_for_step.store(true, SeqCst);
    rig.first_step().await;
    let before_continuing = rig.fake.account_requests().len();
    *rig.fake.capabilities.lock().unwrap() = Some([ACCOUNT_CONTINUE.into()].into());
    rig.ask(&json!({"op":"report","sequence":1,"report":{
        "outcome":"exhausted","account_id":"a","credential_id":"key-a",
        "window":"5h","pool":"opus","resets_at":9_000_000,"retry_after_s":60
    }}))
    .await;
    *rig.fake.answer.lock().unwrap() = Ok(
        json!({"kind":"hold","routing_code":"spend_limit_reached","detail":{"limit":pending()["limit"]}}),
    );
    let mut denied = request("change-account");
    denied["mode"] = json!("continue");
    assert_eq!(
        rig.ask(&denied).await["refused"]["routing_code"],
        "spend_limit"
    );
    rig.f.clock.fetch_add(30_000, SeqCst);
    wake(&rig);
    rig.fake.account_asks(before_continuing + 2).await;
    settle(&rig, || {
        serde_json::to_value(rig.stored().restart.unwrap()).unwrap()["reask"]["selection_id"]
            .is_null()
    })
    .await;
    assert_eq!(wake(&rig), Some(1_090_000));

    rig.restart(false);
    durable_relay(&rig, false);
    *rig.fake.capabilities.lock().unwrap() = Some(Default::default());
    let interrupted = Arc::new(tokio::sync::Notify::new());
    *rig.fake.account_release.lock().unwrap() = Some(interrupted.clone());
    wake(&rig);
    rig.fake.account_asks(before_continuing + 3).await;
    rig.restart(false);
    durable_relay(&rig, false);
    *rig.fake.answer.lock().unwrap() = Ok(
        json!({"kind":"offer", "account":"b", "credential_id":"key-b",
        "decision_id":"decision-b", "valid_until_ms":9_000_000,
        "budget_hold":{"hold_id":"hold-a","expires_at_ms":9_000_000}}),
    );
    wake(&rig);
    settle(&rig, || !rig.stored().is_spend_paused()).await;
    interrupted.notify_one();
    let asks = rig.fake.account_requests();
    let continuations = &asks[before_continuing..];
    assert_eq!(continuations.len(), 4);
    assert_eq!(
        continuations[2], continuations[3],
        "startup repeats the interrupted continuation attempt"
    );
    assert_eq!(continuations[0]["mode"], "continue");
    let ids = continuations
        .iter()
        .map(|q| q["selection_id"].as_str().unwrap())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(ids.len(), 3);
    for mut ask in continuations[1..].iter().cloned() {
        ask["selection_id"] = continuations[0]["selection_id"].clone();
        assert_eq!(ask, continuations[0]);
    }
    assert!(rig.f.runner.store.next_budget_release().unwrap().is_none());
    trigger(&rig).await;
    rig.f
        .runner
        .confirm_restart_step(&rig.session, &[&trigger_id(&rig)])
        .await
        .unwrap();
    *rig.fake.verdict_reply.lock().unwrap() = Ok(pending());
    assert_eq!(
        rig.main("replay-on-b").await["refused"]["budget_verdict"],
        "pending"
    );
    assert_eq!(rig.fake.account_requests(), asks);
    assert_eq!(rig.calls("budget.verdict")[0]["credential_id"], "key-b");
    assert!(rig.stored().is_spend_paused());
}

#[tokio::test(start_paused = true)]
async fn spend_reask_claude_digest_can_claim_before_restart_returns() {
    use crate::claude_code::spend_gate::{spend_gate, Answer};
    use crate::runner::{RestartOfferGate, RESTART_OFFER_GATES};
    let mut owner = stand_in::owner();
    owner.identity =
        subc_protocol::BindIdentity::new(crate::runner::host::OPENCODE2, "claude-grant-arm");
    owner.set_folder("/tmp/project");
    let rig = Rig::start(owner, false, true).await;
    rig.pause().await;
    *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow"}));
    rig.f.clock.fetch_add(30_000, SeqCst);
    wake(&rig);
    settle(&rig, || !rig.stored().is_spend_paused()).await;
    let runner = &rig.f.runner;
    assert!(matches!(
        runner.claim_claude_spend_resume(&rig.session, &rig.run, "two"),
        Err(Stop::Paused(_))
    ));
    let (release, waiting) = tokio::sync::watch::channel(false);
    let gate = Arc::new(RestartOfferGate {
        arrived: Default::default(),
        release: waiting,
    });
    RESTART_OFFER_GATES
        .lock()
        .unwrap()
        .insert(rig.session.clone(), gate.clone());
    let offer = async {
        trigger(&rig).await;
    };
    let first_call = async {
        gate.arrived.notified().await;
        let claim = || runner.claim_claude_spend_resume(&rig.session, &rig.run, "two");
        for _ in 0..2 {
            assert!(matches!(
                claim(),
                Ok(Some(crate::runner::spend_resume::Grant::Verdict {
                    ordinal: 2,
                    ..
                }))
            ));
        }
        assert!(matches!(
            spend_gate(runner, &rig.session, &rig.run, "two", Some("key-a"),).await,
            Answer::Forward {
                step_token: Some(_)
            }
        ));
        assert_eq!(rig.calls("budget.verdict").len(), 2);
        assert!(matches!(
            runner.claim_claude_spend_resume(&rig.session, &rig.run, "three"),
            Ok(None)
        ));
        release.send(true).unwrap();
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(offer, first_call)
    })
    .await
    .unwrap();
    RESTART_OFFER_GATES.lock().unwrap().remove(&rig.session);
}

#[tokio::test(start_paused = true)]
async fn spend_reask_late_cancelled_selection_replays_cleanup_after_restart() {
    let mut rig = Rig::start(stand_in::owner(), false, true).await;
    let relay = durable_relay(&rig, false);
    rig.first_step().await;
    let first_admission = rig.fake.account_requests()[0]["admission_id"].clone();
    *rig.fake.answer.lock().unwrap() =
        Err(json!({"code":"spend_limit_reached", "detail":{"limit":pending()["limit"]}}));
    assert_eq!(
        rig.main("denied").await["refused"]["routing_code"],
        "spend_limit"
    );
    let stalled = Arc::new(tokio::sync::Notify::new());
    *rig.fake.account_release.lock().unwrap() = Some(stalled.clone());
    rig.f.clock.fetch_add(30_000, SeqCst);
    wake(&rig);
    rig.fake.account_asks(3).await;
    rig.f
        .call(&rig.owner, "run.cancel", json!({"run_id":rig.run}))
        .await
        .unwrap();
    let finished = rig.fake.observations(2).await;
    assert_eq!(finished[1]["kind"], "run_finished");
    assert_eq!(finished[1]["admission_id"], first_admission);
    relay.drain(Instant::now()).await;
    select(&rig.fake, "b", Some("late-hold"));
    stalled.notify_one();
    settle(&rig, || {
        rig.f
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM harness_runner_budget_release WHERE hold_id='late-hold'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
            })
            .unwrap()
            == 1
    })
    .await;
    assert_eq!(rig.calls("route.account_observe").len(), 2);
    rig.restart(false);
    let relay = durable_relay(&rig, false);
    let finished = rig.fake.observations(3).await;
    assert_eq!(finished[2]["kind"], "run_finished");
    assert_eq!(
        finished[2]["admission_id"],
        rig.fake.account_requests()[2]["admission_id"]
    );
    rig.f.runner.start_budget_release_worker(relay);
    settle(&rig, || rig.calls("budget.release").len() == 2).await;
    let releases = rig.calls("budget.release");
    assert!(releases.contains(&json!({"hold_id":"late-hold"})));
    assert!(releases.contains(&json!({"hold_id":"hold-a"})));
    assert_eq!(rig.f.host.restart_offers.load(SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn spend_reask_late_retired_selection_finishes_unscoped_but_releases_scoped() {
    let rig = Rig::start(stand_in::owner(), false, false).await;
    let relay = durable_relay(&rig, false);
    *rig.fake.answer.lock().unwrap() =
        Err(json!({"code":"spend_limit_reached", "detail":{"limit":pending()["limit"]}}));
    assert_eq!(
        rig.main("denied").await["refused"]["routing_code"],
        "spend_limit"
    );
    let stalled = Arc::new(tokio::sync::Notify::new());
    *rig.fake.account_release.lock().unwrap() = Some(stalled.clone());
    rig.f.clock.fetch_add(30_000, SeqCst);
    wake(&rig);
    rig.fake.account_asks(2).await;
    let runner = &rig.f.runner;
    let mut session = runner.session(&rig.session).unwrap().unwrap();
    let scope = rig.stored().scope.unwrap();
    runner
        .retire(&rig.session, &mut session, runner.now())
        .unwrap();
    select(&rig.fake, "b", Some("retired-hold"));
    stalled.notify_one();
    let observations = rig.fake.observations(1).await;
    assert_eq!(observations[0]["kind"], "run_finished");
    assert_eq!(
        observations[0]["admission_id"],
        rig.fake.account_requests()[0]["admission_id"]
    );
    assert!(!rig
        .fake
        .scoped_calls
        .lock()
        .unwrap()
        .iter()
        .any(|(_, method, _)| method == "route.account_observe"));
    runner.start_budget_release_worker(relay);
    tokio::time::timeout(Duration::from_secs(2), async {
        while rig.calls("budget.release").is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(rig.fake.scoped_calls.lock().unwrap().contains(&(
        scope,
        "budget.release".into(),
        json!({"hold_id":"retired-hold"})
    )));
}

#[tokio::test(start_paused = true)]
async fn spend_reask_verdict_grant_never_approves_a_new_credential() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.pause().await;
    *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow"}));
    rig.f.clock.fetch_add(30_000, SeqCst);
    wake(&rig);
    settle(&rig, || !rig.stored().is_spend_paused()).await;
    trigger(&rig).await;
    rig.f.runner.set_account_reuse(false);
    select(&rig.fake, "b", Some("hold-a"));
    *rig.fake.verdict_reply.lock().unwrap() = Ok(refused());
    assert_eq!(
        rig.main("replay").await["refused"]["budget_verdict"],
        "refuse"
    );
    let asks = rig.calls("budget.verdict");
    assert_eq!(asks.len(), 3);
    assert_eq!(asks[0], asks[1]);
    assert_ne!(asks[1]["request_id"], asks[2]["request_id"]);
    assert_eq!(asks[2]["credential_id"], "key-b");
    assert_eq!(asks[1]["est_cost_nanos"], asks[2]["est_cost_nanos"]);
    assert_eq!(rig.stored().spend_checks.unwrap().ordinal, 2);
}
