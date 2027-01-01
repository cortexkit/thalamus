use crate::routing::Relay;
use crate::routing::VERDICT_WAIT;
use crate::routing::{tests::Fake, CallFailure};
use crate::runner::effort_catalog::{Catalog, PricingCatalog};
use crate::runner::host;
use crate::runner::spend_check::SpendPause;
use crate::runner::stand_in;
use crate::runner::Binding;
use crate::runner::RunRecord;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
use std::{sync::atomic::Ordering::SeqCst, time::Duration};
use tokio::sync::oneshot;
use tokio::time::Instant;

#[path = "tests/account_release.rs"]
mod account_release;
#[path = "tests/claude_gate.rs"]
mod claude_gate;
#[path = "tests/declined.rs"]
mod declined;
#[path = "tests/first_step.rs"]
mod first_step;
#[path = "tests/refuse_limit.rs"]
mod refuse_limit;
#[path = "tests/reminder.rs"]
mod reminder;
#[path = "tests/restart_guards.rs"]
mod restart_guards;
#[path = "tests/resume.rs"]
mod resume;
#[path = "tests/routing_pause.rs"]
mod routing_pause;
#[path = "tests/samples.rs"]
mod samples;
#[path = "tests/unchecked.rs"]
mod unchecked;
#[path = "tests/unheld.rs"]
mod unheld;
#[path = "tests/unpriced.rs"]
mod unpriced;
#[path = "tests/unpriced_rollback.rs"]
mod unpriced_rollback;
#[path = "tests/warming.rs"]
mod warming;

#[tokio::test(start_paused = true)]
async fn budget_check_pi_main_uses_its_own_stored_usage_and_paused_side_answers() {
    let mut binding = stand_in::owner();
    binding.identity.harness = host::PI.into();
    let rig = Rig::start(binding, false, true).await;
    rig.pause().await;
    let [verdict] = rig
        .calls("budget.verdict")
        .try_into()
        .expect("Pi checked one predecessor");
    assert_eq!(verdict["est_cost_nanos"], 86_000);
    let mut side = request("title");
    side.as_object_mut().unwrap().remove("step");
    assert_eq!(
        rig.ask(&side).await["refused"]["routing_code"],
        "spend_limit"
    );
    assert_eq!(rig.stored().spend_checks.unwrap().ordinal, 2);
}

#[tokio::test(start_paused = true)]
async fn budget_check_absent_unknown_and_slow_owner_fail_open_without_pausing() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.first_step().await;
    rig.fake.budget_missing.store(true, SeqCst);
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    rig.fake.budget_missing.store(false, SeqCst);
    rig.fake.budget_discovery_stalled.store(true, SeqCst);
    let now = Instant::now();
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    assert_eq!(now.elapsed(), VERDICT_WAIT);
    rig.fake.budget_discovery_stalled.store(false, SeqCst);
    rig.fake.budget_route_stalled.store(true, SeqCst);
    let now = Instant::now();
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    assert_eq!(now.elapsed(), VERDICT_WAIT);
    rig.fake.budget_route_stalled.store(false, SeqCst);
    *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"unexpected"}));
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    assert!(!rig.stored().is_spend_paused());
    assert_eq!(rig.fake.budget_discoveries.load(SeqCst), 4);
    assert_eq!(rig.calls("budget.verdict").len(), 1);
    assert_eq!(rig.pricing.calls.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn budget_check_live_side_choices_cannot_clear_the_hold_or_fence_a_main_check() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.first_step().await;
    let (entered, release) = rig.stall_owner();
    let main = rig.spawn(request("two"));
    entered.await.unwrap();
    let current = rig.stored();
    for (id, hold) in [
        ("no-side-hold", None),
        ("other-side-hold", Some("incidental")),
    ] {
        select(&rig.fake, "b", hold);
        let mut side = request(id);
        side.as_object_mut().unwrap().remove("step");
        side["candidates"] = json!({"accounts":[{"account_id":"b", "credential_id":"key-b"}]});
        assert_eq!(rig.ask(&side).await["choice"]["credential_id"], "key-b");
        let after = rig.stored();
        assert_eq!(after.budget_hold, current.budget_hold);
        assert_eq!(after.spend_revision(), current.spend_revision());
        assert_eq!(after.spend_checks.unwrap().ordinal, 2);
        let owed = rig
            .f
            .runner
            .store
            .next_budget_release()
            .unwrap()
            .map(|work| work.hold_id);
        assert_eq!(owed.as_deref(), hold);
    }
    release.send(()).unwrap();
    assert_eq!(main.await.unwrap()["choice"]["credential_id"], "key-a");
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    assert_eq!(
        rig.calls("budget.verdict")[0],
        rig.calls("budget.verdict")[1]
    );
}

struct Rig {
    f: stand_in::Fixture,
    owner: Binding,
    fake: Arc<Fake>,
    pricing: Arc<PricingCatalog>,
    session: String,
    run: String,
}

impl Rig {
    async fn start(owner: Binding, decision: bool, held: bool) -> Self {
        Self::start_on(owner, decision, held, |_| {}).await
    }

    /// `account` completes what routing says of the account before the run asks for one.
    async fn start_on(
        owner: Binding,
        decision: bool,
        held: bool,
        account: impl FnOnce(&Fake),
    ) -> Self {
        Self::start_with_spend_policy(owner, decision, held, None, account).await
    }

    async fn start_with_spend_policy(
        owner: Binding,
        decision: bool,
        held: bool,
        policy: Option<&str>,
        account: impl FnOnce(&Fake),
    ) -> Self {
        let f = match owner.identity.harness.as_str() {
            host::PI => stand_in::fixture_for(host::PI),
            host::CLAUDE_CODE => stand_in::fixture_for(host::CLAUDE_CODE),
            _ => stand_in::fixture(),
        };
        let session = owner.session_ref().unwrap();
        let fake = Fake::new();
        select(&fake, "a", held.then_some("hold-a"));
        account(&fake);
        let pricing = Arc::new(PricingCatalog::default());
        f.runner.set_routing(Relay::new(fake.clone()));
        f.runner.set_account_reuse(!decision);
        let mut send = json!({"prompt":"hello", "send_id":"first",
            "model":{"provider":"anthropic","model":"opus"}});
        if decision {
            send["route_decision_id"] = json!("decision");
        }
        if let Some(policy) = policy {
            f.runner.set_spend_limit_refusals(true);
            send["on_spend_limit"] = json!(policy);
        }
        f.call(&owner, "session.send", send).await.unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        f.runner.set_effort_catalog(Catalog::new(pricing.clone()));
        let run = f
            .runner
            .admitted_run(&session)
            .unwrap()
            .expect("the first send has reached the host")
            .run_id;
        Self {
            f,
            owner,
            fake,
            pricing,
            session,
            run,
        }
    }

    fn restart(&mut self, reuse: bool) {
        self.f.restart();
        self.f.runner.set_routing(Relay::new(self.fake.clone()));
        self.f.runner.set_account_reuse(reuse);
        self.f
            .runner
            .set_effort_catalog(Catalog::new(self.pricing.clone()));
    }

    fn stored(&self) -> RunRecord {
        self.f
            .runner
            .store
            .snapshot(&self.session, |tx| tx.run_state(&self.run))
            .unwrap()
            .unwrap()
    }

    async fn main(&self, id: &str) -> Value {
        self.ask(&request(id)).await
    }

    async fn ask(&self, request: &Value) -> Value {
        self.f
            .runner
            .route_account_reply(&self.session, request)
            .await
    }

    fn spawn(&self, request: Value) -> tokio::task::JoinHandle<Value> {
        let runner = self.f.runner.clone();
        let session = self.session.clone();
        tokio::spawn(async move { runner.route_account_reply(&session, &request).await })
    }

    fn counted(&self, mid: &str) {
        self.counted_on(mid, "opus");
    }

    fn counted_on(&self, mid: &str, model: &str) {
        let row = if self.owner.identity.harness == host::PI {
            json!({"id":mid, "type":"message", "parentId":null, "timestamp":"2026-10-31T10:00:00.000Z",
                "message":{"role":"assistant", "provider":"anthropic", "model":model, "stopReason":"stop",
                    "usage":{"input":11,"output":10,"cacheRead":2,"cacheWrite":4},
                    "content":[{"type":"text","text":"reply"}]}})
        } else {
            json!({"id":mid, "type":"assistant", "time":{"created":10,"completed":20}, "finish":"stop",
            "model":{"providerID":"anthropic","id":model},
            "tokens":{"input":11,"output":7,"reasoning":3,"cache":{"read":2,"write":4}},
            "content":[{"type":"text","text":"reply"}]})
        }.to_string();
        let lineage = self.stored().lineage;
        self.f
            .runner
            .store
            .write(&self.session, |tx| {
                tx.count_step(&lineage, 0, mid, &self.run, &row)
            })
            .unwrap();
    }

    async fn first_step(&self) {
        assert_eq!(self.main("one").await["choice"]["credential_id"], "key-a");
        self.counted("step-one");
        assert!(self.calls("budget.verdict").is_empty());
    }

    fn calls(&self, method: &str) -> Vec<Value> {
        self.fake
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, op, _)| op == method)
            .map(|(_, _, body)| body.clone())
            .collect()
    }

    fn stall_owner(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, waiting) = oneshot::channel();
        let (unblock, release) = oneshot::channel();
        *self.fake.verdict_gate.lock().unwrap() = Some((entered, release));
        (waiting, unblock)
    }
}

fn select(fake: &Fake, account: &str, hold: Option<&str>) {
    let mut choice = json!({"account":{"account_id":account,"credential_id":format!("key-{account}")},
        "reason":{"decision_id":"decision"}});
    if let Some(hold) = hold {
        choice["budget_hold"] = json!({"hold_id":hold,"expires_at_ms":9_000_000});
    }
    *fake.answer.lock().unwrap() = Ok(choice);
}

/// The account that routing names is a sign-in to a subscription, which no limit counts.
fn subscription(fake: &Fake) {
    if let Ok(choice) = fake.answer.lock().unwrap().as_mut() {
        choice["account"]["method"] = json!("oauth");
    }
}

fn request(id: &str) -> Value {
    json!({"op":"account_for","provider":"anthropic","model":"opus", "request_id":id,
        "step":"main", "refusals":true, "agent_id":"forged"})
}

fn pending() -> Value {
    json!({"decision":"pending", "limit":{"scope":"overall", "period":"month", "limit_nanos":80_000,
        "spent_nanos":80_000, "resets_at_ms":2_000_000}, "card_id":"card-a"})
}

fn refused() -> Value {
    json!({"decision":"refuse", "limit":pending()["limit"]})
}

fn ended() -> Value {
    json!({"choice":null,"refused":{"code":"account_selection_final","routing_code":"run_ended"}})
}

impl Rig {
    fn rewrite(&self, edit: impl FnOnce(&mut RunRecord)) {
        self.f
            .runner
            .store
            .write(&self.session, |tx| {
                let mut run: RunRecord = tx.run_state(&self.run)?.unwrap();
                edit(&mut run);
                tx.put_run_state(&run.run_id, &run)
            })
            .unwrap();
    }

    async fn pause(&self) {
        self.first_step().await;
        *self.fake.verdict_reply.lock().unwrap() = Ok(pending());
        assert_eq!(
            self.main("two").await["refused"]["routing_code"],
            "spend_limit"
        );
    }

    async fn continuation(&self) -> Value {
        self.continuation_of("two").await
    }

    /// Request `id` met the used-up limit of its account and goes to another one, on the same hold.
    async fn continuation_of(&self, id: &str) -> Value {
        use cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE;
        *self.fake.capabilities.lock().unwrap() = Some([ACCOUNT_CONTINUE.into()].into());
        self.ask(&json!({"op":"report","sequence":1,"report":{
            "outcome":"exhausted","account_id":"a","credential_id":"key-a",
            "window":"5h","pool":"opus","resets_at":9_000_000,"retry_after_s":60
        }}))
        .await;
        *self.fake.answer.lock().unwrap() = Ok(
            json!({"kind":"offer", "account":"b", "credential_id":"key-b",
            "decision_id":"decision-b", "valid_until_ms":9_000_000,
            "budget_hold":{"hold_id":"hold-a","expires_at_ms":9_000_000}}),
        );
        let mut moved = request(id);
        moved["mode"] = json!("continue");
        self.ask(&moved).await
    }
}

#[tokio::test(start_paused = true)]
async fn budget_check_cached_answers_check_only_main_steps_and_pause_without_routing() {
    for decision in [false, true] {
        let rig = Rig::start(stand_in::owner(), decision, true).await;
        rig.first_step().await;
        let routing_questions = rig.fake.account_requests().len();
        let mut side = request("title");
        side.as_object_mut().unwrap().remove("step");
        assert_eq!(rig.ask(&side).await["choice"]["credential_id"], "key-a");
        let mut legacy = request("legacy");
        legacy["refusals"] = json!(false);
        assert_eq!(rig.ask(&legacy).await["choice"]["credential_id"], "key-a");
        assert_eq!(rig.stored().spend_checks.unwrap().ordinal, 1);
        assert_eq!(rig.fake.budget_discoveries.load(SeqCst), 0);
        *rig.fake.verdict_reply.lock().unwrap() = Ok(pending());
        let want = json!({"choice":null,"refused":{"code":"account_selection_final","routing_code":"spend_limit","budget_verdict":"pending",
            "spend_limit":{"limit":pending()["limit"],"card_id":"card-a"}}});
        assert_eq!(rig.main("two").await, want);
        assert_eq!(rig.fake.account_requests().len(), routing_questions);
        assert_eq!(rig.ask(&side).await, want);
        assert_eq!(rig.main("two").await, want);
        assert_eq!(rig.fake.account_requests().len(), routing_questions);
        let state = rig.stored();
        assert!(state.is_spend_paused());
        assert_eq!(state.spend_checks.unwrap().ordinal, 2);
        let calls = rig.calls("budget.verdict");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["est_cost_nanos"], 86_000);
    }
}

#[tokio::test(start_paused = true)]
async fn budget_check_holdless_paths_write_nothing_and_discover_nothing() {
    for decision in [false, true] {
        let rig = Rig::start_on(stand_in::owner(), decision, false, subscription).await;
        rig.first_step().await;
        let before = rig.f.runner.store.write_transactions();
        assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
        assert_eq!(rig.f.runner.store.write_transactions(), before);
        assert!(rig.stored().spend_checks.is_none());
        assert!(rig.pricing.calls.lock().unwrap().is_empty());
        assert_eq!(rig.fake.budget_discoveries.load(SeqCst), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn budget_check_restarts_with_identical_parameters_and_changes_id_for_new_steps_and_credentials(
) {
    let mut rig = Rig::start(stand_in::owner(), false, true).await;
    rig.first_step().await;
    let (waiting, release) = rig.stall_owner();
    let started = Instant::now();
    let lost = rig.spawn(request("two"));
    waiting.await.unwrap();
    let sent = rig.calls("budget.verdict")[0].clone();
    assert_eq!(
        rig.stored().spend_checks.unwrap().steps["two"].questions
            [sent["request_id"].as_str().unwrap()]
        .request_id,
        sent["request_id"]
    );
    assert_eq!(lost.await.unwrap()["choice"]["credential_id"], "key-a");
    assert_eq!(started.elapsed(), VERDICT_WAIT);
    release
        .send(())
        .expect("a late answer is still taken in, or a card in it would stay open");

    rig.pricing.version.store(42, SeqCst);
    rig.restart(true);
    let pricing_calls = rig.pricing.calls.lock().unwrap().len();
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    assert_eq!(rig.calls("budget.verdict"), [sent.clone(), sent.clone()]);
    assert_eq!(rig.pricing.calls.lock().unwrap().len(), pricing_calls);

    let moved_reply = rig.continuation().await;
    assert_eq!(
        moved_reply["choice"]["credential_id"], "key-b",
        "{moved_reply}"
    );
    let calls = rig.calls("budget.verdict");
    assert_ne!(calls[2]["request_id"], sent["request_id"]);
    assert_eq!(calls[2]["est_cost_nanos"], sent["est_cost_nanos"]);
    assert_eq!(calls[2]["credential_id"], "key-b");
    assert_eq!(rig.stored().spend_checks.unwrap().ordinal, 2);
    rig.counted("step-two");
    assert_eq!(rig.main("three").await["choice"]["credential_id"], "key-b");
    let calls = rig.calls("budget.verdict");
    assert_ne!(calls[3]["request_id"], calls[2]["request_id"]);
    assert!(calls[3]["est_cost_nanos"].as_u64().unwrap() > 86_000);
    assert_eq!(rig.main("two").await, ended());
}

#[tokio::test(start_paused = true)]
async fn budget_check_stale_allow_or_failure_cannot_send_for_cancelled_or_replaced_run() {
    for replace in [false, true] {
        let rig = Rig::start(stand_in::owner(), false, true).await;
        rig.first_step().await;
        if replace {
            *rig.fake.verdict_reply.lock().unwrap() = Err(CallFailure::Unreachable);
        }
        let (entered, release) = rig.stall_owner();
        let stalled = rig.spawn(request("two"));
        entered.await.unwrap();
        if replace {
            let mut replacement = rig.stored();
            replacement.run_id = "new-live-run".into();
            rig.f
                .runner
                .store
                .write(&rig.session, |tx| {
                    tx.put_run_state(&replacement.run_id, &replacement)
                })
                .unwrap();
            assert_eq!(
                rig.f
                    .runner
                    .admitted_run(&rig.session)
                    .unwrap()
                    .unwrap()
                    .run_id,
                "new-live-run"
            );
        } else {
            rig.rewrite(|run| run.cancel_requested = true);
        }
        release.send(()).unwrap();
        assert_eq!(stalled.await.unwrap(), ended());
        assert!(!rig.stored().is_spend_paused());
    }
}

#[tokio::test(start_paused = true)]
async fn budget_check_reselection_fences_the_old_reply_and_a_denial_on_b_wins() {
    for deny_b in [false, true] {
        let rig = Rig::start(stand_in::owner(), false, true).await;
        rig.first_step().await;
        // The older verdict cannot open a card while the new selection is checked.
        rig.fake
            .capabilities
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .insert("account_for_card".into());
        rig.rewrite(|run| run.refuses_limit = true);
        let (entered, release) = rig.stall_owner();
        let stalled = rig.spawn(request("two"));
        entered.await.unwrap();
        rig.rewrite(|run| run.refuses_limit = false);
        if deny_b {
            *rig.fake.verdict_reply.lock().unwrap() = Ok(refused());
        }
        let on_b = rig.continuation().await;
        let bodies = rig.calls("budget.verdict");
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies[0]["credential_id"], "key-a");
        assert_eq!(bodies[0]["card"], "never");
        assert_eq!(bodies[1]["credential_id"], "key-b");
        assert_eq!(bodies[0]["est_cost_nanos"], bodies[1]["est_cost_nanos"]);
        assert_ne!(bodies[0]["request_id"], bodies[1]["request_id"]);
        let state = rig.stored();
        assert_eq!(state.spend_checks.unwrap().ordinal, 2);
        release.send(()).unwrap();
        let old = stalled.await.unwrap();
        if deny_b {
            assert_eq!(on_b["refused"]["routing_code"], "spend_limit");
            assert!(on_b["choice"].is_null());
            assert_eq!(old, on_b);
            let state = rig.stored();
            let Some(SpendPause::Verdict(pause)) = state.restart.as_ref().unwrap().spend_pause()
            else {
                panic!("expected a stored verdict pause");
            };
            assert_eq!(pause.question.credential_id(), Some("key-b"));
        } else {
            assert_eq!(on_b["choice"]["credential_id"], "key-b");
            assert_eq!(old, ended());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn budget_check_stale_routing_answer_does_not_replace_a_paused_hold() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.first_step().await;
    let unblock = Arc::new(tokio::sync::Notify::new());
    *rig.fake.account_release.lock().unwrap() = Some(unblock.clone());
    let mut live_ask = request("other");
    live_ask["mode"] = json!("continue");
    // The older routing question cannot open a card while the main step is checked.
    rig.fake
        .capabilities
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .insert("account_for_card".into());
    rig.rewrite(|run| run.refuses_limit = true);
    let before = rig.fake.account_requests().len();
    let stalled = rig.spawn(live_ask);
    rig.fake.account_asks(before + 1).await;
    assert_eq!(rig.fake.account_requests()[before]["card"], "never");
    rig.rewrite(|run| run.refuses_limit = false);
    *rig.fake.verdict_reply.lock().unwrap() = Ok(pending());
    let paused = rig.main("two").await;
    assert_eq!(paused["refused"]["routing_code"], "spend_limit");
    select(&rig.fake, "b", Some("losing-hold"));
    unblock.notify_one();
    assert_eq!(stalled.await.unwrap(), paused);
    assert_eq!(rig.stored().budget_hold.unwrap().hold_id, "hold-a");
    assert_eq!(
        rig.f
            .runner
            .store
            .next_budget_release()
            .unwrap()
            .unwrap()
            .hold_id,
        "losing-hold"
    );
}

#[tokio::test(start_paused = true)]
async fn budget_check_a_cold_rate_timeout_consumes_the_owner_budget_and_records_no_estimate() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.first_step().await;
    let (entered, waiting) = oneshot::channel();
    let (unblock, release) = oneshot::channel();
    *rig.pricing.stall_next_get.lock().unwrap() = Some((entered, release));
    let now = Instant::now();
    let request = rig.spawn(request("two"));
    waiting.await.unwrap();
    assert_eq!(request.await.unwrap()["choice"]["credential_id"], "key-a");
    assert_eq!(now.elapsed(), VERDICT_WAIT);
    assert!(unblock.send(()).is_err());
    assert_eq!(rig.fake.budget_discoveries.load(SeqCst), 0);
    assert!(rig.stored().spend_checks.unwrap().steps["two"]
        .estimate
        .is_none());
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    assert_eq!(rig.pricing.calls.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn budget_check_a_slow_selection_shares_the_plugin_deadline_with_the_owner() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.first_step().await;
    let unblock = Arc::new(tokio::sync::Notify::new());
    *rig.fake.account_release.lock().unwrap() = Some(unblock.clone());
    let mut live = request("two");
    live["mode"] = json!("continue");
    live["deadline_ms"] = json!(400);
    let (entered, release) = rig.stall_owner();
    let before = rig.fake.account_requests().len();
    let now = Instant::now();
    let checked = rig.spawn(live.clone());
    rig.fake.account_asks(before + 1).await;
    tokio::time::advance(Duration::from_millis(70)).await;
    unblock.notify_one();
    entered.await.unwrap();
    let reply = checked.await.unwrap();
    assert_eq!(reply["choice"]["credential_id"], "key-a");
    assert_eq!(now.elapsed(), Duration::from_millis(100));
    release
        .send(())
        .expect("a late answer is still taken in, or a card in it would stay open");
    *rig.fake.verdict_reply.lock().unwrap() = Ok(pending());
    let paused = rig.main("two").await;
    assert_eq!(paused["refused"]["routing_code"], "spend_limit");
    live["deadline_ms"] = json!(1);
    assert_eq!(rig.ask(&live).await, paused);
}
