//! Paid runs that began without a hold: no limit was set then, or the budget owner didn't
//! answer routing in time.
use super::claude_gate::{claude_rig, digest};
use super::unpriced::owner_reads_unpriced;
use super::*;
use crate::runner::spend_check::Answer;
use crate::runner::stand_in;

/// Routing admits the account "a", signed in with `method`, on no hold.
fn admit(rig: &Rig, method: &str) {
    select(&rig.fake, "a", None);
    if let Ok(choice) = rig.fake.answer.lock().unwrap().as_mut() {
        choice["account"]["method"] = json!(method);
    }
}

async fn paid(binding: Binding) -> Rig {
    let rig = Rig::start(binding, false, false).await;
    owner_reads_unpriced(&rig, true);
    admit(&rig, "apikey");
    rig
}

fn allow_on(hold: &str) -> Value {
    json!({"decision":"allow","hold_id":hold,"hold_expires_at_ms":9_000_000})
}

fn answers(rig: &Rig, verdict: Value) {
    *rig.fake.verdict_reply.lock().unwrap() = Ok(verdict);
}

fn owed(rig: &Rig) -> Option<String> {
    let work = rig.f.runner.store.next_budget_release().unwrap();
    work.map(|work| work.hold_id)
}

/// The question whether a limit applies by now: under the run's admission, on its sign-in. The
/// step's price isn't known, which is not the same as zero.
fn assert_asks_for_a_limit(rig: &Rig, body: &Value) {
    let admission = rig.fake.account_requests()[0]["admission_id"].clone();
    assert_eq!(body["request_id"], admission);
    assert_eq!(body["credential_id"], "key-a");
    assert!(body.get("est_cost_nanos").is_none(), "{body}");
    assert!(body.get("hold_id").is_none());
}

#[tokio::test(start_paused = true)]
async fn a_paid_run_without_a_hold_asks_before_each_step_and_writes_nothing() {
    let rig = paid(stand_in::owner()).await;
    rig.fake
        .budget_lists
        .lock()
        .unwrap()
        .insert(cortexkit_role_budget::BUDGET_RUN_APPROVAL_CAPABILITY.into());
    assert_eq!(rig.main("one").await["choice"]["credential_id"], "key-a");
    rig.counted("step-one");
    let before = rig.f.runner.store.write_transactions();
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    assert_eq!(rig.f.runner.store.write_transactions(), before);
    let calls = rig.calls("budget.verdict");
    assert_eq!(calls.len(), 2);
    for call in &calls {
        assert_asks_for_a_limit(&rig, call);
        assert_eq!(call["run_id"], rig.run, "a card can cover the turn");
    }
    assert!(rig.stored().budget_hold.is_none());
    // A title or a summary spends beside the run and is never asked about.
    let mut side = request("title");
    side.as_object_mut().unwrap().remove("step");
    assert_eq!(rig.ask(&side).await["choice"]["credential_id"], "key-a");
    assert_eq!(rig.calls("budget.verdict").len(), 2);
}

/// An owner from before questions without an amount is asked about zero, as it always was. Zero is
/// no step of the run: with the run named, the person would be asked to allow $0.00.
#[tokio::test(start_paused = true)]
async fn an_owner_that_takes_only_amounts_is_asked_about_zero() {
    let rig = paid(stand_in::owner()).await;
    owner_reads_unpriced(&rig, false);
    rig.fake
        .budget_lists
        .lock()
        .unwrap()
        .insert(cortexkit_role_budget::BUDGET_RUN_APPROVAL_CAPABILITY.into());
    answers(&rig, allow_on("hold-late"));
    assert_eq!(rig.main("one").await["choice"]["credential_id"], "key-a");
    let [asked] = rig.calls("budget.verdict").try_into().unwrap();
    assert_eq!(asked["est_cost_nanos"], 0);
    assert!(asked.get("run_id").is_none(), "{asked}");
    assert_eq!(rig.stored().budget_hold.unwrap().hold_id, "hold-late");
}

#[tokio::test(start_paused = true)]
async fn a_subscription_run_without_a_hold_asks_nothing() {
    for method in ["oauth", "chatgpt", "antigravity"] {
        let rig = Rig::start(stand_in::owner(), false, false).await;
        admit(&rig, method);
        for step in ["one", "two"] {
            assert_eq!(rig.main(step).await["choice"]["credential_id"], "key-a");
        }
        assert!(rig.calls("budget.verdict").is_empty(), "{method}");
    }
}

#[tokio::test(start_paused = true)]
async fn paid_credits_subscription_checks_before_sending_and_negotiates_the_plugin_mark() {
    let rig = Rig::start(stand_in::owner(), false, false).await;
    owner_reads_unpriced(&rig, true);
    admit(&rig, "chatgpt");
    rig.fake.answer.lock().unwrap().as_mut().unwrap()["paid_credits"] = json!(true);
    let mut capable = request("marked");
    capable["paid_credits"] = json!(true);
    let response = rig.ask(&capable).await;
    assert_eq!(response["choice"]["credential_id"], "key-a");
    assert_eq!(response["choice"]["paid_credits"], true);
    let calls = rig.calls("budget.verdict");
    assert_eq!(calls.len(), 1);
    assert_asks_for_a_limit(&rig, &calls[0]);

    let mut old = request("old-plugin");
    let response = rig.ask(&old).await;
    assert_eq!(response["choice"]["credential_id"], "key-a");
    assert!(response["choice"].get("paid_credits").is_none());
    old["paid_credits"] = json!("true");
    assert!(rig.ask(&old).await["choice"].get("paid_credits").is_none());

    let before = rig.calls("budget.verdict").len();
    rig.f.runner.set_account_reuse(false);
    admit(&rig, "chatgpt");
    let mut next = request("renewed-plan");
    next["paid_credits"] = json!(true);
    let response = rig.ask(&next).await;
    assert_eq!(response["choice"]["credential_id"], "key-a");
    assert!(response["choice"].get("paid_credits").is_none());
    assert_eq!(rig.calls("budget.verdict").len(), before);
}

/// The person sets the first limit while the run is at work.
#[tokio::test(start_paused = true)]
async fn a_limit_set_in_the_middle_of_a_run_holds_from_its_next_step() {
    let rig = paid(stand_in::owner()).await;
    rig.main("one").await;
    rig.counted("step-one");
    answers(&rig, allow_on("hold-late"));
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    let run = rig.stored();
    let hold = run.budget_hold.expect("the run took the hold");
    let admission = rig.fake.account_requests()[0]["admission_id"].clone();
    assert_eq!(hold.hold_id, "hold-late");
    assert_eq!(json!(hold.admission_id), admission);
    let calls = rig.calls("budget.verdict");
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_asks_for_a_limit(&rig, &calls[1]);
    // From then on the run is a held one, and pauses at the limit.
    rig.counted("step-two");
    answers(&rig, refused());
    let stopped = rig.main("three").await;
    assert_eq!(stopped["refused"]["routing_code"], "spend_limit");
    let calls = rig.calls("budget.verdict");
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2]["hold_id"], "hold-late");
    assert_eq!(owed(&rig), None);
    assert_sample("without-a-hold", &calls[1]);
    assert_sample("next-step", &calls[2]);
}

/// The owner doesn't have to say how long it keeps a hold. The run takes it all the same.
#[tokio::test(start_paused = true)]
async fn a_hold_whose_owner_names_no_end_is_taken() {
    let rig = paid(stand_in::owner()).await;
    answers(&rig, json!({"decision":"allow","hold_id":"hold-open"}));
    assert_eq!(rig.main("one").await["choice"]["credential_id"], "key-a");
    let hold = rig.stored().budget_hold.expect("the run took the hold");
    assert_eq!(hold.hold_id, "hold-open");
    assert!(hold.expires_at_ms > crate::now().0);
}

/// A run's first step has no price yet. The owner allowed it and gave the hold, so it isn't asked
/// about the same step again. The next step without a price is asked about.
#[tokio::test(start_paused = true)]
async fn a_first_step_that_finds_its_hold_is_asked_about_once() {
    let rig = paid(stand_in::owner()).await;
    answers(&rig, allow_on("hold-late"));
    assert_eq!(rig.main("one").await["choice"]["credential_id"], "key-a");
    let [first] = rig.calls("budget.verdict").try_into().unwrap();
    assert_asks_for_a_limit(&rig, &first);
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    let calls = rig.calls("budget.verdict");
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_sample("on-the-new-hold", &calls[1]);
}

/// `call` as the Spending Tracker reads it: the body `name` of
/// `test-vectors/thalamus-budget-bodies-v4`.
fn assert_sample(name: &str, call: &Value) {
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/thalamus-budget-bodies-v4/requests.json");
    let recorded: Value = serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
    let mut body = call.clone();
    // The run's own ids differ in every run of a test.
    body["request_id"] = recorded[name]["request_id"].clone();
    assert_eq!(body, recorded[name], "{name}");
}

/// The limit is already passed when the run hears of it: it stops there, and goes on once the
/// person allows more.
#[tokio::test(start_paused = true)]
async fn a_run_without_a_hold_pauses_at_a_passed_limit_and_goes_on_with_a_hold() {
    for (denial, verdict) in [(refused(), "refuse"), (pending(), "pending")] {
        let rig = paid(stand_in::owner()).await;
        rig.main("one").await;
        rig.counted("step-one");
        answers(&rig, denial);
        let stopped = rig.main("two").await;
        assert_eq!(stopped["refused"]["routing_code"], "spend_limit");
        assert_eq!(stopped["refused"]["budget_verdict"], verdict);
        assert_eq!(rig.main("two").await, stopped, "a paused run asks nothing");
        assert_eq!(rig.calls("budget.verdict").len(), 2);
        let run = rig.stored();
        assert!(run.is_spend_paused() && run.budget_hold.is_none());

        answers(&rig, allow_on("hold-late"));
        super::unpriced::granted_with_the_present_answer(&rig).await;
        let calls = rig.calls("budget.verdict");
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[2], calls[1], "the same question is asked again");
        let hold = rig.stored().budget_hold.expect("the allowance is a hold");
        assert_eq!(hold.hold_id, "hold-late");
        assert_eq!(rig.main("two-b").await["choice"]["credential_id"], "key-a");
        assert_eq!(rig.calls("budget.verdict").len(), 3, "allowed already");
        rig.counted("step-two");
        rig.main("three").await;
        let calls = rig.calls("budget.verdict");
        assert_eq!(calls.len(), 4);
        assert_eq!(calls[3]["hold_id"], "hold-late");
    }
}

/// Routing answers without a hold when the budget owner is away for a moment, and the run loses
/// the hold it had. The next look finds the limit again.
#[tokio::test(start_paused = true)]
async fn a_run_that_lost_its_hold_finds_the_limit_again() {
    let rig = paid(stand_in::owner()).await;
    rig.f.runner.set_account_reuse(false);
    if let Ok(choice) = rig.fake.answer.lock().unwrap().as_mut() {
        choice["budget_hold"] = json!({"hold_id":"hold-a","expires_at_ms":9_000_000});
    }
    rig.main("one").await;
    rig.counted("step-one");
    assert_eq!(rig.stored().budget_hold.unwrap().hold_id, "hold-a");
    admit(&rig, "apikey");
    answers(&rig, allow_on("hold-b"));
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    assert_eq!(rig.stored().budget_hold.unwrap().hold_id, "hold-b");
    assert_eq!(owed(&rig).as_deref(), Some("hold-a"));
}

/// The run ends while the owner is asked. The hold it places then belongs to nobody, and is
/// given back.
#[tokio::test(start_paused = true)]
async fn a_hold_that_comes_too_late_is_given_back() {
    let rig = paid(stand_in::owner()).await;
    rig.main("one").await;
    rig.counted("step-one");
    answers(&rig, allow_on("hold-late"));
    let (entered, release) = rig.stall_owner();
    let step = rig.spawn(request("two"));
    entered.await.unwrap();
    rig.rewrite(|run| run.cancel_requested = true);
    release.send(()).unwrap();
    assert_eq!(step.await.unwrap(), ended());
    assert!(rig.stored().budget_hold.is_none());
    assert_eq!(owed(&rig).as_deref(), Some("hold-late"));
}

#[tokio::test(start_paused = true)]
async fn an_owner_that_doesnt_answer_lets_a_step_out_and_is_asked_again() {
    let rig = paid(stand_in::owner()).await;
    rig.fake.budget_missing.store(true, SeqCst);
    assert_eq!(rig.main("one").await["choice"]["credential_id"], "key-a");
    rig.fake.budget_missing.store(false, SeqCst);
    answers(&rig, refused());
    let stopped = rig.main("two").await;
    assert_eq!(stopped["refused"]["routing_code"], "spend_limit");
}

/// The gateways of Claude Code and Antigravity ask at the same place, by the digest of the
/// request's messages.
#[tokio::test(start_paused = true)]
async fn a_gateway_run_without_a_hold_finds_a_limit_too() {
    let rig = claude_rig(false).await;
    owner_reads_unpriced(&rig, true);
    admit(&rig, "gateway");
    let [one, two, again] = ["one", "two", "again"].map(digest);
    assert_eq!(
        rig.claude_admit(&one, false).await.credential_id(),
        Some("key-a")
    );
    let free = Answer::Forward { step_token: None };
    assert_eq!(rig.gate(&one, Some("key-a")).await, free);
    assert_asks_for_a_limit(&rig, &rig.calls("budget.verdict")[0]);

    answers(&rig, refused());
    let stopped = rig.gate(&two, Some("key-a")).await;
    assert!(matches!(stopped, Answer::Pause { .. }), "{stopped:?}");
    answers(&rig, allow_on("hold-late"));
    super::unpriced::granted_with_the_present_answer(&rig).await;
    let went = rig.gate(&again, Some("key-a")).await;
    let on_a_hold = matches!(
        &went,
        Answer::Forward {
            step_token: Some(_)
        }
    );
    assert!(on_a_hold, "{went:?}");
    assert_eq!(rig.stored().budget_hold.unwrap().hold_id, "hold-late");
}

/// Two steps of a run can ask at once, and the owner gives both the same hold. The second answer
/// doesn't give back the hold that the run stands on.
#[tokio::test(start_paused = true)]
async fn two_steps_that_are_given_the_same_hold_at_once_both_go_out_on_it() {
    let rig = paid(stand_in::owner()).await;
    rig.main("one").await;
    rig.counted("step-one");
    answers(&rig, allow_on("hold-late"));
    let (waiting, unblock) = rig.stall_owner();
    let slow = rig.spawn(request("two"));
    waiting.await.unwrap();
    assert_eq!(rig.main("two-b").await["choice"]["credential_id"], "key-a");
    unblock.send(()).unwrap();
    assert_eq!(slow.await.unwrap()["choice"]["credential_id"], "key-a");
    let hold = rig.stored().budget_hold.expect("the run keeps the hold");
    assert_eq!(hold.hold_id, "hold-late");
    assert_eq!(owed(&rig), None);
}
