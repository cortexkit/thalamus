//! Later steps of a held run whose price nobody knows.
use super::claude_gate::{claude_rig, digest};
use super::*;
use crate::runner::spend_check::{Answer, Question};
use crate::runner::stand_in;
use cortexkit_role_budget::{
    decode_verdict_ask, VerdictAsk, BUDGET_RUN_APPROVAL_CAPABILITY, BUDGET_UNPRICED_CAPABILITY,
    BUDGET_UNPRICED_EXTEND_CAPABILITY,
};
use cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE;

const MODEL_WITHOUT_RATES: &str = "unpriced";
const MODEL_STATED_FREE: &str = "free";

pub(super) fn owner_reads_unpriced(rig: &Rig, reads: bool) {
    let mut lists = rig.fake.budget_lists.lock().unwrap();
    lists.clear();
    if reads {
        lists.extend([
            BUDGET_UNPRICED_CAPABILITY.into(),
            BUDGET_UNPRICED_EXTEND_CAPABILITY.into(),
        ]);
    }
}

fn plugin_owner(harness: &str) -> Binding {
    let mut binding = stand_in::owner();
    binding.identity.harness = harness.into();
    binding
}

/// A run whose first held step went out on a model without rates.
pub(super) async fn unpriced_rig(binding: Binding) -> Rig {
    let rig = Rig::start(binding, false, true).await;
    owner_reads_unpriced(&rig, true);
    assert_eq!(rig.main("one").await["choice"]["credential_id"], "key-a");
    rig.counted_on("step-one", MODEL_WITHOUT_RATES);
    assert!(rig.calls("budget.verdict").is_empty());
    rig
}

fn assert_unpriced(rig: &Rig, body: &Value) {
    let Ok(VerdictAsk::Unpriced(question)) = decode_verdict_ask(body) else {
        panic!("the owner must read a question without an estimate: {body}");
    };
    assert_eq!(body["kind"], "model");
    assert_eq!(question.hold_id.as_deref(), Some("hold-a"));
    assert!(body.get("est_cost_nanos").is_none());
    let run = rig.stored();
    assert_eq!(question.agent_id, run.scope.as_ref().and(run.agent_id));
}

async fn granted(rig: &Rig) {
    *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow"}));
    granted_with_the_present_answer(rig).await;
}

/// The paused run's question is asked again, allowed, and its turn is taken up.
pub(super) async fn granted_with_the_present_answer(rig: &Rig) {
    rig.f.clock.fetch_add(30_000, SeqCst);
    reasked(rig, || !rig.stored().is_spend_paused()).await;
    let runner = &rig.f.runner;
    let mut guard = Some(runner.lock(&rig.session).await);
    runner
        .try_restart_turn(&rig.session, &mut guard)
        .await
        .unwrap();
}

async fn reasked(rig: &Rig, mut until: impl FnMut() -> bool) {
    rig.f.runner.schedule_spend_reask(&rig.session).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !until() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the re-ask settled");
}

#[tokio::test(start_paused = true)]
async fn budget_check_unpriced_plugin_step_gets_the_same_verdicts_as_a_priced_one() {
    for harness in [host::OPENCODE2, host::PI] {
        for verdict in [json!({"decision":"allow"}), refused(), pending()] {
            let mut replies = Vec::new();
            for model in ["opus", MODEL_WITHOUT_RATES] {
                let rig = Rig::start(plugin_owner(harness), false, true).await;
                owner_reads_unpriced(&rig, true);
                rig.main("one").await;
                rig.counted_on("step-one", model);
                *rig.fake.verdict_reply.lock().unwrap() = Ok(verdict.clone());
                let reply = rig.main("two").await;
                assert_eq!(
                    rig.stored().is_spend_paused(),
                    verdict["decision"] != "allow",
                    "{harness} {model} {verdict}"
                );
                assert_eq!(rig.main("two").await["refused"], reply["refused"]);
                let calls = rig.calls("budget.verdict");
                if model == MODEL_WITHOUT_RATES {
                    assert_unpriced(&rig, &calls[0]);
                }
                assert_eq!(calls[0]["credential_id"], "key-a");
                assert!(calls.iter().all(|call| *call == calls[0]));
                replies.push(json!({"credential_id": reply["choice"]["credential_id"],
                    "refused": reply["refused"]}));
            }
            assert_eq!(replies[0], replies[1], "{harness} {verdict}");
        }
    }
}

/// One approval can cover a whole turn, so an owner that offers this is told which turn takes
/// the step. The saved question doesn't have it: an older build refuses to read one that does.
#[tokio::test(start_paused = true)]
async fn budget_check_names_the_turn_to_an_owner_whose_approvals_cover_one() {
    for model in ["opus", MODEL_WITHOUT_RATES] {
        for approves_runs in [true, false] {
            let rig = Rig::start(plugin_owner(host::OPENCODE2), false, true).await;
            owner_reads_unpriced(&rig, true);
            if approves_runs {
                let mut lists = rig.fake.budget_lists.lock().unwrap();
                lists.insert(BUDGET_RUN_APPROVAL_CAPABILITY.into());
            }
            rig.main("one").await;
            rig.counted_on("step-one", model);
            *rig.fake.verdict_reply.lock().unwrap() = Ok(pending());
            rig.main("two").await;
            assert!(rig.stored().is_spend_paused());

            let run_id = approves_runs.then(|| json!(rig.run));
            let asked = rig.calls("budget.verdict");
            assert_eq!(asked[0].get("run_id"), run_id.as_ref(), "{model}");
            assert!(decode_verdict_ask(&asked[0]).is_ok());
            let saved = serde_json::to_string(&rig.stored()).unwrap();
            assert!(saved.contains(asked[0]["request_id"].as_str().unwrap()));
            let checks = json!(rig.stored().spend_checks).to_string();
            assert!(!checks.contains("run_id"), "{checks}");

            // The paused step asks again under the same turn. Before that, such an owner is asked
            // for the hold it keeps, a question that names the placement alone.
            *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow"}));
            granted_with_the_present_answer(&rig).await;
            let (steps, lookups): (Vec<_>, Vec<_>) = rig
                .calls("budget.verdict")
                .into_iter()
                .partition(|asked| asked.get("credential_id").is_some());
            assert_eq!(steps.len(), 2, "{model}");
            for asked in steps {
                assert_eq!(asked.get("run_id"), run_id.as_ref(), "{model}");
            }
            assert_eq!(lookups.len(), usize::from(approves_runs), "{model}");
            assert!(lookups.iter().all(|asked| asked.get("run_id").is_none()));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn budget_check_unpriced_plugin_pause_repeats_its_question_and_resumes_on_an_allow() {
    for harness in [host::OPENCODE2, host::PI] {
        let mut rig = unpriced_rig(plugin_owner(harness)).await;
        *rig.fake.verdict_reply.lock().unwrap() = Ok(pending());
        let denied = rig.main("two").await;
        assert_eq!(denied["refused"]["spend_limit"]["card_id"], "card-a");
        let sent = rig.calls("budget.verdict");

        // The new process prices every model, and still repeats the saved question.
        rig.pricing.all_priced.store(true, SeqCst);
        rig.restart(true);
        *rig.fake.verdict_reply.lock().unwrap() = Ok(refused());
        reasked(&rig, || {
            let restart = rig.stored().restart.unwrap();
            let limit = restart.spend_pause().unwrap().limit().unwrap();
            limit.card_id.is_none()
        })
        .await;
        assert!(rig.stored().is_spend_paused());

        granted(&rig).await;
        assert_eq!(
            rig.main("two").await["refused"]["routing_code"],
            "spend_limit"
        );
        for _ in 0..2 {
            assert_eq!(rig.main("replay").await["choice"]["credential_id"], "key-a");
        }
        let calls = rig.calls("budget.verdict");
        assert_eq!(calls.len(), 3, "the grant covers the resumed step");
        assert!(calls.iter().all(|call| *call == sent[0]));
        assert_unpriced(&rig, &calls[0]);
        assert_eq!(rig.stored().spend_checks.unwrap().ordinal, 2);
    }
}

#[tokio::test(start_paused = true)]
async fn budget_check_unpriced_claude_step_is_allowed_refused_paused_and_resumed() {
    for verdict in [json!({"decision":"allow"}), refused(), pending()] {
        let rig = claude_rig(true).await;
        owner_reads_unpriced(&rig, true);
        let [one, two, replay] = ["first", "second", "replay"].map(digest);
        rig.claude_admit(&one, false).await;
        for _ in 0..2 {
            assert!(matches!(
                rig.gate(&one, Some("key-a")).await,
                Answer::Forward { .. }
            ));
        }
        assert!(
            rig.calls("budget.verdict").is_empty(),
            "routing placed the hold for the first step"
        );
        rig.gate_predecessor_on(1, MODEL_WITHOUT_RATES);
        *rig.fake.verdict_reply.lock().unwrap() = Ok(verdict.clone());
        let answer = rig.gate(&two, Some("key-a")).await;
        let calls = rig.calls("budget.verdict");
        assert_eq!(calls.len(), 1);
        assert_unpriced(&rig, &calls[0]);
        assert_eq!(calls[0]["credential_id"], "key-a");
        if verdict["decision"] == "allow" {
            assert!(matches!(
                answer,
                Answer::Forward {
                    step_token: Some(_)
                }
            ));
            continue;
        }
        let Answer::Pause { spend_limit } = &answer else {
            panic!("{verdict} pauses the run: {answer:?}");
        };
        assert_eq!(
            spend_limit.card_id.as_deref(),
            verdict["card_id"].as_str(),
            "{verdict}"
        );
        assert_eq!(rig.gate(&two, Some("key-a")).await, answer);
        assert_eq!(rig.calls("budget.verdict"), calls);

        granted(&rig).await;
        for _ in 0..2 {
            assert!(matches!(
                rig.gate(&replay, Some("key-a")).await,
                Answer::Forward { .. }
            ));
        }
        assert_eq!(
            rig.calls("budget.verdict"),
            [calls[0].clone(), calls[0].clone()]
        );
        assert_eq!(rig.stored().spend_checks.unwrap().ordinal, 2);
    }
}

#[tokio::test(start_paused = true)]
async fn budget_check_unpriced_step_goes_out_unasked_while_the_owner_does_not_read_it() {
    let rig = unpriced_rig(stand_in::owner()).await;
    owner_reads_unpriced(&rig, false);
    // An answer that would pause the run, were the owner asked.
    *rig.fake.verdict_reply.lock().unwrap() = Ok(refused());
    for id in ["two", "two"] {
        assert_eq!(rig.main(id).await["choice"]["credential_id"], "key-a");
    }
    assert!(rig.calls("budget.verdict").is_empty());

    // Another version of the owner takes over while the run goes on, and leaves again.
    owner_reads_unpriced(&rig, true);
    *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow"}));
    rig.counted_on("step-two", MODEL_WITHOUT_RATES);
    assert_eq!(rig.main("three").await["choice"]["credential_id"], "key-a");
    assert_eq!(rig.calls("budget.verdict").len(), 1);
    owner_reads_unpriced(&rig, false);
    *rig.fake.verdict_reply.lock().unwrap() = Ok(refused());
    rig.counted_on("step-three", MODEL_WITHOUT_RATES);
    assert_eq!(rig.main("four").await["choice"]["credential_id"], "key-a");
    assert_eq!(rig.calls("budget.verdict").len(), 1);

    // A priced question needs no capability.
    rig.counted_on("step-four", "opus");
    assert_eq!(
        rig.main("five").await["refused"]["routing_code"],
        "spend_limit"
    );
}

#[tokio::test(start_paused = true)]
async fn budget_check_unpriced_claude_step_goes_out_unasked_while_the_owner_does_not_read_it() {
    let rig = claude_rig(true).await;
    let [one, two] = ["first", "second"].map(digest);
    rig.claude_admit(&one, false).await;
    rig.gate(&one, Some("key-a")).await;
    rig.gate_predecessor_on(1, MODEL_WITHOUT_RATES);
    *rig.fake.verdict_reply.lock().unwrap() = Ok(refused());
    assert!(matches!(
        rig.gate(&two, Some("key-a")).await,
        Answer::Forward { .. }
    ));
    assert!(rig.calls("budget.verdict").is_empty());
    owner_reads_unpriced(&rig, true);
    assert!(matches!(
        rig.gate(&two, Some("key-a")).await,
        Answer::Pause { .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn budget_check_unpriced_first_step_of_every_hold_is_not_asked() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    owner_reads_unpriced(&rig, true);
    *rig.fake.verdict_reply.lock().unwrap() = Ok(refused());
    for id in ["one", "one"] {
        assert_eq!(rig.main(id).await["choice"]["credential_id"], "key-a");
    }
    assert_eq!(rig.fake.budget_discoveries.load(SeqCst), 0);

    // Routing moves the run to another account and places a new hold for its next step.
    rig.counted_on("step-one", MODEL_WITHOUT_RATES);
    rig.f.runner.set_account_reuse(false);
    select(&rig.fake, "b", Some("hold-b"));
    for id in ["two", "two"] {
        assert_eq!(rig.main(id).await["choice"]["credential_id"], "key-b");
    }
    assert_eq!(rig.stored().budget_hold.unwrap().hold_id, "hold-b");
    assert!(rig.calls("budget.verdict").is_empty());

    rig.counted_on("step-two", MODEL_WITHOUT_RATES);
    assert_eq!(
        rig.main("three").await["refused"]["routing_code"],
        "spend_limit"
    );
    let calls = rig.calls("budget.verdict");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["hold_id"], "hold-b");
}

#[tokio::test(start_paused = true)]
async fn budget_check_a_step_after_one_not_stored_yet_is_asked_without_an_estimate() {
    let rig = unpriced_rig(stand_in::owner()).await;
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    // Step two has not been stored when step three goes out.
    assert_eq!(rig.main("three").await["choice"]["credential_id"], "key-a");
    let calls = rig.calls("budget.verdict");
    assert_eq!(calls.len(), 2);
    assert_unpriced(&rig, &calls[1]);
    assert_ne!(calls[0]["request_id"], calls[1]["request_id"]);
}

#[tokio::test(start_paused = true)]
async fn budget_check_a_step_known_to_cost_nothing_is_not_asked() {
    let mut rig = Rig::start(stand_in::owner(), false, true).await;
    owner_reads_unpriced(&rig, true);
    *rig.fake.verdict_reply.lock().unwrap() = Ok(refused());
    rig.main("one").await;
    rig.counted_on("step-one", MODEL_STATED_FREE);
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    let step = rig.stored().spend_checks.unwrap().steps["two"].clone();
    assert!(step.estimate.is_none() && !step.unpriced);
    rig.restart(true);
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    assert!(rig.calls("budget.verdict").is_empty());
}

#[tokio::test(start_paused = true)]
async fn budget_check_a_step_an_older_build_let_go_unasked_stays_unasked() {
    let rig = unpriced_rig(stand_in::owner()).await;
    owner_reads_unpriced(&rig, false);
    rig.main("two").await;
    rig.rewrite(|run| {
        let mut checks = serde_json::to_value(&run.spend_checks).unwrap();
        checks.as_object_mut().unwrap().remove("hold_start");
        let step = checks["steps"]["two"].as_object_mut().unwrap();
        assert_eq!(step.remove("unpriced"), Some(json!(true)));
        step.remove("unpriced_questions");
        run.spend_checks = serde_json::from_value(checks).unwrap();
    });
    owner_reads_unpriced(&rig, true);
    *rig.fake.verdict_reply.lock().unwrap() = Ok(refused());
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    assert!(rig.calls("budget.verdict").is_empty());
    // The next step belongs to this build.
    rig.counted_on("step-two", MODEL_WITHOUT_RATES);
    assert_eq!(
        rig.main("three").await["refused"]["routing_code"],
        "spend_limit"
    );
}

#[tokio::test(start_paused = true)]
async fn budget_check_unpriced_question_is_saved_before_it_is_sent_and_repeated_unchanged() {
    let mut rig = unpriced_rig(stand_in::owner()).await;
    let (waiting, release) = rig.stall_owner();
    let lost = rig.spawn(request("two"));
    tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("the owner is asked")
        .unwrap();
    let sent = rig.calls("budget.verdict")[0].clone();
    assert_unpriced(&rig, &sent);
    let id = sent["request_id"].as_str().unwrap();
    let step = rig.stored().spend_checks.unwrap().steps["two"].clone();
    assert!(step.questions.is_empty());
    assert_eq!(
        serde_json::to_value(&step.unpriced_questions[id]).unwrap(),
        sent
    );
    assert_eq!(lost.await.unwrap()["choice"]["credential_id"], "key-a");
    drop(release);

    // The catalog has learned the price, so a new question would carry an estimate.
    rig.pricing.all_priced.store(true, SeqCst);
    let priced = rig.pricing.calls.lock().unwrap().len();
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    rig.restart(true);
    assert_eq!(rig.main("two").await["choice"]["credential_id"], "key-a");
    assert_eq!(
        rig.calls("budget.verdict"),
        [sent.clone(), sent.clone(), sent.clone()]
    );
    assert_eq!(rig.pricing.calls.lock().unwrap().len(), priced);

    // Another account of the same step is a new question of the same kind.
    *rig.fake.capabilities.lock().unwrap() = Some([ACCOUNT_CONTINUE.into()].into());
    assert_eq!(rig.continuation().await["choice"]["credential_id"], "key-b");
    let moved = rig.calls("budget.verdict")[3].clone();
    assert_unpriced(&rig, &moved);
    assert_eq!(moved["credential_id"], "key-b");
    assert_ne!(moved["request_id"], sent["request_id"]);

    // The next step has a price, and is asked with it on the same hold.
    rig.counted_on("step-two", MODEL_WITHOUT_RATES);
    assert_eq!(rig.main("three").await["choice"]["credential_id"], "key-b");
    assert_eq!(rig.calls("budget.verdict")[4]["est_cost_nanos"], 86_000);
}

#[test]
fn budget_check_a_question_reads_back_as_the_kind_it_was_saved() {
    let unpriced = json!({"request_id":"step", "kind":"model", "hold_id":"hold"});
    let mut priced = unpriced.clone();
    priced["est_cost_nanos"] = json!(7);
    for (saved, is_unpriced) in [(unpriced, true), (priced, false)] {
        let question: Question = serde_json::from_value(saved.clone()).unwrap();
        assert_eq!(question.is_unpriced(), is_unpriced);
        assert_eq!(serde_json::to_value(question).unwrap(), saved);
    }
    let null = json!({"request_id":"step", "kind":"model", "est_cost_nanos":null});
    assert!(serde_json::from_value::<Question>(null).is_err());
}
