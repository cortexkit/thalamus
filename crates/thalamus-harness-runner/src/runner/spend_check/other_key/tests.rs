use super::*;
use crate::routing::{tests::Fake, CallFailure};
use crate::runner::{host, stand_in};
use std::collections::BTreeSet;

const EXPIRES: u64 = 4_000_000_000_000;

fn grant(key: &str, method: Option<&str>, hold: bool, credits: bool) -> Value {
    // Every account answer names a decision, also one to a question without any.
    let mut reply = json!({"account":{"account_id":key,"credential_id":key},
        "reason":{"decision_id":format!("acd_{key}")}});
    if let Some(method) = method {
        reply["account"]["method"] = json!(method);
    }
    if hold {
        reply["budget_hold"] = json!({"hold_id":format!("hold-{key}"), "expires_at_ms":EXPIRES});
    }
    if credits {
        reply["paid_credits"] = json!(true);
    }
    reply
}

fn limit(scope: &str, id: &str) -> Value {
    json!({"scope":scope,"id":id,"period":"day","limit_nanos":100,
        "spent_nanos":100,"resets_at_ms":EXPIRES})
}

fn refusal(scope: &str, id: &str) -> Value {
    json!({"decision":"refuse", "limit":limit(scope,id)})
}

fn invalid_search(field: &str) -> Value {
    json!({"code":"invalid_request", "detail":{"field":field}})
}

fn attach(f: &stand_in::Fixture, fake: &Arc<Fake>, on: bool) {
    f.runner
        .set_routing(Relay::open(fake.clone(), f.store.clone(), None).unwrap());
    f.runner.set_spend_check_waits(true);
    f.runner.set_spending_unsettled(true);
    f.runner.set_spend_limit_refusals(true);
    f.runner.set_account_reuse(true);
    f.runner.set_other_key_at_limit(on);
}

fn fake() -> Arc<Fake> {
    let fake = Fake::new();
    *fake.capabilities.lock().unwrap() = Some(BTreeSet::from([
        "account_for_card".into(),
        "account_for_other_key".into(),
        "account_release".into(),
    ]));
    fake.budget_lists.lock().unwrap().extend([
        cortexkit_role_budget::BUDGET_UNPRICED_CAPABILITY.into(),
        cortexkit_role_budget::BUDGET_UNPRICED_EXTEND_CAPABILITY.into(),
    ]);
    *fake.answer.lock().unwrap() = Ok(grant("a", Some("apikey"), true, false));
    fake
}

async fn start(f: &stand_in::Fixture, owner: &Binding, refuses: bool) -> (String, String) {
    let mut params = json!({"prompt":"a model step", "send_id":"first",
        "model":{"provider":"anthropic","model":"opus"}});
    if refuses {
        params["on_spend_limit"] = json!("refuse");
    }
    let answer = f.call(owner, "session.send", params).await.unwrap();
    let session = owner.session_ref().unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    let run = answer["run_id"]
        .as_str()
        .map(str::to_owned)
        .or_else(|| {
            f.runner
                .admitted_run(&session)
                .unwrap()
                .map(|run| run.run_id)
        })
        .unwrap_or_else(|| panic!("the send did not start a run: {answer}"));
    (session, run)
}

async fn step(f: &stand_in::Fixture, session: &str, id: &str) -> Value {
    f.runner
        .route_account_reply(
            session,
            &json!({"op":"account_for", "provider":"anthropic",
        "model":"opus","request_id":id,"step":"main","refusals":true}),
        )
        .await
}

fn questions(fake: &Fake, method: &str) -> Vec<Value> {
    fake.calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, op, _)| op == method)
        .map(|(_, _, body)| body.clone())
        .collect()
}

/// The admissions that Routing was told are over, each with its run. Waits for the first one.
async fn ended_admissions(fake: &Fake) -> Vec<(String, String)> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let ended: Vec<_> = questions(fake, "route.account_observe")
                .into_iter()
                .filter(|told| told["kind"] == "run_finished")
                .map(|told| {
                    let name = |member: &str| told[member].as_str().unwrap().to_owned();
                    (name("admission_id"), name("run_id"))
                })
                .collect();
            if !ended.is_empty() {
                return ended;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Routing hears that the first admission is over")
}

fn searches(fake: &Fake) -> Vec<Value> {
    questions(fake, "route.account_for")
        .into_iter()
        .filter(|body| body.get("other_key").is_some())
        .collect()
}

#[tokio::test(start_paused = true)]
async fn spending_key_group_is_not_advertised_until_enabled() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    for on in [false, true] {
        f.runner.set_other_key_at_limit(on);
        let description = f.call(&owner, "role.describe", json!({})).await.unwrap();
        assert_eq!(
            description["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .any(|group| group == cortexkit_role_llm_runner::capabilities::OTHER_KEY_AT_LIMIT),
            on
        );
    }
}

#[tokio::test(start_paused = true)]
async fn spending_key_switches_plugin_steps_and_keeps_each_question_separate() {
    for (spare_refuses, no_hold) in [(false, false), (true, false), (false, true)] {
        let host = if no_hold { host::PI } else { host::OPENCODE2 };
        let f = stand_in::fixture_for(host);
        let mut owner = stand_in::owner();
        owner.identity.harness = host.into();
        let fake = fake();
        attach(&f, &fake, true);
        let (session, run) = start(&f, &owner, false).await;
        assert_eq!(
            step(&f, &session, "one").await["choice"]["credential_id"],
            "a"
        );
        let a = f
            .runner
            .admitted_run(&session)
            .unwrap()
            .unwrap()
            .budget_hold
            .unwrap();
        fake.account_script
            .lock()
            .unwrap()
            .push_back(Box::new(move || {
                Ok(grant("b", Some("apikey"), !no_hold, false))
            }));
        {
            let mut budget = fake.verdict_script.lock().unwrap();
            budget.push_back(Ok(refusal("sign_in", "a")));
            if spare_refuses {
                fake.account_script
                    .lock()
                    .unwrap()
                    .push_back(Box::new(|| Ok(grant("c", Some("apikey"), true, false))));
                budget.push_back(Ok(refusal("sign_in", "b")));
            }
            if no_hold {
                budget.push_back(Ok(
                    json!({"decision":"allow","hold_id":"hold-b","hold_expires_at_ms":EXPIRES}),
                ));
            }
        }
        let payer = if spare_refuses { "c" } else { "b" };
        let answer = step(&f, &session, "two").await;
        assert_eq!(
            answer["choice"]["credential_id"],
            payer,
            "{answer}; calls: {:?}",
            fake.calls.lock().unwrap()
        );
        let search = searches(&fake);
        assert_eq!(search.len(), 1 + usize::from(spare_refuses));
        assert_eq!(
            search[0]["other_key"],
            json!({"admission_id":a.admission_id,"limited_keys":["a"]})
        );
        let verdicts = questions(&fake, "budget.verdict");
        let expected = if spare_refuses {
            vec!["a", "b", "c"]
        } else {
            vec!["a", "b"]
        };
        assert_eq!(
            verdicts
                .iter()
                .map(|ask| ask["credential_id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            expected
        );
        assert!(verdicts.iter().all(|ask| ask["card"] == "never"));
        assert_eq!(verdicts[1].get("hold_id").is_none(), no_hold);
        assert_ne!(verdicts[0]["request_id"], verdicts[1]["request_id"]);
        if spare_refuses {
            assert_ne!(search[0]["admission_id"], search[1]["admission_id"]);
            assert_eq!(search[1]["other_key"]["limited_keys"], json!(["a", "b"]));
        }
        let current = f.runner.admitted_run(&session).unwrap().unwrap();
        assert_eq!(current.run_id, run);
        assert_eq!(current.spend_checks.unwrap().ordinal, 2);
        assert_eq!(
            current.budget_hold.unwrap().hold_id,
            format!("hold-{payer}")
        );
        assert!(f
            .runner
            .store
            .next_budget_release()
            .unwrap()
            .unwrap()
            .ended_run_id
            .is_none());
        // The turn goes on, but it is over for the first key's account.
        let ended = ended_admissions(&fake).await;
        assert_eq!(ended, [(a.admission_id.clone(), run.clone())]);
    }
}

/// The search repeats the decision that the run was started under, and nothing of the decision
/// that the account answer names by itself: Routing refuses a search with that one.
#[tokio::test(start_paused = true)]
async fn spending_key_search_names_only_the_runs_own_decision() {
    for decision in [None, Some("dec_1")] {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let fake = fake();
        attach(&f, &fake, true);
        let named = |key: &str| {
            let mut answer = grant(key, Some("apikey"), true, false);
            if let Some(decision) = decision {
                answer["reason"]["decision_id"] = json!(decision);
            }
            answer
        };
        *fake.answer.lock().unwrap() = Ok(named("a"));
        let mut params = json!({"prompt":"a model step", "send_id":"first",
            "model":{"provider":"anthropic","model":"opus"}});
        if let Some(decision) = decision {
            params["route_decision_id"] = json!(decision);
        }
        f.call(&owner, "session.send", params).await.unwrap();
        let session = owner.session_ref().unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        step(&f, &session, "one").await;
        let granted = named("b");
        fake.account_script
            .lock()
            .unwrap()
            .push_back(Box::new(move || Ok(granted)));
        fake.verdict_script
            .lock()
            .unwrap()
            .push_back(Ok(refusal("sign_in", "a")));
        let answer = step(&f, &session, "two").await;
        assert_eq!(answer["choice"]["credential_id"], "b", "{answer}");
        let search = searches(&fake);
        assert_eq!(search.len(), 1, "{decision:?}");
        assert_eq!(
            search[0].get("decision_id").and_then(Value::as_str),
            decision
        );
    }
}

/// The budget owner allows a key without a limit without placing a hold. The run goes on with it,
/// and each later step asks again, because the person can set a limit at any time.
#[tokio::test(start_paused = true)]
async fn spending_key_goes_on_with_a_key_that_has_no_limit() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let fake = fake();
    attach(&f, &fake, true);
    let (session, run) = start(&f, &owner, false).await;
    step(&f, &session, "one").await;
    let first = f.runner.admitted_run(&session).unwrap().unwrap();
    let first = first.budget_hold.unwrap();
    let bare = || Ok(json!({"decision":"allow"}));
    let asks = |answer: Result<Value, CallFailure>| {
        fake.verdict_script.lock().unwrap().push_back(answer);
    };
    let payer = |answer: Value| answer["choice"]["credential_id"].clone();
    fake.account_script
        .lock()
        .unwrap()
        .push_back(Box::new(|| Ok(grant("b", Some("apikey"), false, false))));
    asks(Ok(refusal("sign_in", "a")));
    asks(bare());
    assert_eq!(payer(step(&f, &session, "two").await), "b");
    let search = searches(&fake);
    assert_eq!(search.len(), 1);
    let admission = &search[0]["admission_id"];
    let current = f.runner.admitted_run(&session).unwrap().unwrap();
    assert!(current.budget_hold.is_none());
    let owed = f.runner.store.next_budget_release().unwrap().unwrap();
    assert_eq!(owed.hold_id, first.hold_id);
    assert_eq!(
        ended_admissions(&fake).await,
        [(first.admission_id.clone(), run.clone())]
    );

    // The host sends the step again, also after a restart: nothing is asked a second time.
    assert_eq!(payer(step(&f, &session, "two").await), "b");
    let f = reopen(f, &fake).await;
    assert_eq!(payer(step(&f, &session, "two").await), "b");
    assert_eq!(questions(&fake, "budget.verdict").len(), 2);

    // The next step asks about the new admission, and a limit that the person sets now counts.
    asks(bare());
    assert_eq!(payer(step(&f, &session, "three").await), "b");
    asks(Ok(
        json!({"decision":"allow","hold_id":"hold-b","hold_expires_at_ms":EXPIRES}),
    ));
    assert_eq!(payer(step(&f, &session, "four").await), "b");
    let asked = questions(&fake, "budget.verdict");
    for question in &asked[1..] {
        assert_eq!(question["credential_id"], "b");
        assert_eq!(&question["request_id"], admission);
        assert!(question.get("hold_id").is_none());
    }
    let current = f.runner.admitted_run(&session).unwrap().unwrap();
    let hold = current.budget_hold.unwrap();
    assert_eq!(
        (hold.hold_id.as_str(), &json!(hold.admission_id)),
        ("hold-b", admission)
    );
    assert_eq!(current.run_id, run);
    assert!(questions(&fake, "route.account_release").is_empty());

    // That limit is reached, too.
    fake.account_script
        .lock()
        .unwrap()
        .push_back(Box::new(|| Ok(grant("c", Some("apikey"), false, false))));
    asks(Ok(refusal("sign_in", "b")));
    asks(bare());
    assert_eq!(payer(step(&f, &session, "five").await), "c");
    let search = searches(&fake);
    assert_eq!(search.len(), 2);
    assert_eq!(
        search[1]["other_key"]["admission_id"],
        search[0]["admission_id"]
    );
    assert_eq!(search[1]["other_key"]["limited_keys"], json!(["b"]));
}

/// No limit applied when the run began. The person sets one that is reached already: the very next
/// step goes out on another key, and nobody is asked.
#[tokio::test(start_paused = true)]
async fn spending_key_switches_at_a_limit_that_is_set_while_the_run_works() {
    for spare_has_limit in [false, true] {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let fake = fake();
        *fake.answer.lock().unwrap() = Ok(grant("a", Some("apikey"), false, false));
        attach(&f, &fake, true);
        let (session, run) = start(&f, &owner, false).await;
        *fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow"}));
        let payer = |answer: Value| answer["choice"]["credential_id"].clone();
        assert_eq!(payer(step(&f, &session, "one").await), "a");
        let current = f.runner.admitted_run(&session).unwrap().unwrap();
        assert!(current.budget_hold.is_none());

        fake.account_script
            .lock()
            .unwrap()
            .push_back(Box::new(move || {
                Ok(grant("b", Some("apikey"), spare_has_limit, false))
            }));
        fake.verdict_script.lock().unwrap().extend([
            Ok(refusal("sign_in", "a")),
            Ok(json!({"decision":"allow","hold_id":"hold-a","hold_expires_at_ms":EXPIRES})),
            Ok(refusal("sign_in", "a")),
        ]);
        assert_eq!(payer(step(&f, &session, "two").await), "b");
        let asked = questions(&fake, "budget.verdict");
        let [one, two, zero, on_hold, spare] = asked.as_slice() else {
            panic!("{asked:#?}")
        };
        assert!(asked.iter().all(|ask| ask["card"] == "never"), "{asked:#?}");
        for ask in [one, two] {
            assert!(ask.get("est_cost_nanos").is_none(), "{ask}");
            assert!(ask.get("hold_id").is_none(), "{ask}");
        }
        assert_eq!(zero["est_cost_nanos"], 0);
        assert_eq!(zero["request_id"], two["request_id"]);
        assert_eq!(on_hold["hold_id"], "hold-a");
        assert_eq!(spare["credential_id"], "b");
        let search = searches(&fake);
        assert_eq!(search.len(), 1);
        assert_eq!(search[0]["other_key"]["admission_id"], one["request_id"]);
        let current = f.runner.admitted_run(&session).unwrap().unwrap();
        assert_eq!(current.run_id, run);
        assert_eq!(current.budget_hold.is_some(), spare_has_limit);
        // The first key's hold covered no request.
        let owed = f.runner.store.next_budget_release().unwrap().unwrap();
        assert_eq!(owed.hold_id, "hold-a");
        assert_eq!(payer(step(&f, &session, "three").await), "b");
    }
}

/// The same when no other key helps: the person is asked once, and only after the search.
#[tokio::test(start_paused = true)]
async fn spending_key_asks_the_person_when_no_key_has_room_at_such_a_limit() {
    for reason in ["no_other_key", "wider"] {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let fake = fake();
        *fake.answer.lock().unwrap() = Ok(grant("a", Some("apikey"), false, false));
        attach(&f, &fake, true);
        let (session, _) = start(&f, &owner, false).await;
        fake.verdict_script
            .lock()
            .unwrap()
            .push_back(Ok(json!({"decision":"allow"})));
        step(&f, &session, "one").await;

        let mut script = vec![];
        if reason == "wider" {
            script.push(Ok(refusal("project", "p")));
        } else {
            fake.account_script
                .lock()
                .unwrap()
                .push_back(Box::new(|| Err(json!({"code":"no_other_key"}))));
            script.extend([
                Ok(refusal("sign_in", "a")),
                Ok(json!({"decision":"allow","hold_id":"hold-a","hold_expires_at_ms":EXPIRES})),
                Ok(refusal("sign_in", "a")),
            ]);
        }
        script.push(Ok(
            json!({"decision":"pending","limit":limit("sign_in","a"),"card_id":"card-a"}),
        ));
        fake.verdict_script.lock().unwrap().extend(script);
        let answer = step(&f, &session, "two").await;
        assert_eq!(
            answer["refused"]["spend_limit"]["card_id"], "card-a",
            "{answer}"
        );
        let asked = questions(&fake, "budget.verdict");
        let cards = asked.iter().filter(|ask| ask.get("card").is_none());
        assert_eq!(cards.count(), 1, "{reason}: {asked:#?}");
        let last = asked.last().unwrap();
        assert!(last.get("card").is_none(), "{last}");
        assert_eq!(last["credential_id"], "a");
        assert_eq!(
            last.get("hold_id").is_some(),
            reason == "no_other_key",
            "{last}"
        );
        assert_eq!(searches(&fake).len(), usize::from(reason == "no_other_key"));
    }
}

/// The budget owner answers the step on the new key only after the run was paused for that answer.
/// The run goes on with this key by itself, whether the answer places a hold or not.
#[tokio::test(start_paused = true)]
async fn spending_key_found_before_a_wait_is_used_after_it() {
    for has_limit in [true, false] {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let fake = fake();
        attach(&f, &fake, true);
        let (session, run) = start(&f, &owner, false).await;
        step(&f, &session, "one").await;
        fake.account_script
            .lock()
            .unwrap()
            .push_back(Box::new(|| Ok(grant("b", Some("apikey"), false, false))));
        let mut allow = json!({"decision":"allow"});
        if has_limit {
            allow["hold_id"] = json!("hold-b");
            allow["hold_expires_at_ms"] = json!(EXPIRES);
        }
        fake.verdict_script.lock().unwrap().extend([
            Ok(refusal("sign_in", "a")),
            Err(CallFailure::Unreachable),
            Ok(allow.clone()),
        ]);
        let waits = step(&f, &session, "two").await;
        assert_eq!(waits["refused"]["routing_code"], spend_wait::UNAVAILABLE);
        f.clock.fetch_add(10_000, Ordering::SeqCst);
        f.runner.schedule_spend_reask(&session).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let run = f.runner.admitted_run(&session).unwrap().unwrap();
                if run.spend_stop().is_none() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the answer ends the wait");

        // The host starts the paused step again under a name of its own.
        f.runner
            .store
            .write(&session, |tx| {
                let mut current = tx.run_state::<RunRecord>(&run)?.unwrap();
                let restart = current.restart.as_mut().unwrap();
                restart.go_on_with_held_step();
                tx.put_run_state(&run, &current)
            })
            .unwrap();
        fake.verdict_script.lock().unwrap().push_back(Ok(allow));
        let goes_on = step(&f, &session, "two again").await;
        assert_eq!(goes_on["choice"]["credential_id"], "b", "{goes_on}");
        assert_eq!(searches(&fake).len(), 1);
        // An allowed step on a hold isn't asked about again. Without one, each request asks.
        let asked = questions(&fake, "budget.verdict").len();
        assert_eq!(asked, if has_limit { 3 } else { 4 });
        let current = f.runner.admitted_run(&session).unwrap().unwrap();
        assert_eq!(current.run_id, run);
        assert_eq!(current.budget_hold.is_some(), has_limit);
    }
}

/// Routing leaves out the keys that the question names as used up. If it grants one of them
/// anyway, the step waits and asks again: that key's limit has already said no.
#[tokio::test(start_paused = true)]
async fn spending_key_never_tries_a_refused_key_again() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let fake = fake();
    attach(&f, &fake, true);
    let (session, _) = start(&f, &owner, false).await;
    step(&f, &session, "one").await;
    {
        let mut routes = fake.account_script.lock().unwrap();
        for _ in 0..2 {
            routes.push_back(Box::new(|| Ok(grant("b", Some("apikey"), true, false))));
        }
        routes.push_back(Box::new(|| Ok(grant("c", Some("apikey"), true, false))));
    }
    fake.verdict_script.lock().unwrap().extend([
        Ok(refusal("sign_in", "a")),
        Ok(refusal("sign_in", "b")),
        Ok(json!({"decision":"allow"})),
    ]);

    let waiting = step(&f, &session, "two").await;
    assert_eq!(
        waiting["refused"]["routing_code"],
        spend_wait::UNAVAILABLE,
        "{waiting}"
    );
    let asked = |fake: &Fake| {
        questions(fake, "budget.verdict")
            .iter()
            .map(|ask| ask["credential_id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(asked(&fake), ["a", "b"]);

    f.clock.fetch_add(10_000, Ordering::SeqCst);
    f.runner.schedule_spend_reask(&session).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while asked(&fake).len() < 3 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the waiting step asks again");
    assert_eq!(asked(&fake), ["a", "b", "c"]);
    let search = searches(&fake);
    assert_eq!(search[1]["other_key"]["limited_keys"], json!(["a", "b"]));
    assert_eq!(search[2], search[1]);
}

#[tokio::test(start_paused = true)]
async fn spending_key_wider_limit_or_no_key_asks_the_present_key_once() {
    for reason in [
        "no_other_key",
        // What AI Model Routing 0.1.6 to 0.1.9 say to a run without a decision.
        "older_router",
        "first_wider",
        "other_sign_in",
        "spare_wider",
    ] {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let fake = fake();
        attach(&f, &fake, true);
        let (session, _) = start(&f, &owner, false).await;
        step(&f, &session, "one").await;
        match reason {
            "no_other_key" => fake
                .account_script
                .lock()
                .unwrap()
                .push_back(Box::new(|| Err(json!({"code":"no_other_key"})))),
            "older_router" => fake
                .account_script
                .lock()
                .unwrap()
                .push_back(Box::new(|| Err(invalid_search("other_key.admission_id")))),
            "spare_wider" => fake
                .account_script
                .lock()
                .unwrap()
                .push_back(Box::new(|| Ok(grant("b", Some("apikey"), true, false)))),
            _ => {}
        }
        {
            let mut script = fake.verdict_script.lock().unwrap();
            script.push_back(Ok(match reason {
                "first_wider" => refusal("project", "p"),
                "other_sign_in" => refusal("sign_in", "someone-else"),
                _ => refusal("sign_in", "a"),
            }));
            if reason == "spare_wider" {
                script.push_back(Ok(refusal("project", "p")));
            }
            script.push_back(Ok(
                json!({"decision":"pending","limit":limit("sign_in","a"),"card_id":"card-a"}),
            ));
        }
        let answer = step(&f, &session, "two").await;
        assert_eq!(
            answer["refused"]["spend_limit"]["card_id"], "card-a",
            "{answer}"
        );
        assert_eq!(
            searches(&fake).len(),
            usize::from(!matches!(reason, "first_wider" | "other_sign_in"))
        );
        step(&f, &session, "three").await;
        let asks = questions(&fake, "budget.verdict");
        assert_eq!(
            asks.iter().filter(|ask| ask.get("card").is_none()).count(),
            1
        );
        let last = asks.last().unwrap();
        assert_eq!(last["credential_id"], "a");
        assert_eq!(last["hold_id"], "hold-a");
        assert_ne!(last["request_id"], asks[0]["request_id"]);
    }
}

#[tokio::test(start_paused = true)]
async fn spending_key_refuse_ends_without_a_card_and_only_announces_known_exhaustion() {
    for (reader, exhausted, wider) in [
        (true, true, false),
        (false, true, false),
        (true, false, false),
        (true, false, true),
    ] {
        let f = stand_in::fixture();
        let mut owner = stand_in::owner();
        owner.spend_keys_exhausted = reader;
        let fake = fake();
        attach(&f, &fake, true);
        let (session, run) = start(&f, &owner, true).await;
        step(&f, &session, "one").await;
        fake.verdict_script
            .lock()
            .unwrap()
            .push_back(Ok(refusal("sign_in", "a")));
        if wider {
            fake.account_script
                .lock()
                .unwrap()
                .push_back(Box::new(|| Ok(grant("b", Some("apikey"), true, false))));
            fake.verdict_script
                .lock()
                .unwrap()
                .push_back(Ok(refusal("project", "p")));
        } else {
            let detail = if exhausted {
                json!({"keys_exhausted":true})
            } else {
                json!({})
            };
            fake.account_script
                .lock()
                .unwrap()
                .push_back(Box::new(move || {
                    Err(json!({"code":"no_other_key","detail":detail}))
                }));
        }
        step(&f, &session, "two").await;
        let result = f
            .call(&owner, "run.result", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(result["state"], "error", "{result}");
        assert_eq!(result["error"]["provider_code"], "spend_limit_reached");
        let detail = &result["error"]["detail"];
        assert_eq!(detail["limit"]["id"], if wider { "p" } else { "a" });
        assert_eq!(
            detail.get("keys_exhausted"),
            (reader && exhausted).then_some(&Value::Bool(true))
        );
        let budget = questions(&fake, "budget.verdict");
        assert_eq!(budget.len(), 1 + usize::from(wider));
        assert!(budget.iter().all(|ask| ask["card"] == "never"));
    }
}

#[tokio::test(start_paused = true)]
async fn spending_key_leaves_other_accounts_and_routers_byte_equal() {
    for (method, hold, credits, groups) in [
        (Some("oauth"), true, true, [true, true]), // A no-extra-cost admission may only grant a plan.
        (Some("chatgpt"), false, true, [true, true]),
        (Some("gateway"), false, false, [true, true]),
        (Some("apikey"), false, false, [false, true]),
        (Some("apikey"), false, false, [true, false]),
        (None, true, false, [true, true]),
        (Some("gateway"), true, false, [true, true]),
        (Some("apikey"), true, false, [false, true]),
        (Some("apikey"), true, false, [true, false]),
    ] {
        let mut runs = Vec::new();
        for on in [false, true] {
            let f = stand_in::fixture();
            let owner = stand_in::owner();
            let fake = fake();
            *fake.answer.lock().unwrap() = Ok(grant("a", method, hold, credits));
            {
                let mut capabilities = fake.capabilities.lock().unwrap();
                let names = capabilities.as_mut().unwrap();
                for (supported, name) in groups
                    .into_iter()
                    .zip(["account_for_other_key", "account_for_card"])
                {
                    if !supported {
                        names.remove(name);
                    }
                }
            }
            attach(&f, &fake, on);
            let (session, _) = start(&f, &owner, false).await;
            step(&f, &session, "one").await;
            step(&f, &session, "two").await;
            let replace_ids = |mut bodies: Vec<Value>| {
                for body in &mut bodies {
                    // This is a different run. Its minted values differ, but neither a
                    // member nor the number of questions may change with the switch.
                    for field in ["admission_id", "request_id", "run_id"] {
                        if let Some(value) = body.get_mut(field) {
                            *value = json!(field);
                        }
                    }
                }
                serde_json::to_vec(&bodies).unwrap()
            };
            runs.push((
                replace_ids(questions(&fake, "route.account_for")),
                replace_ids(questions(&fake, "budget.verdict")),
            ));
        }
        assert_eq!(
            runs[0], runs[1],
            "method {method:?}, hold {hold}, groups {groups:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn spending_key_reopens_the_store_and_repeats_the_same_unanswered_question() {
    for phase in ["first", "route", "candidate", "final"] {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let fake = fake();
        attach(&f, &fake, true);
        let (session, run) = start(&f, &owner, false).await;
        step(&f, &session, "one").await;
        {
            let mut script = fake.verdict_script.lock().unwrap();
            if phase != "first" {
                script.push_back(Ok(refusal("sign_in", "a")));
            }
            if phase != "route" {
                script.push_back(Err(CallFailure::Unreachable));
            }
        }
        if phase != "first" {
            fake.account_script
                .lock()
                .unwrap()
                .push_back(Box::new(move || match phase {
                    "route" => Err(Value::Null),
                    "final" => Err(json!({"code":"no_other_key"})),
                    _ => Ok(grant("b", Some("apikey"), true, false)),
                }));
        }
        let reply = step(&f, &session, "two").await;
        assert_eq!(
            reply["refused"]["routing_code"],
            spend_wait::UNAVAILABLE,
            "{phase} {reply}"
        );
        let unresolved = if phase == "route" {
            searches(&fake)
        } else {
            questions(&fake, "budget.verdict")
        };
        let last = unresolved.last().unwrap().clone();
        let count = unresolved.len();

        let f = reopen(f, &fake).await;
        if phase == "route" {
            fake.account_script
                .lock()
                .unwrap()
                .push_back(Box::new(|| Ok(grant("b", Some("apikey"), true, false))));
        }
        f.clock.fetch_add(10_000, Ordering::SeqCst);
        f.runner.schedule_spend_reask(&session).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                let replay = if phase == "route" {
                    searches(&fake)
                } else {
                    questions(&fake, "budget.verdict")
                };
                if let Some(repeated) = replay.get(count) {
                    assert_eq!(last, *repeated, "{phase}");
                    break;
                }
                tokio::task::yield_now().await;
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the stored phase must be replayed");
        let current = f.runner.admitted_run(&session).unwrap().unwrap();
        assert_eq!(current.run_id, run);
        assert_eq!(current.spend_checks.unwrap().ordinal, 2);
    }
}

async fn reopen(f: stand_in::Fixture, fake: &Arc<Fake>) -> stand_in::Fixture {
    let stand_in::Fixture {
        _dir,
        runner,
        host,
        provider,
        clock,
        store,
        ledger,
    } = f;
    let now = clock.load(Ordering::SeqCst);
    drop((runner, host, provider, store, ledger));
    let path = _dir.path().join("store.db");
    let (store, ledger) = tokio::task::spawn_blocking(move || {
        crate::tests::await_lease(&path, std::time::Duration::from_secs(10));
        crate::tests::open(&path)
    })
    .await
    .unwrap();
    let f = stand_in::fixture_over(_dir, host::OPENCODE2, &[host::OPENCODE2], store, ledger);
    attach(&f, fake, true);
    f.clock.store(now, Ordering::SeqCst);
    f
}

async fn waiting_search(
    f: &stand_in::Fixture,
    owner: &Binding,
    fake: &Arc<Fake>,
) -> (String, String, Value) {
    attach(f, fake, true);
    let (session, run) = start(f, owner, false).await;
    assert_eq!(
        step(f, &session, "one").await["choice"]["credential_id"],
        "a"
    );
    fake.verdict_script
        .lock()
        .unwrap()
        .push_back(Ok(refusal("sign_in", "a")));
    fake.account_script
        .lock()
        .unwrap()
        .push_back(Box::new(|| Err(Value::Null)));
    let waiting = step(f, &session, "two").await;
    assert_eq!(
        waiting["refused"]["routing_code"],
        spend_wait::UNAVAILABLE,
        "{waiting}"
    );
    let question = searches(fake).pop().expect("an alternate-key question");
    (session, run, question)
}

#[tokio::test(start_paused = true)]
async fn spending_key_incompatible_router_retires_the_search_and_checks_the_original_key() {
    for reopened in [false, true] {
        for replacement in [false, true] {
            let f = stand_in::fixture();
            let owner = stand_in::owner();
            let fake = fake();
            let (session, run, question) = waiting_search(&f, &owner, &fake).await;
            if replacement {
                *fake.module.lock().unwrap() = Some("replacement".into());
            } else {
                *fake.capabilities.lock().unwrap() =
                    Some(BTreeSet::from(["account_release".into()]));
            }
            let f = if reopened { reopen(f, &fake).await } else { f };
            f.clock.fetch_add(10_000, Ordering::SeqCst);
            f.runner.schedule_spend_reask(&session).unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                loop {
                    let current = f.runner.admitted_run(&session).unwrap().unwrap();
                    if !current.is_spend_paused() {
                        assert_eq!(current.run_id, run);
                        assert_eq!(current.budget_hold.unwrap().hold_id, "hold-a");
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("an incompatible router must not keep the original check paused");
            assert_eq!(searches(&fake), std::slice::from_ref(&question));
            let asks = questions(&fake, "budget.verdict");
            assert_eq!(asks.len(), 2);
            assert_eq!(asks[1]["credential_id"], "a");
            assert_eq!(asks[1]["hold_id"], "hold-a");
            assert_ne!(asks[1]["card"], "never");
            assert_ne!(asks[0]["request_id"], asks[1]["request_id"]);
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                loop {
                    if let Some((module, _, _)) =
                        fake.calls.lock().unwrap().iter().find(|(_, op, body)| {
                            op == "route.account_release"
                                && body["admission_id"] == question["admission_id"]
                        })
                    {
                        assert_eq!(module, "router");
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the abandoned question must be returned to its original router");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn spending_key_original_limit_ends_an_abandoned_search_if_its_hold_cannot_be_checked() {
    for owner_changed in [true, false] {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let fake = fake();
        let (session, run, _) = waiting_search(&f, &owner, &fake).await;
        *fake.module.lock().unwrap() = Some("replacement".into());
        if owner_changed {
            *fake.budget_owner.lock().unwrap() = "new-tracker".into();
        } else {
            fake.budget_lists.lock().unwrap().clear();
        }
        f.clock.fetch_add(10_000, Ordering::SeqCst);
        f.runner.schedule_spend_reask(&session).unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                let result = f
                    .call(&owner, "run.result", json!({"run_id": run}))
                    .await
                    .unwrap();
                if result["state"] == "error" {
                    break result;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("an uncheckable hold cannot keep an abandoned search alive");
        assert_eq!(result["error"]["provider_code"], "spend_limit_reached");
        assert_eq!(result["error"]["detail"]["limit"]["id"], "a");
        assert_eq!(questions(&fake, "budget.verdict").len(), 1);
        let release = f.runner.store.next_budget_release().unwrap().unwrap();
        assert_eq!(release.hold_id, "hold-a");
        assert_eq!(release.owner, "astrocyte");
    }
}

#[tokio::test(start_paused = true)]
async fn spending_key_abandoned_search_returns_a_late_hold_while_the_final_check_waits() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let fake = fake();
    attach(&f, &fake, true);
    let (session, _) = start(&f, &owner, false).await;
    step(&f, &session, "one").await;
    fake.verdict_script
        .lock()
        .unwrap()
        .extend([Ok(refusal("sign_in", "a")), Err(CallFailure::Unreachable)]);
    fake.account_script
        .lock()
        .unwrap()
        .push_back(Box::new(|| Ok(grant("b", Some("apikey"), true, false))));
    let late = Arc::new(tokio::sync::Notify::new());
    *fake.account_release.lock().unwrap() = Some(late.clone());
    let waiting = step(&f, &session, "two").await;
    assert_eq!(
        waiting["refused"]["routing_code"],
        spend_wait::UNAVAILABLE,
        "{waiting}"
    );
    let searched = searches(&fake);
    assert_eq!(searched.len(), 1);
    *fake.module.lock().unwrap() = Some("replacement".into());

    let relay = f
        .runner
        .store
        .routing
        .read()
        .unwrap()
        .as_ref()
        .unwrap()
        .clone();
    let result = f
        .runner
        .drive_key_search(
            &relay,
            &session,
            &f.runner.admitted_run(&session).unwrap().unwrap().run_id,
            2,
            Some("two"),
            Instant::now() + crate::routing::TIMEOUT,
        )
        .await;
    assert!(matches!(result, Ok(Progress::Wait(None))));
    let final_asked = questions(&fake, "budget.verdict");
    assert_eq!(final_asked.len(), 2);
    assert_eq!(final_asked[1]["credential_id"], "a");
    late.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if let Some(hold) = f.runner.store.next_budget_release().unwrap() {
                assert_eq!(hold.hold_id, "hold-b");
                assert_eq!(hold.owner, "astrocyte");
                assert!(hold.ended_run_id.is_none());
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("a hold from the abandoned question must go back");
    f.clock.fetch_add(10_000, Ordering::SeqCst);
    f.runner.schedule_spend_reask(&session).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while f
            .runner
            .admitted_run(&session)
            .unwrap()
            .unwrap()
            .is_spend_paused()
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the original key can go on when its final verdict answers");
    assert_eq!(searches(&fake), searched);
    assert_eq!(questions(&fake, "budget.verdict")[2], final_asked[1]);
}

#[tokio::test(start_paused = true)]
async fn spending_key_incompatible_router_retires_a_candidate_or_a_return_that_cannot_finish() {
    for returning in [false, true] {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let fake = fake();
        attach(&f, &fake, true);
        let (session, _) = start(&f, &owner, false).await;
        step(&f, &session, "one").await;
        fake.budget_release_stalled.store(true, Ordering::SeqCst);
        fake.verdict_script.lock().unwrap().extend([
            Ok(refusal("sign_in", "a")),
            if returning {
                Ok(refusal("sign_in", "b"))
            } else {
                Err(CallFailure::Unreachable)
            },
        ]);
        fake.account_script
            .lock()
            .unwrap()
            .push_back(Box::new(|| Ok(grant("b", Some("apikey"), true, false))));
        let waiting = step(&f, &session, "two").await;
        assert_eq!(
            waiting["refused"]["routing_code"],
            spend_wait::UNAVAILABLE,
            "{waiting}"
        );
        let searched = searches(&fake);
        assert_eq!(searched.len(), 1);
        let current = f.runner.admitted_run(&session).unwrap().unwrap();
        let step = current.spend_checks.unwrap().other_key.unwrap();
        assert_eq!(matches!(step.phase, Phase::Returning { .. }), returning);
        *fake.module.lock().unwrap() = Some("replacement".into());
        if !returning {
            fake.verdict_script
                .lock()
                .unwrap()
                .push_back(Ok(refusal("sign_in", "b")));
        }
        f.clock.fetch_add(10_000, Ordering::SeqCst);
        f.runner.schedule_spend_reask(&session).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while f
                .runner
                .admitted_run(&session)
                .unwrap()
                .unwrap()
                .is_spend_paused()
            {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the original key can be checked without waiting for cleanup");
        assert_eq!(searches(&fake), searched);
        let verdicts = questions(&fake, "budget.verdict");
        assert_eq!(verdicts.last().unwrap()["credential_id"], "a");
        assert_ne!(verdicts.last().unwrap()["card"], "never");
        let release = f.runner.store.next_budget_release().unwrap().unwrap();
        assert_eq!(release.hold_id, "hold-b");
        let admission = searched[0]["admission_id"].as_str().unwrap();
        let owed_to: String = f
            .store
            .with_read(|tx| {
                tx.query_row(
                    "SELECT module FROM harness_runner_routing_outbox WHERE event_id=?1",
                    [format!("{admission}:account_release")],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(
            owed_to, "router",
            "the admission stays owed to the old router behind the hold"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn spending_key_stop_returns_a_grant_that_answers_after_the_host_stops_waiting() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let fake = fake();
    attach(&f, &fake, true);
    let (session, run) = start(&f, &owner, false).await;
    step(&f, &session, "one").await;
    fake.verdict_script
        .lock()
        .unwrap()
        .push_back(Ok(refusal("sign_in", "a")));
    fake.account_script
        .lock()
        .unwrap()
        .push_back(Box::new(|| Ok(grant("b", Some("apikey"), true, false))));
    let answer = Arc::new(tokio::sync::Notify::new());
    *fake.account_release.lock().unwrap() = Some(answer.clone());
    let reply = step(&f, &session, "two").await;
    assert_eq!(
        reply["refused"]["routing_code"],
        spend_wait::UNAVAILABLE,
        "{reply}"
    );
    let searched = searches(&fake);
    assert_eq!(searched.len(), 1);
    f.call(&owner, "run.cancel", json!({"run_id":run}))
        .await
        .unwrap();
    answer.notify_one();
    let relay = f
        .runner
        .store
        .routing
        .read()
        .unwrap()
        .as_ref()
        .unwrap()
        .clone();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            super::super::super::spend_holds::release_once(
                &f.runner.store,
                &relay,
                &f.runner.clock,
            )
            .await
            .unwrap();
            if !questions(&fake, "route.account_release").is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("late hold and admission must both go back");
    let calls = fake.calls.lock().unwrap();
    let hold = calls
        .iter()
        .position(|(_, op, body)| op == "budget.release" && body["hold_id"] == "hold-b")
        .unwrap();
    let admission = calls
        .iter()
        .position(|(_, op, body)| {
            op == "route.account_release" && body["admission_id"] == searched[0]["admission_id"]
        })
        .unwrap();
    assert!(hold < admission);
    assert!(calls[hold].2.get("ended_run_id").is_none());
    assert!(!calls
        .iter()
        .any(|(_, op, body)| op == "budget.verdict" && body["credential_id"] == "b"));
}

#[tokio::test(start_paused = true)]
async fn spending_key_stop_drops_each_saved_wait_without_using_a_provisional_admission() {
    for phase in ["first", "candidate", "final"] {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let fake = fake();
        attach(&f, &fake, true);
        let (session, run) = start(&f, &owner, false).await;
        step(&f, &session, "one").await;
        {
            let mut script = fake.verdict_script.lock().unwrap();
            if phase != "first" {
                script.push_back(Ok(refusal("sign_in", "a")));
            }
            script.push_back(Err(CallFailure::Unreachable));
        }
        if phase != "first" {
            fake.account_script
                .lock()
                .unwrap()
                .push_back(Box::new(move || {
                    if phase == "candidate" {
                        Ok(grant("b", Some("apikey"), true, false))
                    } else {
                        Err(json!({"code":"no_other_key"}))
                    }
                }));
        }
        let reply = step(&f, &session, "two").await;
        assert_eq!(
            reply["refused"]["routing_code"],
            spend_wait::UNAVAILABLE,
            "{phase} {reply}"
        );
        let checked = questions(&fake, "budget.verdict").len();
        let candidate = searches(&fake)
            .last()
            .map(|question| question["admission_id"].clone());
        f.call(&owner, "run.cancel", json!({"run_id": run}))
            .await
            .unwrap();
        let relay = f
            .runner
            .store
            .routing
            .read()
            .unwrap()
            .as_ref()
            .unwrap()
            .clone();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                super::super::super::spend_holds::release_once(
                    &f.runner.store,
                    &relay,
                    &f.runner.clock,
                )
                .await
                .unwrap();
                let releases = questions(&fake, "budget.release");
                let original_returned = releases.iter().any(|ask| ask["hold_id"] == "hold-a");
                let candidate_returned = phase != "candidate"
                    || (releases.iter().any(|ask| ask["hold_id"] == "hold-b")
                        && questions(&fake, "route.account_release")
                            .iter()
                            .any(|ask| Some(&ask["admission_id"]) == candidate.as_ref()));
                if original_returned && candidate_returned {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the {phase} phase left a reservation"));
        assert_eq!(questions(&fake, "budget.verdict").len(), checked, "{phase}");
        if phase == "candidate" {
            assert!(
                !questions(&fake, "route.account_observe").iter().any(|ask| {
                    Some(&ask["admission_id"]) == candidate.as_ref()
                        && ask["kind"] == "admission_started"
                })
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn spending_key_late_old_bill_keeps_the_old_admission() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let fake = fake();
    attach(&f, &fake, true);
    let (session, run) = start(&f, &owner, false).await;
    step(&f, &session, "one").await;
    let active = f.runner.admitted_run(&session).unwrap().unwrap();
    let first = active.budget_hold.unwrap();
    fake.verdict_script
        .lock()
        .unwrap()
        .push_back(Ok(refusal("sign_in", "a")));
    fake.account_script
        .lock()
        .unwrap()
        .push_back(Box::new(|| Ok(grant("b", Some("apikey"), true, false))));
    assert_eq!(
        step(&f, &session, "two").await["choice"]["credential_id"],
        "b"
    );
    let second = f
        .runner
        .admitted_run(&session)
        .unwrap()
        .unwrap()
        .budget_hold
        .unwrap();
    for (number, key, hold) in [(2, "a", first), (3, "b", second)] {
        let id = format!("reply-{key}");
        let mut report = crate::payer::report::stand_in(&id, "primary", "completed");
        report["model"] = json!("opus");
        report["charge_basis"] = json!("metered_api");
        report["credential_id"] = json!(key);
        report["account_id"] = json!(key);
        report["usage"] = json!({"input":5,"output":6});
        let row = json!({"id":id,"type":"assistant","finish":"stop","provider_response_id":report["provider_response_id"],
            "time":{"created":10,"completed":20}, "tokens":{"input":5,"output":6},
            "model":{"providerID":"anthropic","id":"opus"}});
        assert!(f.runner.take_billing_report(&session, &report));
        let billed = f
            .runner
            .store
            .write(&session, |tx| {
                tx.count_step(&active.lineage, number, &id, &run, &row.to_string())?;
                tx.payer_outbox(10)
            })
            .unwrap();
        let (_, row) = billed.last().unwrap();
        assert_eq!(
            row.admission_id.as_deref(),
            Some(hold.admission_id.as_str())
        );
        assert_eq!(row.auth_selection, key);
    }
}

#[tokio::test(start_paused = true)]
async fn spending_key_gateway_answer_names_the_new_choice_and_step_token() {
    for has_limit in [true, false] {
        let f = stand_in::fixture_for(host::CLAUDE_CODE);
        let mut owner = stand_in::owner();
        owner.identity.harness = host::CLAUDE_CODE.into();
        let fake = fake();
        attach(&f, &fake, true);
        let (session, run) = start(&f, &owner, false).await;
        let first = f
            .runner
            .admit_claude_main(
                &session,
                &run,
                "first",
                "anthropic",
                "opus",
                None,
                false,
                std::future::pending(),
            )
            .await;
        assert_eq!(first.credential_id(), Some("a"));
        let Answer::Forward {
            step_token: Some(first),
        } = f
            .runner
            .check_claude_spend(&session, &run, "first", Some("a"))
            .await
        else {
            panic!("the first step's hold already covered it");
        };
        fake.verdict_script
            .lock()
            .unwrap()
            .push_back(Ok(refusal("sign_in", "a")));
        fake.account_script
            .lock()
            .unwrap()
            .push_back(Box::new(move || {
                Ok(grant("b", Some("apikey"), has_limit, false))
            }));
        if !has_limit {
            fake.verdict_script
                .lock()
                .unwrap()
                .push_back(Ok(json!({"decision":"allow"})));
        }
        let second = f
            .runner
            .check_claude_spend(&session, &run, "second", Some("a"))
            .await;
        let Answer::Switched {
            step_token: token,
            selection,
        } = &second
        else {
            panic!("gateway must load the new choice: {second:?}");
        };
        assert_eq!(selection.choice.credential_id, "b");
        // The token leads the step's bill to its hold.
        assert_eq!(token.is_some(), has_limit);
        assert_ne!(token.as_ref(), Some(&first));
        let again = f
            .runner
            .check_claude_spend(&session, &run, "second", Some("a"))
            .await;
        assert_eq!(again, second);
        assert_eq!(questions(&fake, "budget.verdict").len(), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn spending_key_leaves_side_questions_and_warms_unchanged() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let fake = fake();
    attach(&f, &fake, false);
    let (session, _) = start(&f, &owner, false).await;
    step(&f, &session, "one").await;
    let choice = Choice {
        account_id: "a".into(),
        credential_id: "a".into(),
        paid_credits: false,
        method: Some("apikey".into()),
        provider: Some("anthropic".into()),
    };
    let mut baseline = None;
    for on in [false, true] {
        f.runner.set_other_key_at_limit(on);
        fake.calls.lock().unwrap().clear();
        let _ = f
            .runner
            .route_account_reply(
                &session,
                &json!({"op":"account_for","provider":"anthropic",
            "model":"opus","request_id":"side","step":"side","refusals":true}),
            )
            .await;
        fake.verdict_script
            .lock()
            .unwrap()
            .push_back(Ok(refusal("sign_in", "a")));
        assert_eq!(
            f.runner
                .ask_warm_spend(&session, &choice, "anthropic", "opus", None)
                .await,
            WarmSpend::Refused
        );
        assert!(searches(&fake).is_empty());
        let mut budget = questions(&fake, "budget.verdict");
        assert_eq!(budget.len(), 1);
        assert_eq!(budget[0]["card"], "never");
        assert!(budget[0]["request_id"]
            .as_str()
            .unwrap()
            .starts_with("warm-"));
        budget[0]["request_id"] = json!("warm");
        let calls = serde_json::to_vec(&(questions(&fake, "route.account_for"), budget)).unwrap();
        if let Some(baseline) = &baseline {
            assert_eq!(baseline, &calls);
        } else {
            baseline = Some(calls);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn spending_key_unrelated_routing_refusal_is_terminal_without_a_final_question() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let fake = fake();
    attach(&f, &fake, true);
    let (session, run) = start(&f, &owner, false).await;
    step(&f, &session, "one").await;
    fake.verdict_script
        .lock()
        .unwrap()
        .push_back(Ok(refusal("sign_in", "a")));
    fake.account_script
        .lock()
        .unwrap()
        .push_back(Box::new(|| Err(invalid_search("other_key.limited_keys"))));
    step(&f, &session, "two").await;
    let result = f
        .call(&owner, "run.result", json!({"run_id":run}))
        .await
        .unwrap();
    assert_eq!(result["state"], "error");
    assert_ne!(result["error"]["provider_code"], "spend_limit_reached");
    assert_eq!(questions(&fake, "budget.verdict").len(), 1);
}
