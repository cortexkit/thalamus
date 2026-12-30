use super::*;
use crate::routing::{tests::Fake, CallFailure};
use crate::runner::{host, stand_in};
use std::collections::BTreeSet;

const EXPIRES: u64 = 4_000_000_000_000;

fn grant(key: &str, method: Option<&str>, hold: bool, credits: bool) -> Value {
    let mut reply = json!({"account":{"account_id":key,"credential_id":key}});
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

fn searches(fake: &Fake) -> Vec<Value> {
    questions(fake, "route.account_for")
        .into_iter()
        .filter(|body| body.get("other_key").is_some())
        .collect()
}

#[tokio::test]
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

#[tokio::test]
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
        assert_eq!(answer["choice"]["credential_id"], payer, "{answer}");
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
    }
}

#[tokio::test]
async fn spending_key_wider_limit_or_no_key_asks_the_present_key_once() {
    for reason in [
        "no_other_key",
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
            usize::from(matches!(reason, "no_other_key" | "spare_wider"))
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

#[tokio::test]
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

#[tokio::test]
async fn spending_key_leaves_other_accounts_and_routers_byte_equal() {
    for (method, hold, credits, groups) in [
        (Some("oauth"), true, true, [true, true]), // A no-extra-cost admission may only grant a plan.
        (Some("apikey"), false, false, [true, true]),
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
        attach(&f, &fake, true);
        if phase == "route" {
            fake.account_script
                .lock()
                .unwrap()
                .push_back(Box::new(|| Ok(grant("b", Some("apikey"), true, false))));
        }
        f.clock.store(now + 10_000, Ordering::SeqCst);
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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
async fn spending_key_gateway_answer_names_the_new_choice_and_step_token() {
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
        .push_back(Box::new(|| Ok(grant("b", Some("apikey"), true, false))));
    let second = f
        .runner
        .check_claude_spend(&session, &run, "second", Some("a"))
        .await;
    let Answer::Switched {
        step_token: Some(token),
        selection,
    } = &second
    else {
        panic!("gateway must load the new choice: {second:?}");
    };
    assert_eq!(selection.choice.credential_id, "b");
    assert_ne!(token, &first);
    let again = f
        .runner
        .check_claude_spend(&session, &run, "second", Some("a"))
        .await;
    assert_eq!(again, second);
    assert_eq!(questions(&fake, "budget.verdict").len(), 2);
}

#[tokio::test]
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

#[tokio::test]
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
    fake.account_script.lock().unwrap().push_back(Box::new(|| {
        Err(json!({"code":"invalid_request","detail":{"field":"other_key.admission_id"}}))
    }));
    step(&f, &session, "two").await;
    let result = f
        .call(&owner, "run.result", json!({"run_id":run}))
        .await
        .unwrap();
    assert_eq!(result["state"], "error");
    assert_ne!(result["error"]["provider_code"], "spend_limit_reached");
    assert_eq!(questions(&fake, "budget.verdict").len(), 1);
}
