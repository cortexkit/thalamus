use super::*;

const SESSION: &str = "session";
const RUN: &str = "run";
const PROVIDER: &str = "example-subscription";
const MODEL: &str = "model-c";
const NOW: u64 = 1_800_000_000_000;

async fn select(relay: &Arc<Relay>, id: Option<&str>) -> Selection {
    relay
        .select_with_hint(
            SESSION,
            RUN,
            PROVIDER,
            MODEL,
            None,
            None,
            None,
            id.map(str::to_owned),
            || NOW,
        )
        .await
}

async fn offer(relay: &Arc<Relay>, old: &Selection) -> Selection {
    let Admission::Chosen(account) = &old.admission else {
        panic!("expected a choice");
    };
    let prior = &account.account_id;
    relay.record_question(SESSION, RUN, Some(prior), old);
    let proof = json!({
        "account": prior, "credential_id": account.credential_id,
        "limit_window":"seven_day", "observed_at_ms": crate::now().0,
    });
    relay
        .continue_account(
            SESSION,
            RUN,
            PROVIDER,
            MODEL,
            None,
            false,
            None,
            None,
            Continuation {
                after: Some(prior),
                exhausted: Some(&proof),
                billing_request: None,
            },
            false,
            tokio::time::Instant::now() + TIMEOUT,
            || NOW + 200,
        )
        .await
        .expect("routing answered the continuation")
}

fn assert_mark(selection: &Selection, marked: bool) {
    let Admission::Chosen(choice) = &selection.admission else {
        panic!("expected a choice, got {:?}", selection.admission);
    };
    assert_eq!(choice.paid_credits, marked);
    let capable = selection.admission.plugin_choice(true);
    assert_eq!(
        capable.get("paid_credits"),
        marked.then_some(&Value::Bool(true))
    );
    assert!(selection
        .admission
        .plugin_choice(false)
        .get("paid_credits")
        .is_none());
}

#[tokio::test]
async fn paid_credits_real_routing_recordings() {
    // Recorded route.account_for bodies from the routing handler, not answers built by this test.
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../../test-data/route-paid-credits-v1.json"
    ))
    .unwrap();
    assert_eq!(cases.len(), 9);
    let fake = Fake::new();
    *fake.capabilities.lock().unwrap() = Some(["account_continue".into()].into());
    let mut relay = Relay::new(fake.clone());
    let mut previous_offer = None;
    for (number, sample) in (1..).zip(cases) {
        let answer = &sample["reply"]["result"];
        let id = sample["request"]["params"]["admission_id"]
            .as_str()
            .unwrap();
        let marked = !matches!(number, 4 | 7);
        if number == 6 {
            *fake.answer.lock().unwrap() = Ok(answer.clone());
            let result = relay
                .fork_account_for(ForkAccountRequest {
                    fork_id: "fork",
                    run_id: "fork-run",
                    head_session: SESSION,
                    provider: PROVIDER,
                    model: MODEL,
                    conversation_key: "fork-conversation",
                    admission_id: id,
                    requested: None,
                })
                .await;
            let ForkAdmission::Admitted(fork) = result else {
                panic!("{result:?}");
            };
            assert!(fork.account.paid_credits);
            let hold = fork.budget_hold.unwrap();
            assert_eq!(hold.hold_id, "fixture-side-question-hold");
            assert_eq!(hold.admission_id, "sample-side-question");
            assert_eq!(
                relay
                    .paid_admission(SESSION, RUN, "credential-1")
                    .as_deref(),
                Some("sample-renewed-extra")
            );
            continue;
        }
        let selection = if number == 8 {
            // The offered login differs from the old one; the run keeps its admission id.
            relay = Relay::new(fake.clone());
            *fake.answer.lock().unwrap() = Ok(json!({
                "account":{"account_id":"account-2","credential_id":"credential-2","method":"oauth"},
                "reason":{"decision_id":"before-offer"},
            }));
            let old = select(&relay, Some(id)).await;
            assert_mark(&old, false);
            *fake.answer.lock().unwrap() = Ok(answer.clone());
            let moved = offer(&relay, &old).await;
            assert_eq!(moved.admission_id, old.admission_id);
            assert_eq!(moved.admission.credential_id(), Some("credential-1"));
            assert!(relay.paid_admission(SESSION, RUN, "credential-2").is_none());
            previous_offer = moved.admission_id.clone();
            moved
        } else {
            *fake.answer.lock().unwrap() = Ok(answer.clone());
            select(&relay, Some(id)).await
        };
        assert_mark(&selection, marked);
        assert_eq!(
            relay.paid_admission(SESSION, RUN, "credential-1"),
            marked.then(|| id.to_owned())
        );
        if number == 9 {
            assert_eq!(selection.admission_id, previous_offer);
        }
    }
}

#[tokio::test]
async fn paid_credits_stay_on_reuse_and_restart_but_clear_on_a_fresh_choice() {
    let fake = Fake::new();
    let store = scratch_store("paid-credits");
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    let set = |mark: Value| {
        *fake.answer.lock().unwrap() = Ok(json!({
            "account":{"account_id":"plan","credential_id":"login","method":"oauth"}, "paid_credits": mark,
        }));
    };
    set(json!(true));
    let marked = select(&relay, Some("marked")).await;
    assert_mark(&marked, true);
    relay.remember_selection(SESSION, RUN, PROVIDER, MODEL, &marked);
    assert_mark(
        &relay
            .reuse_choice(SESSION, RUN, PROVIDER, MODEL, None)
            .unwrap(),
        true,
    );
    flush_starts(&relay);
    let restarted = Relay::open(fake.clone(), store.clone(), None).unwrap();
    assert!(
        restarted
            .run_choice(SESSION, RUN, PROVIDER, MODEL)
            .unwrap()
            .paid_credits
    );
    assert_eq!(
        restarted.paid_admission(SESSION, RUN, "login").as_deref(),
        Some("marked")
    );
    for (number, not_a_mark) in [json!(false), json!("true"), json!(1), Value::Null]
        .into_iter()
        .enumerate()
    {
        set(not_a_mark);
        let fresh = select(&restarted, Some(&format!("fresh-{number}"))).await;
        assert_mark(&fresh, false);
        assert!(restarted.paid_admission(SESSION, RUN, "login").is_none());
    }
    flush_starts(&restarted);
    let restarted = Relay::open(fake, store, None).unwrap();
    assert!(
        !restarted
            .run_choice(SESSION, RUN, PROVIDER, MODEL)
            .unwrap()
            .paid_credits
    );
}

#[tokio::test]
async fn paid_credits_an_unmarked_offer_clears_the_admission_even_after_restart() {
    let fake = Fake::new();
    *fake.capabilities.lock().unwrap() = Some(["account_continue".into()].into());
    let store = scratch_store("paid-credits-cleared-offer");
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    *fake.answer.lock().unwrap() = Ok(json!({
        "account":{"account_id":"extra-plan","credential_id":"extra-login","method":"oauth"},
        "reason":{"decision_id":"paid-choice"}, "paid_credits":true,
    }));
    let original = select(&relay, Some("same-admission")).await;
    assert_mark(&original, true);
    *fake.answer.lock().unwrap() = Ok(json!({
        "kind":"offer", "account":"included-plan", "credential_id":"included-login",
        "decision_id":"included-choice", "valid_until_ms":NOW + 60_000,
    }));
    let moved = offer(&relay, &original).await;
    assert_eq!(moved.admission_id, original.admission_id);
    assert_mark(&moved, false);

    let reopened = Relay::open(fake, store, None).unwrap();
    let choice = reopened.run_choice(SESSION, RUN, PROVIDER, MODEL).unwrap();
    assert_eq!(choice.credential_id, "included-login");
    assert!(!choice.paid_credits);
    assert!(reopened
        .paid_admission(SESSION, RUN, "extra-login")
        .is_none());
    assert!(reopened
        .paid_admission(SESSION, RUN, "included-login")
        .is_none());
}
