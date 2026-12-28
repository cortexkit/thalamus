use super::*;

#[tokio::test]
async fn runner_causes_routing_preview_preserves_spending_decisions() {
    use crate::runner::causes::without_causes_for_test;

    let vectors = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../thalamus-harness-module/test-vectors/thalamus-causes-v1/routing-inputs");
    for case in [
        "refuse",
        "pending",
        "caller-bearing-pending",
        "continuation-hold",
        "totals-unsynced",
        "unrecognized-reason",
    ] {
        let frame = |version| -> Value {
            let bytes = std::fs::read(vectors.join(format!("{case}.{version}.json"))).unwrap();
            serde_json::from_slice(&bytes).unwrap()
        };
        let select = |frame: Value| async move {
            let fake = router();
            let relay = Relay::new(fake.clone());
            if case == "continuation-hold" {
                ask(&relay, "fixture-run", "opus", Some("fixture-step"), 100).await;
                *fake.answer.lock().unwrap() = Ok(frame["result"].clone());
                follow(
                    &relay,
                    "fixture-run",
                    Some("fixture-step"),
                    Some(&continuation_proof(Some(200))),
                )
                .await
                .expect("a hold is a continuation answer")
            } else {
                *fake.answer.lock().unwrap() = Err(frame);
                relay
                    .select(
                        "s",
                        "fixture-run",
                        "anthropic",
                        "opus",
                        None,
                        None,
                        None,
                        || 500,
                    )
                    .await
            }
        };
        let old = without_causes_for_test(select(frame("old"))).await;
        let new_frame = frame("new");
        let new = select(new_frame.clone()).await;
        assert_eq!(old.refused, new.refused, "{case}");
        assert_eq!(old.retry_after_secs, new.retry_after_secs, "{case}");
        assert_eq!(old.resets_at_ms, new.resets_at_ms, "{case}");
        assert_eq!(old.refusal(false), new.refusal(false), "{case}");
        let old = old.spend_denial.expect(case);
        let new = new.spend_denial.expect(case);
        assert_eq!(old.spend_limit, new.spend_limit, "{case}");
        assert_eq!(old.account_id, new.account_id, "{case}");
        assert_eq!(old.refusal(), new.refusal(), "{case}");
        let mut expected = new_frame
            .pointer("/detail/causes")
            .or_else(|| new_frame.pointer("/result/detail/causes"))
            .unwrap()
            .clone();
        for cause in expected.as_array_mut().unwrap() {
            cause["module"] = json!("router");
        }
        assert!(old.causes.is_empty());
        assert_eq!(
            serde_json::to_value(&new.causes).unwrap(),
            expected,
            "{case}"
        );
        let pause = crate::runner::spend_check::RoutingPause {
            plugin_request_id: Some("fixture-step".into()),
            denial: new,
            owner: None,
        };
        let restored: crate::runner::spend_check::RoutingPause =
            serde_json::from_slice(&serde_json::to_vec(&pause).unwrap()).unwrap();
        assert_eq!(restored, pause, "{case}");
    }
}

fn router() -> Arc<Fake> {
    let fake = Fake::new();
    *fake.capabilities.lock().unwrap() = Some(BTreeSet::from([
        "account_continue".into(),
        "account_observe_success".into(),
    ]));
    *fake.answer.lock().unwrap() = Ok(json!({
        "account": {"account_id": "a", "credential_id": "c"},
        "reason": {"decision_id": "d"},
    }));
    fake
}

async fn ask(relay: &Arc<Relay>, run: &str, model: &str, id: Option<&str>, chosen: u64) -> String {
    let answer = relay
        .select("s", run, "anthropic", model, None, None, None, || chosen)
        .await;
    assert!(matches!(answer.admission, Admission::Chosen(_)));
    relay.record_question("s", run, id, &answer);
    relay.remember_selection("s", run, "anthropic", model, &answer);
    answer.admission_id.unwrap()
}

fn limit(id: Option<&str>, observed: Option<u64>) -> Value {
    json!({"outcome":"exhausted","window":"7d","account_id":"a","credential_id":"c",
        "request_id":id,"observed_at_ms":observed})
}

fn success(id: Option<&str>, started: Option<u64>) -> Value {
    json!({"outcome":"served","account_id":"a","credential_id":"c",
        "request_id":id,"started_at_ms":started})
}

fn continuation_proof(observed: Option<u64>) -> Value {
    json!({"account":"a", "credential_id":"c", "limit_window":"seven_day",
        "observed_at_ms":observed, "resets_at_ms":7_000, "retry_after_s":60, "pool":"opus"})
}

fn evidence(relay: &Relay, run: &str) -> bool {
    relay.admissions.lock().unwrap()[&("s".into(), run.into())]
        .exhausted
        .is_some()
}

async fn follow(
    relay: &Arc<Relay>,
    run: &str,
    after: Option<&str>,
    exhausted: Option<&Value>,
) -> Option<Selection> {
    relay
        .continue_account(
            "s",
            run,
            "anthropic",
            "opus",
            None,
            false,
            None,
            None,
            Continuation {
                after,
                exhausted,
                billing_request: None,
            },
            false,
            tokio::time::Instant::now() + TIMEOUT,
            || 500,
        )
        .await
}

#[tokio::test]
async fn late_success_leaves_the_newer_limit_across_runs_and_on_a_reused_choice() {
    for reused in [false, true] {
        let fake = router();
        let relay = Relay::new(fake.clone());
        relay.set_account_reuse(true);
        let old = ask(&relay, "old", "opus", Some("one"), 100).await;
        let (run, newest) = if reused {
            let choice = relay
                .reuse_choice("s", "old", "anthropic", "opus", None)
                .unwrap();
            relay.record_question("s", "old", Some("two"), &choice);
            assert_eq!(choice.admission_id.as_deref(), Some(old.as_str()));
            ("old", old)
        } else {
            relay.run_finished("s", "old");
            assert!(relay
                .request_reports
                .lock()
                .unwrap()
                .question("s", "one")
                .is_none());
            ("new", ask(&relay, "new", "opus", Some("two"), 200).await)
        };
        relay.report("s", 2, &limit(Some("two"), Some(300)));
        relay.report("s", 1, &success(Some("one"), Some(150)));
        assert!(
            evidence(&relay, run),
            "late success erased request two's limit (reused={reused})"
        );
        assert!(matches!(
            relay.account_wait("s", run),
            Some(AccountEvent::Limit { .. })
        ));
        let wire = fake.observations(if reused { 3 } else { 5 }).await;
        let attempt = wire.iter().find(|row| row["kind"] == "attempt").unwrap();
        assert_eq!(attempt["admission_id"], newest);
        assert!(attempt.get("attempt_outcome").is_none());
        assert!(follow(&relay, run, Some("two"), None).await.is_some());
        let asks = fake.account_requests();
        assert_eq!(asks.last().unwrap()["exhausted"]["credential_id"], "c");
    }
}

/// A reply of one run says nothing about what stopped another run of the chat.
#[tokio::test]
async fn a_success_clears_only_what_stopped_its_own_run() {
    let relay = Relay::new(router());
    ask(&relay, "old", "opus", Some("one"), 100).await;
    ask(&relay, "new", "opus", Some("two"), 200).await;
    let refused = || Some(AccountEvent::Unreachable { withheld: true });
    relay.set_account_event("s", "old", refused());
    relay.set_account_event("s", "new", refused());
    relay.report("s", 1, &success(Some("one"), Some(150)));
    let events = relay.account_events.lock().unwrap();
    assert!(!events.contains_key(&("s".into(), "old".into())));
    assert!(events.contains_key(&("s".into(), "new".into())));
}

#[tokio::test]
async fn request_start_and_limit_observation_decide_even_with_the_same_id() {
    for (started, success_first, same_id) in [250, 300, 350].into_iter().flat_map(|start| {
        [
            (start, false, false),
            (start, true, false),
            (start, false, true),
            (start, true, true),
        ]
    }) {
        let fake = router();
        let relay = Relay::new(fake.clone());
        ask(&relay, "r", "opus", Some("limited"), 100).await;
        let served_id = if same_id {
            "limited"
        } else {
            ask(&relay, "r", "opus", Some("successful"), 150).await;
            "successful"
        };
        let hit = limit(Some("limited"), Some(300));
        let served = success(Some(served_id), Some(started));
        if success_first {
            relay.report("s", 1, &served);
            relay.report("s", 2, &hit);
        } else {
            relay.report("s", 2, &hit);
            relay.report("s", 1, &served);
        }
        holding(&relay, 0).await;
        assert_eq!(
            evidence(&relay, "r"),
            started <= 300,
            "start {started}, success first {success_first}, same id {same_id}"
        );
        let calls = fake.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|(_, _, v)| v["kind"] == "account_limit_exhausted")
                .count(),
            usize::from(!success_first || started <= 300)
        );
        let attempt = calls
            .iter()
            .find(|(_, _, v)| v["kind"] == "attempt")
            .unwrap();
        assert_eq!(
            attempt.2["attempt_outcome"]["status"] == "served",
            success_first || started > 300
        );
    }
}

#[tokio::test]
async fn another_model_and_a_timed_success_without_an_id_cannot_clear_a_pool_limit() {
    for success_first in [true, false] {
        let fake = router();
        let relay = Relay::new(fake.clone());
        ask(&relay, "r", "haiku", Some("title"), 100).await;
        ask(&relay, "r", "opus", Some("main"), 100).await;
        let mut hit = limit(Some("main"), Some(300));
        hit["pool"] = json!("opus-weekly");
        if !success_first {
            relay.report("s", 1, &hit);
        }
        relay.report("s", 2, &success(Some("title"), Some(400)));
        relay.report("s", 3, &success(None, Some(400)));
        if success_first {
            relay.report("s", 1, &hit);
        }
        assert!(evidence(&relay, "r"));
        assert!(matches!(
            relay.account_wait("s", "r"),
            Some(AccountEvent::Limit { .. })
        ));
        let wire = fake.observations(5).await;
        let local = wire
            .iter()
            .find(|v| v["event_id"].as_str().unwrap_or("").ends_with(":3:attempt"))
            .unwrap();
        assert_eq!(local.get("attempt_outcome").is_some(), success_first);
    }
}

#[tokio::test]
async fn legacy_success_must_follow_a_fresh_choice_after_the_limit() {
    let fake = router();
    let relay = Relay::new(fake.clone());
    ask(&relay, "r", "opus", None, 100).await;
    relay.report("s", 1, &limit(None, None));
    relay.report("s", 2, &success(None, None));
    assert!(evidence(&relay, "r"));
    // Choose with the same clock that stamped the limit, after its millisecond.
    ask(&relay, "r", "opus", None, crate::now().0 + 1).await;
    relay.report("s", 3, &success(None, None));
    assert!(!evidence(&relay, "r"));
    let wire = fake.observations(5).await;
    assert!(wire[2].get("attempt_outcome").is_none());
    assert_eq!(wire[4]["attempt_outcome"]["status"], "served");
}

#[tokio::test]
async fn a_restored_admission_matches_an_unknown_id_but_does_not_clear_a_limit() {
    let store = scratch_store("request-order-restart");
    let fake = router();
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    let id = ask(&relay, "r", "opus", Some("before-restart"), 100).await;
    relay.report("s", 1, &limit(Some("before-restart"), Some(200)));
    fake.observations(2).await;
    // Routing has both reports before the relay has noted that, and a report without the note
    // goes out again after a restart.
    holding(&relay, 0).await;
    drop(relay);
    let next = router();
    let relay = Relay::open(next.clone(), store, None).unwrap();
    relay.report("s", 2, &success(Some("before-restart"), None));
    let wire = next.observations(1).await;
    assert_eq!(wire[0]["admission_id"], id);
    assert_eq!(wire[0]["kind"], "attempt");
    assert!(wire[0].get("attempt_outcome").is_none());

    // A real start time is still usable against a limit the new relay actually saw.
    relay.report("s", 3, &limit(Some("before-restart"), Some(300)));
    relay.report("s", 4, &success(Some("before-restart"), Some(400)));
    let wire = next.observations(3).await;
    assert!(!evidence(&relay, "r"));
    assert_eq!(wire[2]["attempt_outcome"]["status"], "served");
}

#[tokio::test]
async fn continuation_carries_its_proof_and_deduplicates_the_report() {
    for observed in [Some(300), None] {
        let fake = router();
        let relay = Relay::new(fake.clone());
        ask(&relay, "r", "opus", Some("blocked"), 100).await;
        let proof = continuation_proof(observed);
        assert!(follow(&relay, "r", Some("blocked"), Some(&proof))
            .await
            .is_some());
        relay.report("s", 1, &limit(Some("blocked"), observed));
        holding(&relay, 0).await;
        let calls = fake.calls.lock().unwrap();
        let limits = calls
            .iter()
            .filter(|(_, _, v)| v["kind"] == "account_limit_exhausted")
            .count();
        assert_eq!(
            limits, 1,
            "the proof and separate report describe the same limit"
        );
        let continued = calls
            .iter()
            .position(|(_, method, v)| method == "route.account_for" && v["mode"] == "continue")
            .unwrap();
        // The question holds the proof itself. The report goes out on a queue of its own and
        // can reach routing before or after the question.
        assert_eq!(calls[continued].2["exhausted"]["credential_id"], "c");
        assert_eq!(calls[continued].2["exhausted"]["resets_at_ms"], 7_000);
        assert_eq!(calls[continued].2["exhausted"]["pool"], "opus");
        assert_eq!(calls[continued].2["exhausted"]["retry_after_s"], 60);
    }
}

#[tokio::test]
async fn continuation_uses_no_other_runs_proof_and_only_switches_the_latest_admission() {
    let fake = router();
    let relay = Relay::new(fake.clone());
    let old = ask(&relay, "r", "opus", Some("old"), 100).await;
    ask(&relay, "r", "opus", Some("new"), 200).await;
    let proof = continuation_proof(Some(300));
    assert!(follow(&relay, "other-run", Some("old"), Some(&proof))
        .await
        .is_none());
    assert!(!evidence(&relay, "r"));
    assert!(follow(&relay, "r", Some("old"), Some(&proof))
        .await
        .is_none());
    assert!(evidence(&relay, "r"));
    assert!(
        follow(&relay, "r", Some("new"), None).await.is_none(),
        "a different request's proof isn't used"
    );
    let wire = fake.observations(3).await;
    assert_eq!(wire[2]["kind"], "account_limit_exhausted");
    assert_eq!(wire[2]["admission_id"], old);
    assert_eq!(
        fake.account_requests().len(),
        2,
        "no typed continuation was sent"
    );
}

#[tokio::test]
async fn unsupported_and_malformed_continuation_proof_does_not_create_evidence() {
    let fake = router();
    let relay = Relay::new(fake.clone());
    ask(&relay, "r", "opus", Some("question"), 100).await;
    fake.observations(1).await;
    for proof in [
        json!({"account":"a", "credential_id":"c", "limit_window":"signed_out", "observed_at_ms":300}),
        json!({"account":"a", "credential_id":"c", "limit_window":"bad", "observed_at_ms":301}),
        json!({"credential_id":"c", "limit_window":"five_hour", "observed_at_ms":302}),
    ] {
        assert!(follow(&relay, "r", Some("question"), Some(&proof))
            .await
            .is_none());
        assert!(!evidence(&relay, "r"));
    }
    holding(&relay, 0).await;
    assert_eq!(fake.account_requests().len(), 1);
    assert_eq!(
        sent_event_ids(&fake).len(),
        1,
        "only the original start was observed"
    );
}

#[tokio::test]
async fn the_oldest_question_is_evicted_and_a_later_report_falls_back_to_latest() {
    let fake = router();
    let relay = Relay::new(fake.clone());
    relay.set_account_reuse(true);
    let old = ask(&relay, "r", "opus", Some("0"), 100).await;
    for i in 1..256 {
        let choice = relay
            .reuse_choice("s", "r", "anthropic", "opus", None)
            .unwrap();
        relay.record_question("s", "r", Some(&i.to_string()), &choice);
    }
    let new = ask(&relay, "r", "opus", Some("256"), 200).await;
    assert_ne!(old, new);
    relay.report("s", 1, &success(Some("1"), Some(150)));
    relay.report("s", 2, &success(Some("0"), Some(150)));
    let wire = fake.observations(4).await;
    assert_eq!(
        wire[2]["admission_id"], old,
        "the next-oldest id is still known"
    );
    assert_eq!(
        wire[3]["admission_id"], new,
        "the evicted id is treated as unknown"
    );
}
