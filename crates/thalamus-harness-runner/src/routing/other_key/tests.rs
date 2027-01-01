use super::*;

#[test]
fn spending_key_reads_every_recorded_router_variant() {
    const PACKET: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test-vectors/route-key-search-v1/pairs.json"
    ));
    let packets: Vec<Value> = serde_json::from_str(PACKET).unwrap();
    assert_eq!(packets.len(), 22);
    let engine = Engine {
        provider: "example-subscription".into(),
        model: "model-c".into(),
        decision_id: Some("dec_000000000000".into()),
        head_turn: false,
        tier: ServiceTier::default(),
        initial_input_bytes: Some(4096),
        candidates: None,
    };
    for packet in packets {
        let case = packet["case"].as_str().unwrap();
        let runner_words = packet["runner_capabilities"].as_array().unwrap();
        let tracker_words = packet["tracker_capabilities"].as_array().unwrap();
        let strict = tracker_words
            .iter()
            .any(|name| name == "budget-strict-placement/v1");
        let waits = runner_words
            .iter()
            .any(|name| name == "spend-check-wait/v1")
            && runner_words
                .iter()
                .any(|name| name == "account-final-on-resume/v1");
        let reads_exhausted = runner_words
            .iter()
            .any(|name| name == cortexkit_role_budget::SPEND_KEYS_EXHAUSTED_CONSUMER);
        let mut original: Option<Present> = None;
        for (index, round) in packet["steps"].as_array().unwrap().iter().enumerate() {
            let ask = if case == "no-other-key" {
                match &original {
                    Some(present) => present.question(
                        "fixture-source",
                        "fixture-alternate",
                        &["credential-1".to_owned()],
                    ),
                    None => engine.question("fixture-source", "fixture-source"),
                }
            } else {
                let mut ask = engine.question("serial-search-run", "serial-search-run");
                if matches!(case, "missing-alternate" | "limit-reached") {
                    ask["card"] = json!("never");
                }
                ask
            };
            assert_eq!(
                json!({"method":"route.account_for","params":ask}),
                round["runner_request"],
                "{case} step {index}"
            );

            let reply = &round["runner_reply"]["body"];
            let frame = if round["runner_reply"]["type"] == "response" {
                Ok(reply["result"].clone())
            } else {
                Err(CallFailure::Refused(reply.clone()))
            };
            let parsed = read_answer(frame, &ask, "recorded-router");
            match (case, index, parsed) {
                ("no-other-key", 0, Search::Grant(grant)) => {
                    assert_eq!(grant.choice.credential_id, "credential-1");
                    let hold = grant.hold.unwrap();
                    assert_eq!(hold.hold_id, "fixture-budget-hold");
                    assert_eq!(hold.owner(), "fixture-spending-owner");
                    original = Some(Present {
                        choice: grant.choice,
                        used: true,
                        hold,
                        module: "recorded-router".into(),
                        engine: engine.clone(),
                    });
                }
                ("no-other-key", _, Search::NoKey { exhausted }) => assert!(exhausted),
                ("missing-alternate" | "missing-final", 0, Search::Unanswered) if strict => {
                    assert_eq!(
                        reply["code"],
                        if waits {
                            "spend_check_unavailable"
                        } else {
                            "account_selection_unavailable"
                        }
                    );
                }
                (name, _, Search::Wider(detail)) => {
                    assert_eq!(
                        detail.keys_exhausted,
                        strict
                            && reads_exhausted
                            && (name == "limit-reached"
                                || index > 0
                                    && matches!(name, "missing-alternate" | "missing-final")),
                        "{name} step {index}"
                    );
                    let limit = serde_json::to_value(detail.limit).unwrap();
                    if name == "wider-limit" {
                        assert_eq!(limit["scope"], "project");
                    } else {
                        assert_eq!(limit["scope"], "sign_in");
                        assert_eq!(limit["id"], "credential-1");
                    }
                }
                _ => panic!("unexpected reply for {case} step {index}: {reply}"),
            }
        }
    }
}

/// AI Model Routing 0.1.6 to 0.1.9 refuse the search of a run without a decision like a wrong
/// one. With a decision the same refusal is an error of this runner.
#[test]
fn spending_key_an_older_routers_refusal_counts_as_no_key_only_without_a_decision() {
    let refused = || {
        Err(CallFailure::Refused(json!({"code":"invalid_request",
            "detail":{"field":"other_key.admission_id"}})))
    };
    let mut question = json!({"admission_id":"new", "other_key":{"admission_id":"present"}});
    assert!(matches!(
        read_answer(refused(), &question, "router"),
        Search::NoKey { exhausted: false }
    ));
    question["decision_id"] = json!("dec_1");
    assert!(matches!(
        read_answer(refused(), &question, "router"),
        Search::Ended(_)
    ));
}
