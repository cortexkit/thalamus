use super::*;

#[test]
fn fork_effort_decode_is_capability_gated_and_values_are_closed() {
    let base = json!({"fork_id": "f", "ask_id": "a", "question": "q"});
    for declared in [false, true] {
        assert_eq!(decode(&base, declared).unwrap().effort, None);
        for value in [
            json!(null),
            json!(0),
            json!(false),
            json!([]),
            json!({}),
            json!("max"),
            json!("LOW"),
        ] {
            let mut request = base.clone();
            request["effort"] = value;
            let refused = decode(&request, declared).unwrap_err();
            assert_eq!(refused.code, errors::INVALID_PARAMS);
            assert_eq!(refused.detail, Some(json!({"field": "effort"})));
        }
    }
    for (name, expected) in [
        ("low", ForkEffort::Low),
        ("medium", ForkEffort::Medium),
        ("high", ForkEffort::High),
    ] {
        let mut request = base.clone();
        request["effort"] = json!(name);
        assert_eq!(decode(&request, true).unwrap().effort, Some(expected));
        assert_eq!(
            decode(&request, false).unwrap_err().detail,
            Some(json!({"field": "effort"}))
        );
    }
}

#[test]
fn fork_effort_only_lowers_ordered_head_effort() {
    for (previous_rank, previous) in ["low", "medium", "high", "xhigh", "max"]
        .into_iter()
        .enumerate()
    {
        for (hint_rank, hint) in [ForkEffort::Low, ForkEffort::Medium, ForkEffort::High]
            .into_iter()
            .enumerate()
        {
            let result = lower(hint, previous);
            if hint_rank < previous_rank {
                assert_eq!(result, Some(hint));
            } else {
                assert_eq!(result, None);
            }
        }
    }
    assert_eq!(level(&json!("max")), None);
    assert_eq!(level(&Value::Null), None);
    for unknown in ["none", "default", "minimal", "fast", "", "HIGH"] {
        assert_eq!(lower(ForkEffort::Low, unknown), None);
    }
}

#[test]
fn fork_effort_confirmation_needs_a_hint_and_never_exceeds_it() {
    for applied in [
        None,
        Some(ForkEffort::Low),
        Some(ForkEffort::Medium),
        Some(ForkEffort::High),
    ] {
        assert_eq!(confirmed(None, applied), None);
    }
    assert_eq!(
        confirmed(Some(ForkEffort::Low), Some(ForkEffort::High)),
        None
    );
    assert_eq!(confirmed(Some(ForkEffort::Low), None), None);
    assert_eq!(
        confirmed(Some(ForkEffort::Medium), Some(ForkEffort::Low)),
        Some(ForkEffort::Low)
    );
    let unchanged = decide_reply("q", ForkReply::failed(RunUsage::new()));
    assert!(serde_json::to_value(unchanged.reply)
        .unwrap()
        .get("effort_applied")
        .is_none());
    let mut reply = ForkReply::failed(RunUsage::new());
    reply.effort_applied = Some(ForkEffort::Low);
    assert_eq!(
        decide_reply("q", reply).reply.effort_applied,
        Some(ForkEffort::Low)
    );
}

#[test]
fn fork_effort_shipping_lists_are_empty_and_host_seams_are_isolated() {
    for (host, describe) in [
        (crate::opencode2::HARNESS, describe_opencode2()),
        (crate::pi_head::HARNESS, describe_pi()),
        (crate::claude_code::HARNESS, describe_claude_code()),
    ] {
        assert!(!declared(host));
        assert!(!describe["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!(groups::FORK_EFFORT)));
    }
    let first = Forks::default();
    let second = Forks::default();
    first.set_effort_models(vec![RecordedModel {
        host: crate::pi_head::HARNESS,
        provider: "p",
        model: "m",
        requires_adaptive: true,
    }]);
    assert_eq!(first.effort_models(crate::pi_head::HARNESS).len(), 1);
    assert!(first.effort_models(crate::opencode2::HARNESS).is_empty());
    assert!(second.effort_models(crate::pi_head::HARNESS).is_empty());
}
