use super::*;
fn prefix_predecessor(
    marker: Option<Value>,
    clean: bool,
    completed_at: i64,
) -> thalamus_core::LineageCohort {
    let cohort = thalamus_core::LineageCohort::new();
    let mut request = cohort.track("prefix-key", 1, 0);
    let mut body = serde_json::json!({
        "model": "outgoing-model",
        "system": [{"type": "text", "text": "system"}],
        "messages": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}]
    });
    if let Some(marker) = marker {
        body["messages"][0]["content"][0]["cache_control"] = marker;
    }
    let observer =
        super::turn::prefix::observe(None, request.outgoing_recorder(), "prefix-lineage".into());
    observer
        .0
        .before_dispatch(&serde_json::to_vec(&body).unwrap())
        .unwrap();
    request.finish(clean, completed_at);
    cohort
}

fn prefix_reason(request: &thalamus_core::LineageRequest, model: &str, now: i64) -> Option<String> {
    super::turn::prefix::rebuilding(Some(request), "prefix-lineage", model, now).map(|cause| {
        serde_json::to_value(cause)
            .unwrap()
            .as_str()
            .unwrap()
            .to_owned()
    })
}

#[test]
fn prefix_rebuilding_expired_cache_after_clean_completion() {
    for (marker, ttl) in [
        (serde_json::json!({"type": "ephemeral"}), 5 * 60 * 1000),
        (
            serde_json::json!({"type": "ephemeral", "ttl": "5m"}),
            5 * 60 * 1000,
        ),
        (
            serde_json::json!({"type": "ephemeral", "ttl": "1h"}),
            60 * 60 * 1000,
        ),
    ] {
        let completed = 2_000_000;
        let cohort = prefix_predecessor(Some(marker), true, completed);
        let now = completed + ttl + 1;
        let request = cohort.track("prefix-key", 2, now);
        assert_eq!(
            prefix_reason(&request, "outgoing-model", now).as_deref(),
            Some("ttl_expired")
        );
    }
}

#[test]
fn prefix_rebuilding_omits_warm_cache_and_measures_from_completion() {
    let completed = 2_000_000;
    for gap in [0, 1, 5 * 60 * 1000 - 1, 5 * 60 * 1000] {
        let cohort = prefix_predecessor(
            Some(serde_json::json!({"type": "ephemeral"})),
            true,
            completed,
        );
        let request = cohort.track("prefix-key", 2, completed + gap);
        assert_eq!(
            prefix_reason(&request, "outgoing-model", completed + gap),
            None
        );
    }
}

#[test]
fn prefix_rebuilding_uses_the_ttl_on_the_sent_marker() {
    let completed = 10_000;
    let cohort = prefix_predecessor(
        Some(serde_json::json!({"type": "ephemeral", "ttl": "1h"})),
        true,
        completed,
    );
    let now = completed + 6 * 60 * 1000;
    let request = cohort.track("prefix-key", 2, now);
    assert_eq!(
        prefix_reason(&request, "outgoing-model", now),
        None,
        "a one-hour marker is still warm at six minutes"
    );
}

#[test]
fn prefix_rebuilding_omits_error_turns_and_overlaps() {
    let marker = serde_json::json!({"type": "ephemeral", "ttl": "5m"});
    let now = 1_000_000;
    let cohort = prefix_predecessor(Some(marker.clone()), false, 100);
    let request = cohort.track("prefix-key", 2, now);
    assert_eq!(prefix_reason(&request, "outgoing-model", now), None);

    let cohort = prefix_predecessor(Some(marker), true, 100);
    let mut active = cohort.track("prefix-key", 2, 200);
    let overlapping = cohort.track("prefix-key", 3, now);
    active.finish(true, now - 1);
    assert_eq!(
        prefix_reason(&overlapping, "outgoing-model", now),
        None,
        "begin-time overlap stays unknown after the other request finishes"
    );
}

#[test]
fn prefix_rebuilding_omits_first_turn_and_unknown_cache_facts() {
    let now = 4_000_000;
    let cohort = thalamus_core::LineageCohort::new();
    let first = cohort.track("prefix-key", 1, now);
    assert_eq!(prefix_reason(&first, "outgoing-model", now), None);
    assert!(
        super::turn::prefix::rebuilding(None, "prefix-lineage", "outgoing-model", now).is_none()
    );
    for marker in [
        None,
        Some(serde_json::json!({"type": "ephemeral", "ttl": "2h"})),
        Some(serde_json::json!({"type": "ephemeral", "ttl": null})),
    ] {
        let cohort = prefix_predecessor(marker, true, 100);
        let request = cohort.track("prefix-key", 2, now);
        assert_eq!(prefix_reason(&request, "outgoing-model", now), None);
    }
    let cohort = thalamus_core::LineageCohort::new();
    let mut unrecorded = cohort.track("prefix-key", 1, 0);
    unrecorded.finish(true, 100);
    let request = cohort.track("prefix-key", 2, now);
    assert_eq!(prefix_reason(&request, "outgoing-model", now), None);
}

#[test]
fn prefix_rebuilding_omits_evicted_reaped_and_other_lineage_cache() {
    let marker = serde_json::json!({"type": "ephemeral"});
    let cohort = prefix_predecessor(Some(marker.clone()), true, 100);
    let now = 100 + thalamus_core::lineage_cohort::LINEAGE_COHORT_IDLE_TTL_MS;
    assert_eq!(cohort.sweep(now), (0, 1));
    let request = cohort.track("prefix-key", 2, now);
    assert_eq!(prefix_reason(&request, "outgoing-model", now), None);

    let cohort = prefix_predecessor(Some(marker.clone()), true, 100);
    let _abandoned = cohort.track("prefix-key", 2, 200);
    assert_eq!(cohort.sweep(now), (1, 0));
    let request = cohort.track("prefix-key", 3, now);
    assert_eq!(prefix_reason(&request, "outgoing-model", now), None);

    let cohort = prefix_predecessor(Some(marker), true, 100);
    let request = cohort.track("prefix-key", 2, now);
    assert!(
        super::turn::prefix::rebuilding(Some(&request), "new-lineage", "new-model", now).is_none()
    );
    assert_eq!(prefix_reason(&request, "outgoing-model", 99), None);
}

#[test]
fn prefix_rebuilding_model_switch_takes_precedence_over_expiry() {
    let cohort = prefix_predecessor(Some(serde_json::json!({"type": "ephemeral"})), true, 100);
    let now = 4_000_000;
    let request = cohort.track("prefix-key", 2, now);
    assert_eq!(
        prefix_reason(&request, "new-outgoing-model", now).as_deref(),
        Some("model_change")
    );
}
#[test]
fn prefix_rebuilding_waits_for_the_longest_envelope_or_message_marker() {
    for placement in ["tools", "system", "messages"] {
        let cohort = thalamus_core::LineageCohort::new();
        let mut request = cohort.track("prefix-key", 1, 0);
        let mut body = serde_json::json!({
            "model": "outgoing-model",
            "tools": [{"name": "tool", "cache_control": {"type": "ephemeral"}}],
            "system": [{"type": "text", "text": "system", "cache_control": {"type": "ephemeral"}}],
            "messages": [{"role": "user", "content": [{"type": "text", "text": "hello", "cache_control": {"type": "ephemeral"}}]}]
        });
        let block = if placement == "messages" {
            &mut body["messages"][0]["content"][0]
        } else {
            &mut body[placement][0]
        };
        block["cache_control"]["ttl"] = serde_json::json!("1h");
        let observer = super::turn::prefix::observe(
            None,
            request.outgoing_recorder(),
            "prefix-lineage".into(),
        );
        observer
            .0
            .before_dispatch(&serde_json::to_vec(&body).unwrap())
            .unwrap();
        request.finish(true, 100);
        let next = cohort.track("prefix-key", 2, 100 + 6 * 60 * 1000);
        assert_eq!(
            prefix_reason(&next, "outgoing-model", 100 + 6 * 60 * 1000),
            None,
            "the longest marker in {placement} remains warm"
        );
        assert_eq!(
            prefix_reason(&next, "outgoing-model", 100 + 61 * 60 * 1000).as_deref(),
            Some("ttl_expired")
        );
    }
}
