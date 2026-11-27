//! The reconcile decisions and note forms, without a session.
use super::*;
use crate::runner::session_change::ChangeState;

/// A plan entry keeping one part, shown under number `tag`: a different number is a
/// different rendering of the same message.
fn entry(ordinal: u64, mid: &str, tag: u64) -> PlanItem {
    serde_json::from_value(json!({"item": "entry", "ordinal": ordinal, "mid": mid,
        "parts": [{"id": "0", "tag": tag, "prefix": true}]}))
    .unwrap()
}

fn plan_first(items: &[PlanItem]) -> First {
    First::Plan {
        digest: items.first().map(item_digest),
    }
}

/// A run whose first request keeps the history's first message as the last request
/// rendered it is no reconcile point, whatever changed after it: an undo of the last
/// turns, a new turn, a later part dropped.
#[test]
fn a_request_keeping_the_first_message_is_not_a_reconcile_point() {
    let before = plan_first(&[entry(1, "m1", 1), entry(2, "m2", 2)]);
    let after = plan_first(&[entry(1, "m1", 1), entry(4, "m4", 4)]);
    assert!(!after.rewrites_from(&before));
    let transcript = First::Transcript {
        mid: Some("m1".into()),
    };
    assert!(!transcript.rewrites_from(&transcript.clone()));
}

/// A request whose first history item differs from the last request's in any byte, or
/// that starts with a view's inserted summary, already rewrites from the first message.
#[test]
fn a_request_changing_the_first_message_is_a_reconcile_point() {
    let before = plan_first(&[entry(1, "m1", 1)]);
    assert!(plan_first(&[entry(1, "m1", 9)]).rewrites_from(&before));
    assert!(plan_first(&[entry(5, "m5", 1)]).rewrites_from(&before));
    let summary: PlanItem = serde_json::from_value(
        json!({"item": "insert", "id": "s1", "role": "user", "texts": ["summary"]}),
    )
    .unwrap();
    assert!(plan_first(&[summary, entry(1, "m1", 1)]).rewrites_from(&before));
    assert!(First::Transcript {
        mid: Some("m2".into())
    }
    .rewrites_from(&First::Transcript {
        mid: Some("m1".into())
    }));
    // A record kept under the other shape says nothing about the first message.
    assert!(First::Transcript {
        mid: Some("m1".into())
    }
    .rewrites_from(&before));
}

/// A record naming no first item was taken before the run's prompt was stored, so it
/// says nothing either way: never a reconcile point.
#[test]
fn a_record_without_a_first_item_is_no_reconcile_point() {
    let known = plan_first(&[entry(1, "m1", 1)]);
    assert!(!known.rewrites_from(&First::Plan { digest: None }));
    assert!(!First::Plan { digest: None }.rewrites_from(&known));
    assert!(!First::Transcript {
        mid: Some("m1".into())
    }
    .rewrites_from(&First::Transcript { mid: None }));
}

/// A kept request mark holds a digest of the first item, never the item: a view's inserted
/// summary would otherwise sit in the session record. A mark an older build wrote with the
/// item itself reads as that item's digest, so it still compares as the same first item.
#[test]
fn a_kept_first_item_is_stored_as_its_digest_and_old_marks_read_the_same() {
    let summary: PlanItem = serde_json::from_value(json!({"item": "insert", "id": "m0",
        "role": "user", "texts": ["A long summary of the earlier conversation. ".repeat(4000)]}))
    .unwrap();
    let first = plan_first(&[summary.clone(), entry(2, "m2", 2)]);
    let stored = serde_json::to_string(&first).unwrap();
    assert!(
        stored.len() < 200,
        "the kept mark carries the item: {} bytes",
        stored.len()
    );
    assert!(!stored.contains("summary of the earlier"), "{stored}");
    assert_eq!(serde_json::from_str::<First>(&stored).unwrap(), first);

    let old = json!({"kind": "plan", "item": summary}).to_string();
    let read: First = serde_json::from_str(&old).unwrap();
    assert_eq!(
        read, first,
        "an older build's mark no longer matches its item"
    );
    assert!(!first.rewrites_from(&read));
    assert!(plan_first(&[entry(2, "m2", 2)]).rewrites_from(&read));
}

/// A first item's digest doesn't depend on the order its replaced values' keys were read in.
#[test]
fn a_first_items_digest_ignores_key_order() {
    let item = |value: &str| -> PlanItem {
        serde_json::from_str(&format!(
            r#"{{"item":"entry","ordinal":1,"mid":"m1","parts":[{{"id":"0","prefix":false,
            "replace":[{{"field":"input","value":{value}}}]}}]}}"#
        ))
        .unwrap()
    };
    assert_eq!(
        item_digest(&item(r#"{"a":1,"b":[{"c":2,"d":3}]}"#)),
        item_digest(&item(r#"{"b":[{"d":3,"c":2}],"a":1}"#))
    );
    assert_ne!(
        item_digest(&item(r#"{"a":1}"#)),
        item_digest(&item(r#"{"a":2}"#))
    );
}

/// The comparison of first items gives the view library's own answer over whole plans.
#[test]
fn first_items_agree_with_first_change_over_whole_plans() {
    let cases = [
        (
            vec![entry(1, "m1", 1), entry(2, "m2", 2)],
            vec![entry(1, "m1", 1), entry(2, "m2", 3)],
        ),
        (
            vec![entry(1, "m1", 1)],
            vec![entry(1, "m1", 7), entry(2, "m2", 2)],
        ),
        (vec![entry(1, "m1", 1)], vec![entry(3, "m3", 1)]),
        (vec![entry(1, "m1", 1)], vec![entry(1, "m1", 1)]),
    ];
    for (before, after) in cases {
        let whole = cortexkit_compaction_view::render::first_change(
            &cortexkit_compaction_view::render::RenderPlan {
                items: before.clone(),
            },
            &cortexkit_compaction_view::render::RenderPlan {
                items: after.clone(),
            },
        )
        .from_first_message();
        assert_eq!(
            plan_first(&after).rewrites_from(&plan_first(&before)),
            whole,
            "{before:?} -> {after:?}"
        );
    }
}

/// Note forms follow what OpenCode 2.2.3's converters send for a system message placed
/// after a user message: an in-array system message only to models its Claude rule
/// admits, a developer item on OpenAI Responses, and user text everywhere else.
#[test]
fn note_forms_follow_the_hosts_converters() {
    use Protocol::*;
    for model in [
        "claude-opus-5-5",
        "claude-sonnet-5",
        "claude-haiku-5-1-20270101",
        "claude-opus-4-8",
        "claude-opus-4.8",
        "anthropic/claude-opus-5-5",
        "us.claude-sonnet-6@20280101",
    ] {
        assert_eq!(
            note_form(AnthropicMessages, model),
            Some(forms::SYSTEM),
            "{model}"
        );
    }
    for model in [
        "claude-opus-4-7",
        "claude-sonnet-4-5",
        "claude-3-5-sonnet",
        "notclaude-opus-5",
        "script-3",
        "gpt-6-luna",
    ] {
        assert_eq!(note_form(AnthropicMessages, model), None, "{model}");
    }
    assert_eq!(
        note_form(OpenAiResponses, "gpt-6-luna"),
        Some(forms::DEVELOPER)
    );
    assert_eq!(note_form(Other, "claude-opus-5-5"), None);
}

fn pending(policy: &str) -> PendingPlan {
    serde_json::from_value(json!({
        "generation": 2, "policy": policy, "plan_identity": "p2", "accepted_lineage": "l1",
        "selections": [], "tools": [], "tools_changed": true,
        "baseline": {"items": [], "tool_names": [], "accepted_generation": 2,
            "applied_generation": 0, "rungs": {"tools": [], "system_text": []}},
        "system_note": "Answer in French from now on.", "system_changed": true,
        "removed": ["bash", "edit"],
    }))
    .unwrap()
}

/// A note holds the owner's system note, then the contract's removal sentence for each
/// dropped tool, in that order; an unchanged system text contributes nothing.
#[test]
fn a_note_holds_the_system_note_then_each_removal() {
    let plan = pending(NOTES_UNTIL_REBUILD);
    assert_eq!(
        note_texts(&ChangeState::default(), &plan),
        [
            "Answer in French from now on.",
            "Tool \"bash\" is no longer available. Do not call it.",
            "Tool \"edit\" is no longer available. Do not call it.",
        ]
    );
    let mut tools_only = plan;
    tools_only.system_changed = false;
    assert_eq!(note_texts(&ChangeState::default(), &tools_only).len(), 2);
}

/// The six-hour ceiling counts from the oldest change still pending.
#[test]
fn a_change_pending_six_hours_reaches_its_point() {
    let mut change = ChangeState {
        pending: Some(pending(NOTES_UNTIL_REBUILD)),
        pending_since_ms: Some(1_000),
        ..Default::default()
    };
    assert!(!aged(&change, 1_000 + PENDING_CEILING_MS - 1));
    assert!(aged(&change, 1_000 + PENDING_CEILING_MS));
    assert_eq!(
        apply_reason(
            &change,
            change.pending.as_ref().unwrap(),
            1_000 + PENDING_CEILING_MS
        ),
        reasons::PENDING_AGE
    );
    change.pending = None;
    assert!(!aged(&change, u64::MAX), "nothing pending");
}

/// A note no request lost is listed; one whose anchor a request lost is not.
#[test]
fn a_lost_note_is_no_longer_listed() {
    let note = |after: &str, lost: Option<u64>| PlanNote {
        generation: 2,
        run_id: "r".into(),
        after: after.into(),
        texts: vec!["t".into()],
        form: forms::SYSTEM.into(),
        route: "anthropic/claude-opus-5-5".into(),
        at_ms: 1,
        lost_at_ms: lost,
    };
    let change = ChangeState {
        notes: vec![note("m1", Some(5)), note("m7", None)],
        ..Default::default()
    };
    assert_eq!(
        listed(&change),
        [ListedNote {
            after: "m7".into(),
            texts: vec!["t".into()]
        }]
    );
}

/// The refresh policy and `system_note` checks, before the plan is fetched.
#[test]
fn refresh_policy_and_system_note_follow_the_declaration() {
    use cortexkit_role_llm_runner::capabilities::{PLAN_NOTES, SESSION_CHANGE};
    let request = |policy: &str, note: Option<&str>| {
        let mut value = json!({"plan": {}, "policy": policy, "generation": 1});
        if let Some(note) = note {
            value["system_note"] = json!(note);
        }
        serde_json::from_value::<cortexkit_role_llm_runner::session_change::RelaunchRefreshRequest>(
            value,
        )
        .unwrap()
    };
    let declaring = [SESSION_CHANGE, PLAN_NOTES];
    let plain = [SESSION_CHANGE];
    assert_eq!(
        check_refresh_policy(&request(NOTES_UNTIL_REBUILD, Some("n")), &declaring),
        Ok(())
    );
    assert_eq!(
        check_refresh_policy(&request(NOTES_UNTIL_REBUILD, None), &declaring),
        Ok(())
    );
    assert_eq!(
        check_refresh_policy(&request("immediately", Some("n")), &declaring),
        Err("system_note")
    );
    assert_eq!(
        check_refresh_policy(&request(NOTES_UNTIL_REBUILD, None), &plain),
        Err("policy")
    );
    assert_eq!(
        check_refresh_policy(&request(NOTES_UNTIL_REBUILD, Some("n")), &plain),
        Err("system_note")
    );
    assert_eq!(
        check_refresh_policy(&request("on_prefix_rebuild", None), &plain),
        Ok(())
    );
}
