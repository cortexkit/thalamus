use super::*;
use cortexkit_causes::CauseList;
use serde_json::json;

mod record;
pub(in crate::runner) mod waits;

#[test]
fn runner_causes_use_structured_reasons_not_provider_words() {
    let rows = [
        ("account_limit_exhausted", "plan_used_up"),
        ("auth_required", "sign_in_ended"),
        ("provider_not_signed_in", "no_sign_in"),
        ("model_unknown", "model_missing"),
        ("model_retired", "model_retired"),
        ("billing_exhausted", "credit_used_up"),
        ("insufficient_quota", "credit_used_up"),
        ("access_terminated_error", "access_ended"),
        ("concurrency_full", "places_taken"),
        ("account_selection_refused", "no_account_yet"),
        ("account_selection_final", "no_account_fits"),
        ("spend_limit_reached", "spending_limit"),
        ("catalog_withdrawn", "model_list_changed"),
        ("response_deadline", "provider_silent"),
        ("reasoning_deadline", "provider_silent"),
        ("provider.transport", "provider_unreachable"),
        ("content_filter", "content_refused"),
        ("cyber_policy", "content_refused"),
        ("bio_policy", "content_refused"),
        ("misalignment_policy_violation", "content_refused"),
        ("tls_untrusted", "provider_unreachable"),
        ("tls_expired", "provider_unreachable"),
        ("tls_wrong_host", "provider_unreachable"),
        ("proxy_unreachable", "provider_unreachable"),
        ("proxy_refused", "provider_unreachable"),
        ("proxy_wants_sign_in", "provider_unreachable"),
        ("context_overflow", "chat_too_long"),
        ("context_ceiling", "chat_at_its_ceiling"),
        ("output_ceiling", "answer_too_long"),
        ("media_limit_exceeded", "too_much_attached"),
        ("too_large", "message_too_long"),
        ("attachment_unreadable", "file_unreadable"),
        ("media_unsupported", "file_kind_not_read"),
        ("session_moving", "chat_moving"),
        ("session_held_elsewhere", "chat_elsewhere"),
        ("session_left", "chat_switched"),
        ("needs_owner", "chat_without_fonso"),
        ("needs_folder", "folder_missing"),
        ("send_retracted", "message_withdrawn"),
        ("outcome_unknown", "message_uncertain"),
        ("harness_not_installed", "program_not_there"),
        ("switched_off", "program_off"),
        ("harness_broken", "program_broken"),
        ("host_policy_refused", "program_not_allowed"),
        ("host_relaunch_failed", "program_broken"),
        ("host_exited", "program_ended"),
        ("holder_lost", "program_ended"),
        ("keeper_lost", "program_ended"),
        ("host_gone_at_start", "program_ended"),
        ("pre_user_unavailable", "part_not_answering"),
        ("compaction_unavailable", "memory_unavailable"),
        ("restart_expired", "cut_by_restart"),
        ("restart_loop", "cut_by_restart"),
        ("tool_loop", "repeats_itself"),
        ("max_steps_reached", "steps_used_up"),
        ("budget_exhausted", "time_used_up"),
        ("stop_all_turn_not_ended", "stop_not_finished"),
        ("stop_all_superseded", "stop_too_old"),
        ("scope_ended", "work_ended"),
    ];
    let list: CauseList =
        serde_json::from_str(cortexkit_role_llm_runner::causes::CAUSES_JSON).unwrap();
    for (code, expected) in rows {
        let error = json!({"provider_code":code, "message":"Do not use these words as evidence", "detail":{"provider":"fixture-provider", "folder":"/synthetic/folder"}});
        let chosen = json!({"model":"fixture-model", "provider":"fixture-provider"});
        let entry = run_cause(&error, Some(&chosen), Some("fixture-program"))
            .unwrap_or_else(|| panic!("missing cause for {code}"))
            .cause();
        assert_eq!(entry.module.as_deref(), Some("llm-runner"));
        assert_eq!(entry.code, expected, "{code}");
        list.allows(&entry).unwrap();
    }
    let waited = json!({"class":"host_unavailable", "provider_code":"provider_error",
        "cause":"switched_off"});
    let entry = run_cause(&waited, None, Some("fixture-program")).unwrap();
    assert_eq!(entry.cause().code, "program_off");
    for (status, code) in [
        (429, "provider_busy"),
        (529, "provider_busy"),
        (503, "provider_has_a_fault"),
        (400, "provider_refused"),
    ] {
        let fault = json!({"provider_code":"provider_error","status":status,"message":"WORD THAT MUST STAY IN MESSAGE"});
        let entry = run_cause(&fault, None, None).unwrap().cause();
        assert_eq!(entry.code, code);
        assert!(entry.values.is_empty());
    }
    // A missing permission is no ended sign-in.
    let withheld = json!({"provider_code":"auth_required", "cause":"keys_withheld"});
    assert!(run_cause(&withheld, None, None).is_none());
    // A released session can have been archived or replaced: no proof that it was deleted.
    for code in ["invalid_params", "session_released"] {
        assert!(run_cause(&json!({"provider_code":code}), None, None).is_none());
    }
}

#[test]
fn content_refusal_cause_recovers_the_subject_without_leaking_the_message() {
    let cyber = "Provider blocked the response: Cyber safeguards flagged this message. Private explanation.";
    let bio = "Claude refused this request (stop_reason: refusal, category: bio).";
    for (provider_code, message, about) in [
        ("content_filter", cyber, "security"),
        ("content_filter", bio, "biology"),
        ("content_filter", "Unrecognized provider wording.", "other"),
        ("cyber_policy", bio, "security"),
        ("bio_policy", cyber, "biology"),
        ("misalignment_policy_violation", cyber, "other"),
    ] {
        let error = json!({"provider_code":provider_code, "message":message});
        let entry = run_cause(&error, None, None).unwrap().cause();
        assert_eq!(entry.code, "content_refused", "{error}");
        assert_eq!(
            serde_json::to_value(entry.values).unwrap(),
            json!({"about":about}),
            "{error}"
        );
    }
    let invalid = json!({"provider_code":"provider_error", "status":400, "message":cyber});
    assert_eq!(
        run_cause(&invalid, None, None).unwrap().cause().code,
        "provider_refused"
    );
}

#[test]
fn runner_causes_say_that_a_spending_limit_is_used_up_only_when_it_is() {
    for (reason, used_up) in [
        (None, true),
        (Some("limit_reached"), true),
        (Some("totals_unsynced"), false),
        (Some("a_later_reason"), false),
    ] {
        let mut detail = json!({"limit": {"scope": "overall", "period": "month",
            "limit_nanos": 80_000, "spent_nanos": 10, "resets_at_ms": 2_000_000}});
        if let Some(reason) = reason {
            detail["limit"]["reason"] = json!(reason);
        }
        let spending = serde_json::from_value(detail.clone()).unwrap();
        let waits = super::waits::Facts {
            spending: Some(&spending),
            ..Default::default()
        };
        let wait = classify::wait_cause(&json!({"reason": "spend_limit"}), &waits);
        let ended = run_cause(
            &json!({"provider_code": "spend_limit_reached", "detail": detail}),
            None,
            None,
        );
        for cause in [wait, ended] {
            let entry = cause.map(|cause| cause.cause().to_json_value());
            let told = entry
                .as_ref()
                .map(|entry| (&entry["code"], &entry["values"]));
            let expected = (&json!("spending_limit"), &json!({"until": 2_000_000}));
            assert_eq!(told, used_up.then_some(expected), "{reason:?}");
        }
    }
}

#[test]
fn runner_causes_tell_the_tls_librarys_fact_after_the_runners() {
    for (provider_code, expected) in [
        ("tls_expired", "certificate_expired"),
        ("tls_untrusted", "certificate_not_trusted"),
        ("tls_wrong_host", "certificate_wrong_address"),
        ("proxy_unreachable", "proxy_unreachable"),
        ("proxy_refused", "proxy_refused"),
        ("proxy_wants_sign_in", "proxy_needs_sign_in"),
    ] {
        let host = if provider_code.starts_with("proxy_") {
            "fixture.example:3128"
        } else {
            "fixture.example"
        };
        let mut error = json!({"provider_code":provider_code,"message":"Legacy words",
            "detail":{"host":host}});
        let cause = run_cause(&error, None, None).unwrap();
        finish_run_error(&mut error, cause, Started::NO.into());
        assert_eq!(error["message"], "Legacy words");
        assert_eq!(
            error["detail"]["causes"],
            json!([
                {"code":"provider_unreachable","group":"connection","module":"llm-runner","started":"no"},
                {"code":expected,"group":"connection","module":"cortexkit-tls","values":{"host":host}},
            ])
        );
    }
}

#[tokio::test]
async fn runner_causes_preserve_an_origin_object_and_legacy_refusal_bytes() {
    let entries = [
        json!({"code":"Bad", "group":"other"}),
        json!({"code":"sign_in_missing", "group":"sign_in", "future":{"keep":true}}),
        json!({"code":"finer", "group":"future", "module":"upstream", "started":"sometimes"}),
    ];
    let refusal = || {
        Refusal::new(
            "fetch_unavailable",
            "legacy words",
            Some(json!({"retry":true})),
        )
        .with_cause(
            RunnerCause::PartRefused {
                part: Thing::from_static("test-routing"),
            },
            Some(Started::NO.into()),
        )
        .with_origin_causes(&json!({"causes": entries}), "test-routing")
    };
    assert_eq!(
        without_causes_for_test(async { serde_json::to_string(&refusal()).unwrap() }).await,
        r#"{"code":"fetch_unavailable","message":"legacy words","detail":{"retry":true}}"#
    );
    let reply = serde_json::to_value(refusal()).unwrap();
    let causes = reply["detail"]["causes"].as_array().unwrap();
    assert_eq!(causes.len(), 3);
    assert_eq!(causes[0]["code"], "part_refused");
    assert_eq!(causes[0]["started"], "no");
    let mut expected = entries[1].clone();
    expected["module"] = json!("test-routing");
    assert_eq!(
        serde_json::to_vec(&causes[1]).unwrap(),
        serde_json::to_vec(&expected).unwrap()
    );
    assert_eq!(
        serde_json::to_vec(&causes[2]).unwrap(),
        serde_json::to_vec(&entries[2]).unwrap()
    );

    let approval = Refusal::new(
        "spend_limit_reached",
        "legacy words",
        Some(json!({"card":"sample"})),
    )
    .with_cause(
        RunnerCause::SpendingApprovalPending,
        Some(Started::NO.into()),
    );
    assert_eq!(
        serde_json::to_string(&approval).unwrap(),
        r#"{"code":"spend_limit_reached","message":"legacy words","detail":{"card":"sample"}}"#
    );
}

#[tokio::test]
async fn a_side_question_refused_after_a_request_says_why_and_that_it_had_started() {
    let refused = || {
        Refusal::new(
            "account_limit_exhausted",
            "the account is used up",
            Some(json!({"provider": "synthetic-provider"})),
        )
    };
    let quiet =
        without_causes_for_test(async { ended_side_question(refused(), "synthetic-program") })
            .await;
    assert_eq!(quiet.detail, refused().detail);
    let error = ended_side_question(refused(), "synthetic-program");
    let detail = error.detail.unwrap();
    assert_eq!(detail["provider"], "synthetic-provider");
    assert_eq!(detail["causes"][0]["code"], "plan_used_up");
    assert_eq!(detail["causes"][0]["started"], "yes");
    let limit = json!({"limit": {"kind": "synthetic"}});
    let spent = Refusal::new("spend_limit_reached", "over it", Some(limit.clone()));
    assert_eq!(
        ended_side_question(spent, "synthetic-program").detail,
        Some(limit)
    );
}
