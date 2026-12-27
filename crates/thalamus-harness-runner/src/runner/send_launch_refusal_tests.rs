use super::*;
use cortexkit_role_llm_runner::errors::is_retryable;

fn refused(host_code: &str) -> Refusal {
    launch_refusal(
        json!({"ok": false, "error": host_code, "message": "the host says no"}),
        &[],
    )
}

/// An invalid configuration, a host version or platform the host can't run on, or a
/// missing executable: `host_unavailable`, which callers don't retry, naming the
/// host's code.
#[test]
fn an_operator_fault_is_host_unavailable_naming_the_hosts_code() {
    for host_code in [
        "host_configuration_invalid",
        "host_version_unsupported",
        "host_platform_unsupported",
        "host_executable_missing",
    ] {
        let refusal = refused(host_code);
        assert_eq!(refusal.code, errors::HOST_UNAVAILABLE, "{host_code}");
        assert_eq!(refusal.detail, Some(json!({"host_error": host_code})));
        assert!(refusal.message.contains("the host says no"), "{refusal:?}");
        assert!(!is_retryable(&refusal.code));
    }
}

#[test]
fn pi_on_demand_invalid_agent_is_a_nonretryable_operator_fault() {
    let refusal = refused("pi_sessions_agent_invalid");
    assert_eq!(refusal.code, errors::HOST_UNAVAILABLE);
    assert_eq!(
        refusal.detail,
        Some(json!({"host_error":"pi_sessions_agent_invalid"}))
    );
    assert!(!is_retryable(&refusal.code));
}

/// A host that couldn't start or be reached for now, or a Pi head whose Pi hasn't
/// attached yet: `transient`, which callers retry, naming the host's code.
#[test]
fn a_failure_that_may_pass_is_transient_naming_the_hosts_code() {
    for host_code in [
        "host_unavailable",
        "transport_unavailable",
        "startup_timeout",
        "pi_sessions_full",
        "host_supervisor_version_skew",
        "resume_unsupported",
        "host_lost",
        "session_gone",
    ] {
        let refusal = refused(host_code);
        assert_eq!(refusal.code, errors::TRANSIENT, "{host_code}");
        assert_eq!(refusal.detail, Some(json!({"host_error": host_code})));
        assert!(is_retryable(&refusal.code));
    }
}

/// A code this runner has no mapping for is still never the refusal's code.
#[test]
fn a_host_code_the_runner_does_not_know_is_transient_naming_it() {
    let refusal = refused("a_code_no_runner_knows");
    assert_eq!(refusal.code, errors::TRANSIENT);
    assert_eq!(
        refusal.detail,
        Some(json!({"host_error": "a_code_no_runner_knows"}))
    );
    let silent = launch_refusal(json!({"ok": false}), &[]);
    assert_eq!(
        (silent.code.as_str(), silent.detail),
        (errors::TRANSIENT, None)
    );
}

#[test]
fn a_supervisor_that_failed_to_start_is_transient_with_its_detail() {
    let refusal = launch_refusal(
        json!({"ok": false, "error": "host_supervisor_startup_failed", "detail": "exec"}),
        &[],
    );
    assert_eq!(refusal.code, errors::TRANSIENT);
    assert_eq!(
        refusal.detail,
        Some(json!({"host_error": "host_supervisor_startup_failed", "supervisor_detail": "exec"}))
    );
}

/// The folder the scope names missing, or no model for a host that needs one: the
/// request's fault, `invalid_params`, and the same request meets the same answer.
#[test]
fn a_missing_folder_or_model_is_invalid_params() {
    for host_code in ["project_root_missing", "invalid_working_directory"] {
        let folder = refused(host_code);
        assert_eq!(folder.code, errors::INVALID_PARAMS, "{host_code}");
        assert_eq!(
            folder.detail,
            Some(json!({"field": "scope", "problem": "workdir_missing"}))
        );
    }
    let model = refused("model_required");
    assert_eq!(model.code, errors::INVALID_PARAMS);
    assert_eq!(model.detail, Some(json!({"field": "model"})));
}

#[test]
fn a_plan_item_the_host_could_not_fetch_or_combine_keeps_its_admission_code() {
    let offered = [
        ("aft".to_owned(), vec!["read".to_owned()]),
        ("mc".to_owned(), vec!["read".to_owned()]),
    ];
    let catalog = launch_refusal(
        json!({"error": "native_catalog_unavailable", "module_id": "aft"}),
        &offered,
    );
    assert_eq!(catalog.code, errors::FETCH_UNAVAILABLE);
    let preset = launch_refusal(
        json!({"error": "native_preset_invalid", "module_id": "aft"}),
        &offered,
    );
    assert_eq!(preset.code, errors::FETCH_UNAVAILABLE);
    assert_eq!(
        preset.detail,
        Some(
            json!({"provider": "aft", "reason": "refused", "provider_code": "invalid_request",
            "op": "tool.catalog", "field": "preset", "retryable": false})
        )
    );
    let collision = launch_refusal(
        json!({"error": "native_tool_name_collision", "name": "read"}),
        &offered,
    );
    assert_eq!(collision.code, errors::TOOL_NAME_COLLISION);
    assert_eq!(
        collision.detail,
        Some(json!({"name": "read", "providers": ["aft", "mc"]}))
    );
    let bootstrap = launch_refusal(
        json!({"error": "bootstrap_unsupported", "field": "agent"}),
        &offered,
    );
    assert_eq!(bootstrap.code, errors::INVALID_PARAMS);
    assert_eq!(bootstrap.detail, Some(json!({"field": "agent"})));
}

/// Every code a host's launch answers with today (OpenCode 2's, Claude Code's and
/// Pi's), and one no host uses, is answered under a code a start expects.
#[test]
fn every_host_launch_code_is_answered_with_a_code_a_start_expects() {
    const EXPECTED: &[&str] = &[
        errors::INVALID_PARAMS,
        errors::SCOPE_OWNER_MISMATCH,
        errors::SEND_ID_REUSE,
        errors::PLAN_DRIFT,
        errors::TRANSIENT,
        errors::FETCH_UNAVAILABLE,
        errors::TOOL_NAME_COLLISION,
        errors::PLAN_STALE,
        errors::HOST_UNAVAILABLE,
    ];
    for host_code in [
        // OpenCode 2
        "host_unavailable",
        "host_version_unsupported",
        "host_platform_unsupported",
        "host_configuration_invalid",
        "host_executable_missing",
        // Claude Code
        "model_required",
        "project_root_missing",
        // Pi
        "invalid_working_directory",
        "resume_unsupported",
        // no host
        "a_code_no_runner_knows",
    ] {
        let refusal = refused(host_code);
        assert!(
            EXPECTED.contains(&refusal.code.as_str()),
            "{host_code} answered {}",
            refusal.code
        );
    }
}

/// A refused fetch says whether the same plan can go through later. A caller that goes by the
/// code alone would send a plan again that its provider never takes.
#[test]
fn a_refused_fetch_says_whether_asking_again_helps() {
    for (code, retryable) in [
        ("invalid_request", false),
        ("system_text_missing", false),
        ("scope_not_carrier", false),
        ("a_code_of_the_provider", false),
        ("transient", true),
        ("module_reloading", true),
    ] {
        let refusal = unfetched::refused("aft", "tool.catalog", code, None, None);
        assert_eq!(
            refusal.detail,
            Some(
                json!({"provider": "aft", "reason": "refused", "provider_code": code,
                "op": "tool.catalog", "retryable": retryable})
            )
        );
    }
    for reason in ["timeout", "unknown_module"] {
        let refusal = unfetched::unavailable("aft", reason);
        assert_eq!(
            refusal.detail,
            Some(json!({"provider": "aft", "reason": reason}))
        );
    }
}

#[test]
fn a_refused_fetch_repeats_the_providers_words_up_to_a_limit() {
    let long = "é".repeat(300);
    let refusal = unfetched::refused("aft", "tool.catalog", "bad", Some(&long), Some("params"));
    let detail = refusal.detail.unwrap();
    assert_eq!(detail["message"], json!("é".repeat(256)));
    assert_eq!(detail["message_truncated"], true);
    assert_eq!(detail["field"], "params");
    assert!(detail.get("field_truncated").is_none());
    assert!(refusal.message.contains("aft") && refusal.message.contains("bad"));
    let silent = unfetched::refused("aft", "tool.catalog", "bad", Some(""), None);
    assert!(silent.detail.unwrap().get("message").is_none());
}
