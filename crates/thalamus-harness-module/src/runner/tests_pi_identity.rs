use super::*;
use crate::runner::with_restart_survival;
use crate::RunnerAssembly;
use serde_json::json;

#[tokio::test]
async fn an_unserved_op_names_the_harness_and_warns_once_per_session_and_op() {
    let logs = crate::native_tools::test_log::Log::default();
    let _capture = logs.enter();
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let runner = Runner::pi_heads(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
    )
    .unwrap();
    let mut binding = tests::owner();
    binding.identity.harness = "pi".into();
    for _ in 0..2 {
        let refusal = runner
            .dispatch(&binding, br#"{"method":"harness.host_start","params":{}}"#)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "invalid_params");
        assert_eq!(refusal.message, "pi doesn't serve harness.host_start");
        assert_eq!(refusal.detail, Some(json!({"field": "method"})));
    }
    let warning = logs.events("pi doesn't serve harness.host_start");
    assert_eq!(warning.len(), 1, "{warning:?}");
    assert_eq!(warning[0]["level"], "WARN");
    assert_eq!(warning[0]["method"], "harness.host_start");
    assert_eq!(warning[0]["session"], binding.session_ref().unwrap());
    runner
        .unserved_method(&binding, "session.install_view")
        .unwrap();
    binding.identity.session = "another-session".into();
    runner
        .unserved_method(&binding, "harness.host_start")
        .unwrap();
    assert_eq!(logs.events("pi doesn't serve harness.host_start").len(), 2);
    assert_eq!(
        logs.events("pi doesn't serve session.install_view").len(),
        1
    );
}

#[test]
fn pi_describe_lists_exactly_the_head_groups() {
    let value = describe_pi();
    if let Err(problems) = cortexkit_role_llm_runner::describe::check_describe(&value) {
        panic!("Pi describe is invalid: {problems:?}");
    }
    let declared = [
        "tool_routes",
        "plan_notes",
        "head_sender",
        "head_backup",
        "turn_directives",
        "rich_ui_stamp",
        "system_text_default",
        "run_usage",
        "session_usage",
        "retract",
        "retract_own_send",
        "interrupt",
        "user_commands",
        "streaming",
        "retention",
        "session_retention",
        "max_steps",
        "max_output_tokens",
        "temperature",
        "no_tools",
        "plans",
        "adopt",
        "queue",
        "attachments",
        "media_only_send",
        "media_refs",
        "send_status",
        "run_status",
        "run_awaits",
        "held_calls",
        "run_ops",
        "transcript_reads",
        "host_history",
        "history_display",
        "app_readers",
        "sender_succession",
        "read_display_facts",
        "client_message_id",
        "finish_reason",
        "step_events",
        "structured_output",
        "submit_streamed_siblings",
        "live_events",
        "run_cause",
        "subscribe_lanes",
        "session_outline",
        "live_ids",
        "message_senders",
        "send_ids",
        "steer",
        "send_promote",
        "run_cancel",
        "run_cancel_by_interrupt",
        "delivery_order",
        "template_datetime",
        "session_change",
        "tool_versions",
        "refresh_relaunch",
        "call_identity",
        "run_tool_calls",
        "notices",
        "message_marks",
        "notice_with_speaks_for",
        "notice_keep",
        "tag_read",
        "tag_read_history",
        "head_selection",
        "call_yield",
        "notice_yield",
        "held_release",
        "scope_end_wait",
        "stop_all",
        "admission_reports",
        "interrupt_reason",
        "fork_answer",
        "plan_view",
        "turn_end_word",
        "tool_media_refs",
        "output_refs",
        "saved_output",
    ];
    assert_eq!(GROUPS_PI, declared);
    let mut capabilities: Vec<String> =
        serde_json::from_value(value["capabilities"].clone()).unwrap();
    capabilities.sort();
    let mut expected: Vec<String> = declared.iter().map(|g| (*g).to_owned()).collect();
    expected.push(groups::BLOCK_ORDER.to_owned());
    expected.push(groups::REPLY_METHOD.to_owned());
    expected.push("stopped_reply".to_owned());
    expected.push("answer_check".to_owned());
    // Declared at run time, while the fork-effort list names a model on Pi.
    expected.push("fork_effort".to_owned());
    expected.push(groups::SERVES.to_owned());
    expected.push("agent-data/v1".to_owned());
    expected.push(groups::SERVICE_TIER.to_owned());
    // The same-runner moves this module makes, declared on every harness's describe.
    expected.push(groups::HARNESS_MOVE.to_owned());
    expected.push(groups::ORDERED_HOOK_PHASES.to_owned());
    expected.push(groups::CAUSES.to_owned());
    expected.push(groups::HOOK_PLAN_ID.to_owned());
    expected.push(groups::HOOK_STRUCTURED.to_owned());
    expected.push(groups::HOOKS_AT_ACCEPTANCE.to_owned());
    expected.push(groups::PRE_USER_REPLACE.to_owned());
    expected.sort();
    assert_eq!(capabilities, expected);
    // Every op a declared group requires is served, and nothing else beyond the
    // contract's required ops and the one Thalamus extension a head serves for its move
    // to Broca (`session.export`).
    let mut required: Vec<&str> = cortexkit_role_llm_runner::REQUIRED_OPS.to_vec();
    for group in declared {
        required.extend(cortexkit_role_llm_runner::capabilities::group_ops(group).unwrap());
    }
    required.push(export::SESSION_EXPORT);
    required.sort();
    required.dedup();
    let mut served: Vec<&str> = OPS_PI.to_vec();
    served.sort();
    assert_eq!(served, required);
    assert_eq!(value["fork_idle_s"], 600);
    assert!(value.get("extensions").is_none());
}

/// A host whose sessions are kept across a restart declares `restart_survival` on top
/// of its own describe. A reader refuses the whole describe when a capability that one
/// requires is missing, so each such host's describe must stay valid with it added: Pi's
/// once lacked `interrupt_reason`, and core could not read a Pi agent's describe while
/// its host was kept.
#[test]
fn a_kept_hosts_describe_is_valid_with_restart_survival_declared() {
    for (host, describe) in [("Pi", describe_pi()), ("OpenCode 2", describe_opencode2())] {
        let kept = with_restart_survival(describe);
        match cortexkit_role_llm_runner::describe::check_describe(&kept) {
            Ok(contract) => assert!(
                contract.declares(cortexkit_role_llm_runner::capabilities::RESTART_SURVIVAL),
                "{host}"
            ),
            Err(problems) => panic!("{host}'s describe is invalid when kept: {problems:?}"),
        }
    }
}

#[tokio::test]
async fn pi_runner_registers_only_the_refusing_head_host() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let runner = Runner::pi_heads(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
    )
    .unwrap();
    assert_eq!(
        runner.hosts.keys().map(String::as_str).collect::<Vec<_>>(),
        ["pi"]
    );
    assert!(!runner.hosts["pi"].starts_sessions());
    let mut binding = tests::owner();
    binding.identity.harness = "pi".into();
    let reference = binding.session_ref().unwrap();
    assert_eq!(
        reference,
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner: "thalamus-harness",
            harness: "pi",
            session: &binding.identity.session,
        })
    );
    let reply = runner
        .dispatch(&binding, br#"{"method":"role.describe","params":{}}"#)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&reply).unwrap(),
        describe_pi()
    );
    let refusal = runner
        .dispatch(&binding, br#"{"method":"session.adopt","params":{}}"#)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "invalid_params");
    let launch = host::Launch {
        session_ref: reference,
        project_root: "/project".into(),
        model: None,
        variant: None,
        bootstrap: Default::default(),
        selections: Default::default(),
        scope: None,
        native_id: Some(thalamus_harness::contract::NativeSessionId(
            "known-pi-head".into(),
        )),
        open_id: uuid::Uuid::new_v4(),
        no_tools: false,
        submit: None,
        agent: None,
        host_text_rules: None,
        private_host_paths: None,
        open_surface: None,
        server: None,
        owner_session: None,
        owner_principal: None,
    };
    let refused = runner.hosts["pi"]
        .launch("key", &launch, None)
        .await
        .unwrap_err();
    assert_eq!(refused["error"], "resume_unsupported");
    // Restart recovery treats it as final: it parks the session and ends the runs the
    // restart cut off, rather than retrying while every operation waits for it.
    assert!(crate::runner::recovery::Failure::refusal(&refused).permanent);
    assert!(!runner.hosts.contains_key("opencode"));

    // A new session has no native id yet and can retry once a supervisor is configured.
    // A tool-free request is valid for a send-started Pi.
    let send = br#"{"method":"session.send","params":{"send_id":"first","prompt":"start a session","tools":[]}}"#.as_slice();
    let refused = runner.dispatch(&binding, send).await.unwrap_err();
    assert_eq!(refused.code, "transient", "{refused:?}");
    assert_eq!(
        refused.detail.unwrap()["host_error"],
        "pi_sessions_not_configured"
    );
    assert!(runner.session(&launch.session_ref).unwrap().is_none());
}

/// Plan checks use the harness's own groups: a plan that asks for output references is refused
/// by a harness that doesn't declare them, while the same plan passes Pi's own checks.
#[test]
fn a_plan_member_for_a_group_the_harness_does_not_declare_is_refused() {
    let mut plan = super::tests::worker_plan();
    plan["tool_items"][0]["output_refs"] = serde_json::json!(true);
    let plan = plan.as_object().unwrap();
    assert!(plan::PlanSpec::decode(plan, false, GROUPS_PI).is_ok());
    let output_refs = cortexkit_role_llm_runner::capabilities::OUTPUT_REFS;
    let mut without = GROUPS_PI.to_vec();
    without.retain(|group| *group != output_refs);
    let refused = plan::PlanSpec::decode(plan, false, &without).unwrap_err();
    assert!(
        format!("{refused:?}").contains("output_refs"),
        "{refused:?}"
    );
}
