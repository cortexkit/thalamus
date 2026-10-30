use super::*;

#[test]
fn pi_describe_lists_exactly_the_head_groups() {
    let value = describe_pi();
    cortexkit_role_llm_runner::describe::check_describe(&value).unwrap();
    assert_eq!(GROUPS_PI, &[] as &[&str]);
    assert_eq!(value["capabilities"], json!([]));
    assert_eq!(
        value["majors"][0]["ops"],
        json!(cortexkit_role_llm_runner::REQUIRED_OPS)
    );
    assert!(value.get("extensions").is_none());
    assert_eq!(
        PI_GROUP_OMISSIONS
            .iter()
            .map(|(group, _)| *group)
            .collect::<Vec<_>>(),
        [
            "plans",
            "adopt",
            "transcript_reads",
            "host_history",
            "history_display",
            "compaction",
            "tags",
            "tag_checkpoint",
            "message_checkpoint",
            "session_change",
            "run_cancel_by_interrupt",
            "steer",
            "interrupt",
            "live_events"
        ]
    );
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
    let mut binding = tests::owner();
    binding.identity.harness = "pi".into();
    let reference = binding.session_ref().unwrap();
    assert_eq!(
        reference,
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner: "thalamus-pi",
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
        selections: vec![],
        scope: None,
        native_id: None,
        open_id: uuid::Uuid::new_v4(),
        no_tools: false,
        submit: None,
        agent: None,
    };
    let refused = runner.hosts["pi"]
        .launch("key", &launch, None)
        .await
        .unwrap_err();
    assert_eq!(refused["error"], "pi_heads_launch_unsupported");
    assert!(!runner.hosts.contains_key("opencode"));
}
