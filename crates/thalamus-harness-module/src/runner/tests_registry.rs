use super::*;

async fn dispatch(
    runner: &Runner,
    binding: &Binding,
    method: &str,
    params: Value,
) -> Result<Value, Refusal> {
    let body = json!({"method": method, "params": params}).to_string();
    runner
        .dispatch(binding, body.as_bytes())
        .await
        .map(|reply| serde_json::from_str(&reply).unwrap())
}

#[tokio::test]
async fn registry_selects_host_by_stored_harness() {
    let f = fixture();
    let pi = FakeHost::new(f.ledger.clone(), None);
    *f.host.input.lock().unwrap() = cortexkit_role_llm_runner::read::HeadInput::new("yes");
    *pi.input.lock().unwrap() = cortexkit_role_llm_runner::read::HeadInput::new("no");
    let runner = Runner::with_hosts(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        BTreeMap::from([
            ("opencode".to_owned(), f.host.clone() as Arc<dyn host::Host>),
            ("pi".to_owned(), pi.clone() as Arc<dyn host::Host>),
        ]),
        None,
    )
    .unwrap();
    let opencode_binding = owner();
    let mut pi_binding = owner();
    pi_binding.identity.harness = "pi".to_owned();

    for (binding, expected_host, media) in [
        (&opencode_binding, &f.host, "yes"),
        (&pi_binding, &pi, "no"),
    ] {
        dispatch(&runner, binding, "session.send", send("hello", "first"))
            .await
            .unwrap();
        let session = runner
            .session(&binding.session_ref().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(session.harness, binding.identity.harness);
        // Both harnesses have codecs; the stored harness selects the native schema.
        let codec = store::entry_codec::for_session(&session).unwrap();
        if session.harness == "pi" {
            let row = include_str!("fixtures/pi/pi-1.3.0.jsonl")
                .lines()
                .map(|line| serde_json::from_str::<Value>(line).unwrap())
                .find(|row| row["id"] == "entry-004")
                .unwrap();
            let decoded = codec.decode(&row);
            assert_eq!(decoded.mid, row["id"].as_str());
            assert_eq!(decoded.role, Some("user"));
        }
        assert_eq!(expected_host.launches.lock().unwrap().len(), 1);
        assert_eq!(expected_host.session(|session| session.rows.len()), 1);
        let input = runner.model_input_cached(&session).await.unwrap();
        assert_eq!(
            serde_json::to_value(input).unwrap(),
            serde_json::to_value(cortexkit_role_llm_runner::read::HeadInput::new(media)).unwrap()
        );
    }
    assert_eq!(f.host.launches.lock().unwrap().len(), 1);
    assert_eq!(pi.launches.lock().unwrap().len(), 1);
    assert_ne!(
        opencode_binding.session_ref().unwrap(),
        pi_binding.session_ref().unwrap()
    );

    let mut alias = opencode_binding.clone();
    alias.identity.harness = crate::compaction::RUNNER_BIND_HARNESS.to_owned();
    assert_eq!(
        alias.session_ref().unwrap(),
        opencode_binding.session_ref().unwrap()
    );
    dispatch(&runner, &alias, "session.head", json!({}))
        .await
        .unwrap();
}

#[tokio::test]
async fn admission_refuses_unregistered_harness() {
    let f = fixture();
    let mut binding = owner();
    binding.identity.harness = "unregistered".to_owned();
    let before = f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
    let refusal = dispatch(&f.runner, &binding, "session.send", send("hello", "first"))
        .await
        .unwrap_err();
    assert_eq!(refusal.code, errors::INVALID_PARAMS);
    assert_eq!(
        refusal.detail,
        Some(json!({"field": "harness", "harness": "unregistered"}))
    );
    assert_eq!(
        f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
        before
    );
    assert!(f
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .is_none());
    assert!(f.host.launches.lock().unwrap().is_empty());
}

#[tokio::test]
async fn registry_describe_intersects_host_run_limits() {
    let f = fixture();
    let pi = FakeHost::new(f.ledger.clone(), None);
    *pi.run_limits.lock().unwrap() = host::RunLimitSupport {
        no_tools: true,
        ..Default::default()
    };
    let runner = Runner::with_hosts(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        BTreeMap::from([
            ("opencode".to_owned(), f.host.clone() as Arc<dyn host::Host>),
            ("pi".to_owned(), pi as Arc<dyn host::Host>),
        ]),
        None,
    )
    .unwrap();
    let reply = dispatch(&runner, &owner(), "role.describe", json!({}))
        .await
        .unwrap();
    assert_eq!(
        reply,
        describe_with(host::RunLimitSupport {
            no_tools: true,
            ..Default::default()
        })
    );
}
