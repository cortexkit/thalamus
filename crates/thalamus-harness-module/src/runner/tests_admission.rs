//! Principal-based admission must precede host observation and durable writes.
use super::*;

#[tokio::test]
async fn plan_cannot_replace_the_inert_invalid_reporter() {
    let f = fixture();
    let mut params = send("hello", "reserved");
    let mut plan = worker_plan();
    plan["composition"]["providers"][0]["tools"] = json!([
        {"name": "bash", "capabilities": ["shell.exec/v1"]},
        {"name": "edit", "capabilities": ["code.edit/v1"]},
        {"name": "invalid", "capabilities": ["shell.exec/v1"]},
        {"name": "read", "capabilities": ["code.read/v1"]},
    ]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    params["plan"] = plan;
    let error = f.call(&owner(), "session.send", params).await.unwrap_err();
    assert_eq!(error.code, "reserved_tool_name");
    assert_eq!(
        error.detail,
        Some(json!({"field": "plan.composition", "name": "invalid"}))
    );
    assert_eq!(f.sessions_written(), 0);
    assert!(f.host.launches.lock().unwrap().is_empty());
    assert!(f.provider.requests.lock().unwrap().is_empty());
}

fn provider(harness: &str) -> Binding {
    let mut binding = binding_as("magic-context");
    binding.identity = BindIdentity::new(harness, "s1");
    binding.set_folder("/tmp/project");
    binding.stamp = None;
    binding.role_versions = Some(BTreeMap::from([("llm-runner".into(), "v1".into())]));
    binding
}

fn writes(f: &Fixture) -> (u64, u64) {
    (
        f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
        // Read after this call's own two statements, so that counting does not itself
        // change the store's change count.
        f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
    )
}

async fn refused_without_effects(f: &Fixture, binding: &Binding, method: &str, params: Value) {
    let history = f.host.history_reads.load(Ordering::SeqCst);
    let before = writes(f);
    let error = if method == "session.subscribe" {
        f.runner.subscribe(binding, &params).await.err()
    } else {
        f.call(binding, method, params).await.err()
    };
    assert_eq!(
        f.host.history_reads.load(Ordering::SeqCst),
        history,
        "a refused session operation observed host history: {method}"
    );
    assert_eq!(
        writes(f),
        before,
        "a refused session operation wrote: {method}"
    );
    assert_eq!(
        error
            .expect("a forbidden session operation was accepted")
            .code,
        errors::SCOPE_OWNER_MISMATCH,
        "{method}"
    );
}

async fn refused_reads(f: &Fixture, binding: &Binding, run_id: &Value) {
    for (method, params) in [
        ("session.read", json!({})),
        ("session.head", json!({})),
        ("session.resolve", json!({"tag": "§1§"})),
        ("session.subscribe", json!({"from": "start"})),
        ("run.status", json!({"run_id": run_id})),
        ("run.result", json!({"run_id": run_id})),
        ("run.tool_calls", json!({"run_id": run_id})),
        ("send.status", json!({"send_id": "first"})),
    ] {
        refused_without_effects(f, binding, method, params).await;
    }
}

#[tokio::test]
async fn stranger_session_reads_are_refused_before_observation() {
    let h = compaction_tests::hosted();
    let reply = h.admit().await;
    for harness in ["opencode", "runner"] {
        let mut binding = provider(harness);
        binding.principal = Some(principal("aft"));
        refused_reads(&h.f, &binding, &reply["run_id"]).await;
    }
}

#[tokio::test]
async fn a_refused_stranger_read_names_no_principal() {
    let h = compaction_tests::hosted();
    let reply = h.admit().await;
    // The owner's module id, as its principal would name it.
    let owner = "prefrontal-core";
    let stranger = stranger();
    for (method, params) in [
        ("session.read", json!({})),
        ("session.history", json!({})),
        ("session.head", json!({})),
        ("session.resolve", json!({"tag": "§1§"})),
        (
            "session.media_read",
            json!({"sha256": "a".repeat(64), "offset": 0, "length": 1}),
        ),
        ("run.status", json!({"run_id": reply["run_id"]})),
        ("run.result", json!({"run_id": reply["run_id"]})),
        ("run.tool_calls", json!({"run_id": reply["run_id"]})),
        ("send.status", json!({"send_id": "first"})),
    ] {
        let error = h.f.call(&stranger, method, params).await.unwrap_err();
        assert_eq!(error.code, errors::SCOPE_OWNER_MISMATCH, "{method}");
        assert_eq!(
            error.message, "only the session's owner may do this",
            "{method}"
        );
        assert_eq!(error.detail, None, "{method} named a principal");
        let wire = format!("{} {}", error.message, json!(error.detail));
        assert!(!wire.contains(owner), "{method} leaked the owner: {wire}");
    }
    let error =
        h.f.runner
            .subscribe(&stranger, &json!({"from": "start"}))
            .await
            .err()
            .unwrap();
    assert_eq!(error.code, errors::SCOPE_OWNER_MISMATCH);
    assert_eq!(error.detail, None);
}

#[tokio::test]
async fn direct_and_unattested_session_reads_are_refused_before_observation() {
    let h = compaction_tests::hosted();
    let reply = h.admit().await;
    for principal in [Some(Principal::Direct), None] {
        for harness in ["opencode", "runner"] {
            let mut binding = provider(harness);
            binding.principal = principal.clone();
            refused_reads(&h.f, &binding, &reply["run_id"]).await;
        }
    }
}

#[tokio::test]
async fn undeclared_provider_session_reads_are_refused_before_observation() {
    let h = compaction_tests::hosted();
    let reply = h.admit().await;
    for harness in ["opencode", "runner"] {
        for versions in [
            None,
            Some(BTreeMap::from([("llm-runner".into(), "v2".into())])),
        ] {
            let mut binding = provider(harness);
            binding.role_versions = versions;
            refused_reads(&h.f, &binding, &reply["run_id"]).await;
        }
    }
}

#[tokio::test]
async fn another_sessions_provider_reads_are_refused_before_observation() {
    let h = compaction_tests::hosted();
    h.admit().await;
    // Magic Context is the first session's provider, never the second's.
    h.freeze_provider();
    let mut second_owner = owner();
    second_owner.identity = BindIdentity::new("opencode", "s2");
    second_owner.set_folder("/tmp/project");
    let mut params = send("another session", "first");
    params["plan"] = compaction_tests::plan();
    let reply =
        h.f.call(&second_owner, "session.send", params)
            .await
            .unwrap();
    for harness in ["opencode", "runner"] {
        let mut binding = provider(harness);
        binding.identity = BindIdentity::new(harness, "s2");
        binding.set_folder("/tmp/project");
        refused_reads(&h.f, &binding, &reply["run_id"]).await;
    }
}

async fn provider_reads_only(harness: &str) {
    let h = compaction_tests::hosted();
    let reply = h.admit().await;
    h.freeze_provider();
    let binding = provider(harness);
    h.f.observe(&h.session_ref()).await;
    let page =
        h.f.call(&binding, "session.read", json!({"from_ordinal": 0}))
            .await
            .expect("the recorded provider must read through either bind harness");
    assert_eq!(page["messages"].as_array().unwrap().len(), 2);
    let head = h.f.call(&binding, "session.head", json!({})).await.unwrap();
    assert_eq!(head["history_version"], page["history_version"]);
    assert_eq!(head["incarnation"], page["incarnation"]);
    // The provider expands ranges below the cut through the host's own history.
    h.f.call(&binding, "session.history", json!({"limit": 1}))
        .await
        .expect("the recorded provider must read the host's history");
    for (method, params) in [
        ("session.send", send("forbidden", "provider-send")),
        ("session.baseline", json!({})),
        ("session.retract", json!({"submission_id": "first"})),
        ("run.cancel", json!({"run_id": reply["run_id"]})),
        ("session.subscribe", json!({})),
        ("run.status", json!({"run_id": reply["run_id"]})),
        ("run.result", json!({"run_id": reply["run_id"]})),
        ("run.tool_calls", json!({"run_id": reply["run_id"]})),
        ("send.status", json!({"send_id": "first"})),
    ] {
        refused_without_effects(&h.f, &binding, method, params).await;
    }
}

#[tokio::test]
async fn opencode_bound_provider_reads_only_its_recorded_session() {
    provider_reads_only("opencode").await;
}

#[tokio::test]
async fn runner_bound_provider_reads_only_its_recorded_session() {
    provider_reads_only("runner").await;
}

#[tokio::test]
async fn absent_sessions_keep_empty_answers_only_for_attested_callers() {
    let f = fixture();
    for binding in [
        owner(),
        stranger(),
        provider("opencode"),
        provider("runner"),
    ] {
        let page = f.call(&binding, "session.read", json!({})).await.unwrap();
        assert_eq!(page["messages"], json!([]));
        assert!(page.get("history_version").is_some());
        let head = f.call(&binding, "session.head", json!({})).await.unwrap();
        assert!(head.get("first_ordinal").is_none());
        assert!(head.get("incarnation").is_some());
    }
    for principal in [None, Some(Principal::Direct)] {
        let mut binding = owner();
        binding.principal = principal;
        refused_reads(&f, &binding, &json!("absent")).await;
        f.call(&binding, "role.describe", json!({})).await.unwrap();
    }
    assert_eq!(f.sessions_written(), 0);
    assert_eq!(f.host.history_reads.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn owners_keep_every_served_session_operation() {
    let h = compaction_tests::hosted();
    let mut first = send("hello there", "first");
    first["plan"] = compaction_tests::plan();
    let reply = h.f.call(&owner(), "session.send", first).await.unwrap();
    h.f.host
        .answer(&h.f.host.only(), "general kenobi", Some("call_1"));
    // The scope's owner started the session, so it alone is its owner.
    for module in ["prefrontal-core"] {
        let mut binding = binding_as(module);
        binding.stamp = None;
        for (method, params) in [
            ("session.read", json!({})),
            ("session.head", json!({})),
            ("session.baseline", json!({})),
            ("send.status", json!({"send_id": "first"})),
            ("run.status", json!({"run_id": reply["run_id"]})),
            ("run.result", json!({"run_id": reply["run_id"]})),
            ("run.tool_calls", json!({"run_id": reply["run_id"]})),
            ("session.retract", json!({"submission_id": "not-pending"})),
            ("run.cancel", json!({"run_id": reply["run_id"]})),
        ] {
            h.f.call(&binding, method, params)
                .await
                .unwrap_or_else(|error| panic!("owner refused on {method}: {error:?}"));
        }
        assert!(h
            .f
            .runner
            .subscribe(&binding, &json!({"from": "start"}))
            .await
            .is_ok());
        let mut alias = binding.clone();
        alias.identity = BindIdentity::new("runner", "s1");
        alias.set_folder("/tmp/project");
        h.f.call(&alias, "session.read", json!({})).await.unwrap();
        let next =
            h.f.call(&binding, "session.send", send("next", module))
                .await
                .unwrap();
        let queued =
            h.f.call(
                &binding,
                "session.send",
                send("queued", &format!("{module}-queued")),
            )
            .await
            .unwrap();
        assert_eq!(
            h.f.call(
                &binding,
                "session.retract",
                json!({"submission_id": queued["submission_id"]})
            )
            .await
            .unwrap(),
            "retracted"
        );
        assert_eq!(
            h.f.call(&binding, "run.cancel", json!({"run_id": next["run_id"]}))
                .await
                .unwrap(),
            "ack"
        );
    }
    assert_eq!(
        h.f.runner.erase(&owner()).await.unwrap(),
        json!({"ok": true})
    );
}

#[tokio::test]
async fn a_provider_that_is_also_a_plan_sender_keeps_only_its_delivery_grants() {
    use cortexkit_role_llm_runner::delivery_order::{template_digest, Template};
    let h = compaction_tests::hosted();
    let template = json!({
        "id": "reminder", "text": "{n} reminders",
        "slots": {"n": {"type": "integer", "min": 1, "max": 9}}
    });
    let typed: Template = serde_json::from_value(template.clone()).unwrap();
    let mut first = send("owner prompt", "owner-only");
    first["plan"] = compaction_tests::plan();
    first["plan"]["senders"] = json!([{
        "module": "magic-context", "idle_start": true, "templates": [template]
    }]);
    let owner_reply = h.f.call(&owner(), "session.send", first).await.unwrap();
    let binding = binding_as("magic-context");
    let params = json!({
        "send_id": "reminder", "delivery": ["turn_system", "steer"],
        "template": {"id": "reminder", "digest": template_digest(&typed), "slots": {"n": 3}}
    });
    let pending =
        h.f.call(&binding, "session.send", params.clone())
            .await
            .unwrap();
    assert_eq!(pending["state"], "pending");
    assert_eq!(
        h.f.call(&binding, "send.status", json!({"send_id": "reminder"}))
            .await
            .unwrap(),
        pending
    );
    h.f.confirm_step().await;
    let delivered = h.f.call(&binding, "session.send", params).await.unwrap();
    assert_eq!(delivered["delivered"]["as"], "step");
    let page = h.read().await;
    assert_eq!(
        page["messages"][1]["message"]["parts"][0]["text"],
        "3 reminders"
    );
    let before = writes(&h.f);
    let history = h.f.host.history_reads.load(Ordering::SeqCst);
    assert_eq!(
        h.f.call(&binding, "send.status", json!({"send_id": "owner-only"}))
            .await
            .unwrap_err()
            .code,
        errors::UNKNOWN_SEND
    );
    assert_eq!(writes(&h.f), before);
    assert_eq!(h.f.host.history_reads.load(Ordering::SeqCst), history);
    for (method, params) in [
        ("session.retract", json!({"submission_id": "owner-only"})),
        ("run.cancel", json!({"run_id": owner_reply["run_id"]})),
        ("session.baseline", json!({})),
    ] {
        refused_without_effects(&h.f, &binding, method, params).await;
    }
    // The role declaration is still required for this sender's separate provider grant.
    // (Recorded only now: this build ends every run of a session with a provider.)
    h.freeze_provider();
    refused_without_effects(&h.f, &binding, "session.read", json!({})).await;
    h.f.call(&provider("opencode"), "session.read", json!({}))
        .await
        .unwrap();
}

/// A `part_tag` slot renders the number a part shows the model. This build renders no
/// tags, so every such slot is refused `template_part_gone` naming the slot, a real part
/// included, without changing the transcript or reading the host's history.
#[tokio::test]
async fn a_template_part_tag_is_gone_while_no_part_is_numbered() {
    use cortexkit_role_llm_runner::delivery_order::{template_digest, Template};
    let h = compaction_tests::hosted();
    let template = json!({
        "id": "drop_hint", "text": "Consider dropping {part}.",
        "slots": {"part": {"type": "part_tag"}}
    });
    let typed: Template = serde_json::from_value(template.clone()).unwrap();
    let mut first = send("owner prompt", "owner-first");
    first["plan"] = compaction_tests::plan();
    first["plan"]["senders"] = json!([{"module": "magic-context", "templates": [template]}]);
    h.f.call(&owner(), "session.send", first).await.unwrap();
    h.f.host
        .answer(&h.f.host.only(), "general kenobi", Some("call_1"));
    let before = h.read().await;
    let shown_mid = before["messages"][0]["mid"].clone();
    let binding = binding_as("magic-context");
    let history = h.f.host.history_reads.load(Ordering::SeqCst);
    for (send_id, mid) in [("gone", json!("msg_no_such_message")), ("real", shown_mid)] {
        let error =
            h.f.call(
                &binding,
                "session.send",
                json!({
                    "send_id": send_id, "delivery": ["turn_system", "steer"],
                    "template": {"id": "drop_hint", "digest": template_digest(&typed),
                        "slots": {"part": {"mid": mid, "part": "0"}}}
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.code,
            errors::TEMPLATE_PART_GONE,
            "{send_id}: {error:?}"
        );
        assert_eq!(error.detail, Some(json!({"slot": "part"})));
    }
    assert_eq!(
        h.read().await,
        before,
        "a refused template send changed the transcript"
    );
    assert_eq!(
        h.f.host.history_reads.load(Ordering::SeqCst),
        history,
        "resolving a part_tag slot read the host's history"
    );
}

#[tokio::test]
async fn a_plan_named_sender_reads_the_head_and_no_history() {
    let f = fixture();
    let mut first = send("owner prompt", "first");
    first["plan"] = worker_plan();
    first["plan"]["senders"] = json!([{"module": "magic-context"}]);
    let reply = f.call(&owner(), "session.send", first).await.unwrap();
    let sender = binding_as("magic-context");
    let mut head = f.call(&sender, "session.head", json!({})).await.unwrap();
    assert!(head["incarnation"].is_string(), "{head}");
    // Each caller is told its own grant: the plan's for the named sender.
    assert_eq!(
        head["sender"],
        json!({"modes": ["tool_result", "steer"], "interrupt": false})
    );
    let mut owners = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(owners["sender"]["owner"], true, "{owners}");
    head.as_object_mut().unwrap().remove("sender");
    owners.as_object_mut().unwrap().remove("sender");
    assert_eq!(head, owners);
    for (method, params) in [
        ("session.read", json!({})),
        ("session.subscribe", json!({"from": "start"})),
        ("run.status", json!({"run_id": reply["run_id"]})),
        ("run.result", json!({"run_id": reply["run_id"]})),
        ("run.tool_calls", json!({"run_id": reply["run_id"]})),
        (
            "session.media_read",
            json!({"sha256": "0".repeat(64), "offset": 0, "length": 0}),
        ),
        ("session.baseline", json!({})),
    ] {
        refused_without_effects(&f, &sender, method, params).await;
    }
    // A module the plan does not name gets no head either.
    refused_without_effects(&f, &binding_as("aft"), "session.head", json!({})).await;
}

/// A session's recovery may be waiting on its compaction provider's Setup, and that
/// provider may read the session before it answers. Its reads are served at once;
/// waiting for the same recovery would leave both waiting until each timed out. Every
/// other caller's operation still waits.
#[tokio::test]
async fn the_compaction_provider_reads_a_session_whose_recovery_is_pending() {
    let h = compaction_tests::hosted();
    let carrier = owner();
    let mut first = send("owner prompt", "first");
    first["plan"] = compaction_tests::plan();
    h.f.call(&carrier, "session.send", first).await.unwrap();
    h.freeze_provider();
    h.f.runner
        .mark_recovery_pending(&carrier.session_ref().unwrap());
    let body = json!({"method": "session.head", "params": {}}).to_string();
    let deadline = || tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    h.f.runner
        .dispatch_with_deadline(&provider("opencode"), body.as_bytes(), deadline())
        .await
        .expect("the provider's read waited for the session's recovery");
    let refusal =
        h.f.runner
            .dispatch_with_deadline(&carrier, body.as_bytes(), deadline())
            .await
            .unwrap_err();
    assert_eq!(refusal.code, "transient");
}

#[tokio::test]
async fn admission_projects_only_owner_senders_and_provider_from_stored_records() {
    let h = compaction_tests::hosted();
    let carrier = owner();
    let mut first = send("owner prompt", "first");
    first["plan"] = compaction_tests::plan();
    first["plan"]["senders"] = json!([{"module": "aft", "idle_start": true}]);
    h.f.call(&carrier, "session.send", first).await.unwrap();
    h.freeze_provider();
    let session_ref = carrier.session_ref().unwrap();
    // Admission must not decode unrelated typed metadata, even after bodies move out.
    let stored: String = h.f.store.with_conn(|conn| {
        conn.execute(
            "UPDATE harness_runner_session SET record=json_set(record, '$.launches', json('{}')) WHERE session_ref=?1",
            [&session_ref],
        )?;
        conn.query_row("SELECT record FROM harness_runner_session WHERE session_ref=?1", [&session_ref], |row| row.get(0))
    }).unwrap();
    assert!(serde_json::from_str::<SessionRecord>(&stored).is_err());
    let before = writes(&h.f);
    let history = h.f.host.history_reads.load(Ordering::SeqCst);
    let admission =
        h.f.runner
            .store
            .snapshot(&session_ref, |tx| tx.admission())
            .expect("admission must not decode history")
            .unwrap();
    assert_eq!(admission.owner.principal, principal("prefrontal-core"));
    assert_eq!(
        admission.owner.scope_owner,
        Some(principal("prefrontal-core"))
    );
    assert_eq!(admission.senders.len(), 1);
    assert_eq!(admission.senders[0].module, "aft");
    assert!(admission.senders[0].idle_start);
    assert_eq!(admission.provider.as_deref(), Some("magic-context"));
    for binding in [&carrier, &owner()] {
        h.f.runner
            .admit_session(binding, "session.baseline")
            .unwrap();
    }
    let provider = provider("opencode");
    h.f.runner.admit_session(&provider, "session.read").unwrap();
    let sender = binding_as("aft");
    for method in ["session.send", "send.status"] {
        h.f.runner.admit_session(&sender, method).unwrap();
    }
    for (binding, method) in [
        (&provider, "session.send"),
        (&sender, "session.read"),
        (&sender, "run.cancel"),
    ] {
        assert_eq!(
            h.f.runner.admit_session(binding, method).unwrap_err().code,
            errors::SCOPE_OWNER_MISMATCH
        );
    }
    assert_eq!(writes(&h.f), before);
    assert_eq!(h.f.host.history_reads.load(Ordering::SeqCst), history);

    h.f.store.with_conn(|conn| conn.execute(
        "UPDATE harness_runner_session SET record=json_remove(record, '$.senders', '$.compaction') WHERE session_ref=?1",
        [&session_ref],
    )).unwrap();
    let admission =
        h.f.runner
            .store
            .snapshot(&session_ref, |tx| tx.admission())
            .unwrap()
            .unwrap();
    assert_eq!(admission.owner.principal, principal("prefrontal-core"));
    assert!(admission.senders.is_empty());
    assert!(admission.provider.is_none());
    assert_eq!(
        h.f.runner
            .admit_session(&provider, "session.read")
            .unwrap_err()
            .code,
        errors::SCOPE_OWNER_MISMATCH
    );
    assert_eq!(
        h.f.runner
            .admit_session(&sender, "send.status")
            .unwrap_err()
            .code,
        errors::SCOPE_OWNER_MISMATCH
    );
    assert!(h
        .f
        .runner
        .store
        .snapshot("missing", |tx| tx.admission())
        .unwrap()
        .is_none());
}

/// Every llm-runner role reply leaves the module as exactly `{"result": <answer>}`.
/// Each answer here is a real one from the runner, framed by the one function the
/// wire loop uses for every role RESPONSE, so a bare or doubled envelope on any of
/// these operations fails by name.
#[tokio::test]
async fn role_replies_leave_the_module_wrapped_in_one_result_member() {
    let h = compaction_tests::hosted();
    let owner = owner();
    let answer = |method: &'static str, params: Value| {
        let body = json!({"method": method, "params": params}).to_string();
        let runner = h.f.runner.clone();
        let owner = owner.clone();
        async move {
            let text = runner
                .dispatch(&owner, body.as_bytes())
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
            (method, text)
        }
    };
    let mut first = send("hello there", "first");
    first["plan"] = compaction_tests::plan();
    let sent = answer("session.send", first).await;
    let run_id = serde_json::from_str::<Value>(&sent.1).unwrap()["run_id"].clone();
    h.f.host
        .answer(&h.f.host.only(), "general kenobi", Some("call_1"));
    let answers = vec![
        sent,
        answer("role.describe", json!({})).await,
        answer("session.read", json!({})).await,
        answer("session.head", json!({})).await,
        answer("run.status", json!({"run_id": run_id})).await,
    ];
    let request = subc_protocol::Frame::build(
        subc_protocol::FrameType::Request,
        subc_protocol::Flags::new(false, subc_protocol::Priority::Passive, false),
        7,
        1,
        99,
        b"{}".to_vec(),
    )
    .unwrap();
    for (method, text) in answers {
        let frame = crate::wire::runner_reply(&request, &text).unwrap();
        assert_eq!(
            frame.header.ty,
            subc_protocol::FrameType::Response,
            "{method}"
        );
        // The contract's reader refuses a bare answer or extra top-level members.
        let answer: Value = cortexkit_role_llm_runner::wire::read_reply(&frame.body)
            .unwrap_or_else(|e| panic!("{method} is not wrapped once: {e}"));
        assert_eq!(
            answer,
            serde_json::from_str::<Value>(&text).unwrap(),
            "{method}"
        );
    }
}

#[tokio::test]
async fn malformed_output_refs_refuse_plans_before_writes() {
    let f = fixture();
    assert!(GROUPS.contains(&cortexkit_role_llm_runner::capabilities::OUTPUT_REFS));
    let before = writes(&f);
    for method in ["session.send", "session.refresh", "session.adopt"] {
        for value in [json!(null), json!("true"), json!(1)] {
            use cortexkit_role_llm_runner::output_refs::{
                PLAN_FIELD, STEP_TRANSFORM_PLAN_FIELD, SYSTEM_TEXT_PLAN_FIELD,
            };
            for (list, field) in [
                ("tool_items", PLAN_FIELD),
                ("system_text_items", SYSTEM_TEXT_PLAN_FIELD),
                ("step_transform_items", STEP_TRANSFORM_PLAN_FIELD),
            ] {
                let refusal = f.call(&owner(), method, json!({"prompt":"not sent","send_id":"no-output-refs","plan":{(list):[{"output_refs":value}]}})).await.unwrap_err();
                assert_eq!(refusal.code, errors::INVALID_PARAMS);
                assert_eq!(refusal.detail.unwrap()["field"], field, "{list}");
                assert_eq!(writes(&f), before);
                assert_eq!(f.host.history_reads.load(Ordering::SeqCst), 0);
            }
        }
    }
    for method in ["session.output_refs", "session.output_ref_read"] {
        assert!(OPS.contains(&method));
        assert!(serves(method, Some(&json!({}))));
        let refusal = f.call(&owner(), method, json!({})).await.unwrap_err();
        assert_eq!(refusal.code, "unknown_ref");
        assert_eq!(writes(&f), before);
    }
}

/// A plan whose system-text item names no preset, for a provider whose manifest doesn't
/// declare `system-text-default/v1`, is refused by `session.send` as
/// `system_text_preset_required` with the provider module in `detail.provider`, before any
/// provider is fetched (llm-runner `CONTRACT.md` §10.1).
#[tokio::test]
async fn preset_less_system_text_from_an_undeclared_provider_is_refused() {
    let f = fixture();
    let mut plan = worker_plan();
    plan["system_text_items"][0]
        .as_object_mut()
        .unwrap()
        .remove("preset");
    let params = json!({
        "prompt": "admit preset-less system text",
        "send_id": "preset-less",
        "model": {"provider": "anthropic", "model": "claude-opus-5"},
        "plan": plan,
    });
    let before = writes(&f);
    let refusal = f
        .call(&owner(), "session.send", params)
        .await
        .expect_err("a preset-less system-text item was admitted");
    assert_eq!(refusal.code, errors::SYSTEM_TEXT_PRESET_REQUIRED);
    let detail: errors::SystemTextPresetRequiredDetail = serde_json::from_value(
        refusal
            .detail
            .clone()
            .unwrap_or_else(|| panic!("refused without the provider detail")),
    )
    .unwrap();
    assert_eq!(detail.provider, "prefrontal-core");
    // The refusal is terminal, and nothing the admission would write exists: no session
    // record, send, run or event, no host launch and no provider fetch.
    assert!(!errors::is_retryable(&refusal.code));
    assert_eq!(writes(&f), before, "the refused send wrote");
    assert_eq!(f.sessions_written(), 0, "the refused send wrote a session");
    assert!(f.host.launches.lock().unwrap().is_empty(), "it launched");
    assert!(
        f.provider.requests.lock().unwrap().is_empty(),
        "it fetched a plan item"
    );
}

/// With `system_text_default` declared, a preset-less system-text item from a provider whose
/// manifest declares `system-text-default/v1` is admitted, and its fetch names no preset:
/// the provider answers with its default text, and the runner never invents a preset.
#[tokio::test]
async fn preset_less_system_text_from_a_declared_provider_is_forwarded_without_preset() {
    let f = fixture();
    f.provider
        .system_text_default
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    let mut plan = worker_plan();
    plan["system_text_items"][0]
        .as_object_mut()
        .unwrap()
        .remove("preset");
    let params = json!({
        "prompt": "admit preset-less system text",
        "send_id": "preset-less-declared",
        "model": {"provider": "anthropic", "model": "claude-opus-5"},
        "plan": plan,
    });
    f.call(&owner(), "session.send", params)
        .await
        .expect("a declared provider's preset-less system text was refused");
    let requests = f.provider.requests.lock().unwrap().clone();
    let text = requests
        .iter()
        .filter(|(module, _)| module == "prefrontal-core")
        .find_map(|(_, request)| request["arguments"].get("system_text").cloned())
        .expect("the system-text item was fetched");
    assert!(
        text.get("preset").is_none(),
        "a preset was invented: {text}"
    );
}

/// A copy of a real store from before llm-runner 0.8 starts the way the module starts
/// (store, ledger, runner, compaction, restore check), and the switch to 0.8 then
/// retires every session it listed. `THALAMUS_STORE_COPY` names a folder holding the
/// copy (`store.db`, with its `removals` journal and `store.high-water` when present);
/// it's copied to a scratch folder first, so the original is never written.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real store copy in THALAMUS_STORE_COPY"]
async fn a_store_from_before_0_8_starts_and_retires_its_sessions() {
    let source = std::path::PathBuf::from(
        std::env::var_os("THALAMUS_STORE_COPY").expect("set THALAMUS_STORE_COPY"),
    );
    let root = crate::tests::scratch::scratch("store-copy-start");
    let copy = |from: &std::path::Path, to: &std::path::Path| {
        let status = std::process::Command::new("cp")
            .arg("-R")
            .arg(from)
            .arg(to)
            .status()
            .unwrap();
        assert!(status.success(), "copying {from:?}");
    };
    for name in [
        "store.db",
        "store.db-wal",
        "store.db-shm",
        "store.high-water",
        "removals",
    ] {
        let from = source.join(name);
        if from.exists() {
            copy(&from, &root.join(name));
        }
    }
    // Opened as the daemon hands the module its store: its storage namespace is the
    // account's `default`, which the store recorded as its owner.
    let ack = subc_protocol::ModuleHelloAckBody {
        negotiated_ver: 2,
        subc_ops: vec![],
        subc_capabilities: vec![],
        machine_id: None,
        storage: Some(
            serde_json::to_value(cortexkit_store_types::StorageDescriptor {
                module_id: crate::MODULE_ID.into(),
                storage_namespace: "default".into(),
                isolation: cortexkit_store_types::Isolation::Module,
                backend: cortexkit_store_types::StorageBackend::Sqlite {
                    path: root.join("store.db").display().to_string(),
                },
            })
            .unwrap(),
        ),
    };
    let (store, ledger, _) = crate::wire::open_ledger(&ack).expect("the module opens this store");
    let high_water = ledger.lock().unwrap().high_water().unwrap();
    let (runner, _events, _opencode2) = crate::wire::open_runner(
        &store,
        &ledger,
        &root,
        high_water,
        &Arc::new(crate::health::Health::default()),
        &root.join("subc.json"),
        None,
    )
    .expect("the module's start opens this store");
    let listed = store
        .with_read(|conn| {
            conn.query_row("SELECT count(*) FROM harness_runner_pre_0_8", [], |row| {
                row.get::<_, i64>(0)
            })
        })
        .unwrap();
    runner.background_recovery().await;
    let left = store
        .with_read(|conn| {
            conn.query_row("SELECT count(*) FROM harness_runner_pre_0_8", [], |row| {
                row.get::<_, i64>(0)
            })
        })
        .unwrap();
    eprintln!("sessions listed before 0.8: {listed}, left after the switch: {left}");
    assert_eq!(left, 0, "the switch to 0.8 left sessions unretired");
}
