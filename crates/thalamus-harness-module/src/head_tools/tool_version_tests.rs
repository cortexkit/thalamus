use super::*;
use crate::pi_head::open::tests::{call_as, head_binding, head_plan};
use cortexkit_role_tool_provider::catalog::{schema_digest, ToolVersion};

fn version(provider: &FakeProvider, tool: &str, major: u64, minor: u64) {
    provider.tool_versions.lock().unwrap().insert(
        ("aft".into(), tool.into()),
        ToolVersion::new(major, minor, 0),
    );
}

fn bash_schema(provider: &FakeProvider, option: &str) -> Value {
    let schema = json!({"type": "object", "required": ["command"], "additionalProperties": false,
        "properties": {"command": {"type": "string"}, (option): {"type": "boolean"}}});
    provider
        .tool_schemas
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), schema.clone());
    schema
}

fn definition<'a>(surface: &'a Value, tool: &str) -> &'a Value {
    surface["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|definition| definition["name"] == tool)
        .unwrap()
}

fn assert_pin(hosted: &Hosted, key: &str, pin: &str) {
    let requests = hosted.provider.requests.lock().unwrap();
    let mut calls = requests
        .iter()
        .filter(|(_, request)| request["call_key"] == key);
    assert_eq!(
        calls.next().expect("the provider received the call").1["schema_pin"],
        pin
    );
    assert!(
        calls.next().is_none(),
        "the call reached the provider twice"
    );
    let record = hosted.record(key).expect("the call was recorded");
    assert_eq!(record.schema_pin, pin);
    assert_eq!(record.state, CallState::Done);
}

#[tokio::test]
async fn a_mixed_catalog_chooses_the_pin_per_tool_and_keeps_legacy_pins() {
    let hosted = hosted_with_catalog(
        |provider| Arc::new(Slow(provider)),
        |provider| {
            version(provider, "bash", 2, 3);
            version(provider, "edit", 5, 1);
        },
    )
    .await;
    for (module, name, major) in [
        ("aft", "bash", Some(2)),
        ("aft", "edit", Some(5)),
        ("aft", "read", None),
        ("prefrontal-core", "knowhow", None),
    ] {
        hosted.provider.tool_replies.lock().unwrap().insert(
            (module.into(), name.into()),
            json!({"content": [{"type": "text", "text": "RAN"}]}),
        );
        let key = format!("mixed/{name}");
        let result = hosted
            .execute(json!({"call_id": name, "call_key": key, "tool": name, "args": {}}))
            .await
            .unwrap();
        assert_eq!(result["result"]["outcome"], "completed", "{result}");
        let pin = match major {
            Some(major) => {
                let digest = definition(&hosted.surface, name)["schema_digest"]
                    .as_str()
                    .unwrap();
                format!("tp2:{name}:{digest}:{major}")
            }
            None => format!("tp1:{name}:{}:1", "a".repeat(64)),
        };
        assert_pin(&hosted, &key, &pin);
    }
}

async fn versioned_bash() -> Hosted {
    let hosted = hosted_with_catalog(
        |provider| Arc::new(Slow(provider)),
        |provider| {
            version(provider, "bash", 2, 3);
            bash_schema(provider, "offered_option");
        },
    )
    .await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "RAN"}]}));
    hosted
}

fn offered_bash_digest(hosted: &Hosted) -> &str {
    let tool = definition(&hosted.surface, "bash");
    assert_eq!(tool["version"], "2.3.0");
    assert!(tool["input_schema"]["properties"]
        .get("offered_option")
        .is_some());
    tool["schema_digest"].as_str().unwrap()
}

#[tokio::test]
async fn the_first_dispatch_uses_the_offered_pin_after_an_upgrade_or_rollback() {
    for live_minor in [4, 2] {
        let hosted = versioned_bash().await;
        let offered = offered_bash_digest(&hosted);
        // The next call opens a cold lane. The provider serves a different schema, but
        // the call supplies only the required command, which both schemas accept.
        version(&hosted.provider, "bash", 2, live_minor);
        let live = schema_digest(&bash_schema(&hosted.provider, "live_option")).unwrap();
        assert_ne!(offered, live);
        let reply = hosted
            .execute(bash("drift", json!({"command": "true"})))
            .await
            .unwrap();
        assert_eq!(reply["result"]["outcome"], "completed", "{reply}");
        assert_pin(&hosted, "msg_1/drift", &format!("tp2:bash:{offered}:2"));
    }
}

#[tokio::test]
async fn the_pin_changes_when_the_host_confirms_the_new_surface() {
    let hosted = versioned_bash().await;
    let plan = head_plan(false, false, false);
    let mut binding = head_binding(SESSION, "prefrontal-core");
    binding.stamp.as_mut().unwrap().scope_ref = "head-tools-test".into();
    call_as(
        &hosted.runner,
        &binding,
        "session.adopt",
        json!({"send_id": "adopt", "plan": plan}),
    )
    .await
    .unwrap();

    version(&hosted.provider, "bash", 2, 4);
    let live = schema_digest(&bash_schema(&hosted.provider, "live_option")).unwrap();
    let offered = offered_bash_digest(&hosted);
    assert_ne!(offered, live);
    call_as(
        &hosted.runner,
        &binding,
        "session.refresh",
        json!({"generation": 1, "policy": "immediately", "plan": plan}),
    )
    .await
    .unwrap();
    let install = hosted
        .runner
        .run_start_surface(&hosted.reference)
        .await
        .unwrap();
    assert_eq!(install["install"], true, "{install}");
    assert_eq!(definition(&install, "bash")["schema_digest"], live);
    let still_offered = hosted
        .runner
        .surface_in_effect(&hosted.reference)
        .await
        .unwrap();
    assert_eq!(definition(&still_offered, "bash")["schema_digest"], offered);
    hosted
        .execute(bash("before", json!({"command": "true"})))
        .await
        .unwrap();
    assert_pin(&hosted, "msg_1/before", &format!("tp2:bash:{offered}:2"));

    let applied = hosted
        .runner
        .confirm_surface(&hosted.reference, 1, true, "")
        .await
        .unwrap();
    assert_eq!(definition(&applied, "bash")["schema_digest"], live);
    hosted
        .execute(bash("after", json!({"command": "true"})))
        .await
        .unwrap();
    assert_pin(&hosted, "msg_1/after", &format!("tp2:bash:{live}:2"));
    assert_pin(&hosted, "msg_1/before", &format!("tp2:bash:{offered}:2"));
}

#[test]
fn a_major_refusal_is_done_and_never_resent_after_the_store_reopens() {
    let call = bash("incompatible", json!({"command": "true"}));
    let (dir, provider, reference, first) = {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let hosted = versioned_bash().await;
            // Recovery is allowed to resend lost pure calls, but not a recorded refusal.
            hosted.bash_is(ExecutionMode::Pure);
            let offered = offered_bash_digest(&hosted);
            let expected = format!("tp2:bash:{offered}:2");
            version(&hosted.provider, "bash", 3, 0);
            let digest =
                schema_digest(&bash_schema(&hosted.provider, "major_three_option")).unwrap();
            let current = format!("tp2:bash:{digest}:3");
            let first = hosted.execute(call.clone()).await.unwrap();
            assert_eq!(first["result"]["outcome"], "provider_error", "{first}");
            assert_eq!(first["result"]["code"], "tool_major_changed", "{first}");
            assert_eq!(
                first["result"]["detail"],
                json!({"tool": "bash", "expected": expected, "current": current})
            );
            let key = "msg_1/incompatible";
            assert_pin(&hosted, key, &expected);
            let record = hosted.record(key).unwrap();
            assert_eq!(record.execution_mode.as_deref(), Some("pure"));
            assert_eq!(record.outcome.as_ref(), first.get("result"));
            assert_eq!(hosted.execute(call.clone()).await.unwrap(), first);
            (hosted._dir, hosted.provider, hosted.reference, first)
        })
    };

    let path = dir.path().join("store.db");
    crate::tests::await_lease(&path, Duration::from_secs(30));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (store, ledger) = crate::tests::open(&path);
        let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
        let runner = Runner::pi_heads_with(
            store.clone(),
            crate::high_water::test_handle(&store),
            ledger.clone(),
            host.clone(),
            Some(Arc::new(ProviderHandle(provider.clone()))),
        )
        .unwrap();
        let transport = Arc::new(Transport::default());
        transport.set_ingest(runner.clone());
        let tools = HeadTools::new(runner.clone(), transport, ledger, Some(host));
        for op in [ToolOp::Wait, ToolOp::Execute] {
            let reply = tools
                .call(
                    tools.notice_target(&reference),
                    &reference,
                    SESSION,
                    op,
                    &call,
                )
                .await
                .unwrap();
            assert_eq!(reply, first);
        }
        let record = runner
            .tool_call_record(&reference, "msg_1/incompatible")
            .unwrap()
            .unwrap();
        assert_eq!(record.state, CallState::Done);
        assert_eq!(
            record.schema_pin,
            first["result"]["detail"]["expected"].as_str().unwrap()
        );
        assert_eq!(record.dispatches, 1);
        let requests = provider.requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|(_, request)| request["name"] == "bash")
                .count(),
            1
        );
    });
}
