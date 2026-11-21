use super::*;
use crate::pi_head::open::tests::{call_as, head_binding, head_plan};
use crate::runner::{
    store::{tool_call_records::ToolCallRecord, Store},
    Binding, RunRecord,
};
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

const REFUSED_KEY: &str = "msg_1/incompatible";
const RUN: &str = "test-run";

async fn bind_and_start_run(hosted: &Hosted) -> Binding {
    let mut binding = head_binding(SESSION, "prefrontal-core");
    binding.stamp.as_mut().unwrap().scope_ref = "head-tools-test".into();
    call_as(
        &hosted.runner,
        &binding,
        "session.adopt",
        json!({"send_id": "adopt", "plan": head_plan(false, false, false)}),
    )
    .await
    .unwrap();
    // The stand-in drives the tool hook, not Pi's process. Start the run at the point
    // where the user's prompt has already landed and the tool can be called.
    let session = hosted.runner.session(&hosted.reference).unwrap().unwrap();
    let run: RunRecord = serde_json::from_value(json!({
        "run_id": RUN, "lineage": session.lineage, "send_id": "prompt", "state": "active",
        "start_message": "msg_user", "started_at": crate::now().0,
    }))
    .unwrap();
    Store::open(hosted.store.clone())
        .unwrap()
        .write(&hosted.reference, |tx| {
            tx.put_run(RUN, &run)?;
            tx.event(json!({"event": "run_started", "run_id": RUN}));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        hosted.runner.active_run_id(&hosted.reference).as_deref(),
        Some(RUN)
    );
    binding
}

fn bump_bash(hosted: &Hosted) -> Value {
    let expected = format!("tp2:bash:{}:2", offered_bash_digest(hosted));
    version(&hosted.provider, "bash", 3, 0);
    let digest = schema_digest(&bash_schema(&hosted.provider, "major_three_option")).unwrap();
    let current = format!("tp2:bash:{digest}:3");
    json!({"tool": "bash", "expected": expected, "current": current})
}

fn refusal_is_done(hosted: &Hosted, reply: &Value, detail: &Value) {
    assert_eq!(reply["result"]["outcome"], "provider_error", "{reply}");
    assert_eq!(reply["result"]["code"], "tool_major_changed", "{reply}");
    assert_eq!(reply["result"]["detail"], *detail);
    assert_pin(hosted, REFUSED_KEY, detail["expected"].as_str().unwrap());
    let record = hosted.record(REFUSED_KEY).unwrap();
    assert_eq!(record.dispatches, 1);
    assert_eq!(record.outcome.as_ref(), reply.get("result"));
}

fn tool_changes(store: &cortexkit_store::SqliteStore) -> u64 {
    store
        .with_read(|conn| {
            conn.query_row(
                "SELECT count(*) FROM harness_runner_tool_change",
                [],
                |row| row.get(0),
            )
        })
        .unwrap()
}

fn expected_change(detail: &Value) -> Value {
    json!({"type": "tool_changed", "provider": "aft", "tool": "bash",
        "expected": detail["expected"], "current": detail["current"]})
}

fn changes(frames: Vec<Value>) -> Vec<Value> {
    frames
        .into_iter()
        .filter(|frame| frame["event"]["type"] == "tool_changed")
        .collect()
}

#[tokio::test]
async fn a_failed_tool_changed_insert_rolls_back_the_call_outcome() {
    let hosted = versioned_bash().await;
    bind_and_start_run(&hosted).await;
    hosted
        .runner
        .enable_tool_versions_for_test(crate::pi_head::HARNESS);
    let detail = bump_bash(&hosted);
    let record = ToolCallRecord {
        call_key: REFUSED_KEY.into(),
        tool_call_id: "incompatible".into(),
        incarnation: "test-instance".into(),
        provider: "aft".into(),
        tool: "bash".into(),
        schema_pin: detail["expected"].as_str().unwrap().into(),
        args_digest: "args".into(),
        args: None,
        execution_mode: None,
        scope: "{}".into(),
        deadline_at: crate::now().0 + 60_000,
        state: CallState::Dispatched,
        outcome: None,
        provider_key: REFUSED_KEY.into(),
        dispatches: 1,
        withdrawal: None,
    };
    assert!(hosted
        .runner
        .record_tool_call(&hosted.reference, &record)
        .unwrap());
    hosted
        .store
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER reject_tool_changed BEFORE INSERT ON harness_runner_tool_change \
         BEGIN SELECT RAISE(ABORT,'injected tool_changed failure'); END",
            )
        })
        .unwrap();
    let outcome =
        json!({"outcome": "provider_error", "code": "tool_major_changed", "detail": detail});
    let settle = || {
        hosted.runner.settle_tool_call(
            &hosted.reference,
            REFUSED_KEY,
            &record.incarnation,
            1,
            &outcome,
        )
    };
    let error = settle().expect_err("the event insert must belong to the outcome transaction");
    assert!(
        error.to_string().contains("injected tool_changed failure"),
        "{error}"
    );
    assert_eq!(hosted.record(REFUSED_KEY).unwrap(), record);
    assert_eq!(tool_changes(&hosted.store), 0);
    hosted
        .store
        .with_conn_fenced(|tx| tx.execute_batch("DROP TRIGGER reject_tool_changed"))
        .unwrap();
    assert!(settle().unwrap());
    assert!(!settle().unwrap());
    let settled = hosted.record(REFUSED_KEY).unwrap();
    assert_eq!(settled.state, CallState::Done);
    assert_eq!(settled.outcome, Some(outcome));
    assert_eq!(tool_changes(&hosted.store), 1);
}

#[tokio::test]
async fn a_major_refusal_wakes_a_live_subscriber_with_one_tool_changed() {
    let hosted = versioned_bash().await;
    let binding = bind_and_start_run(&hosted).await;
    hosted
        .runner
        .enable_tool_versions_for_test(crate::pi_head::HARNESS);
    let detail = bump_bash(&hosted);
    let mut live = hosted.runner.subscribe(&binding, &json!({})).await.unwrap();
    let receive = async {
        loop {
            let frames = changes(hosted.runner.next_events(&mut live).await.unwrap());
            if !frames.is_empty() {
                return frames;
            }
        }
    };
    let call = bash("incompatible", json!({"command": "true"}));
    let (frames, first) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(3), receive),
        hosted.execute(call.clone()),
    );
    let first = first.unwrap();
    refusal_is_done(&hosted, &first, &detail);
    let frames = frames.expect("a committed tool_changed must wake the live subscription");
    assert_eq!(frames.len(), 1, "{frames:?}");
    assert_eq!(frames[0]["kind"], "control");
    assert_eq!(frames[0]["event"], expected_change(&detail));
    assert!(frames[0]["cursor"].is_object());
    assert_eq!(hosted.execute(call).await.unwrap(), first);
    assert_eq!(hosted.runs("bash"), 1);
    assert_eq!(tool_changes(&hosted.store), 1);
    assert!(changes(hosted.runner.poll(&mut live).unwrap()).is_empty());
}

#[tokio::test]
async fn with_tool_versions_off_a_major_refusal_has_no_tool_changed() {
    let hosted = versioned_bash().await;
    let binding = bind_and_start_run(&hosted).await;
    for harness in [
        crate::pi_head::HARNESS,
        crate::opencode2::HARNESS,
        crate::claude_code::HARNESS,
    ] {
        assert!(!hosted.runner.tool_versions_on(harness));
    }
    let detail = bump_bash(&hosted);
    let mut live = hosted.runner.subscribe(&binding, &json!({})).await.unwrap();
    let cursor = live.after.as_ref().unwrap().to_head();
    let call = bash("incompatible", json!({"command": "true"}));
    let first = hosted.execute(call.clone()).await.unwrap();
    refusal_is_done(&hosted, &first, &detail);
    assert_eq!(hosted.execute(call).await.unwrap(), first);
    assert_eq!(hosted.runs("bash"), 1);
    assert_eq!(tool_changes(&hosted.store), 0);
    assert!(changes(hosted.runner.poll(&mut live).unwrap()).is_empty());
    let mut replay = hosted
        .runner
        .subscribe(&binding, &json!({"from": cursor}))
        .await
        .unwrap();
    assert!(changes(hosted.runner.poll(&mut replay).unwrap()).is_empty());
}

#[test]
fn a_major_refusal_is_done_and_never_resent_after_the_store_reopens() {
    let call = bash("incompatible", json!({"command": "true"}));
    let (dir, provider, reference, binding, cursor, first) = {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let hosted = versioned_bash().await;
            let binding = bind_and_start_run(&hosted).await;
            hosted
                .runner
                .enable_tool_versions_for_test(crate::pi_head::HARNESS);
            let cursor = hosted
                .runner
                .subscribe(&binding, &json!({}))
                .await
                .unwrap()
                .after
                .unwrap()
                .to_head();
            // Recovery is allowed to resend lost pure calls, but not a recorded refusal.
            hosted.bash_is(ExecutionMode::Pure);
            let detail = bump_bash(&hosted);
            let first = hosted.execute(call.clone()).await.unwrap();
            refusal_is_done(&hosted, &first, &detail);
            let record = hosted.record(REFUSED_KEY).unwrap();
            assert_eq!(record.execution_mode.as_deref(), Some("pure"));
            assert_eq!(hosted.execute(call.clone()).await.unwrap(), first);
            // Nobody polled a subscription before this module stopped.
            (
                hosted._dir,
                hosted.provider,
                hosted.reference,
                binding,
                cursor,
                first,
            )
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
        assert_eq!(runner.active_run_id(&reference).as_deref(), Some(RUN));
        tools.resume();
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
            .tool_call_record(&reference, REFUSED_KEY)
            .unwrap()
            .unwrap();
        assert_eq!(record.state, CallState::Done);
        assert_eq!(
            record.schema_pin,
            first["result"]["detail"]["expected"].as_str().unwrap()
        );
        assert_eq!(record.dispatches, 1);
        assert_eq!(tool_changes(&store), 1);
        let mut off = runner.subscribe(&binding, &json!({"from": cursor})).await.unwrap();
        assert!(changes(runner.poll(&mut off).unwrap()).is_empty());
        runner.enable_tool_versions_for_test(crate::pi_head::HARNESS);
        let mut replayed = None;
        for _ in 0..2 {
            let mut replay = runner.subscribe(&binding, &json!({"from": cursor})).await.unwrap();
            let frames = changes(runner.poll(&mut replay).unwrap());
            assert_eq!(frames.len(), 1, "one durable tool_changed must replay: {frames:?}");
            assert_eq!(frames[0]["event"], expected_change(&first["result"]["detail"]));
            assert!(changes(runner.poll(&mut replay).unwrap()).is_empty());
            if let Some(previous) = &replayed {
                assert_eq!(&frames, previous);
            }
            replayed = Some(frames);
        }
        assert_eq!(tool_changes(&store), 1);
        // Simulate a downgraded writer, which only allocates against the old log.
        // A client resuming from the tool change must still see that writer's event.
        store.with_conn_fenced(|tx| tx.execute(
            "INSERT INTO harness_runner_event (session_ref,wal_seq,sub_index,event) \
             VALUES (?1,(SELECT COALESCE(MAX(wal_seq),0)+1 FROM harness_runner_event \
             WHERE session_ref=?1),0,'{\"event\":{\"type\":\"message_finished\",\"mid\":\"older-writer\"}}')",
            [&reference],
        )).unwrap();
        let change_cursor = replayed.unwrap()[0]["cursor"].clone();
        let mut after_change = runner.subscribe(&binding, &json!({"from": change_cursor})).await.unwrap();
        let frames = runner.poll(&mut after_change).unwrap();
        assert_eq!(frames.len(), 1, "{frames:?}");
        assert_eq!(frames[0]["event"], json!({"type":"message_finished","mid":"older-writer"}));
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
