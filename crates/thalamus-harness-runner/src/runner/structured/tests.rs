use super::*;
use crate::runner::{
    ops,
    stand_in::{fixture, owner, Fixture},
    RunRecord,
};

fn schema() -> Value {
    json!({"type":"object","properties":{"n":{"type":"integer"}},"required":["n"],"additionalProperties":false})
}
fn member(mode: &str) -> Value {
    json!({"mode":mode,"schema":schema()})
}
fn send(id: &str, member: Value) -> Value {
    json!({"prompt":"result please","send_id":id,"structured_output":member})
}

/// The result an accepted submit's answer shows the model. Read through the projection a
/// host gets, so an answer that a model would see as a failed call fails here.
fn shown(answer: &Value) -> Value {
    let reply = crate::tool_result::for_host(answer.clone());
    let reply = &reply["result"]["result"];
    assert_ne!(reply["isError"], true, "{answer}");
    serde_json::from_str(reply["content"][0]["text"].as_str().expect("text")).unwrap()
}

/// Both implemented hosts advertise their streamed submit lane in test builds.
#[tokio::test]
async fn implemented_hosts_declare_structured_output_and_streamed_siblings() {
    use cortexkit_role_llm_runner::capabilities as groups;
    let names = |description: Value| -> Vec<String> {
        description["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect()
    };
    let opencode2 = names(crate::runner::describe_opencode2());
    assert!(opencode2.iter().any(|v| v == groups::STRUCTURED_OUTPUT));
    assert!(opencode2
        .iter()
        .any(|v| v == groups::SUBMIT_STREAMED_SIBLINGS));
    let claude_code = names(crate::runner::describe_claude_code());
    assert!(claude_code.iter().any(|v| v == groups::STRUCTURED_OUTPUT));
    assert!(claude_code
        .iter()
        .any(|v| v == groups::SUBMIT_STREAMED_SIBLINGS));
    let pi = names(crate::runner::describe_pi());
    assert!(pi.iter().any(|v| v == groups::STRUCTURED_OUTPUT));
    assert!(pi.iter().any(|v| v == groups::SUBMIT_STREAMED_SIBLINGS));
    let antigravity =
        names(serde_json::to_value(crate::runner::describe_antigravity_contract(true)).unwrap());
    assert!(antigravity.iter().any(|v| v == groups::STRUCTURED_OUTPUT));
    assert!(antigravity
        .iter()
        .any(|v| v == groups::SUBMIT_STREAMED_SIBLINGS));
    let f = fixture();
    let served = f
        .call(&owner(), ops::ROLE_DESCRIBE, json!({}))
        .await
        .unwrap();
    assert!(names(served).iter().any(|v| v == groups::STRUCTURED_OUTPUT));
    assert!(f.runner.structured_enabled(crate::runner::host::OPENCODE2));
    // Each host says whether its sends take structured output: a stand-in serving Pi
    // heads says no, as Pi's host does, and one serving Claude Code says yes.
    let pi = crate::runner::stand_in::fixture_for(crate::runner::host::PI);
    assert!(!pi.runner.structured_enabled(crate::runner::host::PI));
    let claude_code = crate::runner::stand_in::fixture_for(crate::runner::host::CLAUDE_CODE);
    assert!(claude_code
        .runner
        .structured_enabled(crate::runner::host::CLAUDE_CODE));
    // A harness this module doesn't serve takes none.
    assert!(!f
        .runner
        .structured_enabled(crate::runner::host::CLAUDE_CODE));
}

async fn start(f: &Fixture, mode: &str) -> (String, String) {
    let binding = owner();
    let reply = f
        .call(&binding, ops::SESSION_SEND, send("start", member(mode)))
        .await
        .unwrap();
    let reference = binding.session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    (reference, reply["run_id"].as_str().unwrap().to_owned())
}

#[tokio::test]
async fn sessions_without_submit_runs_skip_the_call_table() {
    for mode in [None, Some("final_text")] {
        let f = fixture();
        let reference = if let Some(mode) = mode {
            start(&f, mode).await.0
        } else {
            let binding = owner();
            let reference = binding.session_ref().unwrap();
            f.call(
                &binding,
                ops::SESSION_SEND,
                json!({"prompt":"ordinary", "send_id":"ordinary"}),
            )
            .await
            .unwrap();
            f.handover_finished(&reference).await;
            f.observe(&reference).await;
            reference
        };
        // Make an accidental call-table query fail instead of returning no matching row.
        f.store
            .with_conn(|conn| conn.execute_batch("DROP TABLE harness_runner_call"))
            .unwrap();
        let call = json!({"tool":"read", "call_key":"reply/read", "args":{}});
        assert_eq!(
            f.runner.structured_tool_call(&reference, &call).await,
            Ok(None)
        );
    }
}

#[tokio::test]
async fn ordered_submit_gates_by_emission_order_even_when_calls_arrive_out_of_order() {
    let f = fixture();
    let (reference, _) = start(&f, "submit_tool").await;
    let after = json!({"tool":"submit_result","call_key":"reply/later","args":{"n":99}});
    let answer = f
        .runner
        .structured_tool_call_ordered(&reference, &after, Some(SubmitOrder::After))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer["reason"], SKIPPED);

    let counted = json!({"tool":"submit_result","call_key":"reply/first","args":{"n":5}});
    let answer = f
        .runner
        .structured_tool_call_ordered(&reference, &counted, Some(SubmitOrder::Counted))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(shown(&answer)["value"], json!({"n":5}));

    let before = json!({"tool":"echo","call_key":"reply/before","args":{"text":"kept"}});
    assert!(f
        .runner
        .structured_tool_call_ordered(&reference, &before, Some(SubmitOrder::Before))
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn admission_refusals_write_nothing() {
    let f = fixture();
    // A host that doesn't serve structured output refuses the member.
    let mut on_pi = owner();
    on_pi.identity.harness = crate::runner::host::PI.into();
    let refusal = f
        .call(
            &on_pi,
            ops::SESSION_SEND,
            send("off", member("submit_tool")),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.detail.unwrap()["field"], FIELD);
    assert!(f
        .runner
        .session(&on_pi.session_ref().unwrap())
        .unwrap()
        .is_none());
    let b = owner();
    let cases = vec![
        (Value::Null, FIELD),
        (json!([]), FIELD),
        (json!({"schema":{}}), "structured_output.mode"),
        (
            json!({"mode":"other","schema":{}}),
            "structured_output.mode",
        ),
        (json!({"mode":"submit_tool"}), "structured_output.schema"),
        (
            json!({"mode":"submit_tool","schema":true}),
            "structured_output.schema",
        ),
        (
            json!({"mode":"submit_tool","schema":{},"name":null}),
            "structured_output.name",
        ),
        (
            json!({"mode":"submit_tool","schema":{},"name":"BAD"}),
            "structured_output.name",
        ),
        (
            json!({"mode":"submit_tool","schema":{},"extra":1}),
            "structured_output.extra",
        ),
        (
            json!({"mode":"submit_tool","schema":{"$ref":"https://example.invalid/schema"}}),
            "structured_output.schema",
        ),
        (
            json!({"mode":"submit_tool","schema":{"$dynamicRef":"file:///schema"}}),
            "structured_output.schema",
        ),
        (
            json!({"mode":"submit_tool","schema":{"$schema":"http://json-schema.org/draft-07/schema#"}}),
            "structured_output.schema",
        ),
        (
            json!({"mode":"submit_tool","schema":{"type":7}}),
            "structured_output.schema",
        ),
        (
            json!({"mode":"submit_tool","schema":{"description":"x".repeat(65_536)}}),
            "structured_output.schema",
        ),
    ];
    for (index, (member, field)) in cases.into_iter().enumerate() {
        let before = f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
        let refusal = f
            .call(&b, ops::SESSION_SEND, send(&format!("bad{index}"), member))
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "invalid_params");
        assert_eq!(refusal.detail.unwrap()["field"], field);
        assert!(f
            .runner
            .session(&b.session_ref().unwrap())
            .unwrap()
            .is_none());
        assert!(f.host.launches.lock().unwrap().is_empty());
        assert_eq!(
            f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
            before
        );
    }
}

#[tokio::test]
async fn tool_set_refusals_do_not_awaken_observe_or_write_an_existing_session() {
    for (tool, mode, field) in [
        ("read", "final_text", "structured_output.mode"),
        ("submit_result", "submit_tool", FIELD),
        ("submit_result", "final_text", FIELD),
    ] {
        let f = fixture();
        let (reference, _) = start(&f, "submit_tool").await;
        f.runner
            .store
            .write(&reference, |tx| {
                let mut session: crate::runner::SessionRecord = tx.session()?.unwrap();
                session.registrations = vec![crate::native_tools::Registration {
                    module_id: "aft".into(),
                    preset: None,
                    names: vec![tool.into()],
                    dropped: vec![],
                }];
                tx.put_session(&session, 1_000_000)
            })
            .unwrap();
        let before = f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
        let observed = f
            .host
            .observations
            .load(std::sync::atomic::Ordering::Relaxed);
        let refusal = f
            .call(&owner(), ops::SESSION_SEND, send("refused", member(mode)))
            .await
            .unwrap_err();
        assert_eq!(refusal.detail.unwrap()["field"], field);
        assert_eq!(
            f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
            before
        );
        assert_eq!(
            f.host
                .observations
                .load(std::sync::atomic::Ordering::Relaxed),
            observed
        );
    }
}

#[tokio::test]
async fn freezing_identity_joining_and_per_run_absence() {
    let f = fixture();
    let (reference, run_id) = start(&f, "submit_tool").await;
    let frozen = f
        .runner
        .structured_run(&reference)
        .unwrap()
        .unwrap()
        .structured_request
        .unwrap();
    assert_eq!(
        frozen.schema_jcs.as_bytes(),
        StructuredOutput::new(Mode::SubmitTool, schema())
            .schema_jcs()
            .unwrap()
    );
    assert_eq!(frozen.enforcement, "best_effort");
    assert_eq!(frozen.reason, "host_unsupported");
    let before = f.runner.surface_on_record(&reference).unwrap()["tools"].to_string();
    let mut changed = send("start", json!({"mode":"submit_tool","schema":{}}));
    let reuse = f
        .call(&owner(), ops::SESSION_SEND, changed.clone())
        .await
        .unwrap_err();
    assert_eq!(reuse.code, "send_id_reuse");
    assert_eq!(reuse.detail.unwrap()["field"], FIELD);
    changed["send_id"] = json!("steer");
    changed["delivery"] = json!("steer");
    assert_eq!(
        f.call(&owner(), ops::SESSION_SEND, changed)
            .await
            .unwrap_err()
            .detail
            .unwrap()["field"],
        FIELD
    );
    let joined = f
        .call(
            &owner(),
            ops::SESSION_SEND,
            json!({"prompt":"continue","send_id":"same","delivery":"steer"}),
        )
        .await
        .unwrap();
    assert_eq!(joined["run_id"], run_id);
    assert_eq!(
        f.runner.surface_in_effect(&reference).await.unwrap()["tools"].to_string(),
        before
    );
    f.host.answer(&f.host.only(), "no submit");
    f.observe(&reference).await;
    let reply = f
        .call(
            &owner(),
            ops::SESSION_SEND,
            json!({"prompt":"ordinary","send_id":"next"}),
        )
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let run: RunRecord = f
        .runner
        .store
        .read(&reference, |tx| {
            tx.run_state(reply["run_id"].as_str().unwrap())
        })
        .unwrap()
        .unwrap();
    assert!(run.structured_request.is_none());
    assert!(!f.runner.surface_on_record(&reference).unwrap()["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|t| t["name"] == SUBMIT_RESULT_TOOL));
}

fn tool(id: &str, name: &str, input: Value, skipped: bool) -> Value {
    json!({"type":"tool","id":id,"name":name,"state": if skipped {
        json!({"status":"error","input":input,"error":{"message":"skipped_after_submit"}})
    } else { json!({"status":"completed","input":input,"content":[{"type":"text","text":"recorded"}]}) }})
}

#[tokio::test]
async fn a_stored_submit_retry_resolves_to_its_original_run_after_the_next_run_starts() {
    let f = fixture();
    let (reference, first) = start(&f, "submit_tool").await;
    f.host.reply(
        &f.host.only(),
        json!([
            tool("counted", SUBMIT_RESULT_TOOL, json!({"n":3}), false),
            tool("skipped", SUBMIT_RESULT_TOOL, json!({"n":9}), true)
        ]),
    );
    f.observe(&reference).await;
    let stored = |run: &str| {
        f.runner
            .store
            .snapshot(&reference, |tx| tx.run::<RunRecord>(run))
            .unwrap()
            .unwrap()
    };
    let ended = stored(&first);
    assert_eq!(ended.state, "completed");
    let key = ended.calls[0].call_key.as_deref().unwrap();
    let (mid, id) = key.rsplit_once('/').unwrap();
    assert_eq!(id, "counted");

    let next = f
        .call(
            &owner(),
            ops::SESSION_SEND,
            json!({"prompt":"ordinary", "send_id":"ordinary"}),
        )
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let next = next["run_id"].as_str().unwrap();
    let active = stored(next);
    assert_eq!(active.state, "active");
    assert!(active.structured_request.is_none());

    let retry = json!({"tool":SUBMIT_RESULT_TOOL, "call_key":key, "args":{"n":99}});
    let reply = f
        .runner
        .structured_tool_call(&reference, &retry)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply["run_over"], true);
    assert_eq!(shown(&reply)["value"], json!({"n":3}));
    assert!(f.runner.is_committed_submit(&reference, mid, id));
    assert!(!f.runner.is_committed_submit(&reference, mid, "skipped"));
    assert!(!f.runner.is_committed_submit(&reference, "missing", id));

    f.host.reply(
        &f.host.only(),
        json!([tool("ordinary", SUBMIT_RESULT_TOOL, json!({"n":0}), false)]),
    );
    f.observe(&reference).await;
    let ordinary = stored(next);
    let key = ordinary.calls[0].call_key.as_deref().unwrap();
    let (mid, id) = key.rsplit_once('/').unwrap();
    assert_eq!(id, "ordinary");
    assert!(!f.runner.is_committed_submit(&reference, mid, id));
}

#[tokio::test]
async fn counted_submit_skips_later_calls_and_restart_reconstructs_atomic_end() {
    let mut f = fixture();
    let (reference, run_id) = start(&f, "submit_tool").await;
    let call =
        json!({"call_id":"submit","call_key":"m:submit","tool":"submit_result","args":{"n":3}});
    let answer = f
        .runner
        .structured_tool_call(&reference, &call)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer["run_over"], true);
    assert_eq!(shown(&answer)["validation"], "passed");
    assert_eq!(
        f.runner
            .structured_tool_call(&reference, &call)
            .await
            .unwrap()
            .unwrap(),
        answer
    );
    let later =
        json!({"call_id":"second","call_key":"m:second","tool":"submit_result","args":{"n":9}});
    assert_eq!(
        f.runner
            .structured_tool_call(&reference, &later)
            .await
            .unwrap()
            .unwrap()["reason"],
        "skipped_after_submit"
    );
    assert!(!f
        .runner
        .structured_run(&reference)
        .unwrap()
        .unwrap()
        .terminal());
    f.restart();
    f.host.reply(
        &f.host.only(),
        json!([
            tool("before", "read", json!({}), false),
            tool("submit", SUBMIT_RESULT_TOOL, json!({"n":3}), false),
            tool("second", SUBMIT_RESULT_TOOL, json!({"n":9}), true),
            tool("after", "read", json!({}), true)
        ]),
    );
    f.observe(&reference).await;
    let result = f
        .call(&owner(), ops::RUN_RESULT, json!({"run_id":run_id}))
        .await
        .unwrap();
    let status = f
        .call(&owner(), ops::RUN_STATUS, json!({"run_id":run_id}))
        .await
        .unwrap();
    assert_eq!(result["state"], "completed");
    assert_eq!(result[FIELD], status[FIELD]);
    assert_eq!(result[FIELD]["value"], json!({"n":3}));
    assert_eq!(
        result[FIELD]["skipped_siblings"],
        json!([{"tool_call_id":"second","tool":"submit_result"},{"tool_call_id":"after","tool":"read"}])
    );
    let calls = f
        .runner
        .store
        .read(&reference, |tx| tx.run::<RunRecord>(&run_id))
        .unwrap()
        .unwrap()
        .calls;
    assert_eq!(calls[0].outcome, "succeeded");
    assert_eq!(calls[2].outcome, "not_executed");
}

/// The host refuses the request after a `submit_result` that counted and reports the turn as
/// failed. A look at the run that comes before the host's messages are in must not take that
/// for the run's end.
#[tokio::test]
async fn a_failed_turn_whose_messages_are_on_their_way_in_leaves_the_run_open() {
    let f = fixture();
    let (reference, run_id) = start(&f, "submit_tool").await;
    let state = || {
        let run = f
            .runner
            .store
            .read(&reference, |tx| tx.run_state::<RunRecord>(&run_id));
        run.unwrap().unwrap().state
    };
    *f.host.failed_turn.lock().unwrap() =
        Some(json!({"type": "unknown", "message": "thalamus_submit_done"}));
    let waits = |waits| {
        let set = &f.host.turn_end_waits;
        set.store(waits, std::sync::atomic::Ordering::SeqCst);
    };
    waits(true);
    f.observe(&reference).await;
    assert_eq!(state(), "active");

    f.host.push(
        json!({"id": "msg_submit", "type": "assistant", "finish": "tool-calls",
        "time": {"created": 5, "completed": 6},
        "content": [tool("call_submit", "submit_result", json!({"n": 3}), false)]}),
    );
    waits(false);
    f.observe(&reference).await;
    assert_eq!(state(), "completed");
}

#[tokio::test]
async fn a_post_submit_dispatch_mismatch_is_not_falsely_reported_skipped() {
    let (lines, _guard) = crate::logging::tests::Lines::of(&[
        "a call after submit_result was dispatched instead of skipped",
    ]);
    let f = fixture();
    let (reference, run_id) = start(&f, "submit_tool").await;
    f.host.reply(
        &f.host.only(),
        json!([
            tool("submit", SUBMIT_RESULT_TOOL, json!({"n":1}), false),
            tool("ran", "read", json!({}), false)
        ]),
    );
    f.observe(&reference).await;
    let result = f
        .call(&owner(), ops::RUN_RESULT, json!({"run_id":run_id}))
        .await
        .unwrap();
    assert_eq!(result["state"], "completed");
    assert_eq!(result[FIELD]["skipped_siblings"], json!([]));
    let logged = lines.taken();
    assert!(
        logged
            .iter()
            .any(|line| line.fields.get("run") == Some(&run_id)
                && line.fields.get("call").is_some_and(|call| call == "ran")),
        "{logged:?}"
    );
}

#[tokio::test]
async fn unfinished_and_unrequested_results_omit_the_member_and_other_endings_are_absent() {
    let f = fixture();
    let (reference, run_id) = start(&f, "submit_tool").await;
    let status = f
        .call(&owner(), ops::RUN_STATUS, json!({"run_id":run_id}))
        .await
        .unwrap();
    assert!(status.get(FIELD).is_none());
    f.host.stop_turn(&f.host.only());
    for state in [
        "completed",
        "max_steps",
        "stop_when",
        "budget_exhausted",
        "cancelled",
        "error",
        "interrupted",
    ] {
        f.runner
            .store
            .write(&reference, |tx| {
                let mut run: RunRecord = tx.run_state(&run_id)?.unwrap();
                run.state = state.into();
                run.ended_at = Some(1_000_000);
                tx.put_run_state(&run_id, &run)
            })
            .unwrap();
        let result = f
            .call(&owner(), ops::RUN_RESULT, json!({"run_id":run_id}))
            .await
            .unwrap();
        let structured: StructuredOutputResult =
            serde_json::from_value(result[FIELD].clone()).unwrap();
        assert_eq!(structured.validation, "absent", "{state}");
        assert_eq!(structured.skipped_siblings, Some(vec![]));
        assert_eq!(structured.well_formed(), Ok(()));
    }
    f.call(
        &owner(),
        ops::SESSION_SEND,
        json!({"prompt":"ordinary","send_id":"ordinary"}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    let ordinary = f.runner.structured_run(&reference).unwrap().unwrap().run_id;
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    let result = f
        .call(&owner(), ops::RUN_RESULT, json!({"run_id":ordinary}))
        .await
        .unwrap();
    assert!(result.get(FIELD).is_none());
}

#[tokio::test]
async fn final_text_joins_parts_without_cleaning_and_validates_at_end() {
    let f = fixture();
    let (reference, run_id) = start(&f, "final_text").await;
    assert!(
        f.runner.surface_on_record(&reference).unwrap()["system_text"]
            .as_str()
            .unwrap()
            .contains("JSON Schema")
    );
    f.host.reply(
        &f.host.only(),
        json!([{"type":"text","text":"{\"n\":"},{"type":"text","text":"1}"}]),
    );
    f.observe(&reference).await;
    let result = f
        .call(&owner(), ops::RUN_RESULT, json!({"run_id":run_id}))
        .await
        .unwrap();
    let status = f
        .call(&owner(), ops::RUN_STATUS, json!({"run_id":run_id}))
        .await
        .unwrap();
    assert_eq!(result[FIELD], status[FIELD]);
    assert_eq!(result[FIELD]["validation"], "passed");
    assert_eq!(result[FIELD]["value"], json!({"n":1}));
    let run: RunRecord = f
        .runner
        .store
        .read(&reference, |tx| tx.run_state(&run_id))
        .unwrap()
        .unwrap();
    assert_eq!(run.structured_output.unwrap(), result[FIELD]);
}

#[tokio::test]
async fn additive_run_member_keeps_the_old_store_version_and_can_be_opened_on_rollback() {
    #[derive(Deserialize)]
    struct BeforeStructuredRequest {
        run_id: String,
        state: String,
        lineage: String,
        send_id: String,
    }
    let mut f = fixture();
    let (reference, run_id) = start(&f, "submit_tool").await;
    let version = thalamus_harness::ledger::MIGRATION_VERSION;
    assert_eq!(version, 1);
    let raw: Value = f
        .runner
        .store
        .read(&reference, |tx| tx.run_state(&run_id))
        .unwrap()
        .unwrap();
    let old: BeforeStructuredRequest = serde_json::from_value(raw.clone()).unwrap();
    assert_eq!(old.run_id, run_id);
    assert_eq!(old.state, "active");
    assert!(!old.lineage.is_empty() && !old.send_id.is_empty());
    // Reopening uses the unchanged migration chain; an older JSON reader ignores
    // the new member and still sees the original required fields.
    f.restart();
    let reopened: Value = f
        .runner
        .store
        .read(&reference, |tx| tx.run_state(&run_id))
        .unwrap()
        .unwrap();
    assert_eq!(reopened["structured_request"], raw["structured_request"]);
    let _: BeforeStructuredRequest = serde_json::from_value(reopened).unwrap();
}

#[tokio::test]
async fn record_structured_output_samples() {
    for case in [
        "submit-passed",
        "submit-failed",
        "submit-truncated",
        "submit-absent",
        "submit-skipped",
        "final-text-passed",
        "final-text-failed",
    ] {
        let f = fixture();
        let mode = if case.starts_with("final-text") {
            "final_text"
        } else {
            "submit_tool"
        };
        let mut request = member(mode);
        let mut value = if case == "submit-failed" {
            json!({"n":"wrong"})
        } else {
            json!({"n":1})
        };
        if case == "submit-truncated" {
            let properties: Map<String, Value> = (0..40)
                .map(|i| (format!("field{i:02}"), json!({"type":"integer"})))
                .collect();
            request["schema"] = json!({"type":"object","properties":properties});
            value = Value::Object(
                (0..40)
                    .map(|i| (format!("field{i:02}"), json!("é".repeat(300))))
                    .collect(),
            );
        }
        let b = owner();
        let reference = b.session_ref().unwrap();
        let reply = f
            .call(&b, ops::SESSION_SEND, send("start", request))
            .await
            .unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        if mode == "final_text" {
            f.host.answer(
                &f.host.only(),
                if case.ends_with("passed") {
                    "{\"n\":1}"
                } else {
                    "{\"n\":\"wrong\"}"
                },
            );
        } else if case == "submit-absent" {
            f.host.answer(&f.host.only(), "finished without submitting");
        } else {
            let lane = f
                .runner
                .structured_tool_call(
                    &reference,
                    &json!({"tool":"submit_result","call_id":"submit","args":value}),
                )
                .await
                .unwrap()
                .unwrap();
            let mut counted = tool("submit", SUBMIT_RESULT_TOOL, value, false);
            counted["state"]["content"] =
                json!([{"type":"text","text":lane["result"].to_string()}]);
            let mut content = vec![counted];
            if case == "submit-skipped" {
                content.push(tool("later", "read", json!({}), true));
            }
            f.host.reply(&f.host.only(), json!(content));
        }
        f.observe(&reference).await;
        let run_status = f
            .call(&b, ops::RUN_STATUS, json!({"run_id":reply["run_id"]}))
            .await
            .unwrap();
        let run_result = f
            .call(&b, ops::RUN_RESULT, json!({"run_id":reply["run_id"]}))
            .await
            .unwrap();
        assert_eq!(run_status[FIELD], run_result[FIELD]);
        let structured: StructuredOutputResult =
            serde_json::from_value(run_result[FIELD].clone()).unwrap();
        assert_eq!(structured.well_formed(), Ok(()));
        if let Ok(directory) = std::env::var("THALAMUS_STRUCTURED_SAMPLES") {
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(
                std::path::Path::new(&directory).join(format!("{case}.json")),
                format!(
                    "{}\n",
                    serde_json::to_string_pretty(
                        &json!({"run_status":run_status,"run_result":run_result})
                    )
                    .unwrap()
                ),
            )
            .unwrap();
        }
    }
}

#[test]
fn validation_is_2020_12_formats_are_annotations_and_errors_are_bounded() {
    let request = StructuredOutput::new(
        Mode::FinalText,
        json!({"type":"array","items":{"type":"string","format":"email","minLength":400}}),
    );
    admit(&request, &[]).unwrap();
    let bad = result(
        &request,
        Produced::FinalText(&json!(vec!["é".repeat(150); 40]).to_string()),
        vec![],
    );
    assert_eq!(bad.validation, "failed");
    assert_eq!(bad.errors.as_ref().unwrap().len(), 32);
    assert_eq!(bad.errors_truncated, Some(true));
    assert!(bad
        .errors
        .as_ref()
        .unwrap()
        .iter()
        .all(|e| e.len() <= 256 && e.starts_with("#/")));
    assert_eq!(bad.well_formed(), Ok(()));
    let annotation = StructuredOutput::new(
        Mode::FinalText,
        json!({"type":"string","format":"email","unknownKeyword":true}),
    );
    assert_eq!(
        result(&annotation, Produced::FinalText("\"not an email\""), vec![]).validation,
        "passed"
    );
    let draft = StructuredOutput::new(
        Mode::FinalText,
        json!({"type":"array","prefixItems":[{"type":"integer"}],"items":false}),
    );
    assert_eq!(
        result(&draft, Produced::FinalText("[1,2]"), vec![]).validation,
        "failed"
    );
}
