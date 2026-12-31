//! Dispatch the reader operations against synthetic, host-shaped transcript rows.

use super::*;
use crate::runner::{
    stand_in::{fixture_for, owner, Fixture},
    store::entries::{EntryInput, SourceCheckpoint},
    tests::{send, worker_plan},
};
use std::sync::atomic::Ordering;

pub(super) fn capture(file: &str, value: &Value) {
    if let Some(directory) = std::env::var_os("THALAMUS_REPLY_METHOD_SAMPLES") {
        let directory = std::path::PathBuf::from(directory);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join(file),
            format!("{}\n", serde_json::to_string_pretty(value).unwrap()),
        )
        .unwrap();
    }
}

pub(super) fn method_plan(mut plan: Value, method: Option<&str>) -> Value {
    if let Some(method) = method {
        plan["reply_method"] = json!(method);
    }
    plan
}

pub(super) async fn wire(f: &Fixture, binding: &Binding, method: &str, params: Value) -> String {
    let request = json!({"method":method,"params":params}).to_string();
    recovery_reads::LOCAL_BODIES
        .scope((), f.runner.dispatch(binding, request.as_bytes()))
        .await
        .unwrap_or_else(|error| panic!("{} {method}: {error:?}", binding.harness()))
}

fn binding_on(harness: &str) -> Binding {
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(harness, "s1");
    binding.set_folder("/tmp/project");
    binding
}

async fn reply(f: &Fixture, binding: &Binding, method: &str, params: Value) -> Value {
    serde_json::from_str(&wire(f, binding, method, params).await).unwrap()
}

#[tokio::test]
async fn reply_method_admission_and_read_opt_in_follow_declaration() {
    for harness in [
        host::OPENCODE2,
        host::PI,
        host::CLAUDE_CODE,
        host::ANTIGRAVITY,
        "fallback",
    ] {
        let f = fixture_for(harness);
        let binding = binding_on(harness);
        // Every hosted harness serves the plan view the group requires; the fallback
        // list doesn't.
        let enabled = harness != "fallback";
        let described = f.call(&binding, "role.describe", json!({})).await.unwrap();
        let contract = cortexkit_role_llm_runner::describe::check_describe(&described).unwrap();
        assert_eq!(
            contract.declares(groups::REPLY_METHOD),
            enabled,
            "{harness}"
        );
        let mut cases = vec![Value::Null, json!(1), json!({"say":null}), json!("future")];
        if !enabled {
            cases.extend([json!("say"), json!("text")]);
            let refusal = f
                .call(
                    &binding,
                    "session.read",
                    json!({"include_reply_method":true}),
                )
                .await
                .unwrap_err();
            assert_eq!(
                refusal.detail,
                Some(json!({"field":"include_reply_method"}))
            );
        }
        for value in cases {
            let mut params = send("first prompt", "first");
            params["plan"] = worker_plan();
            params["plan"]["reply_method"] = value;
            let refusal = f.call(&binding, "session.send", params).await.unwrap_err();
            assert_eq!(refusal.code, errors::INVALID_PARAMS);
            assert_eq!(
                refusal.detail,
                Some(json!({"field":"plan.reply_method"})),
                "{harness}"
            );
            assert!(f
                .runner
                .session(&binding.session_ref().unwrap())
                .unwrap()
                .is_none());
        }
    }
}

const ENTRIES: [(&str, &str, &str, Option<&str>); 6] = [
    (
        "reader-user",
        "user",
        "Please summarize this.",
        Some("say-run"),
    ),
    (
        "reader-say",
        "assistant",
        "I am checking the report.",
        Some("say-run"),
    ),
    (
        "reader-steer",
        "user",
        "Focus on the results.",
        Some("say-run"),
    ),
    ("reader-tool", "tool", "Read result.", Some("say-run")),
    (
        "reader-text",
        "assistant",
        "The results are ready.",
        Some("text-run"),
    ),
    (
        "reader-old",
        "assistant",
        "An earlier unstamped answer.",
        Some("old-run"),
    ),
];

fn body(harness: &str, mid: &str, role: &str, text: &str) -> Value {
    match harness {
        host::PI => {
            let message = if role == "tool" {
                json!({"role":"toolResult","toolCallId":"call-1","toolName":"read",
                    "content":[{"type":"text","text":text}],"isError":false,"timestamp":1000})
            } else {
                json!({"role":role,"content":[{"type":"text","text":text}],"timestamp":1000})
            };
            json!({"type":"message","id":mid,"timestamp":"2026-01-01T00:00:00.001Z","message":message})
        }
        host::CLAUDE_CODE if role == "tool" => json!({"role":"user","content":[
            {"type":"tool_result","tool_use_id":"call-1","content":text}]}),
        host::CLAUDE_CODE => json!({"role":role,"content":[{"type":"text","text":text}]}),
        _ if role == "tool" => json!({"id":mid,"type":"user","time":{"created":1000},
            "content":[{"type":"tool_result","tool_call_id":"call-1","text":text}]}),
        _ => json!({"id":mid,"type":role,"text":text,"time":{"created":1000,"completed":1000},
            "content":[{"type":"text","text":text}],"finish":"stop"}),
    }
}

/// Local transcript bodies are already seeded in the test store. The Claude
/// display projector also asks the content reader for optional journal facts.
struct ClaudeReaderFacts;

impl store::harness_content::HarnessContent for ClaudeReaderFacts {
    fn profile(&self) -> &'static str {
        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE
    }

    fn messages(&self, _: &[&str]) -> Result<std::collections::HashMap<String, Value>, String> {
        panic!("the capture uses sealed local bodies")
    }
}

fn seed_reader_rows(f: &Fixture, binding: &Binding) {
    let reference = binding.session_ref().unwrap();
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.content = None;
    session.lineage = "reader-line".into();
    f.runner
        .store
        .write(&reference, |tx| {
            tx.put_session(&session, 1000)?;
            for (mid, role, text, run_id) in ENTRIES {
                append_reader_row(tx, &session, mid, role, text, run_id)?;
            }
            // An old run stays unstamped even alongside newer runs with known methods.
            for (id, method) in [
                ("old-run", None),
                ("say-run", Some("say")),
                ("text-run", Some("text")),
            ] {
                let state = if id == "text-run" {
                    "active"
                } else {
                    "completed"
                };
                let mut body = json!({"run_id":id,"lineage":session.lineage,"send_id":"synthetic",
                "state":state,"started_at":1000,"start_message":"reader-user"});
                if let Some(method) = method {
                    body["reply_method"] = json!(method);
                }
                let run: RunRecord = serde_json::from_value(body).unwrap();
                tx.put_run(id, &run)?;
                tx.event(run.started_event());
                if state == "completed" {
                    tx.event(json!({"event":"run_ended","run_id":id,"state":state}));
                }
            }
            Ok(())
        })
        .unwrap();
    if binding.harness() == host::CLAUDE_CODE {
        f.runner
            .store
            .install_test_reader(&reference, Arc::new(ClaudeReaderFacts));
    }
}

fn append_reader_row(
    tx: &store::Tx<'_>,
    session: &SessionRecord,
    mid: &str,
    role: &str,
    text: &str,
    run_id: Option<&str>,
) -> rusqlite::Result<()> {
    let profile = store::entry_codec::for_session(session)?.profile();
    let value = body(&session.harness, mid, role, text);
    let role = if role == "tool" && session.harness != host::PI {
        "user"
    } else {
        role
    };
    tx.append_entries_as(
        profile,
        &session.lineage,
        &[EntryInput {
            mid,
            raw: &value.to_string(),
            written_at: 1000,
            role,
            parent_mid: None,
            origin: "host",
            host_semantic_digest: "",
            entry_digest: "",
            run_id,
            delivered_as: (mid == "reader-steer").then_some(r#"{"mode":"steer"}"#),
            anchor_mid: None,
            tag_rendered: false,
        }],
        SourceCheckpoint::default(),
    )?;
    Ok(())
}

fn finish_reader_run(f: &Fixture, reference: &str) {
    f.runner
        .store
        .write(reference, |tx| {
            let mut run: RunRecord = tx.run_state("text-run")?.unwrap();
            run.state = "completed".into();
            run.ended_at = Some(1001);
            tx.put_run(&run.run_id, &run)?;
            tx.event(json!({"event":"run_ended","run_id":run.run_id,"state":run.state}));
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn reply_method_reader_captures_and_plain_read_compatibility() {
    for harness in [host::OPENCODE2, host::PI, host::CLAUDE_CODE] {
        let f = fixture_for(harness);
        let binding = binding_on(harness);
        let reference = binding.session_ref().unwrap();
        f.host.in_place.store(true, Ordering::SeqCst);
        let mut params = send("first prompt", "synthetic-admission");
        params["plan"] = method_plan(worker_plan(), Some("say"));
        f.call(&binding, "session.send", params).await.unwrap();
        f.handover_finished(&reference).await;
        seed_reader_rows(&f, &binding);

        let sample = |name, value: &Value| {
            capture(&format!("{harness}-{name}.json"), value);
        };
        sample(
            "role-describe",
            &reply(&f, &binding, "role.describe", json!({})).await,
        );
        let plain_wire = wire(&f, &binding, "session.read", json!({"limit":100})).await;
        let plain: Value = serde_json::from_str(&plain_wire).unwrap();
        sample("read-plain", &plain);
        assert!(plain["messages"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e.get("reply_method").is_none()));
        {
            let opt_in = json!({"limit":100,"include_reply_method":true});
            let stamped_wire = wire(&f, &binding, "session.read", opt_in.clone()).await;
            assert_eq!(
                stamped_wire
                    .replace(",\"reply_method\":\"say\"", "")
                    .replace(",\"reply_method\":\"text\"", ""),
                plain_wire
            );
            let stamped: Value = serde_json::from_str(&stamped_wire).unwrap();
            assert_read_stamps(&stamped, "messages", false);
            sample("read-opt-in", &stamped);
            let mut descriptors = opt_in;
            descriptors["media"] = json!("descriptors");
            let stamped = reply(&f, &binding, "session.read", descriptors).await;
            assert_read_stamps(&stamped, "messages", false);
        }

        let display = reply(
            &f,
            &binding,
            "session.history",
            json!({"limit":100,"form":"display"}),
        )
        .await;
        assert_read_stamps(&display, "messages", true);
        sample("display", &display);
        let head = reply(&f, &binding, "session.head", json!({})).await;
        assert_eq!(head["last_run_state"]["run_id"], "text-run");
        assert_eq!(
            head.get("last_run_reply_method").and_then(Value::as_str),
            Some("text")
        );
        sample("head", &head);
        let frames = recovery_reads::LOCAL_BODIES
            .scope((), async {
                let mut sub = f
                    .runner
                    .subscribe(&binding, &json!({"from":"start"}))
                    .await
                    .unwrap();
                f.runner.poll(&mut sub).unwrap()
            })
            .await;
        for (run_id, expected) in [
            ("old-run", None),
            ("say-run", Some("say")),
            ("text-run", Some("text")),
        ] {
            let event = frames
                .iter()
                .find(|frame| {
                    frame["event"]["type"] == "run_started" && frame["event"]["run_id"] == run_id
                })
                .unwrap();
            assert_eq!(
                event["event"].get("reply_method").and_then(Value::as_str),
                expected
            );
            assert!(event.get("reply_method").is_none());
            cortexkit_role_llm_runner::live::LiveEvent::decode_strict(&event["event"]).unwrap();
        }
        sample("live-start", &json!(frames));

        if harness == host::PI {
            let session = f.runner.session(&reference).unwrap().unwrap();
            let surface = session_change::surface(&session);
            let names: Vec<_> = surface["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|tool| &tool["name"])
                .collect();
            f.runner
                .report_pi_tool_order(&reference, &json!({"generation":0,"names":names}), None)
                .await
                .unwrap();
        }
        let plan = reply(&f, &binding, "session.plan_view", json!({})).await;
        assert_eq!(
            plan.get("reply_method").and_then(Value::as_str),
            Some("say")
        );
        sample("plan-view-applied", &plan);
        {
            let queued = recovery_reads::LOCAL_BODIES.scope((), f.call(&binding, "session.refresh", json!({
                "plan":method_plan(worker_plan(), Some("text")), "generation":1, "policy":"immediately"
            }))).await.unwrap();
            assert_eq!(queued["accepted_generation"], 1, "{queued}");
            let plan = reply(&f, &binding, "session.plan_view", json!({})).await;
            assert_eq!(plan["reply_method"], "say");
            assert_eq!(plan["pending"]["generation"], 1);
            sample("plan-view-pending", &plan);
        }
        finish_reader_run(&f, &reference);
        let head = reply(&f, &binding, "session.head", json!({})).await;
        assert_eq!(head["last_run_state"]["state"], "completed", "{head}");
        assert_eq!(
            head.get("last_run_reply_method").and_then(Value::as_str),
            Some("text")
        );
        sample("head-ended", &head);
    }
}

fn assert_read_stamps(reply: &Value, messages: &str, display: bool) {
    let rows = reply[messages].as_array().unwrap();
    for (mid, _, _, _) in ENTRIES {
        let entry = rows
            .iter()
            .find(|entry| entry["mid"] == mid)
            .unwrap_or_else(|| panic!("missing {mid}: {reply}"));
        let shown = if display { &entry["row"] } else { entry };
        let method = match mid {
            "reader-say" => Some("say"),
            "reader-text" => Some("text"),
            _ => None,
        };
        assert_eq!(
            shown.get("reply_method").and_then(Value::as_str),
            method,
            "{entry}"
        );
        assert!(entry["message"].get("reply_method").is_none(), "{entry}");
    }
}

#[tokio::test]
async fn reply_method_a_turn_under_way_is_checked_for_its_answer_from_the_plan_change_on() {
    use crate::runner::store::tool_call_records::{CallState, ToolCallRecord};
    use cortexkit_role_llm_runner::answer_check::{AnswerCheck, PLAN_ANSWER_CHECK};
    use session_change::Riding;

    // What the turn did with the tool before the change, and the replies that count as answers.
    for (before, answers) in [
        (None, Some(json!([]))),
        (Some("done"), Some(json!(["reader-text"]))),
        (Some("unknown"), None),
        (Some("held"), None),
    ] {
        let f = fixture_for(host::CLAUDE_CODE);
        let binding = binding_on(host::CLAUDE_CODE);
        let reference = binding.session_ref().unwrap();
        f.host.in_place.store(true, Ordering::SeqCst);
        f.host.mid_run_apply.store(true, Ordering::SeqCst);
        let mut params = send("first prompt", "synthetic-admission");
        params["plan"] = method_plan(worker_plan(), None);
        f.call(&binding, "session.send", params).await.unwrap();
        f.handover_finished(&reference).await;
        seed_reader_rows(&f, &binding);
        if let Some(state) = before {
            let key = "reader-text/called".to_owned();
            let call = ToolCallRecord {
                call_key: key.clone(),
                tool_call_id: "called".into(),
                incarnation: "test".into(),
                provider: "aft".into(),
                tool_route: None,
                tool: "bash".into(),
                schema_pin: "test".into(),
                args_digest: "test".into(),
                args: None,
                execution_mode: None,
                scope: "{}".into(),
                deadline_at: u64::MAX / 2,
                state: CallState::Dispatched,
                outcome: None,
                provider_key: key,
                dispatches: 1,
                withdrawal: None,
                pre_tool: None,
            };
            assert!(f.runner.record_tool_call(&reference, &call).unwrap());
            f.runner
                .store
                .write(&reference, |tx| {
                    let set = "UPDATE harness_runner_tool_call SET state=?1";
                    tx.tx.execute(set, [state])
                })
                .unwrap();
        }
        f.provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), "System revision 1".into());
        let mut plan = method_plan(worker_plan(), Some("say"));
        plan[PLAN_ANSWER_CHECK] = json!(AnswerCheck::new("bash", "Please answer.").unwrap());
        let refresh = json!({"plan": plan, "generation": 1,
            "policy": cortexkit_role_llm_runner::rungs::ON_HISTORY_REBUILD});
        reply(&f, &binding, "session.refresh", refresh).await;
        f.runner
            .apply_mid_run(&reference, "text-run", "reader-text", Riding::History)
            .await
            .unwrap()
            .unwrap();
        let run = f
            .runner
            .store
            .snapshot(&reference, |tx| tx.run_state::<RunRecord>("text-run"))
            .unwrap()
            .unwrap();
        let run = json!(run);
        assert_eq!(run["reply_method_steps"][0]["reply_method"], "say", "{run}");
        assert_eq!(run["answered"].get("replies"), answers.as_ref(), "{run}");
    }
}

#[tokio::test]
async fn reply_method_claude_code_mid_run_capture() {
    use crate::bridge::shim_v4::{EventBatch, WindowIngest};
    use session_change::Riding;

    let f = fixture_for(host::CLAUDE_CODE);
    let binding = binding_on(host::CLAUDE_CODE);
    let reference = binding.session_ref().unwrap();
    f.host.in_place.store(true, Ordering::SeqCst);
    f.host.mid_run_apply.store(true, Ordering::SeqCst);
    let mut params = send("first prompt", "synthetic-admission");
    params["plan"] = method_plan(worker_plan(), Some("text"));
    f.call(&binding, "session.send", params).await.unwrap();
    f.handover_finished(&reference).await;
    seed_reader_rows(&f, &binding);

    let mut sub = recovery_reads::LOCAL_BODIES
        .scope((), f.runner.subscribe(&binding, &json!({"from":"start"})))
        .await
        .unwrap();
    let mut frames = f.runner.poll(&mut sub).unwrap();
    for (generation, method, anchor, mid) in [
        (1, Some("say"), "reader-text", "claude-after-apply"),
        (2, None, "claude-after-apply", "claude-after-clear"),
    ] {
        f.provider.texts.lock().unwrap().insert(
            "prefrontal-core".into(),
            format!("System revision {generation}"),
        );
        let accepted = reply(
            &f,
            &binding,
            "session.refresh",
            json!({
                "plan":method_plan(worker_plan(), method),"generation":generation,
                "policy":cortexkit_role_llm_runner::rungs::ON_HISTORY_REBUILD
            }),
        )
        .await;
        assert_eq!(accepted["accepted_generation"], generation, "{accepted}");
        let applied = f
            .runner
            .apply_mid_run(&reference, "text-run", anchor, Riding::History)
            .await
            .unwrap();
        assert_eq!(applied.unwrap().generation, generation);
        let head = reply(&f, &binding, "session.head", json!({})).await;
        assert_eq!(head["last_run_state"]["run_id"], "text-run");
        assert_eq!(
            head.get("last_run_reply_method").and_then(Value::as_str),
            method
        );
        let mut attached = recovery_reads::LOCAL_BODIES
            .scope(
                (),
                f.runner.subscribe(&binding, &json!({"from":head["head"]})),
            )
            .await
            .unwrap();
        let text = if method.is_some() {
            "Under the replacement method."
        } else {
            "Method now unknown."
        };
        f.runner.events(&reference, EventBatch { gap:false, batch:vec![
            json!({"kind":"control","event":{"type":"message_started","mid":mid}}),
            json!({"kind":"display","event":{"type":"text_delta","mid":mid,"part":"0","delta":text}}),
        ] }).await.unwrap();
        let attached = f.runner.poll(&mut attached).unwrap();
        assert!(
            attached.iter().any(|frame| frame["event"]["delta"] == text),
            "{attached:?}"
        );
        assert!(
            !attached.iter().any(|frame| frame["event"]["mid"] == anchor),
            "the previous reply is already stored: {attached:?}"
        );
        assert!(!attached
            .iter()
            .any(|frame| frame["event"]["type"] == "reply_method_changed"));
        let seen = f.runner.poll(&mut sub).unwrap();
        let change = seen
            .iter()
            .position(|f| f["event"]["type"] == "reply_method_changed")
            .unwrap();
        assert_eq!(
            seen[change]["event"].get("reply_method"),
            Some(&json!(method))
        );
        let words = seen
            .iter()
            .position(|f| f["event"]["delta"] == text)
            .unwrap();
        assert!(change < words, "{seen:?}");
        frames.extend(seen);
        capture(
            &format!("claude-code-mid-run-attach-{generation}.json"),
            &json!({"head":head,"frames":attached}),
        );
        f.runner
            .store
            .write(&reference, |tx| {
                let session: SessionRecord = tx.session()?.unwrap();
                append_reader_row(tx, &session, mid, "assistant", text, Some("text-run"))
            })
            .unwrap();
        // The fixture writes the row directly. Complete the same display handoff
        // as live intake so the next attach cannot replay these words as new.
        f.runner.finish_display(
            &reference,
            mid,
            &body(host::CLAUDE_CODE, mid, "assistant", text),
        );
    }
    finish_reader_run(&f, &reference);
    frames.extend(f.runner.poll(&mut sub).unwrap());
    capture("claude-code-mid-run-live.json", &json!(frames));
    let read = reply(
        &f,
        &binding,
        "session.read",
        json!({"limit":100,"include_reply_method":true}),
    )
    .await;
    for (mid, method) in [
        ("reader-text", Some("text")),
        ("claude-after-apply", Some("say")),
        ("claude-after-clear", None),
    ] {
        let entry = read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == mid)
            .unwrap();
        assert_eq!(
            entry.get("reply_method").and_then(Value::as_str),
            method,
            "{entry}"
        );
    }
    capture("claude-code-mid-run-read-opt-in.json", &read);
}
