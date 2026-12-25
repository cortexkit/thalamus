//! The conformance kit's cases for the read groups a Claude Code session declares
//! (`read_display_facts`, `finish_reason`, `run_usage`, `session_usage`), mirrored over
//! session files written as Claude Code writes them. Each test names the kit case whose
//! assertions it repeats.
use super::tool_calls::{call, ok, result, Script, Spent, SPENT};
use super::*;
use serde_json::json;

/// The members a read serves beside an entry only when display facts are asked for.
const FACTS: [&str; 7] = [
    "client_message_id",
    "sender",
    "tool_times",
    "completed_at",
    "created_at",
    "reasoning_summaries",
    "reply_model",
];

/// A turn whose one step calls three tools (one answered, one refused by its permission,
/// one the gate refused), then answers.
fn three_calls(user: &Value) -> Script {
    let mut script = Script::default();
    script
        .prompt(user)
        .reply(
            "msg_three",
            vec![
                call("toolu_first", json!({"n": 1})),
                call("toolu_second", json!({"n": 2})),
                call("toolu_third", json!({"n": 3})),
            ],
            vec![
                ok("toolu_first", "first"),
                (
                    result("toolu_second", "Permission denied", true),
                    super::tool_calls::denied(),
                ),
                (
                    result(
                        "toolu_third",
                        crate::claude_code::mcp::TOOL_NOT_SELECTED,
                        true,
                    ),
                    super::tool_calls::accepted(),
                ),
            ],
            "tool_use",
            SPENT,
        )
        .reply(
            "msg_three_last",
            vec![json!({"type":"text","text":"three"})],
            vec![],
            "end_turn",
            SPENT,
        );
    script
}

/// Kit cases `read_display_facts_default_absent` and `read_display_facts_opt_in_envelope`:
/// a read that doesn't ask for display facts carries none; one that asks serves the same
/// messages, byte for byte, with the facts beside them, the reply's calls' times in call
/// order, and nothing else changed.
#[tokio::test]
async fn display_facts_come_only_when_asked_and_leave_each_message_as_it_was() {
    let user = says("user", "facts when asked");
    let rig = Rig::new(&three_calls(&user).text()).await;
    own_turn(&rig, &user, "facts-asked-run");
    rig.catch_up().await;
    let plain = rig
        .call("session.read", json!({"from_ordinal": 0, "limit": 100}))
        .await;
    let decorated = rig
        .call(
            "session.read",
            json!({"from_ordinal": 0, "limit": 100, "include_display_facts": true}),
        )
        .await;
    let plain = plain["messages"].as_array().unwrap();
    let decorated = decorated["messages"].as_array().unwrap();
    assert!(!plain.is_empty());
    for entry in plain {
        for member in FACTS {
            assert!(entry.get(member).is_none(), "{member} unasked: {entry}");
        }
    }
    assert_eq!(plain.len(), decorated.len());
    let mut calls = None;
    for (plain, decorated) in plain.iter().zip(decorated) {
        assert_eq!(plain["mid"], decorated["mid"]);
        assert_eq!(
            plain["message"].to_string(),
            decorated["message"].to_string()
        );
        if decorated["mid"] == "msg_three" {
            calls = Some(decorated["tool_times"].clone());
        }
        let mut envelope = decorated.clone();
        for member in FACTS {
            envelope.as_object_mut().unwrap().remove(member);
        }
        assert_eq!(&envelope, plain, "only facts were added");
    }
    let calls = calls.expect("the reply with the calls");
    let ids: Vec<&str> = calls
        .as_array()
        .unwrap()
        .iter()
        .map(|time| time["tool_call_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["toolu_first", "toolu_second", "toolu_third"]);
}

/// Kit case `read_display_facts_completed_at`: a reply carries when it was completed, a
/// prompt doesn't. Claude Code keeps no creation time a read could serve beside a
/// message, so no `created_at` is served rather than one taken from another clock.
#[tokio::test]
async fn a_reply_carries_its_completion_time_and_a_prompt_none() {
    let user = says("user", "when was it done");
    let mut script = Script::default();
    script.prompt(&user).reply(
        "msg_timed",
        vec![json!({"type":"text","text":"done now"})],
        vec![],
        "end_turn",
        SPENT,
    );
    let rig = Rig::new(&script.text()).await;
    own_turn(&rig, &user, "timed-run");
    rig.catch_up().await;
    let read = rig
        .call(
            "session.read",
            json!({"from_ordinal": 0, "limit": 100, "include_display_facts": true}),
        )
        .await;
    let entries = read["messages"].as_array().unwrap();
    let reply = entries
        .iter()
        .find(|entry| entry["mid"] == "msg_timed")
        .expect("the reply");
    assert!(reply["completed_at"].is_u64(), "{reply}");
    let users: Vec<&Value> = entries
        .iter()
        .filter(|entry| entry["message"]["role"] == "user")
        .collect();
    assert!(!users.is_empty());
    for entry in users {
        assert!(entry.get("completed_at").is_none(), "{entry}");
    }
    for entry in entries {
        assert!(entry.get("created_at").is_none(), "{entry}");
    }
}

/// The finish the contract normalizes Claude Code's `stop_reason` `raw` to.
fn finish_of(raw: &str) -> Value {
    let source = store::entry_codec::for_harness(crate::runner::host::CLAUDE_CODE)
        .unwrap()
        .finish_source()
        .expect("Claude Code names a finish source");
    serde_json::to_value(
        cortexkit_role_llm_runner::finish::normalize(source, Some(raw), false)
            .expect("Claude Code's finish source is the contract's"),
    )
    .unwrap()
}

/// Kit cases `finish_reason_last_model_step` and `finish_reason_provider_limit`: a run's
/// finish is its last model step's, normalized (a tool step then an answer finishes as
/// the answer did), on `run.result` and `run.status` alike; an answer the provider cut at
/// its length limit finishes `length`.
#[tokio::test]
async fn a_runs_finish_is_its_last_model_steps() {
    for (case, steps) in [
        ("tool-then-answer", vec!["tool_use", "end_turn"]),
        ("cut", vec!["max_tokens"]),
    ] {
        let user = says("user", &format!("finish {case}"));
        let mut script = Script::default();
        script.prompt(&user);
        for (at, stop) in steps.iter().enumerate() {
            let mid = format!("msg_{case}_{at}");
            if *stop == "tool_use" {
                let id = format!("toolu_{case}");
                script.reply(
                    &mid,
                    vec![call(&id, json!({}))],
                    vec![ok(&id, "ok")],
                    stop,
                    SPENT,
                );
            } else {
                script.reply(
                    &mid,
                    vec![json!({"type":"text","text":"the final answer"})],
                    vec![],
                    stop,
                    SPENT,
                );
            }
        }
        let rig = Rig::new(&script.text()).await;
        let run = format!("finish-{case}");
        own_turn(&rig, &user, &run);
        rig.catch_up().await;
        let expected = finish_of(steps.last().unwrap());
        if *steps.last().unwrap() == "max_tokens" {
            assert_eq!(expected, json!("length"));
        }
        for op in ["run.result", "run.status"] {
            let answer = rig.call(op, json!({"run_id": run})).await;
            assert_eq!(answer["finish"], expected, "{case}: {op}: {answer}");
        }
    }
}

/// Kit case `run_usage_counts_reported_steps`: a run's usage adds up each of its steps'
/// reported counts once (input, cache reads, cache writes, output), counts two steps and
/// none unreported, names the model, and carries reasoning tokens only when a step's
/// response reported them, as the gateway saw it; `run.status` of the ended run says the
/// same as `run.result`. Claude Code writes `output_tokens_details.thinking_tokens` beside
/// every answer, 0 when the response reported none, so that member never counts.
#[tokio::test]
async fn a_runs_usage_adds_each_reported_step_once() {
    use crate::claude_code::gateway::{GatewaySessions, Usage};
    for (written, reported) in [(Some(0), None), (Some(7), Some(7)), (Some(7), None)] {
        let user = says("user", &format!("spend {written:?} {reported:?}"));
        let mut script = Script::default();
        script
            .prompt(&user)
            .reply(
                "msg_spend_call",
                vec![call("toolu_spend", json!({}))],
                vec![ok("toolu_spend", "spent")],
                "tool_use",
                Spent(11, 101, 7, 13, Some(0)),
            )
            .reply(
                "msg_spend_answer",
                vec![json!({"type":"text","text":"spent"})],
                vec![],
                "end_turn",
                Spent(17, 211, 3, 19, written),
            );
        let rig = Rig::new(&script.text()).await;
        // What the gateway saw each response report.
        let gateway = rig.host.as_ref() as &dyn GatewaySessions;
        for (message, reasoning) in [("msg_spend_call", None), ("msg_spend_answer", reported)] {
            let usage = Usage {
                reasoning_tokens: reasoning,
                ..Usage::default()
            };
            gateway.response_usage(&rig.reference(), message, &usage);
        }
        own_turn(&rig, &user, "spend-run");
        rig.catch_up().await;
        let result = rig.call("run.result", json!({"run_id": "spend-run"})).await;
        let usage = &result["usage"];
        for (member, count) in [
            ("steps", 2),
            ("unreported_steps", 0),
            ("input_tokens", 28),
            ("cached_input_tokens", 312),
            ("cache_write_tokens", 10),
            ("output_tokens", 32),
        ] {
            assert_eq!(usage[member], count, "{member}: {usage}");
        }
        match reported {
            None => assert!(usage.get("reasoning_tokens").is_none(), "{usage}"),
            Some(reasoning) => assert_eq!(usage["reasoning_tokens"], reasoning, "{usage}"),
        }
        assert!(
            usage["by_model"]
                .as_array()
                .is_some_and(|models| !models.is_empty()),
            "{usage}"
        );
        let status = rig.call("run.status", json!({"run_id": "spend-run"})).await;
        assert_eq!(status["usage"], *usage);
    }
}

/// Kit cases `session_usage_sums_runs_since_first` and
/// `session_usage_unknown_fields_absent`: the session's usage counts every run since its
/// first, each run's counts added once, and leaves out a count no step reported. Its third
/// case, `session_usage_rewind_never_decreases`, is
/// `one_provider_id_with_a_new_body_rewrites_once_and_keeps_call_keys_and_usage`: a
/// rewrite raises the history version and leaves the session's usage as it was.
#[tokio::test]
async fn the_sessions_usage_adds_every_run_since_its_first() {
    let first = says("user", "first run");
    let second = says("user", "second run");
    let mut script = Script::default();
    script
        .prompt(&first)
        .reply(
            "msg_first_answer",
            vec![json!({"type":"text","text":"one"})],
            vec![],
            "end_turn",
            Spent(11, 101, 7, 13, None),
        )
        .prompt(&second)
        .reply(
            "msg_second_answer",
            vec![json!({"type":"text","text":"two"})],
            vec![],
            "end_turn",
            Spent(17, 211, 3, 19, None),
        );
    let rig = Rig::new(&script.text()).await;
    own_turn(&rig, &first, "usage-first");
    own_turn(&rig, &second, "usage-second");
    rig.catch_up().await;
    let mut runs = Vec::new();
    for run in ["usage-first", "usage-second"] {
        let usage = rig.call("run.result", json!({"run_id": run})).await["usage"].clone();
        assert!(
            usage["steps"].as_u64().is_some_and(|n| n > 0),
            "{run}: {usage}"
        );
        runs.push(usage);
    }
    let head = rig.call("session.head", json!({})).await;
    let usage = &head["usage"];
    assert_eq!(usage["since"], "usage-first", "{usage}");
    for member in [
        "steps",
        "unreported_steps",
        "input_tokens",
        "cached_input_tokens",
        "cache_write_tokens",
        "output_tokens",
    ] {
        let sum = runs[0][member].as_u64().unwrap() + runs[1][member].as_u64().unwrap();
        assert_eq!(usage[member], sum, "{member}: {usage}");
    }
    assert!(usage.get("reasoning_tokens").is_none(), "{usage}");
    for model in usage["by_model"].as_array().unwrap() {
        assert!(model.get("reasoning_tokens").is_none(), "{model}");
    }
}

#[tokio::test]
async fn completed_claude_run_with_no_attributed_rows_has_an_empty_assistant() {
    let rig = Rig::new("").await;
    let reference = rig.reference();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let run_id = "no-attributed-reply";
    let mut run: RunRecord = serde_json::from_value(json!({"run_id": run_id,
        "lineage":session.lineage, "send_id":"", "state":"active", "started_at":1_000,
        "start_message":"prompt-before-host-rewrite"}))
    .unwrap();
    rig.runner
        .store
        .write(&reference, |tx| tx.put_run_state(run_id, &run))
        .unwrap();
    run.state = "completed".into();
    run.ended_at = Some(2_000);
    rig.runner
        .store
        .write(&reference, |tx| tx.put_run_state(run_id, &run))
        .unwrap();

    let result = rig.call("run.result", json!({"run_id":run_id})).await;
    assert_eq!(result["final_message"]["text"], "", "{result}");
    let read = rig
        .call("session.read", json!({"from_ordinal":1,"limit":50}))
        .await;
    let entry = &read["messages"][0];
    assert_eq!(result["final_message"]["mid"], entry["mid"], "{read}");
    assert_eq!(
        result["final_message"]["ordinal"], entry["ordinal"],
        "{read}"
    );
    assert_eq!(entry["role"], "assistant", "{read}");
}

/// A terminal record written before any of its rows were taken in is not evidence that the
/// host had no reply. Intake attributes the real reply to the run without an empty stand-in.
#[tokio::test]
async fn a_run_sealed_before_intake_writes_no_empty_answer() {
    let user = says("user", "seal before intake");
    let mut script = Script::default();
    script.prompt(&user).reply(
        "msg_before_intake",
        vec![json!({"type":"text","text":"real reply"})],
        vec![],
        "end_turn",
        SPENT,
    );
    let rig = Rig::new("").await;
    own_turn(&rig, &user, "sealed-before-intake");
    assert!(!rig
        .runner
        .stored_mids(&rig.reference())
        .unwrap()
        .iter()
        .any(|mid| mid.starts_with("thalamus-final-")));
    let lines: Vec<String> = script.text().lines().map(str::to_owned).collect();
    rig.append(&lines);
    rig.catch_up().await;
    let result = rig
        .call("run.result", json!({"run_id":"sealed-before-intake"}))
        .await;
    assert_eq!(result["final_message"]["mid"], "msg_before_intake");
    assert_eq!(result["usage"]["steps"], 1);
    assert_eq!(result["usage"]["unreported_steps"], 0);
    let read = rig
        .call("session.read", json!({"from_ordinal":1,"limit":50}))
        .await;
    assert!(!read["messages"].as_array().unwrap().iter().any(|entry| {
        entry["mid"]
            .as_str()
            .is_some_and(|mid| mid.starts_with("thalamus-final-"))
    }));
}

/// If a real reply arrives after the empty stand-in, the real reply becomes the answer.
/// The stand-in stays as an empty history entry but is not another model step.
#[tokio::test]
async fn a_late_real_reply_supersedes_the_empty_answer_without_adding_usage() {
    let user = says("user", "late reply");
    let mut initial = Script::default();
    initial.prompt(&user);
    let rig = Rig::new(&initial.text()).await;
    own_fact_turn(&rig, &user);
    rig.catch_up().await;
    let run_id = "facts-run";
    rig.runner
        .store
        .write(&rig.reference(), |tx| {
            let mut run: RunRecord = tx.run_state(run_id)?.unwrap();
            run.state = "completed".into();
            run.ended_at = Some(2_000);
            tx.put_run_state(run_id, &run)
        })
        .unwrap();
    let sealed = rig.call("run.result", json!({"run_id":run_id})).await;
    assert!(
        sealed["final_message"]["mid"]
            .as_str()
            .is_some_and(|mid| mid.starts_with("thalamus-final-")),
        "{sealed}"
    );
    assert_eq!(sealed["usage"]["steps"], 0);
    assert_eq!(sealed["usage"]["unreported_steps"], 0);

    let late = json!({"type":"assistant","timestamp":"2026-01-01T00:00:02.000Z",
        "requestRef":"request-1",
        "message":{"id":"msg_late_real_reply","role":"assistant","model":"claude-haiku-5-5",
            "content":[{"type":"text","text":"late but real"}],"stop_reason":"end_turn",
            "usage":{"input_tokens":10,"cache_read_input_tokens":0,
                "cache_creation_input_tokens":0,"output_tokens":2}}});
    let lines = vec![late.to_string()];
    rig.append(&lines);
    rig.catch_up().await;
    let result = rig.call("run.result", json!({"run_id":run_id})).await;
    assert_eq!(result["final_message"]["mid"], "msg_late_real_reply");
    assert_eq!(result["final_message"]["text"], "late but real");
    assert_eq!(result["usage"]["steps"], 1, "{result}");
    assert_eq!(result["usage"]["unreported_steps"], 0, "{result}");
    assert_eq!(result["usage"]["input_tokens"], 10);
    assert_eq!(result["usage"]["output_tokens"], 2);
    let head = rig.call("session.head", json!({})).await;
    assert_eq!(head["usage"]["steps"], 1, "{head}");
    assert_eq!(head["usage"]["unreported_steps"], 0, "{head}");

    let read = rig
        .call("session.read", json!({"from_ordinal":1,"limit":50}))
        .await;
    let entries = read["messages"].as_array().unwrap();
    let empty = entries
        .iter()
        .find(|entry| {
            entry["mid"]
                .as_str()
                .is_some_and(|mid| mid.starts_with("thalamus-final-"))
        })
        .expect("the empty entry stays readable before the late reply");
    let real = entries
        .iter()
        .find(|entry| entry["mid"] == "msg_late_real_reply")
        .unwrap();
    assert!(empty["ordinal"].as_u64() < real["ordinal"].as_u64());
    assert_eq!(empty["message"]["content"], json!([]));
}
