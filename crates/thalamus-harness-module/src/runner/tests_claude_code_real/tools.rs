//! Plan changes to a Claude Code session's tools, on real Claude Code: the MCP
//! server tells the running process its tools changed and Claude Code asks for them again,
//! so an added tool runs with no restart; a process that doesn't ask, or whose first
//! request of the run shows it didn't take the change, is started again with `--resume`
//! on the right tools; a required change that can't be put on the process ends the run
//! `host_relaunch_failed` with nothing sent on the tools it replaces.
use super::compaction::raw_bodies;
use super::rendering::{carrying, changed_plan, system_texts, tool_names, CHANGED_TEXT};
use super::{model, plan, plan_with, settle, Rig, SYSTEM};
use crate::claude_code::gateway::{FORWARDED, HELD};
use crate::claude_code::host::{FAILED_RELAUNCHES, STALE_LISTS, SUPPRESSED_RELISTS};
use cortexkit_role_llm_runner::errors::run_error_classes::HOST_RELAUNCH_FAILED;
use serde_json::{json, value::RawValue, Value};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_runs_a_tool_with_a_dot_in_its_name() {
    let rig = Rig::start_with(
        "cc-dotted-tool",
        None,
        &json!({"cc-dotted":[
            {"tools":[{"name":"mcp__thalamus__probe_search_code_HuyCFG","input":{}}]},
            {"text":"Done."}
        ]}),
    )
    .await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-dotted-tool");
    let mut plan = plan();
    rig.provider.probe_tools(
        &mut plan,
        "prefrontal-core",
        &["probe.search_code", "probe_search_code"],
    );
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "probe.search_code".into()),
        json!({"content":[{"type":"text","text":"THE_DOTTED_TOOL_RAN"}]}),
    );
    let run = rig
        .start_run(
            &binding,
            json!({"prompt":"[[script:cc-dotted]] DOTTED_TOOL_PROBE",
        "send_id":"dotted","plan":plan,"model":model()}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 90).await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = carrying(&rig, "DOTTED_TOOL_PROBE");
    for name in ["probe_search_code_HuyCFG", "probe_search_code"] {
        assert!(
            requests.iter().any(|request| request["tools"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|tool| tool["name"] == name)),
            "{requests:?}"
        );
    }
    assert!(
        requests.iter().any(|request| result_texts(request)
            .iter()
            .any(|text| text == "THE_DOTTED_TOOL_RAN")),
        "{requests:?}"
    );
    let calls = rig
        .call(&binding, "run.tool_calls", json!({"run_id": run}))
        .await;
    assert_eq!(calls["calls"][0]["name"], "probe.search_code", "{calls}");
}

/// A provider's program-only data must not change, or appear in, any request to the model.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.354 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_program_only_data_never_reaches_the_model() {
    let rig = Rig::start_with(
        "cc-program-only-data",
        None,
        &json!({"program-data":[
            {"text":"Calling echo", "tools":[{"name":"mcp__thalamus__echo","input":{"text":"hi"}}]},
            {"text":"Done."}
        ]}),
    )
    .await;
    let _gateway = rig.through_gateway().await;
    let mut seen = crate::program_only_data::Seen::default();
    for case in crate::program_only_data::cases() {
        rig.provider.tool_replies.lock().unwrap().insert(
            ("prefrontal-core".into(), "echo".into()),
            case.reply.clone(),
        );
        let binding = rig.binding(&format!("cc-{}", case.name));
        let prompt = format!("program data case {}", case.name);
        let run_id = rig
            .start_run(
                &binding,
                json!({"prompt":format!("[[script:program-data]] {prompt}"),
                    "send_id":"program-data","model":model(),"plan":plan()}),
            )
            .await;
        let status = settle(&rig.runner, &binding, &run_id, 90).await;
        assert_eq!(status["state"], "completed", "{}: {status}", case.name);
        let requests = carrying(&rig, &prompt);
        let results: Vec<_> = requests
            .iter()
            .flat_map(|request| {
                crate::runner::test_fakes::model_tool_results(&json!({"body":request}), true)
            })
            .collect();
        let [result] = results.as_slice() else {
            panic!("{}: expected one tool result: {results:?}", case.name);
        };
        seen.check(&case, &requests, result);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_tool_routes_reach_the_model() {
    let rig = Rig::start_with("real-claude-code-tool-routes", None, &json!({
        "cc-routes":[
            {"text":"Calling echo", "tools":[{"name":"mcp__thalamus__echo","input":{"text":"hi","machine":"workstation"}}]},
            {"text":"Echo answered."}
        ]
    })).await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-tool-routes");
    let mut plan = plan();
    rig.provider.routed_tool(
        &mut plan,
        "prefrontal-core",
        "echo",
        &["prefrontal-core:knowhow.read/v1"],
    );
    let run_id = rig.start_run(&binding,json!({
        "prompt":"[[script:cc-routes]] route test", "send_id":"routed", "model":model(), "plan":plan
    })).await;
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    rig.provider
        .assert_routed_tool_call("echo", json!({"text":"hi"}));
    let requests = carrying(&rig, "route test");
    assert!(
        requests.iter().any(
            |request| request["tools"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|tool| {
                    tool["name"] == "echo"
                        && tool["input_schema"]["properties"]["machine"]
                            == json!({"type":"string","description":"Computer to run on"})
                })
        ),
        "{requests:?}"
    );
    assert!(
        requests.iter().any(|request| result_texts(request)
            .last()
            .is_some_and(|text| text == "Ran on workstation.")),
        "{requests:?}"
    );
    let calls = rig
        .call(&binding, "run.tool_calls", json!({"run_id":run_id}))
        .await;
    assert_eq!(
        calls["calls"][0]["tool_route"]["value"], "workstation",
        "{calls}"
    );
    let describe = rig.call(&binding, "role.describe", json!({})).await;
    crate::runner::test_fakes::record_tool_routes_sample(
        "role-describe-claude-code.json",
        &describe,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.352 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_tool_result_sends_only_model_facing_content() {
    const MODEL_TEXT: &str = "MODEL_FACING_ECHO_TEXT";
    const CODE_ONLY: &str = "CODE_PROGRAM_ONLY_STRUCTURED_CONTENT";
    let rig = Rig::start_with("real-claude-code-model-facing-tool-result", None, &json!({
        "cc-model-facing":[
            {"text":"Calling echo", "tools":[{"name":"mcp__thalamus__echo","input":{"text":"hi"}}]},
            {"text":"Echo answered."}
        ]
    }))
    .await;
    let _gateway = rig.through_gateway().await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        json!({"content":[{"type":"text","text":MODEL_TEXT}],
            "structuredContent":{"program_only":CODE_ONLY}}),
    );
    let binding = rig.binding("cc-model-facing-tool-result");
    let run_id = rig.start_run(&binding,json!({
        "prompt":"[[script:cc-model-facing]] model-facing tool result", "send_id":"model-facing",
        "model":model(), "plan":plan()
    })).await;
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = carrying(&rig, "model-facing tool result");
    assert!(
        requests.iter().any(|request| result_texts(request)
            .last()
            .is_some_and(|text| text == MODEL_TEXT)),
        "the model did not receive the text: {requests:?}"
    );
    assert!(
        !requests
            .iter()
            .any(|request| request.to_string().contains(CODE_ONLY)),
        "structured content reached the model: {requests:?}"
    );
}

/// The stand-in's plans for the tool a change adds: `cc-shout` calls it, then answers.
fn plans() -> Value {
    json!({
        "cc-shout": [
            {"text": "Calling shout.", "tools": [{"name": "mcp__thalamus__shout", "input": {"text": "hi"}}]},
            {"text": "Shout answered."},
        ],
        "cc-revision": [
            {"text": "Calling the revised echo.", "tools": [{"name": "mcp__thalamus__echo", "input": {"text": "hi", "revision": "B"}}]},
            {"text": "Revised echo answered."},
        ],
    })
}

/// The texts of the tool results `request` sends.
pub(super) fn result_texts(request: &Value) -> Vec<String> {
    let mut texts = Vec::new();
    for message in request["messages"].as_array().into_iter().flatten() {
        for block in message["content"].as_array().into_iter().flatten() {
            if block["type"] != "tool_result" {
                continue;
            }
            match &block["content"] {
                Value::String(text) => texts.push(text.clone()),
                Value::Array(items) => texts.extend(
                    items
                        .iter()
                        .filter_map(|item| item["text"].as_str().map(str::to_owned)),
                ),
                _ => {}
            }
        }
    }
    texts
}

/// A rig whose stand-in also scripts [`plans`], and whose provider answers `shout`.
async fn rig(label: &str, hook: Option<&str>) -> Rig {
    let rig = Rig::start_with(label, hook, &plans()).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "shout".into()),
        json!({"content": [{"type": "text", "text": "SHOUT: HI"}]}),
    );
    rig
}

impl Rig {
    /// Change the session's plan to `changed_plan(tools)`, whose system text is
    /// [`CHANGED_TEXT`], under `policy`, `required` or not, as generation 1. A change
    /// that waits for its reconcile point carries the owner's note on the system text.
    async fn refresh(
        &self,
        binding: &super::super::Binding,
        tools: &[&str],
        policy: &str,
        required: bool,
    ) {
        self.provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), CHANGED_TEXT.into());
        let mut params = json!({"plan": changed_plan(tools), "policy": policy, "generation": 1,
            "required": required});
        // A change that waits for its reconcile point tells the model of its system text.
        if policy == "notes_until_rebuild" {
            params["system_note"] = json!("The plan's system text changed.");
        }
        let reply = self.call(binding, "session.refresh", params).await;
        assert_eq!(reply["accepted_generation"], 1, "{reply}");
    }

    /// How many calls of `tool` reached the plan's provider.
    fn provider_calls(&self, tool: &str) -> usize {
        self.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == tool)
            .count()
    }

    /// Wait until the run that send `send_id` starts is a run other than `earlier`, and
    /// has ended: answers its status.
    async fn redelivered(
        &self,
        binding: &super::super::Binding,
        send_id: &str,
        earlier: &Value,
    ) -> Value {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(180);
        loop {
            let status = self
                .call(binding, "session.send_status", json!({"send_id": send_id}))
                .await;
            if !status["run_id"].is_null() && status["run_id"] != *earlier {
                let run = settle(&self.runner, binding, &status["run_id"], 120).await;
                if run["state"] != "pending" {
                    return run;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the send was never delivered again: {status}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
    }
}

/// Claude Code keeps its saved schema after a relist, but does not validate calls
/// against it: the gateway can offer the new required field and the call reaches MCP.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_passes_inputs_its_restored_tool_schema_does_not_allow() {
    let rig = rig("real-claude-code-stale-schema-input", None).await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-stale-schema-input");
    let original = json!({"type": "object", "properties": {"text": {"type": "string"}},
        "required": ["text"], "additionalProperties": false});
    let key = ("prefrontal-core".into(), "echo".into());
    rig.provider
        .tool_schemas
        .lock()
        .unwrap()
        .insert(key.clone(), original.clone());
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] first run", "send_id": "first",
        "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let revised = json!({"type": "object", "properties": {"text": {"type": "string"}, "revision": {"type": "string"}},
        "required": ["text", "revision"], "additionalProperties": false});
    rig.provider
        .tool_schemas
        .lock()
        .unwrap()
        .insert(key, revised.clone());
    rig.refresh(&binding, &["echo"], "immediately", false).await;
    let second = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-revision]] revised input", "send_id": "second"}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    let requests = carrying(&rig, "revised input");
    assert_eq!(
        requests[0]["tools"][0]["input_schema"], revised,
        "the model gets the applied schema"
    );
    let calls: Vec<Value> = rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["name"] == "echo")
        .map(|(_, body)| body.clone())
        .collect();
    assert!(
        calls
            .iter()
            .any(|call| call["arguments"]["revision"] == "B"),
        "the revised call never reached MCP: {calls:?}; requests: {requests:?}"
    );
}

async fn changed_definition_at_next_run(add_compaction: bool, add_tool: bool) {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    use std::sync::Arc;

    let label = if add_compaction {
        "compaction"
    } else if add_tool {
        "mixed"
    } else {
        "tools"
    };
    let rig = rig(&format!("real-claude-code-definition-{label}"), None).await;
    let mc = Arc::new(Mc::default());
    attach_to_runner(&rig.runner, &rig.store, &mc);
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding(&format!("cc-definition-{label}"));
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] first run", "send_id": "first",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(mc.calls_to("compaction.setup").is_empty());
    let reference = binding.session_ref().unwrap();
    let starts = rig.host.process_starts(&reference);
    assert!(rig.runner.stored_floor(&reference).is_none());
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let before = rig
        .runner
        .store
        .snapshot(&reference, |tx| {
            tx.newest_assistant_entry(&session.lineage, None)
        })
        .unwrap()
        .expect("the first run's answer");

    const DESCRIPTION: &str = "Echo with the refreshed plan's definition.";
    rig.provider.tool_descriptions.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        DESCRIPTION.into(),
    );
    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), CHANGED_TEXT.into());
    let names = if add_tool {
        vec!["echo", "shout"]
    } else {
        vec!["echo"]
    };
    let mut changed = changed_plan(&names);
    if add_compaction {
        changed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    }
    let refresh = rig
        .call(
            &binding,
            "session.refresh",
            json!({"plan": changed, "policy": "immediately", "generation": 1}),
        )
        .await;
    assert_eq!(refresh["accepted_generation"], 1, "{refresh}");
    let waiting = rig.runner.session(&reference).unwrap().unwrap();
    assert_eq!(waiting.baseline.applied_generation, 0, "not verified yet");
    assert!(waiting.change.pending.is_some());

    let script = if add_tool { "cc-shout" } else { "cc-echo" };
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": format!("[[script:{script}]] refreshed run"), "send_id": "second"}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 180).await;
    let held: Vec<Value> = crate::claude_code::gateway::HELD
        .lock()
        .unwrap()
        .iter()
        .filter(|(session, _)| *session == reference)
        .map(|(_, body)| serde_json::from_slice(body).unwrap())
        .collect();
    assert_eq!(
        status["state"], "completed",
        "{status}; held requests: {held:?}"
    );
    assert!(held.is_empty(), "a run was cut: {held:?}");
    assert_eq!(
        rig.host.process_starts(&reference),
        starts,
        "a definition change needs no process restart"
    );
    let send = rig
        .call(
            &binding,
            "session.send_status",
            json!({"send_id": "second"}),
        )
        .await;
    assert_eq!(send["run_id"], run, "the send was redelivered: {send}");
    let session = rig.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.baseline.applied_generation, 1);
    assert!(
        session.change.pending.is_none(),
        "{:?}",
        session.change.pending
    );
    let floor = rig
        .runner
        .stored_floor(&reference)
        .expect("the changed definition moves the signed floor");
    assert_eq!((floor.through_mid, floor.through_ordinal), before);
    let requests = carrying(&rig, "refreshed run");
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(
        requests[0]["tools"], requests[1]["tools"],
        "definitions stay frozen within the run"
    );
    for request in requests {
        assert_eq!(tool_names(&request), names, "{request}");
        assert_eq!(request["tools"][0]["description"], DESCRIPTION, "{request}");
        assert!(system_texts(&request)
            .iter()
            .any(|text| text == CHANGED_TEXT));
    }
    if add_tool {
        assert_eq!(rig.provider_calls("shout"), 1);
    } else {
        assert_eq!(rig.provider_calls("echo"), 2);
    }
    if add_compaction {
        let setups = mc.calls_to("compaction.setup");
        assert!(!setups.is_empty(), "the added provider got no Setup");
        assert_eq!(setups[0]["params"]["model"], model(), "{setups:?}");
    }
}

/// The gateway replaces a kept tool's saved definition with the applied plan's at the
/// next run boundary. The original run completes without a restart or redelivery.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_applies_changed_tool_definitions_at_the_next_run() {
    changed_definition_at_next_run(false, false).await;
}

/// A compaction item added with changed tool definitions applies with the same plan,
/// and its provider gets Setup on that next run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_applies_changed_tool_definitions_and_added_compaction_at_the_next_run() {
    changed_definition_at_next_run(true, false).await;
}

/// A retained definition change and an added tool apply together without a relaunch;
/// neither the old definition nor a partial tool set reaches the next run's model.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_applies_changed_tool_definitions_and_added_tool_without_a_relaunch() {
    changed_definition_at_next_run(false, true).await;
}

/// An added tool reaches the running process through `list_changed`: at the next run's
/// start Claude Code asks for its tools again, the run's first request offers the added
/// tool, and the model's call of it runs in the module's tool lane and returns its result,
/// all with the process Claude Code ran before the change.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_takes_an_added_tool_without_a_relaunch() {
    let rig = rig("real-claude-code-tool-added", None).await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-tool-added");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] first run", "send_id": "first",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let starts = rig.host.process_starts(&reference);
    rig.refresh(&binding, &["echo", "shout"], "immediately", false)
        .await;

    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-shout]] second run", "send_id": "second"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        rig.host.process_starts(&reference),
        starts,
        "Claude Code was started again"
    );
    assert_eq!(rig.provider_calls("shout"), 1, "shout ran in the lane");
    let second = carrying(&rig, "second run");
    assert_eq!(second.len(), 2, "{second:?}");
    for request in &second {
        let names = tool_names(request);
        assert!(names.contains(&"shout".to_owned()), "{names:?}");
        assert!(
            system_texts(request)
                .iter()
                .any(|text| text == CHANGED_TEXT),
            "the change's system text goes with its tools: {request}"
        );
        // With deferred tool loading off (`ENABLE_TOOL_SEARCH=false`, set for every process
        // so Claude Code's 400 repairs can't change a request's tools), the added tool goes
        // straight into the tool list, and Claude Code sends no separate addition message.
        assert!(
            !request.to_string().contains("tool_addition"),
            "an addition message was sent with deferred tools off: {request}"
        );
        assert!(
            !request.to_string().contains("mcp__thalamus__"),
            "the model reads a tool by Claude Code's name: {request}"
        );
    }
    assert!(
        second[1].to_string().contains("SHOUT: HI"),
        "the model read shout's result: {}",
        second[1]
    );
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    assert!(baseline["baseline"].get("pending").is_none(), "{baseline}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_removes_then_adds_a_tool_without_relaunch_and_resumes_with_same_tools() {
    let label = "cc-remove-then-add-tool";
    let script = json!({"hold-after-add": [{"text":"Done.","hold":60,
        "hold_file":"{out}/release-after-add"}]});
    let mut rig = Rig::start_with(label, None, &script).await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding(label);
    let reference = binding.session_ref().unwrap();
    let opening = rig
        .turn(
            &binding,
            json!({"prompt":"[[script:plain]] open with three tools","send_id":"open",
                "model":model(),"plan":plan_with(&["echo", "knowhow", "shout"])}),
        )
        .await;
    assert_eq!(opening["state"], "completed", "{opening}");
    let opened = raw_bodies(&rig);
    assert_eq!(opened.len(), 1);
    let request: Value = serde_json::from_str(&opened[0]).unwrap();
    assert_eq!(tool_names(&request), ["echo", "knowhow", "shout"]);
    assert_eq!(rig.host.process_starts(&reference), 1);

    let refresh = |tools: &[&str], generation: u64| {
        json!({"plan":plan_with(tools),"generation":generation,
            "policy":"immediately","required":false})
    };
    let accepted = rig
        .call(
            &binding,
            "session.refresh",
            refresh(&["echo", "knowhow"], 1),
        )
        .await;
    assert_eq!(accepted["accepted_generation"], 1, "{accepted}");
    let removed = rig
        .turn(
            &binding,
            json!({"prompt":"[[script:plain]] run after removal","send_id":"remove"}),
        )
        .await;
    assert_eq!(removed["state"], "completed", "{removed}");
    let request = rig.wait_for_request("run after removal").await;
    assert_eq!(tool_names(&request), ["echo", "knowhow"]);
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    assert_eq!(rig.host.process_starts(&reference), 1, "removal relaunched");

    let accepted = rig
        .call(
            &binding,
            "session.refresh",
            refresh(&["echo", "find_note", "knowhow"], 2),
        )
        .await;
    assert_eq!(accepted["accepted_generation"], 2, "{accepted}");

    rig.runner.set_resume_after_restart(true);
    let due_at = raw_bodies(&rig).len();
    let run = rig
        .start_run(
            &binding,
            json!({"prompt":"[[script:hold-after-add]] run after addition","send_id":"add"}),
        )
        .await;
    let request = rig.wait_for_request("run after addition").await;
    assert_eq!(
        rig.host.process_starts(&reference),
        1,
        "addition relaunched"
    );
    assert_eq!(tool_names(&request), ["echo", "find_note", "knowhow"]);
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 2, "{baseline}");
    assert!(baseline["baseline"].get("pending").is_none(), "{baseline}");
    assert!(
        !HELD
            .lock()
            .unwrap()
            .iter()
            .any(|(session, _)| session == &reference),
        "the gateway held a request during the tool changes"
    );
    {
        let forwarded = FORWARDED.lock().unwrap();
        let written_tools: Vec<_> = forwarded
            .iter()
            .filter(|(session, _, _)| session == &reference)
            .map(|(_, written, _)| tool_names(&serde_json::from_slice(written).unwrap()))
            .collect();
        assert_eq!(written_tools.len(), 3, "{written_tools:?}");
        assert_eq!(written_tools[1], ["echo", "knowhow", "shout"]);
        // The running CLI offers the new tool but still retains shout. Only the
        // forwarded array must be in name order and exclude the removed tool.
        let mut offered = written_tools[2].clone();
        offered.sort_unstable();
        assert_eq!(offered, ["echo", "find_note", "knowhow", "shout"]);
    }

    let due = &raw_bodies(&rig)[due_at];
    rig.watcher.abort();
    rig.runner.shutdown().await.unwrap();
    rig.reopen().await;
    let _resumed_gateway = rig.through_gateway().await;
    rig.runner.set_resume_after_restart(true);
    rig.runner.background_recovery().await;
    let resumed = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            if let Some(resumed) = raw_bodies(&rig).into_iter().nth(due_at + 1) {
                break resumed;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the restarted module did not re-request the held answer");
    assert!(resumed.contains("run after addition"));
    assert_eq!(raw_tools(due), raw_tools(&resumed));
    rig.release("release-after-add");
    let ended = settle(&rig.runner, &binding, &run, 30).await;
    assert_eq!(ended["state"], "completed", "{ended}");
}

fn raw_tools(body: &str) -> &str {
    #[derive(serde::Deserialize)]
    struct Request<'a> {
        #[serde(borrow)]
        tools: &'a RawValue,
    }
    serde_json::from_str::<Request<'_>>(body)
        .unwrap()
        .tools
        .get()
}

#[cfg(unix)]
async fn queued_addition(stop_process: bool) {
    let label = if stop_process {
        "cc-queued-addition-after-exit"
    } else {
        "cc-queued-addition-while-running"
    };
    let rig = rig(label, None).await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding(label);
    let first = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-hold]] hold the first request", "send_id": "first",
                "model": model(), "plan": plan()}),
        )
        .await;
    rig.wait_for_request("hold the first request").await;
    rig.wait_started(&binding, "first").await;
    let reference = binding.session_ref().unwrap();
    let starts = rig.host.process_starts(&reference);
    rig.refresh(&binding, &["echo", "shout"], "immediately", false)
        .await;
    let second_prompt = "[[script:plain]] next run needs the added tool";
    let queued = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": second_prompt, "send_id": "second", "delivery": "queue"}),
        )
        .await;
    assert!(queued["delivered"].is_null(), "{queued}");
    assert!(carrying(&rig, "next run needs the added tool").is_empty());

    let first_requests = carrying(&rig, "hold the first request").len();
    if stop_process {
        rig.host.kill_process(&reference);
        // Keep the model held until a replacement process has asked again. Releasing
        // immediately could let the first process finish before it sees the kill.
        tokio::time::timeout(std::time::Duration::from_secs(60), async {
            while carrying(&rig, "hold the first request").len() == first_requests {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("the replacement did not re-request the cut step");
        assert!(carrying(&rig, "next run needs the added tool").is_empty());
    }
    rig.release("release-hold");
    let status = settle(&rig.runner, &binding, &first, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": second_prompt, "send_id": "second", "delivery": "queue"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = carrying(&rig, "next run needs the added tool");
    let request = requests.first().expect("the queued run reached the model");
    assert_eq!(tool_names(request), ["echo", "shout"], "{request}");
    if stop_process {
        assert_eq!(rig.host.process_starts(&reference), starts + 1);
    }
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    assert!(baseline["baseline"].get("pending").is_none(), "{baseline}");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_queued_addition_after_process_exit() {
    queued_addition(true).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_queued_addition_on_running_process() {
    queued_addition(false).await;
}

/// A call of a tool a pending change removes is refused at the MCP gate, before the tool
/// lane runs it, while Claude Code still offers the tool. At the change's reconcile point,
/// a process that isn't told its tools changed is started again with `--resume` on the
/// new tools before the next prompt reaches it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_refuses_a_removed_tool_and_relaunches_when_not_told() {
    let rig = rig("real-claude-code-tool-removed", None).await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-tool-removed");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] first run", "send_id": "first",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rig.provider_calls("echo"), 1);
    let reference = binding.session_ref().unwrap();
    // The process is never told its tools changed.
    SUPPRESSED_RELISTS.lock().unwrap().insert(reference.clone());
    let starts = rig.host.process_starts(&reference);
    rig.refresh(&binding, &["shout"], "notes_until_rebuild", false)
        .await;

    // The change waits for its reconcile point: echo is still offered, and its call is
    // refused at the gate with the contract's removal sentence.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call the removed echo", "send_id": "second"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        rig.provider_calls("echo"),
        1,
        "the removed tool never reached the lane"
    );
    let second = carrying(&rig, "call the removed echo");
    assert_eq!(tool_names(&second[0]), ["echo"], "{}", second[0]);
    let removal = cortexkit_role_llm_runner::plan_notes::tool_removal("echo");
    assert!(
        result_texts(second.last().unwrap())
            .iter()
            .any(|text| text.contains(&removal)),
        "the model read the gate's refusal: {:?}",
        result_texts(second.last().unwrap())
    );

    // The reconcile point, with the process not told: it is started again on the new tools
    // before the next prompt.
    rig.call(
        &binding,
        "session.flush_prefix",
        json!({"send_id": "flush"}),
    )
    .await;
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-shout]] third run", "send_id": "third"}),
        )
        .await;
    SUPPRESSED_RELISTS.lock().unwrap().remove(&reference);
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rig.host.process_starts(&reference), starts + 1);
    assert_eq!(rig.provider_calls("shout"), 1);
    let third = carrying(&rig, "third run");
    assert!(!third.is_empty());
    for request in &third {
        // The process started again offers the new tool from the run's first request on,
        // and resumed the session. Like a process told of the change, 2.1.318 keeps the
        // removed tool in the list it sends, after the tools of the session's earlier
        // requests.
        let names = tool_names(request);
        assert!(names.contains(&"shout".to_owned()), "{request}");
        assert!(
            names.iter().all(|name| name == "shout" || name == "echo"),
            "{names:?}"
        );
        assert!(request.to_string().contains("first run"), "{request}");
    }
}

/// A required change whose tools can't be put on the process (it isn't told, and can't
/// be started again on them) ends the next send's run `host_relaunch_failed`: its prompt
/// never reaches Claude Code, so no request on the tools the change replaces goes out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_ends_a_run_when_a_required_tools_change_cant_be_installed() {
    let rig = rig("real-claude-code-tool-relaunch-fails", None).await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-tool-relaunch-fails");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] first run", "send_id": "first",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let mut subscription = rig.runner.subscribe(&binding, &json!({})).await.unwrap();
    SUPPRESSED_RELISTS.lock().unwrap().insert(reference.clone());
    FAILED_RELAUNCHES.lock().unwrap().insert(reference.clone());
    rig.refresh(&binding, &["echo", "shout"], "immediately", true)
        .await;

    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-shout]] on stale tools", "send_id": "stale"}),
        )
        .await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["class"], HOST_RELAUNCH_FAILED, "{status}");
    // Give a prompt that had gone out time to reach the model.
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    assert!(
        carrying(&rig, "on stale tools").is_empty(),
        "a request on the old tools went out"
    );
    assert_eq!(rig.provider_calls("shout"), 0);
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 0, "{baseline}");
    assert_eq!(
        baseline["baseline"]["pending_failure"]["generation"], 1,
        "{baseline}"
    );
    let event = super::parity::next_event(&rig, &mut subscription, "session_refresh_failed").await;
    assert_eq!(event["generation"], 1, "{event}");
    super::parity::sample("refresh-run-error", &status);
    super::parity::sample("refresh-baseline-failed", &baseline);
    super::parity::sample("session-refresh-failed", &event);

    // Once the process can be started on them, the change goes in effect.
    SUPPRESSED_RELISTS.lock().unwrap().remove(&reference);
    FAILED_RELAUNCHES.lock().unwrap().remove(&reference);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-shout]] on new tools", "send_id": "again"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rig.provider_calls("shout"), 1);
}

/// The run's first request is checked against the change being applied. On a required
/// change whose tools the process didn't take, nothing goes out: the first attempt ends
/// `host_relaunch_failed`, Claude Code starts again on the change's tools, and the send is
/// delivered again as a new run, which runs on them. On an optional change the run goes
/// ahead on the plan in effect, its system text and tools, and the change stays pending.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_checks_a_runs_first_request_against_the_tools_change() {
    for required in [true, false] {
        let label = if required { "required" } else { "optional" };
        let rig = rig(&format!("real-claude-code-tool-mismatch-{label}"), None).await;
        let _gateway = rig.through_gateway().await;
        let binding = rig.binding(&format!("cc-tool-mismatch-{label}"));
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "[[script:cc-echo]] first run", "send_id": "first",
                    "model": model(), "plan": plan()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let reference = binding.session_ref().unwrap();
        // Claude Code asks for its tools again but is answered the old ones.
        STALE_LISTS.lock().unwrap().insert(reference.clone());
        let starts = rig.host.process_starts(&reference);
        rig.refresh(&binding, &["echo", "shout"], "immediately", required)
            .await;
        let prompt = format!("[[script:cc-shout]] {label} mismatch");
        let first = rig
            .start_run(&binding, json!({"prompt": prompt, "send_id": "mismatch"}))
            .await;
        let status = settle(&rig.runner, &binding, &first, 180).await;
        STALE_LISTS.lock().unwrap().remove(&reference);
        let forwarded: Vec<Value> = crate::claude_code::gateway::FORWARDED
            .lock()
            .unwrap()
            .iter()
            .filter(|(session, _, _)| *session == reference)
            .map(|(_, _, body)| serde_json::from_slice(body).unwrap())
            .filter(|body: &Value| body.to_string().contains("mismatch"))
            .collect();
        if required {
            assert_eq!(status["state"], "error", "{status}");
            assert_eq!(status["error"]["class"], HOST_RELAUNCH_FAILED, "{status}");
            let again = rig.redelivered(&binding, "mismatch", &first).await;
            assert_eq!(again["state"], "completed", "{again}");
            assert_eq!(rig.host.process_starts(&reference), starts + 1);
            assert_eq!(rig.provider_calls("shout"), 1);
            // Nothing went out on the old tools.
            for body in &forwarded {
                assert_eq!(tool_names(body), ["echo", "shout"], "{body}");
            }
            let held = crate::claude_code::gateway::HELD
                .lock()
                .unwrap()
                .iter()
                .filter(|(session, _)| *session == reference)
                .count();
            assert_eq!(held, 1, "the first attempt's request was held");
            let send = rig
                .call(
                    &binding,
                    "session.send_status",
                    json!({"send_id": "mismatch"}),
                )
                .await;
            assert_ne!(send["run_id"], first, "{send}");
            assert_eq!(send["delivered"]["as"], "turn", "{send}");
            let baseline = rig.call(&binding, "session.baseline", json!({})).await;
            assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
        } else {
            assert_eq!(status["state"], "completed", "{status}");
            assert_eq!(rig.host.process_starts(&reference), starts);
            assert!(!forwarded.is_empty());
            for body in &forwarded {
                assert_eq!(tool_names(body), ["echo"], "{body}");
                assert!(
                    system_texts(body).iter().any(|text| text == SYSTEM),
                    "the plan in effect's system text: {body}"
                );
                assert!(!body.to_string().contains(CHANGED_TEXT), "{body}");
            }
            let baseline = rig.call(&binding, "session.baseline", json!({})).await;
            assert_eq!(baseline["baseline"]["applied_generation"], 0, "{baseline}");
            assert!(baseline["baseline"].get("pending").is_some(), "{baseline}");
        }
    }
}

/// A run whose first request goes to another route reaches the reconcile point of a
/// pending change that keeps the process's tool names, here a changed definition and
/// system text: the change applies in that request, without a restart or a redelivery,
/// and the run's call runs on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_applies_a_change_keeping_tool_names_at_its_reconcile_point() {
    let rig = rig("real-claude-code-kept-names-route-change", None).await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-kept-names-route-change");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] first run", "send_id": "first",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let starts = rig.host.process_starts(&reference);
    const DESCRIPTION: &str = "Echo with the refreshed plan's definition.";
    rig.provider.tool_descriptions.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        DESCRIPTION.into(),
    );
    rig.refresh(&binding, &["echo"], "notes_until_rebuild", false)
        .await;

    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-echo]] second run", "send_id": "second",
                "model": {"provider": "anthropic", "model": "claude-opus-4-5"}}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 180).await;
    assert_eq!(status["state"], "completed", "{status}");
    let send = rig
        .call(
            &binding,
            "session.send_status",
            json!({"send_id": "second"}),
        )
        .await;
    assert_eq!(send["run_id"], run, "the send was redelivered: {send}");
    assert_eq!(
        rig.host.process_starts(&reference),
        starts,
        "a change keeping the tool names needs no process restart"
    );
    let second = carrying(&rig, "second run");
    assert_eq!(second.len(), 2, "{second:?}");
    for request in &second {
        assert_eq!(request["model"], "claude-opus-4-5", "{request}");
        assert_eq!(tool_names(request), ["echo"], "{request}");
        assert_eq!(request["tools"][0]["description"], DESCRIPTION, "{request}");
        assert!(
            system_texts(request)
                .iter()
                .any(|text| text == CHANGED_TEXT),
            "{request}"
        );
    }
    assert_eq!(rig.provider_calls("echo"), 2);
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
}

/// A run whose first request goes to another route, with a required tools change
/// pending, goes ahead on the plan in effect: the process offers the tools it had, and
/// nothing ends `host_relaunch_failed`. The change applies at the next run's start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_goes_ahead_on_a_route_change_with_a_tools_change_pending() {
    // The second run alone selects another model, so its first request reaches the
    // reconcile point by its route.
    let rig = rig("real-claude-code-tool-route-change", None).await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-tool-route-change");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] first run", "send_id": "first",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    rig.refresh(&binding, &["echo", "shout"], "notes_until_rebuild", true)
        .await;

    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] second run", "send_id": "second",
                "model": {"provider": "anthropic", "model": "claude-opus-4-5"}}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let second = carrying(&rig, "second run");
    assert!(!second.is_empty());
    for request in &second {
        assert_eq!(request["model"], "claude-opus-4-5", "{request}");
        assert_eq!(tool_names(request), ["echo"], "{request}");
        assert!(
            system_texts(request).iter().any(|text| text == SYSTEM),
            "the plan in effect's system text: {request}"
        );
    }

    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-shout]] third run", "send_id": "third"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rig.provider_calls("shout"), 1);
    for request in &carrying(&rig, "third run") {
        assert!(
            tool_names(request).contains(&"shout".to_owned()),
            "{request}"
        );
        assert!(
            system_texts(request)
                .iter()
                .any(|text| text == CHANGED_TEXT),
            "{request}"
        );
    }
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
}
