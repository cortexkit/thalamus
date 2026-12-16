use super::*;
use crate::native_tools::tool_routes;
use crate::native_tools::Outcome;
use crate::runner::store::Store;
use crate::StoreAssembly;
use cortexkit_role_llm_runner::tool_routes::{RouteValue, ToolRoutes};
use serde_json::json;
use serde_json::Value;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

const PEER: &str = "fed:0123456789abcdef0123456789abcdef:aft";
const OTHER: &str = "fed:abcdef0123456789abcdef0123456789:aft";
const ROUTE_TEXT: &str = "Computer to run on; see the list of paired computers.";

fn routes(target: &str) -> ToolRoutes {
    ToolRoutes::new(
        "machine",
        ROUTE_TEXT,
        vec![
            RouteValue::new("workstation", target),
            RouteValue::new("here", "aft"),
        ],
    )
}

struct Routed;

#[async_trait::async_trait]
impl HeadPlanSource for Routed {
    async fn plan(
        &self,
        request: &crate::pi_head::OpenRequest,
    ) -> Result<HeadPlan, crate::runner::Refusal> {
        let mut plan = Source.plan(request).await?;
        plan.plan["tool_items"][0]["routes"] = json!(routes(PEER));
        Ok(plan)
    }
}

fn setup(provider: &FakeProvider) {
    provider
        .modules
        .lock()
        .unwrap()
        .extend([PEER.into(), OTHER.into()]);
    provider
        .remote_tools
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()));
    for target in [PEER, OTHER] {
        provider.extra.lock().unwrap().insert(
            target.into(),
            vec![("bash".into(), vec!["shell.exec/v1".into()])],
        );
        provider.tool_replies.lock().unwrap().insert(
            (target.into(), "bash".into()),
            json!({"content":[{"type":"text","text":"peer reply"}]}),
        );
    }
}

async fn routed() -> Hosted {
    hosted_with_plan(|provider| Arc::new(provider), setup, &Routed).await
}

fn refuse_bash(hosted: &Hosted, provider: &str, code: &str, detail: &Value) {
    hosted
        .provider
        .tool_errors
        .lock()
        .unwrap()
        .entry((provider.into(), "bash".into()))
        .or_default()
        .push_back(Outcome::ProviderError {
            code: code.into(),
            message: "fixture refusal".into(),
            detail: detail.clone(),
        });
}

#[tokio::test]
async fn tool_routes_changes_only_the_marked_schema_and_keeps_the_off_surface_bytes() {
    let old = hosted_with_catalog(|p| Arc::new(p), |_| {}).await;
    let off = hosted_with_catalog(|p| Arc::new(p), setup).await;
    let on = routed().await;
    assert_eq!(off.surface.to_string(), old.surface.to_string());
    let mut expected = old.surface.clone();
    let marked = expected["tools"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|t| t["name"] == "bash")
        .unwrap();
    assert_eq!(
        marked["input_schema"].to_string(),
        r#"{"properties":{},"type":"object"}"#
    );
    marked["input_schema"]["properties"]["machine"] =
        json!({"type":"string","description":ROUTE_TEXT});
    assert_eq!(on.surface.to_string(), expected.to_string());
}

#[tokio::test]
async fn tool_routes_adds_its_property_to_a_schema_that_declares_none() {
    let hosted = hosted_with_plan(
        |provider| Arc::new(provider),
        |provider| {
            setup(provider);
            provider.tool_schemas.lock().unwrap().insert(
                ("aft".into(), "bash".into()),
                json!({"type":"object","additionalProperties":false}),
            );
        },
        &Routed,
    )
    .await;
    let tool = hosted.surface["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "bash")
        .unwrap();
    assert_eq!(
        tool["input_schema"],
        json!({
            "type":"object","additionalProperties":false,
            "properties":{"machine":{"type":"string","description":ROUTE_TEXT}},
        })
    );
}

#[tokio::test]
async fn tool_routes_uses_the_frozen_default_pin_and_strips_the_machine_argument() {
    let hosted = routed().await;
    hosted.bash_answers(json!({"output":"local reply"}));
    let remote = hosted
        .execute(bash(
            "remote",
            json!({"command":"example", "machine":"workstation"}),
        ))
        .await
        .unwrap();
    crate::runner::test_fakes::record_tool_routes_sample("call-result.json", &remote);
    assert_eq!(
        remote["result"]["result"]["content"],
        json!([
            {"type":"text","text":"peer reply"}, {"type":"text","text":"Ran on workstation."}
        ])
    );
    let local = hosted
        .execute(bash(
            "local",
            json!({"command":"other example", "machine":"here"}),
        ))
        .await
        .unwrap();
    assert_eq!(local["result"]["result"], json!({"output":"local reply"}));
    let calls = hosted.provider.requests.lock().unwrap();
    let sent: Vec<_> = calls
        .iter()
        .filter(|(_, body)| body["name"] == "bash")
        .collect();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].0, PEER);
    assert_eq!(sent[1].0, "aft");
    assert_eq!(sent[0].1["arguments"], json!({"command":"example"}));
    assert_eq!(sent[1].1["arguments"], json!({"command":"other example"}));
    assert_eq!(
        sent[0].1["schema_pin"],
        format!("tp1:bash:{}:1", "a".repeat(64))
    );
    assert_eq!(sent[0].1["schema_pin"], sent[1].1["schema_pin"]);
    drop(calls);
    let remote = hosted.record("msg_1/remote").unwrap();
    assert_eq!(remote.remote_route().unwrap().value, "workstation");
    let store = Store::open(hosted.store.clone()).unwrap();
    assert!(hosted
        .record("msg_1/local")
        .unwrap()
        .remote_route()
        .is_none());
    let now = crate::now().0;
    store
        .write(&hosted.reference, |tx| {
            tx.tombstone_tool_calls(&["msg_1/remote".into(), "msg_1/local".into()], &[], now)
        })
        .unwrap();
    store
        .prune_tool_call_tombstones(
            now + crate::runner::store::tool_call_records::TOMBSTONE_KEPT_MS + 1,
        )
        .unwrap();
    let retained = hosted.record("msg_1/remote").unwrap();
    assert_eq!(retained.remote_route(), remote.remote_route());
    assert!(retained.args.is_none() && retained.outcome.is_none());
    assert!(hosted.record("msg_1/local").is_none());
}

#[tokio::test]
async fn tool_routes_unknown_values_fail_before_dispatch_with_the_kit_text() {
    let hosted = routed().await;
    for (key, value, text) in [
        ("missing", json!("unknown"), "unknown"),
        ("number", json!(7), "7"),
    ] {
        let reply = hosted
            .execute(bash(key, json!({"command":"example","machine":value})))
            .await
            .unwrap();
        assert_eq!(reply["result"]["outcome"], "provider_error");
        assert_eq!(
            reply["result"]["message"],
            format!("Unknown machine \"{text}\". Use one of: workstation, here.")
        );
        assert!(hosted.record(&format!("msg_1/{key}")).is_none());
    }
    assert_eq!(hosted.runs("bash"), 0);
}

struct PauseRemoteCatalog(ProviderHandle, Arc<AtomicBool>);

#[async_trait::async_trait]
impl Provider for PauseRemoteCatalog {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        self.0.modules().await
    }
    async fn execution_modes(&self) -> Result<Vec<(String, String, ExecutionMode)>, Outcome> {
        self.0.execution_modes().await
    }
    async fn open(
        &self,
        module: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        self.0.open(module, bind, scope).await
    }
    async fn open_catalog(
        &self,
        module: &str,
        bind: &subc_protocol::BindIdentity,
        scope: &crate::management::SessionScope,
    ) -> Result<OpenedRoute, crate::native_tools::RouteOpenError> {
        if module == PEER && self.1.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.0.open_catalog(module, bind, scope).await
    }
}

#[tokio::test]
async fn tool_routes_restart_before_dispatch_uses_the_recorded_target_not_the_updated_plan() {
    let paused = Arc::new(AtomicBool::new(true));
    let hosted = hosted_with_plan(
        |p| Arc::new(PauseRemoteCatalog(p, paused.clone())),
        setup,
        &Routed,
    )
    .await;
    *hosted.provider.execution_modes.lock().unwrap() =
        vec![(PEER.into(), "bash".into(), ExecutionMode::Pure)];
    let call = bash(
        "resume",
        json!({"command":"example","machine":"workstation"}),
    );
    let runner = hosted.runner.clone();
    let reference = hosted.reference.clone();
    hosted.earlier_run(call.clone(), move || {
        runner
            .tool_call_record(&reference, "msg_1/resume")
            .unwrap()
            .is_some()
    });
    let record = hosted.record("msg_1/resume").unwrap();
    assert_eq!(record.provider, PEER);
    assert_eq!(record.args, Some(json!({"command":"example"})));
    assert_eq!(hosted.runs("bash"), 0);
    let store = Store::open(hosted.store.clone()).unwrap();
    let mut session = hosted.runner.session(&hosted.reference).unwrap().unwrap();
    let mut offered = tool_routes::frozen(&session.frozen).unwrap();
    offered.get_mut("bash").unwrap().routes = routes(OTHER);
    tool_routes::freeze(session.frozen.make_mut(), &offered);
    session.baseline.applied_generation += 1;
    store
        .write(&hosted.reference, |tx| {
            tx.put_session(&session, crate::now().0)
        })
        .unwrap();
    paused.store(false, Ordering::SeqCst);
    let restarted = hosted.restarted();
    let result = hosted
        .call_on(&restarted, ToolOp::Execute, &call)
        .await
        .unwrap();
    assert_eq!(
        result["result"]["result"]["content"][1]["text"],
        "Ran on workstation."
    );
    let requests = hosted.provider.requests.lock().unwrap();
    let sent: Vec<_> = requests
        .iter()
        .filter(|(_, body)| body["name"] == "bash")
        .collect();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, PEER);
    assert_eq!(sent[0].1["arguments"], json!({"command":"example"}));
}

#[tokio::test]
async fn tool_routes_distinguishes_federation_refusals_without_adding_live_retries() {
    for mode in [ExecutionMode::Mutating, ExecutionMode::Pure] {
        let hosted = routed().await;
        hosted.bash_answers(json!({"output":"local reply"}));
        *hosted.provider.execution_modes.lock().unwrap() = vec![(PEER.into(), "bash".into(), mode)];
        let detail = json!({"source":"fixture", "retryable":false});
        for (key, code) in [
            ("never", "fed_bad_call"),
            ("maybe", "fed_partition"),
            ("unlisted", "unknown_error"),
            ("executor", "executor_error"),
        ] {
            refuse_bash(&hosted, PEER, code, &detail);
            let result = hosted
                .execute(bash(key, json!({"command":key,"machine":"workstation"})))
                .await
                .unwrap();
            if !code.starts_with("fed_") {
                refuse_bash(&hosted, "aft", code, &detail);
                let mut default = hosted
                    .execute(bash(&format!("{key}-default"), json!({"command":key})))
                    .await
                    .unwrap();
                assert_eq!(default["result"]["outcome"], "provider_error");
                assert_eq!(default["result"]["code"], code);
                assert_eq!(default["result"]["detail"], detail);
                default["result"]["message"] = json!("fixture refusal Ran on workstation.");
                assert_eq!(result, default, "{mode:?}: {code}");
                continue;
            }
            let expected = if key == "never" || mode == ExecutionMode::Pure {
                "provider_error"
            } else {
                "outcome_unknown"
            };
            assert_eq!(result["result"]["code"], code, "{result}");
            assert_eq!(result["result"]["outcome"], expected, "{mode:?}: {result}");
            assert!(!result.to_string().contains("Ran on"));
        }
        assert_eq!(hosted.runs("bash"), 6);
    }
}

#[tokio::test]
async fn tool_routes_schema_refusal_raises_tool_changed_only_for_default_dispatch() {
    let hosted = routed().await;
    hosted.bash_answers(json!({"output":"local reply"}));
    hosted.runner.enable_tool_versions_for_test();
    *hosted.provider.execution_modes.lock().unwrap() =
        vec![(PEER.into(), "bash".into(), ExecutionMode::Pure)];
    let detail = json!({"tool":"bash", "expected":"frozen-pin", "current":"changed-pin"});
    for (machine, provider) in [("here", "aft"), ("workstation", PEER)] {
        refuse_bash(&hosted, provider, "tool_major_changed", &detail);
        let result = hosted
            .execute(bash(
                machine,
                json!({"command":"example","machine":machine}),
            ))
            .await
            .unwrap();
        assert_eq!(result["result"]["outcome"], "provider_error");
        assert_eq!(result["result"]["code"], "tool_major_changed");
        assert_eq!(result["result"]["detail"], detail);

        let emitted: bool = hosted
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM harness_runner_tool_change WHERE call_key=?1)",
                    [&format!("msg_1/{machine}")],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(emitted, provider == "aft", "tool_changed for {machine}");
    }
}

#[tokio::test]
async fn a_schema_refusal_raises_tool_changed_only_for_the_pin_the_call_carried() {
    let hosted = routed().await;
    hosted.bash_answers(json!({"output":"local reply"}));
    hosted.runner.enable_tool_versions_for_test();
    let call_row = |machine: &str, column: &str| -> Option<String> {
        hosted
            .store
            .with_read(|conn| {
                use rusqlite::OptionalExtension;
                conn.query_row(
                    &format!("SELECT {column} FROM harness_runner_tool_call WHERE call_key=?1"),
                    [&format!("msg_1/{machine}")],
                    |row| row.get(0),
                )
                .optional()
                .map(Option::flatten)
            })
            .unwrap()
    };
    let tool_change = |machine: &str| -> Option<Value> {
        hosted
            .store
            .with_read(|conn| {
                use rusqlite::OptionalExtension;
                conn.query_row(
                    "SELECT event FROM harness_runner_tool_change WHERE call_key=?1",
                    [&format!("msg_1/{machine}")],
                    |row| row.get::<_, String>(0),
                )
                .optional()
            })
            .unwrap()
            .map(|event| serde_json::from_str(&event).unwrap())
    };
    // A first call learns the pin the session dispatches bash with.
    hosted
        .execute(bash("first", json!({"command":"example","machine":"here"})))
        .await
        .unwrap();
    let pin = call_row("first", "schema_pin").expect("bash is dispatched with a pin");
    let digest = pin.split(':').nth(2).unwrap().to_owned();
    for (machine, code, tool, expected, raises) in [
        (
            "full-pin",
            "tool_schema_changed",
            "bash",
            pin.as_str(),
            true,
        ),
        (
            "bare-digest",
            "tool_schema_changed",
            "bash",
            digest.as_str(),
            true,
        ),
        ("other-pin", "tool_schema_changed", "bash", "0000", false),
        (
            "other-tool",
            "tool_schema_changed",
            "read",
            pin.as_str(),
            false,
        ),
        (
            "semantics",
            "tool_semantics_changed",
            "bash",
            pin.as_str(),
            false,
        ),
    ] {
        let detail = json!({"tool": tool, "expected": expected, "current": "changed-pin"});
        refuse_bash(&hosted, "aft", code, &detail);
        let result = hosted
            .execute(bash(machine, json!({"command":"example","machine":"here"})))
            .await
            .unwrap();
        // Every refusal is the call's error result, whether or not it raises a change.
        assert_eq!(result["result"]["outcome"], "provider_error", "{machine}");
        assert_eq!(result["result"]["code"], code, "{machine}");
        let event = tool_change(machine);
        if raises {
            // One `tool_changed` per refused call, with the refusal's pins spelled as it sent them.
            assert_eq!(
                event.expect("a tool_changed")["event"],
                json!({"type":"tool_changed","provider":"aft","tool":"bash",
                    "expected": expected, "current":"changed-pin"}),
                "{machine}"
            );
        } else {
            assert_eq!(event, None, "{machine}");
        }
    }
}
