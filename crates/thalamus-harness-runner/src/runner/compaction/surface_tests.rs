//! A request's tool and system token counts cover what the model is offered: the system
//! text, and for each tool its name, description and input schema. A session stores more
//! about each tool than that (its provider, digests of its schema, when it was
//! registered), and none of it may be counted. These tests pin that for the three places
//! that use the counts: the compaction notice, the plan view's rows, and the estimate of
//! whether a request fits the model's window.

use cortexkit_role_compaction::setup::ModelRef;
use serde_json::{json, Value};

use super::rig::{Rig, Shape};
use super::{request_tokens, surface_checksum, SurfaceCounts};
use crate::neutral::counts::TokenFamily;
use crate::neutral::session::{offered, tool_tokens, SURFACE_COUNT_CALLS};

fn records() -> Value {
    json!([
        {"name":"bash", "description":"Run a command.",
         "input_schema":{"type":"object","properties":{"command":{"type":"string"}}},
         "definition_digest":"0123456789abcdef".repeat(8), "provider":"aft",
         "schema_digest":"fedcba9876543210".repeat(4), "registration_id":"reg-bash",
         "registered_at_ms":12345, "capabilities":[], "title":"Shell"},
        {"name":"read", "description":"Read a file.",
         "input_schema":{"type":"object","properties":{"path":{"type":"string"}}},
         "definition_digest":"123456789abcdef0".repeat(8), "provider":"aft",
         "schema_digest":"edcba9876543210f".repeat(4), "registration_id":"reg-read",
         "registered_at_ms":12346, "capabilities":[], "title":"Read"}
    ])
}

async fn prepared(shape: Shape) -> Rig {
    let rig = Rig::new(shape, shape.prompt(0, 1_000)).await;
    rig.mc
        .unrecorded
        .store(false, std::sync::atomic::Ordering::Relaxed);
    rig.rewrite(|session| {
        session.plan_identity = Some("surface-test-plan".into());
        session.launch.no_tools = false;
        session.launch.bootstrap.make_mut().system = Some("You are the plan's agent.".into());
        session
            .frozen
            .make_mut()
            .insert(super::super::session_change::HOST_TOOLS.into(), records());
        session.registrations_generation = Some(session.baseline.applied_generation);
        session.registrations = vec![crate::native_tools::Registration {
            module_id: "aft".into(),
            preset: None,
            names: vec!["bash".into(), "read".into()],
            dropped: Vec::new(),
        }];
        session.host_model = Some(crate::management::OpenModel {
            provider: "anthropic".into(),
            id: "claude-opus-5".into(),
        });
    });
    rig
}

#[test]
fn offered_definitions_have_only_the_three_members_with_defaults() {
    assert_eq!(
        offered(&json!({"name":"read", "digest":"not offered"})),
        json!({"name":"read", "description":"", "input_schema":{}})
    );
    let tools = records();
    for record in tools.as_array().unwrap() {
        assert_eq!(offered(record).as_object().unwrap().len(), 3);
        assert_eq!(offered(record)["input_schema"], record["input_schema"]);
    }
}

async fn rows_and_notice_agree(shape: Shape) {
    let mut rig = prepared(shape).await;
    let system = "You are the plan's agent.";
    let tools = records();
    rig.step(system, &tools.to_string()).await;
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    let view: Value = serde_json::from_str(
        &rig.runner
            .plan_view(&rig.provider, &json!({}))
            .await
            .unwrap(),
    )
    .unwrap();
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let model = rig
        .runner
        .request_model(&rig.key, &session)
        .unwrap()
        .unwrap();
    let family = TokenFamily::for_model(&model);
    let rows = view["tools"].as_array().unwrap();
    let mut total = 0;
    for (row, record) in rows.iter().zip(tools.as_array().unwrap()) {
        let expected = json!({"name":record["name"], "description":record["description"], "input_schema":record["input_schema"]});
        let count = family.count(&expected.to_string()).unwrap();
        assert_eq!(row["tokens"], json!({"count":count, "exact":false}));
        total += count;
        eprintln!(
            "PLAN_FIXTURE {shape:?} {} stored_bytes_estimate={} offered_tokens={count}",
            row["name"],
            record.to_string().len() / 4
        );
    }
    assert_eq!(rows.len(), tools.as_array().unwrap().len());
    let notice = rig.mc.calls_to("compaction.notice").pop().unwrap();
    assert_eq!(
        notice["params"]["conditions"]["tools_tokens"],
        json!({"count":total,"exact":false})
    );
    assert!(total < family.count(&tools.to_string()).unwrap());
}

#[tokio::test]
async fn opencode2_plan_rows_sum_to_the_notice_tools_count() {
    rows_and_notice_agree(Shape::Opencode2).await;
}

#[tokio::test]
async fn claude_code_plan_rows_sum_to_the_notice_tools_count() {
    rows_and_notice_agree(Shape::ClaudeCode).await;
}

#[test]
fn request_size_uses_counted_tokens_and_only_offered_bytes_without_a_tokenizer() {
    let model = ModelRef::new("anthropic", "claude-opus-5-5");
    let system = "0 1 2 3 4 5 6 7 8 9 ".repeat(300);
    let tools = records();
    let counts = SurfaceCounts::count(&model, &system, &tools).unwrap();
    let offered_bytes: usize = tools.as_array().unwrap().iter()
        .map(|record| json!({"name":record["name"], "description":record["description"], "input_schema":record["input_schema"]}).to_string().len()).sum();
    let fallback = ((system.len() + offered_bytes) / 4) as u64;
    assert!(counts.system + counts.tools > fallback * 2);
    assert_eq!(
        request_tokens(Some(counts), &system, &tools),
        counts.system + counts.tools
    );
    assert_eq!(request_tokens(None, &system, &tools), fallback);
    assert_ne!(
        fallback,
        ((system.len() + tools.to_string().len()) / 4) as u64
    );
    eprintln!(
        "REQUEST_FIXTURE counted={} stored_bytes_estimate={} offered_bytes_estimate={fallback}",
        counts.system + counts.tools,
        (system.len() + tools.to_string().len()) / 4
    );
}

#[tokio::test]
async fn unchanged_surface_is_counted_once_and_metadata_or_model_changes_recount() {
    let mut rig = prepared(Shape::Opencode2).await;
    let mut tools = records();
    let calls = || SURFACE_COUNT_CALLS.with(|calls| calls.get());
    let before = calls();
    rig.step("system", &tools.to_string()).await;
    assert_eq!(
        calls() - before,
        1,
        "sizing and notice must share one count"
    );
    rig.step("system", &tools.to_string()).await;
    assert_eq!(calls() - before, 1, "the next step must use last.counted");
    let previous = surface_checksum("system", &tools);
    tools[0]["definition_digest"] = json!("changed registration metadata");
    assert_ne!(surface_checksum("system", &tools), previous);
    rig.step("system", &tools.to_string()).await;
    assert_eq!(calls() - before, 2);
    rig.step("changed system", &tools.to_string()).await;
    assert_eq!(calls() - before, 3);
    rig.rewrite(|session| {
        session.host_model = Some(crate::management::OpenModel {
            provider: "openai".into(),
            id: "gpt-4o".into(),
        })
    });
    rig.step("changed system", &tools.to_string()).await;
    assert_eq!(calls() - before, 4);
    rig.step("changed system", &tools.to_string()).await;
    assert_eq!(calls() - before, 4);
}

#[test]
fn a_missing_model_estimates_only_the_offered_tool() {
    let record = json!({"name":"read", "definition_digest":"0123456789abcdef".repeat(20)});
    let text = json!({"name":"read", "description":"", "input_schema":{}}).to_string();
    let tokens = tool_tokens(None, &record);
    assert_eq!(tokens.count, (text.len() / 4) as u64);
    assert!(!tokens.exact);
}

#[test]
fn published_plan_definitions_count_without_their_view_metadata() {
    let model = ModelRef::new("anthropic", "claude-opus-5-5");
    let family = TokenFamily::for_model(&model);
    for (name, body) in [
        (
            "OpenCode2",
            include_str!(
                "../../../../thalamus-harness-module/test-vectors/session-plan-view-v1/01-opencode2-in-force.reply.json"
            ),
        ),
        (
            "ClaudeCode",
            include_str!(
                "../../../../thalamus-harness-module/test-vectors/session-plan-view-v1/04-claude-code-in-force.reply.json"
            ),
        ),
    ] {
        let view: Value = serde_json::from_str(body).unwrap();
        for row in view["result"]["tools"].as_array().unwrap() {
            let text = json!({"name":row["name"], "description":row["description"], "input_schema":row["input_schema"]}).to_string();
            let expected = family.count(&text).unwrap();
            assert_eq!(tool_tokens(Some(&model), row).count, expected);
            eprintln!(
                "PUBLISHED_PLAN {name} {} pinned={} current={expected}",
                row["name"], row["tokens"]["count"]
            );
        }
    }
}
