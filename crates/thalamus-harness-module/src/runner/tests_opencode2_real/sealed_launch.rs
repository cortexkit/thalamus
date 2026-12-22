use super::*;
use std::path::Path;

pub(super) fn configure_responses(_: &Path, providers: &mut Value) {
    let mut responses = providers["provider"]["probe"].clone();
    responses["name"] = json!("Loopback Responses");
    responses["npm"] = json!("@ai-sdk/openai");
    responses["models"] = json!({
        "gpt-5": {"name": "Responses probe", "limit": {"context": 32768, "output": 1024}},
    });
    providers["provider"]["responses-probe"] = responses;
    providers["enabled_providers"] = json!(["probe", "responses-probe"]);
}

pub(super) fn responses_model() -> Value {
    json!({"provider":"responses-probe", "model":"gpt-5"})
}

pub(super) async fn with_responses(label: &str) -> Rig {
    Rig::start_configured(
        label,
        None,
        Default::default(),
        false,
        None,
        (None, None),
        configure_responses,
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.3.2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_does_not_discover_claude_instruction_files() {
    let plugin = crate::tests::scratch::scratch("real-opencode2-claude-instruction-plugin");
    let report = plugin.join("env.json");
    std::fs::write(
        plugin.join("package.json"),
        r#"{"type":"module","main":"index.mjs"}"#,
    )
    .unwrap();
    // The bridge also replaces system text. Check the actual server's switch so a
    // clean request alone cannot hide a launch that forgot to disable discovery.
    std::fs::write(
        plugin.join("index.mjs"),
        r#"
import { writeFileSync } from 'node:fs';
export default {id: 'test-claude-instructions', setup() {
  writeFileSync(process.env.TEST_CLAUDE_ENV_REPORT, JSON.stringify({
    home: process.env.HOME, disabled: process.env.OPENCODE_DISABLE_CLAUDE_CODE_PROMPT
  }));
}};
"#,
    )
    .unwrap();
    let hosts = crate::opencode2::Hosts {
        plugins: vec![plugin],
        env: [(
            "TEST_CLAUDE_ENV_REPORT".into(),
            report.display().to_string(),
        )]
        .into(),
        ..Default::default()
    };
    let home_canary = "THALAMUS_PRIVATE_HOME_CLAUDE_CANARY";
    let work_canary = "THALAMUS_PRIVATE_PROJECT_CLAUDE_CANARY";
    let rig = Rig::start_configured(
        "real-opencode2-claude-instructions",
        None,
        hosts,
        false,
        None,
        (None, None),
        |root, providers| {
            let state = root.join("opencode2-server");
            for (dir, canary) in [
                (state.join("home/.claude"), home_canary),
                (state.join("work"), work_canary),
            ] {
                std::fs::create_dir_all(&dir).unwrap();
                std::fs::write(dir.join("CLAUDE.md"), canary).unwrap();
            }
            configure_responses(root, providers);
        },
    )
    .await;
    for (session, model) in [
        ("ses_no_claude_chat", model()),
        ("ses_no_claude_responses", responses_model()),
    ] {
        let binding = rig.binding(session);
        let status = rig
            .turn(
                &binding,
                json!({"prompt":"Say hello", "send_id":"hello", "model":model,
            "plan":plan(&["prefrontal-core"])}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let requests = raw_requests(&rig);
    assert_eq!(
        requests.iter().map(|r| r.path.as_str()).collect::<Vec<_>>(),
        ["/v1/chat/completions", "/v1/responses"]
    );
    for request in requests {
        assert!(
            request.body.contains("Frozen OpenCode 2 system"),
            "{}",
            request.body
        );
        for canary in [home_canary, work_canary] {
            assert!(
                !request.body.contains(canary),
                "{} sent {canary}",
                request.path
            );
        }
    }
    let env: Value = serde_json::from_slice(&std::fs::read(report).unwrap()).unwrap();
    let home = Path::new(env["home"].as_str().unwrap());
    assert_eq!(
        std::fs::read_to_string(home.join(".claude/CLAUDE.md")).unwrap(),
        home_canary
    );
    assert_eq!(
        env["disabled"], "1",
        "the shared server did not disable Claude instruction discovery"
    );
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_does_not_load_a_plugin_from_the_private_project() {
    let reporter = crate::tests::scratch::scratch("real-opencode2-project-seal-reporter");
    let report = reporter.join("flags.json");
    std::fs::write(
        reporter.join("package.json"),
        r#"{"type":"module","main":"index.mjs"}"#,
    )
    .unwrap();
    std::fs::write(
        reporter.join("index.mjs"),
        r#"
import { writeFileSync } from 'node:fs';
export default {id: 'project-seal-reporter', setup() {
  writeFileSync(process.env.TEST_PROJECT_SEAL_REPORT, JSON.stringify([
    process.env.OPENCODE_DISABLE_PROJECT_CONFIG, process.env.OPENCODE_CONFIG_PROJECT_DISABLE
  ]));
}};
"#,
    )
    .unwrap();
    let rig = Rig::start_configured(
        "real-opencode2-project-seal",
        None,
        crate::opencode2::Hosts {
            plugins: vec![reporter],
            env: [
                (
                    "TEST_PROJECT_SEAL_REPORT".into(),
                    report.display().to_string(),
                ),
                ("OPENCODE_CONFIG_PROJECT_DISABLE".into(), "false".into()),
            ]
            .into(),
            ..Default::default()
        },
        false,
        None,
        (None, None),
        |root, _| {
            let work = root.join("opencode2-server/work");
            let plugin = work.join("project-canary");
            std::fs::create_dir_all(&plugin).unwrap();
            std::fs::write(
                plugin.join("package.json"),
                r#"{"type":"module","main":"index.mjs"}"#,
            )
            .unwrap();
            std::fs::write(
                plugin.join("index.mjs"),
                r#"export default {id: 'project-seal-canary', setup() {}};"#,
            )
            .unwrap();
            let uri = thalamus_harness_opencode::host::file_uri(&plugin).unwrap();
            std::fs::write(
                work.join("opencode.json"),
                json!({"plugin":[uri]}).to_string(),
            )
            .unwrap();
        },
    )
    .await;
    let binding = rig.binding("ses_project_seal");
    let status = rig
        .turn(
            &binding,
            json!({"prompt":"Say hello", "send_id":"hello", "model":model()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let work = rig.root.join("opencode2-server/work");
    let path = format!("/api/plugin?location%5Bdirectory%5D={}", work.display());
    let listing = server_api(&rig, "GET", &path, None);
    assert!(
        crate::plugin_swap::active(&listing, report.parent().unwrap()),
        "{listing}"
    );
    assert!(
        !listing.to_string().contains("project-seal-canary"),
        "{listing}"
    );
    let flags: Value = serde_json::from_slice(&std::fs::read(report).unwrap()).unwrap();
    assert_eq!(flags, json!(["true", "true"]));
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.3.2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_plugin_environment_cannot_enable_automations() {
    let rig = Rig::start_hosting(
        "real-opencode2-disable-automations",
        None,
        crate::opencode2::Hosts {
            env: [("OPENCODE_FLAGS".into(), "all,schedules,automations".into())].into(),
            ..Default::default()
        },
    )
    .await;
    let settings: Value = serde_json::from_slice(
        &std::fs::read(rig.root.join("opencode2-server/opencode.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(settings["experimental"]["automations"], false);
    assert!(settings["plugins"]
        .as_array()
        .unwrap()
        .contains(&json!("-opencode.tool.automation")));
    let binding = rig.binding("ses_disabled_automations");
    let status = rig
        .turn(
            &binding,
            json!({"prompt":"Say hello", "send_id":"hello", "model":model()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let native = native_of(&rig, &binding);
    let reply = server_api(
        &rig,
        "GET",
        &format!("/api/experimental/automation?sessionID={native}"),
        None,
    );
    assert_eq!(reply["_tag"], "ForbiddenError", "{reply}");
    assert!(
        reply["message"].as_str().unwrap().contains("Automation"),
        "{reply}"
    );
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.6.0, 2.6.1, 2.6.2, 2.6.3, 2.6.4, 2.6.5, 2.6.6 or 2.6.7 in THALAMUS_OPENCODE2_BIN; loopback Anthropic model"]
async fn real_opencode2_260_preserves_the_catalog_claude_window_and_output_limit() {
    let rig = Rig::start_configured_host(
        "oc-wide-claude", None, Default::default(), true, None, (None, None), |root, cfg| {
            let url = cfg.providers["provider"]["claude"]["options"]["baseURL"].clone();
            let path = root.join("models.json");
            std::fs::write(&path, json!({"claude":{
                "id":"claude","name":"Wide fixture","env":[],"models":{"claude-opus-5-5":{
                    "id":"claude-opus-5-5","type":"chat","name":"Wide Claude","family":"claude-opus-5-5",
                    "release_date":"2026-01-01","modalities":{"input":["text","image"],"output":["text"]},
                    "capabilities":{"tools":{"supported":true},"reasoning":{"supported":false}},
                    "limit":{"context":1000000,"output":32000},"api":{"messages":{
                        "sdk":{"aisdk":"@ai-sdk/anthropic"},"base_url":url
                    }}
                }}
            }}).to_string()).unwrap();
            cfg.hosts.env.insert("OPENCODE_MODELS_PATH".into(), path.display().to_string());
            cfg.providers["provider"]["claude"].as_object_mut().unwrap().remove("models");
        },
    ).await;
    let binding = rig.binding("ses_wide_claude");
    let prompt = "ant ".repeat(500_000) + "END_OF_WIDE_CONTEXT";
    let status = rig
        .turn(
            &binding,
            json!({"prompt":prompt,"send_id":"wide",
        "model":{"provider":"claude","model":"claude-opus-5-5"}}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let limits = rig
        .running
        .host()
        .listed_limits(
            &crate::management::OpenModel {
                provider: "claude".into(),
                id: "claude-opus-5-5".into(),
            },
            rig.root.join("project-ses_wide_claude").to_str().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(limits, Some((1_000_000, 32_000)));
    let captures = rig.captures();
    let capture = captures
        .iter()
        .find(|c| c["path"] == "/v1/messages")
        .unwrap();
    assert_eq!(capture["body"]["max_tokens"], 32_000);
    let actual = capture["body"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["role"] == "user")
        .flat_map(|m| m["content"].as_array().unwrap())
        .filter_map(|p| p["text"].as_str())
        .collect::<String>();
    assert_eq!(actual.len(), prompt.len());
    assert!(
        actual == prompt,
        "the provider did not see the original prompt bytes"
    );
    rig.running.shutdown().await;
}
