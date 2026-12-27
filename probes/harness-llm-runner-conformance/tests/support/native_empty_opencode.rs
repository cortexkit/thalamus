use super::*;
use std::process::Stdio;
use thalamus_harness_opencode::{host::file_uri, http::ServerEndpoint, v2::Client};

const HANDOFF_LOG: &str = "opencode-tool-handoffs.log";

fn plugin(subject: &Subject) -> PathBuf {
    subject
        .repo
        .join("probes/harness-llm-runner-conformance/tests/support/native-empty-opencode")
}

/// Observe only the managed trials that need the plugin's native tool return value.
pub(in super::super) fn configure_capture(subject: &Subject, root: &Path, config: &mut Value) {
    let hosts = config["opencode2"]["hosts"].as_object_mut().unwrap();
    hosts
        .entry("plugins")
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .unwrap()
        .push(json!(plugin(subject)));
    hosts.entry("env").or_insert_with(|| json!({}))["KIT_OPENCODE_TOOL_HANDOFFS"] =
        json!(root.join(HANDOFF_LOG));
}

pub(in super::super) async fn control(
    subject: &Subject,
    tool: &str,
    content: &Value,
) -> Result<String, HarnessError> {
    let root = tempfile::tempdir().map_err(error)?;
    let project = root.path().join("project");
    private_dir(&project)?;
    let session = format!("{CONTROL_CALL}-{:032x}", rand::random::<u128>());
    install(subject, &session, tool.to_owned());
    let model = subject.model(&session);
    let config = root.path().join("opencode.json");
    json_file(
        &config,
        &json!({
            "enabled_providers": ["conformance"],
            "plugin": [file_uri(&plugin(subject)).map_err(error)?],
            "permission": {tool: "allow"},
            "provider": {"conformance": {
                "npm": "@ai-sdk/openai-compatible",
                "name": "Conformance loopback",
                "options": {"baseURL": format!("http://{}/v1", subject.model.address), "apiKey": "unused"},
                "models": {model.clone(): {"name": "Control", "limit": {"context": 1048576, "output": 32768}}},
            }},
        }),
    )?;
    let log_path = root.path().join("opencode.log");
    let log = std::fs::File::create(&log_path).map_err(error)?;
    let calls = root.path().join("control-calls");
    let password = format!("{:032x}", rand::random::<u128>());
    let mut child = tokio::process::Command::new(&subject.executable)
        .args(["serve", "--hostname", "127.0.0.1", "--port", "0"])
        .current_dir(&project)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .envs(
            [
                "HOME",
                "TMPDIR",
                "XDG_CONFIG_HOME",
                "XDG_DATA_HOME",
                "XDG_STATE_HOME",
                "XDG_CACHE_HOME",
            ]
            .map(|name| (name, root.path())),
        )
        .env("OPENCODE_CONFIG", config)
        .env("OPENCODE_PASSWORD", &password)
        .env("OPENCODE_DISABLE_AUTOUPDATE", "true")
        .env("OPENCODE_DISABLE_MODELS_FETCH", "true")
        .env("OPENCODE_DISABLE_DEFAULT_PLUGINS", "true")
        .env("OPENCODE_DISABLE_PROJECT_CONFIG", "true")
        .env(
            "KIT_OPENCODE_EMPTY_CONTROL",
            json!({"tool": tool, "content": content, "calls": calls}).to_string(),
        )
        .stdin(Stdio::null())
        .stdout(log.try_clone().map_err(error)?)
        .stderr(log)
        .kill_on_drop(true)
        .spawn()
        .map_err(error)?;
    let trial = async {
        let port = loop {
            let log = std::fs::read_to_string(&log_path).map_err(error)?;
            if let Some(port) = log.lines().find_map(|line| {
                line.strip_prefix("server listening on http://127.0.0.1:")?
                    .parse::<u16>()
                    .ok()
                    .filter(|&port| port != 0)
            }) {
                break port;
            }
            if let Some(status) = child.try_wait().map_err(error)? {
                return Err(error(format!(
                    "the control OpenCode server exited: {status}"
                )));
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        let client = Client::new(ServerEndpoint {
            base_url: format!("http://127.0.0.1:{port}"),
            password,
        })
        .map_err(error)?;
        let id = "ses_native_empty_control";
        client
            .create_session(
                id,
                &project.to_string_lossy(),
                Some(json!({
                    "providerID": "conformance", "id": model,
                })),
            )
            .await
            .map_err(error)?;
        client
            .prompt(
                id,
                json!({
                    "id": "msg_native_empty_control",
                    "text": "run the scripted call once",
                    "delivery": "steer",
                }),
            )
            .await
            .map_err(error)?;
        loop {
            if let Ok(text) = model_text(subject, &session) {
                return Ok(text);
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    };
    let result = tokio::time::timeout(Duration::from_secs(30), trial).await;
    child.kill().await.map_err(error)?;
    if !matches!(result, Ok(Ok(_))) {
        let log = std::fs::read_to_string(&log_path).unwrap_or_default();
        eprintln!("the control OpenCode said:\n{log}");
    }
    let text =
        result.map_err(|_| error("timed out waiting for the control OpenCode model request"))??;
    if std::fs::read_to_string(calls).is_ok_and(|log| log == "called\n") {
        Ok(text)
    } else {
        Err(error(
            "the control OpenCode tool did not answer exactly once",
        ))
    }
}

pub(in super::super) fn handed_over(
    root: &Path,
    session: &str,
    call: &str,
) -> Result<Value, HarnessError> {
    let record = native::session(root, session)?;
    let id = record["host"]["native_id"]
        .as_str()
        .ok_or_else(|| error("no native OpenCode session id for the tool handoff"))?;
    let log = std::fs::read_to_string(root.join(HANDOFF_LOG)).map_err(error)?;
    captured_content(&log, id, call)
}

fn captured_content(log: &str, session: &str, call: &str) -> Result<Value, HarnessError> {
    let mut matched = None;
    for line in log.lines() {
        let mut row: Value = serde_json::from_str(line).map_err(error)?;
        if row["session"] == session && row["call"] == call {
            if matched.is_some() {
                return Err(error("OpenCode recorded two tool handoffs for the call"));
            }
            if !row["content"].is_array() {
                return Err(error("the OpenCode handoff did not carry a content array"));
            }
            matched = Some(row["content"].take());
        }
    }
    matched.ok_or_else(|| error("OpenCode recorded no successful tool handoff for the call"))
}

#[test]
fn opencode_tool_handoff_uses_both_native_session_and_call_and_preserves_empty_text() {
    let log = concat!(
        r#"{"session":"other","call":"tool","content":[]}"#,
        "\n",
        r#"{"session":"wanted","call":"other","content":[]}"#,
        "\n",
        r#"{"session":"wanted","call":"tool","content":[{"type":"text","text":""}]}"#,
        "\n",
    );
    assert_eq!(
        captured_content(log, "wanted", "tool").unwrap(),
        json!([{"type":"text","text":""}])
    );
    assert!(captured_content(log, "wanted", "missing").is_err());
    assert!(captured_content(&log.repeat(2), "wanted", "tool").is_err());
}
