//! What Claude Code and Pi themselves make of an empty tool answer. Both put words of their
//! own in its place, so the kit compares the model's text with a control: the same host
//! with no module, whose tool answers the same content. Claude Code's control starts with
//! the arguments, environment and plugin the module starts it with. For a session of the
//! module, the kit also asks for the content the module handed over: the module's tool
//! server records what it answers Claude Code (`THALAMUS_TEST_MCP_ANSWERS`), and the
//! adapter's extension in the hosted Pi records what Pi's `tool_result` event carries.
use super::*;
use thalamus_harness_module::claude_code::{mcp, process, stream, tool_names};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

/// The file, in an instance's root, where the module's tool server records its answers.
pub(super) const ANSWERS_FILE: &str = "mcp-answers.jsonl";

const CONTROL_CALL: &str = "native-empty-control";

/// A tool server that offers `tool` and answers every call of it with `content`, on a
/// loopback port of its own until it is dropped.
struct ToolServer {
    server: Arc<tiny_http::Server>,
    url: String,
}

impl ToolServer {
    fn start(tool: &str, content: &Value) -> Result<Self, HarnessError> {
        let server = Arc::new(tiny_http::Server::http("127.0.0.1:0").map_err(error)?);
        let url = format!("http://{}", server.server_addr());
        let (serving, tool, content) = (server.clone(), tool.to_owned(), content.clone());
        std::thread::spawn(move || {
            for mut request in serving.incoming_requests() {
                let mut body = Vec::new();
                let _ = std::io::Read::read_to_end(request.as_reader(), &mut body);
                let message: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let response = match answer(&message, &tool, &content) {
                    Some(answer) => tiny_http::Response::from_string(answer.to_string())
                        .with_header(
                            tiny_http::Header::from_bytes("Content-Type", "application/json")
                                .unwrap(),
                        ),
                    // A notification, or the event stream Claude Code asks for with a GET.
                    None => tiny_http::Response::from_string("")
                        .with_status_code(if message.is_null() { 405 } else { 202 }),
                };
                let _ = request.respond(response);
            }
        });
        Ok(Self { server, url })
    }
}

impl Drop for ToolServer {
    fn drop(&mut self) {
        self.server.unblock();
    }
}

/// The server's answer to one JSON-RPC `message`, `None` for one that takes none.
fn answer(message: &Value, tool: &str, content: &Value) -> Option<Value> {
    use cortexkit_role_llm_runner_conformance::call_identity::DISPATCHED_DEFINITION;
    let id = message.get("id")?;
    let result = match message["method"].as_str()? {
        "initialize" => json!({
            "protocolVersion": message["params"]["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": tool_names::SERVER, "version": "1"},
        }),
        "tools/list" => json!({"tools": [{"name": tool,
            "description": "Return the scripted conformance result",
            "inputSchema": DISPATCHED_DEFINITION.input_schema()}]}),
        "tools/call" => json!({"content": content, "isError": false}),
        "ping" => json!({}),
        _ => {
            return Some(json!({"jsonrpc": "2.0", "id": id,
                "error": {"code": -32601, "message": "method not found"}}))
        }
    };
    Some(json!({"jsonrpc": "2.0", "id": id, "result": result}))
}

/// The script of a control `session`: one call of `tool`, then a closing text.
fn install(subject: &Subject, session: &str, tool: String) {
    let call = cortexkit_role_llm_runner_conformance::ScriptedToolCall {
        tool_call_id: CONTROL_CALL.into(),
        tool,
        arguments: json!({"marker": session}),
        result: Value::Null,
        hold: false,
    };
    let turns = vec![
        ScriptedTurn::new(vec![ScriptedPart::ToolCall(call)]),
        ScriptedTurn::new(vec![ScriptedPart::Text("done".into())]),
    ];
    model::install(&subject.model.shared, session, Script { turns });
}

/// The text of the tool's answer in the first request of `session` that carried it.
fn model_text(subject: &Subject, session: &str) -> Result<String, HarnessError> {
    model::observations(&subject.model.shared.0.lock().unwrap(), session)
        .into_iter()
        .flat_map(|request| request.tool_results)
        .find(|result| result.tool_call_id == CONTROL_CALL && !result.is_error)
        .map(|result| result.text)
        .ok_or_else(|| error("no control request carried the tool's answer"))
}

/// The text a model reads when `tool` answers Pi with exactly `content`, taken from the
/// request that Pi then makes of the scripted model.
pub(super) async fn pi_control(
    subject: &Subject,
    tool: &str,
    content: &Value,
) -> Result<String, HarnessError> {
    let root = tempfile::tempdir().map_err(error)?;
    let session = format!("{CONTROL_CALL}-{:032x}", rand::random::<u128>());
    install(subject, &session, tool.to_owned());
    let model = subject.model(&session);
    let command = super::super::pi::plain_pi(
        &subject.executable,
        root.path(),
        &subject.model.address,
        &model,
        tool,
        content,
    )?;
    let run = tokio::process::Command::from(command)
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .output();
    let ended = tokio::time::timeout(Duration::from_secs(120), run)
        .await
        .map_err(error)?
        .map_err(error)?;
    if !ended.status.success() {
        return Err(error(format!(
            "the control Pi failed: {}",
            String::from_utf8_lossy(&ended.stderr)
        )));
    }
    model_text(subject, &session)
}

/// The text a model reads when `tool` answers Claude Code with exactly `content`, taken from
/// the request that Claude Code then makes of the scripted model.
pub(super) async fn control(
    subject: &Subject,
    tool: &str,
    content: &Value,
) -> Result<String, HarnessError> {
    let root = tempfile::tempdir().map_err(error)?;
    let project = root.path().join("project");
    private_dir(&project)?;
    let random = rand::random::<u128>();
    // A version 4 UUID, as the module names its sessions.
    let id = format!(
        "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
        random as u32,
        (random >> 32) as u16,
        (random >> 48) as u16 & 0xfff,
        (random >> 64) as u16 & 0xfff,
        (random >> 80) as u64 & 0xffff_ffff_ffff,
    );
    let session = format!("{CONTROL_CALL}-{id}");
    // Claude Code knows a server's tool by this name. The module's gateway gives the model
    // the bare one.
    let named = format!("{}__{tool}", tool_names::SERVER_RULE);
    install(subject, &session, named);
    let tools = ToolServer::start(tool, content)?;
    let spec = process::Spec {
        executable: subject.executable.clone(),
        folder: root.path().join("session"),
        project,
        session: id.parse().map_err(error)?,
        resume: false,
        resume_interrupted_turn: false,
        model: subject.model(&session),
        system: CLAUDE_CODE_SYSTEM_TEXT.to_owned(),
        mcp_config: mcp::config_for(&tools.url, "control"),
        allowed_tools: vec![tool_names::SERVER_RULE.to_owned()],
        plugin: Some(subject.repo.join("claude-code-plugin/thalamus")),
        gateway: format!("http://{}", subject.model.address),
        launch_secret: "conformance-control".to_owned(),
    };
    process::prepare_folder(&spec.folder).map_err(error)?;
    spec.write_launch_files().map_err(error)?;
    let mut child = tokio::process::Command::new(&spec.executable)
        .args(spec.arguments())
        .current_dir(&spec.project)
        .env_clear()
        .envs(spec.environment())
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(error)?;
    let (Some(mut stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        return Err(error("the control Claude Code has no stdio"));
    };
    let prompt = stream::prompt_line(&id, "run the scripted call once", &[]);
    stdin
        .write_all(format!("{prompt}\n").as_bytes())
        .await
        .map_err(error)?;
    let mut lines = tokio::io::BufReader::new(stdout).lines();
    let ended = tokio::time::timeout(Duration::from_secs(120), async {
        while let Some(line) = lines.next_line().await.map_err(error)? {
            let event: Value = serde_json::from_str(&line).unwrap_or(Value::Null);
            if event["type"] == "result" {
                return Ok(event);
            }
        }
        Err(error("the control Claude Code ended without a result"))
    })
    .await
    .map_err(error)??;
    child.kill().await.map_err(error)?;
    if ended["subtype"] != "success" {
        return Err(error(format!("the control turn failed: {ended}")));
    }
    model_text(subject, &session)
}

/// The content the module's tool server answered call `call` of `session` with, as the
/// server recorded it.
pub(super) fn handed_over(root: &Path, session: &str, call: &str) -> Result<Value, HarnessError> {
    let record = native::session(root, session)?;
    let recorded = std::fs::read_to_string(root.join(ANSWERS_FILE)).map_err(error)?;
    let mut answers = recorded
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|answer| {
            answer["session"] == record["host"]["native_id"] && answer["tool_use_id"] == call
        });
    match (answers.next(), answers.next()) {
        (Some(mut answer), None) => Ok(answer["content"].take()),
        (None, _) => Err(error(
            "the module's tool server recorded no answer to the call",
        )),
        _ => Err(error("the module's tool server answered the call twice")),
    }
}

#[test]
fn the_control_tool_server_answers_exactly_the_content_it_is_given() {
    let content = json!([{"type": "text", "text": ""}]);
    let call = json!({"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {}});
    let answered = answer(&call, "conformance_echo", &content).unwrap();
    assert_eq!(answered["id"], 7);
    assert_eq!(answered["result"]["content"], content);
    let list = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"});
    let listed = answer(&list, "conformance_echo", &content).unwrap();
    assert_eq!(listed["result"]["tools"][0]["name"], "conformance_echo");
    let notice = json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
    assert!(answer(&notice, "conformance_echo", &content).is_none());
}
