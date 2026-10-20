use cortexkit_role_llm_runner_conformance::{Script, ScriptedPart, ScriptedToolCall, ScriptedTurn};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Condvar, Mutex},
    time::Duration,
};

#[derive(Default)]
pub struct State {
    pub sessions: BTreeMap<String, String>,
    pub scripts: BTreeMap<String, Script>,
    pub calls: BTreeMap<String, ScriptedToolCall>,
    pub counts: BTreeMap<String, usize>,
    pub released: Vec<String>,
    pub requests: Vec<Value>,
    /// The scripted compaction provider of each session that has one, by session.
    pub compaction: BTreeMap<String, CompactionScript>,
}

/// One session's scripted compaction provider: the Setup answer it gives (`None`
/// fails the call without an answer), the Setup calls it received, and how many
/// held model answers the case has released.
#[derive(Default)]
pub struct CompactionScript {
    pub answer: Option<Value>,
    pub calls: Vec<String>,
    pub released: usize,
    pub answered: usize,
}
pub type Shared = Arc<(Mutex<State>, Condvar)>;

pub fn model_id(state: &mut State, session: &str) -> String {
    if let Some(id) = state.sessions.get(session) {
        return id.clone();
    }
    assert!(
        state.sessions.len() < 1024,
        "scripted model catalog exhausted"
    );
    let id = format!("script-{}", state.sessions.len());
    state.sessions.insert(session.into(), id.clone());
    id
}

pub fn install(shared: &Shared, session: &str, script: Script) {
    let mut state = shared.0.lock().unwrap();
    let id = model_id(&mut state, session);
    for call in script.tool_calls() {
        state.calls.insert(call.arguments.to_string(), call.clone());
    }
    state.scripts.insert(id, script);
}

pub fn select<'a>(script: &'a Script, request: &Value) -> Result<&'a ScriptedTurn, String> {
    let messages = request["messages"]
        .as_array()
        .ok_or("model request lacks messages")?;
    let index = messages.iter().filter(|m| m["role"] == "assistant").count();
    script
        .turns
        .get(index)
        .ok_or_else(|| format!("script exhausted at assistant history index {index}"))
}

pub fn chunks(turn: &ScriptedTurn) -> Vec<Value> {
    let mut chunks = Vec::new();
    let mut tool_index = 0;
    for part in &turn.parts {
        let delta = match part {
            ScriptedPart::Text(text) => json!({"content":text}),
            ScriptedPart::Reasoning(text) => json!({"reasoning_content":text}),
            ScriptedPart::ToolCall(call) => {
                let value = json!({"tool_calls":[{"index":tool_index,"id":call.tool_call_id,"type":"function","function":{"name":call.tool,"arguments":call.arguments.to_string()}}]});
                tool_index += 1;
                value
            }
        };
        chunks.push(json!({"id":"conformance","object":"chat.completion.chunk","created":1,"choices":[{"index":0,"delta":delta,"finish_reason":null}]}));
    }
    let mut end = json!({"id":"conformance","object":"chat.completion.chunk","created":1,"choices":[{"index":0,"delta":{},"finish_reason":if tool_index > 0 {"tool_calls"} else {"stop"}}]});
    if let Some(usage) = &turn.usage {
        end["usage"] = json!({"prompt_tokens":usage.input_tokens,"completion_tokens":usage.output_tokens,"total_tokens":usage.input_tokens + usage.output_tokens,"prompt_tokens_details":{"cached_tokens":usage.cache_read_tokens}});
    }
    chunks.push(end);
    chunks
}

pub struct Model {
    pub address: String,
    pub shared: Shared,
    server: Arc<tiny_http::Server>,
    stopped: Arc<std::sync::atomic::AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Model {
    pub fn start() -> Self {
        let server = Arc::new(tiny_http::Server::http("127.0.0.1:0").unwrap());
        let address = server.server_addr().to_ip().unwrap().to_string();
        assert_ne!(address.rsplit(':').next().unwrap(), "9999");
        let shared: Shared = Default::default();
        let (copy, state) = (server.clone(), shared.clone());
        let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done = stopped.clone();
        let thread = std::thread::spawn(move || {
            while !done.load(std::sync::atomic::Ordering::SeqCst) {
                if let Ok(Some(request)) = copy.recv_timeout(Duration::from_millis(100)) {
                    let state = state.clone();
                    std::thread::spawn(move || serve(request, state));
                }
            }
        });
        Self {
            address,
            shared,
            server,
            stopped,
            thread: Some(thread),
        }
    }
}
impl Drop for Model {
    fn drop(&mut self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.server.unblock();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
fn serve(mut request: tiny_http::Request, shared: Shared) {
    let mut bytes = Vec::new();
    request.as_reader().read_to_end(&mut bytes).unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    let answer = if request.url() == "/compaction/setup" {
        // The scripted provider's Setup: record the call, then answer as configured.
        let mut state = shared.0.lock().unwrap();
        let session = body["session"].as_str().unwrap_or_default().to_owned();
        match state.compaction.get_mut(&session) {
            None => Err(format!("no scripted compaction provider for {session:?}")),
            Some(script) => {
                let request_id = body["request_id"].as_str().unwrap_or_default().to_owned();
                script.calls.push(request_id.clone());
                match &script.answer {
                    None => Err("scripted compaction provider unavailable".into()),
                    Some(answer) => {
                        let mut answer = answer.clone();
                        answer["request_id"] = json!(request_id);
                        Ok((answer.to_string(), "application/json"))
                    }
                }
            }
        }
    } else if request.url() == "/tool" {
        let key = body.to_string();
        let mut state = shared.0.lock().unwrap();
        *state.counts.entry(key.clone()).or_default() += 1;
        shared.1.notify_all();
        match state.calls.get(&key).cloned() {
            None => Err(format!("unconfigured conformance tool arguments: {body}")),
            Some(call) => {
                let deadline = std::time::Instant::now() + Duration::from_secs(120);
                while call.hold
                    && !state.released.contains(&key)
                    && std::time::Instant::now() < deadline
                {
                    state = shared
                        .1
                        .wait_timeout(state, Duration::from_millis(100))
                        .unwrap()
                        .0;
                }
                if call.hold && !state.released.contains(&key) {
                    Err("held tool timed out without release".into())
                } else {
                    Ok((call.result.to_string(), "application/json"))
                }
            }
        }
    } else {
        let mut state = shared.0.lock().unwrap();
        state.requests.push(body.clone());
        let model = body["model"].as_str().unwrap_or("").to_owned();
        let session = state
            .sessions
            .iter()
            .find(|(_, id)| **id == model)
            .map(|(session, _)| session.clone());
        // A session with a scripted compaction provider holds every model answer
        // until the case releases it.
        if let Some(session) = session.filter(|s| state.compaction.contains_key(s)) {
            let deadline = std::time::Instant::now() + Duration::from_secs(120);
            loop {
                let script = state.compaction.get_mut(&session).unwrap();
                if script.released > script.answered {
                    script.answered += 1;
                    break;
                }
                if std::time::Instant::now() >= deadline {
                    break;
                }
                state = shared
                    .1
                    .wait_timeout(state, Duration::from_millis(100))
                    .unwrap()
                    .0;
            }
        }
        match state.scripts.get(&model) {
            None => Err(format!("unknown scripted model: {}", body["model"])),
            Some(script) => select(script, &body).map(|turn| {
                let mut payload = String::new();
                for chunk in chunks(turn) {
                    payload.push_str(&format!("data: {chunk}\n\n"));
                }
                payload.push_str("data: [DONE]\n\n");
                (payload, "text/event-stream")
            }),
        }
    };
    let (status, payload, content_type) = match answer {
        Ok((payload, content_type)) => (200, payload, content_type),
        Err(error) => (
            400,
            json!({"error":{"message":error,"type":"invalid_request_error"}}).to_string(),
            "application/json",
        ),
    };
    let response = tiny_http::Response::from_string(payload)
        .with_status_code(status)
        .with_header(tiny_http::Header::from_bytes("Content-Type", content_type).unwrap());
    let _ = request.respond(response);
}

#[test]
fn script_selection_uses_assistant_history_not_request_count() {
    let script = Script {
        turns: vec![
            ScriptedTurn::new(vec![ScriptedPart::Text("first".into())]),
            ScriptedTurn::new(vec![ScriptedPart::Text("second".into())]),
        ],
    };
    let history =
        json!({"messages":[{"role":"user"},{"role":"assistant"},{"role":"tool"},{"role":"user"}]});
    assert_eq!(select(&script, &history).unwrap(), &script.turns[1]);
    assert!(select(
        &script,
        &json!({"messages":[{"role":"assistant"},{"role":"assistant"}]})
    )
    .is_err());
}
#[test]
fn codec_preserves_text_reasoning_tool_ids_arguments_and_missing_usage() {
    let turn = ScriptedTurn::new(vec![
        ScriptedPart::Text(" a ".into()),
        ScriptedPart::Reasoning("private".into()),
        ScriptedPart::Text("b\n".into()),
        ScriptedPart::ToolCall(ScriptedToolCall {
            tool_call_id: "reused-id".into(),
            tool: "conformance_echo".into(),
            arguments: json!({"x":"é"}),
            result: json!("unused"),
            hold: false,
        }),
    ]);
    let encoded = chunks(&turn);
    assert_eq!(encoded[0]["choices"][0]["delta"]["content"], " a ");
    assert_eq!(
        encoded[1]["choices"][0]["delta"]["reasoning_content"],
        "private"
    );
    assert_eq!(encoded[2]["choices"][0]["delta"]["content"], "b\n");
    assert_eq!(
        encoded[3]["choices"][0]["delta"]["tool_calls"][0]["id"],
        "reused-id"
    );
    assert_eq!(
        encoded[3]["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"],
        "{\"x\":\"é\"}"
    );
    assert!(encoded.last().unwrap().get("usage").is_none());
}

#[test]
fn loopback_model_survives_idle_windows_and_executes_scripted_tool_results() {
    use std::io::{Read, Write};
    let model = Model::start();
    let args = json!({"marker":"http-control"});
    install(
        &model.shared,
        "idle",
        Script {
            turns: vec![ScriptedTurn::new(vec![ScriptedPart::ToolCall(
                ScriptedToolCall {
                    tool_call_id: "call".into(),
                    tool: "conformance_echo".into(),
                    arguments: args.clone(),
                    result: json!({"value":"exact-result"}),
                    hold: false,
                },
            )])],
        },
    );
    std::thread::sleep(Duration::from_millis(250));
    let post = |path: &str, body: Value| {
        let mut stream = std::net::TcpStream::connect(&model.address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let body = body.to_string();
        write!(stream, "POST {path} HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", model.address, body.len()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    };
    assert!(post(
        "/v1/chat/completions",
        json!({"model":"script-0","messages":[{"role":"user","content":"start"}],"stream":true})
    )
    .contains("conformance_echo"));
    assert!(post("/tool", args.clone()).contains("exact-result"));
    assert_eq!(model.shared.0.lock().unwrap().counts[&args.to_string()], 1);
    assert_eq!(model.shared.0.lock().unwrap().requests.len(), 1);
}
