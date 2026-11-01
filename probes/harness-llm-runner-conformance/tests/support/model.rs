use cortexkit_role_llm_runner_conformance::{
    ModelRequestObservation, Script, ScriptedPart, ScriptedToolCall, ScriptedTurn, ScriptedUsage,
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Condvar, Mutex},
    time::Duration,
};
#[path = "user_commands.rs"]
mod user_commands;
pub use user_commands::UserCommandScript;
#[path = "held.rs"]
pub mod held;

/// Placeholder for a Setup checkpoint's `cut` in a scripted answer: replaced with the
/// `newest` message the Setup request names when it arrives.
pub const NEWEST_CUT: &str = "@setup-newest@";

#[derive(Default)]
pub struct State {
    pub dispatch_pins: BTreeMap<String, Option<String>>,
    pub changed_tool_definition: bool,
    pub denied_call_sessions: std::collections::BTreeSet<String>,
    pub held: BTreeMap<String, held::HeldScript>,
    pub sessions: BTreeMap<String, String>,
    pub scripts: BTreeMap<String, Script>,
    pub calls: BTreeMap<String, ScriptedToolCall>,
    pub counts: BTreeMap<String, usize>,
    pub released: Vec<String>,
    pub requests: Vec<Value>,
    /// The scripted compaction provider of each session that has one, by session.
    pub compaction: BTreeMap<String, CompactionScript>,
    pub user_commands: BTreeMap<String, UserCommandScript>,
}

/// One session's scripted compaction provider: the Setup answer it gives (`None`
/// fails the call without an answer), the Setup calls it received, and how many
/// held model answers the case has released.
#[derive(Default)]
pub struct CompactionScript {
    pub answer: Option<Value>,
    pub calls: Vec<cortexkit_role_llm_runner_conformance::CompactionCall>,
    pub released: usize,
    /// Successfully emitted model answers, independent of the shortened history.
    pub answered: usize,
    /// Serialize one session's emissions without holding the state lock over HTTP.
    pub emitting: bool,
}
pub type Shared = Arc<(Mutex<State>, Condvar)>;

impl State {
    /// Whether the script installed for scripted model `model` reports usage.
    pub fn reports_usage(&self, model: &str) -> bool {
        self.scripts.get(model).is_some_and(reports_usage)
    }
}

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

/// The request's output cap, as both OpenAI-compatible and Anthropic requests name it.
pub fn output_cap(request: &Value) -> Option<u64> {
    request["max_tokens"].as_u64()
}

/// The turn as the model answers a request capped at `cap` output tokens: when the
/// scripted turn would report more, the answer is cut to `cap` words with `cap` output
/// tokens and ends on the length limit, as a provider ends a capped answer. Returns the
/// answer and whether it was cut.
pub fn capped(turn: &ScriptedTurn, cap: Option<u64>) -> (ScriptedTurn, bool) {
    let Some((cap, usage)) = cap.zip(turn.usage.as_ref()) else {
        return (turn.clone(), false);
    };
    if usage.output_tokens <= cap {
        return (turn.clone(), false);
    }
    let parts = turn
        .parts
        .iter()
        .map(|part| match part {
            ScriptedPart::Text(text) => ScriptedPart::Text(
                text.split_whitespace()
                    .take(cap as usize)
                    .collect::<Vec<_>>()
                    .join(" "),
            ),
            other => other.clone(),
        })
        .collect();
    let usage = ScriptedUsage::new(
        usage.input_tokens,
        usage.cache_read_tokens,
        usage.cache_write_tokens,
        cap,
    );
    (ScriptedTurn::new(parts).with_usage(usage), true)
}

/// What each model request for `session` carried: its output cap and the names of the
/// tools it offered, in the order the model received them.
pub fn observations(state: &State, session: &str) -> Vec<ModelRequestObservation> {
    let Some(model) = state.sessions.get(session) else {
        return Vec::new();
    };
    state
        .requests
        .iter()
        .filter(|request| request["model"].as_str() == Some(model.as_str()))
        .map(|request| {
            let tools = request["tools"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|tool| {
                    tool["function"]["name"]
                        .as_str()
                        .or_else(|| tool["name"].as_str())
                        .map(str::to_owned)
                })
                .collect();
            fn texts(value: &Value, out: &mut Vec<String>) {
                match value {
                    Value::String(text) => out.push(text.clone()),
                    Value::Array(values) => {
                        for value in values {
                            texts(value, out);
                        }
                    }
                    Value::Object(object) => {
                        for key in ["content", "text", "reasoning_content", "arguments"] {
                            if let Some(value) = object.get(key) {
                                texts(value, out);
                            }
                        }
                    }
                    _ => {}
                }
            }
            let mut rendered = Vec::new();
            texts(&request["system"], &mut rendered);
            texts(&request["messages"], &mut rendered);
            let mut observation = ModelRequestObservation::new(tools).with_rendered(rendered);
            // The submit_result tool's input schema as the request sent it, in either the
            // OpenAI-compatible (`function.parameters`) or Anthropic (`input_schema`) shape.
            if let Some(schema) =
                request["tools"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find_map(|tool| {
                        let named = tool["function"]["name"]
                            .as_str()
                            .or_else(|| tool["name"].as_str());
                        (named == Some("submit_result"))
                            .then(|| {
                                tool["function"]
                                    .get("parameters")
                                    .or_else(|| tool.get("input_schema"))
                            })
                            .flatten()
                            .cloned()
                    })
            {
                observation = observation.with_submit_result_schema(schema);
            }
            match output_cap(request) {
                Some(cap) => observation.with_max_output_tokens(cap),
                None => observation,
            }
        })
        .collect()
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

pub fn chunks(turn: &ScriptedTurn, cut: bool) -> Vec<Value> {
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
    let mut end = json!({"id":"conformance","object":"chat.completion.chunk","created":1,"choices":[{"index":0,"delta":{},"finish_reason":if cut {"length"} else if tool_index > 0 {"tool_calls"} else {"stop"}}]});
    if let Some(usage) = &turn.usage {
        end["usage"] = json!({"prompt_tokens":usage.input_tokens,"completion_tokens":usage.output_tokens,"total_tokens":usage.input_tokens + usage.output_tokens,"prompt_tokens_details":{"cached_tokens":usage.cache_read_tokens}});
    }
    chunks.push(end);
    chunks
}

/// Whether the script reports usage or a finish reason on any turn. Such a session runs
/// on the Anthropic-protocol provider ([`anthropic_events`]): OpenAI-compatible usage
/// has no cache-write count (`@ai-sdk/openai-compatible` leaves `cacheWrite`
/// undefined), so only the Anthropic protocol carries every scripted count to
/// OpenCode, and the subject declares that protocol as its finish-reason source.
pub fn reports_usage(script: &Script) -> bool {
    script
        .turns
        .iter()
        .any(|turn| turn.usage.is_some() || turn.finish_reason.is_some())
}

/// The turn's Anthropic `stop_reason`: the length limit when the answer was cut at its
/// cap, the scripted raw reason when the script names one, and otherwise what the
/// content implies.
fn stop_reason(turn: &ScriptedTurn, cut: bool, tools: bool) -> &str {
    if cut {
        "max_tokens"
    } else if let Some(reason) = &turn.finish_reason {
        reason
    } else if tools {
        "tool_use"
    } else {
        "end_turn"
    }
}

/// The turn as an Anthropic Messages stream: `(event, data)` pairs, each part one
/// content block in order. Usage rides as Anthropic reports it: `input_tokens` is the
/// uncached input and the cache reads and writes are separate counts on
/// `message_start`, and `output_tokens` comes on `message_delta`. A turn without usage
/// reports zero input and output, the fields the protocol requires.
pub fn anthropic_events(turn: &ScriptedTurn, cut: bool) -> Vec<(&'static str, Value)> {
    let mut usage = json!({"input_tokens": 0, "output_tokens": 0});
    let mut output = 0;
    if let Some(scripted) = &turn.usage {
        usage = json!({"input_tokens": scripted.input_tokens, "cache_read_input_tokens": scripted.cache_read_tokens, "cache_creation_input_tokens": scripted.cache_write_tokens, "output_tokens": 0});
        output = scripted.output_tokens;
    }
    let mut events = vec![(
        "message_start",
        json!({"type":"message_start","message":{"id":"msg_conformance","type":"message","role":"assistant","model":"conformance","content":[],"stop_reason":null,"stop_sequence":null,"usage":usage}}),
    )];
    let mut tools = false;
    for (index, part) in turn.parts.iter().enumerate() {
        let (block, deltas) = match part {
            ScriptedPart::Text(text) => (
                json!({"type":"text","text":""}),
                vec![json!({"type":"text_delta","text":text})],
            ),
            ScriptedPart::Reasoning(text) => (
                json!({"type":"thinking","thinking":""}),
                vec![
                    json!({"type":"thinking_delta","thinking":text}),
                    json!({"type":"signature_delta","signature":"conformance"}),
                ],
            ),
            ScriptedPart::ToolCall(call) => {
                tools = true;
                (
                    json!({"type":"tool_use","id":call.tool_call_id,"name":call.tool,"input":{}}),
                    vec![
                        json!({"type":"input_json_delta","partial_json":call.arguments.to_string()}),
                    ],
                )
            }
        };
        events.push((
            "content_block_start",
            json!({"type":"content_block_start","index":index,"content_block":block}),
        ));
        for delta in deltas {
            events.push((
                "content_block_delta",
                json!({"type":"content_block_delta","index":index,"delta":delta}),
            ));
        }
        events.push((
            "content_block_stop",
            json!({"type":"content_block_stop","index":index}),
        ));
    }
    let mut output_usage = json!({"output_tokens": output});
    if let Some(reasoning) = turn.usage.as_ref().and_then(|usage| usage.reasoning_tokens) {
        // Anthropic's output total already includes thinking; the detail is a subset.
        output_usage["output_tokens_details"] = json!({"thinking_tokens": reasoning});
    }
    events.push((
        "message_delta",
        json!({"type":"message_delta","delta":{"stop_reason":stop_reason(turn, cut, tools),"stop_sequence":null},"usage":output_usage}),
    ));
    events.push(("message_stop", json!({"type":"message_stop"})));
    events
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
/// The conformance tools provider's `late_results` answer for one pull.
///
/// The same provider serves held tool calls and person-only commands, and the
/// runner pulls both through `late_results` on that provider's route. A session
/// with an installed command fixture is a command session, so its pull reads the
/// command fixture's entries; every other session's pull reads held-call answers.
fn late_results(state: &mut State, body: &Value) -> Result<Value, String> {
    let commands = body["session"]
        .as_str()
        .is_some_and(|session| state.user_commands.contains_key(session));
    if commands {
        user_commands::serve("/user-command/late", body, state)
    } else {
        Ok(held::late(state, body))
    }
}

fn serve(mut request: tiny_http::Request, shared: Shared) {
    let mut bytes = Vec::new();
    request.as_reader().read_to_end(&mut bytes).unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    let mut compaction_answer = None;
    let answer = if request.url() == "/native-late" {
        late_results(&mut shared.0.lock().unwrap(), &body)
            .map(|answer| (answer.to_string(), "application/json"))
    } else if request.url().starts_with("/user-command/") {
        user_commands::serve(request.url(), &body, &mut shared.0.lock().unwrap())
            .map(|answer| (answer.to_string(), "application/json"))
    } else if request.url() == "/compaction/view-get" {
        // This observation crosses the real provider route; it is not a view
        // inferred from the adapter's configured files or the runner's store.
        eprintln!("KIT_PROVIDER_VIEW_GET {body}");
        Ok(("{}".into(), "application/json"))
    } else if request.url() == "/compaction/setup" {
        // The scripted provider's Setup: record the call, then answer as configured.
        let mut state = shared.0.lock().unwrap();
        let setup = &body["setup"];
        let route = &body["route_identity"];
        let session = setup["session"].as_str().unwrap_or_default().to_owned();
        match state.compaction.get_mut(&session) {
            None => Err(format!("no scripted compaction provider for {session:?}")),
            Some(script) => {
                let request_id = setup["request_id"].as_str().unwrap_or_default().to_owned();
                script
                    .calls
                    .push(cortexkit_role_llm_runner_conformance::CompactionCall {
                        request_id: request_id.clone(),
                        lineage_id: setup["lineage_id"].as_str().map(str::to_owned),
                        setup_identity:
                            cortexkit_role_llm_runner_conformance::CompactionSetupIdentity {
                                harness: setup["harness"].as_str().unwrap_or_default().into(),
                                session: session.clone(),
                            },
                        route_identity:
                            cortexkit_role_llm_runner_conformance::CompactionRouteIdentity {
                                harness: route["harness"].as_str().unwrap_or_default().into(),
                                session: route["session"].as_str().unwrap_or_default().into(),
                                project_root: route["project_root"]
                                    .as_str()
                                    .unwrap_or_default()
                                    .into(),
                            },
                    });
                match &script.answer {
                    None => Err("scripted compaction provider unavailable".into()),
                    Some(answer) => {
                        let mut answer = answer.clone();
                        answer["request_id"] = json!(request_id);
                        // A checkpoint's cut is the Setup request's newest message; a
                        // Setup naming none gets no answer, as the fixture describes.
                        let newest = setup["newest"]["mid"].as_str();
                        if answer["checkpoint"]["cut"] == NEWEST_CUT && newest.is_none() {
                            Err("a checkpoint Setup named no newest message".into())
                        } else {
                            if answer["checkpoint"]["cut"] == NEWEST_CUT {
                                answer["checkpoint"]["cut"] = json!(newest);
                            }
                            Ok((answer.to_string(), "application/json"))
                        }
                    }
                }
            }
        }
    } else if request.url() == "/tool-definition" {
        use cortexkit_role_llm_runner_conformance::call_identity::{
            CHANGED_DEFINITION, DISPATCHED_DEFINITION,
        };
        let definition = if shared.0.lock().unwrap().changed_tool_definition {
            CHANGED_DEFINITION
        } else {
            DISPATCHED_DEFINITION
        };
        let schema = definition.input_schema();
        let digest = cortexkit_role_tool_provider::catalog::schema_digest(&schema).unwrap();
        Ok((
            json!({"input_schema":schema,"schema_digest":digest,"semantics":definition.semantics})
                .to_string(),
            "application/json",
        ))
    } else if request.url() == "/tool" {
        let arguments = body
            .get("native_call")
            .map(|call| &call["arguments"])
            .unwrap_or(&body);
        let key = arguments.to_string();
        let mut state = shared.0.lock().unwrap();
        state.dispatch_pins.insert(
            key.clone(),
            body["native_call"]["schema_pin"]
                .as_str()
                .map(str::to_owned),
        );
        *state.counts.entry(key.clone()).or_default() += 1;
        shared.1.notify_all();
        if let Some(answer) = held::first(&mut state, &body) {
            Ok((answer.to_string(), "application/json"))
        } else {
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
        let compaction_session = session.filter(|s| state.compaction.contains_key(s));
        let mut compaction_turn = None;
        let mut model_released = true;
        if let Some(session) = &compaction_session {
            let deadline = std::time::Instant::now() + Duration::from_secs(120);
            loop {
                let script = state.compaction.get_mut(session).unwrap();
                if script.released > script.answered && !script.emitting {
                    script.emitting = true;
                    compaction_answer = Some(session.to_string());
                    compaction_turn = Some(script.answered);
                    break;
                }
                if std::time::Instant::now() >= deadline {
                    model_released = false;
                    break;
                }
                state = shared
                    .1
                    .wait_timeout(state, Duration::from_millis(100))
                    .unwrap()
                    .0;
            }
        }
        let turn = if !model_released {
            Err("held model request timed out without release".into())
        } else {
            match state.scripts.get(&model) {
                None => Err(format!("unknown scripted model: {}", body["model"])),
                Some(_) if !body["messages"].is_array() => {
                    Err("model request lacks messages".into())
                }
                Some(script) => {
                    // A view can hide assistant messages. Compaction scripts advance
                    // by answers emitted by this provider, not by the shortened view.
                    let selected = match compaction_turn {
                        Some(index) => script.turns.get(index).ok_or_else(|| {
                            format!("script exhausted at emitted answer index {index}")
                        }),
                        None => select(script, &body),
                    };
                    selected.map(|turn| capped(turn, output_cap(&body)))
                }
            }
        };
        turn.map(|(turn, cut)| {
            let turn = &turn;
            let mut payload = String::new();
            if request.url().ends_with("/messages") {
                for (event, data) in anthropic_events(turn, cut) {
                    payload.push_str(&format!("event: {event}\ndata: {data}\n\n"));
                }
                return (payload, "text/event-stream");
            }
            for chunk in chunks(turn, cut) {
                payload.push_str(&format!("data: {chunk}\n\n"));
            }
            payload.push_str("data: [DONE]\n\n");
            (payload, "text/event-stream")
        })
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
    let emitted = request.respond(response).is_ok() && status == 200;
    if let Some(session) = compaction_answer {
        let mut state = shared.0.lock().unwrap();
        let script = state.compaction.get_mut(&session).unwrap();
        if emitted {
            script.answered += 1;
        }
        script.emitting = false;
        shared.1.notify_all();
    }
}

#[test]
fn late_results_pulls_reach_the_session_command_fixture_or_the_held_calls() {
    let mut state = State::default();
    state.user_commands.insert(
        "commands".into(),
        user_commands::UserCommandScript::default(),
    );
    let invoke = json!({"session":"commands","module":"conformance-tools","request":{"name":"user_command.invoke","call_key":"k","invocation_id":"i","arguments":{"command":"ctx-wrapup","input":""}}});
    user_commands::serve("/user-command/invoke", &invoke, &mut state).unwrap();
    let pull = |session: &str| json!({"session":session,"module":"conformance-tools","request":{"name":"late_results","arguments":{"since":null,"limit":100}}});
    let commands = late_results(&mut state, &pull("commands")).unwrap();
    assert_eq!(
        commands["entries"][2]["result"]["text"],
        "command-private-result"
    );
    let held = late_results(&mut state, &pull("tools")).unwrap();
    assert_eq!(held["entries"], json!([]));
    assert!(held["cursor"]["provider_incarnation"]
        .as_str()
        .unwrap()
        .starts_with("held-fixture-"));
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
fn compaction_model_cursor_advances_when_a_view_hides_assistants() {
    use std::io::{Read, Write};
    let model = Model::start();
    install(
        &model.shared,
        "cut-script",
        Script {
            turns: ["first-answer", "second-answer"]
                .into_iter()
                .map(|text| ScriptedTurn::new(vec![ScriptedPart::Text(text.into())]))
                .collect(),
        },
    );
    let id = model.shared.0.lock().unwrap().sessions["cut-script"].clone();
    model.shared.0.lock().unwrap().compaction.insert(
        "cut-script".into(),
        CompactionScript {
            released: 2,
            ..Default::default()
        },
    );
    // Both requests carry the shortened view, with no assistant left in it.
    let body =
        json!({"model":id,"messages":[{"role":"user","content":"folded history"}]}).to_string();
    for expected in ["first-answer", "second-answer"] {
        let mut stream = std::net::TcpStream::connect(&model.address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        write!(stream, "POST /v1/chat/completions HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", model.address, body.len()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(
            response.contains(&format!("\"content\":\"{expected}\"")),
            "{response}"
        );
    }
    let (state, _) = model
        .shared
        .1
        .wait_timeout_while(
            model.shared.0.lock().unwrap(),
            Duration::from_secs(2),
            |state| state.compaction["cut-script"].answered != 2,
        )
        .unwrap();
    assert_eq!(state.compaction["cut-script"].answered, 2);
    assert_eq!(state.requests.len(), 2);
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
    let encoded = chunks(&turn, false);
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
fn anthropic_codec_reports_every_scripted_count_and_keeps_part_order() {
    let mut turn = ScriptedTurn::new(vec![
        ScriptedPart::Text("a".into()),
        ScriptedPart::ToolCall(ScriptedToolCall {
            tool_call_id: "id-1".into(),
            tool: "conformance_echo".into(),
            arguments: json!({"x":"é"}),
            result: json!("unused"),
            hold: false,
        }),
    ]);
    turn = turn.with_usage(cortexkit_role_llm_runner_conformance::ScriptedUsage::new(
        11, 101, 7, 13,
    ));
    let events = anthropic_events(&turn, false);
    let start = &events[0].1["message"]["usage"];
    assert_eq!(
        (
            start["input_tokens"].clone(),
            start["cache_read_input_tokens"].clone(),
            start["cache_creation_input_tokens"].clone()
        ),
        (json!(11), json!(101), json!(7))
    );
    let names: Vec<_> = events.iter().map(|(name, _)| *name).collect();
    assert_eq!(
        names,
        [
            "message_start",
            "content_block_start",
            "content_block_delta",
            "content_block_stop",
            "content_block_start",
            "content_block_delta",
            "content_block_stop",
            "message_delta",
            "message_stop"
        ]
    );
    assert_eq!(events[2].1["delta"]["text"], "a");
    assert_eq!(events[4].1["content_block"]["id"], "id-1");
    assert_eq!(events[5].1["delta"]["partial_json"], "{\"x\":\"é\"}");
    assert_eq!(events[7].1["usage"]["output_tokens"], 13);
    assert_eq!(events[7].1["delta"]["stop_reason"], "tool_use");
    assert!(reports_usage(&Script { turns: vec![turn] }));
    assert!(!reports_usage(&Script {
        turns: vec![ScriptedTurn::new(vec![])]
    }));
}

#[test]
fn anthropic_reasoning_is_a_breakdown_of_output_tokens() {
    for reasoning in [None, Some(7)] {
        let mut usage = cortexkit_role_llm_runner_conformance::ScriptedUsage::new(11, 101, 7, 13);
        if let Some(reasoning) = reasoning {
            usage = usage.with_reasoning_tokens(reasoning);
        }
        let turn = ScriptedTurn::new(vec![ScriptedPart::Text("answer".into())]).with_usage(usage);
        let events = anthropic_events(&turn, false);
        let terminal = &events
            .iter()
            .find(|(name, _)| *name == "message_delta")
            .unwrap()
            .1["usage"];
        assert_eq!(terminal["output_tokens"], 13);
        assert_eq!(
            terminal["output_tokens_details"]["thinking_tokens"].as_u64(),
            reasoning
        );
    }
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
    use cortexkit_role_llm_runner_conformance::call_identity::{
        CHANGED_DEFINITION, DISPATCHED_DEFINITION,
    };
    let before = post("/tool-definition", json!({}));
    let before: Value = serde_json::from_str(before.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    assert_eq!(before["input_schema"], DISPATCHED_DEFINITION.input_schema());
    assert!(post(
        "/tool",
        json!({"native_call":{"arguments":args,"schema_pin":DISPATCHED_DEFINITION.schema_pin}})
    )
    .contains("exact-result"));
    assert_eq!(
        model.shared.0.lock().unwrap().dispatch_pins[&args.to_string()].as_deref(),
        Some(DISPATCHED_DEFINITION.schema_pin)
    );
    model.shared.0.lock().unwrap().changed_tool_definition = true;
    let changed = post("/tool-definition", json!({}));
    let changed: Value = serde_json::from_str(changed.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    assert_eq!(changed["input_schema"], CHANGED_DEFINITION.input_schema());
    assert_ne!(before["schema_digest"], changed["schema_digest"]);
    assert_eq!(changed["semantics"], 2);
    assert_eq!(
        model.shared.0.lock().unwrap().dispatch_pins[&args.to_string()].as_deref(),
        Some(DISPATCHED_DEFINITION.schema_pin)
    );
    assert_eq!(model.shared.0.lock().unwrap().counts[&args.to_string()], 1);
    assert_eq!(model.shared.0.lock().unwrap().requests.len(), 1);
}

#[test]
fn a_capped_request_gets_a_cut_answer_reporting_at_most_the_cap() {
    let turn = ScriptedTurn::new(vec![ScriptedPart::Text(
        "one two three four five six seven".into(),
    )])
    .with_usage(ScriptedUsage::new(1, 0, 0, 7));
    let (cut, was_cut) = capped(&turn, Some(3));
    assert!(was_cut);
    assert_eq!(cut.parts, vec![ScriptedPart::Text("one two three".into())]);
    assert_eq!(cut.usage.as_ref().unwrap().output_tokens, 3);
    let end = chunks(&cut, was_cut).pop().unwrap();
    assert_eq!(end["choices"][0]["finish_reason"], "length");
    assert_eq!(end["usage"]["completion_tokens"], 3);
    // Under or without the cap, the scripted answer goes out whole.
    assert_eq!(capped(&turn, Some(7)), (turn.clone(), false));
    assert_eq!(capped(&turn, None), (turn.clone(), false));
}
