//! A loopback OpenAI-compatible model for the live compaction probe. It answers every
//! chat request with a short scripted reply, streamed the way OpenCode's
//! openai-compatible provider reads it, and reports usage the way a real provider
//! would: about four bytes of request per input token. It records what each request
//! carried, so the probe can check what the model actually saw (a provider's
//! replacement text, or that no request was larger than the window). On request it
//! answers the next call with a provider's "prompt too long" refusal instead.
//!
//! A request whose last user message is Magic Context's historian prompt is answered
//! with the scripted historian's compartment (`mc_historian`), so Magic Context can
//! fold the session without a real historian model.
use serde_json::{json, Value};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

/// One request the model received.
#[derive(Clone, Debug)]
pub struct Seen {
    /// The request's `messages` array, serialized: what the model was asked to read.
    pub messages: String,
    pub message_count: usize,
    /// The input tokens the model reported for it.
    pub input_tokens: u64,
    /// Whether the model refused it as too long.
    pub overflowed: bool,
    /// The request's `model` member: which configured model OpenCode called.
    pub model: String,
    /// How many tools the request offered the model.
    pub tools: usize,
    /// The request's output cap (`max_tokens`), when it named one.
    pub max_tokens: Option<u64>,
    /// The chunk, when the request was Magic Context's historian prompt and the
    /// model answered it with the scripted compartment.
    pub historian: Option<super::mc_historian::Chunk>,
}

#[derive(Default)]
pub struct State {
    pub seen: Vec<Seen>,
    /// When set, the next request is refused with this provider text and HTTP 400.
    pub overflow_next: Option<String>,
    /// The context window the model enforces, in its own token measure. A request
    /// above it is refused as too long, as a real provider would.
    pub window: Option<u64>,
    /// A window per model name that replaces `window` for requests naming it.
    pub windows: std::collections::BTreeMap<String, u64>,
    /// Pause one ordinary response so the probe can read the same finished window
    /// the request saw, before the new assistant response becomes part of it.
    hold_next: Option<(std::sync::mpsc::Receiver<()>, Arc<AtomicBool>)>,
    hold_historian: Option<(std::sync::mpsc::Receiver<()>, Arc<AtomicBool>)>,
}

pub type Shared = Arc<Mutex<State>>;

pub struct ResponseHold {
    release: std::sync::mpsc::Sender<()>,
    pending: Arc<AtomicBool>,
}

impl ResponseHold {
    pub fn pending(&self) -> bool {
        self.pending.load(Ordering::SeqCst)
    }
}

impl Drop for ResponseHold {
    fn drop(&mut self) {
        let _ = self.release.send(());
    }
}

/// About four bytes per token, rounded up, as providers' tokenizers average on
/// English text.
pub fn tokens(bytes: usize) -> u64 {
    (bytes as u64).div_ceil(4)
}

pub struct Model {
    pub address: String,
    pub shared: Shared,
    server: Arc<tiny_http::Server>,
    stopped: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Model {
    pub fn start(window: u64) -> Self {
        let server = Arc::new(tiny_http::Server::http("127.0.0.1:0").unwrap());
        let address = server.server_addr().to_ip().unwrap().to_string();
        // Port 9999 belongs to the operator's own OpenCode server.
        assert_ne!(address.rsplit(':').next().unwrap(), "9999");
        let shared: Shared = Arc::new(Mutex::new(State {
            window: Some(window),
            ..State::default()
        }));
        let (copy, state) = (server.clone(), shared.clone());
        let stopped = Arc::new(AtomicBool::new(false));
        let done = stopped.clone();
        let thread = std::thread::spawn(move || {
            while !done.load(Ordering::SeqCst) {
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

    pub fn seen(&self) -> Vec<Seen> {
        self.shared.lock().unwrap().seen.clone()
    }

    pub fn hold_next_response(&self) -> ResponseHold {
        let (release, wait) = std::sync::mpsc::channel();
        let pending = Arc::new(AtomicBool::new(true));
        let mut state = self.shared.lock().unwrap();
        assert!(state.hold_next.is_none(), "a response is already held");
        state.hold_next = Some((wait, pending.clone()));
        ResponseHold { release, pending }
    }

    pub fn hold_historian_response(&self) -> ResponseHold {
        let (release, wait) = std::sync::mpsc::channel();
        let pending = Arc::new(AtomicBool::new(true));
        let mut state = self.shared.lock().unwrap();
        assert!(
            state.hold_historian.is_none(),
            "a historian response is already held"
        );
        state.hold_historian = Some((wait, pending.clone()));
        ResponseHold { release, pending }
    }
}

impl Drop for Model {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.server.unblock();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// The reply text for a request: a short acknowledgement naming how many messages
/// the model read, so replies differ turn to turn.
fn reply_text(message_count: usize) -> String {
    format!("Acknowledged; I read {message_count} messages.")
}

/// The text of the request's last user message: a plain string, or its text parts
/// joined, as OpenCode's openai-compatible provider sends either.
fn last_user_text(messages: &Value) -> String {
    let Some(message) = messages
        .as_array()
        .and_then(|all| all.iter().rev().find(|m| m["role"] == "user"))
    else {
        return String::new();
    };
    match &message["content"] {
        Value::String(text) => text.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(|p| p["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

fn serve(mut request: tiny_http::Request, shared: Shared) {
    let mut bytes = Vec::new();
    let _ = request.as_reader().read_to_end(&mut bytes);
    let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    let messages = body["messages"].clone();
    let message_count = messages.as_array().map_or(0, Vec::len);
    let serialized = messages.to_string();
    let input_tokens = tokens(serialized.len());
    let prompt = last_user_text(&messages);
    let historian = super::mc_historian::parse(&prompt);
    let (status, payload, content_type, held) = {
        let mut state = shared.lock().unwrap();
        let window = body["model"]
            .as_str()
            .and_then(|m| state.windows.get(m).copied())
            .or(state.window);
        let over_window = window.is_some_and(|window| input_tokens > window);
        let refusal = state.overflow_next.take().or_else(|| {
            over_window.then(|| {
                format!(
                    "This model's maximum context length is {} tokens. However, your messages resulted in {input_tokens} tokens.",
                    window.unwrap()
                )
            })
        });
        state.seen.push(Seen {
            messages: serialized,
            message_count,
            input_tokens,
            overflowed: refusal.is_some(),
            model: body["model"].as_str().unwrap_or_default().to_owned(),
            tools: body["tools"].as_array().map_or(0, Vec::len),
            max_tokens: body["max_tokens"].as_u64(),
            historian: historian.filter(|_| refusal.is_none()),
        });
        let held = if historian.is_some() {
            state.hold_historian.take()
        } else {
            state.hold_next.take()
        };
        let (status, payload, content_type) = match refusal {
            Some(text) => (
                400,
                json!({"error":{"message":text,"type":"invalid_request_error","code":"context_length_exceeded"}}).to_string(),
                "application/json",
            ),
            None => {
                let text = super::mc_historian::response(&prompt)
                    .unwrap_or_else(|| reply_text(message_count));
                let output_tokens = tokens(text.len());
                let mut payload = String::new();
                for chunk in [
                    json!({"id":"mc-live","object":"chat.completion.chunk","created":1,"choices":[{"index":0,"delta":{"role":"assistant","content":text},"finish_reason":null}]}),
                    json!({"id":"mc-live","object":"chat.completion.chunk","created":1,"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":input_tokens,"completion_tokens":output_tokens,"total_tokens":input_tokens + output_tokens,"prompt_tokens_details":{"cached_tokens":0}}}),
                ] {
                    payload.push_str(&format!("data: {chunk}\n\n"));
                }
                payload.push_str("data: [DONE]\n\n");
                (200, payload, "text/event-stream")
            }
        };
        (status, payload, content_type, held)
    };
    if let Some((held, pending)) = held {
        let _ = held.recv_timeout(Duration::from_secs(30));
        pending.store(false, Ordering::SeqCst);
    }
    let response = tiny_http::Response::from_string(payload)
        .with_status_code(status)
        .with_header(tiny_http::Header::from_bytes("Content-Type", content_type).unwrap());
    let _ = request.respond(response);
}

#[test]
fn an_ordinary_response_can_be_held_after_recording_its_request() {
    use std::io::{Read, Write};
    let model = Model::start(12_000);
    let hold = model.hold_next_response();
    let mut stream = std::net::TcpStream::connect(&model.address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let body = json!({"model": "fake", "messages": [{"role": "user", "content": "§9§ after the cut"}], "stream": true}).to_string();
    write!(stream, "POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while model.seen().is_empty() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let seen = model.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].model, "fake");
    assert!(!seen[0].overflowed);
    assert!(hold.pending());
    let mut byte = [0];
    assert!(matches!(
        stream.read(&mut byte).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
    ));
    drop(hold);
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    assert!(answer.contains("Acknowledged; I read 1 messages."));
}

#[test]
fn usage_is_four_bytes_per_token_and_an_over_window_request_is_refused() {
    use std::io::{Read, Write};
    let model = Model::start(100);
    let post = |messages: Value| {
        let mut stream = std::net::TcpStream::connect(&model.address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let body = json!({"model":"fake","messages":messages,"stream":true}).to_string();
        write!(stream, "POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    };
    let small = json!([{"role":"user","content":"hello"}]);
    let answer = post(small.clone());
    assert!(answer.contains("Acknowledged; I read 1 messages."));
    assert!(answer.contains(&format!(
        "\"prompt_tokens\":{}",
        tokens(small.to_string().len())
    )));
    let large = json!([{"role":"user","content":"x".repeat(800)}]);
    assert!(post(large).contains("maximum context length is 100 tokens"));
    model.shared.lock().unwrap().overflow_next = Some("prompt is too long".into());
    assert!(post(small).contains("prompt is too long"));
    let seen = model.seen();
    assert_eq!(
        seen.iter().map(|s| s.overflowed).collect::<Vec<_>>(),
        [false, true, true]
    );
}

#[test]
fn a_historian_prompt_is_answered_with_the_scripted_compartment() {
    use std::io::{Read, Write};
    let model = Model::start(100_000);
    let post = |body: Value| {
        let mut stream = std::net::TcpStream::connect(&model.address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let body = body.to_string();
        write!(stream, "POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    };
    let prompt = include_str!("historian_pairs/pair-3.prompt.txt");
    let expected = include_str!("historian_pairs/pair-3.response.xml");
    // OpenCode sends the user message as text parts; the system prompt is ignored.
    let answer = post(json!({"model": "historian", "stream": true, "messages": [
        {"role": "system", "content": "# Historian"},
        {"role": "user", "content": [{"type": "text", "text": prompt}]},
    ]}));
    let streamed = answer
        .lines()
        .filter_map(|l| l.strip_prefix("data: "))
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter_map(|c| {
            c["choices"][0]["delta"]["content"]
                .as_str()
                .map(str::to_owned)
        })
        .collect::<String>();
    assert_eq!(streamed, expected);
    // An ordinary turn still gets the acknowledgement.
    let ordinary = post(json!({"model": "fake", "stream": true, "messages": [
        {"role": "user", "content": "hello"},
    ]}));
    assert!(ordinary.contains("Acknowledged; I read 1 messages."));
    let seen = model.seen();
    assert_eq!(
        seen.iter()
            .map(|s| (s.model.as_str(), s.historian.map(|c| (c.start, c.end))))
            .collect::<Vec<_>>(),
        [("historian", Some((9, 13))), ("fake", None)]
    );
}
