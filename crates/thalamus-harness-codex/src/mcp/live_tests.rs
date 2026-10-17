//! The module-tool front and Codex's own `apply_patch` against a real codex-cli 0.144.0
//! app-server on the sealed `crate::host::Host`. A loopback fake Responses provider is the
//! only model, so no credentials or quota are used and the operator's Codex home is never
//! read. The model calls the front's `echo` tool once, by the measured namespace
//! `mcp__thalamus`, then adds one file in the private workspace with `apply_patch`. Ignored
//! in CI, which has no Codex: run it by hand with `THALAMUS_CODEX_BIN` naming the pinned
//! executable. It fails when that is unset rather than passing without Codex.
use super::*;
use crate::config::SealedConfig;
use crate::host::Host;
use crate::protocol::{Event, Method};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::AtomicBool;
use std::thread::{self, JoinHandle};

const PATCH: &str =
    "*** Begin Patch\n*** Add File: patched.txt\n+PATCHED_BY_APPLY_PATCH\n*** End Patch\n";

/// A loopback Responses endpoint that scripts one turn from what the request already holds:
/// first a namespaced module-tool call, then (once its output is present) an `apply_patch`
/// call, then (once that output is present) a final message.
struct Provider {
    url: String,
    stop: Arc<AtomicBool>,
    bodies: Arc<Mutex<Vec<Value>>>,
    thread: Option<JoinHandle<()>>,
}
impl Provider {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!(
            "http://127.0.0.1:{}/v1",
            listener.local_addr().unwrap().port()
        );
        let stop = Arc::new(AtomicBool::new(false));
        let bodies = Arc::new(Mutex::new(Vec::new()));
        let (s, b) = (stop.clone(), bodies.clone());
        let worker = thread::spawn(move || {
            let mut workers = Vec::new();
            while !s.load(std::sync::atomic::Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let b = b.clone();
                        workers.push(thread::spawn(move || serve(stream, &b)));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5))
                    }
                    Err(e) => panic!("fake provider accept: {e}"),
                }
            }
            for worker in workers {
                let _ = worker.join();
            }
        });
        Self {
            url,
            stop,
            bodies,
            thread: Some(worker),
        }
    }
    fn bodies(&self) -> Vec<Value> {
        self.bodies.lock().unwrap().clone()
    }
}
impl Drop for Provider {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(worker) = self.thread.take() {
            let _ = worker.join();
        }
    }
}

/// The input item of `kind` answering `call_id`, if the request carries one.
fn output_for<'a>(body: &'a Value, kind: &str, call_id: &str) -> Option<&'a Value> {
    body["input"]
        .as_array()?
        .iter()
        .find(|item| item["type"] == kind && item["call_id"] == call_id)
}

fn serve(stream: TcpStream, bodies: &Mutex<Vec<Value>>) {
    // On macOS an accepted socket inherits the listener's non-blocking mode.
    stream.set_nonblocking(false).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut reader = BufReader::new(stream);
    let mut length = 0;
    let mut first = String::new();
    if reader.read_line(&mut first).is_err() {
        return;
    }
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).is_err() {
            return;
        }
        if line == "\r\n" || line.is_empty() {
            break;
        }
        if let Some((key, value)) = line.split_once(':') {
            if key.eq_ignore_ascii_case("content-length") {
                length = value.trim().parse::<usize>().unwrap();
            }
        }
    }
    assert!(length <= 8 * 1024 * 1024);
    let mut body = vec![0; length];
    if reader.read_exact(&mut body).is_err() {
        return;
    }
    if first.starts_with("GET ") {
        let _ = reader.get_mut().write_all(
            b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"data\":[]}",
        );
        return;
    }
    let body: Value = serde_json::from_slice(&body).unwrap();
    bodies.lock().unwrap().push(body.clone());
    let n = bodies.lock().unwrap().len();
    let item = if output_for(&body, "custom_tool_call_output", "call_patch").is_some() {
        json!({"type":"message","id":format!("msg_{n}"),"role":"assistant","status":"completed","content":[{"type":"output_text","text":"offline-ok"}]})
    } else if output_for(&body, "function_call_output", "call_mcp").is_some() {
        json!({"type":"custom_tool_call","id":format!("ctc_{n}"),"status":"completed","call_id":"call_patch","name":"apply_patch","input":PATCH})
    } else {
        // Codex 0.144.0 dispatches an MCP tool call only as `namespace` `mcp__thalamus` plus the
        // bare tool name; a flat `mcp__thalamus__echo` name was answered `unsupported call`.
        json!({"type":"function_call","id":format!("fc_{n}"),"call_id":"call_mcp","namespace":"mcp__thalamus","name":"echo","arguments":"{\"text\": \"synthetic\"}"})
    };
    let events = [
        json!({"type":"response.created","response":{"id":format!("resp_{n}")}}),
        json!({"type":"response.output_item.added","output_index":0,"item":item}),
        json!({"type":"response.output_item.done","output_index":0,"item":item}),
        json!({"type":"response.completed","response":{"id":format!("resp_{n}"),"status":"completed","output":[item],"usage":{"input_tokens":40,"output_tokens":8,"total_tokens":48}}}),
    ];
    let payload: String = events
        .iter()
        .map(|e| format!("event: {}\ndata: {e}\n\n", e["type"].as_str().unwrap()))
        .collect();
    let response = format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}", payload.len());
    let _ = reader.get_mut().write_all(response.as_bytes());
}

/// Names of the tools a model request advertises; a namespace lists its members as
/// `namespace/name`.
fn advertised(body: &Value) -> Vec<String> {
    let mut names = Vec::new();
    for tool in body["tools"].as_array().into_iter().flatten() {
        let name = tool["name"]
            .as_str()
            .unwrap_or(tool["type"].as_str().unwrap_or("?"));
        names.push(name.to_owned());
        for member in tool["tools"].as_array().into_iter().flatten() {
            names.push(format!("{name}/{}", member["name"].as_str().unwrap_or("?")));
        }
    }
    names
}

#[test]
#[ignore = "requires THALAMUS_CODEX_BIN pointing at installed codex-cli 0.144.0; private fake Responses provider only"]
fn real_codex_module_tool_and_apply_patch() {
    let binary = std::env::var_os("THALAMUS_CODEX_BIN")
        .expect("set THALAMUS_CODEX_BIN to the pinned installed Codex executable");
    let front = LiveFront::start();
    let provider = Provider::start();
    // Scratch lives under TMPDIR rather than a fixed /tmp path, which a sandboxed shell
    // may not be allowed to write; the root's ancestors are audited like any root.
    let temp = tempfile::tempdir().unwrap();
    let config = SealedConfig::create(
        &temp.path().join("sealed"),
        &provider.url,
        &front.server.binding(),
    )
    .unwrap();
    let t = Duration::from_secs(30);
    let mut host = Host::launch(std::path::Path::new(&binary), config, t).unwrap();
    let id = host.identity().clone();
    let policy = host.tool_policy().expect("audited tool policy").clone();
    eprintln!("effective tool policy: {policy:?}");
    assert_eq!(policy.sandbox_mode, "workspace-write");
    assert!(!policy.network_access);
    assert_eq!(policy.module_tools, vec!["echo".to_string()]);
    assert_eq!(policy.module_endpoint, front.server.endpoint());

    let workspace = host.workspace();
    let started = host
        .call(
            Method::ThreadStart,
            json!({"cwd":workspace,"model":"gpt-5.4","modelProvider":"thalamus","baseInstructions":"Private offline harness session.","approvalPolicy":"never","sandbox":"workspace-write"}),
            t,
        )
        .unwrap();
    // `Host::call` refuses a thread whose reported sandbox is not workspace-write with network
    // off, so reaching here means it matched; print and spot-check it as live evidence.
    eprintln!("thread sandbox: {}", started["sandbox"]);
    assert_eq!(started["sandbox"]["type"], "workspaceWrite");
    assert_eq!(started["sandbox"]["networkAccess"], false);
    let thread = started["thread"]["id"].as_str().unwrap().to_owned();
    // The runner registers the session's own thread with the module as soon as it exists.
    front.owners.insert(&thread, "session-head");
    host.call(
        Method::TurnStart,
        json!({"threadId":thread,"clientUserMessageId":"00000000-0000-4000-8000-000000000001","input":[{"type":"text","text":"CALL_MODULE_TOOL_THEN_PATCH"}]}),
        t,
    )
    .unwrap();
    let mut items = Vec::new();
    let end = loop {
        match host.next_event(t).unwrap() {
            Event::Notification { method, params } if method == "turn/completed" => break params,
            Event::Notification { method, params } if method == "item/completed" => {
                items.push(params["item"].clone())
            }
            // Module tools use `default_tools_approval_mode = "approve"` and native tools run
            // with approval policy `never`, so Codex has no reason to ask; any request here
            // means a call would have waited on an approval.
            Event::ServerRequest { kind, params, .. } => {
                panic!("unexpected approval request {kind:?}: {params}")
            }
            _ => {}
        }
    };
    let bodies = provider.bodies();
    for (n, body) in bodies.iter().enumerate() {
        eprintln!("model request {n} tools: {:?}", advertised(body));
    }
    assert_eq!(end["turn"]["status"], "completed", "{end}");

    // The module saw exactly one call, attributed to the session's thread.
    let calls = front.carrier.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0].0, AgentRef("session-head".into()));
    assert_eq!(calls[0].1, "echo");
    assert_eq!(calls[0].3, json!({"text": "synthetic"}));
    let mcp_output = bodies
        .iter()
        .find_map(|body| output_for(body, "function_call_output", "call_mcp"))
        .expect("module tool output reached the model");
    assert!(
        mcp_output.to_string().contains("synthetic")
            && !mcp_output.to_string().contains(UNATTRIBUTABLE),
        "{mcp_output}"
    );

    // apply_patch ran inside the workspace sandbox and wrote only there.
    let patch_output = bodies
        .iter()
        .find_map(|body| output_for(body, "custom_tool_call_output", "call_patch"))
        .expect("apply_patch output reached the model");
    assert_eq!(
        std::fs::read_to_string(workspace.join("patched.txt")).unwrap_or_default(),
        "PATCHED_BY_APPLY_PATCH\n",
        "apply_patch did not write the workspace file: {patch_output}"
    );
    assert!(items.iter().any(|item| item["type"] == "mcpToolCall"));
    assert!(items
        .iter()
        .any(|item| item["type"] == "fileChange" && item["status"] == "completed"));

    // The first request advertises the kept built-ins and none of the switched-off ones.
    let tools = advertised(&bodies[0]);
    for kept in ["apply_patch", "exec_command", "write_stdin"] {
        assert!(tools.iter().any(|t| t == kept), "{kept} missing: {tools:?}");
    }
    for gone in ["web_search", "get_goal", "create_goal", "update_goal"] {
        assert!(
            !tools.iter().any(|t| t == gone),
            "{gone} advertised: {tools:?}"
        );
    }

    host.stop().unwrap();
    assert_eq!(
        unsafe { libc::kill(-(id.group as i32), 0) },
        -1,
        "owned process group survived"
    );
}
