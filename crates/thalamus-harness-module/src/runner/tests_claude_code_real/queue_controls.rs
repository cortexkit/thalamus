//! Direct stream-json probes: the runner does not yet send these queue controls.
use super::*;
use crate::claude_code::process::{Child, ChildStdin, ChildStdout};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

const FIRST: &str = "11111111-1111-4111-8111-111111111111";
const WAITING: &str = "ABCDEFAB-2222-4222-8222-222222222222";
const RESENT: &str = "33333333-3333-4333-8333-333333333333";
const WORDS: &str = "QUEUE_WAITING_WORDS";
const DEBUG_LOG: &str = "claude-debug.log";

struct Probe {
    root: PathBuf,
    out: PathBuf,
    spec: crate::claude_code::process::Spec,
    stdin: ChildStdin,
    child: Child,
    events: Vec<Value>,
    rx: tokio::sync::mpsc::UnboundedReceiver<Value>,
    _server: Kill,
}

impl Probe {
    async fn start(name: &str) -> Self {
        Self::start_with_debug(name, false).await
    }

    async fn start_with_debug(name: &str, debug: bool) -> Self {
        use std::io::BufRead;
        let root = crate::tests::scratch::scratch(name);
        let out = root.join("standin");
        std::fs::create_dir_all(&out).unwrap();
        let mut server = std::process::Command::new("python3")
            .arg(repo().join("probes/claude-code-linux/queue-controls-standin.py"))
            .arg("--out")
            .arg(&out)
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        std::io::BufReader::new(server.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let ports: Value = serde_json::from_str(&line).unwrap();
        let project = root.join("project");
        std::fs::create_dir_all(&project).unwrap();
        let executable = PathBuf::from(std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").unwrap());
        #[cfg(unix)]
        let executable = if debug {
            let path = executable.canonicalize().unwrap();
            let path = path.to_str().unwrap().replace('\'', "'\"'\"'");
            crate::claude_code::process::tests::script(
                &root,
                "claude-with-debug",
                &format!("exec '{path}' --debug-file ../{DEBUG_LOG} \"$@\""),
            )
        } else {
            executable
        };
        #[cfg(not(unix))]
        let _ = debug;
        let spec = crate::claude_code::process::Spec {
            executable,
            folder: root.join("session"),
            project,
            session: uuid::Uuid::new_v4(),
            resume: false,
            resume_interrupted_turn: false,
            viewed: false,
            model: "claude-haiku-5-5".into(),
            system: SYSTEM.into(),
            mcp_config: json!({"mcpServers": {"queue-probe": {
                "type": "http", "url": format!("http://127.0.0.1:{}/mcp", ports["mcp"])
            }}}),
            allowed_tools: vec!["mcp__queue-probe__wait".into()],
            plugin: Some(repo().join("claude-code-plugin/thalamus")),
            gateway: format!("http://127.0.0.1:{}", ports["model"]),
            launch_secret: "queue-probe-not-a-real-key".into(),
        };
        let started = crate::claude_code::process::start(&spec).unwrap();
        let rx = Self::read_stdout(started.stdout);
        Self {
            root,
            out,
            spec,
            stdin: started.stdin,
            child: started.child,
            events: vec![],
            rx,
            _server: Kill(server),
        }
    }

    fn read_stdout(stdout: ChildStdout) -> tokio::sync::mpsc::UnboundedReceiver<Value> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut lines = tokio::io::BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let Ok(event) = serde_json::from_str(&line) else {
                    continue;
                };
                if tx.send(event).is_err() {
                    break;
                }
            }
        });
        rx
    }

    async fn send(&mut self, line: Value) {
        self.stdin
            .write_all(format!("{line}\n").as_bytes())
            .await
            .unwrap();
        self.stdin.flush().await.unwrap();
    }

    async fn user(&mut self, id: &str, text: &str, priority: Option<&str>) {
        let mut line: Value =
            serde_json::from_str(&crate::claude_code::stream::prompt_line(id, text, &[])).unwrap();
        if let Some(priority) = priority {
            line["priority"] = json!(priority);
        }
        self.send(line).await;
    }

    async fn event(&mut self, wanted: impl Fn(&Value) -> bool) -> Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            let event = tokio::time::timeout_at(deadline, self.rx.recv())
                .await
                .expect("queue probe awaited stdout for 60s")
                .expect("Claude stdout closed");
            let found = wanted(&event);
            self.events.push(event.clone());
            if found {
                return event;
            }
        }
    }

    async fn control(&mut self, id: &str, request: Value) -> Value {
        self.send(json!({"type": "control_request", "request_id": id, "request": request}))
            .await;
        self.event(|e| e["type"] == "control_response" && e["response"]["request_id"] == id)
            .await
    }

    async fn queued(&mut self) {
        self.user(WAITING, WORDS, Some("later")).await;
        let event = self
            .event(|e| {
                e["type"] == "command_lifecycle"
                    && e["command_uuid"] == WAITING
                    && e["state"] == "queued"
            })
            .await;
        assert_eq!(event["command_uuid"], WAITING);
    }

    async fn gate(&self, name: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while !self.out.join(name).exists() {
            assert!(tokio::time::Instant::now() < deadline, "no {name}");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    fn release(&self, name: &str) {
        std::fs::write(self.out.join(name), "go").unwrap();
    }

    async fn tool_stream_settled(&self) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let log = self.root.join(DEBUG_LOG);
        while !std::fs::read_to_string(&log)
            .unwrap_or_default()
            .contains("hooks module thalamus@inline turn.step stream settled in")
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "Claude Code did not finish the tool-call reply's turn.step stream"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn requests(&self) -> Vec<Value> {
        std::fs::read_to_string(self.out.join("requests.jsonl"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|row| row["kind"] == "main")
            .map(|row| serde_json::from_str(row["body"].as_str().unwrap()).unwrap())
            .collect()
    }

    async fn request_count(&self, count: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while self.requests().len() < count {
            assert!(
                tokio::time::Instant::now() < deadline,
                "model did not get request {count}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    fn journal(&self) -> String {
        std::fs::read_to_string(crate::claude_code::process::session_file(
            &self.spec.folder,
            &self.spec.project,
            self.spec.session,
        ))
        .unwrap_or_default()
    }

    async fn result(&mut self) -> Value {
        self.event(|e| e["type"] == "result").await
    }

    async fn completed(&mut self, id: &str) {
        self.event(|e| {
            e["type"] == "command_lifecycle" && e["command_uuid"] == id && e["state"] == "completed"
        })
        .await;
    }

    async fn journal_contains(&self, text: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while !self.journal().contains(text) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "journal never persisted {text}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    async fn stop(&mut self) {
        #[cfg(unix)]
        let _ = self.child.start_kill();
        #[cfg(windows)]
        let _ = self.child.stop(|| {}).await;
        let _ = self.child.wait().await;
    }

    async fn resume(&mut self) {
        self.spec.resume = true;
        let started = crate::claude_code::process::start(&self.spec).unwrap();
        self.stdin = started.stdin;
        self.child = started.child;
        self.rx = Self::read_stdout(started.stdout);
    }

    fn evidence(&self, name: &str) {
        // Do not print model metadata, init's paths/account, or whole transcript rows.
        let fields = [
            "type",
            "subtype",
            "state",
            "command_uuid",
            "response",
            "terminal_reason",
            "user_message_uuid",
            "user_message_uuids",
            "queued_turn_count",
        ];
        let events: Vec<Value> = self
            .events
            .iter()
            .filter(|e| {
                matches!(
                    e["type"].as_str(),
                    Some("command_lifecycle" | "control_response" | "result")
                )
            })
            .map(|e| {
                Value::Object(
                    fields
                        .iter()
                        .filter_map(|key| e.get(*key).map(|v| ((*key).into(), v.clone())))
                        .collect(),
                )
            })
            .collect();
        let requests: Vec<Value> = self
            .requests()
            .iter()
            .map(|r| {
                json!({
                    "waiting": r["messages"].to_string().contains(WORDS),
                    "tool_result": r["messages"].to_string().contains("QUEUE_TOOL_FINISHED"),
                    "interrupted": r["messages"].to_string().contains("interrupted"),
                })
            })
            .collect();
        let rows: Vec<Value> = self
            .journal()
            .lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .filter(|r| {
                let s = r.to_string();
                s.contains(WORDS) || s.contains("interrupted") || s.contains("abort")
            })
            .map(|r| {
                json!({"type": r["type"], "subtype": r["subtype"], "uuid": r["uuid"], "operation":r["operation"], "keys":r.as_object().map(|o| o.keys().collect::<Vec<_>>()),
            "content":r["content"].as_str().filter(|s| *s == WORDS),
            "attachment_type": r["attachment"]["type"], "waiting": r.to_string().contains(WORDS),
            "interrupted": r.to_string().contains("interrupted")})
            })
            .collect();
        let journal = self.journal();
        let markers: Vec<_> = [
            "[Request interrupted by user]",
            "[Request interrupted by user for tool use]",
            "Interrupted by user",
            "Tool execution was interrupted",
        ]
        .into_iter()
        .filter(|m| journal.contains(m))
        .collect();
        println!(
            "QUEUE_EVIDENCE {name} {}",
            json!({"events":events,"requests":requests,"rows":rows,"markers":markers})
        );
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        #[cfg(unix)]
        let _ = self.child.start_kill();
        #[cfg(windows)]
        self.child.discard();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_queue_later_and_capabilities() {
    let mut p = Probe::start("cc-queue-later").await;
    p.user(FIRST, "[[script:queue-tool]] QUEUE_FIRST", None)
        .await;
    let init = p
        .event(|e| e["type"] == "system" && e["subtype"] == "init")
        .await;
    let capabilities: Vec<_> = init["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|v| v.as_str().is_some_and(|s| s.starts_with("interrupt_")))
        .cloned()
        .collect();
    println!("QUEUE_CAPABILITIES {}", json!(capabilities));
    for flag in [
        "interrupt_send_now_v1",
        "interrupt_cancel_queued_v1",
        "interrupt_requeue_taken_v1",
    ] {
        assert!(capabilities.contains(&json!(flag)), "missing {flag}");
    }
    p.gate("tool-started").await;
    p.queued().await;
    p.release("release-tool");
    p.request_count(2).await;
    assert!(
        !p.requests()[1]["messages"].to_string().contains(WORDS),
        "later joined at the tool boundary"
    );
    p.release("release-end");
    let first = p.result().await;
    let second = p.result().await;
    p.completed(WAITING).await;
    assert_eq!(first["is_error"], false);
    assert_eq!(second["is_error"], false);
    assert_eq!(first["user_message_uuid"], FIRST);
    assert_eq!(second["user_message_uuid"], WAITING);
    assert_eq!(p.requests().len(), 3);
    assert!(p.requests()[2]["messages"].to_string().contains(WORDS));
    p.evidence("later");
    p.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_queue_cancel_pending_and_taken() {
    let mut p = Probe::start("cc-queue-cancel").await;
    p.user(FIRST, "[[script:queue-tool]] QUEUE_FIRST", None)
        .await;
    p.gate("tool-started").await;
    p.queued().await;
    let wrong_case = p
        .control(
            "wrong-case",
            json!({"subtype":"cancel_async_message", "message_uuid":WAITING.to_lowercase()}),
        )
        .await;
    assert_eq!(wrong_case["response"]["response"]["cancelled"], false);
    let taken = p
        .control(
            "taken",
            json!({"subtype":"cancel_async_message", "message_uuid":FIRST}),
        )
        .await;
    assert_eq!(taken["response"]["response"]["cancelled"], false);
    let cancelled = p
        .control(
            "cancel",
            json!({"subtype":"cancel_async_message", "message_uuid":WAITING}),
        )
        .await;
    assert_eq!(cancelled["response"]["response"]["cancelled"], true);
    p.release("release-tool");
    p.release("release-end");
    assert_eq!(p.result().await["is_error"], false);
    p.completed(FIRST).await;
    assert_eq!(p.requests().len(), 2);
    assert!(p
        .requests()
        .iter()
        .all(|r| !r["messages"].to_string().contains(WORDS)));
    let rows: Vec<Value> = p
        .journal()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(rows
        .iter()
        .any(|r| r["type"] == "queue-operation" && r.to_string().contains(WORDS)));
    assert!(
        rows.iter()
            .filter(|r| r["type"] != "queue-operation")
            .all(|r| !r.to_string().contains(WORDS)),
        "cancelled text reached the conversation or request journal"
    );
    p.evidence("cancel");
    p.stop().await;
}

async fn send_now(streaming: bool) {
    let mut p = Probe::start_with_debug(
        if streaming {
            "cc-queue-now-stream"
        } else {
            "cc-queue-now-tool"
        },
        !streaming,
    )
    .await;
    if !streaming {
        p.release("hold-tool-stream");
    }
    p.user(
        FIRST,
        if streaming {
            "[[script:queue-stream]] QUEUE_FIRST"
        } else {
            "[[script:queue-tool]] QUEUE_FIRST"
        },
        None,
    )
    .await;
    p.gate(if streaming {
        "stream-started"
    } else {
        "tool-started"
    })
    .await;
    if !streaming {
        p.gate("tool-stream-held").await;
    }
    p.queued().await;
    if !streaming {
        // The MCP tool can start before the model reply ends. Even the raw message_stop
        // event can arrive before Claude Code finishes forwarding the reply through the
        // plugin's turn.step hook. Wait for the hook to settle with the MCP response held.
        p.release("release-tool-stream");
        p.tool_stream_settled().await;
    }
    let response = p
        .control(
            "send-now",
            json!({"subtype":"interrupt", "send_now":true, "message_uuid":WAITING}),
        )
        .await;
    assert_eq!(response["response"]["subtype"], "success");
    assert_eq!(response["response"]["response"]["send_now"], "stopped");
    assert_eq!(
        response["response"]["response"]["still_queued"],
        json!([WAITING])
    );
    p.release("release-stream");
    p.release("release-end");
    let first = p.result().await;
    assert_eq!(
        first["terminal_reason"],
        if streaming {
            "aborted_streaming"
        } else {
            "aborted_tools"
        }
    );
    assert_eq!(first["subtype"], "error_during_execution");
    p.release("release-tool");
    assert_eq!(p.result().await["is_error"], false);
    assert_eq!(p.requests().len(), 2);
    assert!(p.journal().contains(if streaming {
        "[Request interrupted by user]"
    } else {
        "[Request interrupted by user for tool use]"
    }));
    assert!(p
        .requests()
        .iter()
        .any(|r| r["messages"].to_string().contains(WORDS)));
    let response = p
        .control(
            "send-now-taken",
            json!({"subtype":"interrupt", "send_now":true, "message_uuid":WAITING}),
        )
        .await;
    assert_eq!(
        response["response"]["response"]["send_now"],
        "nothing_waiting"
    );
    p.evidence(if streaming {
        "send-now-stream"
    } else {
        "send-now-tool"
    });
    p.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_queue_send_now_during_tool() {
    send_now(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_queue_send_now_during_stream() {
    send_now(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_queue_cancel_then_resend_steers() {
    let mut p = Probe::start("cc-queue-resend").await;
    p.user(FIRST, "[[script:queue-tool]] QUEUE_FIRST", None)
        .await;
    p.gate("tool-started").await;
    p.queued().await;
    let cancelled = p
        .control(
            "cancel",
            json!({"subtype":"cancel_async_message", "message_uuid":WAITING}),
        )
        .await;
    assert_eq!(cancelled["response"]["response"]["cancelled"], true);
    p.user(RESENT, WORDS, None).await;
    p.event(|e| {
        e["type"] == "command_lifecycle" && e["command_uuid"] == RESENT && e["state"] == "queued"
    })
    .await;
    p.release("release-tool");
    p.request_count(2).await;
    assert!(p.requests()[1]["messages"].to_string().contains(WORDS));
    let taken = p
        .control(
            "taken",
            json!({"subtype":"cancel_async_message", "message_uuid":RESENT}),
        )
        .await;
    assert_eq!(taken["response"]["response"]["cancelled"], false);
    p.release("release-end");
    let result = p.result().await;
    assert_eq!(result["is_error"], false);
    assert_eq!(result["user_message_uuids"], json!([FIRST, RESENT]));
    p.completed(FIRST).await;
    assert_eq!(p.requests().len(), 2);
    assert!(!p.journal().contains("[Request interrupted by user"));
    p.evidence("cancel-resend");
    p.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_queue_restart_waiting() {
    let mut p = Probe::start("cc-queue-restart").await;
    p.user(FIRST, "[[script:queue-tool]] QUEUE_FIRST", None)
        .await;
    p.gate("tool-started").await;
    p.queued().await;
    p.journal_contains(WORDS).await;
    p.evidence("before-restart");
    p.stop().await;
    p.release("release-tool");
    p.release("release-end");
    p.resume().await;
    p.user(RESENT, "[[script:plain]] QUEUE_AFTER_RESTART", None)
        .await;
    let result = p.result().await;
    assert_eq!(result["is_error"], false);
    assert_eq!(result["user_message_uuid"], RESENT);
    assert_eq!(p.requests().len(), 2);
    assert!(p
        .requests()
        .iter()
        .all(|r| !r["messages"].to_string().contains(WORDS)));
    let rows: Vec<Value> = p
        .journal()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(rows
        .iter()
        .any(|r| r["type"] == "queue-operation" && r["content"] == WORDS));
    assert!(rows
        .iter()
        .filter(|r| r["type"] != "queue-operation")
        .all(|r| !r.to_string().contains(WORDS)));
    let cancelled = p
        .control(
            "after-restart",
            json!({"subtype":"cancel_async_message", "message_uuid":WAITING}),
        )
        .await;
    assert_eq!(cancelled["response"]["response"]["cancelled"], false);
    p.evidence("restart");
    p.stop().await;
}
