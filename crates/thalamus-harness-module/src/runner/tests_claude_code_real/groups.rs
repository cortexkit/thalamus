//! Real Claude Code 2.1.318 tests of the runner groups a Claude Code session serves from
//! the shared runner code: sends whose text Claude Code could take for one of its own
//! commands, and a plan sender's interrupt. They use the parent module's rig.
use super::*;

/// The session file the runner reads session `reference`'s history from.
fn session_file(rig: &Rig, reference: &str) -> PathBuf {
    let Some(super::super::store::harness_content::ContentLocator::ClaudeCode { file, .. }) = rig
        .runner
        .store
        .snapshot(reference, |tx| tx.content_locator())
        .unwrap()
    else {
        panic!("a Claude Code session names its session file");
    };
    file
}

/// Wait up to 90 seconds for `run` to end and return its status. A run that doesn't end
/// fails the test with what Claude Code wrote to its session file and which model requests
/// the stand-in received, so the failure says how far Claude Code got.
async fn ended(rig: &Rig, binding: &super::super::Binding, run: &Value, label: &str) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(90);
    loop {
        let status = rig
            .call(binding, "run.status", json!({"run_id": run}))
            .await;
        if !matches!(status["state"].as_str(), Some("active" | "paused")) {
            return status;
        }
        if tokio::time::Instant::now() > deadline {
            let reference = binding.session_ref().unwrap();
            let file = std::fs::read_to_string(session_file(rig, &reference)).unwrap_or_default();
            let asked: Vec<String> = std::fs::read_to_string(rig.out.join("requests.jsonl"))
                .unwrap_or_default()
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .map(|entry| {
                    let body: Value = entry["body"]
                        .as_str()
                        .and_then(|body| serde_json::from_str(body).ok())
                        .unwrap_or_default();
                    let last = body["messages"]
                        .as_array()
                        .and_then(|messages| messages.last())
                        .map(Value::to_string)
                        .unwrap_or_default();
                    format!("{} {} {last}", entry["kind"], entry["path"])
                })
                .collect();
            panic!(
                "{label}: run {run} did not end: {status}\nsession file:\n{file}\nrequests:\n{}",
                asked.join("\n")
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

/// The text a person's message says: its string content, or its text blocks joined.
fn said(message: &Value) -> Vec<String> {
    match &message["content"] {
        Value::String(text) => vec![text.clone()],
        Value::Array(blocks) => blocks
            .iter()
            .filter(|block| block["type"] == "text")
            .filter_map(|block| block["text"].as_str().map(str::to_owned))
            .collect(),
        _ => Vec::new(),
    }
}

impl Rig {
    /// Put the module's gateway between Claude Code and the stand-in model, as a module
    /// start does: Claude Code's model requests reach the stand-in as the gateway forwards
    /// them. Its vault is the gateway tests' stand-in, and routing has no say, so every
    /// request goes out on the vault's first subscription. Call it before the first send.
    async fn through_gateway(&self) -> crate::claude_code::gateway::Gateway {
        use crate::claude_code::gateway::{self, tests as stand_in};
        let gateway = gateway::Gateway::start(gateway::GatewayConfig {
            upstream: gateway::Upstream::plain_http(&format!("127.0.0.1:{}", self.port)).unwrap(),
            sessions: self.host.clone(),
            vault: gateway::Vault::new(Arc::new(stand_in::FakeVault::new())),
        })
        .await
        .unwrap();
        self.host.set_gateway(gateway.base_url());
        gateway
    }
}

/// Sends that 2.1.318 would otherwise run as its own commands: clearing the conversation,
/// compacting it, switching the model (to a name it can't take and to one it can), and a
/// command it doesn't know. Then a person's text that itself starts with the host's mark,
/// and one with a `/` later in the text.
const PERSON_SENDS: [&str; 7] = [
    "/clear",
    "/compact",
    "/model x",
    "/model claude-opus-4-5",
    "/foo bar",
    "\u{E000}/clear",
    "a /clear later",
];

/// Steers 2.1.318 would otherwise run as commands (or drop), and one that itself starts
/// with the host's mark.
const STEER_SENDS: [&str; 3] = ["/clear", "/model claude-opus-4-5", "\u{E000}/steer"];

/// The first test of this phase's groups: a send whose text starts with `/` is a message
/// for the model, never one of Claude Code's own commands. The host writes it to stdin
/// with its mark in front, the gateway takes the mark off before the model sees the
/// request, and the session-file reader before any read. Each of [`PERSON_SENDS`] reaches
/// the model, through the gateway, as exactly the text sent: the newest user message of
/// its own request, which still carries every turn before it (nothing was cleared or
/// compacted) under the session's model (no model was switched), and its run completes on
/// the model's answer. The session file holds each as one user row of the text the host
/// wrote (the mark in front only where the text starts with `/` or the mark), with no
/// command rows anywhere; the stand-in is never asked for a summary; and reads serve each
/// as exactly the text sent. Each of [`STEER_SENDS`], steered into a running turn, is
/// delivered and reaches the model and the reads as exactly the text sent, inside Claude
/// Code's own steer wrapper (`prompt_text::STEER_WRAPPER`, whose wording this proves).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_takes_a_slash_send_as_plain_user_text() {
    use crate::claude_code::stream::prompt_text;
    let rig = Rig::start("real-claude-code-slash").await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-slash");
    let reference = binding.session_ref().unwrap();
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:plain]] remember the word apple", "send_id": "cc-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    let status = ended(&rig, &binding, &run, "the first turn").await;
    assert_eq!(status["state"], "completed", "{status}");
    let mut before = vec!["remember the word apple"];
    for (at, text) in PERSON_SENDS.into_iter().enumerate() {
        let asked = rig.requests().len();
        let send_id = format!("cc-person-{at}");
        let run = rig
            .start_run(
                &binding,
                json!({"prompt": text, "send_id": send_id, "model": model()}),
            )
            .await;
        let status = ended(&rig, &binding, &run, text).await;
        assert_eq!(status["state"], "completed", "{text:?}: {status}");
        let sent = rig.requests();
        assert!(
            sent.len() > asked,
            "{text:?}: the model was asked nothing; Claude Code ran its own command"
        );
        let request = &sent[asked];
        let messages = request["messages"].as_array().unwrap();
        let newest = messages
            .iter()
            .rev()
            .find(|message| message["role"] == "user")
            .unwrap();
        assert_eq!(said(newest), [text], "{text:?}: the newest user message");
        assert_eq!(request["model"], "claude-haiku-5-5", "{text:?}");
        let users: Vec<String> = messages
            .iter()
            .filter(|message| message["role"] == "user")
            .flat_map(said)
            .collect();
        for earlier in &before {
            assert!(
                users.iter().any(|said| said.contains(earlier)),
                "{text:?}: {earlier:?} is still in the request: {users:?}"
            );
        }
        before.push(text);
        let delivered = rig
            .call(&binding, "session.send_status", json!({"send_id": send_id}))
            .await;
        assert_eq!(
            delivered["delivered"]["as"], "turn",
            "{text:?}: {delivered}"
        );
    }
    // Steers that 2.1.318 would otherwise run as commands, and one that itself starts with
    // the mark, each joining a running turn: Claude Code hands each to the model inside its
    // own wrapper, and the model and reads get the steer's text exactly as sent.
    for (at, steer) in STEER_SENDS.into_iter().enumerate() {
        let _ = std::fs::remove_file(rig.out.join("release-steer"));
        let asked = rig.requests().len();
        let start = format!("cc-steered-{at}");
        let run = rig
            .start_run(
                &binding,
                json!({"prompt": format!("[[script:cc-steer]] start slow {at}"),
                    "send_id": start, "model": model()}),
            )
            .await;
        rig.wait_for_request(&format!("start slow {at}")).await;
        rig.wait_started(&binding, &start).await;
        let send_id = format!("cc-steer-{at}");
        rig.call(
            &binding,
            "session.send",
            json!({"prompt": steer, "send_id": send_id, "delivery": "steer", "model": model()}),
        )
        .await;
        // Claude Code takes a steer as a queued line; let it see the line before the held
        // step answers.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        rig.release("release-steer");
        let status = ended(&rig, &binding, &run, steer).await;
        assert_eq!(status["state"], "completed", "{steer:?}: {status}");
        assert_eq!(
            status["undelivered_steers"],
            json!([]),
            "{steer:?}: {status}"
        );
        let wrapped = format!("{}{steer}\n", prompt_text::STEER_WRAPPER);
        let carried = |messages: &Value| {
            messages
                .as_array()
                .unwrap()
                .iter()
                .flat_map(said)
                .any(|said| said.starts_with(&wrapped))
        };
        assert!(
            rig.requests()[asked..]
                .iter()
                .any(|request| carried(&request["messages"])),
            "{steer:?}: no request carried it as sent: {:?}",
            rig.requests()[asked..]
                .iter()
                .map(|request| request["messages"].to_string())
                .collect::<Vec<_>>()
        );
        let delivered = rig
            .call(&binding, "session.send_status", json!({"send_id": send_id}))
            .await;
        assert_eq!(delivered["run_id"], run, "{steer:?}: {delivered}");
        let read = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": 1, "limit": 100}),
            )
            .await;
        let messages: Vec<Value> = entries(&read)
            .into_iter()
            .map(|entry| entry["message"].clone())
            .collect();
        assert!(
            carried(&json!(messages)),
            "{steer:?}: reads serve it as sent: {read}"
        );
    }
    // A turn after them all is still asked of the session's model, with every send before.
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:plain]] after the commands", "send_id": "cc-after",
                "model": model()}),
        )
        .await;
    let status = ended(&rig, &binding, &run, "the turn after").await;
    assert_eq!(status["state"], "completed", "{status}");
    let last = rig.requests().pop().unwrap();
    assert_eq!(last["model"], "claude-haiku-5-5");
    let users: Vec<String> = last["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "user")
        .flat_map(said)
        .collect();
    for earlier in &before {
        assert!(
            users.iter().any(|said| said.contains(earlier)),
            "{earlier:?} in the last request: {users:?}"
        );
    }
    for said in &users {
        assert!(
            !said.starts_with(prompt_text::MARK) || said == "\u{E000}/clear",
            "the model saw the host's mark: {said:?}"
        );
    }
    let summaries = std::fs::read_to_string(rig.out.join("requests.jsonl"))
        .unwrap()
        .lines()
        .filter(|line| line.contains("\"kind\": \"compaction-summary\""))
        .count();
    assert_eq!(summaries, 0, "the stand-in was asked to summarize");
    // Claude Code wrote each send as one user row of the text the host wrote, and no row
    // of a command it ran.
    let rows: Vec<Value> = std::fs::read_to_string(session_file(&rig, &reference))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    for text in PERSON_SENDS {
        let written = prompt_text::to_claude_code(text);
        let held: Vec<&Value> = rows
            .iter()
            .filter(|row| row["type"] == "user" && row["message"]["content"] == *written)
            .collect();
        assert_eq!(held.len(), 1, "{text:?} as {written:?}: {rows:?}");
    }
    for row in &rows {
        let text = row.to_string();
        for mark in [
            "local_command",
            "<command-name>",
            "<local-command-stdout>",
            "<local-command-caveat>",
            "compact_boundary",
        ] {
            assert!(!text.contains(mark), "Claude Code ran a command: {row}");
        }
        if let Some(model) = row["requestedModel"].as_str() {
            assert_eq!(model, "claude-haiku-5-5", "{row}");
        }
    }
    // Reads serve each as exactly the text sent: raw reads, raw history and display rows.
    let read = entries(
        &rig.call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 100}),
        )
        .await,
    );
    let history = entries(
        &rig.call(&binding, "session.history", json!({"limit": 100}))
            .await,
    );
    for text in PERSON_SENDS {
        for (surface, entries) in [("read", &read), ("history", &history)] {
            let found = entries
                .iter()
                .filter(|entry| entry["message"]["role"] == "user")
                .filter(|entry| said(&entry["message"]) == [text])
                .count();
            assert_eq!(found, 1, "{surface}: {text:?}: {entries:?}");
        }
    }
    let display = entries(
        &rig.call(
            &binding,
            "session.history",
            json!({"limit": 100, "form": "display"}),
        )
        .await,
    );
    let shown: Vec<String> = display
        .iter()
        .flat_map(|entry| {
            entry["row"]["parts"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .filter(|part| part["type"] == "text")
        .filter_map(|part| part["text"].as_str().map(str::to_owned))
        .collect();
    for text in PERSON_SENDS {
        assert!(
            shown.iter().any(|shown| shown == text),
            "display: {text:?}: {shown:?}"
        );
    }
    for shown in &shown {
        assert!(
            !shown.starts_with(prompt_text::MARK) || shown == "\u{E000}/clear",
            "display serves the host's mark: {shown:?}"
        );
    }
}
