//! Real Claude Code tests of the runner groups a Claude Code session serves from
//! the shared runner code: a person's text Claude Code could take for one of its own
//! commands, and the conformance kit's cases of the send-side groups (marks and client
//! message ids, wake directives, the rich UI stamp, user commands, sender succession,
//! interrupt and its reason, retract). They use the parent module's rig.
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
    pub(super) async fn through_gateway(&self) -> crate::claude_code::gateway::Gateway {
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
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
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
    // The mark stays only in text the person sent starting with it: a steer that joined a
    // turn reads as its sender's own words alone (`runner::steer_rows`).
    for shown in &shown {
        assert!(
            !shown.starts_with(prompt_text::MARK)
                || PERSON_SENDS.contains(&shown.as_str())
                || STEER_SENDS.contains(&shown.as_str()),
            "display serves the host's mark: {shown:?}"
        );
    }
}

/// What the runner and the ledger hold of send `send_id`, for a failure message.
/// The key the runner stores `binding`'s send `send_id` under, which is also the
/// `submission_id` a pending reply names it by: its attested sender and the caller's id.
fn stored_key(binding: &super::super::Binding, send_id: &str) -> String {
    let sender = crate::runner::delivery::sender(binding).unwrap();
    json!([sender, send_id]).to_string()
}

/// What the runner and the ledger hold of `binding`'s send `send_id`, for a failure
/// message.
fn send_debug(rig: &Rig, binding: &super::super::Binding, send_id: &str) -> String {
    let reference = binding.session_ref().unwrap();
    let send: Option<super::super::SendRecord> = rig
        .runner
        .store
        .read(&reference, |tx| tx.send(&stored_key(binding, send_id)))
        .unwrap();
    let receipt = send.as_ref().map(|send| {
        rig.ledger
            .lock()
            .unwrap()
            .record(&thalamus_harness::contract::DeliveryId(
                send.delivery_id.clone(),
            ))
    });
    format!("send {send:?} receipt {receipt:?}")
}

/// What `binding`'s call of `method` with `params` is refused with.
async fn refused(
    rig: &Rig,
    binding: &super::super::Binding,
    method: &str,
    params: Value,
) -> super::super::Refusal {
    let body = json!({"method": method, "params": params}).to_string();
    rig.runner
        .dispatch(binding, body.as_bytes())
        .await
        .expect_err(&format!("{method} was taken: {params}"))
}

/// Assert `refusal` is `code` naming `field`.
fn names(refusal: &super::super::Refusal, code: &str, field: &str) {
    assert_eq!(refusal.code, code, "{refusal:?}");
    assert_eq!(
        refusal.detail.as_ref().map(|d| &d["field"]),
        Some(&json!(field)),
        "{refusal:?}"
    );
}

/// Start `send` on `binding`, wait for its run to end, and return the run's id and status.
async fn run_to_end(
    rig: &Rig,
    binding: &super::super::Binding,
    send: Value,
    label: &str,
) -> (Value, Value) {
    let run = rig.start_run(binding, send).await;
    let status = ended(rig, binding, &run, label).await;
    (run, status)
}

/// Everything a reader sees of the session, and its head and baseline: what a refused
/// send must leave as it was.
async fn snapshot(rig: &Rig, binding: &super::super::Binding) -> (Value, Value, Value, Value) {
    let read = rig
        .call(
            binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 200}),
        )
        .await;
    let history = rig
        .call(binding, "session.history", json!({"limit": 200}))
        .await;
    let mut head = rig.call(binding, "session.head", json!({})).await;
    // When the head was read says nothing about what the session holds.
    head.as_object_mut().unwrap().remove("updated_at");
    let baseline = rig.call(binding, "session.baseline", json!({})).await;
    (
        read["messages"].clone(),
        history["messages"].clone(),
        head,
        baseline,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_sends_a_datetime_notice() {
    use crate::runner::test_datetime as datetime;

    let rig = Rig::start("real-claude-code-datetime").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-datetime");
    let describe = rig.call(&binding, "role.describe", json!({})).await;
    let plan = datetime::plan_with_sender(plan(), "prefrontal-core");
    routed.answer([reply_as("msg_datetime_open", "Session open.")]);
    let (_, opening) = run_to_end(
        &rig,
        &binding,
        json!({"prompt": "Open the session.", "send_id": "open", "model": model(), "plan": plan}),
        "opening",
    )
    .await;
    assert_eq!(opening["state"], "completed", "{opening}");
    routed.answer([reply_as("msg_datetime_notice", "Clock received.")]);
    let (_, status) = run_to_end(&rig, &binding, datetime::notice(), "datetime notice").await;
    assert_eq!(status["state"], "completed", "{status}");
    let page = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 30, "include_display_facts": true}),
        )
        .await;
    datetime::assert_notice(&page);
    datetime::check_and_record_describe("claude-code", &describe);
}

/// The conformance kit's `message_marks` cases (`message_marks_served`,
/// `message_marks_speaks_for_owner_only`), relayed and kept notices, and
/// `client_message_id` cases (`client_message_id_on_display_rows_never_in_read`,
/// `client_message_id_resend_with_another_id_refused`) on Claude Code. A notice, words
/// spoken for an agent, and an unmarked send each land as their own user message; a
/// default read shows no mark, while an opted-in read, raw history and the display row show
/// exactly the send's marks, leaving the body, its digests and the history version as they
/// were. Only the display row of the message the send with a `client_message_id` created
/// shows that id, and no default read mentions it; a re-send with another id or none is
/// `send_id_reuse` naming it, and an id outside the grammar is refused naming it. Words
/// spoken for an agent by a sender that doesn't own the scope are refused naming the
/// mark before anything is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_serves_a_sends_marks_and_client_id_on_the_message_it_landed_as() {
    let rig = Rig::start("real-claude-code-marks").await;
    // A prompt lands, naming the message it became, once a model request through the
    // module's gateway has carried it; the marks are served from that landing.
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-marks");
    let mut session_plan = plan();
    session_plan["senders"] = json!([{"module": "phone-sender", "idle_start": true}]);
    let notice_send = json!({"prompt": "[[script:plain]] marked notice", "send_id": "marks-notice",
        "model": model(), "plan": session_plan, "notice": true, "client_message_id": "cmid-notice"});
    let sends = [
        (
            notice_send.clone(),
            json!({"notice": true}),
            "marked notice",
        ),
        (
            json!({"prompt": "[[script:plain]] marked agent", "send_id": "marks-agent",
                "model": model(), "speaks_for": {"agent_id": "agent-a"}}),
            json!({"speaks_for": {"agent_id": "agent-a"}}),
            "marked agent",
        ),
        (
            json!({"prompt": "[[script:plain]] marked plain", "send_id": "marks-plain", "model": model()}),
            json!({}),
            "marked plain",
        ),
        (
            json!({"prompt": "[[script:plain]] relayed notice", "send_id": "marks-relay",
                "notice": true, "speaks_for": {"agent_id": "agent-a", "name": "Ada"}}),
            json!({"notice": true, "speaks_for": {"agent_id": "agent-a", "name": "Ada"}}),
            "relayed notice",
        ),
        (
            json!({"prompt": "[[script:plain]] kept notice", "send_id": "marks-keep",
                "notice": true, "keep": true}),
            json!({"notice": true, "keep": true}),
            "kept notice",
        ),
    ];
    for (send, marks, text) in sends {
        let send_id = send["send_id"].clone();
        routed.answer([reply_as(
            &format!("msg_{}", send_id.as_str().unwrap().replace('-', "_")),
            &format!("answer to {text}"),
        )]);
        let (_, status) = run_to_end(&rig, &binding, send, text).await;
        assert_eq!(status["state"], "completed", "{text}: {status}");
        let page = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": 1, "limit": 100}),
            )
            .await;
        let version = page["history_version"].clone();
        let message = entries(&page)
            .into_iter()
            .find(|entry| {
                entry["message"]["role"] == "user"
                    && said(&entry["message"])
                        .iter()
                        .any(|said| said.contains(text))
            })
            .unwrap_or_else(|| panic!("{text}: no user entry: {page}"));
        for key in ["speaks_for", "notice", "keep", "client_message_id"] {
            assert!(
                message.get(key).is_none(),
                "{text}: default read: {message}"
            );
        }
        let facts = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": message["ordinal"], "limit": 1, "include_display_facts": true}),
            )
            .await;
        assert_eq!(facts["history_version"], version, "{text}");
        let fact = &entries(&facts)[0];
        assert_eq!(fact["mid"], message["mid"], "{text}");
        let landed = rig
            .call(&binding, "session.send_status", json!({"send_id": send_id}))
            .await;
        for key in ["speaks_for", "notice", "keep"] {
            assert_eq!(
                fact.get(key),
                marks.get(key),
                "{text}: opted-in read: {fact} {landed} {}",
                send_debug(&rig, &binding, send_id.as_str().unwrap())
            );
        }
        for key in ["message", "digest", "part_digests"] {
            assert_eq!(fact.get(key), message.get(key), "{text}: {key}");
        }
        for display in [false, true] {
            let mut request = json!({"from_mid": message["mid"], "limit": 1});
            if display {
                request["form"] = json!("display");
            }
            let page = rig.call(&binding, "session.history", request).await;
            let entry = &entries(&page)[0];
            assert_eq!(entry["mid"], message["mid"], "{text}");
            let surface = if display { &entry["row"] } else { entry };
            for key in ["speaks_for", "notice", "keep"] {
                assert_eq!(
                    surface.get(key),
                    marks.get(key),
                    "{text}: {display}: {surface}"
                );
            }
            assert_eq!(page["history_version"], version, "{text}");
            if !display {
                assert_eq!(entry["message"], message["message"], "{text}");
            }
        }
    }
    // The client message id: on the one display row of the message its send created, and
    // in no default read.
    let display = rig
        .call(
            &binding,
            "session.history",
            json!({"limit": 100, "form": "display"}),
        )
        .await;
    let carrying: Vec<Value> = entries(&display)
        .into_iter()
        .filter(|entry| entry["row"].get("client_message_id").is_some())
        .collect();
    assert_eq!(carrying.len(), 1, "{display}");
    assert_eq!(carrying[0]["row"]["client_message_id"], "cmid-notice");
    assert!(carrying[0]["row"].to_string().contains("marked notice"));
    let page = rig.call(&binding, "session.read", json!({})).await;
    assert!(!page.to_string().contains("cmid-notice"), "{page}");
    // A re-send with the same id is a retry; with another or none, it's another send.
    rig.call(&binding, "session.send", notice_send.clone())
        .await;
    let mut other = notice_send.clone();
    other["client_message_id"] = json!("cmid-other");
    let mut without = notice_send.clone();
    without.as_object_mut().unwrap().remove("client_message_id");
    for params in [other, without] {
        names(
            &refused(&rig, &binding, "session.send", params).await,
            "send_id_reuse",
            "client_message_id",
        );
    }
    names(
        &refused(
            &rig,
            &binding,
            "session.send",
            json!({"prompt": "bad id", "send_id": "marks-bad-id", "model": model(),
                "client_message_id": "not a valid id"}),
        )
        .await,
        "invalid_params",
        "client_message_id",
    );
    // Marks refused before anything is written.
    let before = snapshot(&rig, &binding).await;
    names(
        &refused(
            &rig,
            &as_module(&binding, "phone-sender"),
            "session.send",
            json!({"prompt": "carried words", "send_id": "marks-both", "model": model(),
                "speaks_for": {"agent_id": "agent-a"}, "notice": true, "delivery": ["idle_start"]}),
        )
        .await,
        "invalid_params",
        "speaks_for",
    );
    names(
        &refused(
            &rig,
            &as_module(&binding, "phone-sender"),
            "session.send",
            json!({"prompt": "carried words", "send_id": "marks-carrier",
                "speaks_for": {"agent_id": "agent-a"}, "delivery": ["idle_start"]}),
        )
        .await,
        "invalid_params",
        "speaks_for",
    );
    assert_eq!(
        snapshot(&rig, &binding).await,
        before,
        "a refused send wrote"
    );
}

/// A model answer `id` that says `text`, streamed as Anthropic does.
pub(super) fn reply_as(id: &str, text: &str) -> crate::claude_code::gateway::tests::Reply {
    let mut reply = text_reply(text);
    reply.body = String::from_utf8(reply.body)
        .unwrap()
        .replace("msg_routed", id)
        .into_bytes();
    reply
}

/// A model answer `id` that thinks "not final text <wake off/>" (reasoning a directive is
/// never parsed from), then says `text`, streamed as Anthropic does.
fn thinking_then(id: &str, text: &str) -> crate::claude_code::gateway::tests::Reply {
    let events = [
        json!({"type":"message_start","message":{"id":id,"type":"message","role":"assistant","model":"claude-haiku-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":10,"output_tokens":1}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"not final text <wake off/>"}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"test-signature"}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":text}}),
        json!({"type":"content_block_stop","index":1}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":5}}),
        json!({"type":"message_stop"}),
    ];
    let mut reply = text_reply("");
    reply.body = events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect::<String>()
        .into_bytes();
    reply
}

/// The conformance kit's `turn_directives` cases on Claude Code, through the module's
/// gateway: a completed run that asked for wake directives reports the one its stored final
/// reply ends with (`turn_directives_in`, `_note`, `_off`), on `run.result` and `run.status`
/// alike, never one in the reply's reasoning, and the final message keeps its text; a run
/// that didn't ask reports none (`_not_requested_reports_none`); and a malformed request
/// is refused naming `directives` (`_unknown_refused`). `_cancelled_reports_none` is part of
/// [`real_claude_code_a_granted_interrupt_cancels_the_running_turn_for_its_message`];
/// `_max_steps_reports_none` needs `max_steps`, which Claude Code sessions don't declare.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_reports_the_wake_directive_its_final_reply_ends_with() {
    let rig = Rig::start("real-claude-code-directives").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-directives");
    for (at, (tag, requested, expected)) in [
        (
            "<wake in=\"90s\"/>",
            true,
            json!([{"name":"wake","in_ms":90000}]),
        ),
        (
            "<wake in=\"3m\">note</wake>",
            true,
            json!([{"name":"wake","in_ms":180000,"note":"note"}]),
        ),
        ("<wake off/>", true, json!([{"name":"wake","off":true}])),
        ("<wake in=\"90s\"/>", false, Value::Null),
    ]
    .into_iter()
    .enumerate()
    {
        let text = format!("answer {tag}");
        routed.answer([thinking_then(&format!("msg_directive_{at}"), &text)]);
        let mut send = json!({"prompt": format!("directive probe {at}"),
            "send_id": format!("directive-{at}"), "model": model()});
        if at == 0 {
            send["plan"] = plan();
        }
        if requested {
            send["directives"] = json!(["wake"]);
        }
        let (run, status) = run_to_end(&rig, &binding, send, tag).await;
        assert_eq!(status["state"], "completed", "{tag}: {status}");
        for op in ["run.result", "run.status"] {
            let answer = rig.call(&binding, op, json!({"run_id": run})).await;
            assert_eq!(
                answer.get("directives").cloned().unwrap_or(Value::Null),
                expected,
                "{tag}: {op}: {answer}"
            );
        }
        let result = rig
            .call(&binding, "run.result", json!({"run_id": run}))
            .await;
        assert_eq!(result["final_message"]["text"], text, "{result}");
    }
    for directives in [json!(["unknown"]), json!("wake"), json!(["wake", "wake"])] {
        names(
            &refused(
                &rig,
                &binding,
                "session.send",
                json!({"prompt": "invalid directives", "send_id": format!("directive-bad-{directives}"),
                    "model": model(), "directives": directives}),
            )
            .await,
            "invalid_params",
            "directives",
        );
    }
}

/// The rich UI stamp the cases' stamped system-text answers declare (the conformance
/// kit's fixture stamp), and a second one that conflicts with it.
fn stamp() -> Value {
    json!({"dialect": "1.0",
        "catalog_digest": "2b8cf2a58e69aee8016627e9edd23b5931751dc8aa9a715eb291fa07195f585c"})
}

fn conflicting_stamp() -> Value {
    json!({"dialect": "1.1",
        "catalog_digest": "2f44cf8bda20f171efd332acc40ee15e0ffae13a8caae3b4b11f364582dc1465"})
}

/// [`plan`] with a second provider, `aft`, that answers a system-text item too and
/// offers no tool, its fake provider answering as `prefrontal-core` does.
fn two_text_plan(rig: &Rig) -> Value {
    rig.provider.modules.lock().unwrap().insert("aft".into());
    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("aft".into(), "Second system text".into());
    let mut two = plan();
    two["system_text_items"]
        .as_array_mut()
        .unwrap()
        .push(json!({"provider": "aft", "preset": "worker", "params": {"role": "worker"}}));
    two["composition"]["providers"]
        .as_array_mut()
        .unwrap()
        .insert(0, json!({"provider": "aft", "tools": []}));
    two["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &two["composition"]
    )
    .unwrap());
    two
}

/// The `rich_ui` member of each entry of `entries`, by role, as `(role, stamp)`.
fn stamps_of(entries: &[Value], at: &str) -> Vec<(String, Value)> {
    entries
        .iter()
        .map(|entry| {
            let role = entry["message"]["role"]
                .as_str()
                .or_else(|| entry["row"]["role"].as_str())
                .unwrap_or_default()
                .to_owned();
            let surface = if at == "row" { &entry["row"] } else { entry };
            (role, surface.get("rich_ui").cloned().unwrap_or(Value::Null))
        })
        .collect()
}

/// The conformance kit's `rich_ui_stamp` cases on Claude Code. A run under a plan whose
/// system-text answer declares a stamp serves it on every assistant display row it wrote,
/// as `session.head`'s `last_run_rich_ui` beside its run, and on its assistant entries of a
/// read that opts in with `include_rich_ui`, and on no user message
/// (`rich_ui_stamp_served_on_stamped_run`); a read that doesn't opt in carries no stamp and
/// is otherwise the same read (`_read_needs_opt_in`); a session whose plan declares none
/// shows none anywhere (`_absent_on_unstamped_run`); and a plan whose answers declare two
/// different stamps is refused `plan_stale` naming both, with nothing written
/// (`_conflict_refused`). `_head_follows_last_run` replans through `session.refresh`, which
/// Claude Code sessions don't declare yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_serves_the_plans_rich_ui_stamp_on_its_runs_replies() {
    let rig = Rig::start("real-claude-code-rich-ui").await;
    for (session, stamped) in [("cc-stamped", true), ("cc-unstamped", false)] {
        let binding = rig.binding(session);
        if stamped {
            rig.provider
                .rich_ui
                .lock()
                .unwrap()
                .insert("prefrontal-core".into(), stamp());
        } else {
            rig.provider.rich_ui.lock().unwrap().clear();
        }
        let (run, status) = run_to_end(
            &rig,
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo please", "send_id": "rich-1",
                "model": model(), "plan": plan()}),
            session,
        )
        .await;
        assert_eq!(status["state"], "completed", "{session}: {status}");
        let want = if stamped { stamp() } else { Value::Null };
        let head = rig.call(&binding, "session.head", json!({})).await;
        assert_eq!(head["last_run_state"]["run_id"], run, "{session}: {head}");
        assert_eq!(
            head.get("last_run_rich_ui").cloned().unwrap_or(Value::Null),
            want,
            "{session}: {head}"
        );
        let plain = entries(
            &rig.call(
                &binding,
                "session.read",
                json!({"from_ordinal": 1, "limit": 100}),
            )
            .await,
        );
        let opted = entries(
            &rig.call(
                &binding,
                "session.read",
                json!({"from_ordinal": 1, "limit": 100, "include_rich_ui": true}),
            )
            .await,
        );
        let display = entries(
            &rig.call(
                &binding,
                "session.history",
                json!({"limit": 100, "form": "display"}),
            )
            .await,
        );
        for (surface, entries, at) in [("read", &opted, "entry"), ("display", &display, "row")] {
            let shown = stamps_of(entries, at);
            assert!(
                shown.iter().filter(|(role, _)| role == "assistant").count() >= 2,
                "{surface}: {shown:?}"
            );
            for (role, rich_ui) in shown {
                let expected = if role == "assistant" {
                    &want
                } else {
                    &Value::Null
                };
                assert_eq!(&rich_ui, expected, "{session}: {surface}: {role}");
            }
        }
        assert_eq!(plain.len(), opted.len(), "{session}");
        for (plain, opted) in plain.iter().zip(&opted) {
            assert!(plain.get("rich_ui").is_none(), "{session}: {plain}");
            let mut without = opted.clone();
            without.as_object_mut().unwrap().remove("rich_ui");
            assert_eq!(&without, plain, "{session}");
        }
    }
    // Two stamps in one plan: refused at admission, naming both, with nothing written.
    let binding = rig.binding("cc-conflict");
    let conflict = two_text_plan(&rig);
    rig.provider.rich_ui.lock().unwrap().extend([
        ("prefrontal-core".into(), stamp()),
        ("aft".into(), conflicting_stamp()),
    ]);
    let refusal = refused(
        &rig,
        &binding,
        "session.send",
        json!({"prompt": "[[script:plain]] two stamps", "send_id": "rich-conflict",
            "model": model(), "plan": conflict}),
    )
    .await;
    assert_eq!(refusal.code, "plan_stale", "{refusal:?}");
    let differences = refusal.detail.as_ref().unwrap()["differences"].clone();
    for want in [stamp(), conflicting_stamp()] {
        assert!(
            differences
                .as_array()
                .is_some_and(|all| all.iter().any(|difference| difference["rich_ui"] == want)),
            "{refusal:?}"
        );
    }
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert!(
        head.get("last_ordinal").is_none() && head.get("last_run_state").is_none(),
        "{head}"
    );
    assert!(rig
        .requests()
        .iter()
        .all(|request| !request.to_string().contains("two stamps")));
}

/// The user commands `prefrontal-core` declares in these tests: one answered at once, one
/// that reports progress and its result later.
fn declare_commands(rig: &Rig) {
    rig.provider.commands.lock().unwrap().insert(
        "prefrontal-core".into(),
        json!([{"name": "ctx-status", "description": "Show scripted context status",
                "argument_hint": "raw arguments"},
            {"name": "ctx-wrapup", "description": "Run scripted context wrapup"}]),
    );
    rig.provider
        .late_results
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    rig.provider.command_replies.lock().unwrap().extend([
        (
            "ctx-status".to_owned(),
            json!({"state": "done", "text": "command-private-reply"}),
        ),
        (
            "ctx-wrapup".to_owned(),
            json!({"state": "accepted", "text": "command-private-reply", "job": "job-wrapup"}),
        ),
    ]);
}

/// The `user_command.invoke` calls the fake provider received.
fn invocations(rig: &Rig) -> Vec<Value> {
    rig.provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["name"] == "user_command.invoke")
        .map(|(_, body)| body.clone())
        .collect()
}

/// The conformance kit's `user_commands` cases on Claude Code. The plan's commands are
/// frozen with their providers on the baseline. A command answered at once is forwarded to
/// its provider exactly once with its input verbatim, and a repeat of the invocation gets
/// the stored answer (`user_commands_forward_once`); one answered later keeps its progress
/// in arrival order and its result on its status (`_progress_order`), both through the
/// route alone (`_without_session_ref`). Only the session's owner may invoke or read them
/// (`_owner_only`). Nothing of them reaches Claude Code, its model or any read
/// (`_history_isolation`, and `_unsafe_host_menu`: Claude Code registers no menu for
/// them). A session no person drives lists none and refuses an invocation `no_person`
/// (`_no_person`), and two providers declaring one name refuse admission
/// (`_collision`). `_outcome_unknown` stops the module at the provider's forward and
/// `_cutoff_*` need a cutoff hook: the shared runner serves both, and this rig has neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_relays_user_commands_to_their_provider_and_never_to_claude_code() {
    let rig = Rig::start("real-claude-code-user-commands").await;
    declare_commands(&rig);
    let binding = rig.binding("cc-commands");
    let reference = binding.session_ref().unwrap();
    let mut interactive = plan();
    interactive["interactive"] = json!(true);
    let (_, status) = run_to_end(
        &rig,
        &binding,
        json!({"prompt": "[[script:plain]] ordinary prompt", "send_id": "commands-admit",
            "model": model(), "plan": interactive}),
        "admission",
    )
    .await;
    assert_eq!(status["state"], "completed", "{status}");
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    let frozen = baseline["baseline"]["user_commands"].clone();
    for name in ["ctx-status", "ctx-wrapup"] {
        assert!(
            frozen
                .as_array()
                .is_some_and(|all| all.iter().any(|command| {
                    command["name"] == name && command["provider"] == "prefrontal-core"
                })),
            "{name}: {baseline}"
        );
    }
    let input = "  untouched input\n20  ";
    let invocation =
        json!({"command": "ctx-status", "input": input, "invocation_id": "inv-status"});
    let first = rig
        .call(&binding, "session.user_command", invocation.clone())
        .await;
    assert_eq!(first["reply"]["state"], "done", "{first}");
    assert_eq!(first["reply"]["text"], "command-private-reply", "{first}");
    let key = first["call_key"].as_str().unwrap().to_owned();
    assert!(!key.is_empty());
    let repeat = rig.call(&binding, "session.user_command", invocation).await;
    assert_eq!(repeat, first, "a repeat is answered as the first time");
    let calls = invocations(&rig);
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["call_key"], key.as_str(), "{calls:?}");
    assert_eq!(calls[0]["arguments"]["input"], input, "{calls:?}");
    // Only the owner invokes a command or reads one.
    let stranger = as_module(&binding, "other-module");
    for (op, params) in [
        (
            "session.user_command",
            json!({"command": "ctx-status", "input": "", "invocation_id": "inv-stranger"}),
        ),
        ("session.user_command_status", json!({"call_key": key})),
    ] {
        assert_eq!(
            refused(&rig, &stranger, op, params).await.code,
            "scope_owner_mismatch",
            "{op}"
        );
    }
    // A command answered later: its progress in order, then its result.
    let accepted = rig
        .call(
            &binding,
            "session.user_command",
            json!({"command": "ctx-wrapup", "input": input, "invocation_id": "inv-wrapup"}),
        )
        .await;
    assert_eq!(accepted["reply"]["state"], "accepted", "{accepted}");
    let wrapup = accepted["call_key"].as_str().unwrap().to_owned();
    {
        // A provider names the module that carried the call as each entry's custodian.
        let custodian = format!("reserved:{}", crate::MODULE_ID);
        let mut late = rig.provider.late.lock().unwrap();
        for (at, text) in ["command-progress-1", "command-progress-2"]
            .iter()
            .enumerate()
        {
            late.push(
                json!({"kind": "progress", "call_key": wrapup, "custodian": custodian,
                "event_id": format!("{wrapup}-progress-{at}"), "text": text}),
            );
        }
        late.push(
            json!({"kind": "result", "call_key": wrapup, "custodian": custodian,
            "event_id": format!("{wrapup}-result"),
            "result": {"state": "done", "text": "command-private-result"}}),
        );
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let status = loop {
        let status = rig
            .call(
                &binding,
                "session.user_command_status",
                json!({"call_key": wrapup}),
            )
            .await;
        if status["state"] != "accepted" {
            break status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the command never settled: {status}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    };
    assert_eq!(status["state"], "done", "{status}");
    assert_eq!(status["text"], "command-private-result", "{status}");
    assert_eq!(
        status["progress"],
        json!(["command-progress-1", "command-progress-2"]),
        "{status}"
    );
    // Nothing of the commands reaches Claude Code, the model or a read.
    let (_, status) = run_to_end(
        &rig,
        &binding,
        json!({"prompt": "[[script:plain]] ordinary follow-up", "send_id": "commands-after",
            "model": model()}),
        "follow-up",
    )
    .await;
    assert_eq!(status["state"], "completed", "{status}");
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 100}),
        )
        .await;
    let history = rig
        .call(&binding, "session.history", json!({"limit": 100}))
        .await;
    let sent = rig.requests();
    assert!(sent.len() >= 2, "the follow-up reached the model");
    let file = std::fs::read_to_string(session_file(&rig, &reference)).unwrap();
    let seen = format!("{read}{history}{}{file}", json!(sent));
    for forbidden in [
        "command-private-reply",
        "command-private-result",
        "command-progress-1",
        "command-progress-2",
        "ctx-status",
        "ctx-wrapup",
        "user_command.invoke",
    ] {
        assert!(
            !seen.contains(forbidden),
            "{forbidden} leaked into Claude Code or a read"
        );
    }
    // A session no person drives lists no command and refuses an invocation.
    let binding = rig.binding("cc-commands-no-person");
    let mut unattended = plan();
    unattended["interactive"] = json!(false);
    run_to_end(
        &rig,
        &binding,
        json!({"prompt": "[[script:plain]] nobody here", "send_id": "commands-no-person",
            "model": model(), "plan": unattended}),
        "no person",
    )
    .await;
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(
        baseline["baseline"]["user_commands"]
            .as_array()
            .map_or(0, Vec::len),
        0,
        "{baseline}"
    );
    assert_eq!(
        refused(
            &rig,
            &binding,
            "session.user_command",
            json!({"command": "ctx-status", "input": "", "invocation_id": "inv-no-person"}),
        )
        .await
        .code,
        "no_person"
    );
    // Two providers declaring one command refuse admission, naming it and both providers.
    let binding = rig.binding("cc-commands-collision");
    let mut colliding = two_text_plan(&rig);
    colliding["interactive"] = json!(true);
    // A provider's commands come with its tool catalog, so `aft` offers its (empty) tools.
    colliding["tool_items"]
        .as_array_mut()
        .unwrap()
        .push(json!({"provider": "aft", "preset": "worker", "params": {}}));
    rig.provider.commands.lock().unwrap().insert(
        "aft".into(),
        json!([{"name": "ctx-status", "description": "Conflicting scripted context status"}]),
    );
    let refusal = refused(
        &rig,
        &binding,
        "session.send",
        json!({"prompt": "[[script:plain]] colliding", "send_id": "commands-collision",
            "model": model(), "plan": colliding}),
    )
    .await;
    assert_eq!(refusal.code, "user_command_collision", "{refusal:?}");
    let detail = refusal.detail.unwrap();
    assert_eq!(detail["name"], "ctx-status", "{detail}");
    let providers = detail["providers"].as_array().unwrap();
    assert!(
        providers.len() >= 2 && providers[0] != providers[1],
        "{detail}"
    );
}

/// The conformance kit's `sender_succession` cases on Claude Code. The plan names two
/// senders, the second succeeding the first. After the predecessor's keyed send ran, the
/// successor reads its status as the predecessor's receipt
/// (`sender_succession_predecessor_status`), a retry with the same payload gets that
/// receipt (`_same_payload_receipt`) and one with another payload is `send_id_reuse`
/// (`_changed_payload_refused`), none of them writing to the transcript; the owner's send
/// under the same id is its own send, a new run and a second message
/// (`_third_sender_fresh`). `_undeclared_refused` is for a runner without the group.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_successor_sender_retries_and_reads_its_predecessors_send() {
    let rig = Rig::start("real-claude-code-succession").await;
    let binding = rig.binding("cc-succession");
    let mut succession = plan();
    succession["senders"] = json!([{"module": "phone-sender", "idle_start": true},
        {"module": "other-module", "idle_start": true, "succeeds": "phone-sender"}]);
    let (_, status) = run_to_end(
        &rig,
        &binding,
        json!({"prompt": "[[script:plain]] opening", "send_id": "succession-open",
            "model": model(), "plan": succession}),
        "opening",
    )
    .await;
    assert_eq!(status["state"], "completed", "{status}");
    let predecessor = as_module(&binding, "phone-sender");
    let successor = as_module(&binding, "other-module");
    let original = json!({"prompt": "[[script:plain]] the predecessor's payload",
        "send_id": "succession-1", "delivery": ["idle_start"]});
    // A plan sender reads no run's status: the owner follows the run.
    let run = rig.start_run(&predecessor, original.clone()).await;
    let status = ended(&rig, &binding, &run, "predecessor").await;
    assert_eq!(status["state"], "completed", "{status}");
    let receipt = rig
        .call(&predecessor, "session.send", original.clone())
        .await;
    let before = snapshot(&rig, &binding).await;
    let status = rig
        .call(
            &successor,
            "send.status",
            json!({"send_id": "succession-1"}),
        )
        .await;
    assert_eq!(
        status, receipt,
        "the successor reads the predecessor's receipt"
    );
    let retried = rig.call(&successor, "session.send", original.clone()).await;
    assert_eq!(
        retried, receipt,
        "the successor's retry gets the predecessor's receipt"
    );
    let mut changed = original.clone();
    changed["prompt"] = json!("[[script:plain]] a different payload");
    assert_eq!(
        refused(&rig, &successor, "session.send", changed)
            .await
            .code,
        "send_id_reuse"
    );
    assert_eq!(
        snapshot(&rig, &binding).await,
        before,
        "the successor wrote"
    );
    // The owner's send under the same id is its own.
    let mut owners = original.clone();
    owners["model"] = model();
    let (run, status) = run_to_end(&rig, &binding, owners, "owner").await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_ne!(Some(&run), receipt.get("run_id"), "{receipt}");
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 100}),
        )
        .await;
    let payloads = entries(&read)
        .iter()
        .filter(|entry| {
            entry["message"]
                .to_string()
                .contains("the predecessor's payload")
        })
        .count();
    assert_eq!(payloads, 2, "{read}");
}

/// The `interrupt` group on Claude Code, from a plan sender granted it: while a turn runs
/// (its first model step held), the sender's `interrupt` send stops it with Claude Code's
/// interrupt, so the running run ends `cancelled` with no reason (Claude Code's
/// interruption row is history, never a reason), and the sender's message starts a new
/// run that completes. The next send starts a run of its own. The stopped run asked for
/// wake directives and reports none, while running and once cancelled (the conformance
/// kit's `turn_directives_cancelled_reports_none`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_granted_interrupt_cancels_the_running_turn_for_its_message() {
    let rig = Rig::start("real-claude-code-interrupt").await;
    let binding = rig.binding("cc-interrupt");
    let mut granted = plan();
    granted["senders"] = json!([{"module": "phone-sender", "idle_start": true, "interrupt": true}]);
    let phone = as_module(&binding, "phone-sender");
    let running = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-hold]] start long", "send_id": "interrupt-held",
                "model": model(), "plan": granted, "directives": ["wake"]}),
        )
        .await;
    rig.wait_for_request("start long").await;
    rig.wait_started(&binding, "interrupt-held").await;
    let grant = rig.call(&phone, "session.head", json!({})).await;
    assert_eq!(grant["sender"]["interrupt"], true, "{grant}");
    let status = rig
        .call(&binding, "run.status", json!({"run_id": running}))
        .await;
    assert_eq!(status["state"], "active", "{status}");
    assert!(
        status.get("directives").is_none_or(Value::is_null),
        "{status}"
    );
    let reply = rig
        .call(
            &phone,
            "session.send",
            json!({"prompt": "[[script:plain]] the interrupting message",
                "send_id": "interrupt-phone", "delivery": "interrupt"}),
        )
        .await;
    let interrupting = reply["run_id"].clone();
    assert_ne!(interrupting, running, "{reply}");
    let stopped = ended(&rig, &binding, &running, "the interrupted run").await;
    rig.release("release-hold");
    assert_eq!(stopped["state"], "cancelled", "{stopped}");
    assert!(
        stopped.get("reason").is_none_or(Value::is_null),
        "{stopped}"
    );
    let result = rig
        .call(&binding, "run.result", json!({"run_id": running}))
        .await;
    assert_eq!(result["state"], "cancelled", "{result}");
    assert!(
        result.get("directives").is_none_or(Value::is_null),
        "{result}"
    );
    assert!(result.get("reason").is_none_or(Value::is_null), "{result}");
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let interrupting = loop {
        let sent = rig
            .call(
                &phone,
                "session.send_status",
                json!({"send_id": "interrupt-phone"}),
            )
            .await;
        if !sent["run_id"].is_null() {
            break sent["run_id"].clone();
        }
        assert!(tokio::time::Instant::now() < deadline, "{sent}");
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    let status = ended(&rig, &binding, &interrupting, "the interrupting message").await;
    assert_eq!(status["state"], "completed", "{status}");
    let newest = rig.requests().pop().unwrap();
    assert!(
        newest["messages"]
            .to_string()
            .contains("the interrupting message"),
        "{newest}"
    );
    let (next, status) = run_to_end(
        &rig,
        &binding,
        json!({"prompt": "[[script:plain]] after the interrupt", "send_id": "interrupt-next",
            "model": model()}),
        "the next send",
    )
    .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_ne!(next, interrupting);
    assert_ne!(next, running);
}

/// An orderly module shutdown records that the held model step did not finish. The
/// result, status and head show a restart wait; the new module resumes the step under
/// the original run id.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_run_a_module_shutdown_cut_records_why() {
    let mut rig = Rig::start("real-claude-code-shutdown-reason").await;
    let binding = rig.binding("cc-shutdown");
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-hold]] start long", "send_id": "shutdown-held",
                "model": model(), "plan": plan()}),
        )
        .await;
    rig.wait_for_request("start long").await;
    rig.wait_started(&binding, "shutdown-held").await;
    let result = rig
        .call(&binding, "run.result", json!({"run_id": run}))
        .await;
    assert_eq!(result["state"], "active", "{result}");
    // Stop taking in host rows before sealing, as the module does on shutdown. Keep the
    // model reply held until the new module has taken over.
    rig.watcher.abort();
    let _ = rig.runner.shutdown().await;
    let result = rig
        .call(&binding, "run.result", json!({"run_id": run}))
        .await;
    assert_eq!(result["run_id"], run, "{result}");
    assert_eq!(result["state"], "paused", "{result}");
    assert_eq!(result["reason"], "restart", "{result}");
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(status["state"], result["state"], "{status}");
    assert_eq!(status["reason"], result["reason"], "{status}");
    assert_eq!(status["awaits"]["party"], "runner", "{status}");
    assert_eq!(status["awaits"]["reason"], "restart", "{status}");
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(head["last_run_state"]["run_id"], run, "{head}");
    assert_eq!(head["last_run_state"]["state"], "paused", "{head}");
    assert_eq!(head["last_run_state"]["reason"], "restart", "{head}");

    rig.restart().await;
    rig.release("release-hold");
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let result = rig
        .call(&binding, "run.result", json!({"run_id": run}))
        .await;
    assert_eq!(result["run_id"], run, "{result}");
    assert_eq!(result["state"], status["state"], "{result}");
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(head["last_run_state"]["run_id"], run, "{head}");
    assert_eq!(head["last_run_state"]["state"], "completed", "{head}");
}

/// The `retract` group on Claude Code. A send waiting in the runner for the running turn
/// to end has not been handed to Claude Code: retracting it answers `retracted`, and none
/// of it ever reaches Claude Code's input, its session file or the model. Once the host's
/// `deliver` has handed a send over (the ledger's `HandedToHost` transition, just before
/// its stdin write), retracting it answers `already_started`: with that delivery held
/// between the transition and the write, the retraction is refused, and the prompt, once
/// let go, is written once and runs to its answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_retract_withdraws_only_a_send_not_yet_handed_over() {
    use crate::claude_code::host::{DeliverPause, DELIVER_PAUSES};
    let rig = Rig::start("real-claude-code-retract").await;
    let binding = rig.binding("cc-retract");
    let reference = binding.session_ref().unwrap();
    let running = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-hold]] start long", "send_id": "retract-running",
                "model": model(), "plan": plan()}),
        )
        .await;
    rig.wait_for_request("start long").await;
    rig.wait_started(&binding, "retract-running").await;
    // Claude Code takes a plain send at once, even while a turn runs, and queues it
    // itself; a send whose only mode is `idle_start` waits in the runner for the turn to
    // end, so it is the runner's still and can be withdrawn.
    let queued = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "[[script:plain]] retract me before the hand-over",
                "send_id": "retract-queued", "model": model(), "delivery": ["idle_start"]}),
        )
        .await;
    assert_eq!(queued["state"], "pending", "{queued}");
    let answer = rig
        .call(
            &binding,
            "session.retract",
            json!({"submission_id": queued["submission_id"]}),
        )
        .await;
    assert_eq!(
        answer,
        "retracted",
        "{queued} {}",
        send_debug(&rig, &binding, "retract-queued")
    );
    // The running turn's send was handed over long ago.
    let answer = rig
        .call(
            &binding,
            "session.retract",
            json!({"submission_id": stored_key(&binding, "retract-running")}),
        )
        .await;
    assert_eq!(answer, "already_started");
    rig.release("release-hold");
    let status = ended(&rig, &binding, &running, "the running turn").await;
    assert_eq!(status["state"], "completed", "{status}");
    // A send whose delivery is held after the hand-over, before the stdin write.
    let pause = Arc::new(DeliverPause {
        reached: tokio::sync::Semaphore::new(0),
        go: tokio::sync::Semaphore::new(0),
    });
    DELIVER_PAUSES
        .lock()
        .unwrap()
        .insert(reference.clone(), pause.clone());
    let sending = {
        let runner = rig.runner.clone();
        let binding = binding.clone();
        tokio::spawn(async move {
            let body = json!({"method": "session.send", "params": {
                "prompt": "[[script:plain]] handed over once", "send_id": "retract-handed",
                "model": model()}})
            .to_string();
            runner.dispatch(&binding, body.as_bytes()).await
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(60), pause.reached.acquire())
        .await
        .expect("the delivery never reached its stdin write")
        .unwrap()
        .forget();
    let answer = rig
        .call(
            &binding,
            "session.retract",
            json!({"submission_id": stored_key(&binding, "retract-handed")}),
        )
        .await;
    assert_eq!(answer, "already_started");
    pause.go.add_permits(1);
    let reply: Value = serde_json::from_str(&sending.await.unwrap().unwrap()).unwrap();
    let handed = match reply["run_id"].clone() {
        Value::Null => rig
            .call(
                &binding,
                "session.send_status",
                json!({"send_id": "retract-handed"}),
            )
            .await["run_id"]
            .clone(),
        run => run,
    };
    let status = ended(&rig, &binding, &handed, "the handed send").await;
    assert_eq!(status["state"], "completed", "{status}");
    // The withdrawn send never reached Claude Code; the handed one was written once.
    let file = std::fs::read_to_string(session_file(&rig, &reference)).unwrap();
    assert!(!file.contains("retract me before the hand-over"), "{file}");
    assert!(rig.requests().iter().all(|request| !request
        .to_string()
        .contains("retract me before the hand-over")));
    let rows: Vec<Value> = file
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    let written = rows
        .iter()
        .filter(|row| {
            row["type"] == "user" && said(&row["message"]) == ["[[script:plain]] handed over once"]
        })
        .count();
    assert_eq!(written, 1, "{rows:?}");
}
