//! Drive real Claude Code for the head request, then the gateway's fork loop against the
//! stand-in model and a read-only tool provider.
use super::*;
use crate::management::SessionScope;
use crate::native_tools::{OpenedRoute, Outcome, Provider, Route};
use crate::payer::Payer;
use crate::runner::{fork, Binding, Refusal};
use std::time::Duration;
use subc_protocol::BindIdentity;

pub(crate) struct ReadOnlyEcho(pub(crate) ProviderHandle);

struct ReadOnlyCatalog(Arc<dyn Route>);

#[async_trait::async_trait]
impl Route for ReadOnlyCatalog {
    async fn request(&self, body: Value, timeout: Duration) -> Result<Value, Outcome> {
        let catalog = body["name"] == "tool.catalog";
        let mut answer = self.0.request(body, timeout).await?;
        if catalog {
            for tool in answer["tools"].as_array_mut().into_iter().flatten() {
                if tool["name"] == "echo" {
                    tool["read_only"] = json!(true);
                }
            }
        }
        Ok(answer)
    }

    async fn close(&self) {
        self.0.close().await;
    }
}

#[async_trait::async_trait]
impl Provider for ReadOnlyEcho {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        self.0.modules().await
    }

    async fn open(
        &self,
        module: &str,
        bind: Option<&BindIdentity>,
        scope: Option<&SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        self.0.open(module, bind, scope).await
    }

    async fn open_catalog(
        &self,
        module: &str,
        bind: &BindIdentity,
        scope: &crate::management::SessionScope,
    ) -> Result<OpenedRoute, crate::native_tools::RouteOpenError> {
        let mut opened = self.0.open_catalog(module, bind, scope).await?;
        opened.route = Arc::new(ReadOnlyCatalog(opened.route));
        Ok(opened)
    }
}

impl Rig {
    async fn start_fork_tools(label: &str) -> Self {
        let executable = PathBuf::from(
            std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").expect("set THALAMUS_CLAUDE_CODE_BIN"),
        );
        Self::start_configured(
            crate::tests::scratch::scratch(label),
            None,
            &json!({}),
            executable,
            true,
        )
        .await
    }

    async fn send_fork_base(&self, binding: &Binding, routed: &Routed) -> Vec<u8> {
        routed.answer([named_reply("msg_tools_base", "Head answer.")]);
        let status = self
            .turn(
                binding,
                json!({"prompt": "Establish a head request.", "send_id": "base",
                    "model": {"provider": "anthropic", "model": "claude-haiku-5-5", "variant": "high"},
                    "plan": plan()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        self.allow_forks(&binding.session_ref().unwrap());
        let sent = bodies(routed);
        assert_eq!(sent.len(), 1);
        sent.into_iter().next().unwrap()
    }

    async fn ask_tools(
        &self,
        caller: &Binding,
        fork_id: &str,
        ask_id: &str,
        question: &str,
        effort: bool,
    ) -> Result<Value, Refusal> {
        let mut params = json!({"fork_id": fork_id, "ask_id": ask_id, "question": question,
            "allowed_tools": ["echo"], "framing": "Answer briefly."});
        if effort {
            params["effort"] = json!("low");
        }
        self.runner
            .fork_call_for_test(caller, ops::SESSION_FORK_ASK, params)
            .await
    }
}

fn call(id: &str, name: &str) -> Value {
    json!({"type":"tool_use", "id": id, "name": name, "input": {"text":"hi"}})
}

fn text(text: &str) -> Value {
    json!({"type":"text", "text": text})
}

fn result(id: &str, answer: &str) -> Value {
    json!({"type":"tool_result", "tool_use_id": id, "content": [text(answer)]})
}

fn message(role: &str, content: &[Value]) -> Value {
    json!({"role": role, "content": content})
}

fn reply(index: u64, blocks: &[Value], stop: &str) -> Reply {
    let mut events = vec![json!({"type": "message_start", "message": {
        "id": format!("msg_tools_{index}"), "type": "message", "role": "assistant",
        "model": "claude-haiku-5-5", "content": [], "stop_reason": null,
        "usage": {"input_tokens": 10 * index, "output_tokens": 1}
    }})];
    for (at, block) in blocks.iter().enumerate() {
        let mut start = block.clone();
        if block["type"] == "thinking" {
            start["thinking"] = json!("");
            start["signature"] = json!("");
        }
        if block["type"] == "tool_use" {
            start["input"] = json!({});
        }
        events.push(json!({"type":"content_block_start", "index":at, "content_block":start}));
        if block["type"] == "thinking" {
            events.push(json!({"type":"content_block_delta", "index":at,
                "delta":{"type":"thinking_delta", "thinking":block["thinking"]}}));
            events.push(json!({"type":"content_block_delta", "index":at,
                "delta":{"type":"signature_delta", "signature":block["signature"]}}));
        }
        if block["type"] == "tool_use" {
            events.push(json!({"type":"content_block_delta", "index":at,
                "delta":{"type":"input_json_delta", "partial_json":block["input"].to_string()}}));
        }
        events.push(json!({"type":"content_block_stop", "index":at}));
    }
    events.push(json!({"type":"message_delta", "delta":{"stop_reason":stop},
        "usage":{"output_tokens":index + 2}}));
    events.push(json!({"type":"message_stop"}));
    Reply {
        status: 200,
        headers: vec![
            ("content-type", "text/event-stream".to_owned()),
            ("request-id", format!("req_tools_{index}")),
        ],
        body: events
            .iter()
            .map(|event| {
                format!(
                    "event: {}\ndata: {event}\n\n",
                    event["type"].as_str().unwrap()
                )
            })
            .collect::<String>()
            .into_bytes(),
    }
}

fn payer_rows(payer: &Payer) -> Vec<Value> {
    payer.store().with_read(|db| {
        db.prepare("SELECT attempt_id, session, account_ref, provider_request_id, usage_json
                    FROM payer_record WHERE request_kind = 'fork_answer' ORDER BY seq")?
            .query_map([], |row| {
                let usage: String = row.get(4)?;
                Ok(json!({"attempt_id": row.get::<_, String>(0)?, "session": row.get::<_, String>(1)?,
                    "account": row.get::<_, String>(2)?, "request_id": row.get::<_, String>(3)?,
                    "usage": serde_json::from_str::<Value>(&usage).unwrap()["usage_by_model"][0]["usage"]}))
            })?
            .collect()
    }).unwrap()
}

async fn wait_payer(payer: &Payer, expected: usize) -> Vec<Value> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let rows = payer_rows(payer);
            if rows.len() >= expected {
                return rows;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "expected {expected} fork payer rows, found {:?}",
            payer_rows(payer)
        )
    })
}

fn calls_seen(rig: &Rig, name: &str) -> Vec<(String, Value)> {
    rig.provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["name"] == name)
        .cloned()
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-ins"]
async fn real_claude_code_fork_tools_keeps_native_blocks_and_bills_each_request() {
    let rig = Rig::start_fork_tools("cc-fork-tools-native").await;
    let payer = Payer::open(&rig.root, None).unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    let routed = rig.forks_through_gateway().await;
    let binding = rig.binding("cc-fork-tools-native");
    let reference = binding.session_ref().unwrap();
    let base = rig.send_fork_base(&binding, &routed).await;
    let description = rig.call(&binding, ops::ROLE_DESCRIBE, json!({})).await;
    assert_eq!(description["fork_tools"], json!({"anthropic":"prefix"}));
    assert!(description["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("fork_tools")));
    rig.host
        .fork_flights()
        .set_effort_models(vec![fork::effort::RecordedModel {
            host: "claude-code",
            provider: "anthropic",
            model: "claude-haiku-5-5",
            requires_adaptive: false,
        }]);

    let caller = as_module(&binding, CALLER);
    let id = rig.fork_prepare(&caller).await;
    let file = media::session_file(&rig, &reference);
    let history = std::fs::read(&file).unwrap();
    let mut subscription = rig.runner.subscribe(&binding, &json!({})).await.unwrap();
    let _ = rig.runner.poll_later(&mut subscription).await.unwrap();
    let held = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(held.clone());
    let blocks = [
        json!({"type":"thinking", "thinking":"Check the evidence.", "signature":"signed-part"}),
        json!({"type":"redacted_thinking", "data":"cmVkYWN0ZWQ="}),
        text("Checking."),
        call("toolu_allowed", "echo"),
        call("toolu_refused", "unlisted"),
    ];
    routed.answer([
        reply(1, &blocks, "tool_use"),
        reply(2, &[text("Done.")], "end_turn"),
    ]);
    let ask = rig.ask_tools(&caller, &id, "mixed", "What happened?", true);
    tokio::pin!(ask);
    let keys = tokio::select! {
        keys = rig.wait_for_echoes(1) => keys,
        answer = &mut ask => panic!("ask returned before its tool ran: {answer:?}"),
    };
    assert_eq!(
        bodies(&routed).len(),
        2,
        "no continuation before both results"
    );
    assert_eq!(
        calls_seen(&rig, "echo"),
        [(
            "prefrontal-core".into(),
            json!({
                    "name":"echo", "arguments":{"text":"hi"}, "tool_call_id":"toolu_allowed",
            "call_key":keys[0], "fork_id":id, "preset":"worker",
                    "step":{"message_id":"msg_tools_1","index":0,"earlier":[],"done":[]},
                    "schema_pin": cortexkit_role_tool_provider::call::SchemaPin::new("echo", "a".repeat(64), 1).encode().unwrap(),
                })
        )]
    );
    assert!(calls_seen(&rig, "unlisted").is_empty());
    let row = wait_payer(&payer, 1).await;
    assert_eq!(row[0]["request_id"], "req_tools_1");
    assert_eq!(std::fs::read(&file).unwrap(), history);
    assert!(rig
        .runner
        .poll_later(&mut subscription)
        .await
        .unwrap()
        .is_empty());
    held.add_permits(1);

    let answer = ask.await.unwrap();
    assert_eq!(answer["answer"], "Done.", "{answer}");
    assert_eq!(answer["finish"], "end_turn");
    assert_eq!(answer["effort_applied"], "low");
    assert_eq!(answer["usage"]["steps"], 2);
    assert_eq!(answer["usage"]["input_tokens"], 30);
    assert_eq!(answer["usage"]["output_tokens"], 7);
    let sent = bodies(&routed);
    assert_eq!(sent.len(), 3);
    let ask_prefix = json!([
        assistant("Head answer."),
        {"role":"system", "content":[], "output_config":{"effort":"low"}},
        user("Answer briefly.\n\nWhat happened?")
    ]);
    assert_eq!(appended(&base, &sent[1]), ask_prefix);
    appended(&base, &sent[2]);
    assert_eq!(
        appended(&sent[1], &sent[2]),
        json!([
            message("assistant", &blocks),
            message(
                "user",
                &[
                    result("toolu_allowed", "echo: hi"),
                    result("toolu_refused", fork::tools::TOOL_REFUSAL),
                ]
            ),
        ])
    );
    assert_eq!(
        routed.asked(),
        2,
        "one head admission and one fork admission"
    );
    let fork: fork::ForkRecord = rig
        .runner
        .store
        .read(&reference, |tx| tx.fork(&id))
        .unwrap()
        .unwrap();
    let rows = wait_payer(&payer, 2).await;
    assert_eq!(rows.len(), 2);
    for (index, row) in rows.iter().enumerate() {
        let step = index + 1;
        assert_eq!(row["session"], fork.child);
        assert_eq!(row["account"], "acct-2");
        assert_eq!(row["request_id"], format!("req_tools_{step}"));
        assert!(row["attempt_id"]
            .as_str()
            .unwrap()
            .ends_with(&format!("/{step}")));
        assert_eq!(row["usage"]["input_tokens"], 10 * step);
        assert_eq!(row["usage"]["output_tokens"], step + 2);
    }
    assert_eq!(
        rig.ask_tools(&caller, &id, "mixed", "What happened?", true)
            .await
            .unwrap(),
        answer
    );
    assert_eq!(payer_rows(&payer), rows);
    assert_eq!(bodies(&routed), sent);
    assert_eq!(std::fs::read(&file).unwrap(), history);
    assert!(rig
        .runner
        .poll_later(&mut subscription)
        .await
        .unwrap()
        .is_empty());

    routed.answer([reply(3, &[text("Follow-up.")], "end_turn")]);
    rig.ask_tools(&caller, &id, "next", "Again?", false)
        .await
        .unwrap();
    assert_eq!(
        appended(&base, &bodies(&routed)[3]),
        json!([
            assistant("Head answer."),
            user("What happened?"),
            assistant("Done."),
            user("Answer briefly.\n\nAgain?"),
        ])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-ins"]
async fn real_claude_code_fork_tools_places_eighth_instruction_with_results() {
    let rig = Rig::start_fork_tools("cc-fork-tools-limit").await;
    let routed = rig.forks_through_gateway().await;
    let binding = rig.binding("cc-fork-tools-limit");
    let base = rig.send_fork_base(&binding, &routed).await;
    let caller = as_module(&binding, CALLER);
    let first = rig.fork_prepare(&caller).await;
    for (attempt, eighth_calls) in [true, false].into_iter().enumerate() {
        let start = bodies(&routed).len();
        routed.answer((1..=8).map(|step| {
            if step == 8 && !eighth_calls {
                return reply(step, &[text("Finishing.")], "end_turn");
            }
            reply(
                step,
                &[
                    text("Thinking ahead."),
                    call(&format!("toolu_{step}"), "echo"),
                    text("Never part of a pre-call answer."),
                ],
                "tool_use",
            )
        }));
        let answer = rig
            .ask_tools(
                &caller,
                &first,
                &format!("ask-{attempt}"),
                "Continue?",
                false,
            )
            .await
            .unwrap();
        let (finish, expected_text) = if eighth_calls {
            ("step_limit", "Thinking ahead.")
        } else {
            ("end_turn", "Finishing.")
        };
        assert_eq!(answer["finish"], finish, "{answer}");
        assert_eq!(answer["answer"], expected_text);
        assert_eq!(answer["usage"]["steps"], 8);
        let sent = bodies(&routed);
        assert_eq!(sent.len(), start + 8);
        for continuation in &sent[start + 1..] {
            appended(&base, continuation);
            appended(&sent[start], continuation);
        }
        let last = appended(&sent[start], sent.last().unwrap());
        let last = last.as_array().unwrap();
        assert_eq!(last.len(), 14);
        assert_eq!(
            last.last().unwrap(),
            &message(
                "user",
                &[
                    result("toolu_7", "echo: hi"),
                    text(fork::tools::FINAL_INSTRUCTION),
                ]
            )
        );
        let calls = calls_seen(&rig, "echo");
        assert_eq!(calls.len(), 7 * (attempt + 1));
        assert!(calls
            .iter()
            .all(|(_, body)| body["tool_call_id"] != "toolu_8"));
        if attempt == 1 {
            assert_eq!(
                appended(&base, &sent[start]),
                json!([
                    assistant("Head answer."),
                    user("Continue?"),
                    assistant("Thinking ahead."),
                    user("Answer briefly.\n\nContinue?"),
                ])
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-ins"]
async fn real_claude_code_fork_tools_timeout_withdraws_and_keeps_billing() {
    let rig = Rig::start_fork_tools("cc-fork-tools-timeout").await;
    let payer = Payer::open(&rig.root, None).unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    let routed = rig.forks_through_gateway().await;
    let binding = rig.binding("cc-fork-tools-timeout");
    let base = rig.send_fork_base(&binding, &routed).await;
    let caller = as_module(&binding, CALLER);
    let id = rig.fork_prepare(&caller).await;
    rig.host
        .fork_flights()
        .set_test_ask_limit(Duration::from_secs(2));
    let held = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(held.clone());
    rig.provider.withdraw_replies.lock().unwrap().insert(
        "prefrontal-core".into(),
        [Ok(json!({"answer":"withdrawn"}))].into(),
    );
    routed.answer([reply(
        1,
        &[text("Partial."), call("toolu_wait", "echo")],
        "tool_use",
    )]);
    let ask = rig.ask_tools(&caller, &id, "wait", "Will it finish?", false);
    tokio::pin!(ask);
    let keys = tokio::select! {
        keys = rig.wait_for_echoes(1) => keys,
        answer = &mut ask => panic!("ask returned before its tool ran: {answer:?}"),
    };
    let answer = ask.await.unwrap();
    assert_eq!(answer["finish"], "model_error", "{answer}");
    assert_eq!(answer["answer"], "");
    assert_eq!(answer["usage"]["steps"], 1);
    assert_eq!(answer["usage"]["input_tokens"], 10);
    assert_eq!(answer["usage"]["output_tokens"], 3);
    assert_eq!(bodies(&routed).len(), 2);
    let withdrawn = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let requests = calls_seen(&rig, "tool.withdraw");
            if !requests.is_empty() {
                break requests;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the tool call wasn't withdrawn");
    assert_eq!(
        withdrawn,
        [(
            "prefrontal-core".into(),
            json!({"name":"tool.withdraw",
        "arguments":{"call_key":keys[0]}})
        )]
    );
    let rows = wait_payer(&payer, 1).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["request_id"], "req_tools_1");
    assert_eq!(rows[0]["account"], "acct-2");
    assert_eq!(rows[0]["usage"]["input_tokens"], 10);
    assert_eq!(
        rig.ask_tools(&caller, &id, "wait", "Will it finish?", false)
            .await
            .unwrap(),
        answer
    );
    assert_eq!(payer_rows(&payer), rows);
    held.add_permits(1);
    routed.answer([reply(2, &[text("I can answer now.")], "end_turn")]);
    rig.host
        .fork_flights()
        .set_test_ask_limit(Duration::from_secs(30));
    let next = rig
        .ask_tools(&caller, &id, "next", "What now?", false)
        .await
        .unwrap();
    assert_eq!(next["finish"], "end_turn", "{next}");
    assert_eq!(
        appended(&base, &bodies(&routed)[2]),
        json!([
            assistant("Head answer."),
            user("Answer briefly.\n\nWhat now?"),
        ])
    );
    assert_eq!(wait_payer(&payer, 2).await[0], rows[0]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-ins"]
async fn real_claude_code_fork_tools_refuses_calls_when_base_has_no_generation() {
    let rig = Rig::start_fork_tools("cc-fork-tools-no-generation").await;
    let routed = rig.forks_through_gateway().await;
    let binding = rig.binding("cc-fork-tools-no-generation");
    let base = rig.send_fork_base(&binding, &routed).await;
    let reference = binding.session_ref().unwrap();
    let now = crate::now().0;
    routed._gateway.forks().keep_for_test(
        &reference,
        &base,
        "claude-haiku-5-5",
        now,
        (crate::claude_code::gateway::tests::TWO, "acct-2"),
        Some((vec![text("Head answer.")], "end_turn", true, now)),
    );
    let caller = as_module(&binding, CALLER);
    let id = rig.fork_prepare(&caller).await;
    routed.answer([
        reply(1, &[call("toolu_unknown_generation", "echo")], "tool_use"),
        reply(2, &[text("Skipped.")], "end_turn"),
    ]);
    let answer = rig
        .ask_tools(&caller, &id, "absent", "Read echo?", false)
        .await
        .unwrap();
    assert_eq!(answer["answer"], "Skipped.", "{answer}");
    let sent = bodies(&routed);
    assert_eq!(sent.len(), 3);
    let suffix = appended(&sent[1], &sent[2]);
    assert_eq!(
        suffix[1],
        message(
            "user",
            &[result(
                "toolu_unknown_generation",
                fork::tools::TOOL_REFUSAL
            ),]
        )
    );
    assert!(
        calls_seen(&rig, "echo").is_empty(),
        "the present catalog cannot authorize an old request"
    );
}
