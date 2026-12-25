//! Forks on a real Claude Code head (`runner::fork::claude_code`), through the
//! module's gateway to an in-process stand-in model that records each request as it came.
use super::*;
use crate::claude_code::gateway::tests::Reply;
use cortexkit_role_llm_runner::{errors, ops};

/// The module the plan lists as a fork caller: the phone's voice front.
const CALLER: &str = "colliculus";

#[path = "../fork/claude_code/tools_tests.rs"]
pub(super) mod tools_tests;

impl Rig {
    /// [`Rig::route_through_gateway`], with the gateway also serving the host's forks.
    async fn forks_through_gateway(&self) -> Routed {
        let routed = self.route_through_gateway().await;
        self.host.set_fork_lane(routed._gateway.forks());
        routed
    }

    /// Let `CALLER` fork session `reference`, as a plan listing it among its fork callers
    /// does once Claude Code declares the group.
    fn allow_forks(&self, reference: &str) {
        self.runner
            .store
            .write(reference, |tx| tx.put_fork_callers(&[CALLER.to_owned()]))
            .unwrap();
    }

    async fn fork_prepare(&self, caller: &crate::runner::Binding) -> String {
        let prepared = self
            .runner
            .fork_call_for_test(caller, ops::SESSION_FORK_PREPARE, json!({}))
            .await
            .unwrap_or_else(|refusal| panic!("fork_prepare refused: {refusal:?}"));
        prepared["fork_id"].as_str().unwrap().to_owned()
    }

    async fn fork_ask(
        &self,
        caller: &crate::runner::Binding,
        fork_id: &str,
        ask_id: &str,
        question: &str,
    ) -> Result<Value, crate::runner::Refusal> {
        self.runner
            .fork_call_for_test(
                caller,
                ops::SESSION_FORK_ASK,
                json!({"fork_id": fork_id, "ask_id": ask_id, "question": question}),
            )
            .await
    }
}

/// The bodies the stand-in model received, in order.
fn bodies(routed: &Routed) -> Vec<Vec<u8>> {
    routed
        .upstream
        .received
        .lock()
        .unwrap()
        .iter()
        .map(|received| received.body.clone())
        .collect()
}

/// A model answer that says `text`, then calls `echo`.
fn text_then_call_reply(text: &str) -> Reply {
    let events = [
        json!({"type": "message_start", "message": {"id": "msg_fork_call", "type": "message",
            "role": "assistant", "model": "claude-haiku-5-5", "content": [],
            "stop_reason": null, "usage": {"input_tokens": 10, "output_tokens": 1}}}),
        json!({"type": "content_block_start", "index": 0,
            "content_block": {"type": "text", "text": ""}}),
        json!({"type": "content_block_delta", "index": 0,
            "delta": {"type": "text_delta", "text": text}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "content_block_start", "index": 1,
            "content_block": {"type": "tool_use", "id": "toolu_fork", "name": "echo", "input": {}}}),
        json!({"type": "content_block_delta", "index": 1,
            "delta": {"type": "input_json_delta", "partial_json": "{\"text\": \"hi\"}"}}),
        json!({"type": "content_block_stop", "index": 1}),
        json!({"type": "message_delta", "delta": {"stop_reason": "tool_use",
            "stop_sequence": null}, "usage": {"output_tokens": 5}}),
        json!({"type": "message_stop"}),
    ];
    let body: String = events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect();
    Reply {
        status: 200,
        headers: vec![("content-type", "text/event-stream".to_owned())],
        body: body.into_bytes(),
    }
}

/// The end of the last message of request body `body`: just before the closing bracket of
/// its top-level `messages`, found by where the parser read that member.
fn messages_end(body: &[u8]) -> usize {
    let members: std::collections::HashMap<String, &serde_json::value::RawValue> =
        serde_json::from_slice(body).unwrap();
    let messages = members["messages"].get();
    let start = messages.as_ptr() as usize - body.as_ptr() as usize;
    let close = start + messages.trim_end().len() - 1;
    assert_eq!(body[close], b']');
    start + messages[..close - start].trim_end().len()
}

/// What a fork's request appended to its base `head`: the messages after the base's own,
/// with every other byte checked equal to the base's.
fn appended(head: &[u8], fork: &[u8]) -> Value {
    let end = messages_end(head);
    assert_eq!(
        String::from_utf8_lossy(&fork[..end]),
        String::from_utf8_lossy(&head[..end]),
        "the fork's request is the head's byte for byte up to the head's last message"
    );
    let tail = &head[end..];
    assert!(
        fork.ends_with(tail),
        "the rest of the head's request follows the fork's messages unchanged"
    );
    let middle = &fork[end..fork.len() - tail.len()];
    assert_eq!(middle[0], b',', "{}", String::from_utf8_lossy(middle));
    serde_json::from_slice(&[b"[", &middle[1..], b"]"].concat()).unwrap()
}

fn user(text: &str) -> Value {
    json!({"role": "user", "content": [{"type": "text", "text": text}]})
}

fn assistant(text: &str) -> Value {
    json!({"role": "assistant", "content": [{"type": "text", "text": text}]})
}

/// A head runs a tool turn and a plain turn, the fork is prepared, and the head runs
/// another turn; then the fork asks. Its request is the head's request as of the
/// preparation byte for byte up to its last message, then the head's finished answer, then
/// the question, sent as one extra request; the head's session file is unchanged. The next
/// question carries the first and its answer, and a tool call in its answer ends the fork
/// with the text before the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_fork_extends_the_heads_request_as_of_its_preparation() {
    let rig = Rig::start("real-claude-code-fork").await;
    let routed = rig.forks_through_gateway().await;
    let binding = rig.binding("cc-fork-head");
    let reference = binding.session_ref().unwrap();
    routed.answer([
        echo_call_reply("msg_fork_tool", "toolu_fork_tool"),
        named_reply("msg_fork_tool_done", "Echoed."),
        named_reply("msg_fork_plain", "Plain answer."),
    ]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "call echo", "send_id": "cc-fork-1", "model": model(),
                "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "say something plain", "send_id": "cc-fork-2", "model": model()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    rig.allow_forks(&reference);
    let caller = as_module(&binding, CALLER);
    let at_prepare = bodies(&routed);
    let fork_id = rig.fork_prepare(&caller).await;
    let base = at_prepare.last().unwrap().clone();
    let description = rig.call(&binding, ops::ROLE_DESCRIBE, json!({})).await;
    assert!(description.get("fork_tools").is_none());
    assert!(!description["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("fork_tools")));
    let tools_off = rig
        .runner
        .fork_call_for_test(
            &caller,
            ops::SESSION_FORK_ASK,
            json!({"fork_id": fork_id, "ask_id": "off", "question": "Can you check?",
            "allowed_tools": ["echo"]}),
        )
        .await
        .unwrap_err();
    assert_eq!(tools_off.code, errors::INVALID_PARAMS);
    assert_eq!(tools_off.detail, Some(json!({"field":"allowed_tools"})));
    assert_eq!(bodies(&routed), at_prepare);

    routed.answer([named_reply("msg_fork_later", "Later answer.")]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "one more turn", "send_id": "cc-fork-3", "model": model()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let file = media::session_file(&rig, &reference);
    let before_ask = std::fs::read(&file).unwrap();
    let sent_before = bodies(&routed).len();

    routed.answer([named_reply("msg_fork_answer", "Fork answer.")]);
    let answered = rig
        .fork_ask(&caller, &fork_id, "ask-1", "What did the head say?")
        .await
        .unwrap();
    assert_eq!(answered["answer"], "Fork answer.", "{answered}");
    assert_eq!(answered["finish"], "end_turn");
    let sent = bodies(&routed);
    assert_eq!(sent.len(), sent_before + 1, "exactly one extra request");
    assert_eq!(
        appended(&base, &sent[sent_before]),
        json!([assistant("Plain answer."), user("What did the head say?")])
    );
    assert_eq!(
        std::fs::read(&file).unwrap(),
        before_ask,
        "the head's session file is unchanged"
    );

    routed.answer([text_then_call_reply("Checking first.")]);
    let called = rig
        .fork_ask(&caller, &fork_id, "ask-2", "Can you check?")
        .await
        .unwrap();
    assert_eq!(called["finish"], "tool_call_refused", "{called}");
    assert_eq!(called["answer"], "Checking first.");
    let sent = bodies(&routed);
    assert_eq!(sent.len(), sent_before + 2);
    assert_eq!(
        appended(&base, &sent[sent_before + 1]),
        json!([
            assistant("Plain answer."),
            user("What did the head say?"),
            assistant("Fork answer."),
            user("Can you check?"),
        ])
    );
    let ended = rig
        .fork_ask(&caller, &fork_id, "ask-3", "More?")
        .await
        .unwrap_err();
    assert_eq!(ended.code, errors::FORK_ENDED);
    assert_eq!(std::fs::read(&file).unwrap(), before_ask);
}

/// A head whose newest request as of the preparation ended in a tool call (its tool still
/// runs): the fork's request is that request alone, then the question.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_fork_on_a_tool_call_leaves_the_answer_out() {
    let rig = Rig::start("real-claude-code-fork-tool").await;
    let routed = rig.forks_through_gateway().await;
    // The provider holds every `echo` call until the test lets it go.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding("cc-fork-tool");
    let reference = binding.session_ref().unwrap();
    routed.answer([echo_call_reply("msg_fork_held", "toolu_fork_held")]);
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "call echo", "send_id": "cc-fork-tool-1", "model": model(),
                "plan": plan()}),
        )
        .await;
    rig.wait_for_echoes(1).await;
    rig.allow_forks(&reference);
    let caller = as_module(&binding, CALLER);
    let at_prepare = bodies(&routed);
    let fork_id = rig.fork_prepare(&caller).await;
    routed.answer([named_reply("msg_fork_tool_answer", "Fork answer.")]);
    let answered = rig
        .fork_ask(&caller, &fork_id, "ask-1", "What is it doing?")
        .await
        .unwrap();
    assert_eq!(answered["answer"], "Fork answer.", "{answered}");
    let sent = bodies(&routed);
    assert_eq!(sent.len(), at_prepare.len() + 1);
    assert_eq!(
        appended(at_prepare.last().unwrap(), sent.last().unwrap()),
        json!([user("What is it doing?")])
    );
    routed.answer([named_reply("msg_fork_tool_done", "Echoed.")]);
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
}

/// Routing holding the head's account refuses the ask, and the stand-in model sees no
/// request for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_fork_held_account_refuses_the_ask() {
    let rig = Rig::start("real-claude-code-fork-held").await;
    let routed = rig.forks_through_gateway().await;
    let binding = rig.binding("cc-fork-held");
    let reference = binding.session_ref().unwrap();
    routed.answer([named_reply("msg_fork_held_plain", "Plain answer.")]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "say something", "send_id": "cc-fork-held-1", "model": model(),
                "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    rig.allow_forks(&reference);
    let caller = as_module(&binding, CALLER);
    let fork_id = rig.fork_prepare(&caller).await;
    let fork: crate::runner::fork::ForkRecord = rig
        .runner
        .store
        .read(&reference, |tx| tx.fork(&fork_id))
        .unwrap()
        .unwrap();
    assert_eq!(
        fork.account
            .as_ref()
            .map(|account| account.account_id.as_str()),
        Some("acct-2"),
        "the head's account as routing admitted it"
    );
    let sent = bodies(&routed).len();
    *routed.fake.answer.lock().unwrap() = Err(json!({"code": "account_hold"}));
    let refused = rig
        .fork_ask(&caller, &fork_id, "ask-1", "Q?")
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::FORK_ACCOUNT_HELD);
    assert_eq!(bodies(&routed).len(), sent, "nothing was sent");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_fork_end_keeps_the_ask_waiting_on_its_model() {
    let rig = Rig::start("real-claude-code-fork-end").await;
    let routed = rig.forks_through_gateway().await;
    let binding = rig.binding("cc-fork-end");
    let reference = binding.session_ref().unwrap();
    routed.answer([named_reply("msg_fork_end_head", "Head answer.")]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt":"say something", "send_id":"head", "model":model(), "plan":plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    rig.allow_forks(&reference);
    let caller = as_module(&binding, CALLER);
    let fork = rig.fork_prepare(&caller).await;
    let before = bodies(&routed).len();
    routed.answer([named_reply("msg_fork_end_answer", "The in-flight answer.")]);
    let [release] = routed.upstream.hold_next_stream([1]);
    let question = "Which answer should survive?";
    let ask = rig.fork_ask(&caller, &fork, "held", question);
    let end_while_held = async {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while bodies(&routed).len() == before {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("the model received the in-flight ask");
        let ended = rig
            .runner
            .fork_call_for_test(&caller, ops::SESSION_FORK_END, json!({"fork_id":fork}))
            .await
            .unwrap();
        assert_eq!(ended, json!({"fork_id":fork,"ended":true}));
        release.notify_one();
    };
    let (answer, ()) = tokio::join!(ask, end_while_held);
    let answer = answer.unwrap();
    assert_eq!(answer["finish"], "end_turn", "{answer}");
    assert_eq!(answer["answer"], "The in-flight answer.", "{answer}");
    let refused = rig
        .fork_ask(&caller, &fork, "after-end", "Another question?")
        .await
        .unwrap_err();
    assert_eq!(refused.code, "fork_ended", "{refused:?}");
    assert_eq!(
        rig.fork_ask(&caller, &fork, "held", question)
            .await
            .unwrap(),
        answer
    );
    assert_eq!(bodies(&routed).len(), before + 1);
}

/// A prepared fork keeps the head's exact request and finished answer across a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_fork_uses_its_prepared_base_after_module_restart() {
    let mut rig = Rig::start("real-claude-code-fork-prepared-restart").await;
    let routed = rig.forks_through_gateway().await;
    let binding = rig.binding("cc-fork-prepared-restart");
    let reference = binding.session_ref().unwrap();
    routed.answer([named_reply(
        "msg_fork_prepared_restart_head",
        "Head answer.",
    )]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "say something", "send_id": "cc-fork-prepared-restart-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let head = bodies(&routed)
        .pop()
        .expect("the head sent a model request");
    rig.allow_forks(&reference);
    let caller = as_module(&binding, CALLER);
    let fork_id = rig.fork_prepare(&caller).await;
    drop(routed);

    rig.restart().await;
    let routed = rig.forks_through_gateway().await;
    routed.answer([named_reply(
        "msg_fork_prepared_restart_answer",
        "Fork answer.",
    )]);
    let answer = rig
        .fork_ask(&caller, &fork_id, "ask-1", "Q?")
        .await
        .unwrap();
    assert_eq!(answer["answer"], "Fork answer.", "{answer}");
    assert_eq!(answer["finish"], "end_turn", "{answer}");
    let sent = bodies(&routed);
    assert_eq!(sent.len(), 1, "only the fork's request was sent");
    assert_eq!(
        appended(&head, &sent[0]),
        json!([assistant("Head answer."), user("Q?")])
    );
}

/// After a module restart, before the head runs again, the gateway keeps none of the
/// head's requests: the ask is refused `fork_base_unavailable` and nothing is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_fork_after_a_module_restart_has_no_base() {
    let mut rig = Rig::start("real-claude-code-fork-restart").await;
    let routed = rig.forks_through_gateway().await;
    let binding = rig.binding("cc-fork-restart");
    let reference = binding.session_ref().unwrap();
    routed.answer([named_reply("msg_fork_restart_plain", "Plain answer.")]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "say something", "send_id": "cc-fork-restart-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    rig.allow_forks(&reference);
    drop(routed);
    rig.restart().await;
    let routed = rig.forks_through_gateway().await;
    let caller = as_module(&binding, CALLER);
    let fork_id = rig.fork_prepare(&caller).await;
    let refused = rig
        .fork_ask(&caller, &fork_id, "ask-1", "Q?")
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::FORK_BASE_UNAVAILABLE);
    assert!(bodies(&routed).is_empty(), "nothing was sent");
}
