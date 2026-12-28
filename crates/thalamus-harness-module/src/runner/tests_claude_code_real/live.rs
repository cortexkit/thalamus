//! Real Claude Code tests of a session's live events on `session.subscribe`, its
//! model requests going through the module's gateway, which passes each answer's words on
//! as they stream: a turn as a subscriber follows it, a run whose Claude Code process
//! dies, the sender of a module's send, and a response cut and retried.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_turn_ended_run_references_match_session_read() {
    use crate::runner::turn_reference_samples as samples;

    let rig = Rig::start("real-claude-code-run-references").await;
    let publisher = crate::session_events::Publisher::open(
        rig.store.clone(),
        &crate::health::Health::default(),
    )
    .unwrap();
    rig.runner.set_step_publisher(publisher.clone());
    let binding = rig.binding("cc-run-references");
    for (number, prompt) in [(1, "Say hello."), (2, "Say goodbye.")] {
        let run = rig
            .start_run(
                &binding,
                json!({"prompt":prompt,"send_id":format!("turn-{number}"),"model":model(),"plan":plan()}),
            )
            .await;
        let status = settle(&rig.runner, &binding, &run, 120).await;
        assert_eq!(status["state"], "completed", "{status}");
        let page = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal":1,"limit":20}),
            )
            .await;
        let (notice, queued) = samples::turn_end(&publisher, &binding, &run).await;
        samples::assert_references(&notice, &queued, &binding, &run, &page);
        if number == 2 {
            samples::record("claude-code-turn-ended.json", &notice);
        }
    }
}

async fn step_notices(
    publisher: &crate::session_events::Publisher,
) -> Vec<crate::session_events::Notice> {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let queued = publisher.pending_for_test(0).await;
            if queued
                .iter()
                .any(|notice| notice.event_name == "turn_ended")
            {
                return queued;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the turn's end never reached the publisher")
}

fn step_hints(
    queued: &[crate::session_events::Notice],
) -> Vec<cortexkit_role_llm_runner::step_events::StepFinished> {
    let end = queued
        .iter()
        .position(|notice| notice.event_name == "turn_ended")
        .unwrap();
    queued
        .iter()
        .enumerate()
        .filter(|(_, notice)| notice.event_name == crate::session_events::STEP_FINISHED)
        .map(|(at, notice)| {
            assert!(at < end, "step after turn end: {queued:?}");
            cortexkit_role_llm_runner::step_events::decode_step_finished(
                &notice.subject_for("acme", crate::MODULE_ID).unwrap(),
                notice.body.as_bytes(),
            )
            .unwrap()
        })
        .collect()
}

/// A real tool turn publishes the provider's two steps, not one turn-shaped hint or a
/// hint under Claude Code's private UUID. Counts include reported zeros and reasoning
/// already included in output. The default cache lifetime is independent of those counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_two_step_turn_publishes_a_step_hint_per_step() {
    let rig = Rig::start("real-claude-code-step-hints").await;
    rig.runner.set_step_message_id(true);
    let routed = rig.route_through_gateway().await;
    let publisher = crate::session_events::Publisher::open(
        rig.store.clone(),
        &crate::health::Health::default(),
    )
    .unwrap();
    rig.runner.set_step_publisher(publisher.clone());
    let binding = rig.binding("cc-step-hints");
    let mut first = answer_events("msg_hint_call", "Calling echo.", Some("toolu_hint"));
    let mut second = answer_events("msg_hint_final", "Echo said hi.", None);
    for (events, input, read, write, output, reasoning) in
        [(&mut first, 17, 23, 0, 9, 3), (&mut second, 0, 0, 7, 5, 0)]
    {
        events[0]["message"]["usage"] = json!({"input_tokens": input, "output_tokens": 1,
            "cache_read_input_tokens": read, "cache_creation_input_tokens": write});
        let delta = events
            .iter_mut()
            .find(|event| event["type"] == "message_delta")
            .unwrap();
        delta["usage"] = json!({"output_tokens": output, "output_tokens_details": {"thinking_tokens": reasoning}});
    }
    second[0]["message"]["usage"]["cache_creation"] =
        json!({"ephemeral_5m_input_tokens": 2, "ephemeral_1h_input_tokens": 5});
    let mut first_reply = streamed(&first);
    first_reply
        .headers
        .push(("request-id", "req_hint_call".into()));
    routed.answer([first_reply, streamed(&second)]);
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "call echo please", "send_id": "hints-1",
        "model": model(), "plan": plan(), "route_decision_id": "decision-step-hints"}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let queued = step_notices(&publisher).await;
    let hints = step_hints(&queued);
    assert_eq!(hints.len(), 2, "{queued:?}");
    assert_eq!(routed.upstream.received.lock().unwrap().len(), 2);
    let transcript = session_rows(&rig, &binding);
    let usage_rows: Vec<_> = transcript
        .iter()
        .filter(|row| {
            row.get("usage").is_some()
                || row.get("modelUsage").is_some()
                || row.pointer("/message/usage").is_some()
        })
        .map(|row| {
            json!({
                "type": row["type"],
                "requestId": row["requestId"],
                "messageId": row["message"]["id"],
                "messageUsage": row["message"]["usage"],
                "usage": row["usage"],
                "modelUsage": row["modelUsage"],
            })
        })
        .collect();
    assert!(!usage_rows.is_empty(), "the journal contains no usage rows");
    assert!(usage_rows.iter().all(|row| row["type"] == "assistant"));
    println!("CLAUDE_JOURNAL_USAGE {}", json!(usage_rows));
    for (hint, mid) in hints.iter().zip(["msg_hint_call", "msg_hint_final"]) {
        // The gateway records each request's cause facts as it forwards it: no view
        // applies (a known zero view), and both steps went out under one plan surface.
        assert_eq!(hint.view_version, Some(0), "{hint:?}");
        assert_eq!(hint.signed_floor, None, "{hint:?}");
        assert!(
            hint.account_ref.is_some(),
            "routing admitted the request: {hint:?}"
        );
        assert!(
            hint.tools_digest.is_some() && hint.system_digest.is_some(),
            "{hint:?}"
        );
        assert_eq!(
            (&hint.tools_digest, &hint.system_digest),
            (&hints[0].tools_digest, &hints[0].system_digest)
        );
        assert_eq!(hint.runner, crate::MODULE_ID);
        assert_eq!(hint.session_ref, binding.session_ref().unwrap());
        assert_eq!(hint.session, "cc-step-hints");
        assert_eq!(hint.harness, "claude-code");
        assert_eq!(hint.run_id, run.as_str().unwrap());
        assert_eq!(hint.step_id, mid);
        let entry = transcript
            .iter()
            .rev()
            .find(|entry| entry["message"]["id"] == mid)
            .unwrap();
        let usage = &entry["message"]["usage"];
        let (input, read, write, write_5m, write_1h, output) = if mid == "msg_hint_call" {
            (17, 23, 0, 0, 0, 9)
        } else {
            (0, 0, 7, 2, 5, 5)
        };
        assert_eq!(usage["input_tokens"], input);
        assert_eq!(usage["cache_read_input_tokens"], read);
        assert_eq!(usage["cache_creation_input_tokens"], write);
        assert_eq!(
            usage["cache_creation"]["ephemeral_5m_input_tokens"],
            write_5m
        );
        assert_eq!(
            usage["cache_creation"]["ephemeral_1h_input_tokens"],
            write_1h
        );
        assert_eq!(usage["output_tokens"], output);
        let native_key = entry["requestId"]
            .as_str()
            .or_else(|| entry["message"]["id"].as_str())
            .unwrap();
        assert_eq!(
            hint.harness_step_ref,
            cortexkit_usage_steps::claude_code_step_ref(native_key)
        );
        assert_eq!(
            hint.harness_step_ref.as_deref(),
            Some(if mid == "msg_hint_call" {
                "req_hint_call"
            } else {
                mid
            })
        );
        assert_eq!(hint.terminal_status, "completed");
        assert_eq!(hint.provider, "anthropic");
        assert_eq!(hint.model, "claude-haiku-5-5");
        assert_eq!(
            hint.route_decision_id.as_deref(),
            Some("decision-step-hints")
        );
        assert!(
            0 < hint.started_at_ms && hint.started_at_ms <= hint.finished_at_ms,
            "{hint:?}"
        );
        assert_eq!(
            hint.cache,
            Some(
                cortexkit_role_llm_runner::cache::Report::explicit(300_000)
                    .with_warming(cortexkit_role_llm_runner::cache::Warming::new(false))
            )
        );
        assert_eq!(hint.reasoning_included_in_output, Some(true));
    }
    assert!(hints[0].seq < hints[1].seq);
    assert!(hints[0].finished_at_ms <= hints[1].started_at_ms);
    assert_eq!(hints[0].finish_reason.as_deref(), Some("tool_calls"));
    assert_eq!(hints[1].finish_reason.as_deref(), Some("stop"));
    assert_eq!(
        (
            hints[0].input_tokens,
            hints[0].cached_input_tokens,
            hints[0].cache_write_tokens,
            hints[0].output_tokens,
            hints[0].reasoning_tokens
        ),
        (Some(17), Some(23), Some(0), Some(9), Some(3))
    );
    assert_eq!(
        (
            hints[1].input_tokens,
            hints[1].cached_input_tokens,
            hints[1].cache_write_tokens,
            hints[1].output_tokens,
            hints[1].reasoning_tokens
        ),
        (Some(0), Some(0), Some(7), Some(5), Some(0))
    );
    let body = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    let stored = entries(&body);
    for hint in &hints {
        let reply = stored
            .iter()
            .find(|entry| entry["mid"] == hint.step_id)
            .unwrap();
        assert_eq!(hint.message_id.as_deref(), reply["mid"].as_str());
    }
    let sent = received(&routed);
    let answer = stored
        .iter()
        .find(|entry| entry["mid"] == "msg_hint_call")
        .unwrap();
    assert!(
        sent[1]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| uncached(message) == answer["message"]),
        "the stored answer is sent unchanged: {answer}"
    );
    assert!(stored
        .iter()
        .all(|entry| entry["message"].get("step_timing").is_none()));
    let roots = rig.host.billing().roots().unwrap();
    let root = roots
        .iter()
        .find(|root| root.session_ref == binding.session_ref().unwrap())
        .unwrap();
    assert_eq!(
        root.owner_session.as_deref(),
        Some(hints[0].session.as_str())
    );
    // A new host attaches before any idle session is relaunched or sent another turn.
    // Old roots must acquire the owner mapping at that point, not at the next send.
    let path = rig.host.billing().roots_file();
    let mut legacy: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(legacy["roots"].as_array().unwrap().len(), 1);
    legacy["roots"][0]
        .as_object_mut()
        .unwrap()
        .remove("owner_session");
    std::fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();
    let attached = ClaudeCodeHost::new(rig.ledger.clone(), rig.config.clone(), &rig.root);
    attached.attach_runner(&rig.runner);
    assert_eq!(
        attached.billing().roots().unwrap()[0]
            .owner_session
            .as_deref(),
        Some("cc-step-hints")
    );
    let identity =
        || thalamus_harness::files::identity(&std::fs::File::open(&path).unwrap()).unwrap();
    let before = identity();
    let attached_again = ClaudeCodeHost::new(rig.ledger.clone(), rig.config.clone(), &rig.root);
    attached_again.attach_runner(&rig.runner);
    assert_eq!(identity(), before);
    println!("ROOTS_STARTUP_REWRITTEN 1; ROOTS_SECOND_START_REWRITTEN 0");
}

/// An HTTP 500 leaves no provider answer, but Claude Code's API-error row still marks
/// the observed request's failed step and publishes it before the turn ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_failed_step_publishes_a_failed_hint() {
    let rig = Rig::start("real-claude-code-failed-step-hint").await;
    let routed = rig.route_through_gateway().await;
    let publisher = crate::session_events::Publisher::open(
        rig.store.clone(),
        &crate::health::Health::default(),
    )
    .unwrap();
    rig.runner.set_step_publisher(publisher.clone());
    let binding = rig.binding("cc-failed-hint");
    routed.answer((0..10).map(|_| refusal(500, "api_error", &[])));
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "answer please", "send_id": "failed-hint-1",
        "model": model(), "plan": plan()}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "error", "{status}");
    let queued = step_notices(&publisher).await;
    let hints = step_hints(&queued);
    assert_eq!(hints.len(), 1, "{queued:?}");
    println!(
        "REAL_FAILED_CLAUDE_STEP {}",
        queued
            .iter()
            .find(|notice| notice.event_name == crate::session_events::STEP_FINISHED)
            .unwrap()
            .body
    );
    let hint = &hints[0];
    assert_eq!(hint.terminal_status, "failed");
    assert_eq!(hint.finish_reason, None);
    assert_eq!(hint.session_ref, binding.session_ref().unwrap());
    assert_eq!(hint.session, "cc-failed-hint");
    assert_eq!(hint.run_id, run.as_str().unwrap());
    assert_eq!(hint.provider, "anthropic");
    assert_eq!(hint.model, "claude-haiku-5-5");
    assert!(0 < hint.started_at_ms && hint.started_at_ms <= hint.finished_at_ms);
    assert_eq!(
        hint.cache,
        Some(
            cortexkit_role_llm_runner::cache::Report::explicit(300_000)
                .with_warming(cortexkit_role_llm_runner::cache::Warming::new(false))
        )
    );
    assert_eq!((hint.input_tokens, hint.output_tokens), (None, None));
}

/// How long apart a paced stand-in answer's events stream.
const PACE: std::time::Duration = std::time::Duration::from_millis(40);

/// An event-stream reply of `events`, as Anthropic streams a response.
pub(super) fn streamed(events: &[Value]) -> crate::claude_code::gateway::tests::Reply {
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

/// The opening events of answer `message`: its start, and its reasoning (block 0) and
/// `text` in two pieces (block 1).
fn answer_opening(message: &str, text: &str) -> Vec<Value> {
    let (first, second) = text.split_at(text.len() / 2);
    vec![
        json!({"type": "message_start", "message": {"id": message, "type": "message",
            "role": "assistant", "model": "claude-haiku-5-5", "content": [],
            "stop_reason": null, "usage": {"input_tokens": 10, "output_tokens": 1}}}),
        json!({"type": "content_block_start", "index": 0,
            "content_block": {"type": "thinking", "thinking": ""}}),
        json!({"type": "content_block_delta", "index": 0,
            "delta": {"type": "thinking_delta", "thinking": "thinking it over"}}),
        json!({"type": "content_block_delta", "index": 0,
            "delta": {"type": "signature_delta", "signature": "test-signature"}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "content_block_start", "index": 1,
            "content_block": {"type": "text", "text": ""}}),
        json!({"type": "content_block_delta", "index": 1,
            "delta": {"type": "text_delta", "text": first}}),
        json!({"type": "content_block_delta", "index": 1,
            "delta": {"type": "text_delta", "text": second}}),
        json!({"type": "content_block_stop", "index": 1}),
    ]
}

/// Answer `message`: reasoning, then `text`, then, with `call`, a call of `echo` under that
/// `tool_use` id, which it stops for; without, it ends the turn.
pub(super) fn answer(
    message: &str,
    text: &str,
    call: Option<&str>,
) -> crate::claude_code::gateway::tests::Reply {
    streamed(&answer_events(message, text, call))
}

pub(super) fn answer_events(message: &str, text: &str, call: Option<&str>) -> Vec<Value> {
    let mut events = answer_opening(message, text);
    if let Some(id) = call {
        events.extend([
            json!({"type": "content_block_start", "index": 2,
                "content_block": {"type": "tool_use", "id": id, "name": "echo", "input": {}}}),
            json!({"type": "content_block_delta", "index": 2,
                "delta": {"type": "input_json_delta", "partial_json": "{\"text\": \"hi\"}"}}),
            json!({"type": "content_block_stop", "index": 2}),
        ]);
    }
    events.extend([
        json!({"type": "message_delta", "delta": {"stop_reason":
            if call.is_some() { "tool_use" } else { "end_turn" }, "stop_sequence": null},
            "usage": {"output_tokens": 5}}),
        json!({"type": "message_stop"}),
    ]);
    events
}

/// A subscription and the typed event of every frame it sent.
pub(super) struct Watch {
    subscription: super::super::Subscription,
    seen: Vec<Value>,
}

impl Watch {
    pub(super) async fn live(rig: &Rig, binding: &super::super::Binding) -> Self {
        Self {
            subscription: rig.runner.subscribe(binding, &json!({})).await.unwrap(),
            seen: Vec::new(),
        }
    }

    /// Take what the subscription sent since, and answer how many events that was.
    async fn take(&mut self, rig: &Rig) -> usize {
        let frames = rig.runner.poll_later(&mut self.subscription).await.unwrap();
        let taken = frames.len();
        self.seen
            .extend(frames.into_iter().map(|frame| frame["event"].clone()));
        taken
    }

    /// Follow the subscription until it sent `run`'s end, then a moment more, so anything
    /// sent after that end would be seen too.
    pub(super) async fn until_ended(&mut self, rig: &Rig, run: &Value) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
        while !self.ended(run) {
            self.take(rig).await;
            assert!(
                tokio::time::Instant::now() < deadline,
                "{run} never ended: {:#?}",
                self.seen
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        self.take(rig).await;
    }

    fn ended(&self, run: &Value) -> bool {
        self.seen
            .iter()
            .any(|event| event["type"] == "run_finished" && event["run_id"] == *run)
    }

    /// Every typed event the subscription sent so far, in order.
    pub(super) fn events(&self) -> &[Value] {
        &self.seen
    }

    /// Where the first event of `kind` for message `mid` (any, for `None`) is.
    fn at(&self, kind: &str, mid: Option<&str>) -> usize {
        self.seen
            .iter()
            .position(|event| event["type"] == kind && mid.is_none_or(|mid| event["mid"] == mid))
            .unwrap_or_else(|| panic!("no {kind} for {mid:?}: {:#?}", self.seen))
    }

    /// The typed control events, words and resets left out.
    fn controls(&self) -> Vec<&Value> {
        self.seen
            .iter()
            .filter(|event| {
                event["type"].is_string()
                    && !matches!(
                        event["type"].as_str(),
                        Some("text_delta" | "reasoning_delta" | "display_reset")
                    )
            })
            .collect()
    }

    /// The words that streamed for message `mid` as `kind`, joined.
    fn words(&self, kind: &str, mid: &str) -> String {
        self.seen
            .iter()
            .filter(|event| event["type"] == kind && event["mid"] == mid)
            .filter_map(|event| event["delta"].as_str())
            .collect()
    }

    /// Nothing is told twice, and `run`'s end is the last control.
    pub(super) fn each_once_and_ended_last(&self, run: &Value) {
        let controls = self.controls();
        let mut told = std::collections::BTreeSet::new();
        for event in &controls {
            assert!(
                told.insert(event.to_string()),
                "told twice: {event}: {:#?}",
                self.seen
            );
        }
        let last = controls.last().expect("the subscription sent controls");
        assert_eq!(last["type"], "run_finished", "{:#?}", self.seen);
        assert_eq!(last["run_id"], *run, "{:#?}", self.seen);
    }
}

/// A subscriber follows a turn that calls a plan tool as it happens, in the order it
/// happens: the run's start with its id; each answer's reasoning and text as the model
/// writes them, under the provider message id the stored answer carries and the content
/// block each part is stored as, before the answer is stored; the answer that made the
/// call stored and the call's start carrying the key and schema pin it dispatched under;
/// the call's end, with its key, pin and outcome, before the message
/// holding its result; and the run's end last. Nothing is told twice, and the words that
/// streamed are the stored answer's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_subscriber_follows_a_tool_turn_as_it_happens() {
    let rig = Rig::start("real-claude-code-live").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-live");
    routed.answer([answer("msg_live_ready", "Ready now.", None)]);
    let ready = rig
        .turn(
            &binding,
            json!({"prompt": "get ready", "send_id": "live-0", "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(ready["state"], "completed", "{ready}");
    let mut watch = Watch::live(&rig, &binding).await;
    // The model writes as a model does, one event at a time, not the whole answer at once.
    *routed.upstream.pace.lock().unwrap() = Some(PACE);
    routed.answer([
        answer("msg_live_call", "Calling echo now.", Some("toolu_live")),
        answer("msg_live_final", "Echo said hi.", None),
    ]);
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "call echo please", "send_id": "live-1", "model": model()}),
        )
        .await;
    watch.until_ended(&rig, &run).await;
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let read = entries(
        &rig.call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await,
    );
    let result_mid = read
        .iter()
        .find(|entry| entry["message"].to_string().contains("tool_result"))
        .and_then(|entry| entry["mid"].as_str())
        .unwrap_or_else(|| panic!("no stored result: {read:?}"))
        .to_owned();
    let seen = &watch.seen;
    let started = watch.at("run_started", None);
    assert_eq!(seen[started]["run_id"], run, "{seen:#?}");
    assert!(
        started < watch.at("reasoning_delta", Some("msg_live_call")),
        "{seen:#?}"
    );
    for mid in ["msg_live_call", "msg_live_final"] {
        // Reasoning is block 0, text block 1, as the stored answer holds them.
        assert!(
            seen.iter()
                .filter(|event| event["mid"] == mid)
                .all(|event| match event["type"].as_str() {
                    Some("reasoning_delta") => event["part"] == "0",
                    Some("text_delta") => event["part"] == "1",
                    _ => true,
                }),
            "{mid}: {seen:#?}"
        );
        let stored = watch.at("message_started", Some(mid));
        assert!(
            seen.iter()
                .enumerate()
                .filter(|(_, event)| event["mid"] == mid
                    && matches!(
                        event["type"].as_str(),
                        Some("text_delta" | "reasoning_delta")
                    ))
                .all(|(at, _)| at < stored),
            "{mid}'s words after it was stored: {seen:#?}"
        );
        assert_eq!(watch.words("reasoning_delta", mid), "thinking it over");
        let stored_text = read
            .iter()
            .find(|entry| entry["mid"] == mid)
            .and_then(|entry| {
                entry["message"]["content"]
                    .as_array()?
                    .iter()
                    .find(|block| block["type"] == "text")?["text"]
                    .as_str()
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| panic!("{mid} isn't stored: {read:?}"));
        assert_eq!(watch.words("text_delta", mid), stored_text, "{mid}");
    }
    let reply_start = watch.at("message_started", Some("msg_live_call"));
    let tool_start = watch.at("tool_started", Some("msg_live_call"));
    let tool_end = watch.at("tool_finished", Some("msg_live_call"));
    // The journal can finish the assistant row before the tool dispatch is recorded.
    // In that case the subscriber gets tool_started later, with the dispatch facts.
    assert!(
        reply_start < tool_start && tool_start < tool_end,
        "{seen:#?}"
    );
    let order = [
        reply_start,
        watch.at("message_finished", Some("msg_live_call")),
        tool_end,
        watch.at("message_started", Some(&result_mid)),
        watch.at("message_finished", Some(&result_mid)),
        watch.at("text_delta", Some("msg_live_final")),
        watch.at("message_started", Some("msg_live_final")),
        watch.at("message_finished", Some("msg_live_final")),
        watch.at("run_finished", None),
    ];
    assert!(
        order.windows(2).all(|pair| pair[0] < pair[1]),
        "{order:?}: {seen:#?}"
    );
    let pin = rig
        .runner
        .tool_call_record(&binding.session_ref().unwrap(), "msg_live_call/toolu_live")
        .unwrap()
        .map(|record| record.schema_pin)
        .expect("the gate recorded the call");
    for at in [tool_start, tool_end] {
        let event = &seen[at];
        assert_eq!(event["tool_call_id"], "toolu_live", "{event}");
        assert_eq!(event["call_key"], "msg_live_call/toolu_live", "{event}");
        assert_eq!(event["schema_pin"], pin, "{event}");
    }
    assert_eq!(seen[tool_start]["name"], "echo", "{}", seen[tool_start]);
    assert_eq!(seen[tool_end]["outcome"], "ok", "{}", seen[tool_end]);
    watch.each_once_and_ended_last(&run);
}

/// The live finish and `run.tool_calls` honor the tool's error flag, not merely the
/// provider's completion. The live size is the saved text's byte length, including when Claude
/// Code itself shortens a long error. Session reads are the independent source of that text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.352 or later in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_tool_finishes_use_saved_errors_and_sizes() {
    let rig = Rig::start("real-claude-code-tool-error-events").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-tool-error-events");
    let mut watch = Watch::live(&rig, &binding).await;
    // The long error is over Claude Code's own limit of 11,024 UTF-16 units. The runner cuts it
    // to exactly that, so Claude Code saves it as it came and adds no note of its own.
    let cases = [
        ("short-error", "tool failed: é🙂".to_owned(), true),
        ("long-error", "x".repeat(50_000), true),
        ("success", "echo succeeded: é🙂".to_owned(), false),
    ];
    for (index, (label, reply, error)) in cases.into_iter().enumerate() {
        rig.provider.tool_replies.lock().unwrap().insert(
            ("prefrontal-core".into(), "echo".into()),
            json!({"content":[{"type":"text", "text":reply}], "isError":error}),
        );
        let mid = format!("msg_tool_outcome_{label}");
        let call = format!("toolu_tool_outcome_{label}");
        routed.answer([
            answer(&mid, "Calling echo.", Some(&call)),
            answer(&format!("{mid}_done"), "The tool answered.", None),
        ]);
        let mut send = json!({"prompt":"Call echo.", "send_id":label});
        if index == 0 {
            send["model"] = model();
            send["plan"] = plan();
        }
        let run = rig.start_run(&binding, send).await;
        watch.until_ended(&rig, &run).await;
        let status = rig
            .call(&binding, "run.status", json!({"run_id":run}))
            .await;
        assert_eq!(status["state"], "completed", "{label}: {status}");

        let history = rig
            .call(&binding, "run.tool_calls", json!({"run_id":run}))
            .await;
        let calls = history["calls"].as_array().unwrap();
        assert_eq!(calls.len(), 1, "{label}: {history}");
        assert_eq!(
            calls[0]["outcome"],
            if error { "failed" } else { "succeeded" },
            "{label}: {history}"
        );

        let read = entries(
            &rig.call(
                &binding,
                "session.read",
                json!({"from_ordinal":1, "limit":100}),
            )
            .await,
        );
        let stored = read
            .iter()
            .find_map(|entry| {
                entry["message"]["content"]
                    .as_array()?
                    .iter()
                    .find(|block| block["tool_use_id"] == call)
            })
            .unwrap_or_else(|| panic!("{label}: no saved tool result: {read:?}"));
        assert_eq!(stored["is_error"] == true, error, "{label}: {stored}");
        let saved = match &stored["content"] {
            Value::String(text) => text.clone(),
            Value::Array(parts) => parts
                .iter()
                .filter(|part| part["type"] == "text")
                .filter_map(|part| part["text"].as_str())
                .collect(),
            other => panic!("{label}: unexpected saved content: {other}"),
        };
        match label {
            "long-error" => {
                assert_eq!(saved.encode_utf16().count(), 11_024);
                assert!(saved.contains("[The runner cut this result:"), "{saved}");
                assert!(!saved.contains("characters truncated"), "{saved}");
            }
            _ => assert_eq!(saved, reply, "{label}: Claude Code changed a short result"),
        }

        let finishes: Vec<&Value> = watch
            .events()
            .iter()
            .filter(|event| event["type"] == "tool_finished" && event["tool_call_id"] == call)
            .collect();
        assert_eq!(finishes.len(), 1, "{label}: {finishes:?}");
        let finished = finishes[0];
        assert_eq!(
            finished["outcome"],
            if error { "error" } else { "ok" },
            "{label}: {finished}"
        );
        assert_eq!(
            finished["output_bytes"],
            json!(saved.len() as u64),
            "{label}: live finish disagrees with session.read: {finished} vs {stored}"
        );
    }
}

/// If Claude Code dies with a tool call in flight, the run cannot resume. It ends
/// `interrupted` once the rows the process wrote are stored: its end is published exactly
/// once, and last.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
#[cfg(unix)]
async fn real_claude_code_a_process_exit_ends_its_run_once_after_its_rows() {
    let rig = Rig::start("real-claude-code-live-exit").await;
    let binding = rig.binding("cc-live-exit");
    let ready = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] get ready", "send_id": "exit-0",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(ready["state"], "completed", "{ready}");
    let mut watch = Watch::live(&rig, &binding).await;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-echo]] start long", "send_id": "exit-1", "model": model()}),
        )
        .await;
    rig.wait_for_request("start long").await;
    rig.wait_started(&binding, "exit-1").await;
    rig.wait_for_echoes(1).await;
    rig.host.kill_process(&binding.session_ref().unwrap());
    let status = super::super::tests::settle(&rig.runner, &binding, &run, 120).await;
    gate.add_permits(1);
    assert_eq!(status["state"], "interrupted", "{status}");
    assert_eq!(status["reason"], "host_exited", "{status}");
    watch.until_ended(&rig, &run).await;
    // The prompt was stored before the run's end.
    let read = entries(
        &rig.call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await,
    );
    let prompt = read
        .iter()
        .find(|entry| entry["message"].to_string().contains("start long"))
        .and_then(|entry| entry["mid"].as_str())
        .unwrap_or_else(|| panic!("the prompt isn't stored: {read:?}"))
        .to_owned();
    assert!(
        watch.at("message_finished", Some(&prompt)) < watch.at("run_finished", None),
        "{:#?}",
        watch.seen
    );
    watch.each_once_and_ended_last(&run);
}

/// A user message from a module's send names that module (`message_senders`): its display
/// row, read by the `mid` its `message_started` names as soon as that arrives, and its raw
/// history entry carry the sender.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_senders_message_names_it_when_it_starts() {
    let rig = Rig::start("real-claude-code-live-senders").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-live-senders");
    let mut session_plan = plan();
    session_plan["senders"] = json!([{"module": "phone-sender", "idle_start": true}]);
    routed.answer([
        answer("msg_senders_owner", "Owner answered.", None),
        answer("msg_senders_phone", "Phone answered.", None),
    ]);
    let ready = rig
        .turn(
            &binding,
            json!({"prompt": "owner words", "send_id": "senders-0", "model": model(),
                "plan": session_plan}),
        )
        .await;
    assert_eq!(ready["state"], "completed", "{ready}");
    let mut watch = Watch::live(&rig, &binding).await;
    let phone = as_module(&binding, "phone-sender");
    let run = rig
        .start_run(
            &phone,
            json!({"prompt": "phone words", "send_id": "senders-1",
                "delivery": ["steer", "idle_start"]}),
        )
        .await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
    let mut checked = std::collections::BTreeSet::new();
    let mut named = None;
    while !watch.ended(&run) {
        let from = watch.seen.len();
        watch.take(&rig).await;
        let started: Vec<String> = watch.seen[from..]
            .iter()
            .filter(|event| event["type"] == "message_started")
            .filter_map(|event| event["mid"].as_str().map(str::to_owned))
            .collect();
        for mid in started {
            if !checked.insert(mid.clone()) {
                continue;
            }
            // Read at once, as a reader acting on the start does.
            let page = rig
                .call(
                    &binding,
                    "session.history",
                    json!({"from_mid": mid, "limit": 1, "form": "display"}),
                )
                .await;
            let entry = &entries(&page)[0];
            if entry["row"]["role"] == "user" && entry.to_string().contains("phone words") {
                assert_eq!(entry["row"]["sender"], "phone-sender", "{entry}");
                named = Some(mid);
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the run never ended: {:#?}",
            watch.seen
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let mid =
        named.unwrap_or_else(|| panic!("the phone's message never started: {:#?}", watch.seen));
    let raw = rig
        .call(
            &binding,
            "session.history",
            json!({"from_mid": mid, "limit": 1}),
        )
        .await;
    assert_eq!(entries(&raw)[0]["sender"], "phone-sender", "{raw}");
}

/// Kit case `message_senders_rows_name_their_sender`: a plan sender starts a run, then sends
/// again into it while its model step is held, so Claude Code carries the second send into
/// the running turn. Each of the two sends has a `message_started` whose display row, read
/// by that `mid`, is a user row holding the send's words as one person-written text part,
/// naming the sender and the send's `client_message_id`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_each_senders_send_starts_a_row_naming_it() {
    let rig = Rig::start("real-claude-code-live-two-sends").await;
    let binding = rig.binding("cc-live-two-sends");
    let mut session_plan = plan();
    session_plan["senders"] = json!([{"module": "phone-sender", "idle_start": true}]);
    let ready = rig
        .turn(
            &binding,
            json!({"prompt": "owner words", "send_id": "two-0", "model": model(),
                "plan": session_plan}),
        )
        .await;
    assert_eq!(ready["state"], "completed", "{ready}");
    let mut watch = Watch::live(&rig, &binding).await;
    let phone = as_module(&binding, "phone-sender");
    let start = "[[script:cc-steer]] phone starts";
    let join = "phone joins the turn";
    let run = rig
        .start_run(
            &phone,
            json!({"prompt": start, "send_id": "two-1", "client_message_id": "client-start",
                "delivery": ["steer", "idle_start"]}),
        )
        .await;
    rig.wait_for_request("phone starts").await;
    let joined = rig
        .call(
            &phone,
            "session.send",
            json!({"prompt": join, "send_id": "two-2", "client_message_id": "client-join",
                "delivery": "steer"}),
        )
        .await;
    // Claude Code takes a steer as a queued line; let it see the line before the held
    // step answers.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    rig.release("release-steer");
    watch.until_ended(&rig, &run).await;
    let frame_part = mid_turn::assert_wire(
        rig.requests().last().unwrap(),
        real_claude_version(),
        join,
        1,
    );
    let mut rows = Vec::new();
    for event in watch.events() {
        if event["type"] != "message_started" {
            continue;
        }
        let page = rig
            .call(
                &binding,
                "session.history",
                json!({"from_mid": event["mid"], "limit": 1, "form": "display"}),
            )
            .await;
        rows.push(entries(&page)[0].clone());
    }
    for (text, client) in [(start, "client-start"), (join, "client-join")] {
        let row = rows
            .iter()
            .find(|entry| {
                entry["row"]["parts"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|part| part["type"] == "text" && part["text"] == text)
            })
            .unwrap_or_else(|| {
                panic!("no started row holds {text:?} (joined: {joined}): {rows:#?}")
            });
        assert_eq!(row["row"]["role"], "user", "{row}");
        assert_eq!(row["row"]["sender"], "phone-sender", "{row}");
        assert_eq!(row["row"]["client_message_id"], client, "{row}");
    }
    // The steer joined the turn as Claude Code's own mid-turn message, which the model got
    // and the history keeps as it is; apps read it as the phone's message, its row holding
    // the words alone in row.text and the wrapper in two host-marked parts.
    let steered = rows
        .iter()
        .find(|entry| entry["row"]["text"] == join)
        .unwrap();
    let parts = steered["row"]["parts"].as_array().unwrap();
    assert_eq!(parts.len(), frame_part + 3, "{steered}");
    assert_eq!(
        parts[frame_part + 1],
        json!({"part":frame_part.to_string(), "type":"text", "text":join})
    );
    for part in [&parts[frame_part], &parts[frame_part + 2]] {
        assert_eq!(part["host"], true, "{steered}");
        assert_eq!(part["host_code"], "claude_code_mid_turn", "{steered}");
    }
    let mid = steered["mid"].clone();
    for media in ["inline", "descriptors"] {
        let read = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true,
                    "media": media}),
            )
            .await;
        let entry = entries(&read)
            .into_iter()
            .find(|entry| entry["mid"] == mid)
            .unwrap_or_else(|| panic!("no entry {mid}: {read}"));
        assert_eq!(entry["role"], "user", "{entry}");
        assert_eq!(entry["sender"], "phone-sender", "{entry}");
        assert_eq!(entry["send_id"], "two-2", "{entry}");
        assert_eq!(entry["client_message_id"], "client-join", "{entry}");
        assert_eq!(
            entry["host_frames"], steered["row"]["host_frames"],
            "{entry}"
        );
        assert_eq!(entry["host_frames"][0]["part"], frame_part, "{entry}");
        assert_eq!(
            entry["message"]["role"],
            if frame_part == 0 { "system" } else { "user" },
            "stored as sent: {entry}"
        );
        let stored = entry["message"].to_string();
        assert!(
            stored.contains("The user sent a new message while you were working:"),
            "{entry}"
        );
    }
    let raw = rig
        .call(
            &binding,
            "session.history",
            json!({"from_mid": mid, "limit": 1}),
        )
        .await;
    assert_eq!(entries(&raw)[0]["role"], "user", "{raw}");
    assert_eq!(entries(&raw)[0]["sender"], "phone-sender", "{raw}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
#[cfg(unix)]
async fn real_claude_code_resumes_a_cut_step_under_the_same_run() {
    resume_cut_step("claude-code-resume-cut", false, false).await;
}

/// The chat's first message has an effort setting of Claude Code's behind it, and Claude
/// Code merges its words to go on into the message before that setting.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
#[cfg(unix)]
async fn real_claude_code_resumes_a_cut_first_step_under_the_same_run() {
    resume_cut_step("claude-code-resume-first", false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
#[cfg(unix)]
async fn real_claude_code_resumes_a_cut_step_with_a_compaction_provider() {
    resume_cut_step("claude-code-resume-view", true, false).await;
}

#[cfg(unix)]
async fn resume_cut_step(name: &str, with_compaction: bool, first: bool) {
    let mut chosen = model();
    chosen["variant"] = json!("xhigh");
    let rig = Rig::start(name).await;
    rig.runner.set_resume_after_restart(true);
    let mut launch_plan = plan();
    if with_compaction {
        super::super::test_providers::attach_to_runner(
            &rig.runner,
            &rig.store,
            &Arc::new(super::super::test_providers::Mc::default()),
        );
        launch_plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    }
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding(name);
    if !first {
        routed.answer([answer("msg_resume_ready", "Ready.", None)]);
        let ready = rig
            .turn(
                &binding,
                json!({
                    "prompt": "get ready", "send_id": "ready", "model": chosen, "plan": launch_plan
                }),
            )
            .await;
        assert_eq!(ready["state"], "completed", "{ready}");
    }
    let asked = routed.upstream.received.lock().unwrap().len();
    let mut watch = Watch::live(&rig, &binding).await;
    *routed.upstream.pace.lock().unwrap() = Some(std::time::Duration::from_millis(300));
    let mut cut = answer_opening("msg_resume_partial", "Abandoned words.");
    cut.extend((0..60).map(|_| json!({"type":"ping"})));
    routed.answer([
        streamed(&cut),
        answer("msg_resume_whole", "The completed retry.", None),
    ]);
    let run = rig
        .start_run(
            &binding,
            json!({
                "prompt": "resume this Claude step", "send_id": "resume-step", "model": chosen,
                "plan": launch_plan
            }),
        )
        .await;
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            watch.take(&rig).await;
            if watch.seen.iter().any(|e| e["type"] == "text_delta") {
                break;
            }
        }
    })
    .await
    .expect("the cut attempt never streamed text");
    let print = |phase: &str, rows: &[Value]| {
        for row in rows {
            let projected = json!({"type": row["type"], "isMeta": row["isMeta"], "uuid": row["uuid"],
                "parentUuid": row["parentUuid"], "content": row["message"]["content"]});
            let clean = projected
                .to_string()
                .replace(rig.root.to_str().unwrap(), "<rig>");
            eprintln!("{phase}: {clean}");
        }
    };
    let before = super::session_rows(&rig, &binding);
    let anchor = before
        .iter()
        .rposition(|row| {
            row["type"] == "user"
                && row["message"]["content"]
                    .to_string()
                    .contains("resume this Claude step")
        })
        .unwrap();
    print("before cut", &before[anchor..]);
    let reference = binding.session_ref().unwrap();
    rig.host.kill_process(&reference);
    *routed.upstream.pace.lock().unwrap() = None;
    // Restoring Claude's journal can invalidate a subscription. Compare the provider's
    // attempts independently of the subscription that proved the first one was cut.
    let _ = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while routed.upstream.received.lock().unwrap().len() < asked + 2 {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await;
    let after = super::session_rows(&rig, &binding);
    let shared = before
        .iter()
        .zip(&after)
        .take_while(|(a, b)| a == b)
        .count();
    print("after cut", &after[shared..]);
    let requests: Vec<_> = routed.upstream.received.lock().unwrap()[asked..]
        .iter()
        .map(|got| String::from_utf8(got.body.clone()).unwrap())
        .collect();
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(requests.len(), 2, "{requests:?}; status: {status}");
    assert_eq!(requests[0], requests[1]);
    let sent: Value = serde_json::from_str(&requests[1]).unwrap();
    assert_eq!(sent["output_config"]["effort"], "xhigh", "{sent}");
    let status = super::super::tests::settle(&rig.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let endings: Vec<_> = rig
        .runner
        .event_log(&reference)
        .into_iter()
        .filter(|e| e["event"] == "run_ended" && e["run_id"] == run)
        .collect();
    assert_eq!(endings.len(), 1, "{endings:?}");
    let result = rig
        .call(&binding, "run.result", json!({"run_id": run}))
        .await;
    assert!(
        result.to_string().contains("The completed retry."),
        "the run's answer is its own: {result}"
    );
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    assert!(
        entries(&read)
            .iter()
            .all(|e| e["mid"] != "msg_resume_partial"
                && !e["message"]
                    .to_string()
                    .contains("Continue from where you left off.")),
        "{read}"
    );
    if matches!(
        super::real_claude_version(),
        "2.1.337"
            | "2.1.341"
            | "2.1.346"
            | "2.1.347"
            | "2.1.348"
            | "2.1.349"
            | "2.1.350"
            | "2.1.351"
            | "2.1.352"
            | "2.1.353"
            | "2.1.354"
            | "2.1.355"
            | "2.1.356"
            | "2.1.357"
            | "2.1.358"
    ) {
        use crate::claude_code::journal::{restart_continuation::CONTINUE, Journal};
        use crate::runner::store::harness_content::ContentLocator;
        let rows = super::session_rows(&rig, &binding);
        assert!(rows.iter().any(|row| {
            row["type"] == "user"
                && row["isMeta"] == true
                && row["message"]["content"][0]["text"] == CONTINUE
        }));
        let Some(ContentLocator::ClaudeCode { file, .. }) =
            rig.runner.session(&reference).unwrap().unwrap().content
        else {
            panic!("the resumed session has no Claude Code journal");
        };
        let mut reader = Journal::new(&file).recognizing_restart_continuations(true);
        reader.refresh().unwrap();
        let hash = rows
            .iter()
            .filter(|row| row["type"] == "api-request")
            .filter_map(|row| row["tail"].as_array())
            .flatten()
            .filter_map(Value::as_str)
            .find(|hash| reader.proves_restart_merge(hash))
            .expect("the reader did not prove a merge from a journaled request hash");
        let merged_blob = |row: &Value| row["type"] == "api-request-blob" && row["hash"] == hash;
        let blob_written = rows.iter().any(merged_blob);
        if blob_written {
            // Some turns store the merged blob. Check that the reader can still prove
            // the merge from the original message and its journaled hash alone.
            let copy = rig.root.join("resume-without-merged-blob.jsonl");
            let original = std::fs::read_to_string(file).unwrap();
            let lines = original
                .split_inclusive('\n')
                .filter(|line| !merged_blob(&serde_json::from_str(line).unwrap()))
                .collect::<String>();
            std::fs::write(&copy, lines).unwrap();
            let mut reader = Journal::new(&copy).recognizing_restart_continuations(true);
            reader.refresh().unwrap();
            assert!(reader.proves_restart_merge(hash), "no-blob hash {hash}");
        }
        eprintln!(
            "Claude Code resume-merge proof: aliased hash={hash}, native blob={blob_written}"
        );
    }
}

/// A response cut mid-stream by an overload error, after some of its words streamed, is
/// followed by another request, whose answer completes the turn. Whatever Claude Code
/// keeps of the cut response, a subscriber is left holding exactly the messages stored
/// since it attached: the cut answer's words either end in its stored message, when
/// Claude Code stored what it got, or are withdrawn by a display reset, and none stream
/// after that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_cut_and_retried_response_leaves_only_the_stored_answer() {
    let rig = Rig::start("real-claude-code-live-cut").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-live-cut");
    routed.answer([answer("msg_cut_ready", "Ready now.", None)]);
    let ready = rig
        .turn(
            &binding,
            json!({"prompt": "get ready", "send_id": "cut-0", "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(ready["state"], "completed", "{ready}");
    let earlier = entries(
        &rig.call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await,
    )
    .len();
    let mut watch = Watch::live(&rig, &binding).await;
    *routed.upstream.pace.lock().unwrap() = Some(PACE);
    let mut cut = answer_opening("msg_cut_partial", "Partial words.");
    cut.push(json!({"type": "error",
        "error": {"type": "overloaded_error", "message": "Overloaded"}}));
    routed.answer([
        streamed(&cut),
        answer("msg_cut_whole", "Whole answer.", None),
    ]);
    let asked = routed.upstream.received.lock().unwrap().len();
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "answer through a cut", "send_id": "cut-1", "model": model()}),
        )
        .await;
    watch.until_ended(&rig, &run).await;
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    let asked = routed.upstream.received.lock().unwrap().len() - asked;
    assert_eq!(status["state"], "completed", "{status}; {asked} requests");
    assert_eq!(asked, 2, "the cut response was followed by another request");
    let result = rig
        .call(&binding, "run.result", json!({"run_id": run}))
        .await;
    assert_eq!(result["final_message"]["mid"], "msg_cut_whole", "{result}");
    let read = entries(
        &rig.call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await,
    );
    // Everything stored since the subscriber attached: the run's messages, and whatever
    // Claude Code wrote around the cut.
    let stored: std::collections::BTreeSet<String> = read[earlier..]
        .iter()
        .filter_map(|entry| entry["mid"].as_str().map(str::to_owned))
        .collect();
    let seen = &watch.seen;
    // The subscriber holds exactly the messages stored since it attached.
    let held: std::collections::BTreeSet<String> = seen
        .iter()
        .filter(|event| event["type"] == "message_finished")
        .filter_map(|event| event["mid"].as_str().map(str::to_owned))
        .collect();
    let runs: Vec<(Value, Value)> = read
        .iter()
        .map(|entry| (entry["mid"].clone(), entry["run"]["run_id"].clone()))
        .collect();
    assert_eq!(held, stored, "entries by run: {runs:?}");
    assert!(stored.contains("msg_cut_whole"), "{read:?}");
    assert_eq!(watch.words("text_delta", "msg_cut_whole"), "Whole answer.");
    // The cut answer's words streamed, then either became its stored message or were
    // withdrawn, and none came after that.
    let words = watch.at("text_delta", Some("msg_cut_partial"));
    let kept = stored.contains("msg_cut_partial");
    let settled = if kept {
        watch.at("message_finished", Some("msg_cut_partial"))
    } else {
        watch.at("display_reset", None)
    };
    eprintln!("the cut response's message was stored by Claude Code: {kept}");
    for entry in &read[earlier..] {
        eprintln!(
            "stored after the cut: {} {} run {} {}",
            entry["mid"], entry["role"], entry["run"]["run_id"], entry["message"]
        );
    }
    assert!(words < settled, "{seen:#?}");
    assert!(
        seen[settled..]
            .iter()
            .all(|event| event["mid"] != "msg_cut_partial"
                || !matches!(
                    event["type"].as_str(),
                    Some("text_delta" | "reasoning_delta")
                )),
        "the cut answer's words went on: {seen:#?}"
    );
    watch.each_once_and_ended_last(&run);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_stopped_usage_keeps_reported_input_and_estimates_output() {
    let rig = Rig::start("real-claude-code-stopped-usage").await;
    let routed = rig.route_through_gateway().await;
    let publisher = crate::session_events::Publisher::open(
        rig.store.clone(),
        &crate::health::Health::default(),
    )
    .unwrap();
    rig.runner.set_step_publisher(publisher.clone());
    let payer =
        crate::payer::Payer::open_declaring(&rig.root, None, [crate::payer::CLAUDE_CODE].into())
            .unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    let binding = rig.binding("cc-stopped-usage");
    *routed.upstream.pace.lock().unwrap() = Some(PACE);
    let mut cut = answer_opening("msg_stopped_usage", "Interrupted response ready to count.");
    cut[0]["message"]["usage"] = json!({"input_tokens": 13, "output_tokens": 1, "cache_read_input_tokens": 19,
        "cache_creation_input_tokens": 7, "cache_creation": {
            "ephemeral_5m_input_tokens": 2, "ephemeral_1h_input_tokens": 5}});
    cut.push(json!({"type":"error", "error":{"type":"overloaded_error", "message":"Overloaded"}}));
    routed.answer([streamed(&cut), answer("msg_after_stop", "All done.", None)]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt":"Try the loopback model", "send_id":"stop-and-retry",
        "model":model(), "plan":plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let queued = step_notices(&publisher).await;
    let hints = step_hints(&queued);
    let stored = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 0, "limit": 30}),
        )
        .await;
    let hint = hints
        .iter()
        .find(|hint| hint.step_id == "msg_stopped_usage")
        .unwrap_or_else(|| {
            panic!("the cut provider reply had no stored step: hints={hints:?}, session={stored}")
        });
    assert_eq!(hint.input_tokens, Some(13));
    assert_eq!(
        (hint.cache_write_5m_tokens, hint.cache_write_1h_tokens),
        (Some(2), Some(5))
    );
    assert!(
        hint.estimated
            .as_ref()
            .is_some_and(|names| names.contains(&"output_tokens".to_owned())),
        "{hint:?}"
    );
    let row =
        crate::runner::stopped_usage_samples::payer_row(&payer, "msg_stopped_usage", "main").await;
    let usage: Value = serde_json::from_str(row["usage_json"].as_str().unwrap()).unwrap();
    assert_eq!(usage["usage"]["output_tokens"].as_u64(), hint.output_tokens);
    assert_eq!(usage["estimated"], json!(hint.estimated));
    assert_eq!(status["usage"]["steps"], 1, "{status}");
    assert_eq!(status["usage"]["stopped_steps"], 1, "{status}");
    println!(
        "STOPPED_USAGE_SAMPLE claude-code {}",
        json!({"step_finished":hint,
        "payer_row":row, "run_usage":status["usage"]})
    );
}

/// What the host's early storing of an answer rests on, measured on Claude Code 2.1.318 so
/// a version that changes it shows up here: Claude Code runs a call as soon as the model
/// has written it, then writes the answer's rows (about 100 ms later), and writes them
/// while the call still runs, long before it returns. Over four held calls, two streamed
/// as a model writes and two at once, the session file gets the row holding the call's
/// `tool_use` after the module's MCP server was asked to run the call, and before the call
/// was let return; the module holds the answer before then too. Each round's times, in ms
/// from the server being asked, are printed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_writes_an_answer_after_running_its_call_and_before_it_returns() {
    use std::time::{SystemTime, UNIX_EPOCH};
    let ms = |at: SystemTime| at.duration_since(UNIX_EPOCH).unwrap().as_millis() as i64;
    let rig = Rig::start("real-claude-code-answer-written").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-answer-written");
    routed.answer([answer("msg_written_ready", "Ready now.", None)]);
    let ready = rig
        .turn(
            &binding,
            json!({"prompt": "get ready", "send_id": "written-0", "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(ready["state"], "completed", "{ready}");
    let reference = binding.session_ref().unwrap();
    let file = super::media::session_file(&rig, &reference);
    for round in 1..=4 {
        let paced = round <= 2;
        *routed.upstream.pace.lock().unwrap() = paced.then_some(PACE);
        // A gate of its own each round: a permit given back stays in its semaphore.
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
        let message = format!("msg_written_{round}");
        let tool_use = format!("toolu_written_{round}");
        routed.answer([
            answer(&message, "Calling echo now.", Some(&tool_use)),
            answer(&format!("msg_written_done_{round}"), "Echo said hi.", None),
        ]);
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // When the file first held the row with the call's `tool_use`, read every 1 ms.
        let watcher = std::thread::spawn({
            let (file, done, tool_use) = (file.clone(), done.clone(), tool_use.clone());
            move || {
                while !done.load(std::sync::atomic::Ordering::SeqCst) {
                    let text = std::fs::read_to_string(&file).unwrap_or_default();
                    let now = SystemTime::now();
                    if text.lines().any(|line| {
                        line.contains("\"type\":\"assistant\"") && line.contains(&tool_use)
                    }) {
                        return Some(now);
                    }
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                None
            }
        });
        let run = rig
            .start_run(
                &binding,
                json!({"prompt": format!("call echo please, round {round}"),
                    "send_id": format!("written-{round}"), "model": model()}),
            )
            .await;
        rig.wait_for_echoes(round).await;
        let mut held = None;
        let release = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while std::time::Instant::now() < release {
            if held.is_none() && rig.runner.holds_message(&reference, &message).unwrap() {
                held = Some(SystemTime::now());
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let released = SystemTime::now();
        gate.add_permits(1);
        let status = super::super::tests::settle(&rig.runner, &binding, &run, 120).await;
        assert_eq!(status["state"], "completed", "{status}");
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        let written = watcher.join().unwrap();
        let dispatched = crate::claude_code::mcp::DISPATCH_TIMES
            .lock()
            .unwrap()
            .iter()
            .find(|(id, _)| *id == tool_use)
            .map(|(_, at)| *at)
            .expect("the server was asked to run the call");
        let after = |at: Option<SystemTime>| at.map(|at| ms(at) - ms(dispatched));
        eprintln!(
            "round {round} (streamed as a model writes: {paced}): the row with the call was written at {:?} ms, the module held the answer at {:?} ms, the call was let return at {} ms",
            after(written),
            after(held),
            ms(released) - ms(dispatched),
        );
        let written = written.expect("Claude Code never wrote the answer");
        assert!(
            dispatched <= written,
            "round {round}: Claude Code wrote the answer before it ran the call"
        );
        assert!(
            written < released,
            "round {round}: Claude Code wrote the answer only after its call returned"
        );
        assert!(
            held.is_some(),
            "round {round}: the module didn't hold the answer while its call ran"
        );
    }
}

/// A call's start reaches subscribers while the call runs, as on OpenCode 2: Claude Code
/// writes the answer that made the call while the call runs, and the module stores it
/// then, so the answer's `message_started` and the call's `tool_started` go out while the
/// provider still holds the call. The start carries the call's name and arguments, its key
/// and the schema pin the gate dispatched it under, and the time Claude Code recorded the
/// call at, as the stored call's display facts do. A subscription opened `live` while the
/// call runs is replayed the answer's start and the call's start, and one opened from the
/// start reads the call from the stored answer. Once the call returns, it finishes once,
/// with the key it started under. A second call, which returns at once, before Claude Code
/// has written its answer, still starts before it finishes: its finish waits for the
/// answer too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_running_calls_start_reaches_subscribers_while_it_runs() {
    let rig = Rig::start("real-claude-code-live-start").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-live-start");
    routed.answer([answer("msg_start_ready", "Ready now.", None)]);
    let ready = rig
        .turn(
            &binding,
            json!({"prompt": "get ready", "send_id": "start-0", "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(ready["state"], "completed", "{ready}");
    let reference = binding.session_ref().unwrap();
    let mut watch = Watch::live(&rig, &binding).await;
    *routed.upstream.pace.lock().unwrap() = Some(PACE);
    // The call runs until the test lets it return.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    routed.answer([
        answer(
            "msg_start_held",
            "Calling echo now.",
            Some("toolu_start_held"),
        ),
        answer("msg_start_done", "Echo said hi.", None),
    ]);
    let echoes = rig.echo_keys().len();
    let before_dispatch = crate::now().0;
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "call echo and wait", "send_id": "start-1", "model": model()}),
        )
        .await;
    rig.wait_for_echoes(echoes + 1).await;
    let running_at = crate::now().0;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while !watch
        .events()
        .iter()
        .any(|event| event["type"] == "tool_started")
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no call start reached the subscriber while the call ran: {:#?}",
            watch.events()
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        watch.take(&rig).await;
    }
    let key = "msg_start_held/toolu_start_held";
    let live_start = watch.events()[watch.at("tool_started", Some("msg_start_held"))].clone();
    assert!(
        !watch
            .events()
            .iter()
            .any(|event| event["type"] == "tool_finished"),
        "the call finished while it ran: {:#?}",
        watch.events()
    );
    assert!(
        watch.at("message_started", Some("msg_start_held"))
            < watch.at("tool_started", Some("msg_start_held")),
        "{:#?}",
        watch.events()
    );
    let pin = rig
        .runner
        .tool_call_record(&reference, key)
        .unwrap()
        .map(|record| record.schema_pin)
        .expect("the gate recorded the call");
    assert_eq!(
        live_start["tool_call_id"], "toolu_start_held",
        "{live_start}"
    );
    assert_eq!(live_start["call_key"], key, "{live_start}");
    assert_eq!(live_start["schema_pin"], pin, "{live_start}");
    assert_eq!(live_start["name"], "echo", "{live_start}");
    assert_eq!(live_start["arguments"], r#"{"text":"hi"}"#, "{live_start}");
    let started_at = live_start["started_at"]
        .as_u64()
        .expect("recorded Claude Code dispatch time");
    assert!(
        (before_dispatch..=running_at).contains(&started_at),
        "{live_start}"
    );

    // Opened while the call runs: `live` is replayed the step's controls, the answer's
    // start first, then the step as it stands; `start` reads the call from the stored
    // answer.
    let mut attached = Watch::live(&rig, &binding).await;
    attached.take(&rig).await;
    let replayed: Vec<&str> = attached
        .events()
        .iter()
        .filter_map(|event| event["type"].as_str())
        .collect();
    assert_eq!(
        replayed.first().copied(),
        Some("message_started"),
        "{:#?}",
        attached.events()
    );
    assert_eq!(
        attached.events()[attached.at("tool_started", Some("msg_start_held"))],
        live_start,
        "{:#?}",
        attached.events()
    );
    assert!(
        attached.at("tool_started", None) < attached.at("display_reset", None),
        "{:#?}",
        attached.events()
    );
    let mut from_start = Watch {
        subscription: rig
            .runner
            .subscribe(&binding, &json!({"from": "start"}))
            .await
            .unwrap(),
        seen: Vec::new(),
    };
    for _ in 0..20 {
        from_start.take(&rig).await;
    }
    assert_eq!(
        from_start.events()[from_start.at("tool_started", Some("msg_start_held"))],
        live_start,
        "{:#?}",
        from_start.events()
    );
    assert!(
        !from_start
            .events()
            .iter()
            .any(|event| event["type"] == "display_gap"),
        "{:#?}",
        from_start.events()
    );

    // The call returns: it finishes once, under the key it started with, and the stored
    // answer's display facts carry the same call.
    let before_answer = crate::now().0;
    gate.add_permits(1);
    *rig.provider.tool_gate.lock().unwrap() = None;
    for watch in [&mut watch, &mut attached, &mut from_start] {
        watch.until_ended(&rig, &run).await;
        let of_call = |kind: &str| {
            watch
                .events()
                .iter()
                .filter(|event| {
                    event["type"] == kind && event["tool_call_id"] == "toolu_start_held"
                })
                .count()
        };
        assert_eq!(of_call("tool_started"), 1, "{:#?}", watch.events());
        assert_eq!(of_call("tool_finished"), 1, "{:#?}", watch.events());
        let finished = &watch.events()[watch.at("tool_finished", Some("msg_start_held"))];
        assert_eq!(finished["call_key"], key, "{finished}");
        assert_eq!(finished["mid"], "msg_start_held", "{finished}");
        assert_eq!(finished["outcome"], "ok", "{finished}");
        let finished_at = finished["finished_at"]
            .as_u64()
            .expect("recorded Claude Code answer time");
        assert!(
            (before_answer..=crate::now().0).contains(&finished_at),
            "{finished}"
        );
        watch.each_once_and_ended_last(&run);
    }
    let live_finish = &watch.events()[watch.at("tool_finished", Some("msg_start_held"))];
    crate::runner::subscribe::print_call_times_sample("claude-code", &live_start, live_finish);
    let read = entries(
        &rig.call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
        )
        .await,
    );
    let stored = read
        .iter()
        .find(|entry| entry["mid"] == "msg_start_held")
        .and_then(|entry| entry["tool_times"].as_array()?.first().cloned())
        .unwrap_or_else(|| panic!("the answer's call has no display facts: {read:?}"));
    assert_eq!(
        stored["tool_call_id"], live_start["tool_call_id"],
        "{stored}"
    );
    assert_eq!(stored["call_key"], live_start["call_key"], "{stored}");
    assert_eq!(stored["schema_pin"], live_start["schema_pin"], "{stored}");
    assert_eq!(stored["started_at"], live_start["started_at"], "{stored}");
    assert_eq!(
        stored["finished_at"], live_finish["finished_at"],
        "{stored}"
    );
    let block = read
        .iter()
        .find(|entry| entry["mid"] == "msg_start_held")
        .and_then(|entry| {
            entry["message"]["content"]
                .as_array()?
                .iter()
                .find(|block| block["type"] == "tool_use")
                .cloned()
        })
        .unwrap_or_else(|| panic!("the stored answer holds no call: {read:?}"));
    assert_eq!(
        serde_json::to_string(&block["input"]).unwrap(),
        live_start["arguments"],
        "{block}"
    );

    // A call that returns at once, before its answer is written: it starts, then
    // finishes, each once.
    let mut fast = Watch::live(&rig, &binding).await;
    routed.answer([
        answer(
            "msg_start_fast",
            "Calling echo again.",
            Some("toolu_start_fast"),
        ),
        answer("msg_start_fast_done", "Echo said hi again.", None),
    ]);
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "call echo quickly", "send_id": "start-2", "model": model()}),
        )
        .await;
    fast.until_ended(&rig, &run).await;
    let of_call = |kind: &str| {
        fast.events()
            .iter()
            .filter(|event| event["type"] == kind && event["tool_call_id"] == "toolu_start_fast")
            .count()
    };
    assert_eq!(of_call("tool_started"), 1, "{:#?}", fast.events());
    assert_eq!(of_call("tool_finished"), 1, "{:#?}", fast.events());
    assert!(
        fast.at("message_started", Some("msg_start_fast"))
            < fast.at("tool_started", Some("msg_start_fast"))
            && fast.at("tool_started", Some("msg_start_fast"))
                < fast.at("tool_finished", Some("msg_start_fast")),
        "{:#?}",
        fast.events()
    );
    fast.each_once_and_ended_last(&run);
}
