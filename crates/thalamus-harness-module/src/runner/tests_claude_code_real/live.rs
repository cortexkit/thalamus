//! Real Claude Code 2.1.318 tests of a session's live events on `session.subscribe`, its
//! model requests going through the module's gateway, which passes each answer's words on
//! as they stream: a turn as a subscriber follows it, a run whose Claude Code process
//! dies, the sender of a module's send, and a response cut and retried.
use super::*;

/// How long apart a paced stand-in answer's events stream.
const PACE: std::time::Duration = std::time::Duration::from_millis(40);

/// An event-stream reply of `events`, as Anthropic streams a response.
fn streamed(events: &[Value]) -> crate::claude_code::gateway::tests::Reply {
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
fn answer(
    message: &str,
    text: &str,
    call: Option<&str>,
) -> crate::claude_code::gateway::tests::Reply {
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
    streamed(&events)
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
/// call stored with the call's start (its key and the schema pin the gate dispatched it
/// under) inside it; the call's end, with its key, pin and outcome, before the message
/// holding its result; and the run's end last. Nothing is told twice, and the words that
/// streamed are the stored answer's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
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
    let order = [
        watch.at("message_started", Some("msg_live_call")),
        watch.at("tool_started", Some("msg_live_call")),
        watch.at("message_finished", Some("msg_live_call")),
        watch.at("tool_finished", Some("msg_live_call")),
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
    for at in [order[1], order[3]] {
        let event = &seen[at];
        assert_eq!(event["tool_call_id"], "toolu_live", "{event}");
        assert_eq!(event["call_key"], "msg_live_call/toolu_live", "{event}");
        assert_eq!(event["schema_pin"], pin, "{event}");
    }
    assert_eq!(seen[order[1]]["name"], "echo", "{}", seen[order[1]]);
    assert_eq!(seen[order[3]]["outcome"], "ok", "{}", seen[order[3]]);
    watch.each_once_and_ended_last(&run);
}

/// A run whose Claude Code process dies mid-turn ends `interrupted` once the rows that
/// process wrote are stored, after the exit's settle window: its end is published exactly
/// once, and last.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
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
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-hold]] start long", "send_id": "exit-1", "model": model()}),
        )
        .await;
    rig.wait_for_request("start long").await;
    rig.wait_started(&binding, "exit-1").await;
    let killed = std::time::Instant::now();
    rig.host.kill_process(&binding.session_ref().unwrap());
    let status = super::super::tests::settle(&rig.runner, &binding, &run, 120).await;
    rig.release("release-hold");
    assert_eq!(status["state"], "interrupted", "{status}");
    assert!(
        killed.elapsed() >= std::time::Duration::from_secs(4),
        "the run ended inside the exit's settle window"
    );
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
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_senders_message_names_it_when_it_starts() {
    let rig = Rig::start("real-claude-code-live-senders").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-live-senders");
    let mut session_plan = plan();
    session_plan["senders"] = json!([{"module": "occipital", "idle_start": true}]);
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
    let phone = as_module(&binding, "occipital");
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
                assert_eq!(entry["row"]["sender"], "occipital", "{entry}");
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
    assert_eq!(entries(&raw)[0]["sender"], "occipital", "{raw}");
}

/// A response cut mid-stream by an overload error, after some of its words streamed, is
/// followed by another request, whose answer completes the turn. Whatever Claude Code
/// keeps of the cut response, a subscriber is left holding exactly the messages stored
/// since it attached: the cut answer's words either end in its stored message, when
/// Claude Code stored what it got, or are withdrawn by a display reset, and none stream
/// after that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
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
