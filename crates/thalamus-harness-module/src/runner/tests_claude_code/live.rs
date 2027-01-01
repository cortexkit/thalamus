//! A Claude Code session's live events on `session.subscribe`, through the module's
//! host with the test playing Claude Code: its stdout events, its session file and the
//! frames the gateway sees its responses stream.
use super::*;
use crate::claude_code::gateway::{GatewaySessions, LiveFrame};
use crate::claude_code::host::PLAYED_PROCESSES;
use serde_json::json;

/// A rig whose session's Claude Code process the test plays, named `name`.
pub(super) async fn played(name: &str) -> Rig {
    let rig = Rig::named("", Some(name)).await;
    PLAYED_PROCESSES.lock().unwrap().insert(rig.reference());
    rig
}

impl Rig {
    /// The played process wrote `line` to its stdout.
    pub(super) fn stdout(&self, line: Value) {
        self.host.played_stdout(&self.key, &line.to_string());
    }

    /// The gateway saw `frame` of one of the session's responses stream.
    fn streamed(&self, frame: LiveFrame) {
        GatewaySessions::live(self.host.as_ref(), &self.reference(), frame);
    }

    /// Send `prompt` as `send_id`, and answer the stdin `uuid` its delivery went under. A
    /// send that first starts the session's host again is refused `transient` once, as a
    /// caller is told to send again.
    pub(super) async fn send(&self, prompt: &str, send_id: &str) -> String {
        let body = serde_json::to_vec(&json!({"method": "session.send",
            "params": {"prompt": prompt, "send_id": send_id}}))
        .unwrap();
        let mut tries = 0;
        let sent = loop {
            match self.runner.dispatch(&self.binding, &body).await {
                Ok(sent) => break sent,
                Err(refusal) if refusal.code == "transient" && tries < 5 => tries += 1,
                Err(refusal) => panic!("session.send: {refusal:?}"),
            }
        };
        self.handover_finished().await;
        let receipts = self
            ._f
            .ledger
            .lock()
            .unwrap()
            .session_receipts(&self.handle)
            .unwrap();
        let receipt = receipts
            .iter()
            .find(|receipt| receipt.request.text == prompt)
            .unwrap_or_else(|| panic!("the send wasn't delivered: {sent}"));
        crate::claude_code::host::delivery_uuid(&receipt.request.delivery_id)
    }

    /// The played process took the prompt delivered under `uuid` and started a turn with
    /// it, and wrote its row and the journal line of the model request carrying it,
    /// request `id`.
    pub(super) fn took(&self, uuid: &str, prompt: &Value, id: &str) {
        self.stdout(json!({"type": "system", "subtype": "init"}));
        self.stdout(json!({"type": "command_lifecycle", "state": "started", "command_uuid": uuid}));
        self.append(&[
            json!({"type": "user", "uuid": uuid, "message": prompt}).to_string(),
            request(id, None, 0, &[prompt]),
        ]);
    }
}

/// The typed event of each frame a subscription has sent so far, after `seen`.
pub(super) async fn follow(rig: &Rig, subscription: &mut Subscription, seen: &mut Vec<Value>) {
    for frame in rig.runner.poll_later(subscription).await.unwrap() {
        seen.push(frame["event"].clone());
    }
}

/// Follow `subscription` until `done` holds for what it has sent.
pub(super) async fn until(
    rig: &Rig,
    subscription: &mut Subscription,
    seen: &mut Vec<Value>,
    what: &str,
    done: impl Fn(&[Value]) -> bool,
) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        follow(rig, subscription, seen).await;
        if done(seen) {
            return;
        }
        assert!(tokio::time::Instant::now() < deadline, "{what}: {seen:#?}");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

fn has(kind: &'static str, mid: &'static str) -> impl Fn(&[Value]) -> bool {
    move |seen| {
        seen.iter()
            .any(|event| event["type"] == kind && event["mid"] == mid)
    }
}

/// Where the first event of `kind` for message `mid` (any message for `None`) is, by
/// `tool_call_id` too when given.
pub(super) fn at(seen: &[Value], kind: &str, mid: Option<&str>, call: Option<&str>) -> usize {
    seen.iter()
        .position(|event| {
            event["type"] == kind
                && mid.is_none_or(|mid| event["mid"] == mid)
                && call.is_none_or(|call| event["tool_call_id"] == call)
        })
        .unwrap_or_else(|| panic!("no {kind} for {mid:?}/{call:?}: {seen:#?}"))
}

/// The positions of every event of `kind` for message `mid`.
fn all(seen: &[Value], kind: &str, mid: &str) -> Vec<usize> {
    seen.iter()
        .enumerate()
        .filter(|(_, event)| event["type"] == kind && event["mid"] == mid)
        .map(|(at, _)| at)
        .collect()
}

/// A turn whose parts reach the module in the most awkward order still reaches a
/// subscriber in the order the turn happened, each event once. The gate starts and
/// finishes the call before the host reads the answer that made it from the session
/// file; Claude Code reports the turn's end (`result`) before it writes the turn's last
/// answer; the host reads that answer from the file while its response is still
/// streaming; and the response's last words, its end and the turn's `result` all come
/// twice.
///
/// The subscriber sees the run start, then each answer's words under its provider
/// message id before that message is stored; the answer that made the call stored with
/// the call's start inside it, the call's end (its key and pin, and the outcome its
/// record gives) before the message holding its result; and the run's end last, once,
/// after the turn's last message. Words that come after their message was stored are
/// dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_turn_reaches_a_subscriber_in_order_whatever_order_its_parts_come_in() {
    use store::tool_call_records::{CallState, ToolCallRecord};
    let rig = played("cc-live-order").await;
    let reference = rig.reference();
    let mut subscription = rig
        .runner
        .subscribe(&rig.binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let mut seen = Vec::new();
    let prompt = says("user", "order please");
    let uuid = rig.send("order please", "order-1").await;
    rig.took(&uuid, &prompt, "order-1");
    // The first response streams: its run starts ahead of its words.
    rig.streamed(LiveFrame::Started {
        message: "msg_order_call".into(),
    });
    for text in ["Calling ", "echo."] {
        rig.streamed(LiveFrame::Delta {
            message: "msg_order_call".into(),
            index: 0,
            reasoning: false,
            text: text.into(),
        });
    }
    until(
        &rig,
        &mut subscription,
        &mut seen,
        "the first answer's words",
        has("text_delta", "msg_order_call"),
    )
    .await;
    // The gate ran the call to its end before the host read the answer from the file.
    let key = "msg_order_call/toolu_order";
    let record = ToolCallRecord {
        tool_route: None,
        call_key: key.into(),
        tool_call_id: "toolu_order".into(),
        incarnation: "this".into(),
        provider: "prefrontal-core".into(),
        tool: "echo".into(),
        schema_pin: "pin-order".into(),
        args_digest: "digest".into(),
        args: None,
        execution_mode: None,
        scope: "{}".into(),
        deadline_at: 1,
        state: CallState::Dispatched,
        outcome: None,
        provider_key: key.into(),
        dispatches: 1,
        withdrawal: None,
        pre_tool: None,
    };
    rig.runner
        .store
        .write(&reference, |tx| {
            assert!(tx.record_tool_call(&record, 1_767_225_500_000)?);
            tx.record_timed_call_dispatch(key, "prefrontal-core", "pin-order", 1_767_225_500_010)?;
            assert!(tx.settle_tool_call(
                key,
                "this",
                1,
                &json!({"outcome": "completed", "result": "echo: hi"}),
                1_767_225_500_020
            )?);
            Ok(())
        })
        .unwrap();
    rig.streamed(LiveFrame::Ended {
        message: "msg_order_call".into(),
        complete: true,
    });
    let call = json!({"type":"tool_use","id":"toolu_order","name":"echo","input":{"text":"hi"}});
    let answer =
        json!({"role":"assistant","content":[{"type":"text","text":"Calling echo."},call]});
    let result = json!({"role":"user","content":[
        {"type":"tool_result","tool_use_id":"toolu_order","content":"echo: hi"}]});
    let result_mid = crate::claude_code::journal::message_hash(&result);
    rig.append(&[
        facts_row(
            "msg_order_call",
            json!([{"type":"text","text":"Calling echo."}]),
            1,
            "tool_use",
            10,
            2,
        ),
        facts_row("msg_order_call", json!([call]), 2, "tool_use", 10, 2),
        json!({"type":"user","timestamp":"2026-01-01T00:00:03.000Z","message":result}).to_string(),
        request("order-2", Some("order-1"), 1, &[&answer, &result]),
    ]);
    // The second response streams: the step before it is stored ahead of its words.
    rig.streamed(LiveFrame::Started {
        message: "msg_order_final".into(),
    });
    rig.streamed(LiveFrame::Delta {
        message: "msg_order_final".into(),
        index: 0,
        reasoning: false,
        text: "Echo said hi.".into(),
    });
    until(
        &rig,
        &mut subscription,
        &mut seen,
        "the last answer's words",
        has("text_delta", "msg_order_final"),
    )
    .await;
    // Claude Code reports the turn's end before it writes the turn's last answer: the
    // run doesn't end yet.
    let ended = json!({"type": "result", "subtype": "success", "is_error": false});
    rig.stdout(ended.clone());
    tokio::time::sleep(std::time::Duration::from_millis(800)).await;
    rig.catch_up().await;
    follow(&rig, &mut subscription, &mut seen).await;
    assert!(
        !seen.iter().any(|event| event["type"] == "run_finished"),
        "the run ended ahead of its last answer: {seen:#?}"
    );
    // The host reads the answer from the session file while its response still streams.
    let mut last: Value = serde_json::from_str(&facts_row(
        "msg_order_final",
        json!([{"type":"text","text":"Echo said hi."}]),
        4,
        "end_turn",
        20,
        4,
    ))
    .unwrap();
    last["requestRef"] = json!("order-2");
    rig.append(&[last.to_string()]);
    rig.catch_up().await;
    until(
        &rig,
        &mut subscription,
        &mut seen,
        "the run's end",
        |seen| seen.iter().any(|event| event["type"] == "run_finished"),
    )
    .await;
    // The rest of the stream comes late, and its end, the turn's `result` and the
    // prompt's progress come twice.
    for _ in 0..2 {
        rig.streamed(LiveFrame::Started {
            message: "msg_order_final".into(),
        });
        rig.streamed(LiveFrame::Delta {
            message: "msg_order_final".into(),
            index: 0,
            reasoning: false,
            text: " Late.".into(),
        });
        rig.streamed(LiveFrame::Ended {
            message: "msg_order_final".into(),
            complete: true,
        });
        rig.stdout(ended.clone());
        rig.stdout(
            json!({"type": "command_lifecycle", "state": "completed", "command_uuid": uuid}),
        );
    }
    tokio::time::sleep(std::time::Duration::from_millis(800)).await;
    rig.catch_up().await;
    follow(&rig, &mut subscription, &mut seen).await;

    let started = at(&seen, "run_started", None, None);
    let run = seen[started]["run_id"].clone();
    // The run's start comes before every word and message of its turn.
    assert!(
        started < at(&seen, "text_delta", Some("msg_order_call"), None),
        "{seen:#?}"
    );
    // Each answer's words go out before it is stored.
    for mid in ["msg_order_call", "msg_order_final"] {
        let words = all(&seen, "text_delta", mid);
        assert!(
            words
                .iter()
                .all(|word| *word < at(&seen, "message_started", Some(mid), None)),
            "{mid}: {seen:#?}"
        );
    }
    // The answer is stored with its call's start inside it; the call ends before the
    // message holding its result, which comes before the next answer's words.
    let order = [
        at(&seen, "message_started", Some("msg_order_call"), None),
        at(
            &seen,
            "tool_started",
            Some("msg_order_call"),
            Some("toolu_order"),
        ),
        at(&seen, "message_finished", Some("msg_order_call"), None),
        at(
            &seen,
            "tool_finished",
            Some("msg_order_call"),
            Some("toolu_order"),
        ),
        at(&seen, "message_started", Some(&result_mid), None),
        at(&seen, "message_finished", Some(&result_mid), None),
        at(&seen, "text_delta", Some("msg_order_final"), None),
        at(&seen, "message_started", Some("msg_order_final"), None),
        at(&seen, "message_finished", Some("msg_order_final"), None),
        at(&seen, "run_finished", None, None),
    ];
    assert!(
        order.windows(2).all(|pair| pair[0] < pair[1]),
        "{order:?}: {seen:#?}"
    );
    let tool_started = &seen[order[1]];
    assert_eq!(tool_started["call_key"], key, "{tool_started}");
    assert_eq!(tool_started["schema_pin"], "pin-order", "{tool_started}");
    assert_eq!(tool_started["name"], "echo", "{tool_started}");
    assert_eq!(
        tool_started["arguments"], r#"{"text":"hi"}"#,
        "{tool_started}"
    );
    assert_eq!(
        tool_started["started_at"], 1_767_225_500_010u64,
        "{tool_started}"
    );
    let tool_finished = &seen[order[3]];
    assert_eq!(tool_finished["call_key"], key, "{tool_finished}");
    assert_eq!(tool_finished["schema_pin"], "pin-order", "{tool_finished}");
    assert_eq!(tool_finished["outcome"], "ok", "{tool_finished}");
    assert_eq!(
        tool_finished["finished_at"], 1_767_225_500_020u64,
        "{tool_finished}"
    );
    assert_eq!(seen[order[9]]["run_id"], run);
    assert_eq!(seen[order[9]]["reason"], "completed");
    // The run's end is the last control, and nothing is told twice; the late words
    // never went out. (The runner's own untyped records, a send's delivery say, carry no
    // typed event.)
    let typed = |event: &&Value| {
        event["type"].is_string()
            && !matches!(
                event["type"].as_str(),
                Some("text_delta" | "reasoning_delta" | "display_reset")
            )
    };
    let controls: Vec<&Value> = seen.iter().filter(typed).collect();
    assert_eq!(
        controls.last().unwrap()["type"],
        "run_finished",
        "{seen:#?}"
    );
    let prompt_mid = crate::claude_code::journal::message_hash(&prompt);
    assert!(
        at(&seen, "message_started", Some(&prompt_mid), None)
            < at(&seen, "message_finished", Some(&prompt_mid), None)
    );
    let mut told = std::collections::BTreeSet::new();
    for event in &controls {
        assert!(
            told.insert((
                event["type"].to_string(),
                event["mid"].to_string(),
                event["tool_call_id"].to_string(),
                event["run_id"].to_string(),
            )),
            "told twice: {event}: {seen:#?}"
        );
    }
    assert!(
        !seen
            .iter()
            .any(|event| event["delta"].as_str().is_some_and(|d| d.contains("Late"))),
        "{seen:#?}"
    );
    // A subscriber attaching from the start later gets the same controls in the same
    // order.
    let mut replay = rig
        .runner
        .subscribe(&rig.binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let mut replayed = Vec::new();
    follow(&rig, &mut replay, &mut replayed).await;
    let replayed: Vec<&Value> = replayed.iter().filter(typed).collect();
    let types = |events: &[&Value]| -> Vec<(Value, Value)> {
        events
            .iter()
            .map(|event| (event["type"].clone(), event["mid"].clone()))
            .collect()
    };
    assert_eq!(types(&replayed), types(&controls));
}

/// A response cut before its end (Claude Code then sends its request again) is never
/// stored: once its words went out, a display reset withdraws them, and the retried
/// response's words follow. No message or call event names the cut response, so a
/// subscriber is left holding only the stored answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_response_leaves_a_subscriber_only_the_stored_answer() {
    let rig = played("cc-live-cut").await;
    let mut subscription = rig
        .runner
        .subscribe(&rig.binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let mut seen = Vec::new();
    let prompt = says("user", "cut please");
    let uuid = rig.send("cut please", "cut-1").await;
    rig.took(&uuid, &prompt, "cut-1");
    for (message, text, complete) in [
        ("msg_cut", "Half an an", false),
        ("msg_whole", "Whole answer.", true),
    ] {
        rig.streamed(LiveFrame::Started {
            message: message.into(),
        });
        rig.streamed(LiveFrame::Delta {
            message: message.into(),
            index: 0,
            reasoning: false,
            text: text.into(),
        });
        rig.streamed(LiveFrame::Ended {
            message: message.into(),
            complete,
        });
    }
    until(
        &rig,
        &mut subscription,
        &mut seen,
        "the retried answer's words",
        has("text_delta", "msg_whole"),
    )
    .await;
    rig.stdout(json!({"type": "result", "subtype": "success", "is_error": false}));
    let mut answer: Value = serde_json::from_str(&facts_row(
        "msg_whole",
        json!([{"type":"text","text":"Whole answer."}]),
        1,
        "end_turn",
        10,
        2,
    ))
    .unwrap();
    answer["requestRef"] = json!("cut-1");
    rig.append(&[answer.to_string()]);
    rig.catch_up().await;
    until(
        &rig,
        &mut subscription,
        &mut seen,
        "the run's end",
        |seen| seen.iter().any(|event| event["type"] == "run_finished"),
    )
    .await;
    let reset = at(&seen, "display_reset", None, None);
    assert!(
        at(&seen, "text_delta", Some("msg_cut"), None) < reset,
        "{seen:#?}"
    );
    assert!(
        reset < at(&seen, "text_delta", Some("msg_whole"), None),
        "{seen:#?}"
    );
    assert!(
        seen.iter()
            .filter(|event| event["type"] != "text_delta")
            .all(|event| event["mid"] != "msg_cut"),
        "{seen:#?}"
    );
    assert!(
        at(&seen, "text_delta", Some("msg_whole"), None)
            < at(&seen, "message_started", Some("msg_whole"), None)
    );
    assert!(
        at(&seen, "message_finished", Some("msg_whole"), None)
            < at(&seen, "run_finished", None, None)
    );
    let read = rig
        .call("session.read", json!({"from_ordinal": 1, "limit": 50}))
        .await;
    assert!(!mids(&read).contains(&"msg_cut".to_owned()), "{read}");
}

/// A run whose Claude Code process exits mid-turn ends once its rows are stored, after
/// the exit's settle window: its answer, stored before the run's end, and the call the
/// answer made, which never got a result, finished with the run. The run's end is told
/// once, and last.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_its_process_exit_ended_ends_once_after_its_rows() {
    let rig = played("cc-live-exit").await;
    let mut subscription = rig
        .runner
        .subscribe(&rig.binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let mut seen = Vec::new();
    let prompt = says("user", "exit please");
    let uuid = rig.send("exit please", "exit-1").await;
    rig.took(&uuid, &prompt, "exit-1");
    rig.streamed(LiveFrame::Started {
        message: "msg_exit".into(),
    });
    until(
        &rig,
        &mut subscription,
        &mut seen,
        "the run's start",
        |seen| seen.iter().any(|event| event["type"] == "run_started"),
    )
    .await;
    let call = json!({"type":"tool_use","id":"toolu_exit","name":"echo","input":{"text":"hi"}});
    let mut answer: Value =
        serde_json::from_str(&facts_row("msg_exit", json!([call]), 1, "tool_use", 10, 2)).unwrap();
    answer["requestRef"] = json!("exit-1");
    rig.append(&[answer.to_string()]);
    let exited = std::time::Instant::now();
    rig.host.played_exit(&rig.key);
    until(
        &rig,
        &mut subscription,
        &mut seen,
        "the answer stored",
        has("message_finished", "msg_exit"),
    )
    .await;
    until(
        &rig,
        &mut subscription,
        &mut seen,
        "the run's end",
        |seen| seen.iter().any(|event| event["type"] == "run_finished"),
    )
    .await;
    assert!(
        exited.elapsed() >= std::time::Duration::from_secs(4),
        "the run ended inside the exit's settle window"
    );
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    rig.catch_up().await;
    follow(&rig, &mut subscription, &mut seen).await;
    let ends: Vec<&Value> = seen
        .iter()
        .filter(|event| event["type"] == "run_finished")
        .collect();
    assert_eq!(ends.len(), 1, "{seen:#?}");
    let status = rig
        .call("run.status", json!({"run_id": ends[0]["run_id"]}))
        .await;
    assert_eq!(status["state"], "interrupted", "{status}");
    let finished = at(&seen, "tool_finished", Some("msg_exit"), Some("toolu_exit"));
    assert_eq!(seen[finished]["outcome"], "interrupted");
    assert_eq!(seen[finished]["call_key"], "msg_exit/toolu_exit");
    let last = seen
        .iter()
        .rposition(|event| event["type"].is_string() && event["type"] != "display_reset")
        .unwrap();
    assert_eq!(seen[last]["type"], "run_finished", "{seen:#?}");
    assert!(at(&seen, "message_finished", Some("msg_exit"), None) < finished);
}

#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn a_failed_transcript_lookup_leaves_the_original_run_waiting_but_absence_ends_it() {
    use crate::runner::{RestartOfferGate, RESTART_OFFER_GATES};
    use std::{fs, os::unix::fs::symlink};

    for (name, transient) in [
        ("cc-restart-unreadable", true),
        ("cc-restart-missing", false),
    ] {
        let rig = played(name).await;
        let reference = rig.reference();
        let id = rig.send("let this run resume", "resume-file").await;
        rig.took(&id, &says("user", "let this run resume"), "resume-file");
        rig.host.played_gateway_request(&rig.key);
        rig.catch_up().await;
        let run = rig
            .call("session.send_status", json!({"send_id":"resume-file"}))
            .await["run_id"]
            .clone();
        let status = json!({"run_id": run});
        assert_eq!(
            rig.call("run.status", status.clone()).await["state"],
            "active"
        );
        rig.runner
            .seal_session_restart(&reference, "restart")
            .await
            .unwrap();
        assert!(rig.runner.waits_for_restart(&reference).unwrap());

        let (release, wait) = tokio::sync::watch::channel(false);
        let gate = Arc::new(RestartOfferGate {
            arrived: Default::default(),
            release: wait,
        });
        RESTART_OFFER_GATES
            .lock()
            .unwrap()
            .insert(reference.clone(), gate.clone());
        let saved = rig.file.with_extension("saved");
        let attempt = || async {
            let mut guard = Some(rig.runner.try_lock(&reference).unwrap());
            rig.runner
                .try_restart_turn(&reference, &mut guard)
                .await
                .unwrap()
        };
        let (waiting, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(attempt(), async {
                gate.arrived.notified().await;
                fs::rename(&rig.file, &saved).unwrap();
                if transient {
                    // Following a symlink loop fails with an I/O error, even as root.
                    symlink(&rig.file, &rig.file).unwrap();
                }
                release.send(true).unwrap();
            })
        })
        .await
        .expect("the runner did not offer to restart the original run");
        RESTART_OFFER_GATES.lock().unwrap().remove(&reference);
        if transient {
            assert!(waiting && rig.runner.waits_for_restart(&reference).unwrap());
            fs::remove_file(&rig.file).unwrap();
            fs::rename(&saved, &rig.file).unwrap();
            assert!(!attempt().await);
            assert!(!rig.runner.waits_for_restart(&reference).unwrap());
            assert_eq!(rig.call("run.status", status).await["state"], "active");
        } else {
            assert!(!waiting && !rig.runner.waits_for_restart(&reference).unwrap());
            fs::rename(&saved, &rig.file).unwrap();
            assert_eq!(rig.call("run.status", status).await["state"], "interrupted");
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_clean_exit_commits_the_buffered_result_instead_of_cutting_the_run() {
    use crate::claude_code::host::PAUSED_PASSES;
    use std::time::Duration;

    let rig = Rig::named("", Some("cc-buffered-result")).await;
    let reference = rig.reference();
    assert!(rig.runner.resume_after_restart());
    let (mut exited, resume_stdout) = rig.host.buffered_result_process(&rig.key).await;
    let uuid = rig.send("let it finish", "buffered-1").await;
    rig.took(&uuid, &says("user", "let it finish"), "buffered-1");
    rig.host.played_gateway_request(&rig.key);
    rig.catch_up().await;
    let send = rig
        .call("session.send_status", json!({"send_id": "buffered-1"}))
        .await;
    let request = json!({"run_id": send["run_id"].as_str().expect("the send started a run")});
    assert_eq!(
        rig.call("run.status", request.clone()).await["state"],
        "active"
    );

    PAUSED_PASSES.lock().unwrap().insert(reference.clone());
    let mut answer: Value = serde_json::from_str(&facts_row(
        "msg_buffered",
        json!([{"type":"text","text":"All done."}]),
        1,
        "end_turn",
        10,
        2,
    ))
    .unwrap();
    answer["requestRef"] = json!("buffered-1");
    rig.append(&[answer.to_string()]);
    rig.host.close_stdin(&rig.key).await;
    tokio::time::timeout(Duration::from_secs(5), exited.wait_for(|done| *done))
        .await
        .unwrap()
        .unwrap();
    PAUSED_PASSES.lock().unwrap().remove(&reference);
    resume_stdout.send(()).unwrap();

    let status = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = rig.call("run.status", request.clone()).await;
            if status["state"] != "active" || !status["awaits"].is_null() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the reaper must commit the run's ending");
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status["awaits"].is_null(), "{status}");
    assert!(rig
        .runner
        .holds_message(&reference, "msg_buffered")
        .unwrap());
    assert_eq!(rig.host.process_starts(&reference), 1);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_refused_process_stop_ends_the_run_without_restart() {
    use crate::claude_code::gateway::HOST_POLICY_REFUSED;
    let rig = Rig::named("", Some("cc-policy-stop")).await;
    let reference = rig.reference();
    assert!(rig.runner.resume_after_restart());
    rig.host.stdin_waiting_process(&rig.key).await;
    let uuid = rig.send("test managed policy", "policy-1").await;
    rig.took(&uuid, &says("user", "test managed policy"), "policy-1");
    rig.catch_up().await;
    let send = rig
        .call("session.send_status", json!({"send_id": "policy-1"}))
        .await;
    let run_id = send["run_id"].as_str().expect("the send started a run");
    let request = json!({"run_id": run_id});
    let active = rig.call("run.status", request.clone()).await;
    assert_eq!(active["state"], "active", "{active}");

    // The gateway refused this request and told the host to stop. The child's
    // subsequent exit must not schedule a retry of the same refused turn.
    GatewaySessions::held(rig.host.as_ref(), &reference, HOST_POLICY_REFUSED).await;
    let status = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            rig.runner.observe(&reference).await;
            let status = rig.call("run.status", request.clone()).await;
            if status["state"] != "active" {
                break status;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the policy-refused run did not end");
    assert_eq!(status["state"], "error", "{status}");
    // Ended, not paused for a restart: the only wait left is the run's ending wait.
    assert_eq!(status["awaits"]["party"], "nobody", "{status}");
    let result = rig.call("run.result", request).await;
    assert_eq!(result["error"]["reason"], HOST_POLICY_REFUSED, "{result}");
}

/// A run a module shutdown sealed, and one a crash cut, which the next start seals, each
/// publish their end once, from the seal, and nothing after it. The rows the run's Claude
/// Code wrote, which the next module takes in, are stored and served on reads as the
/// run's, while no message or call event of theirs reaches a subscriber.
///
/// This rig starts no Claude Code, so what needs one is done by hand: after the shutdown,
/// the next module's wake of the session the shutdown parked (which starts Claude Code
/// again); after the crash, the seal startup recovery writes once the run's host is
/// started again, written here as recovery writes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sealed_runs_later_rows_are_served_and_publish_nothing() {
    use store::tool_call_records::{CallState, ToolCallRecord};
    for (name, crash, reason) in [
        ("cc-live-shutdown", false, "runner_shutdown"),
        ("cc-live-crash", true, "runner_crash"),
    ] {
        let mut rig = played(name).await;
        let reference = rig.reference();
        let prompt = says("user", "seal please");
        let uuid = rig.send("seal please", "seal-1").await;
        rig.took(&uuid, &prompt, "seal-1");
        rig.streamed(LiveFrame::Started {
            message: "msg_sealed".into(),
        });
        let mut subscription = rig
            .runner
            .subscribe(&rig.binding, &json!({"from": "start"}))
            .await
            .unwrap();
        let mut seen = Vec::new();
        until(
            &rig,
            &mut subscription,
            &mut seen,
            "the run's start",
            |seen| seen.iter().any(|event| event["type"] == "run_started"),
        )
        .await;
        let run = seen[at(&seen, "run_started", None, None)]["run_id"]
            .as_str()
            .unwrap()
            .to_owned();
        // The provider received the call, but the runner has no result at the seal.
        // A run with no unanswered dispatch at the seal would instead continue.
        let key = "msg_sealed/toolu_sealed";
        assert!(rig
            .runner
            .record_tool_call(
                &reference,
                &ToolCallRecord {
                    call_key: key.into(),
                    tool_call_id: "toolu_sealed".into(),
                    incarnation: "this".into(),
                    provider: "prefrontal-core".into(),
                    tool_route: None,
                    tool: "echo".into(),
                    schema_pin: "pin-sealed".into(),
                    args_digest: "digest".into(),
                    args: None,
                    execution_mode: None,
                    scope: "{}".into(),
                    deadline_at: rig.runner.now() + 100_000,
                    state: CallState::Dispatched,
                    outcome: None,
                    provider_key: key.into(),
                    dispatches: 1,
                    withdrawal: None,
                    pre_tool: None,
                }
            )
            .unwrap());
        if crash {
            rig.restart().await;
            rig.runner
                .seal_session_restart(&reference, RUNNER_CRASH)
                .await
                .unwrap();
        } else {
            rig.runner.shutdown().await.unwrap();
            rig.restart().await;
            rig.runner
                .store
                .write(&reference, |tx| tx.set_parking_flags(false, false))
                .unwrap();
        }
        let status = rig.call("run.status", json!({"run_id": run})).await;
        assert_eq!(status["state"], "interrupted", "{name}: {status}");
        assert_eq!(status["reason"], reason, "{name}: {status}");
        // The sealed run's process wrote its answer, a call and its result, and a last
        // answer; the next module takes them in.
        let call = json!({"type":"tool_use","id":"toolu_sealed","name":"echo","input":{}});
        let answer = json!({"role":"assistant","content":[call]});
        let result = json!({"role":"user","content":[
            {"type":"tool_result","tool_use_id":"toolu_sealed","content":"echo"}]});
        let mut last: Value = serde_json::from_str(&facts_row(
            "msg_sealed_final",
            json!([{"type":"text","text":"Sealed."}]),
            4,
            "end_turn",
            20,
            4,
        ))
        .unwrap();
        last["requestRef"] = json!("seal-2");
        rig.append(&[
            facts_row("msg_sealed", json!([call]), 2, "tool_use", 10, 2),
            json!({"type":"user","timestamp":"2026-01-01T00:00:03.000Z","message":result})
                .to_string(),
            request("seal-2", Some("seal-1"), 1, &[&answer, &result]),
            last.to_string(),
        ]);
        rig.catch_up().await;
        let read = rig
            .call("session.read", json!({"from_ordinal": 1, "limit": 50}))
            .await;
        let result_mid = crate::claude_code::journal::message_hash(&result);
        for mid in ["msg_sealed", &result_mid, "msg_sealed_final"] {
            let entry = read["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["mid"] == mid)
                .unwrap_or_else(|| panic!("{name}: {mid} isn't served: {read}"));
            assert_eq!(entry["run"]["run_id"], run.as_str(), "{name}: {entry}");
        }
        let mut replay = rig
            .runner
            .subscribe(&rig.binding, &json!({"from": "start"}))
            .await
            .unwrap();
        let mut replayed = Vec::new();
        follow(&rig, &mut replay, &mut replayed).await;
        let ends: Vec<usize> = replayed
            .iter()
            .enumerate()
            .filter(|(_, event)| event["type"] == "run_finished")
            .map(|(at, _)| at)
            .collect();
        assert_eq!(ends.len(), 1, "{name}: {replayed:#?}");
        assert_eq!(replayed[ends[0]]["run_id"], run.as_str());
        assert_eq!(replayed[ends[0]]["reason"], reason);
        assert!(
            replayed[ends[0] + 1..]
                .iter()
                .all(|event| !event["type"].is_string()),
            "{name}: an event followed the run's end: {replayed:#?}"
        );
        assert!(
            !replayed.iter().any(|event| {
                event["mid"] == "msg_sealed"
                    || event["mid"] == "msg_sealed_final"
                    || event["mid"] == result_mid.as_str()
            }),
            "{name}: {replayed:#?}"
        );
    }
}

/// Stdout can finish a turn before its session-file rows arrive. Empty thinking is still
/// one of the reply's two blocks, not a complete reply just because the session is idle.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thinking_updates_waits_for_the_tool_use_row_before_indexing() {
    let rig = played("cc-thinking-updates").await;
    let reference = rig.reference();
    let mut subscription = rig
        .runner
        .subscribe(&rig.binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let mut seen = Vec::new();
    let prompt = says("user", "think then call echo");
    let uuid = rig.send("think then call echo", "updates-1").await;
    rig.took(&uuid, &prompt, "updates-1");
    let gateway = rig.host.as_ref() as &dyn GatewaySessions;
    gateway.tool_use(&reference, "msg_updates", "toolu_updates");
    gateway.response_complete(&reference, "msg_updates", 2);
    let thinking = json!({"type":"thinking","thinking":"","signature":"signed-reasoning"});
    let call = json!({"type":"tool_use","id":"toolu_updates","name":"echo","input":{"text":"hi"}});
    let row = |block: Value, second: u8| {
        let mut row: Value = serde_json::from_str(&facts_row(
            "msg_updates",
            json!([block]),
            second,
            "tool_use",
            10,
            2,
        ))
        .unwrap();
        row["requestRef"] = json!("updates-1");
        row.to_string()
    };
    rig.stdout(json!({"type": "result", "subtype": "success", "is_error": false}));
    rig.append(&[row(thinking.clone(), 1)]);
    rig.catch_up().await;
    assert!(
        !rig.runner.holds_message(&reference, "msg_updates").unwrap(),
        "the thinking row is not the whole thinking/tool_use response"
    );
    let version = rig.history_version().await;
    rig.append(&[row(call.clone(), 2)]);
    until(
        &rig,
        &mut subscription,
        &mut seen,
        "the whole reply",
        has("message_finished", "msg_updates"),
    )
    .await;
    rig.catch_up().await;
    let read = facts_page(&rig.runner, &rig.binding).await;
    let replies: Vec<_> = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["mid"] == "msg_updates")
        .collect();
    assert_eq!(replies.len(), 1, "{read}");
    assert_eq!(
        replies[0]["message"],
        json!({"role":"assistant","content":[thinking,call]}),
        "{read}"
    );
    assert_eq!(rig.history_version().await, version);
    follow(&rig, &mut subscription, &mut seen).await;
    for kind in ["message_started", "message_finished"] {
        assert_eq!(all(&seen, kind, "msg_updates").len(), 1, "{seen:#?}");
    }
}

/// A reply from before a module restart has no in-memory gateway count. The idle
/// session must remain readable rather than waiting for a count that can never arrive.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_reply_without_a_gateway_count_is_still_indexed() {
    let rig = played("cc-idle-uncounted").await;
    let prompt = says("user", "a reply without a gateway count");
    let uuid = rig
        .send("a reply without a gateway count", "uncounted-1")
        .await;
    rig.took(&uuid, &prompt, "uncounted-1");
    let mut row: Value = serde_json::from_str(&facts_row(
        "msg_uncounted",
        json!([{"type":"text","text":"Already written."}]),
        1,
        "end_turn",
        10,
        2,
    ))
    .unwrap();
    row["requestRef"] = json!("uncounted-1");
    rig.append(&[row.to_string()]);
    rig.stdout(json!({"type": "result", "subtype": "success", "is_error": false}));
    rig.catch_up().await;
    let read = facts_page(&rig.runner, &rig.binding).await;
    let replies: Vec<_> = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["mid"] == "msg_uncounted")
        .collect();
    assert_eq!(replies.len(), 1, "{read}");
    assert_eq!(
        replies[0]["message"],
        says("assistant", "Already written."),
        "{read}"
    );
}

/// An answer whose call runs is stored as soon as Claude Code has written all of its rows,
/// not when the request carrying the call's result is sent: the answer's start and its
/// call's start reach a subscriber while the call runs, before any finish, and a `live`
/// subscription opened then is replayed them ahead of the step as it stands. Rows written
/// so far that don't yet hold the whole response the gateway saw aren't taken in. Once the
/// result is stored the call finishes, under the key it started with, and nothing starts
/// twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_is_stored_and_its_call_started_while_the_call_runs() {
    let rig = played("cc-live-running").await;
    let reference = rig.reference();
    let mut subscription = rig
        .runner
        .subscribe(&rig.binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let mut seen = Vec::new();
    let prompt = says("user", "run echo please");
    let uuid = rig.send("run echo please", "running-1").await;
    rig.took(&uuid, &prompt, "running-1");
    // The gateway saw the response make its call, and come whole with two blocks.
    let gateway = rig.host.as_ref() as &dyn GatewaySessions;
    gateway.tool_use(&reference, "msg_running", "toolu_running");
    gateway.response_complete(&reference, "msg_running", 2);
    // The module hands the call to the tool provider that serves it.
    let key = "msg_running/toolu_running";
    rig.runner.plan_call_dispatched(&reference, key);
    let call = json!({"type":"tool_use","id":"toolu_running","name":"echo","input":{"text":"hi"}});
    let row = |content: Value, second: u8| {
        let mut row: Value = serde_json::from_str(&facts_row(
            "msg_running",
            content,
            second,
            "tool_use",
            10,
            2,
        ))
        .unwrap();
        row["requestRef"] = json!("running-1");
        row.to_string()
    };
    // Claude Code has written the answer's text, not yet its call: it isn't taken in.
    rig.append(&[row(json!([{"type":"text","text":"Calling echo."}]), 1)]);
    rig.catch_up().await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        !rig.runner.holds_message(&reference, "msg_running").unwrap(),
        "the answer was taken in before all of its rows were written"
    );
    // The row of its call is written while the call runs: the answer is stored, and the
    // call starts.
    rig.append(&[row(json!([call]), 2)]);
    until(
        &rig,
        &mut subscription,
        &mut seen,
        "the call's start while it runs",
        has("tool_started", "msg_running"),
    )
    .await;
    let started = seen[at(&seen, "tool_started", Some("msg_running"), None)].clone();
    assert_eq!(started["tool_call_id"], "toolu_running", "{started}");
    assert_eq!(started["call_key"], key, "{started}");
    assert_eq!(started["name"], "echo", "{started}");
    assert_eq!(started["arguments"], r#"{"text":"hi"}"#, "{started}");
    assert!(started.get("started_at").is_none(), "{started}");
    assert!(
        at(&seen, "message_started", Some("msg_running"), None)
            < at(&seen, "tool_started", Some("msg_running"), None),
        "{seen:#?}"
    );
    assert!(
        !seen.iter().any(|event| event["type"] == "tool_finished"),
        "{seen:#?}"
    );
    // The answer is stored while its call runs, before the call's result is sent: the
    // call still counts as awaiting its result, so a send that asks to go out with the
    // next tool result (a ride) still goes out with this one.
    rig.catch_up().await;
    assert_eq!(
        rig.runner.plan_calls_out(&reference),
        1,
        "storing the answer while its call ran stopped the call counting as awaiting its result"
    );
    // A subscriber attaching now is replayed the answer's controls, its start first, then
    // the step as it stands.
    let mut attached = rig
        .runner
        .subscribe(&rig.binding, &json!({"from": "live"}))
        .await
        .unwrap();
    let mut replayed = Vec::new();
    until(
        &rig,
        &mut attached,
        &mut replayed,
        "the attach's replay",
        |seen| seen.iter().any(|event| event["type"] == "text_delta"),
    )
    .await;
    let kinds: Vec<&str> = replayed
        .iter()
        .filter_map(|event| event["type"].as_str())
        .collect();
    assert_eq!(
        kinds,
        [
            "message_started",
            "tool_started",
            "message_finished",
            "display_reset",
            "text_delta"
        ],
        "{replayed:#?}"
    );
    assert_eq!(replayed[1], started, "{replayed:#?}");
    // The step isn't over while its call runs, so its stored words come with it.
    assert_eq!(replayed[4]["delta"], "Calling echo.", "{replayed:#?}");
    // The call returns: Claude Code writes its result and sends the request carrying it.
    let answer =
        json!({"role":"assistant","content":[{"type":"text","text":"Calling echo."},call]});
    let result = json!({"role":"user","content":[
        {"type":"tool_result","tool_use_id":"toolu_running","content":"echo: hi"}]});
    rig.append(&[
        json!({"type":"user","timestamp":"2026-01-01T00:00:03.000Z","message":result}).to_string(),
        request("running-2", Some("running-1"), 1, &[&answer, &result]),
    ]);
    for (events, subscription) in [
        (&mut seen, &mut subscription),
        (&mut replayed, &mut attached),
    ] {
        until(
            &rig,
            subscription,
            events,
            "the call's finish",
            has("tool_finished", "msg_running"),
        )
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        rig.catch_up().await;
        follow(&rig, subscription, events).await;
        for kind in [
            "message_started",
            "tool_started",
            "message_finished",
            "tool_finished",
        ] {
            assert_eq!(
                all(events, kind, "msg_running").len(),
                1,
                "{kind}: {events:#?}"
            );
        }
        let finished = &events[at(events, "tool_finished", Some("msg_running"), None)];
        assert_eq!(finished["call_key"], key, "{finished}");
        assert_eq!(finished["tool_call_id"], "toolu_running", "{finished}");
        assert_eq!(finished["outcome"], "ok", "{finished}");
        assert!(
            at(events, "tool_started", Some("msg_running"), None)
                < at(events, "tool_finished", Some("msg_running"), None),
            "{events:#?}"
        );
    }
    // The message holding the call's result is stored: the call awaits it no longer.
    assert_eq!(rig.runner.plan_calls_out(&reference), 0);
}

/// Store a tool reply and start observing the next response before reading the result row.
async fn before_next_response(name: &str, clean_text: bool) -> (Rig, Subscription, Vec<Value>) {
    let rig = played(name).await;
    rig.runner.set_block_order_for_test(true);
    let reference = rig.reference();
    if clean_text {
        rig.runner
            .store
            .write(&reference, |tx| {
                let mut session = tx.session::<SessionRecord>()?.unwrap();
                session.render_tags = true;
                tx.put_session(&session, rig.runner.now())
            })
            .unwrap();
    }
    let mut subscription = rig
        .runner
        .subscribe(&rig.binding, &json!({"from":"start", "block_order":true}))
        .await
        .unwrap();
    let mut seen = Vec::new();
    let prompt = says("user", "run echo please");
    let uuid = rig.send("run echo please", "running-1").await;
    rig.took(&uuid, &prompt, "running-1");
    let gateway = rig.host.as_ref() as &dyn GatewaySessions;
    gateway.tool_use(&reference, "msg_running", "toolu_running");
    gateway.response_complete(&reference, "msg_running", 2);
    rig.runner
        .plan_call_dispatched(&reference, "msg_running/toolu_running");
    let call = json!({"type":"tool_use","id":"toolu_running","name":"echo","input":{"text":"hi"}});
    // The gateway streams the reply's blocks before Claude Code stores it.
    rig.streamed(LiveFrame::Started {
        message: "msg_running".into(),
    });
    for (index, block, call) in [
        (0, "text", None),
        (
            1,
            "tool_call",
            Some(("toolu_running".into(), "echo".into())),
        ),
    ] {
        rig.streamed(LiveFrame::BlockStarted {
            message: "msg_running".into(),
            index,
            block,
            call,
        });
    }
    rig.streamed(LiveFrame::Ended {
        message: "msg_running".into(),
        complete: true,
    });
    let mut answer: Value = serde_json::from_str(&facts_row(
        "msg_running",
        json!([{"type":"text","text":"Calling echo."}, call]),
        1,
        "tool_use",
        10,
        2,
    ))
    .unwrap();
    answer["requestRef"] = json!("running-1");
    rig.append(&[answer.to_string()]);
    until(
        &rig,
        &mut subscription,
        &mut seen,
        "the stored answer's finish",
        has("message_finished", "msg_running"),
    )
    .await;
    assert_eq!(all(&seen, "block_started", "msg_running").len(), 2);
    assert_eq!(all(&seen, "tool_started", "msg_running").len(), 1);
    // The call has returned, but Claude Code has not written the result to the file.
    rig.streamed(LiveFrame::Started {
        message: "msg_next".into(),
    });
    rig.streamed(LiveFrame::BlockStarted {
        message: "msg_next".into(),
        index: 0,
        block: "text",
        call: None,
    });
    (rig, subscription, seen)
}

fn assert_prior_reply_not_reannounced(seen: &[Value]) {
    let reset = at(seen, "display_reset", None, None);
    assert!(at(seen, "text_delta", Some("msg_next"), None) < reset);
    assert_eq!(all(seen, "tool_finished", "msg_running").len(), 0);
    assert_eq!(
        all(seen, "block_started", "msg_running").len(),
        2,
        "{seen:#?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_response_resets_only_the_draft_with_unread_tool_result() {
    let (rig, mut subscription, mut seen) =
        before_next_response("cc-live-running-cut", false).await;
    rig.streamed(LiveFrame::Delta {
        message: "msg_next".into(),
        index: 0,
        reasoning: false,
        text: "Echo said".into(),
    });
    rig.streamed(LiveFrame::Ended {
        message: "msg_next".into(),
        complete: false,
    });
    until(
        &rig,
        &mut subscription,
        &mut seen,
        "the cut draft's reset",
        |events| events.iter().any(|event| event["type"] == "display_reset"),
    )
    .await;
    assert_prior_reply_not_reannounced(&seen);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cleaned_text_rewrite_resets_only_the_draft_with_unread_tool_result() {
    let (rig, mut subscription, mut seen) =
        before_next_response("cc-live-running-rewrite", true).await;
    let delta = |text: &str| LiveFrame::Delta {
        message: "msg_next".into(),
        index: 0,
        reasoning: false,
        text: text.into(),
    };
    // The first chunk looks like a tag; the next digit makes it a decimal section number.
    rig.streamed(delta("Draft §12345678901234567."));
    until(
        &rig,
        &mut subscription,
        &mut seen,
        "the cleaned draft",
        |events| events.iter().any(|event| event["delta"] == "Draft ."),
    )
    .await;
    rig.streamed(delta("1"));
    until(
        &rig,
        &mut subscription,
        &mut seen,
        "the rewritten draft",
        |events| {
            events
                .iter()
                .any(|event| event["delta"] == "Draft 12345678901234567.1")
        },
    )
    .await;
    assert_prior_reply_not_reannounced(&seen);
}

/// Take in what the session file holds until the runner holds message `mid`.
async fn until_held(rig: &Rig, reference: &str, mid: &str) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        rig.catch_up().await;
        if rig.runner.holds_message(reference, mid).unwrap() {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{mid} wasn't taken in"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// Rows the host reads but leaves for a later pass count as read when it first read them.
/// The turn's final answer is left out while only its first row is written. A call
/// handed out after that read, before the rest of the answer comes, stays awaiting its
/// result when the whole answer is stored. The call before it, whose result was stored
/// earlier, was dropped then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_left_for_a_later_pass_count_as_read_when_first_read() {
    let rig = played("cc-live-left").await;
    let reference = rig.reference();
    let prompt = says("user", "run echo please");
    let uuid = rig.send("run echo please", "left-1").await;
    rig.took(&uuid, &prompt, "left-1");
    let row = |mid: &str, content: Value, second: u8, stop: &str, request: &str| {
        let mut row: Value =
            serde_json::from_str(&facts_row(mid, content, second, stop, 10, 2)).unwrap();
        row["requestRef"] = json!(request);
        row.to_string()
    };
    // The first answer makes a call, which is handed to its tool.
    let gateway = rig.host.as_ref() as &dyn GatewaySessions;
    gateway.tool_use(&reference, "msg_first", "toolu_first");
    gateway.response_complete(&reference, "msg_first", 1);
    rig.runner
        .plan_call_dispatched(&reference, "msg_first/toolu_first");
    let call = json!({"type":"tool_use","id":"toolu_first","name":"echo","input":{"text":"hi"}});
    rig.append(&[row("msg_first", json!([call]), 1, "tool_use", "left-1")]);
    until_held(&rig, &reference, "msg_first").await;
    assert_eq!(rig.runner.plan_calls_out(&reference), 1);
    // The call returns: its result is written and sent, and stored, so the call awaits
    // it no longer.
    let answer = json!({"role":"assistant","content":[call]});
    let result = json!({"role":"user","content":[
        {"type":"tool_result","tool_use_id":"toolu_first","content":"echo: hi"}]});
    rig.append(&[
        json!({"type":"user","timestamp":"2026-01-01T00:00:03.000Z","message":result}).to_string(),
        request("left-2", Some("left-1"), 1, &[&answer, &result]),
    ]);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while rig.runner.plan_calls_out(&reference) != 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the result wasn't stored"
        );
        rig.catch_up().await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    // The final answer comes in two rows; only the first is written, so it is read and
    // left for a later pass.
    gateway.response_complete(&reference, "msg_final", 2);
    rig.append(&[row(
        "msg_final",
        json!([{"type":"text","text":"Echo said hi."}]),
        4,
        "end_turn",
        "left-2",
    )]);
    rig.catch_up().await;
    assert!(!rig.runner.holds_message(&reference, "msg_final").unwrap());
    // A call is handed out after that read.
    rig.runner
        .plan_call_dispatched(&reference, "msg_later/toolu_later");
    rig.append(&[row(
        "msg_final",
        json!([{"type":"text","text":"Done."}]),
        5,
        "end_turn",
        "left-2",
    )]);
    until_held(&rig, &reference, "msg_final").await;
    assert_eq!(
        rig.runner.plan_calls_out(&reference),
        1,
        "storing the answer dropped a call handed out after its first row was read"
    );
}

/// Rows another reader of the session's file read first count as read when that reader
/// read them, not when the host's pass hands them over. With the host's passes held, a
/// read for the session's compaction takes in a call's result and the turn's final answer,
/// and a call is handed out after that read; the pass that then stores the answer keeps
/// that call awaiting its result, and drops the one whose result it stores.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_another_reader_read_first_count_as_read_when_it_read_them() {
    use crate::claude_code::host::PAUSED_PASSES;
    let rig = played("cc-live-other-reader").await;
    let reference = rig.reference();
    let prompt = says("user", "run echo please");
    let uuid = rig.send("run echo please", "other-1").await;
    rig.took(&uuid, &prompt, "other-1");
    let row = |mid: &str, content: Value, second: u8, stop: &str, request: &str| {
        let mut row: Value =
            serde_json::from_str(&facts_row(mid, content, second, stop, 10, 2)).unwrap();
        row["requestRef"] = json!(request);
        row.to_string()
    };
    // The first answer makes a call, which is handed to its tool; the pass storing the
    // whole answer leaves no row it read unhanded.
    let gateway = rig.host.as_ref() as &dyn GatewaySessions;
    gateway.tool_use(&reference, "msg_first", "toolu_first");
    gateway.response_complete(&reference, "msg_first", 1);
    rig.runner
        .plan_call_dispatched(&reference, "msg_first/toolu_first");
    let call = json!({"type":"tool_use","id":"toolu_first","name":"echo","input":{"text":"hi"}});
    rig.append(&[row("msg_first", json!([call]), 1, "tool_use", "other-1")]);
    until_held(&rig, &reference, "msg_first").await;
    assert_eq!(rig.runner.plan_calls_out(&reference), 1);
    // With the host's passes held, the call's result, the request sending it and the
    // turn's final answer are written, and another reader takes them in.
    PAUSED_PASSES.lock().unwrap().insert(reference.clone());
    let answer = json!({"role":"assistant","content":[call]});
    let result = json!({"role":"user","content":[
        {"type":"tool_result","tool_use_id":"toolu_first","content":"echo: hi"}]});
    gateway.response_complete(&reference, "msg_final", 1);
    rig.append(&[
        json!({"type":"user","timestamp":"2026-01-01T00:00:03.000Z","message":result}).to_string(),
        request("other-2", Some("other-1"), 1, &[&answer, &result]),
        row(
            "msg_final",
            json!([{"type":"text","text":"Echo said hi."}]),
            4,
            "end_turn",
            "other-2",
        ),
    ]);
    crate::runner::host::Host::transcript_rows(rig.host.as_ref(), &rig.key, &rig.handle, &[])
        .await
        .unwrap();
    // A call is handed out after that read; then the host's passes run again.
    rig.runner
        .plan_call_dispatched(&reference, "msg_later/toolu_later");
    PAUSED_PASSES.lock().unwrap().remove(&reference);
    until_held(&rig, &reference, "msg_final").await;
    assert_eq!(
        rig.runner.plan_calls_out(&reference),
        1,
        "storing the answer dropped a call handed out after another reader read its rows"
    );
}
