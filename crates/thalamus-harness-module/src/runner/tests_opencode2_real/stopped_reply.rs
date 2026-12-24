//! The unfinished reply of a stopped run isn't part of the chat (runner contract
//! `stopped_reply`): OpenCode keeps it in its own store, no read shows it, and the model
//! never gets it.
use super::super::{Binding, KEEPS_STOPPED_REPLIES};
use super::*;
use std::time::Duration;
use tracing_subscriber::prelude::*;

/// What the stand-in model writes before it waits for the stop.
const HALF: &str = "Half of an answer";

fn rows(rig: &Rig, native: &str) -> Vec<Value> {
    server_api(
        rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=100"),
        None,
    )["data"]
        .as_array()
        .unwrap()
        .clone()
}

async fn until<T>(what: &str, mut found: impl FnMut() -> Option<T>) -> T {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
    loop {
        if let Some(found) = found() {
            return found;
        }
        assert!(tokio::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Every read of the session: what each one is and its page.
async fn pages(rig: &Rig, binding: &Binding) -> [(&'static str, Value); 4] {
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".into(),
        "v1".into(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let read = json!({"from_ordinal": 0, "include_display_facts": true});
    let display = json!({"limit": 50, "form": "display"});
    let entries = json!({"select": {"by": "after"}, "detail": "full"});
    [
        ("read", rig.call(binding, "session.read", read).await),
        (
            "history",
            rig.call(binding, "session.history", json!({"limit": 50}))
                .await,
        ),
        (
            "history-display",
            rig.call(binding, "session.history", display).await,
        ),
        (
            "entries",
            rig.call(&provider, "session.entries", entries).await,
        ),
    ]
}

/// [`pages`], as one text.
async fn everything_served(rig: &Rig, binding: &Binding) -> String {
    pages(rig, binding)
        .await
        .map(|(_, page)| page.to_string())
        .join("\n")
}

/// A plan with a compaction provider, whose own reads of the chat are looked at, too.
fn managed() -> Value {
    let mut plan = plan(&["aft", "prefrontal-core"]);
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    plan
}

async fn start(label: &str) -> Rig {
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    Rig::start_with(label, Some(mc)).await
}

/// The roles of a request's messages after its system text, and all of them as one text.
fn sent(request: &Value) -> (Vec<String>, String) {
    let messages = request["body"]["messages"].as_array().unwrap();
    let roles = messages
        .iter()
        .filter_map(|message| message["role"].as_str())
        .filter(|role| *role != "system")
        .map(str::to_owned)
        .collect();
    (roles, json!(messages).to_string())
}

/// `text`, what the model or a reader gets, holds nothing of the stopped reply and no word
/// about the stop.
fn assert_unmentioned(text: &str) {
    let lower = text.to_lowercase();
    for word in [
        "half of",
        "call_half",
        "interrupted",
        "aborted",
        "cancelled",
    ] {
        assert!(!lower.contains(word), "{word}: {text}");
    }
}

async fn half_written(rig: &Rig, native: &str, call: bool) -> String {
    until("the reply never stood half written", || {
        rows(rig, native).into_iter().find_map(|row| {
            let content = row["content"].to_string();
            (row["type"] == "assistant"
                && !row["time"]["completed"].is_number()
                && (!call || content.contains("call_half")))
            .then(|| row["id"].as_str().unwrap().to_owned())
        })
    })
    .await
}

/// Stopped in the middle of its words, and while a call's arguments were still arriving.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_stopped_reply_is_neither_shown_nor_sent() {
    let recording = crate::opencode2::retry_observation::start().await;
    let reports = super::moved_script_marker::Reports::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(reports.clone()))
        .unwrap();
    let rig = start("real-opencode2-stopped-reply").await;
    // With step records on, the plugin renders each request in full and compares the part
    // numbers it counted with the module's.
    std::fs::create_dir_all(rig.root.join("opencode2-server/state")).unwrap();
    std::fs::write(
        rig.root
            .join("opencode2-server/state/thalamus-step-records.json"),
        json!({"until_ms": u64::MAX / 2, "dir": rig.root.join("stopped-step-records")}).to_string(),
    )
    .unwrap();
    // The list counts whether or not cut runs are resumed after a restart.
    rig.runner.set_resume_after_restart(false);
    for (session, prompt, call) in [
        ("ses_stoppedwords", "STOP_HALF_WAY", false),
        ("ses_stoppedcall", "STOP_HALF_WAY_CALL", true),
    ] {
        let binding = rig.binding(session);
        let reference = binding.session_ref().unwrap();
        let first = json!({"prompt": "Get ready.", "send_id": "ready", "model": model(), "plan": managed()});
        assert_eq!(rig.turn(&binding, first).await["state"], "completed");
        let native = native_of(&rig, &binding);
        let mut live = rig
            .runner
            .subscribe(&binding, &json!({"from": "live"}))
            .await
            .unwrap();
        let mut events = Vec::new();
        let run = started(&rig, &binding, json!({"prompt": prompt, "send_id": "stop"})).await;
        let mid = half_written(&rig, &native, call).await;
        until("no reader saw the words", || {
            typed_events(&rig.runner, &mut live, &mut events);
            let shown: String = events
                .iter()
                .filter(|event| event["type"] == "text_delta" && event["mid"] == mid.as_str())
                .filter_map(|event| event["delta"].as_str())
                .collect();
            (shown == HALF).then_some(())
        })
        .await;
        assert_eq!(
            rig.call(&binding, "run.cancel", json!({"run_id": run}))
                .await,
            "ack"
        );
        until("the run's end was never announced", || {
            typed_events(&rig.runner, &mut live, &mut events);
            events
                .iter()
                .any(|event| event["type"] == "run_finished")
                .then_some(())
        })
        .await;
        // OpenCode wrote the reply down as stopped, and the runner had looked at it before
        // it announced the run's end.
        let kept = rows(&rig, &native)
            .into_iter()
            .find(|row| row["id"] == mid.as_str())
            .unwrap();
        assert_eq!(kept["error"]["type"], "aborted", "{kept}");
        assert!(kept["content"].to_string().contains(HALF), "{kept}");
        assert!(rig
            .runner
            .excluded_host_messages(&reference)
            .unwrap()
            .contains(&mid));
        assert!(!rig.runner.message_stored(&reference, &mid).unwrap());
        let status = settle(&rig.runner, &binding, &run, 30).await;
        assert_eq!(status["state"], "cancelled", "{status}");
        assert_eq!(status["usage"]["stopped_steps"], 1, "{status}");
        // The stop itself ended the run, not the wait for a silent host.
        assert!(rig
            .runner
            .event_log(&reference)
            .iter()
            .all(|event| event["detail"].is_null()));

        // Read again whatever OpenCode still says about the reply.
        rig.running.driver().bring_in(&native).await.unwrap();
        typed_events(&rig.runner, &mut live, &mut events);
        assert!(
            !events.iter().any(|event| event["type"] == "display_reset"
                || (event["type"] == "message_finished" && event["mid"] == mid.as_str())),
            "{events:?}"
        );
        let finish = events
            .iter()
            .position(|event| event["type"] == "run_finished" && event["run_id"] == run)
            .unwrap();
        assert!(
            events[finish..]
                .iter()
                .all(|event| event["mid"] != mid.as_str()),
            "{events:?}"
        );
        assert_unmentioned(&everything_served(&rig, &binding).await);
        if !call {
            let export = rig
                .call(
                    &binding,
                    "session.export",
                    json!({"session_ref": reference}),
                )
                .await;
            let export = std::fs::read_to_string(export["path"].as_str().unwrap()).unwrap();
            assert!(
                export.contains(prompt) && !export.contains(&mid),
                "{export}"
            );
        }

        let before = rig.captures().len();
        let next = json!({"prompt": "Say it another way.", "send_id": "next"});
        let status = rig.turn(&binding, next).await;
        assert_eq!(status["state"], "completed", "{status}");
        let (roles, text) = sent(&rig.captures()[before]);
        assert_eq!(roles, ["user", "assistant", "user", "user"], "{text}");
        assert_unmentioned(&text);
        let page = rig
            .call(&binding, "session.read", json!({"from_ordinal": 0}))
            .await;
        let ordinals: Vec<u64> = page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["ordinal"].as_u64().unwrap())
            .collect();
        let wanted: Vec<u64> = (ordinals[0]..ordinals[0] + 5).collect();
        assert_eq!(ordinals, wanted, "{page}");
        if !call {
            let events = json!(events);
            let request = &rig.captures()[before]["body"];
            let pages = pages(&rig, &binding).await;
            let mut samples = vec![("live-events", &events), ("next-request", request)];
            samples.extend(pages.iter().map(|(name, page)| (*name, page)));
            crate::runner::stopped_usage_samples::record_stopped_reply(
                "opencode2",
                &rig.root,
                &samples,
            );
        }
        // The plugin reports its count of a request after it has gone out.
        until("the plugin never compared its numbers", || {
            let compared = reports.0.lock().unwrap();
            let own = |message: &str| {
                compared
                    .iter()
                    .filter(|fields| {
                        fields.get("session") == Some(&native) && fields["message"] == message
                    })
                    .count()
            };
            assert_eq!(own("step numbers differ"), 0, "{compared:?}");
            (own("step numbers") >= 3).then_some(())
        })
        .await;
    }
    drop(recording);
    rig.running.shutdown().await;
}

/// A tool had already run when the reply was stopped: the model has to know what was done.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_stopped_reply_whose_tool_ran_stays() {
    // Anthropic's stream ends each call on its own, so the first one runs while the second
    // is still being written.
    let rig = Rig::start_full(
        "real-opencode2-stopped-after-call",
        None,
        Default::default(),
        true,
        None,
    )
    .await;
    let binding = rig.binding("ses_stoppedafter");
    let run = started(
        &rig,
        &binding,
        json!({"prompt": "RESET_DURING_SECOND_TOOL Check the example.", "send_id": "stop",
            "model": {"provider": "claude", "model": "claude-opus-5-5"},
            "plan": plan(&["aft", "prefrontal-core"])}),
    )
    .await;
    let native = native_of(&rig, &binding);
    let mid = until("the first call never ran", || {
        rows(&rig, &native).into_iter().find_map(|row| {
            let ran = row["content"].as_array().is_some_and(|items| {
                items
                    .iter()
                    .any(|item| item["id"] == "call_ran" && item["state"]["status"] == "completed")
                    && items.iter().any(|item| item["id"] == "call_unrun")
            });
            ran.then(|| row["id"].as_str().unwrap().to_owned())
        })
    })
    .await;
    assert_eq!(
        rig.call(&binding, "run.cancel", json!({"run_id": run}))
            .await,
        "ack"
    );
    let status = settle(&rig.runner, &binding, &run, 30).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    let reference = binding.session_ref().unwrap();
    assert!(rig.runner.message_stored(&reference, &mid).unwrap());
    assert!(rig
        .runner
        .excluded_host_messages(&reference)
        .unwrap()
        .is_empty());
    let page = rig
        .call(&binding, "session.read", json!({"from_ordinal": 0}))
        .await;
    assert!(page.to_string().contains("call_ran"), "{page}");
    let before = rig.captures().len();
    rig.turn(&binding, json!({"prompt": "And now?", "send_id": "next"}))
        .await;
    let request = rig.captures()[before]["body"]["messages"].to_string();
    assert!(
        request.contains("call_ran") && request.contains("PROBE_RAN"),
        "{request}"
    );
    rig.running.shutdown().await;
}

/// The message that interrupts the answer follows at once, and its first request already
/// goes out without the reply.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_an_interrupting_message_goes_out_without_the_stopped_reply() {
    let rig = start("real-opencode2-interrupted-reply").await;
    let binding = rig.binding("ses_interruptedreply");
    let run = started(
        &rig,
        &binding,
        json!({"prompt": "STOP_HALF_WAY", "send_id": "stop", "model": model(),
            "plan": managed()}),
    )
    .await;
    let native = native_of(&rig, &binding);
    let mid = half_written(&rig, &native, false).await;
    let before = rig.captures().len();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Something else.", "send_id": "next", "delivery": "interrupt"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let stopped = settle(&rig.runner, &binding, &run, 30).await;
    assert_eq!(stopped["state"], "cancelled", "{stopped}");
    let (roles, text) = sent(&rig.captures()[before]);
    assert_eq!(roles, ["user", "user"], "{text}");
    assert_unmentioned(&text);
    let served = everything_served(&rig, &binding).await;
    assert_unmentioned(&served);
    assert!(!served.contains(&mid));
    rig.running.shutdown().await;
}

/// The server goes away after the stop and before it could finish the reply. The new one
/// serves it half written, and it is left out all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
#[cfg(unix)]
async fn real_opencode2_a_stopped_reply_its_server_never_finished_is_left_out() {
    let rig = start("real-opencode2-stopped-then-killed").await;
    let binding = rig.binding("ses_stoppedkilled");
    let run = started(
        &rig,
        &binding,
        json!({"prompt": "STOP_HALF_WAY", "send_id": "stop", "model": model(),
            "plan": managed()}),
    )
    .await;
    let native = native_of(&rig, &binding);
    let mid = half_written(&rig, &native, false).await;
    let pid = rig.running.server_pid().await.unwrap();
    let signal = |name: &str| {
        let sent = std::process::Command::new("kill")
            .args([name, &pid.to_string()])
            .status();
        assert!(sent.unwrap().success());
    };
    // Frozen, the server can't act on the stop.
    signal("-STOP");
    let runner = rig.runner.clone();
    let cancel = tokio::spawn({
        let (binding, body) = (
            binding.clone(),
            json!({"method": "run.cancel", "params": {"run_id": run}}).to_string(),
        );
        async move { runner.dispatch(&binding, body.as_bytes()).await }
    });
    until("the stop was never recorded", || {
        stored_run(&rig, &binding, &run)
            .cancel_requested
            .then_some(())
    })
    .await;
    signal("-KILL");
    let _ = cancel.await.unwrap();
    new_server(&rig, pid).await;
    let status = settle(&rig.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    let before = rig.captures().len();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Something else.", "send_id": "next"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let (roles, text) = sent(&rig.captures()[before]);
    assert_eq!(roles, ["user", "user"], "{text}");
    assert_unmentioned(&text);
    let served = everything_served(&rig, &binding).await;
    assert!(!served.contains(&mid), "{served}");
    rig.running.shutdown().await;
}

/// A chat with a stopped reply that a version before the rule stored: it stays, and every
/// later request repeats what went out before, byte for byte.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_stopped_reply_stored_before_the_rule_stays_as_it_was() {
    let rig = Rig::start("real-opencode2-old-stopped-reply").await;
    let binding = rig.binding("ses_oldstopped");
    let reference = binding.session_ref().unwrap();
    KEEPS_STOPPED_REPLIES
        .lock()
        .unwrap()
        .insert(reference.clone());
    let run = started(
        &rig,
        &binding,
        json!({"prompt": "STOP_HALF_WAY", "send_id": "stop", "model": model(),
            "plan": plan(&["prefrontal-core"])}),
    )
    .await;
    let native = native_of(&rig, &binding);
    let mid = half_written(&rig, &native, false).await;
    rig.call(&binding, "run.cancel", json!({"run_id": run}))
        .await;
    settle(&rig.runner, &binding, &run, 30).await;
    assert!(rig.runner.message_stored(&reference, &mid).unwrap());
    let ask = |n: u32| json!({"prompt": format!("Question {n}."), "send_id": format!("ask-{n}")});
    rig.turn(&binding, ask(1)).await;
    let earlier = rig.captured_messages().pop().unwrap();
    assert!(earlier.concat().contains("Half of"), "{earlier:?}");
    KEEPS_STOPPED_REPLIES.lock().unwrap().remove(&reference);
    rig.turn(&binding, ask(2)).await;
    let later = rig.captured_messages().pop().unwrap();
    assert_eq!(later[..earlier.len()], earlier[..]);
    assert!(rig.runner.message_stored(&reference, &mid).unwrap());
    rig.running.shutdown().await;
}
