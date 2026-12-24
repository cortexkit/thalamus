//! Antigravity: the unfinished reply of a stopped run isn't part of the chat (runner
//! contract `stopped_reply`). The agent keeps it in its journal, no read shows it, and the
//! model never gets it.
use super::*;
use crate::runner::KEEPS_STOPPED_REPLIES;

async fn held(rig: &Rig) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !rig.out.join("held").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the reply never started");
    std::fs::remove_file(rig.out.join("held")).unwrap();
}

/// `text`, what the model or a reader gets, holds nothing of the stopped reply and no word
/// about the stop.
fn assert_unmentioned(text: &str) {
    let lower = text.to_lowercase();
    for word in [
        "held partial",
        "held call",
        "interrupted",
        "aborted",
        "cancel",
        "discarded",
    ] {
        assert!(!lower.contains(word), "{word}: {text}");
    }
}

/// Stopped in the middle of its words, after it wrote a call that the agent had not taken up
/// yet, and by a message that goes out at once. The numbers go on without a gap.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_stopped_reply_is_neither_shown_nor_sent() {
    let rig = Rig::new();
    let mut module = rig.start().await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    // The list counts whether or not cut runs are resumed after a restart.
    module.runner.set_resume_after_restart(false);
    let binding = rig.binding();
    let reference = binding.session_ref().unwrap();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    for (at, prompt, interrupts) in [
        (0, "ANTIGRAVITY_HOLD zero", false),
        (1, "ANTIGRAVITY_HOLD_CALL one", false),
        (2, "ANTIGRAVITY_HOLD two", true),
    ] {
        let mut live = module
            .runner
            .subscribe(&binding, &json!({"from": "live"}))
            .await
            .unwrap();
        let mut events: Vec<Value> = Vec::new();
        let run = module
            .start_run_planned(&binding, &format!("stop-{at}"), prompt, managed.clone())
            .await;
        held(&rig).await;
        let runner = module.runner.clone();
        let read_until = async |live: &mut crate::runner::Subscription,
                                events: &mut Vec<Value>,
                                done: &dyn Fn(&Value) -> bool| {
            tokio::time::timeout(Duration::from_secs(45), async {
                while !events.iter().any(done) {
                    let frames = runner.poll_later(live).await.unwrap();
                    events.extend(frames.into_iter().map(|frame| frame["event"].clone()));
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{at}: not in the feed: {events:#?}"));
        };
        read_until(&mut live, &mut events, &|event| {
            event["type"] == "text_delta"
        })
        .await;
        let mid = events
            .iter()
            .find(|event| event["type"] == "text_delta")
            .unwrap()["mid"]
            .as_str()
            .unwrap()
            .to_owned();
        let text = format!("ANTIGRAVITY_another way {at}");
        let from = rig.requests().len();
        let send = json!({"send_id": format!("next-{at}"), "prompt": text,
            "delivery": if interrupts { "interrupt" } else { "queue" },
            "model": {"provider": "google", "model": "antigravity-gemini-4-neon"}, "plan": managed});
        if interrupts {
            module.call(&binding, "session.send", send.clone()).await;
        } else {
            let cancel = module
                .call(&binding, "run.cancel", json!({"run_id": run}))
                .await;
            assert_eq!(cancel, "ack");
        }
        read_until(&mut live, &mut events, &|event| {
            event["type"] == "run_finished" && event["run_id"] == run
        })
        .await;
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "cancelled", "{status}");
        let listed = module.runner.excluded_host_messages(&reference).unwrap();
        assert!(
            listed.iter().any(|key| key.starts_with(&format!("{mid}@"))),
            "{at}: {mid} {listed:?}"
        );
        let next = module.start_run_with(&binding, send).await;
        let status = settle(&module.runner, &binding, &next, 45).await;
        assert_eq!(status["state"], "completed", "{status}");
        read_until(&mut live, &mut events, &|event| {
            event["type"] == "run_finished" && event["run_id"] == next
        })
        .await;
        assert!(
            !events.iter().any(|event| event["type"] == "display_reset"
                || (event["type"] == "message_finished" && event["mid"] == mid.as_str())),
            "{events:#?}"
        );
        // The next prompt's own request, and the answer it got.
        let request = planners_from(&rig, from)
            .into_iter()
            .find(|request| request["contents"].to_string().contains(&text))
            .unwrap();
        assert_unmentioned(&request["contents"].to_string());
        let mut pages = Vec::new();
        for (name, op, params) in [
            (
                "read",
                "session.read",
                json!({"from_ordinal": 1, "limit": 50}),
            ),
            ("history", "session.history", json!({"limit": 50})),
            (
                "history-display",
                "session.history",
                json!({"limit": 50, "form": "display"}),
            ),
        ] {
            let page = module.call(&binding, op, params).await;
            assert_unmentioned(&page.to_string());
            assert!(!page.to_string().contains(&format!("\"{mid}\"")), "{page}");
            pages.push((name, page));
        }
        let entries = module
            .call(
                &provider(&binding),
                "session.entries",
                json!({"select": {"by": "after"}, "detail": "full"}),
            )
            .await;
        crate::runner::stopped_usage_samples::assert_numbers_agree(
            &request["contents"].to_string(),
            &entries,
        );
        if at == 0 {
            let events = json!(events);
            let mut samples = vec![
                ("live-events", &events),
                ("next-request", &request),
                ("entries", &entries),
            ];
            samples.extend(pages.iter().map(|(name, page)| (*name, page)));
            crate::runner::stopped_usage_samples::record_stopped_reply(
                "antigravity",
                &rig.root,
                &samples,
            );
        }
        assert_unmentioned(&entries.to_string());
        let ordinals: Vec<u64> = entries["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["ordinal"].as_u64().unwrap())
            .collect();
        let wanted: Vec<u64> = (ordinals[0]..ordinals[0] + ordinals.len() as u64).collect();
        assert_eq!(ordinals, wanted, "{entries}");
        if at == 1 {
            // After a restart the agent's journal is read afresh.
            module.stop().await;
            module = rig.start().await;
            module.runner.set_resume_after_restart(false);
            crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
        }
    }
    module.stop().await;
}

/// The module goes away after the stop and before the agent has written the reply down as
/// stopped. The next module finds it half written, and leaves it out all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_stopped_reply_found_after_a_restart_is_left_out() {
    let rig = Rig::new();
    let binding = rig.binding();
    let life = restart::Life::start(&rig, None).await;
    let run = life
        .module
        .start_run(&binding, "stop", "ANTIGRAVITY_HOLD")
        .await;
    held(&rig).await;
    // The stop is recorded, and the module dies before the agent hears of it.
    life.module
        .runner
        .request_stop_for_test(&binding.session_ref().unwrap(), run.as_str().unwrap());
    let life = life.cut(&rig, &binding, restart::How::Crash, None).await;
    let module = &life.module;
    let from = rig.requests().len();
    let next = module
        .start_run(&binding, "next", "ANTIGRAVITY_another way")
        .await;
    let status = settle(&module.runner, &binding, &next, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    let page = module
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    assert_unmentioned(&page.to_string());
    for request in planners_from(&rig, from) {
        assert_unmentioned(&request["contents"].to_string());
    }
    life.stop().await;
}

/// A chat with a stopped reply that a version before the rule stored: it stays, and later
/// requests repeat what went out before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_stopped_reply_stored_before_the_rule_stays_as_it_was() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let reference = binding.session_ref().unwrap();
    KEEPS_STOPPED_REPLIES
        .lock()
        .unwrap()
        .insert(reference.clone());
    let run = module.start_run(&binding, "stop", "ANTIGRAVITY_HOLD").await;
    held(&rig).await;
    module
        .call(&binding, "run.cancel", json!({"run_id": run}))
        .await;
    settle(&module.runner, &binding, &run, 45).await;
    let ask = async |n: u32| {
        let from = rig.requests().len();
        let run = module
            .start_run(
                &binding,
                &format!("ask-{n}"),
                &format!("ANTIGRAVITY_question {n}"),
            )
            .await;
        settle(&module.runner, &binding, &run, 45).await;
        planners_from(&rig, from)[0]["contents"]
            .as_array()
            .unwrap()
            .clone()
    };
    let read = json!({"from_ordinal": 1, "limit": 50});
    let shows = async || {
        let page = module.call(&binding, "session.read", read.clone()).await;
        page.to_string().contains("Held partial")
    };
    assert!(shows().await);
    let earlier = ask(1).await;
    KEEPS_STOPPED_REPLIES.lock().unwrap().remove(&reference);
    let later = ask(2).await;
    assert_eq!(later[..earlier.len()], earlier[..]);
    assert!(shows().await);
    module.stop().await;
}
