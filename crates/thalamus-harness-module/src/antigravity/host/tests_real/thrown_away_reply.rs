//! Antigravity: replies the agent stores and never sends again. It throws a reply away whose
//! end it doesn't accept, tells the model so in an item of its own and asks once more; a
//! reply cut by a stop stays behind in the same way. A reply past the output limit with words
//! in it was such a one until the gateway let the agent keep it (`parity/send_limits.rs`), and
//! older chats still hold some.
use super::*;

/// The turns after such replies run, before and after a view and a module restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_goes_on_after_a_reply_it_threw_away() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let rig = Rig::new();
    let mut module = rig.start().await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let binding = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});

    for (id, prompt) in [
        ("first", "ANTIGRAVITY_TOOL_CASE one"),
        ("long", "ANTIGRAVITY_THROWN_AWAY"),
        ("after-long", "ANTIGRAVITY_AFTER_LONG"),
    ] {
        let run = module
            .start_run_planned(&binding, id, prompt, managed.clone())
            .await;
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "completed", "{id}: {status}");
    }
    let sent = planners_from(&rig, 0);
    let again = &sent[sent.len() - 2]["contents"];
    let note = again.as_array().unwrap().last().unwrap();
    assert!(
        note["parts"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("Error: A response attempt was discarded"),
        "{again}"
    );

    // A reply stopped in the middle of its text.
    let stopped = module
        .start_run_planned(&binding, "stopped", "ANTIGRAVITY_HOLD", managed.clone())
        .await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while !rig.out.join("held").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the reply never started");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let cancel = module
        .call(&binding, "run.cancel", json!({"run_id": stopped}))
        .await;
    assert_eq!(cancel, "ack");
    let status = settle(&module.runner, &binding, &stopped, 45).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    std::fs::write(rig.out.join("release"), "").unwrap();

    for (at, id) in ["second", "third", "fourth"].into_iter().enumerate() {
        match at {
            1 => {
                let view = View::seal(
                    1,
                    vec![Edit::new(
                        1,
                        EditOp::Insert {
                            at: InsertAt::Start,
                            message: InsertedMessage::new(
                                "head-1",
                                Role::User,
                                vec!["HEAD_SUMMARY".into()],
                            ),
                        },
                    )],
                );
                let accepted = module
                    .call(
                        &provider(&binding),
                        "session.apply_view",
                        json!({"view": view}),
                    )
                    .await;
                assert_eq!(accepted["answer"], "accepted", "{accepted}");
            }
            2 => {
                module.stop().await;
                module = rig.start().await;
                crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
            }
            _ => {}
        }
        let from = rig.requests().len();
        let run = module
            .start_run_planned(&binding, id, &format!("ANTIGRAVITY_{id}"), managed.clone())
            .await;
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "completed", "{id}: {status}");
        let request = planners_from(&rig, from)[0]["contents"].to_string();
        assert!(!request.contains("An endless answer"), "{id}: {request}");
        assert!(!request.contains("Held partial"), "{id}: {request}");
        assert_eq!(
            request.matches("A response attempt was discarded").count(),
            1,
            "{id}: {request}"
        );
    }
    module.stop().await;
}

/// Every message `value` names with its number.
fn numbered(value: &Value) -> std::collections::BTreeMap<String, u64> {
    let mut found = std::collections::BTreeMap::new();
    let mut open = vec![value];
    while let Some(value) = open.pop() {
        let name = value["mid"].as_str().or_else(|| value["id"].as_str());
        if let (Some(name), Some(ordinal)) = (name, value["ordinal"].as_u64()) {
            assert_eq!(*found.entry(name.to_owned()).or_insert(ordinal), ordinal);
        }
        match value {
            Value::Array(items) => open.extend(items),
            Value::Object(members) => open.extend(members.values()),
            _ => {}
        }
    }
    found
}

/// No reader is served a reply the agent threw away. A live one gets its words as they come
/// and then a reset, and the numbers of the later messages are the same live, in every read
/// and after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_takes_back_a_reply_it_threw_away() {
    let rig = Rig::new();
    let mut module = rig.start().await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let binding = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let first = module
        .start_run_planned(&binding, "first", "Hello.", managed.clone())
        .await;
    let status = settle(&module.runner, &binding, &first, 45).await;
    assert_eq!(status["state"], "completed", "{status}");

    let mut subscription = module.runner.subscribe(&binding, &json!({})).await.unwrap();
    let mut frames: Vec<Value> = Vec::new();
    // The numbers a reader is given while the turns run: the feed itself carries none.
    let mut live = std::collections::BTreeMap::new();
    let all = json!({"from_ordinal": 1, "limit": 50});
    for (id, prompt) in [
        ("long", "ANTIGRAVITY_THROWN_AWAY"),
        ("after", "ANTIGRAVITY_TOOL_CASE after"),
    ] {
        let run = module
            .start_run_planned(&binding, id, prompt, managed.clone())
            .await;
        tokio::time::timeout(Duration::from_secs(45), async {
            while !frames.iter().any(|frame| {
                frame["event"]["type"] == "run_finished" && frame["event"]["run_id"] == run
            }) {
                frames.extend(module.runner.poll_later(&mut subscription).await.unwrap());
                let read = module.call(&binding, "session.read", all.clone()).await;
                for (mid, ordinal) in numbered(&read) {
                    let known = *live.entry(mid.clone()).or_insert(ordinal);
                    assert_eq!(known, ordinal, "{mid} moved");
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{id} never finished: {frames:#?}"));
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "completed", "{id}: {status}");
    }
    drop(subscription);

    let position = |wanted: &dyn Fn(&Value) -> bool| frames.iter().position(wanted);
    let says = |frame: &Value, words: &str| {
        frame["event"]["delta"]
            .as_str()
            .is_some_and(|delta| delta.contains(words))
    };
    let thrown = position(&|frame| says(frame, "An endless answer"))
        .unwrap_or_else(|| panic!("the reply never streamed: {frames:#?}"));
    let mid = &frames[thrown]["event"]["mid"];
    let answer = position(&|frame| says(frame, "Stand-in final response."))
        .unwrap_or_else(|| panic!("no answer: {frames:#?}"));
    let reset = frames[thrown..answer]
        .iter()
        .position(|frame| frame["event"]["type"] == "display_reset")
        .unwrap_or_else(|| panic!("the words stay: {frames:#?}"));
    assert!(
        frames[thrown + reset..]
            .iter()
            .all(|frame| frame["event"]["mid"] != *mid),
        "{frames:#?}"
    );

    let mut reads = Vec::new();
    for restarted in [false, true] {
        if restarted {
            module.stop().await;
            module = rig.start().await;
            crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
            module.runner.background_recovery().await;
        }
        let read = module.call(&binding, "session.read", all.clone()).await;
        let entries = module
            .call(
                &provider(&binding),
                "session.entries",
                json!({"select": {"by": "after"}, "detail": "full"}),
            )
            .await;
        for (name, page) in [("session.read", read), ("session.entries", entries)] {
            let text = page.to_string();
            assert!(text.contains("ANTIGRAVITY_THROWN_AWAY"), "{name}: {text}");
            assert!(!text.contains("An endless answer"), "{name}: {text}");
            assert!(!text.contains(&format!("{mid}")), "{name}: {text}");
            reads.push((name, restarted, numbered(&page)));
        }
    }
    let (_, _, full) = &reads[1];
    assert!(live.len() >= 6, "{live:?}");
    let numbers: Vec<u64> = (1..=full.len() as u64).collect();
    let mut given: Vec<u64> = full.values().copied().collect();
    given.sort_unstable();
    assert_eq!(given, numbers, "a number is missing: {full:?}");
    for (mid, ordinal) in &live {
        assert_eq!(full.get(mid), Some(ordinal), "{mid}: {live:?} {full:?}");
    }
    for (name, restarted, numbers) in &reads {
        assert!(!numbers.is_empty(), "{name} has no numbers");
        for (mid, ordinal) in numbers {
            assert_eq!(full.get(mid), Some(ordinal), "{name} {restarted}: {mid}");
        }
        assert_eq!(numbers.len(), full.len(), "{name} {restarted}");
    }
    module.stop().await;
}
