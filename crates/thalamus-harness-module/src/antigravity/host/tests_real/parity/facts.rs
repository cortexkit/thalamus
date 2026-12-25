//! What readers learn beside the words: who sent a message, under which id and with which
//! look, and the words themselves while the agent writes them.
use super::*;

async fn page(module: &Module, binding: &Binding, method: &str, params: Value) -> Vec<Value> {
    module.call(binding, method, params).await["messages"]
        .as_array()
        .unwrap()
        .clone()
}

/// The entry of `rows` that a person or module sent as `words`.
fn sent<'a>(rows: &'a [Value], words: &str) -> &'a Value {
    rows.iter()
        .find(|row| {
            row["message"]["parts"][0]["text"] == words
                || (row["row"]["role"] == "user" && row["row"]["text"] == words)
        })
        .unwrap_or_else(|| panic!("no row says {words}: {rows:#?}"))
}

/// Poll `subscription` until `done` holds for the frames so far.
pub(super) async fn follow(
    module: &Module,
    subscription: &mut crate::runner::Subscription,
    frames: &mut Vec<Value>,
    mut done: impl FnMut(&[Value]) -> bool,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    while !done(frames) {
        frames.extend(module.runner.poll_later(subscription).await.unwrap());
        assert!(tokio::time::Instant::now() < deadline, "{frames:#?}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn finished(frames: &[Value], run: &Value) -> bool {
    frames
        .iter()
        .any(|frame| frame["event"]["type"] == "run_finished" && frame["event"]["run_id"] == *run)
}

/// One chat whose system text comes from a provider's default and declares a rich UI stamp.
/// The phone, a successor of the phone and a clock's template each send into it. Every row
/// names its sender and send id, from the moment the message starts; the head tells each
/// caller its own grant; and the run's replies carry the stamp.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_rows_name_their_senders_ids_and_look() {
    use crate::runner::test_datetime as datetime;
    let rig = Rig::new();
    let stamp = json!({"dialect": "1.0",
        "catalog_digest": "2b8cf2a58e69aee8016627e9edd23b5931751dc8aa9a715eb291fa07195f585c"});
    rig.provider
        .rich_ui
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), stamp.clone());
    let module = rig.start().await;
    let owner = rig.binding();
    let phone = as_module(&owner, PHONE);
    let successor = as_module(&owner, "new-phone");

    let mut planned = datetime::plan_with_sender(plan(), "prefrontal-core");
    planned["senders"].as_array_mut().unwrap().extend([
        json!({"module": PHONE, "idle_start": true, "interrupt": true}),
        json!({"module": "new-phone", "idle_start": true, "succeeds": PHONE}),
    ]);
    let text = planned["system_text_items"][0].as_object_mut().unwrap();
    text.remove("preset");
    let open = json!({"send_id": "open", "prompt": "Open the chat.", "plan": planned,
        "model": {"provider": "google", "model": AGENT_MODEL}});
    let undeclared = refused(&module, &owner, "session.send", open.clone()).await;
    assert_eq!(
        undeclared.code, "system_text_preset_required",
        "{undeclared:?}"
    );
    assert!(rig.requests().is_empty());
    rig.provider
        .system_text_default
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    let run = module.start_run_with(&owner, open).await;
    let mut subscription = module
        .runner
        .subscribe(&owner, &json!({"from": "start"}))
        .await
        .unwrap();
    let mut frames = Vec::new();
    follow(&module, &mut subscription, &mut frames, |frames| {
        finished(frames, &run)
    })
    .await;
    assert!(planners_from(&rig, 0)[0]["systemInstruction"]
        .to_string()
        .contains(SYSTEM));
    let started = frames
        .iter()
        .find(|frame| frame["event"]["type"] == "run_started")
        .unwrap();
    assert_eq!(started["event"]["rich_ui"], stamp, "{started}");

    // The phone's row names it as soon as the message starts.
    let words = json!({"send_id": "hello", "prompt": "Words from the phone.",
        "client_message_id": "phone-message-1", "delivery": ["idle_start"]});
    module.call(&phone, "session.send", words.clone()).await;
    let from = frames.len();
    follow(&module, &mut subscription, &mut frames, |frames| {
        frames[from..]
            .iter()
            .any(|frame| frame["event"]["type"] == "message_started")
    })
    .await;
    let mid = frames[from..]
        .iter()
        .find(|frame| frame["event"]["type"] == "message_started")
        .unwrap()["event"]["mid"]
        .clone();
    let rows = page(
        &module,
        &owner,
        "session.history",
        json!({"form": "display"}),
    )
    .await;
    let row = sent(&rows, "Words from the phone.");
    assert_eq!(row["mid"], mid, "{row}");
    assert_eq!(row["row"]["sender"], PHONE, "{row}");
    assert_eq!(row["row"]["client_message_id"], "phone-message-1", "{row}");
    let status = run_of(&module, &phone, &owner, "hello").await;
    assert_eq!(status["state"], "completed", "{status}");

    // The phone's successor reads and repeats the phone's send without sending it twice.
    let first = module.call(&phone, "session.send", words.clone()).await;
    let requests = rig.requests().len();
    let mut retry = words.clone();
    retry.as_object_mut().unwrap().remove("client_message_id");
    assert_eq!(
        refused(&module, &successor, "session.send", retry)
            .await
            .code,
        "send_id_reuse"
    );
    assert_eq!(
        module.call(&successor, "session.send", words).await,
        first,
        "the successor's repeat"
    );
    assert_eq!(
        module
            .call(&successor, "send.status", json!({"send_id": "hello"}))
            .await["run_id"],
        first["run_id"]
    );
    assert_eq!(rig.requests().len(), requests);

    module
        .call(&owner, "session.send", datetime::notice())
        .await;
    let status = run_of(&module, &owner, &owner, "clock-notice").await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        items(planners_from(&rig, 0).last().unwrap())
            .iter()
            .filter(|item| **item == format!("user: {}", "Now: Wed 18 Nov 22:52Z"))
            .count(),
        1
    );

    let all = json!({"from_ordinal": 1, "limit": 100});
    let with = |member: &str| {
        let mut params = all.clone();
        params[member] = json!(true);
        params
    };
    let facts = module
        .call(&owner, "session.read", with("include_display_facts"))
        .await;
    datetime::assert_notice(&facts);
    let facts = facts["messages"].as_array().unwrap();
    for (words, sender, id) in [
        ("Open the chat.", "prefrontal-core", "open"),
        ("Words from the phone.", PHONE, "hello"),
    ] {
        let row = sent(facts, words);
        assert_eq!(
            (&row["sender"], &row["send_id"]),
            (&json!(sender), &json!(id))
        );
    }
    let plain = page(&module, &owner, "session.read", all.clone()).await;
    assert!(plain
        .iter()
        .all(|row| row.get("send_id").is_none() && row.get("rich_ui").is_none()));
    let looks = page(&module, &owner, "session.read", with("include_rich_ui")).await;
    for row in &looks {
        let reply = row["message"]["kind"] == "model";
        assert_eq!(row["rich_ui"] == stamp, reply, "{row}");
    }

    let head = module.call(&owner, "session.head", json!({})).await;
    assert_eq!(head["last_run_rich_ui"], stamp, "{head}");
    assert_eq!(head["sender"]["owner"], true, "{head}");
    let head = module.call(&phone, "session.head", json!({})).await;
    assert_eq!(
        head["sender"],
        json!({"modes": ["tool_result", "steer", "idle_start"], "interrupt": true}),
        "{head}"
    );
    module.stop().await;
}

/// The words readers saw of message `mid`, since the last reset.
fn shown(frames: &[Value], mid: &Value) -> String {
    let mut text = String::new();
    for frame in frames {
        let event = &frame["event"];
        match event["type"].as_str() {
            Some("display_reset") => text.clear(),
            Some("text_delta") if event["mid"] == *mid => {
                text.push_str(event["delta"].as_str().unwrap());
            }
            _ => {}
        }
    }
    text
}

/// A reply streamed in far more pieces than any queue holds reaches a reader whole. The words
/// of a reply that was stopped halfway are withdrawn from the reader and never stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_live_words_are_the_stored_words() {
    let rig = Rig::new();
    let module = rig.start().await;
    let owner = rig.binding();
    let run = module
        .start_run(&owner, "many", "ANTIGRAVITY_MANY_WORDS please")
        .await;
    let mut subscription = module
        .runner
        .subscribe(&owner, &json!({"from": "start"}))
        .await
        .unwrap();
    let mut frames = Vec::new();
    follow(&module, &mut subscription, &mut frames, |frames| {
        finished(frames, &run)
    })
    .await;
    let rows = page(
        &module,
        &owner,
        "session.history",
        json!({"form": "display"}),
    )
    .await;
    let reply = rows
        .iter()
        .find(|row| row["row"]["role"] == "assistant")
        .unwrap();
    let text = reply["row"]["text"].as_str().unwrap();
    assert!(text.ends_with("word 1500."), "{text}");
    assert!(
        !frames
            .iter()
            .any(|frame| frame["event"]["type"] == "display_gap"),
        "a gap"
    );
    // Each stored message is announced: it starts, then it finishes, and it can be read.
    let told: Vec<_> = frames
        .iter()
        .filter_map(|frame| {
            let kind = frame["event"]["type"].as_str()?.strip_prefix("message_")?;
            Some((frame["event"]["mid"].as_str()?, kind))
        })
        .collect();
    let mids: Vec<_> = rows
        .iter()
        .map(|row| row["mid"].as_str().unwrap())
        .collect();
    let expected: Vec<_> = mids
        .iter()
        .flat_map(|mid| [(*mid, "started"), (*mid, "finished")])
        .collect();
    assert_eq!(told, expected);
    let seen = shown(&frames, &reply["mid"]);
    assert_eq!(seen.len(), text.len(), "live: {seen}");
    assert_eq!(seen, text);
    let thought: String = frames
        .iter()
        .filter(|frame| frame["event"]["type"] == "reasoning_delta")
        .map(|frame| frame["event"]["delta"].as_str().unwrap())
        .collect();
    assert_eq!(thought, "Counting comes first.");

    let run = go_on(
        &module,
        &owner,
        "stopped",
        "ANTIGRAVITY_HOLD_THOUGHT please",
    )
    .await;
    rig.held().await;
    let from = frames.len();
    follow(&module, &mut subscription, &mut frames, |frames| {
        frames[from..]
            .iter()
            .any(|frame| frame["event"]["type"] == "text_delta")
    })
    .await;
    let mid = frames[from..]
        .iter()
        .find(|frame| frame["event"]["type"] == "text_delta")
        .unwrap()["event"]["mid"]
        .clone();
    // A reader that comes now gets the answer so far, without the thinking before it.
    let mut late = module
        .runner
        .subscribe(&owner, &json!({"from": "live"}))
        .await
        .unwrap();
    let mut snapshot = Vec::new();
    follow(&module, &mut late, &mut snapshot, |frames| {
        !shown(frames, &mid).is_empty()
    })
    .await;
    assert_eq!(shown(&snapshot, &mid), "Held partial response.");
    module
        .call(&owner, "run.cancel", json!({"run_id": run}))
        .await;
    follow(&module, &mut subscription, &mut frames, |frames| {
        finished(frames, &run)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    frames.extend(module.runner.poll_later(&mut subscription).await.unwrap());
    let rows = page(
        &module,
        &owner,
        "session.history",
        json!({"form": "display"}),
    )
    .await;
    // The unfinished answer of a stopped run is no message of the chat, and a reader that
    // watched it is told to drop its words.
    assert!(rows.iter().all(|row| row["mid"] != mid), "{rows:?}");
    let events: Vec<_> = frames[from..]
        .iter()
        .map(|frame| frame["event"].clone())
        .collect();
    crate::runner_tests::assert_withdrawn_before_its_end(&events, &run, mid.as_str().unwrap());
    module.stop().await;
}
