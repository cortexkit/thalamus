use super::*;
use crate::runner::tests_reply_method::{capture, method_plan, wire};

async fn queue(f: &Fixture, generation: u64, method: Option<&str>, stamp: Option<char>) {
    set_stamp(f, stamp);
    f.provider.texts.lock().unwrap().insert(
        "prefrontal-core".into(),
        format!("System text generation {generation}"),
    );
    let accepted = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": method_plan(without_bash(), method),
                "policy": rungs::ON_HISTORY_REBUILD, "generation": generation}),
        )
        .await
        .unwrap();
    assert_eq!(accepted["accepted_generation"], generation, "{accepted}");
}

#[tokio::test]
async fn reply_method_and_end_word_without_a_surface_change_wait_for_the_next_run() {
    let f = fixture();
    let admitted = method_plan(worker_plan(), Some("say"));
    let run = active(&f, admitted.clone()).await;
    let mut next = method_plan(admitted.clone(), Some("text"));
    next["turn_end_word"] = json!("sent");
    assert_ne!(
        crate::runner::plan::identity(admitted.as_object().unwrap()).unwrap(),
        crate::runner::plan::identity(next.as_object().unwrap()).unwrap()
    );
    let before = super::super::super::surface(&run.session(&f));
    refresh(&f, next, rungs::ON_HISTORY_REBUILD).await;
    run.waits(&f).await;
    let session = run.session(&f);
    assert_eq!(
        session.change.pending.as_ref().unwrap().reply_method,
        Some(crate::runner::reply_method::ReplyMethod::Text)
    );
    assert_eq!(
        session.reply_method,
        Some(crate::runner::reply_method::ReplyMethod::Say)
    );
    assert!(session.change.notes.is_empty());
    assert_eq!(super::super::super::surface(&session), before);
    assert!(!replay(&f)
        .await
        .iter()
        .any(|frame| frame["event"]["type"] == "reply_method_changed"));
}

#[tokio::test]
async fn reply_method_mid_run_change_and_clear_at_the_cursor_without_rewriting_rows() {
    use crate::bridge::shim_v4::{EventBatch, WindowIngest};

    let mut f = fixture();
    set_stamp(&f, Some('a'));
    f.host.held.store(true, Ordering::SeqCst);
    let run = active(&f, method_plan(worker_plan(), Some("say"))).await;
    queue(&f, 1, Some("text"), Some('b')).await;
    let plan = f
        .call(&owner(), "session.plan_view", json!({}))
        .await
        .unwrap();
    assert_eq!(plan["reply_method"], "say");
    assert_eq!(plan["pending"]["generation"], 1);
    capture("opencode2-mid-run-plan-pending.json", &plan);

    let mut subscriber = f
        .runner
        .subscribe(&owner(), &json!({"from":"start"}))
        .await
        .unwrap();
    let mut live = f.runner.poll(&mut subscriber).unwrap();
    let stalled = f.runner.poll_across_write_for_test(&mut subscriber, async {
        assert_eq!(apply(&f, &run, STEP).await.unwrap().generation, 1);
        let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
        assert_eq!(head["last_run_reply_method"], "text", "{head}");
        capture("opencode2-head-gap-after-apply.json", &head);
        let old = f.call(&owner(), "session.read", json!({"include_reply_method": true})).await.unwrap();
        assert_eq!(old["messages"].as_array().unwrap().last().unwrap()["reply_method"], "say");

        let mut attached = f.runner.subscribe(&owner(), &json!({"from": head["head"]})).await.unwrap();
        f.runner.events(&run.reference, EventBatch { gap: false, batch: vec![
            json!({"kind":"control","event":{"type":"message_started","mid":SECOND}}),
            json!({"kind":"display","event":{"type":"text_delta","mid":SECOND,"part":"0","delta":"next words"}}),
        ] }).await.unwrap();
        let frames = f.runner.poll(&mut attached).unwrap();
        assert!(frames.iter().any(|frame| frame["event"]["delta"] == "next words"));
        assert!(!frames.iter().any(|frame| frame["event"]["type"] == "reply_method_changed"));
        capture("opencode2-attach-in-gap.json", &json!({"head":head,"frames":frames}));
    }).await;
    assert!(
        stalled.is_empty(),
        "the stale page must not drain later words: {stalled:?}"
    );
    let live_next = f.runner.poll(&mut subscriber).unwrap();
    let at = |kind| {
        live_next
            .iter()
            .position(|f| f["event"]["type"] == kind)
            .unwrap()
    };
    assert!(at("rich_ui_changed") < at("reply_method_changed"));
    assert!(at("reply_method_changed") < at("message_started"));
    assert!(at("message_started") < at("text_delta"));
    live.extend(live_next);
    step(&f, &run, SECOND).await;

    queue(&f, 2, None, None).await;
    f.runner.stop_at(&run.reference, AFTER_MID_RUN_WRITE);
    assert!(f
        .runner
        .apply_mid_run(&run.reference, &run.run, SECOND, Riding::History)
        .await
        .is_err());
    f.restart();
    f.runner.background_recovery().await;
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(head["last_run_state"]["run_id"], run.run);
    assert!(head.get("last_run_reply_method").is_none(), "{head}");
    capture("opencode2-head-gap-after-restart-clear.json", &head);
    step(&f, &run, THIRD).await;
    f.host.answer(&f.host.only(), "final words after clear");
    f.observe(&run.reference).await;

    let plain = wire(&f, &owner(), "session.read", json!({"limit":100})).await;
    let read = f
        .call(
            &owner(),
            "session.read",
            json!({"limit":100,"include_reply_method":true}),
        )
        .await
        .unwrap();
    let history = f
        .call(
            &owner(),
            "session.history",
            json!({"form":"display","limit":100}),
        )
        .await
        .unwrap();
    for (mid, expected) in [(STEP, Some("say")), (SECOND, Some("text")), (THIRD, None)] {
        let entry = read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["mid"] == mid)
            .unwrap();
        assert_eq!(
            entry.get("reply_method").and_then(Value::as_str),
            expected,
            "{entry}"
        );
        let entry = history["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["mid"] == mid)
            .unwrap();
        assert_eq!(
            entry["row"].get("reply_method").and_then(Value::as_str),
            expected,
            "{entry}"
        );
    }
    let frames = replay(&f).await;
    let changes: Vec<_> = frames
        .iter()
        .filter_map(|f| {
            (f["event"]["type"] == "reply_method_changed").then_some(&f["event"]["reply_method"])
        })
        .collect();
    assert_eq!(changes, [&json!("text"), &Value::Null]);
    assert_eq!(
        frames
            .iter()
            .find(|f| f["event"]["type"] == "run_started")
            .unwrap()["event"]["reply_method"],
        "say"
    );
    capture("opencode2-mid-run-live-apply.json", &json!(live));
    capture("opencode2-mid-run-replay-after-clear.json", &json!(frames));
    capture(
        "opencode2-mid-run-read-plain.json",
        &serde_json::from_str(&plain).unwrap(),
    );
    capture("opencode2-mid-run-read-opt-in.json", &read);
    capture("opencode2-mid-run-history-display.json", &history);
    capture(
        "opencode2-mid-run-head-ended.json",
        &f.call(&owner(), "session.head", json!({})).await.unwrap(),
    );
}

#[tokio::test]
async fn turn_end_stamp_mid_run_changes_the_next_step_and_head() {
    use crate::runner::tests_turn_end_stamp::sample;

    let mut f = fixture();
    f.runner.set_turn_end_stamps(true);
    f.host.held.store(true, Ordering::SeqCst);
    let mut first = method_plan(worker_plan(), Some("say"));
    first["turn_end_word"] = json!("sent");
    let run = active(&f, first).await;
    f.provider.texts.lock().unwrap().insert(
        "prefrontal-core".into(),
        "The next step answers in text.".into(),
    );
    let pending = method_plan(without_bash(), Some("text"));
    refresh(&f, pending, rungs::ON_HISTORY_REBUILD).await;
    let before = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(
        before["plan_reply"],
        json!({"reply_method":"say","turn_end_word":"sent"})
    );
    assert_eq!(apply(&f, &run, STEP).await.unwrap().generation, 1);
    let after = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(
        after["plan_reply"],
        json!({"reply_method":"text","turn_end_word":null})
    );
    for member in ["history_version", "updated_at"] {
        assert!(before.get(member).is_some());
        assert_eq!(before[member], after[member], "{member}");
    }
    f.restart();
    f.runner.set_turn_end_stamps(true);
    f.runner.background_recovery().await;
    step(&f, &run, SECOND).await;
    f.host
        .answer(&f.host.only(), "Final words after the apply.");
    f.observe(&run.reference).await;

    let page = f
        .call(
            &owner(),
            "session.read",
            json!({"include_turn_end_word":true}),
        )
        .await
        .unwrap();
    let rows = page["messages"].as_array().unwrap();
    let word = |mid| {
        rows.iter()
            .find(|row| row["mid"] == mid)
            .unwrap()
            .get("turn_end_word")
    };
    assert_eq!(word(STEP), Some(&json!("sent")));
    assert_eq!(word(SECOND), Some(&Value::Null));
    let frames = replay(&f).await;
    let changes: Vec<_> = frames
        .iter()
        .filter(|frame| frame["event"]["type"] == "turn_end_word_changed")
        .collect();
    assert_eq!(changes.len(), 1, "{frames:#?}");
    let changed = &changes[0]["event"];
    assert_eq!(changed.get("turn_end_word"), Some(&Value::Null));
    cortexkit_role_llm_runner::live::LiveEvent::decode_strict(changed).unwrap();
    sample(
        "mid-run.json",
        &json!({"head_before":before,"head_after":after,"read":page,"word_changed":changed}),
    );

    f.runner.set_turn_end_stamps(false);
    assert!(!replay(&f)
        .await
        .iter()
        .any(|frame| frame["event"]["type"] == "turn_end_word_changed"));
}
