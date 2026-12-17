use super::*;

const SECOND: &str = "second-model-reply";
const THIRD: &str = "third-model-reply";
const FOURTH: &str = "fourth-model-reply";

fn stamp(digit: char) -> Value {
    json!({"dialect": "1.0", "catalog_digest": digit.to_string().repeat(64)})
}

fn set_stamp(f: &Fixture, next: Option<char>) {
    let mut stamps = f.provider.rich_ui.lock().unwrap();
    stamps.clear();
    if let Some(digit) = next {
        stamps.insert("prefrontal-core".into(), stamp(digit));
    }
}

async fn pending(f: &Fixture, generation: u64, next: Option<char>) {
    set_stamp(f, next);
    f.provider.texts.lock().unwrap().insert(
        "prefrontal-core".into(),
        format!("System text generation {generation}"),
    );
    let accepted = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": without_bash(), "policy": rungs::ON_HISTORY_REBUILD, "generation": generation}),
        )
        .await
        .unwrap();
    assert_eq!(accepted["accepted_generation"], generation, "{accepted}");
    assert_eq!(accepted["run_in_progress"], true, "{accepted}");
}

async fn apply(f: &Fixture, run: &Active, anchor: &str) -> Option<MidRunApplied> {
    f.runner
        .apply_mid_run(&run.reference, &run.run, anchor, Riding::History)
        .await
        .unwrap()
}

async fn step(f: &Fixture, run: &Active, mid: &str) {
    let at = f.clock.fetch_add(1, Ordering::SeqCst) + 1;
    f.host.push(
        json!({"id": mid, "type": "assistant", "finish": "tool-calls",
        "time": {"created": at, "completed": at}, "content": [{"type": "text", "text": mid},
        {"type": "tool", "id": format!("call-{mid}"), "name": "read",
        "state": {"status": "running", "input": {"path": "synthetic.txt"}}}]}),
    );
    f.observe(&run.reference).await;
}

async fn assert_head(f: &Fixture, run: &Active, expected: Option<Value>) {
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(head["last_run_state"]["run_id"], run.run, "{head}");
    assert_eq!(head.get("last_run_rich_ui"), expected.as_ref(), "{head}");
}

async fn assert_rows(f: &Fixture, expected: &[(&str, Option<Value>)]) {
    let history = f
        .call(
            &owner(),
            "session.history",
            json!({"form": "display", "limit": 100}),
        )
        .await
        .unwrap();
    let read = |params| async { f.call(&owner(), "session.read", params).await.unwrap() };
    let inline = read(json!({"from_ordinal": 1, "limit": 100, "include_rich_ui": true})).await;
    let descriptors = read(
        json!({"from_ordinal": 1, "limit": 100, "include_rich_ui": true,
        "media": "descriptors"}),
    )
    .await;
    let plain = read(json!({"from_ordinal": 1, "limit": 100})).await;
    let mut stripped = inline.clone();
    for entry in stripped["messages"].as_array_mut().unwrap() {
        entry.as_object_mut().unwrap().remove("rich_ui");
    }
    assert_eq!(
        stripped, plain,
        "the opt-in changes only rich_ui beside the body"
    );
    for (mid, stamp) in expected {
        let displayed = history["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == *mid)
            .unwrap_or_else(|| panic!("missing {mid}: {history}"));
        assert_eq!(
            displayed["row"].get("rich_ui"),
            stamp.as_ref(),
            "{displayed}"
        );
        for reply in [&inline, &descriptors] {
            let entry = reply["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["mid"] == *mid)
                .unwrap_or_else(|| panic!("missing {mid}: {reply}"));
            assert_eq!(entry.get("rich_ui"), stamp.as_ref(), "{entry}");
        }
    }
}

async fn replay(f: &Fixture) -> Vec<Value> {
    let mut sub = f
        .runner
        .subscribe(&owner(), &json!({"from": "start"}))
        .await
        .unwrap();
    f.runner.poll(&mut sub).unwrap()
}

fn changes(frames: &[Value]) -> Vec<Value> {
    frames
        .iter()
        .filter(|frame| frame["event"]["type"] == "rich_ui_changed")
        .map(|frame| {
            use cortexkit_role_llm_runner::live::LiveEvent;
            assert_eq!(frame["kind"], "control");
            assert!(frame["cursor"].is_object(), "{frame}");
            let LiveEvent::RichUiChanged(typed) =
                LiveEvent::decode_strict(&frame["event"]).unwrap()
            else {
                panic!("not a stamp change: {frame}");
            };
            assert_eq!(frame["event"].get("rich_ui"), Some(&json!(typed.rich_ui)));
            frame["event"]["rich_ui"].clone()
        })
        .collect()
}

#[tokio::test]
async fn mid_run_rich_ui_uses_each_step_stamp_and_clears_it_explicitly() {
    let f = fixture();
    set_stamp(&f, Some('a'));
    let run = active(&f, worker_plan()).await;
    assert_head(&f, &run, Some(stamp('a'))).await;
    assert_rows(&f, &[(STEP, Some(stamp('a')))]).await;
    assert!(changes(&replay(&f).await).is_empty());

    pending(&f, 1, Some('b')).await;
    assert_eq!(
        apply(&f, &run, STEP)
            .await
            .expect("stamped plan applies")
            .generation,
        1
    );
    assert_head(&f, &run, Some(stamp('b'))).await;
    step(&f, &run, SECOND).await;

    pending(&f, 2, Some('b')).await;
    assert_eq!(
        apply(&f, &run, SECOND)
            .await
            .expect("same-stamp plan applies")
            .generation,
        2
    );
    step(&f, &run, THIRD).await;

    pending(&f, 3, None).await;
    assert_eq!(
        apply(&f, &run, THIRD)
            .await
            .expect("unstamped plan applies")
            .generation,
        3
    );
    assert_head(&f, &run, None).await;
    step(&f, &run, FOURTH).await;
    assert_rows(
        &f,
        &[
            (STEP, Some(stamp('a'))),
            (SECOND, Some(stamp('b'))),
            (THIRD, Some(stamp('b'))),
            (FOURTH, None),
        ],
    )
    .await;
    let frames = replay(&f).await;
    let started = frames
        .iter()
        .find(|frame| frame["event"]["type"] == "run_started")
        .unwrap();
    assert_eq!(started["event"]["rich_ui"], stamp('a'));
    assert_eq!(changes(&frames), [stamp('b'), Value::Null]);
}

#[tokio::test]
async fn mid_run_rich_ui_control_precedes_words_when_a_poll_races_the_apply() {
    use crate::bridge::shim_v4::{EventBatch, WindowIngest};

    let f = fixture();
    let run = active(&f, worker_plan()).await;
    pending(&f, 1, Some('a')).await;
    let last = f.runner.store.last_cursor(&run.reference).unwrap().unwrap();
    let mut sub = f
        .runner
        .subscribe(&owner(), &json!({"from": last.to_head()}))
        .await
        .unwrap();
    let stale = f
        .runner
        .poll_across_write_for_test(&mut sub, async {
            apply(&f, &run, STEP).await.expect("adding a stamp applies");
            f.runner.events(&run.reference, EventBatch { gap: false, batch: vec![
            json!({"kind": "control", "event": {"type": "message_started", "mid": SECOND}}),
            json!({"kind": "display", "event": {"type": "text_delta", "mid": SECOND,
                "part": "0", "delta": "next step"}}),
        ] }).await.unwrap();
        })
        .await;
    assert!(
        stale.is_empty(),
        "the stale control page must not drain later words: {stale:?}"
    );
    let frames = f.runner.poll(&mut sub).unwrap();
    assert_eq!(changes(&frames), [stamp('a')]);
    let stamp_at = frames
        .iter()
        .position(|f| f["event"]["type"] == "rich_ui_changed")
        .unwrap();
    let started_at = frames
        .iter()
        .position(|f| f["event"]["type"] == "message_started" && f["event"]["mid"] == SECOND)
        .unwrap();
    let words_at = frames
        .iter()
        .position(|f| f["event"]["delta"] == "next step")
        .unwrap();
    assert!(stamp_at < started_at && started_at < words_at, "{frames:?}");
}

async fn restart_at(f: &mut Fixture, seam: &'static str) -> Active {
    set_stamp(f, Some('a'));
    f.host.held.store(true, Ordering::SeqCst);
    let run = active(f, worker_plan()).await;
    pending(f, 1, Some('b')).await;
    f.runner.stop_at(&run.reference, seam);
    assert!(
        run.try_apply(f, Riding::History).await.is_err(),
        "did not reach {seam}"
    );
    f.restart();
    f.runner.background_recovery().await;
    run
}

#[tokio::test]
async fn mid_run_rich_ui_restart_before_write_keeps_the_old_stamp_until_retry() {
    let mut f = fixture();
    let run = restart_at(&mut f, BEFORE_MID_RUN_WRITE).await;
    assert_eq!(run.session(&f).baseline.applied_generation, 0);
    assert_head(&f, &run, Some(stamp('a'))).await;
    assert_rows(&f, &[(STEP, Some(stamp('a')))]).await;
    assert!(changes(&replay(&f).await).is_empty());
    assert_eq!(
        apply(&f, &run, STEP)
            .await
            .expect("retry applies at the same step")
            .generation,
        1
    );
    assert_eq!(run.applied_events(&f)[0]["step"], STEP);
    step(&f, &run, SECOND).await;
    assert_rows(&f, &[(STEP, Some(stamp('a'))), (SECOND, Some(stamp('b')))]).await;
    assert_eq!(changes(&replay(&f).await), [stamp('b')]);
}

#[tokio::test]
async fn mid_run_rich_ui_restart_after_write_keeps_both_stamps_without_reapply() {
    let mut f = fixture();
    let run = restart_at(&mut f, AFTER_MID_RUN_WRITE).await;
    assert_eq!(run.session(&f).baseline.applied_generation, 1);
    assert_head(&f, &run, Some(stamp('b'))).await;
    assert_rows(&f, &[(STEP, Some(stamp('a')))]).await;
    assert!(apply(&f, &run, STEP).await.is_none());
    step(&f, &run, SECOND).await;
    assert_rows(&f, &[(STEP, Some(stamp('a'))), (SECOND, Some(stamp('b')))]).await;
    let applied = run.applied_events(&f);
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0]["step"], STEP);
    assert_eq!(changes(&replay(&f).await), [stamp('b')]);
}

#[cfg(feature = "test-support")]
mod reply_method;
