//! The live lane, durable replay, and finished-window recovery use the public attach path.
use super::*;
use crate::bridge::shim_v4::{Batch, EventBatch, Message, WindowIngest};

async fn active() -> Fixture {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "live"))
        .await
        .unwrap();
    f
}
fn info() -> Value {
    json!({"id":"answer","role":"assistant","time":{"created":10}})
}
fn updated(info: Value) -> Value {
    json!({"type":"message.updated","properties":{"info":info}})
}
fn part(kind: &str, id: &str, text: &str) -> Value {
    json!({"type":"message.part.updated","properties":{"part":{"messageID":"answer","id":id,"type":kind,"text":text}}})
}
fn delta(id: &str, text: &str) -> Value {
    json!({"type":"message.part.delta","properties":{"messageID":"answer","partID":id,"field":"text","delta":text}})
}
async fn events(f: &Fixture, batch: Vec<Value>, gap: bool) {
    f.runner
        .events(&owner().session_ref().unwrap(), EventBatch { batch, gap })
        .await
        .unwrap();
}
async fn finished(f: &Fixture, message: Value) {
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    f.runner
        .batch(
            &key,
            Batch {
                lineage: session.lineage,
                base: None,
                steps: vec![],
                refusal: None,
                resync: None,
                messages: vec![Message {
                    mid: message["info"]["id"].as_str().unwrap().into(),
                    digest: store::transcript::digest(&message),
                    model_digest: None,
                    message,
                    tags: vec![],
                    live: false,
                    point_read: false,
                    tag_rendered: Some(false),
                }],
            },
        )
        .await
        .unwrap();
}
fn names(frames: &[Value]) -> Vec<&str> {
    frames
        .iter()
        .filter_map(|f| f["event"]["type"].as_str())
        .collect()
}

fn assert_contract_frames(frames: &[Value]) {
    use cortexkit_role_llm_runner::{live::LiveEvent, subscribe::SubscribeEvent};
    for frame in frames {
        let envelope: SubscribeEvent = serde_json::from_value(frame.clone()).unwrap();
        assert_eq!(envelope.cursor.is_some(), envelope.kind == "control");
        if let Some(event) = frame.get("event") {
            let strict = LiveEvent::decode_strict(event).unwrap();
            assert_eq!(envelope.live_event(), Some(strict));
        } else {
            assert!(frame["runner_event"].is_string());
        }
    }
}

#[tokio::test]
async fn attach_replays_reset_then_coalesced_deltas() {
    let f = active().await;
    events(
        &f,
        vec![
            updated(info()),
            part("reasoning", "thought", ""),
            delta("thought", "think "),
            delta("thought", "twice"),
        ],
        false,
    )
    .await;
    let mut live = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    let frames = f.runner.poll(&mut live).unwrap();
    assert_eq!(names(&frames), ["display_reset", "reasoning_delta"]);
    assert_eq!(frames[1]["event"]["delta"], "think twice");
    assert_eq!(frames[1]["event"]["mid"], "answer");
    assert_eq!(frames[1]["event"]["part"], "thought");
    assert_eq!(
        (frames[0]["seq"].as_u64(), frames[1]["seq"].as_u64()),
        (Some(1), Some(2))
    );
    events(&f, vec![delta("thought", " more")], false).await;
    let frames = f.runner.poll(&mut live).unwrap();
    assert_eq!(frames[0]["seq"], 3);
    assert_eq!(frames[0]["event"]["delta"], " more");
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert!(
        !page.to_string().contains("think twice"),
        "history exposed an unfinished message"
    );
}

#[tokio::test]
async fn controls_and_display_share_one_sequence_and_gap_is_detectable() {
    let f = active().await;
    let mut live = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    events(
        &f,
        vec![
            updated(info()),
            part("text", "text", ""),
            delta("text", "hello"),
        ],
        true,
    )
    .await;
    let frames = f.runner.poll(&mut live).unwrap();
    assert_eq!(
        names(&frames),
        ["message_started", "display_gap", "text_delta"]
    );
    assert!(frames[0].get("cursor").is_some());
    assert!(frames[1].get("cursor").is_none());
    assert_eq!(frames[1]["event"]["dropped"], 1);
    for (i, frame) in frames.iter().enumerate() {
        assert_eq!(frame["seq"], i + 1);
    }
}

#[tokio::test]
async fn events_before_first_window_open_keep_their_control_identity() {
    let f = active().await;
    let key = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&key, |tx| tx.put_transport(&json!({})))
        .unwrap();
    let mut live = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    events(&f, vec![updated(info())], false).await;
    f.runner.window_state(&key, None).unwrap();
    f.runner.prepare_window(&key).await.unwrap();
    events(&f, vec![updated(info())], false).await;
    let frames = f.runner.poll(&mut live).unwrap();
    assert_eq!(
        names(&frames)
            .iter()
            .filter(|name| **name == "message_started")
            .count(),
        1,
        "{frames:?}"
    );
}

#[tokio::test]
async fn finished_batches_reconstruct_missing_hook_controls() {
    let f = active().await;
    let mut live = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    // All hook controls were lost. The finished batch is still authoritative.
    let message = json!({"info":{"id":"answer","role":"assistant","time":{"created":10,"completed":30},"finish":"stop"},
        "parts":[{"id":"call","type":"tool","tool":"read","callID":"native-call","state":{"status":"completed","input":{"path":"a"},"output":"ok","time":{"start":12,"end":20}}}]});
    finished(&f, message).await;
    let frames = f.runner.poll(&mut live).unwrap();
    let lifecycle: Vec<_> = frames
        .iter()
        .filter(|frame| frame["kind"] == "control")
        .filter_map(|frame| frame["event"]["type"].as_str())
        .filter(|name| !name.starts_with("run_"))
        .collect();
    assert_eq!(
        lifecycle,
        [
            "message_started",
            "tool_started",
            "tool_finished",
            "message_finished"
        ]
    );
    assert_eq!(frames[1]["event"]["tool_call_id"], "native-call");
    assert_eq!(frames[1]["event"]["started_at"], 12);
    assert_eq!(frames[2]["event"]["finished_at"], 20);
    assert!(frames
        .iter()
        .find(|f| f["event"]["type"] == "message_finished")
        .unwrap()["ordinal"]
        .is_number());
}

#[tokio::test]
async fn finished_ingestion_resets_display_before_delayed_event_posts() {
    let f = active().await;
    let mut live = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    events(&f, vec![updated(info()), part("text", "text", "")], false).await;
    f.runner.poll(&mut live).unwrap();
    let message = json!({"info":{"id":"answer","role":"assistant","time":{"created":10,"completed":30},"finish":"stop"},
        "parts":[{"id":"text","type":"text","text":"the whole final answer"}]});
    finished(&f, message).await;
    let frames = f.runner.poll(&mut live).unwrap();
    assert!(names(&frames).contains(&"message_finished"), "{frames:?}");
    assert!(names(&frames).contains(&"display_reset"), "{frames:?}");
    events(&f, vec![delta("text", "the whole final answer")], false).await;
    assert!(f.runner.poll(&mut live).unwrap().is_empty());
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    let answer = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["mid"] == "answer")
        .unwrap();
    assert_eq!(
        answer["message"]["parts"][0]["text"],
        "the whole final answer"
    );
}

#[tokio::test]
async fn tool_times_limits_outcomes_and_retry_identity_are_preserved() {
    let f = active().await;
    f.runner
        .store
        .write(&owner().session_ref().unwrap(), |tx| {
            let mut run = tx.live_runs::<RunRecord>()?.pop().unwrap();
            run.cancel_requested = true;
            tx.put_run_state(&run.run_id, &run)
        })
        .unwrap();
    let mut live = f
        .runner
        .subscribe(
            &owner(),
            &json!({"limits":{"arguments_bytes":9,"result_bytes":0,"error_result_bytes":0}}),
        )
        .await
        .unwrap();
    events(
        &f,
        vec![
            updated(info()),
            json!({"type":"tool.denied","properties":{"messageID":"answer","callID":"denied"}}),
        ],
        false,
    )
    .await;
    let mut tools = Vec::new();
    for (call, status, error) in [
        ("ok", "completed", ""),
        ("error", "error", "failed"),
        ("cancelled", "error", "Tool execution aborted"),
        ("denied", "error", "policy"),
    ] {
        let p = json!({"messageID":"answer","id":call,"type":"tool","callID":call,"tool":"read","state":{"status":status,"input":{"t":"ééé"},"error":error,"output":"é"}});
        tools.push(json!({"type":"message.part.updated","properties":{"part":p}}));
    }
    events(&f, tools.clone(), false).await;
    events(&f, tools, false).await;
    let frames = f.runner.poll(&mut live).unwrap();
    assert_contract_frames(&frames);
    let starts: Vec<_> = frames
        .iter()
        .filter(|f| f["event"]["type"] == "tool_started")
        .collect();
    assert_eq!(starts.len(), 4, "a retry duplicated a durable control");
    assert_eq!(starts[0]["event"]["arguments"], "{\"t\":\"é");
    assert_eq!(starts[0]["event"]["arguments_truncated"], true);
    assert!(
        starts
            .iter()
            .all(|f| f["event"].get("started_at").is_none()),
        "invented a start time"
    );
    let ends: Vec<_> = frames
        .iter()
        .filter(|f| f["event"]["type"] == "tool_finished")
        .collect();
    assert_eq!(ends.len(), 4);
    assert_eq!(
        ends.iter()
            .map(|f| f["event"]["outcome"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["ok", "error", "cancelled", "denied"]
    );
    assert_eq!(ends[0]["event"]["output_bytes"], 2);
    assert!(
        ends.iter().all(|f| f["event"].get("finished_at").is_none()),
        "invented a finish time"
    );
}

#[tokio::test]
async fn ingesting_events_reads_no_transcript_bodies() {
    let f = active().await;
    let key = owner().session_ref().unwrap();
    let lineage = f.runner.session(&key).unwrap().unwrap().lineage;
    let stored = f
        .runner
        .store
        .snapshot(&key, |tx| tx.full_entry_snapshot(&lineage))
        .unwrap();
    assert!(
        !stored.entries.is_empty(),
        "the cost fixture must contain entries a regression could read"
    );
    // Entry extraction updates this thread's counter. A separate Recorder would
    // not receive those updates and would make a zero-read assertion vacuous.
    store::entries::take_visits();
    events(
        &f,
        vec![
            updated(info()),
            part("reasoning", "p", ""),
            delta("p", "why"),
        ],
        false,
    )
    .await;
    assert_eq!(store::entries::take_visits().body_rows, 0);
}

#[tokio::test]
async fn every_emitted_frame_decodes_with_the_published_contract() {
    use cortexkit_role_llm_runner::{live::LiveEvent, subscribe::SubscribeEvent};
    let f = active().await;
    events(
        &f,
        vec![
            updated(info()),
            part("text", "text", ""),
            part("reasoning", "reason", ""),
        ],
        false,
    )
    .await;
    let mut stream = f
        .runner
        .subscribe(&owner(), &json!({"from":"start"}))
        .await
        .unwrap();
    let mut frames = f.runner.poll(&mut stream).unwrap();
    let tool = json!({"messageID":"answer","id":"tool","type":"tool","tool":"read","callID":"c","state":{"status":"completed","input":{},"output":"ok","time":{"start":12,"end":15}}});
    events(
        &f,
        vec![
            delta("text", "hello"),
            delta("reason", "why"),
            json!({"type":"message.part.updated","properties":{"part":tool.clone()}}),
        ],
        true,
    )
    .await;
    frames.extend(f.runner.poll(&mut stream).unwrap());
    finished(&f, json!({"info":{"id":"answer","role":"assistant","time":{"created":10,"completed":30},"finish":"stop"},"parts":[tool]})).await;
    frames.extend(f.runner.poll(&mut stream).unwrap());
    f.host.answer(&f.host.only(), "done", None);
    f.call(&owner(), "session.head", json!({})).await.unwrap();
    frames.extend(f.runner.poll(&mut stream).unwrap());
    let mut types = std::collections::BTreeSet::new();
    for (index, frame) in frames.iter().enumerate() {
        let decoded: SubscribeEvent = serde_json::from_value(frame.clone()).unwrap();
        assert_eq!(decoded.seq(), Some(index as u64 + 1));
        if let Some(event) = frame.get("event") {
            let typed = LiveEvent::decode_strict(event).unwrap();
            assert_eq!(decoded.live_event(), Some(typed.clone()));
            types.insert(typed.type_name());
        } else {
            assert!(
                frame["runner_event"].is_string(),
                "an untyped frame without runner metadata: {frame}"
            );
        }
        assert_eq!(decoded.cursor.is_some(), decoded.kind == "control");
    }
    for required in [
        "message_started",
        "message_finished",
        "tool_started",
        "tool_finished",
        "run_started",
        "run_finished",
        "text_delta",
        "reasoning_delta",
        "display_gap",
        "display_reset",
    ] {
        assert!(
            types.contains(required),
            "did not exercise {required}: {types:?}"
        );
    }
    assert!(frames.iter().any(|f| f["runner_event"] == "admitted"));
    assert!(frames.iter().any(|f| f["runner_event"] == "delivered"));
}

#[tokio::test]
async fn tool_arguments_are_hydrated_per_subscriber_without_event_body_copies() {
    let f = active().await;
    let mut tight = f
        .runner
        .subscribe(
            &owner(),
            &json!({"limits":{"arguments_bytes":9,"result_bytes":0,"error_result_bytes":0}}),
        )
        .await
        .unwrap();
    let mut whole = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    events(&f, vec![updated(info()), json!({"type":"message.part.updated","properties":{"part":{"messageID":"answer","id":"tool","type":"tool","tool":"read","callID":"c","state":{"status":"running","input":{"t":"ééé"}}}}})], false).await;
    let a = f.runner.poll(&mut tight).unwrap();
    let b = f.runner.poll(&mut whole).unwrap();
    let started = |frames: Vec<Value>| {
        frames
            .into_iter()
            .find(|f| f["event"]["type"] == "tool_started")
            .unwrap()
    };
    let (a, b) = (started(a), started(b));
    assert_eq!(a["cursor"], b["cursor"]);
    assert_eq!(a["event"]["arguments"], "{\"t\":\"é");
    assert_eq!(b["event"]["arguments"], "{\"t\":\"ééé\"}");
    let raw = f
        .runner
        .store
        .events_after(&owner().session_ref().unwrap(), None, 1000)
        .unwrap();
    let pointers: Vec<_> = raw
        .iter()
        .filter(|(_, event)| event["event"]["type"] == "tool_started")
        .collect();
    assert_eq!(pointers.len(), 1);
    assert!(pointers[0].1["event"].get("arguments").is_none());
    assert!(pointers[0].1["event"].get("name").is_none());
}

#[tokio::test]
async fn new_lineage_start_excludes_old_tool_controls_and_old_cursors_are_unknown() {
    let f = active().await;
    let mut live = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    events(&f, vec![updated(info()), json!({"type":"message.part.updated","properties":{"part":{"messageID":"answer","id":"tool","type":"tool","tool":"read","callID":"old","state":{"status":"running","input":{"private":"old lineage"}}}}})], false).await;
    let old_frames = f.runner.poll(&mut live).unwrap();
    let old_cursor = old_frames
        .iter()
        .find(|f| f["event"]["type"] == "tool_started")
        .unwrap()["cursor"]
        .clone();
    let key = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&key, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.lineage = "new-lineage".into();
            tx.put_session(&session, 1)?;
            tx.event(json!({"event":"lineage_changed","lineage_id":session.lineage}));
            Ok(())
        })
        .unwrap();
    let mut fresh = f
        .runner
        .subscribe(&owner(), &json!({"from":"start"}))
        .await
        .unwrap();
    let frames = f.runner.poll(&mut fresh).unwrap();
    assert!(!names(&frames).contains(&"tool_started"));
    assert_eq!(frames[0]["runner_event"], "lineage_changed");
    assert_eq!(
        f.runner
            .subscribe(&owner(), &json!({"from":old_cursor}))
            .await
            .unwrap_err()
            .code,
        "invalid_params"
    );
    assert_eq!(names(&f.runner.poll(&mut live).unwrap()), ["display_gap"]);
}

#[tokio::test]
async fn missing_tool_source_emits_a_gap_instead_of_invented_arguments() {
    let f = active().await;
    let mut stream = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    events(&f, vec![updated(info()), json!({"type":"message.part.updated","properties":{"part":{"messageID":"answer","id":"tool","type":"tool","tool":"read","callID":"gone","state":{"status":"running","input":{"x":1}}}}})], false).await;
    f.runner
        .store
        .write(&owner().session_ref().unwrap(), |tx| {
            tx.clear_live_message("answer")
        })
        .unwrap();
    let frames = f.runner.poll(&mut stream).unwrap();
    assert!(!names(&frames).contains(&"tool_started"));
    assert!(names(&frames).contains(&"display_gap"));
    assert!(f.runner.poll(&mut stream).is_err());
}

#[tokio::test]
async fn terminal_run_closes_live_tools_with_recorded_outcomes_without_made_up_times() {
    for state in ["interrupted", "cancelled"] {
        let f = active().await;
        let key = owner().session_ref().unwrap();
        let mut stream = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
        events(&f, vec![updated(info()), json!({"type":"message.part.updated","properties":{"part":{"messageID":"answer","id":"tool","type":"tool","tool":"read","callID":"c","state":{"status":"running","input":{},"time":{"start":12}}}}})], false).await;
        f.runner.store.write(&key, |tx| {
            let run = tx.live_runs::<RunRecord>()?.pop().unwrap();
            tx.event(json!({"event":"run_ended","run_id":run.run_id,"state":state,"reason":"runner_crash"}));
            Ok(())
        }).unwrap();
        let frames = f.runner.poll(&mut stream).unwrap();
        assert_contract_frames(&frames);
        let finish = frames
            .iter()
            .find(|f| f["event"]["type"] == "tool_finished")
            .unwrap();
        assert_eq!(finish["event"]["outcome"], state);
        assert!(finish["event"].get("finished_at").is_none());
        assert_eq!(finish["event"]["output_bytes"], 0);
        assert!(
            names(&frames)
                .iter()
                .position(|name| *name == "tool_finished")
                < names(&frames)
                    .iter()
                    .position(|name| *name == "run_finished")
        );
    }
}

#[tokio::test]
async fn live_snapshot_restores_large_parts_without_repeating_delayed_deltas() {
    let f = active().await;
    let key = owner().session_ref().unwrap();
    let text = "snapshot ".repeat(80_000);
    f.runner.restore_live_display(&key, &json!({"info":info(),"parts":[{"type":"text","id":"text","messageID":"answer","text":text}],"_live_source":{"id":"plugin","seq":3}}));
    let mut stale = delta("text", "repeated");
    stale["_source"] = json!({"id":"plugin","seq":2});
    let mut fresh = delta("text", "new");
    fresh["_source"] = json!({"id":"plugin","seq":4});
    events(&f, vec![stale, fresh], false).await;
    let mut attached = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    let frames = f.runner.poll(&mut attached).unwrap();
    assert_eq!(names(&frames), ["display_reset", "text_delta"]);
    assert_eq!(frames[1]["event"]["delta"], format!("{text}new"));
}

#[tokio::test]
async fn an_abort_marker_without_a_cancel_request_is_not_reported_as_cancelled() {
    let f = active().await;
    let mut stream = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    events(&f,vec![updated(info()),json!({"type":"message.part.updated","properties":{"part":{"messageID":"answer","id":"tool","type":"tool","tool":"read","callID":"c","state":{"status":"error","input":{},"error":"Tool execution aborted","metadata":{"interrupted":true}}}}})],false).await;
    let frames = f.runner.poll(&mut stream).unwrap();
    let finished = frames
        .iter()
        .find(|frame| frame["event"]["type"] == "tool_finished")
        .unwrap();
    assert_eq!(finished["event"]["outcome"], "error");
}

#[tokio::test]
async fn optional_tool_times_decode_strictly_and_replay_without_substitutes() {
    use cortexkit_role_llm_runner::live::{LiveEvent, ToolFinished, ToolStarted};
    for (start, end) in [
        (None, None),
        (Some(0), None),
        (None, Some(0)),
        (None, Some(19)),
        (Some(17), Some(19)),
        (Some(u64::MAX - 1), Some(u64::MAX)),
    ] {
        let mut f = active().await;
        let mut stream = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
        let arguments = json!({"path":"recorded"});
        let mut tool = json!({"id":"call","messageID":"answer","type":"tool","tool":"read","callID":"native-call",
            "state":{"status":"completed","input":arguments,"output":"ok","time":{}}});
        if let Some(start) = start {
            tool["state"]["time"]["start"] = json!(start);
        }
        if let Some(end) = end {
            tool["state"]["time"]["end"] = json!(end);
        }
        events(
            &f,
            vec![
                updated(info()),
                json!({"type":"message.part.updated","properties":{"part":tool.clone()}}),
            ],
            false,
        )
        .await;
        let frames = f.runner.poll(&mut stream).unwrap();
        assert_contract_frames(&frames);
        let expected_start = LiveEvent::ToolStarted(ToolStarted::new(
            "answer",
            "native-call",
            "read",
            &arguments,
            None,
            start,
        ));
        let expected_end =
            LiveEvent::ToolFinished(ToolFinished::new("answer", "native-call", "ok", 2, end));
        let started = frames
            .iter()
            .find(|frame| frame["event"]["type"] == "tool_started")
            .unwrap();
        let finished_frame = frames
            .iter()
            .find(|frame| frame["event"]["type"] == "tool_finished")
            .unwrap();
        assert_eq!(
            LiveEvent::decode_strict(&started["event"]).unwrap(),
            expected_start
        );
        assert_eq!(
            LiveEvent::decode_strict(&finished_frame["event"]).unwrap(),
            expected_end
        );
        assert_eq!(
            started["event"].get("started_at").is_some(),
            start.is_some()
        );
        assert_eq!(
            finished_frame["event"].get("finished_at").is_some(),
            end.is_some()
        );
        finished(&f, json!({"info":{"id":"answer","role":"assistant","time":{"created":10,"completed":30},"finish":"stop"},"parts":[tool]})).await;
        f.restart();
        let mut replay = f
            .runner
            .subscribe(&owner(), &json!({"from":"start"}))
            .await
            .unwrap();
        let frames = f.runner.poll(&mut replay).unwrap();
        assert_contract_frames(&frames);
        let started = frames
            .iter()
            .find(|frame| frame["event"]["type"] == "tool_started")
            .unwrap();
        let finished_frame = frames
            .iter()
            .find(|frame| frame["event"]["type"] == "tool_finished")
            .unwrap();
        assert_eq!(
            LiveEvent::decode_strict(&started["event"]).unwrap(),
            expected_start
        );
        assert_eq!(
            LiveEvent::decode_strict(&finished_frame["event"]).unwrap(),
            expected_end
        );
        assert_eq!(started["event"]["arguments"], "{\"path\":\"recorded\"}");
    }
}

/// A subscription to a session never written is accepted, as its reads answer an empty
/// page, and carries the first run's events once a send creates the session. A `head`
/// cursor, which such a session can't have handed out, is still refused.
#[tokio::test]
async fn a_subscription_to_a_never_written_session_follows_its_first_lineage() {
    let f = fixture();
    let refused = f
        .runner
        .subscribe(
            &owner(),
            &json!({"from": {"epoch": "e", "wal_seq": 1, "sub_index": 0}}),
        )
        .await;
    assert!(
        refused.is_err(),
        "a head cursor was accepted for a session never written"
    );
    let mut live = f
        .runner
        .subscribe(&owner(), &json!({"from": "live"}))
        .await
        .unwrap();
    assert!(f.runner.poll(&mut live).unwrap().is_empty());
    let run = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap()["run_id"]
        .clone();
    let frames = f.runner.poll(&mut live).unwrap();
    assert!(
        frames
            .iter()
            .any(|frame| frame["event"]["type"] == "run_started" && frame["event"]["run_id"] == run),
        "{frames:?}"
    );
}
