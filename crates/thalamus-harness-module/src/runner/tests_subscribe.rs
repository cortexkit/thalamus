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
                    edit: None,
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
async fn finished_ingestion_hands_over_without_a_reset_and_drops_delayed_event_posts() {
    let f = active().await;
    let mut live = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    events(&f, vec![updated(info()), part("text", "text", "")], false).await;
    f.runner.poll(&mut live).unwrap();
    let message = json!({"info":{"id":"answer","role":"assistant","time":{"created":10,"completed":30},"finish":"stop"},
        "parts":[{"id":"text","type":"text","text":"the whole final answer"}]});
    finished(&f, message).await;
    let frames = f.runner.poll(&mut live).unwrap();
    assert!(names(&frames).contains(&"message_finished"), "{frames:?}");
    // The finish hands the message over; a reset would make readers drop its words.
    assert!(!names(&frames).contains(&"display_reset"), "{frames:?}");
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
        "cursor_expired"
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
        let expected_start = LiveEvent::ToolStarted(
            ToolStarted::new("answer", "native-call", "read", &arguments, None, start)
                .with_call_key("call"),
        );
        let expected_end = LiveEvent::ToolFinished(
            ToolFinished::new("answer", "native-call", "ok", 2, end).with_call_key("call"),
        );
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
/// cursor, which such a session can't have handed out, is one the runner doesn't hold.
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
    assert_eq!(
        refused.map(|_| ()).unwrap_err().code,
        "cursor_expired",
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

#[tokio::test]
async fn call_identity_siblings_and_reused_model_ids_agree_on_every_surface() {
    let mut f = active().await;
    let reference = owner().session_ref().unwrap();
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    let run = f
        .runner
        .store
        .snapshot(&reference, |tx| tx.live_runs::<RunRecord>())
        .unwrap()[0]
        .run_id
        .clone();
    let pin = format!("tp1:read:{}:1", "a".repeat(64));
    let expected = [
        ("step-one", "call_0", "prt_first"),
        ("step-one", "call_1", "prt_sibling"),
        ("step-two", "call_0", "prt_reused"),
    ];
    for (_, _, key) in expected {
        WindowIngest::record_call_dispatch(f.runner.as_ref(), &reference, key, "aft", &pin)
            .unwrap();
    }
    let mut live = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    for (index, mid) in ["step-one", "step-two"].into_iter().enumerate() {
        let parts: Vec<_> = expected.iter().filter(|(step, _, _)| *step == mid).map(|(_, id, key)| json!({"id":key,"type":"tool","tool":"read","callID":id,"state":{"status":"completed","input":{"path":key},"output":"ok"}})).collect();
        f.host.push_raw(&json!({"info":{"id":mid,"role":"assistant","parentID":parent,"finish":if index == 0 { "tool-calls" } else { "stop" },"time":{"created":10 + index,"completed":11 + index}},"parts":parts}).to_string());
    }
    let read = f.call(&owner(), "session.read", json!({})).await.unwrap();
    let shown = f
        .call(&owner(), "session.history", json!({"form":"display"}))
        .await
        .unwrap();
    let calls = f
        .call(&owner(), "run.tool_calls", json!({"run_id":run}))
        .await
        .unwrap();
    let live_frames = f.runner.poll(&mut live).unwrap();
    // Neither a restart nor a provider definition change may rewrite a dispatch pin.
    assert!(WindowIngest::record_call_dispatch(
        f.runner.as_ref(),
        &reference,
        "prt_first",
        "aft",
        "tp1:read:changed:2"
    )
    .is_err());
    f.restart();
    let mut replay = f
        .runner
        .subscribe(&owner(), &json!({"from":"start"}))
        .await
        .unwrap();
    let replay_frames = f.runner.poll(&mut replay).unwrap();
    for (mid, id, key) in expected {
        let entry = read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["mid"] == mid)
            .unwrap();
        let attribution = entry["tool_calls"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["tool_call_id"] == id)
            .unwrap();
        assert_eq!(attribution["call_key"], key);
        assert_eq!(attribution["dispatched_to"], "aft");
        assert!(!entry["message"].to_string().contains("schema_pin"));
        assert!(!entry["message"].to_string().contains("call_key"));
        let row = shown["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["mid"] == mid)
            .unwrap();
        let part = row["row"]["parts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["type"] == "tool_call" && p["tool_call_id"] == id)
            .unwrap();
        assert_eq!(part["call_key"], attribution["call_key"]);
        assert_eq!(part["schema_pin"], pin);
        assert!(
            calls["calls"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["call_key"] == key && c["tool_call_id"] == id),
            "{calls}"
        );
        for frames in [&live_frames, &replay_frames] {
            for kind in ["tool_started", "tool_finished"] {
                let event = frames
                    .iter()
                    .map(|f| &f["event"])
                    .find(|e| e["type"] == kind && e["mid"] == mid && e["tool_call_id"] == id)
                    .unwrap();
                assert_eq!(event["call_key"], attribution["call_key"], "{event}");
                assert_eq!(event["schema_pin"], pin);
            }
        }
    }
}

#[tokio::test]
async fn call_identity_pending_denied_and_runner_native_calls_have_no_pin() {
    let f = active().await;
    let reference = owner().session_ref().unwrap();
    let message = json!({"parts":[
        {"id":"prt_pending","type":"tool","callID":"pending","state":{"status":"pending"}},
        {"id":"prt_denied","type":"tool","callID":"denied","state":{"status":"error","error":"THALAMUS_TOOL_REFUSED"}},
        {"id":"prt_native","type":"tool","tool":"submit_result","callID":"native","state":{"status":"completed","input":{},"output":"ok"}}
    ]});
    let calls = f
        .runner
        .store
        .snapshot(&reference, |tx| {
            super::super::call_identity::attribution(tx, &message)
        })
        .unwrap();
    assert!(calls[0].call_key.is_none());
    assert_eq!(calls[1].call_key.as_deref(), Some("prt_denied"));
    assert_eq!(calls[2].call_key.as_deref(), Some("prt_native"));
    for key in ["prt_pending", "prt_denied", "prt_native"] {
        assert!(f
            .runner
            .store
            .snapshot(&reference, |tx| tx.call_dispatch(key))
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn call_identity_display_presence_vectors() {
    let f = active().await;
    let reference = owner().session_ref().unwrap();
    let vectors: Value =
        serde_json::from_str(include_str!("../../test-vectors/call-identity.json")).unwrap();
    for vector in vectors["calls"].as_array().unwrap() {
        let part = json!({"id":vector["id"],"callID":vector["callID"],"tool":vector["tool"],"type":"tool","state":{"status":vector["status"],"input":{},"output":"ok","error":"denied"}});
        if vector["dispatched"] == true {
            WindowIngest::record_call_dispatch(
                f.runner.as_ref(),
                &reference,
                vector["id"].as_str().unwrap(),
                "aft",
                vectors["provider_pin"].as_str().unwrap(),
            )
            .unwrap();
        }
        let message =
            json!({"info":{"id":"answer","role":"assistant","time":{"created":1}},"parts":[part]});
        let mut row = cortexkit_role_llm_runner::display::opencode_aisdk(&message, None).unwrap();
        f.runner
            .store
            .snapshot(&reference, |tx| {
                super::super::call_identity::display(tx, &message, &mut row)
            })
            .unwrap();
        let row = serde_json::to_value(row).unwrap();
        let call = row["parts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["type"] == "tool_call")
            .unwrap();
        for member in ["call_key", "schema_pin"] {
            assert_eq!(call.get(member), vector["identity"].get(member), "{vector}");
        }
    }
}

fn control(event: Value) -> Value {
    json!({"kind": "control", "event": event})
}
fn display(event: Value) -> Value {
    json!({"kind": "display", "event": event})
}

/// An extension that reports its own lifecycle, as Pi's does, sends canonical frames:
/// each control reaches subscribers once, even when the extension replays it after a
/// reconnect, a live call carries its name and arguments, live text streams on the
/// display, and the extension's own run frames are dropped because the runner owns runs.
#[tokio::test]
async fn canonical_frames_reach_subscribers_once_with_the_call_and_its_text() {
    let f = active().await;
    let mut live = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    let frames = vec![
        control(json!({"type": "run_started", "run_id": "made-up"})),
        control(json!({"type": "message_started", "mid": "answer"})),
        display(json!({"type": "text_delta", "mid": "answer", "part": "0", "delta": "Look"})),
        display(json!({"type": "text_delta", "mid": "answer", "part": "0", "delta": "ing"})),
        control(
            json!({"type": "tool_started", "mid": "answer", "tool_call_id": "call-1",
            "name": "read", "arguments": "{\"path\":\"a.txt\"}", "arguments_truncated": false}),
        ),
        control(
            json!({"type": "tool_finished", "mid": "answer", "tool_call_id": "call-1",
            "outcome": "ok", "output_bytes": 12}),
        ),
        control(json!({"type": "message_finished", "mid": "answer"})),
    ];
    events(&f, frames.clone(), false).await;
    let received = f.runner.poll(&mut live).unwrap();
    assert_contract_frames(&received);
    assert_eq!(
        names(&received),
        [
            "message_started",
            "text_delta",
            "text_delta",
            "tool_started",
            "tool_finished",
            "message_finished"
        ]
    );
    assert_eq!(received[1]["event"]["delta"], "Look");
    assert_eq!(received[2]["event"]["delta"], "ing");
    let started = &received[3]["event"];
    assert_eq!(started["tool_call_id"], "call-1");
    assert_eq!(started["name"], "read", "{started}");
    assert_eq!(started["arguments"], "{\"path\":\"a.txt\"}", "{started}");
    assert_eq!(received[4]["event"]["outcome"], "ok");

    // A reconnect replays the run's controls: none goes out a second time.
    let replay: Vec<Value> = frames
        .into_iter()
        .filter(|frame| frame["kind"] == "control")
        .collect();
    events(&f, replay, false).await;
    let again = f.runner.poll(&mut live).unwrap();
    assert!(
        names(&again).is_empty(),
        "replayed controls went out again: {again:?}"
    );
}

/// Only a runner that sends `live_id` accepts a subscriber's ask for it: this OpenCode
/// session names every message when it creates it, so the ask is refused by name.
#[tokio::test]
async fn a_runner_without_live_ids_refuses_the_ask_by_name() {
    let f = active().await;
    let refused = f
        .runner
        .subscribe(&owner(), &json!({"live_ids": true}))
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::INVALID_PARAMS, "{refused:?}");
    assert_eq!(refused.detail, Some(json!({"field": "live_ids"})));
}

/// A user message starts only once the runner has stored it, so a reader acting on
/// `message_started` can read its display row by `mid` (runner contract
/// `message_senders`). The host announcing the message earlier sends nothing; storing it
/// sends its start and finish together. (A sent message's stored row names its sender,
/// since the runner names a send's message before the host writes it; history's
/// `display_sender_is_joined_per_send_without_changing_raw_reads` covers that join.)
#[tokio::test]
async fn a_user_message_starts_only_once_stored() {
    let f = active().await;
    let key = owner().session_ref().unwrap();
    let mut live = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    // A message a person typed into the host, announced before the plugin stores it.
    let typed = json!({"info":{"id":"typed","role":"user","time":{"created":20}},
        "parts":[{"id":"typed-text","type":"text","text":"typed in the host"}]});
    f.host.push_raw(&typed.to_string());
    f.runner
        .store
        .write(&key, |tx| {
            crate::runner::subscribe::record_message(tx, &typed, false)
        })
        .unwrap();
    let announced = f.runner.poll(&mut live).unwrap();
    assert!(
        !announced
            .iter()
            .any(|frame| frame["event"]["mid"] == "typed"),
        "the user message started before it was stored: {announced:?}"
    );
    finished(&f, typed).await;
    let frames = f.runner.poll(&mut live).unwrap();
    let lifecycle: Vec<&str> = frames
        .iter()
        .filter(|frame| frame["event"]["mid"] == "typed")
        .filter_map(|frame| frame["event"]["type"].as_str())
        .collect();
    assert_eq!(
        lifecycle,
        ["message_started", "message_finished"],
        "{frames:?}"
    );
    let row = f
        .call(
            &owner(),
            "session.history",
            json!({"from_mid": "typed", "limit": 1, "form": "display"}),
        )
        .await
        .unwrap();
    assert_eq!(row["messages"][0]["mid"], "typed", "{row}");
    assert!(row["messages"][0]["row"].get("sender").is_none(), "{row}");
}

/// Where the current history line began is found through the event log's lineage
/// index, never by parsing every event the session logged: a subscription reads it on
/// each attach, and a long-running session's log holds over a hundred thousand events.
#[test]
fn the_lineage_start_is_read_through_its_index() {
    let f = fixture();
    let plan: Vec<String> = f
        .store
        .with_read(|conn| {
            let mut statement =
                conn.prepare(&format!("EXPLAIN QUERY PLAN {}", store::LINEAGE_START))?;
            let rows =
                statement.query_map(rusqlite::params!["s", "l"], |row| row.get::<_, String>(3))?;
            rows.collect()
        })
        .unwrap();
    let plan = plan.join(" | ");
    assert!(
        plan.contains("USING INDEX harness_runner_event_lineage (session_ref=? AND <expr>=?)"),
        "{plan}"
    );
    assert!(!plan.contains("SCAN"), "{plan}");
}

/// An event row that isn't JSON doesn't stop the store from opening when the lineage
/// index is built over an existing log, and the start is still found past it.
#[test]
fn an_event_that_is_not_json_does_not_stop_the_lineage_index() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _) = crate::tests::open(&dir.path().join("store.db"));
    thalamus_harness::ledger::llm_runner::enable(&db).unwrap();
    db.with_conn(|conn| {
        conn.execute(
            "INSERT INTO harness_runner_event VALUES ('s',1,0,'{not json')",
            [],
        )?;
        conn.execute(
            "INSERT INTO harness_runner_event VALUES ('s',2,0,?1)",
            [json!({"event":"lineage_changed","lineage_id":"l"}).to_string()],
        )
    })
    .unwrap();
    let opened = store::Store::open(db).unwrap();
    let start = opened.lineage_cursor("s", "l").unwrap().unwrap();
    assert_eq!((start.wal_seq, start.sub_index), (2, 0));
}

/// The runner's reads use the store's read connections. While something holds the
/// writer (a long write, or a read that waits on the harness), a session's reads and a
/// subscription's event reads still complete; on the writer they would wait for it.
#[tokio::test]
async fn reads_complete_while_the_writer_is_held() {
    let f = active().await;
    let key = owner().session_ref().unwrap();
    let lineage = f.runner.session(&key).unwrap().unwrap().lineage;
    let (held, holding) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let db = f.store.clone();
    let holder = std::thread::spawn(move || {
        db.with_conn(|_| {
            held.send(()).unwrap();
            let _ = released.recv();
            Ok(())
        })
        .unwrap();
    });
    holding.recv().unwrap();
    let runner_store = f.runner.store.clone();
    let (done, finished) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let read = runner_store
            .read(&key, |tx| tx.session::<SessionRecord>())
            .unwrap()
            .is_some();
        let snapshot = runner_store
            .snapshot(&key, |tx| tx.entry_catalog(&lineage))
            .unwrap()
            .end;
        let events = runner_store.events_after(&key, None, 10).unwrap().len();
        let last = runner_store.last_cursor(&key).unwrap().is_some();
        let first = runner_store
            .lineage_cursor(&key, &lineage)
            .unwrap()
            .is_some();
        let sessions = runner_store.session_refs().unwrap().len();
        let _ = done.send((read, snapshot, events, last, first, sessions));
    });
    let outcome = finished.recv_timeout(std::time::Duration::from_secs(10));
    release.send(()).unwrap();
    holder.join().unwrap();
    reader.join().unwrap();
    let (read, snapshot, events, last, first, sessions) =
        outcome.expect("a read waited for the writer");
    assert!(read && snapshot > 0 && events > 0 && last && first && sessions == 1);
}
