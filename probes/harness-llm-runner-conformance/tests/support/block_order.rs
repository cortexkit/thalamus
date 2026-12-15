//! Collects ordered frames over real daemon routes while the loopback model is held.
use super::{error, model, native, Host, Instance, Subject};
use crate::route::{Recording, Route};
use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner::{
    display::DisplayPage, live::LiveSubscribeRequest, read::ReadPage, subscribe::SubscribeFrom,
};
use cortexkit_role_llm_runner_conformance::{
    block_order::{Observation, Replay, ReplaySource, StoredMessage},
    LlmRunnerSubject, Reply, RunnerRoute, Script, ScriptedPart, ScriptedToolCall, ScriptedTurn,
};
use serde_json::{json, Value};
use std::{path::Path, time::Duration};
use thalamus_harness_module::process_identity::PinnedProcess;
use tokio::time::timeout;

#[path = "block_order/history.rs"]
mod history;

const WORDS: &str = "Ordered reply";
const FINAL: &str = "All done";
const WITHDRAWN: &str = "Draft before the host stopped";
pub(super) const GAP_SESSION: &str = "cf-block-order-display-gap";
/// A session whose first announced block a test-support fixture mislabels, so its stored
/// reply can't be given orders that agree with what was announced.
pub(super) const UNREPAIRABLE_SESSION: &str = "cf-block-order-unrepairable";

struct ModelGate {
    shared: model::Shared,
    model: String,
}

impl ModelGate {
    async fn arm(subject: &Subject, session: &str) -> Result<Self, HarnessError> {
        let model = subject.model(session);
        subject.hold_next_model_step(session).await?;
        let shared = subject.model.shared.clone();
        {
            let mut state = shared.0.lock().unwrap();
            state.midstream_models.insert(model.clone());
            state.midstream_prefix_holds.insert(model.clone());
        }
        Ok(Self { shared, model })
    }

    fn open_prefix(&self) {
        self.shared
            .0
            .lock()
            .unwrap()
            .midstream_prefix_holds
            .remove(&self.model);
        self.shared.1.notify_all();
    }
}

impl Drop for ModelGate {
    fn drop(&mut self) {
        let mut state = self.shared.0.lock().unwrap();
        state.midstream_prefix_holds.remove(&self.model);
        state.midstream_models.remove(&self.model);
        state.model_holds.remove(&self.model);
        drop(state);
        self.shared.1.notify_all();
    }
}

async fn request(route: &Route, method: &str, params: Value) -> Result<Value, HarnessError> {
    match route
        .request(method, params)
        .await
        .map_err(|e| error(e.message))?
    {
        Reply::Response(value) => Ok(value),
        other => Err(error(format!("{method}: {other:?}"))),
    }
}

async fn through(
    recording: &mut Recording,
    frames: &mut Vec<Value>,
    label: &str,
    done: impl Fn(&[Value]) -> bool,
) -> Result<(), HarnessError> {
    timeout(Duration::from_secs(60), async {
        while !done(frames) {
            frames.push(recording.next().await?);
        }
        Ok::<_, HarnessError>(())
    })
    .await
    .map_err(|_| error(format!("waiting for {label}; observed {frames:?}")))?
}

async fn snapshot(recording: &mut Recording) -> Result<Vec<Value>, HarnessError> {
    let mut frames = Vec::new();
    through(recording, &mut frames, "attach reset", |frames| {
        frames
            .iter()
            .any(|frame| frame["event"]["type"] == "display_reset")
    })
    .await?;
    // The provider stays paused, so only the already-buffered snapshot
    // follows the reset. A quiet stream marks the end; there is no wire end marker.
    while let Ok(frame) = timeout(Duration::from_millis(500), recording.next()).await {
        frames.push(frame?);
    }
    Ok(frames)
}

fn live_events(frames: &[Value]) -> Vec<Value> {
    // The base subscription also reports queue/delivery bookkeeping records with
    // `runner_event` but no llm-runner live event. Keep them in the reader capture,
    // but give the kit only its live-event lane, without touching any event payload.
    frames
        .iter()
        .filter(|frame| {
            frame.get("event").is_some()
                || frame["kind"] != "control"
                || !frame["runner_event"].is_string()
        })
        .cloned()
        .collect()
}

async fn stored(route: &Route, mid: &str) -> Result<(StoredMessage, Value), HarnessError> {
    let wire = request(
        route,
        "session.read",
        json!({"include_display_facts":true,"media":"descriptors"}),
    )
    .await?;
    let page: ReadPage = serde_json::from_value(wire.clone()).map_err(error)?;
    let entry = page
        .messages
        .into_iter()
        .find(|entry| entry.mid == mid)
        .ok_or_else(|| error(format!("read page has no stored message {mid}: {wire}")))?;
    let part_keys = entry
        .part_digests
        .as_ref()
        .map(|digests| digests.iter().map(|digest| digest.part.clone()).collect())
        .or_else(|| entry.part_keys.clone())
        .ok_or_else(|| error("read entry has neither part_digests nor part_keys"))?;
    let display = request(route, "session.history", json!({"form":"display"})).await?;
    let page: DisplayPage = serde_json::from_value(display).map_err(error)?;
    let display = page
        .messages
        .into_iter()
        .find(|entry| entry.mid == mid)
        .ok_or_else(|| error(format!("display page has no stored message {mid}")))?;
    Ok((StoredMessage::new(entry, display, part_keys), wire))
}

pub(super) async fn observe(
    subject: &Subject,
    handle: &Instance,
    request_options: LiveSubscribeRequest,
) -> Result<Observation, HarnessError> {
    let name = subject.current_case.lock().unwrap().clone();
    let session = &format!("cf-{name}-tool");
    let stamp = subject.owner_stamp();
    let route = subject.session_route(handle, session, &stamp).await?;
    let arguments = json!({"marker":format!("ordered-tool-{name}")});
    subject
        .install_script(
            session,
            Script {
                turns: vec![
                    ScriptedTurn::new(vec![
                        ScriptedPart::Text(String::new()),
                        ScriptedPart::Text(WORDS.into()),
                        ScriptedPart::ToolCall(ScriptedToolCall {
                            tool_call_id: "call_ordered".into(),
                            tool: "conformance_echo".into(),
                            arguments: arguments.clone(),
                            result: json!({"marker":"ordered-result"}),
                            hold: true,
                        }),
                    ]),
                    ScriptedTurn::new(vec![ScriptedPart::Text(FINAL.into())]),
                ],
            },
        )
        .await?;

    let gate = ModelGate::arm(subject, session).await?;
    let opts = request_options.with_live_ids(subject.host == Host::Pi);
    let mut first = opts.clone();
    first.from = Some(SubscribeFrom::Start);
    let mut live = subject
        .session_route(handle, session, &stamp)
        .await?
        .record(serde_json::to_value(first).map_err(error)?)
        .await?;
    let mut params = Value::Object(subject.send_fields(session, true));
    params["send_id"] = json!("ordered-reply");
    params["prompt"] = json!("Write a short reply and call the echo tool.");
    request(&route, "session.send", params).await?;

    let mut frames = Vec::new();
    through(
        &mut live,
        &mut frames,
        "a durable cursor before the model prefix",
        |frames| frames.iter().any(|frame| frame["cursor"].is_object()),
    )
    .await?;
    gate.open_prefix();
    through(
        &mut live,
        &mut frames,
        "model text before the held terminal marker",
        |frames| {
            frames.iter().any(|frame| {
                frame["event"]["type"] == "text_delta" && frame["event"]["delta"] == WORDS
            })
        },
    )
    .await?;
    // OpenCode 2 starts a reply's tool call as soon as the call's input is complete,
    // while the provider still holds the rest of the reply. Wait for that start on the
    // original reader before attaching: otherwise it can arrive during the attach
    // snapshot's quiet window below and be read as part of the snapshot.
    if subject.host == Host::OpenCode2 {
        through(
            &mut live,
            &mut frames,
            "the tool start OpenCode makes while the reply is held",
            |frames| {
                frames
                    .iter()
                    .any(|frame| frame["event"]["type"] == "tool_started")
            },
        )
        .await?;
    }
    let mut attach = subject
        .session_route(handle, session, &stamp)
        .await?
        .record(serde_json::to_value(&opts).map_err(error)?)
        .await?;
    let attached = snapshot(&mut attach).await?;
    let attach_events = live_events(&attached);
    let replayed_control = attach_events
        .iter()
        .take_while(|frame| frame["kind"] == "control")
        .count();
    // The model is still held; consume the same prefix on the original reader that
    // was coalesced by the attach snapshot.
    let blocks = attached
        .iter()
        .filter(|frame| frame["event"]["type"] == "block_started")
        .count();
    through(
        &mut live,
        &mut frames,
        "all attached blocks on the original reader",
        |frames| {
            frames
                .iter()
                .filter(|frame| frame["event"]["type"] == "block_started")
                .count()
                >= blocks
        },
    )
    .await?;
    let before_attach = frames.clone();
    drop(attach);

    subject.release_model_step(session).await?;
    through(&mut live, &mut frames, "tool start", |frames| {
        frames
            .iter()
            .any(|frame| frame["event"]["type"] == "tool_started")
    })
    .await?;
    let mid = frames
        .iter()
        .find(|frame| frame["event"]["type"] == "tool_started")
        .and_then(|frame| frame["event"]["mid"].as_str())
        .ok_or_else(|| error("tool start has no mid"))?
        .to_owned();
    let capture =
        std::env::var_os("KIT_BLOCK_ORDER_CAPTURE").filter(|_| name == "block_order_storage");
    let declared_capture = std::env::var_os("KIT_BLOCK_ORDER_DECLARED_CAPTURE")
        .filter(|_| name == "block_order_storage");
    let hold_for_capture =
        subject.host == Host::ClaudeCode && (capture.is_some() || declared_capture.is_some());
    // OpenCode 2 stores its assistant and tool result together, after the tool
    // returns. Claude Code can replay the stored call while it is still running.
    if !hold_for_capture {
        subject.release_tool_call(&arguments).await?;
    }
    through(
        &mut live,
        &mut frames,
        "stored tool call message",
        |frames| {
            frames.iter().any(|frame| {
                frame["event"]["type"] == "message_finished" && frame["event"]["mid"] == mid
            })
        },
    )
    .await?;
    let (observed, mut read) = stored(&route, &mid).await?;
    if subject.host == Host::OpenCode2 {
        // Check the tool reply, but include OpenCode's follow-up text in the recording.
        through(
            &mut live,
            &mut frames,
            "the final text response stored",
            |frames| {
                final_mid(frames).is_some_and(|mid| {
                    frames.iter().any(|frame| {
                        frame["event"]["type"] == "message_finished" && frame["event"]["mid"] == mid
                    })
                })
            },
        )
        .await?;
        (_, read) = stored(&route, final_mid(&frames).unwrap()).await?;
    }

    let mut replays = vec![Replay::new(
        live_events(&before_attach),
        attach_events,
        ReplaySource::LiveAttach { replayed_control },
    )];
    if name == "block_order_reset_and_attach" {
        replays.push(unstored_reset(subject, handle, &opts).await?);
        if subject.resets_stored_messages() {
            replays.extend(stored_reset(subject, handle, &opts).await?);
        }
    }
    if let Some(directory) = declared_capture {
        capture_declared(&route, subject.host, &observed, directory.into()).await?;
        if hold_for_capture && capture.is_none() {
            subject.release_tool_call(&arguments).await?;
        }
    }
    if let Some(directory) = capture {
        let dir = std::path::PathBuf::from(directory);
        std::fs::create_dir_all(&dir).map_err(error)?;
        let host = subject.host.harness();
        let live_call = &frames
            .iter()
            .find(|frame| frame["event"]["type"] == "tool_started")
            .unwrap()["event"];
        let mut sample = json!({"live":frames,"attach":attached,"read":read});
        match cursor_sample(subject, handle, session, &opts, live_call).await {
            Ok((cursor, replay)) => {
                sample["cursor_from"] = cursor;
                sample["cursor_replay"] = json!(replay);
            }
            Err(error) => eprintln!(
                "KIT_BLOCK_ORDER_CURSOR_SAMPLE_UNAVAILABLE {host}: {}",
                error.message
            ),
        }
        let output = dir.join(format!("{host}-{name}.json"));
        std::fs::write(&output, serde_json::to_vec_pretty(&sample).map_err(error)?)
            .map_err(error)?;
        if hold_for_capture {
            subject.release_tool_call(&arguments).await?;
            // Claude Code can rewrite the reply in its session file when it
            // sends the next request, closing the original subscription. Wait
            // for completion before reading the reply again.
            let read = completed_read(&route, &frames).await?;
            let rewritten = read["messages"]
                .as_array()
                .and_then(|messages| messages.iter().find(|message| message["mid"] == mid));
            let expected = json!([{"part":"0", "order":1}, {"part":"1", "order":2}]);
            if read["history_version"].as_u64() <= sample["read"]["history_version"].as_u64()
                || !rewritten.is_some_and(|message| message["part_orders"] == expected)
                || live_call["order"] != 2
            {
                return Err(error(format!(
                    "expected a rewritten two-part reply with orders 1 and 2: {read}"
                )));
            }
            let (cursor, replay) =
                cursor_sample(subject, handle, session, &opts, live_call).await?;
            let after = json!({"read":read, "cursor_from":cursor, "cursor_replay":replay});
            std::fs::write(
                dir.join(format!("{host}-after-rewrite.json")),
                serde_json::to_vec_pretty(&after).map_err(error)?,
            )
            .map_err(error)?;
        }
        match storage_after_gap(subject, handle, &opts).await {
            Ok(gap) => std::fs::write(
                dir.join(format!("{host}-gap.json")),
                serde_json::to_vec_pretty(&gap).map_err(error)?,
            )
            .map_err(error)?,
            Err(error) => eprintln!(
                "KIT_BLOCK_ORDER_GAP_SAMPLE_UNAVAILABLE {host}: {}",
                error.message
            ),
        }
        match storage_unrepairable(subject, handle, &opts).await {
            Ok(sample) => std::fs::write(
                dir.join(format!("{host}-unrepairable.json")),
                serde_json::to_vec_pretty(&sample).map_err(error)?,
            )
            .map_err(error)?,
            Err(error) => eprintln!(
                "KIT_BLOCK_ORDER_UNREPAIRABLE_SAMPLE_UNAVAILABLE {host}: {}",
                error.message
            ),
        }
    }
    if let Some(directory) = std::env::var_os("KIT_BLOCK_ORDER_HISTORY_CAPTURE")
        .filter(|_| name == "block_order_storage")
    {
        history::capture(subject, handle, session, &opts, Path::new(&directory)).await?;
    }
    Ok(Observation::new(live_events(&frames), observed, replays))
}

async fn capture_declared(
    route: &Route,
    host: Host,
    stored: &StoredMessage,
    dir: std::path::PathBuf,
) -> Result<(), HarnessError> {
    let describe = declared(route).await?;
    // Request just the ordered assistant entry, leaving out earlier prompt or
    // system rows (Pi's system row describes the fixture's working directory).
    let read = request(
        route,
        "session.read",
        json!({"from_ordinal":stored.entry.ordinal,"limit":1,
            "include_display_facts":true,"media":"descriptors"}),
    )
    .await?;
    let page: ReadPage = serde_json::from_value(read.clone()).map_err(error)?;
    if page.messages.len() != 1
        || page.messages[0].mid != stored.entry.mid
        || page.messages[0].part_orders.is_empty()
    {
        return Err(error(
            "the sample read did not return the ordered assistant entry",
        ));
    }
    for (name, value) in [("role.describe", describe), ("session.read", read)] {
        write_sample(&dir, host, name, &value)?;
    }
    Ok(())
}

async fn declared(route: &Route) -> Result<Value, HarnessError> {
    if std::env::var_os("THALAMUS_TEST_BLOCK_ORDER").is_some() {
        return Err(error(
            "declared samples must not use the test declaration switch",
        ));
    }
    let describe = request(route, "role.describe", json!({})).await?;
    if !describe["capabilities"]
        .as_array()
        .is_some_and(|groups| groups.iter().any(|group| group == "block_order"))
    {
        return Err(error("the runner did not declare block_order"));
    }
    Ok(describe)
}

fn write_sample(dir: &Path, host: Host, name: &str, value: &Value) -> Result<(), HarnessError> {
    std::fs::create_dir_all(dir).map_err(error)?;
    let output = dir.join(format!("{}-{name}.json", host.harness()));
    let mut bytes = serde_json::to_vec_pretty(value).map_err(error)?;
    bytes.push(b'\n');
    std::fs::write(output, bytes).map_err(error)
}

async fn completed_read(route: &Route, frames: &[Value]) -> Result<Value, HarnessError> {
    let run = frames
        .iter()
        .find(|frame| frame["event"]["type"] == "run_started")
        .and_then(|frame| frame["event"]["run_id"].as_str())
        .ok_or_else(|| error("no run id in the live recording"))?;
    timeout(Duration::from_secs(60), async {
        loop {
            let status = request(route, "run.status", json!({"run_id": run})).await?;
            match status["state"].as_str() {
                Some("completed") => break,
                Some("active" | "pending") => tokio::time::sleep(Duration::from_millis(50)).await,
                _ => return Err(error(format!("run did not complete: {status}"))),
            }
        }
        request(
            route,
            "session.read",
            json!({"include_display_facts":true,"media":"descriptors"}),
        )
        .await
    })
    .await
    .map_err(|_| error("timed out waiting for the run's completed read"))?
}

async fn cursor_sample(
    subject: &Subject,
    handle: &Instance,
    session: &str,
    opts: &LiveSubscribeRequest,
    live_call: &Value,
) -> Result<(Value, Vec<Value>), HarnessError> {
    let stamp = subject.owner_stamp();
    let mut request = opts.clone();
    request.from = Some(SubscribeFrom::Start);
    let mut start = subject
        .session_route(handle, session, &stamp)
        .await?
        .record(serde_json::to_value(&request).map_err(error)?)
        .await?;
    let is_call = |frame: &Value| {
        frame["event"]["type"] == "tool_started"
            && frame["event"]["mid"] == live_call["mid"]
            && frame["event"]["tool_call_id"] == live_call["tool_call_id"]
    };
    let mut history = Vec::new();
    through(
        &mut start,
        &mut history,
        "the tool start in durable history",
        |frames| frames.iter().any(is_call),
    )
    .await?;
    // Take the cursor from the replay of the stored step, not from the original
    // subscriber, which attached before the host wrote the reply.
    let cursor = history[..history.len() - 1]
        .iter()
        .rev()
        .find_map(|frame| frame["cursor"].as_object())
        .ok_or_else(|| error("no durable cursor before the tool start"))?
        .clone();
    drop(start);
    request.from = Some(SubscribeFrom::After(cursor.clone()));
    let mut replay = subject
        .session_route(handle, session, &stamp)
        .await?
        .record(serde_json::to_value(&request).map_err(error)?)
        .await?;
    let mut resumed = Vec::new();
    through(
        &mut replay,
        &mut resumed,
        "cursor-replayed tool start",
        |frames| frames.iter().any(is_call),
    )
    .await
    .map_err(|e| error(format!("from {cursor:?}: {}", e.message)))?;
    let replayed_call = &resumed.last().unwrap()["event"];
    if !replayed_call["order"].is_u64() || replayed_call["order"] != live_call["order"] {
        return Err(error(format!(
            "cursor replay changed the ordered tool start: {live_call} -> {replayed_call}"
        )));
    }
    Ok((Value::Object(cursor), resumed))
}

fn final_mid(frames: &[Value]) -> Option<&str> {
    frames
        .iter()
        .find(|frame| frame["event"]["type"] == "text_delta" && frame["event"]["delta"] == FINAL)
        .and_then(|frame| frame["event"]["mid"].as_str())
}

async fn storage_after_gap(
    subject: &Subject,
    handle: &Instance,
    opts: &LiveSubscribeRequest,
) -> Result<Value, HarnessError> {
    let session = GAP_SESSION;
    let stamp = subject.owner_stamp();
    let route = subject.session_route(handle, session, &stamp).await?;
    subject
        .install_script(
            session,
            Script {
                turns: vec![ScriptedTurn::new(vec![ScriptedPart::Text(
                    "Recovered at storage".into(),
                )])],
            },
        )
        .await?;
    let gate = ModelGate::arm(subject, session).await?;
    let mut from_start = opts.clone();
    from_start.from = Some(SubscribeFrom::Start);
    let mut live = subject
        .session_route(handle, session, &stamp)
        .await?
        .record(serde_json::to_value(from_start).map_err(error)?)
        .await?;
    let mut params = Value::Object(subject.send_fields(session, true));
    params["send_id"] = json!("storage-after-gap");
    params["prompt"] = json!("Write a reply during an event-stream gap.");
    request(&route, "session.send", params).await?;
    let mut live_frames = Vec::new();
    through(
        &mut live,
        &mut live_frames,
        "a durable cursor before the lost model prefix",
        |frames| frames.iter().any(|frame| frame["cursor"].is_object()),
    )
    .await?;
    gate.open_prefix();
    through(
        &mut live,
        &mut live_frames,
        "a host display gap",
        |frames| {
            frames
                .iter()
                .any(|frame| frame["event"]["type"] == "display_gap")
        },
    )
    .await?;
    if live_frames
        .iter()
        .any(|frame| frame["event"]["type"] == "block_started")
    {
        return Err(error(
            "the model's block was announced before storage despite the gap",
        ));
    }
    subject.release_model_step(session).await?;
    through(
        &mut live,
        &mut live_frames,
        "the completed run after the gap",
        |frames| {
            frames
                .iter()
                .any(|frame| frame["event"]["type"] == "run_finished")
        },
    )
    .await?;
    let read = completed_read(&route, &live_frames).await?;
    let reply = read["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|message| message["role"] == "assistant")
        .ok_or_else(|| error("no stored assistant reply after the gap"))?;
    if reply.get("part_orders").is_some()
        || live_frames
            .iter()
            .any(|frame| frame["event"]["type"] == "block_started")
    {
        return Err(error("the lost display was replaced with invented orders"));
    }
    Ok(json!({"live":live_frames,"read":read}))
}

async fn unstored_reset(
    subject: &Subject,
    handle: &Instance,
    opts: &LiveSubscribeRequest,
) -> Result<Replay, HarnessError> {
    let session = "cf-block-order-unstored-reset";
    let stamp = subject.owner_stamp();
    let route = subject.session_route(handle, session, &stamp).await?;
    subject
        .install_script(
            session,
            Script {
                turns: vec![ScriptedTurn::new(vec![ScriptedPart::Text(
                    WITHDRAWN.into(),
                )])],
            },
        )
        .await?;
    let gate = ModelGate::arm(subject, session).await?;
    let mut from_start = opts.clone();
    from_start.from = Some(SubscribeFrom::Start);
    let mut live = subject
        .session_route(handle, session, &stamp)
        .await?
        .record(serde_json::to_value(from_start).map_err(error)?)
        .await?;
    let mut params = Value::Object(subject.send_fields(session, true));
    params["send_id"] = json!("stop-an-incomplete-reply");
    params["prompt"] = json!("Write a draft.");
    request(&route, "session.send", params).await?;

    let mut before = Vec::new();
    through(
        &mut live,
        &mut before,
        "a durable cursor before the interrupted response",
        |frames| frames.iter().any(|frame| frame["cursor"].is_object()),
    )
    .await?;
    gate.open_prefix();
    through(
        &mut live,
        &mut before,
        "draft words before the host stops",
        |frames| {
            frames
                .iter()
                .any(|frame| frame["event"]["type"] == "run_started")
                && frames.iter().any(|frame| {
                    frame["event"]["type"] == "text_delta" && frame["event"]["delta"] == WITHDRAWN
                })
        },
    )
    .await?;
    let run = before
        .iter()
        .find(|frame| frame["event"]["type"] == "run_started")
        .and_then(|frame| frame["event"]["run_id"].as_str())
        .ok_or_else(|| error("the run start did not name the active run"))?;
    // A replacement host may retry the same step. Give it a distinct response
    // so the read can tell whether it contains the original, interrupted draft.
    subject
        .install_script(
            session,
            Script {
                turns: vec![ScriptedTurn::new(vec![ScriptedPart::Text(FINAL.into())]); 2],
            },
        )
        .await?;
    // A polite stop can finish writing an aborted reply. Cut only the rig's
    // host while leaving the runner and the original subscription connected.
    stop_host(handle, subject.host, session)?;
    let mut after = Vec::new();
    through(
        &mut live,
        &mut after,
        "the interrupted run's terminal control",
        |frames| {
            frames.iter().any(|frame| {
                frame["event"]["type"] == "run_finished" && frame["event"]["run_id"] == run
            })
        },
    )
    .await?;
    while let Ok(frame) = timeout(Duration::from_millis(500), live.next()).await {
        after.push(frame?);
    }
    drop(gate);
    let page = request(&route, "session.read", json!({})).await?;
    // The host was cut mid-response. The transcript after the run ends, not the
    // reset itself, establishes whether the draft was lost.
    if page.to_string().contains(WITHDRAWN) {
        return Err(error("the native host kept the interrupted draft"));
    }
    let snapshot = reset_snapshot(&after)?;
    eprintln!(
        "KIT_BLOCK_ORDER_UNSTORED_RESET {}: host exited; draft absent from session.read; snapshot has {} frame(s)",
        subject.host.harness(),
        snapshot.len(),
    );
    Ok(Replay::new(
        live_events(&before),
        snapshot,
        ReplaySource::Reset {
            words_withdrawn: true,
        },
    ))
}

fn reset_snapshot(frames: &[Value]) -> Result<Vec<Value>, HarnessError> {
    let reset = frames
        .iter()
        .position(|frame| frame["event"]["type"] == "display_reset")
        .ok_or_else(|| error(format!("the host exit had no display_reset: {frames:?}")))?;
    // Lifecycle controls and the run's restart-wait status start after the
    // reset snapshot. They are separate from the coalesced display replay.
    let end = (reset + 1..frames.len())
        .find(|i| frames[*i]["kind"] == "control" || frames[*i]["event"]["type"] == "run_status")
        .unwrap_or(frames.len());
    Ok(live_events(&frames[reset..end]))
}

async fn stored_reset(
    subject: &Subject,
    handle: &Instance,
    opts: &LiveSubscribeRequest,
) -> Result<Option<Replay>, HarnessError> {
    const CALL: &str = "call_prior_to_block_order_reset";
    let session = "cf-block-order-stored-reset";
    let stamp = subject.owner_stamp();
    let route = subject.session_route(handle, session, &stamp).await?;
    let arguments = json!({"marker":"tool-before-ordered-reset"});
    subject
        .install_script(
            session,
            Script {
                turns: vec![
                    ScriptedTurn::new(vec![
                        ScriptedPart::Text(WORDS.into()),
                        ScriptedPart::ToolCall(ScriptedToolCall {
                            tool_call_id: CALL.into(),
                            tool: "conformance_echo".into(),
                            arguments: arguments.clone(),
                            result: json!({"marker":"stored-reset-result"}),
                            hold: true,
                        }),
                    ]),
                    ScriptedTurn::new(vec![ScriptedPart::Text(WITHDRAWN.into())]),
                ],
            },
        )
        .await?;
    let mut from_start = opts.clone();
    from_start.from = Some(SubscribeFrom::Start);
    let mut live = subject
        .session_route(handle, session, &stamp)
        .await?
        .record(serde_json::to_value(from_start).map_err(error)?)
        .await?;
    let mut params = Value::Object(subject.send_fields(session, true));
    params["send_id"] = json!("stored-reply-before-host-exit");
    params["prompt"] = json!("Write a short reply and call the echo tool.");
    request(&route, "session.send", params).await?;

    let mut before = Vec::new();
    let is_call = |frame: &Value| {
        frame["event"]["type"] == "tool_started" && frame["event"]["tool_call_id"] == CALL
    };
    through(&mut live, &mut before, "the first step's call", |frames| {
        frames.iter().any(is_call)
    })
    .await?;
    let call = before
        .iter()
        .find(|frame| is_call(frame))
        .ok_or_else(|| error("the first reply did not start its tool"))?;
    let mid = call["event"]["mid"]
        .as_str()
        .ok_or_else(|| error("tool start has no mid"))?
        .to_owned();
    through(&mut live, &mut before, "the first stored reply", |frames| {
        frames.iter().any(|frame| {
            frame["event"]["type"] == "message_finished" && frame["event"]["mid"] == mid
        })
    })
    .await?;
    // Let the first tool settle, then stop the next model answer before its
    // terminal marker. Neither a synthetic reset nor an injected host frame is needed.
    let gate = ModelGate::arm(subject, session).await?;
    gate.open_prefix();
    subject.release_tool_call(&arguments).await?;
    through(
        &mut live,
        &mut before,
        "the settled tool and the next step's live draft",
        |frames| {
            frames.iter().any(|frame| {
                frame["event"]["type"] == "tool_finished"
                    && frame["event"]["tool_call_id"] == CALL
                    && frame["event"]["outcome"] == "ok"
            }) && frames.iter().any(|frame| {
                frame["event"]["type"] == "text_delta"
                    && frame["event"]["delta"] == WITHDRAWN
                    && frame["event"]["mid"] != mid
            })
        },
    )
    .await?;
    let (observed, page) = stored(&route, &mid).await?;
    if page.to_string().contains(WITHDRAWN) || observed.entry.part_orders.is_empty() {
        return Err(error(
            "the cut needs an ordered stored first reply and an unstored second draft",
        ));
    }
    eprintln!(
        "KIT_BLOCK_ORDER_STORED_OVERLAP_EXIT {}: {} read orders; first tool settled; second draft live only",
        subject.host.harness(),
        observed.entry.part_orders.len()
    );
    subject
        .install_script(
            session,
            Script {
                turns: vec![ScriptedTurn::new(vec![ScriptedPart::Text(FINAL.into())]); 3],
            },
        )
        .await?;
    stop_host(handle, subject.host, session)?;
    let mut after = Vec::new();
    through(&mut live, &mut after, "the stored-step reset", |frames| {
        frames.iter().any(|frame| {
            matches!(
                frame["event"]["type"].as_str(),
                Some("run_status" | "run_finished" | "display_gap")
            )
        })
    })
    .await?;
    let snapshot = reset_snapshot(&after)?;
    drop(gate);
    let read = request(&route, "session.read", json!({})).await?;
    if read.to_string().contains(WITHDRAWN) {
        return Err(error("the host kept the next step's live draft"));
    }
    eprintln!("KIT_BLOCK_ORDER_STORED_OVERLAP_SNAPSHOT {snapshot:?}");
    if !snapshot
        .iter()
        .any(|frame| frame["event"]["type"] == "block_started" && frame["event"]["mid"] == mid)
    {
        // This reset withdrew only the draft. It is not a stored reset.
        return Ok(None);
    }
    // The kit checks a single message per replay. The cut above independently
    // verifies withdrawal of the next draft; supply the prior step's own frames here.
    let before: Vec<_> = before
        .into_iter()
        .filter(|frame| frame["event"]["mid"] == mid)
        .collect();
    Ok(Some(
        Replay::new(
            live_events(&before),
            snapshot,
            ReplaySource::Reset {
                words_withdrawn: true,
            },
        )
        .with_stored(observed),
    ))
}

fn stop_host(handle: &Instance, host: Host, session: &str) -> Result<(), HarnessError> {
    let process = pin_host(handle, host, session)?;
    if !process.signal(libc::SIGKILL).map_err(error)? {
        return Err(error("the fixture host exited before it could be stopped"));
    }
    Ok(())
}

fn pin_host(handle: &Instance, host: Host, session: &str) -> Result<PinnedProcess, HarnessError> {
    use thalamus_harness_module::claude_code::process::earlier_launch;
    use thalamus_holder::record::{read_record, record_path};

    let resolve = || error("the reset fixture has no matching private holder record");
    let record = native::session(&handle.root, session)?;
    if record["harness"] != host.harness() {
        return Err(resolve());
    }
    let data = handle.root.join("data/cortexkit/thalamus-harness");
    if host == Host::ClaudeCode {
        let native_id = record["host"]["native_id"]
            .as_str()
            .filter(|id| {
                !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
            .ok_or_else(|| error("the fixture has no private Claude Code session"))?;
        let sessions = data.join("claude-code/sessions");
        let folder = sessions.join(native_id).canonicalize().map_err(error)?;
        if folder.parent() != Some(sessions.as_path()) {
            return Err(error(
                "the Claude Code launch record is outside the private rig",
            ));
        }
        let identity = earlier_launch(&folder)
            .map_err(error)?
            .ok_or_else(|| error("the fixture has no Claude Code launch identity"))?;
        return PinnedProcess::open(&identity).map_err(error);
    }
    let id = match host {
        Host::OpenCode2 => "opencode2",
        Host::Pi => record["launch"]["private_host_paths"]["holder_id"]
            .as_str()
            .filter(|id| {
                id.starts_with("pi-session.")
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
            })
            .ok_or_else(resolve)?,
        Host::ClaudeCode => return Err(resolve()),
    };
    let holder = read_record(&record_path(&thalamus_holder::holders_dir(&data), id))
        .map_err(error)?
        .ok_or_else(resolve)?;
    if holder.host_id != id
        || (host == Host::Pi
            && !holder.pi.as_ref().is_some_and(|pi| {
                record["key"] == pi.head && record["host"]["host"]["id"] == pi.launch_token_hash
            }))
    {
        return Err(resolve());
    }
    let witness = holder
        .host
        .filter(|entry| entry.kind == host.harness())
        .ok_or_else(resolve)?;
    // Only the recorded child is signalled, even if its numeric PID is reused.
    PinnedProcess::open(&witness.identity).map_err(error)
}

/// A reply whose first block the fixture announces as reasoning while the host stores
/// empty text there: the stored text, empty text and call can't all keep announced
/// orders in ascending order, so the read serves that reply with no `part_orders`.
async fn storage_unrepairable(
    subject: &Subject,
    handle: &Instance,
    opts: &LiveSubscribeRequest,
) -> Result<Value, HarnessError> {
    let session = UNREPAIRABLE_SESSION;
    let stamp = subject.owner_stamp();
    let route = subject.session_route(handle, session, &stamp).await?;
    subject
        .install_script(
            session,
            Script {
                turns: vec![
                    ScriptedTurn::new(vec![
                        ScriptedPart::Text(String::new()),
                        ScriptedPart::Text("Mislabelled reply".into()),
                        ScriptedPart::ToolCall(ScriptedToolCall {
                            tool_call_id: "call_unrepairable".into(),
                            tool: "conformance_echo".into(),
                            arguments: json!({"marker":"unrepairable-tool"}),
                            result: json!({"marker":"unrepairable-result"}),
                            hold: false,
                        }),
                    ]),
                    ScriptedTurn::new(vec![ScriptedPart::Text(FINAL.into())]),
                ],
            },
        )
        .await?;
    let mut from_start = opts.clone();
    from_start.from = Some(SubscribeFrom::Start);
    let mut live = subject
        .session_route(handle, session, &stamp)
        .await?
        .record(serde_json::to_value(from_start).map_err(error)?)
        .await?;
    let mut params = Value::Object(subject.send_fields(session, true));
    params["send_id"] = json!("storage-unrepairable");
    params["prompt"] = json!("Write a short reply and call the echo tool.");
    request(&route, "session.send", params).await?;
    let mut live_frames = Vec::new();
    let finished = through(
        &mut live,
        &mut live_frames,
        "the completed run with the mislabelled block",
        |frames| {
            frames
                .iter()
                .any(|frame| frame["event"]["type"] == "run_finished")
        },
    )
    .await;
    // Claude Code rewrites the stored reply after the tool returns, which ends this
    // subscription; the recording up to there and the completed read still stand.
    if finished.is_err()
        && !live_frames
            .iter()
            .any(|frame| frame["event"]["type"] == "tool_started")
    {
        finished?;
    }
    let mid = live_frames
        .iter()
        .find(|frame| frame["event"]["type"] == "tool_started")
        .and_then(|frame| frame["event"]["mid"].as_str())
        .ok_or_else(|| error("no tool start in the unrepairable reply"))?
        .to_owned();
    let read = completed_read(&route, &live_frames).await?;
    let reply = read["messages"]
        .as_array()
        .and_then(|messages| messages.iter().find(|message| message["mid"] == mid));
    if !reply.is_some_and(|message| message.get("part_orders").is_none()) {
        // Keep the recording to show what the reader saw, marked as not showing a reply
        // without orders.
        eprintln!(
            "KIT_BLOCK_ORDER_UNREPAIRABLE_SAMPLE_HAS_ORDERS {}",
            subject.host.harness()
        );
        return Ok(json!({"unexpected_part_orders":true,"live":live_frames,"read":read}));
    }
    Ok(json!({"live":live_frames,"read":read}))
}
